"""外送包交接：复查材料下载、检查项签收、附件撤回与更正、离线补交和最终核对。

与监察单的 CSV 导出配套，供外部机构下载复查材料并交回签收结果：

* 外送包按“实际交给机构的那一版”冻结快照。首次下载时保存 ``as_delivered``；
  之后即使监察员撤回附件、补发更正件，快照仍回答“机构当时收到了什么”。
* 签收回单先到或更正件先到，最终核对结果一致。缺少针对当前附件版本的有效
  签收时，该检查项不能进入复查结论。
* 已撤回附件上的签收只保留为历史事实（superseded/stale），不会被当成有效签收；
  第一项的有效签收也不会因为第二项的更正而被作废。
* 离线机构重连后可按原包批量补交真实签收事实；服务端按回单所载附件编号与版本
  判定有效性，并返回尚待补签的更正项。

数据保存在独立 SQLite 文件，默认与 ``WORKBENCH_DB`` 同目录，可用 ``HANDOVER_DB``
覆盖。所有写操作在同一个 ``BEGIN IMMEDIATE`` 事务中完成。
"""
from __future__ import annotations

import csv
import io
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from app.store import store

router = APIRouter(prefix="/api/handover", tags=["外送包交接"])
supervise_router = APIRouter(prefix="/api/supervise", tags=["外送包交接"])

PACKAGE_STATE_LABELS = {
    "pending": "待下载",
    "downloaded": "已下载",
    "signing": "签收中",
    "pending_correction": "待核对更正项",
    "pending_review": "待核对",
    "accepted": "已认可",
}
ITEM_STATE_LABELS = {
    "unsigned": "待签收",
    "signed": "已签收",
    "pending_correction": "待补签更正件",
    "needs_check": "待核对",
    "accepted": "已认可",
}
RECEIPT_STATE_LABELS = {
    "valid": "有效",
    "superseded": "已作废（附件事后被撤回）",
    "stale": "失效（回单所载附件非本包有效附件）",
}


# ---------------------------------------------------------------------------
# 接口模型
# ---------------------------------------------------------------------------
class PackageItemIn(BaseModel):
    item_no: str = Field(min_length=1, max_length=32, description="检查项序号")
    check_item: str = Field(min_length=1, max_length=200, description="检查项名称")
    elevator_code: str = Field(min_length=1, max_length=100, description="检查项所属电梯")
    attachment_no: str = Field(min_length=1, max_length=100, description="外送附件编号")
    attachment_version: int = Field(default=1, ge=1, description="外送附件版本")
    attachment_elevator_code: str | None = Field(
        default=None, description="附件来源电梯；用于发现错梯附件"
    )


class PackageCreate(BaseModel):
    institution: str = Field(min_length=1, max_length=200, description="外送机构")
    items: list[PackageItemIn] = Field(min_length=1, description="实际外送的检查项")
    supervise_id: int | None = Field(default=None, ge=1, description="监察单 id")
    supervise_ref: str | None = Field(
        default=None, max_length=100, description="监察单任务编号"
    )
    package_no: str | None = Field(
        default=None, max_length=100, description="外送包编号；缺省自动生成"
    )
    purpose: str = Field(default="年检受理", max_length=100, description="办理用途")


class ReceiptIn(BaseModel):
    item_no: str = Field(min_length=1, max_length=32)
    receipt_no: str = Field(min_length=1, max_length=100, description="机构回单编号")
    attachment_no: str = Field(min_length=1, max_length=100, description="回单所载附件编号")
    attachment_version: int = Field(ge=1, description="回单所载附件版本")
    signed_at: str | None = Field(
        default=None, description="机构实际签收时间；离线补交时必填"
    )
    signed_by: str | None = Field(default=None, max_length=100)


class ReceiptBatch(BaseModel):
    receipts: list[ReceiptIn] = Field(min_length=1)
    channel: str = Field(default="online", pattern="^(online|offline)$")
    replay: bool = Field(
        default=False, description="重发原包回单：只校验幂等，不改变已有签收事实"
    )


class CorrectionIn(BaseModel):
    reason: str = Field(min_length=1, max_length=500)
    attachment_no: str = Field(min_length=1, max_length=100, description="更正件编号")
    attachment_version: int = Field(ge=1, description="更正件版本")
    elevator_code: str | None = Field(
        default=None, description="更正件来源电梯；若与检查项不符会被拒绝"
    )
    issued_by: str | None = Field(default=None, max_length=100)


class AcceptIn(BaseModel):
    actor: str | None = Field(default=None, max_length=100)
    remark: str | None = Field(default=None, max_length=500)


# ---------------------------------------------------------------------------
# 持久化
# ---------------------------------------------------------------------------
def _db_path() -> Path:
    configured = os.environ.get("HANDOVER_DB")
    if configured:
        return Path(configured)
    workbench = os.environ.get("WORKBENCH_DB")
    if workbench:
        return Path(workbench).with_name("handover.sqlite3")
    return Path("runtime/handover.sqlite3")


SCHEMA = """
CREATE TABLE IF NOT EXISTS packages (
    id INTEGER PRIMARY KEY,
    package_no TEXT UNIQUE NOT NULL,
    supervise_id INTEGER NOT NULL,
    supervise_ref TEXT,
    institution TEXT NOT NULL,
    purpose TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    downloaded_at TEXT,
    accepted_at TEXT,
    as_delivered TEXT,
    accepted_report TEXT
);
CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY,
    package_id INTEGER NOT NULL,
    item_no TEXT NOT NULL,
    check_item TEXT NOT NULL,
    elevator_code TEXT NOT NULL,
    current_attachment_no TEXT NOT NULL,
    current_attachment_version INTEGER NOT NULL,
    original_attachment_no TEXT NOT NULL,
    original_attachment_version INTEGER NOT NULL,
    state TEXT NOT NULL,
    correction_reason TEXT,
    correction_at TEXT,
    accepted_at TEXT,
    UNIQUE(package_id, item_no)
);
CREATE TABLE IF NOT EXISTS attachments (
    id INTEGER PRIMARY KEY,
    package_id INTEGER NOT NULL,
    item_no TEXT NOT NULL,
    attachment_no TEXT NOT NULL,
    version INTEGER NOT NULL,
    elevator_code TEXT,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    withdrawn_at TEXT,
    reason TEXT,
    UNIQUE(package_id, item_no, attachment_no, version)
);
CREATE TABLE IF NOT EXISTS receipts (
    id INTEGER PRIMARY KEY,
    package_id INTEGER NOT NULL,
    item_no TEXT NOT NULL,
    receipt_no TEXT NOT NULL,
    attachment_no TEXT NOT NULL,
    attachment_version INTEGER NOT NULL,
    signed_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    channel TEXT NOT NULL,
    signed_by TEXT,
    state TEXT NOT NULL,
    reason TEXT,
    UNIQUE(package_id, receipt_no)
);
CREATE TABLE IF NOT EXISTS handover_events (
    id INTEGER PRIMARY KEY,
    package_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    actor TEXT,
    at TEXT NOT NULL,
    payload TEXT
);
CREATE INDEX IF NOT EXISTS idx_items_package ON items(package_id);
CREATE INDEX IF NOT EXISTS idx_receipts_package ON receipts(package_id);
CREATE INDEX IF NOT EXISTS idx_attachments_package ON attachments(package_id);
CREATE INDEX IF NOT EXISTS idx_events_package ON handover_events(package_id);
"""


@contextmanager
def database():
    path = _db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.executescript(SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _stamp(moment: datetime | None = None) -> str:
    return (moment or _now()).isoformat(timespec="seconds")


def _parse_time(value: str | None, field: str) -> datetime:
    if not value:
        return _now()
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise HTTPException(422, detail=f"{field}不是有效的 ISO 时间：{value}") from error
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _record(conn: sqlite3.Connection, package_id: int, kind: str,
            payload: dict[str, Any] | None = None, actor: str | None = None) -> None:
    conn.execute(
        "INSERT INTO handover_events(package_id,kind,actor,at,payload) VALUES (?,?,?,?,?)",
        (package_id, kind, actor, _stamp(), json.dumps(payload, ensure_ascii=False)),
    )


def _decode(value: str | None) -> Any:
    return json.loads(value) if value else None


# ---------------------------------------------------------------------------
# 查询辅助
# ---------------------------------------------------------------------------
def _find_package(conn: sqlite3.Connection, ref: str) -> sqlite3.Row:
    """按包编号或 id 定位外送包。"""
    if ref.isdigit():
        row = conn.execute("SELECT * FROM packages WHERE id=?", (int(ref),)).fetchone()
        if row is not None:
            return row
    row = conn.execute("SELECT * FROM packages WHERE package_no=?", (ref,)).fetchone()
    if row is None:
        raise HTTPException(404, detail=f"外送包 {ref} 不存在")
    return row


def _items(conn: sqlite3.Connection, package_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM items WHERE package_id=? ORDER BY id", (package_id,)
    ).fetchall()


def _receipts(conn: sqlite3.Connection, package_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM receipts WHERE package_id=? ORDER BY id", (package_id,)
    ).fetchall()


def _attachments(conn: sqlite3.Connection, package_id: int) -> list[sqlite3.Row]:
    return conn.execute(
        "SELECT * FROM attachments WHERE package_id=? ORDER BY id", (package_id,)
    ).fetchall()


def _attachment(conn: sqlite3.Connection, package_id: int, item_no: str,
                attachment_no: str, version: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM attachments WHERE package_id=? AND item_no=? "
        "AND attachment_no=? AND version=?",
        (package_id, item_no, attachment_no, version),
    ).fetchone()


def _valid_receipt(conn: sqlite3.Connection, package_id: int, item_no: str,
                   attachment_no: str, version: int) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM receipts WHERE package_id=? AND item_no=? AND state='valid' "
        "AND attachment_no=? AND attachment_version=? ORDER BY signed_at, id LIMIT 1",
        (package_id, item_no, attachment_no, version),
    ).fetchone()


def _elevator_registered(code: str) -> bool:
    return any(
        str(row.get("注册代码") or "").strip() == code
        for row in store.rows("elevator")
    )


def _supervise_target(payload: PackageCreate) -> tuple[int, str | None]:
    if payload.supervise_id is not None:
        row = store.find("supervise", payload.supervise_id)
        if not row:
            raise HTTPException(404, detail=f"监察单 {payload.supervise_id} 不存在")
        return int(row["id"]), payload.supervise_ref or row.get("任务编号")
    if payload.supervise_ref:
        row = next(
            (r for r in store.rows("supervise") if r.get("任务编号") == payload.supervise_ref),
            None,
        )
        if row is None:
            raise HTTPException(404, detail=f"监察单 {payload.supervise_ref} 不存在")
        return int(row["id"]), payload.supervise_ref
    raise HTTPException(422, detail="必须关联监察单：提供 supervise_id 或 supervise_ref")


def _received_for_item(snapshot: dict[str, Any] | None, item: sqlite3.Row) -> dict[str, Any]:
    if snapshot:
        for entry in snapshot.get("items", []):
            if entry.get("item_no") == item["item_no"]:
                return {
                    "attachment_no": entry.get("attachment_no"),
                    "attachment_version": entry.get("attachment_version"),
                }
    return {
        "attachment_no": item["original_attachment_no"],
        "attachment_version": item["original_attachment_version"],
    }


def _item_views(conn: sqlite3.Connection, package: sqlite3.Row) -> list[dict[str, Any]]:
    snapshot = _decode(package["as_delivered"])
    rows = _items(conn, package["id"])
    views: list[dict[str, Any]] = []
    for item in rows:
        current = _attachment(
            conn, package["id"], item["item_no"],
            item["current_attachment_no"], item["current_attachment_version"],
        )
        valid = _valid_receipt(
            conn, package["id"], item["item_no"],
            item["current_attachment_no"], item["current_attachment_version"],
        )
        received = _received_for_item(snapshot, item)
        corrected = bool(item["correction_at"])
        views.append({
            "item_no": item["item_no"],
            "check_item": item["check_item"],
            "elevator_code": item["elevator_code"],
            "state": item["state"],
            "state_label": ITEM_STATE_LABELS.get(item["state"], item["state"]),
            "received_attachment_no": received["attachment_no"],
            "received_attachment_version": received["attachment_version"],
            "current_attachment_no": item["current_attachment_no"],
            "current_attachment_version": item["current_attachment_version"],
            "current_attachment_elevator_code": current["elevator_code"] if current else None,
            "corrected": corrected,
            "correction_reason": item["correction_reason"],
            "correction_at": item["correction_at"],
            "has_valid_receipt": valid is not None,
            "accepted_attachment_no": (
                item["current_attachment_no"] if item["accepted_at"] else None
            ),
            "accepted_attachment_version": (
                item["current_attachment_version"] if item["accepted_at"] else None
            ),
            "accepted_at": item["accepted_at"],
        })
    return views


def _receipt_views(conn: sqlite3.Connection, package: sqlite3.Row) -> list[dict[str, Any]]:
    return [
        {
            "receipt_no": row["receipt_no"],
            "item_no": row["item_no"],
            "attachment_no": row["attachment_no"],
            "attachment_version": row["attachment_version"],
            "signed_at": row["signed_at"],
            "received_at": row["received_at"],
            "channel": row["channel"],
            "signed_by": row["signed_by"],
            "state": row["state"],
            "state_label": RECEIPT_STATE_LABELS.get(row["state"], row["state"]),
            "reason": row["reason"],
        }
        for row in _receipts(conn, package["id"])
    ]


def _acceptance(conn: sqlite3.Connection, package: sqlite3.Row) -> dict[str, Any]:
    """复核年检受理实际可办的检查项：只有当前附件版本有有效签收才可进入结论。"""
    snapshot = _decode(package["as_delivered"])
    decisions: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    for item in _items(conn, package["id"]):
        received = _received_for_item(snapshot, item)
        valid = _valid_receipt(
            conn, package["id"], item["item_no"],
            item["current_attachment_no"], item["current_attachment_version"],
        )
        decision: dict[str, Any] = {
            "item_no": item["item_no"],
            "check_item": item["check_item"],
            "elevator_code": item["elevator_code"],
            "received_attachment_no": received["attachment_no"],
            "received_attachment_version": received["attachment_version"],
            "effective_attachment_no": item["current_attachment_no"],
            "effective_attachment_version": item["current_attachment_version"],
            "corrected": bool(item["correction_at"]),
            "operable": valid is not None,
            "receipt_no": valid["receipt_no"] if valid else None,
            "signed_at": valid["signed_at"] if valid else None,
            "reason": None,
        }
        if valid is None:
            superseded = conn.execute(
                "SELECT receipt_no, attachment_no, attachment_version FROM receipts "
                "WHERE package_id=? AND item_no=? AND state!='valid' "
                "ORDER BY id DESC LIMIT 1",
                (package["id"], item["item_no"]),
            ).fetchone()
            if superseded is not None:
                decision["reason"] = (
                    f"检查项{item['item_no']}只有对已撤附件"
                    f"{superseded['attachment_no']} v{superseded['attachment_version']}的签收，"
                    f"须补签更正件附件{item['current_attachment_no']} "
                    f"v{item['current_attachment_version']}"
                )
            else:
                decision["reason"] = (
                    f"检查项{item['item_no']}缺少对附件{item['current_attachment_no']} "
                    f"v{item['current_attachment_version']}的有效签收"
                )
            pending.append({**decision, "task": "补签当前附件"})
        decisions.append(decision)
    return {
        "ready": not pending,
        "operable_count": sum(1 for d in decisions if d["operable"]),
        "total_count": len(decisions),
        "items": decisions,
        "pending": pending,
    }


def _pending_corrections(conn: sqlite3.Connection, package: sqlite3.Row) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for item in _items(conn, package["id"]):
        if not item["correction_at"]:
            continue
        valid = _valid_receipt(
            conn, package["id"], item["item_no"],
            item["current_attachment_no"], item["current_attachment_version"],
        )
        if valid is not None:
            continue
        result.append({
            "item_no": item["item_no"],
            "check_item": item["check_item"],
            "elevator_code": item["elevator_code"],
            "attachment_no": item["current_attachment_no"],
            "attachment_version": item["current_attachment_version"],
            "reason": item["correction_reason"],
            "corrected_at": item["correction_at"],
        })
    return result


def _recompute(conn: sqlite3.Connection, package_id: int) -> str:
    package = conn.execute("SELECT * FROM packages WHERE id=?", (package_id,)).fetchone()
    item_states: list[str] = []
    for item in _items(conn, package_id):
        valid = _valid_receipt(
            conn, package_id, item["item_no"],
            item["current_attachment_no"], item["current_attachment_version"],
        )
        if item["accepted_at"]:
            state = "accepted"
        elif valid is not None:
            state = "needs_check"
        elif item["correction_at"]:
            state = "pending_correction"
        else:
            state = "signed" if conn.execute(
                "SELECT 1 FROM receipts WHERE package_id=? AND item_no=? LIMIT 1",
                (package_id, item["item_no"]),
            ).fetchone() else "unsigned"
        conn.execute("UPDATE items SET state=? WHERE id=?", (state, item["id"]))
        item_states.append(state)

    if package["accepted_at"]:
        state = "accepted"
    elif not package["downloaded_at"]:
        state = "pending"
    elif "pending_correction" in item_states:
        state = "pending_correction"
    elif item_states and all(s in ("needs_check", "accepted") for s in item_states):
        state = "pending_review"
    elif any(s != "unsigned" for s in item_states):
        state = "signing"
    else:
        state = "downloaded"
    conn.execute("UPDATE packages SET state=? WHERE id=?", (state, package_id))
    return state


def _package_view(conn: sqlite3.Connection, package: sqlite3.Row) -> dict[str, Any]:
    fresh = conn.execute("SELECT * FROM packages WHERE id=?", (package["id"],)).fetchone()
    snapshot = _decode(fresh["as_delivered"])
    acceptance = _acceptance(conn, fresh)
    return {
        "id": fresh["id"],
        "package_no": fresh["package_no"],
        "supervise_id": fresh["supervise_id"],
        "supervise_ref": fresh["supervise_ref"],
        "institution": fresh["institution"],
        "purpose": fresh["purpose"],
        "state": fresh["state"],
        "state_label": PACKAGE_STATE_LABELS.get(fresh["state"], fresh["state"]),
        "created_at": fresh["created_at"],
        "downloaded_at": fresh["downloaded_at"],
        "accepted_at": fresh["accepted_at"],
        "received": snapshot,
        "items": _item_views(conn, fresh),
        "receipts": _receipt_views(conn, fresh),
        "pending_corrections": _pending_corrections(conn, fresh),
        "acceptance": acceptance,
        "accepted_report": _decode(fresh["accepted_report"]),
        "events": [
            {
                "kind": row["kind"],
                "actor": row["actor"],
                "at": row["at"],
                "payload": _decode(row["payload"]),
            }
            for row in conn.execute(
                "SELECT * FROM handover_events WHERE package_id=? ORDER BY id",
                (fresh["id"],),
            )
        ],
    }


# ---------------------------------------------------------------------------
# 外送包：创建、下载、查看
# ---------------------------------------------------------------------------
@router.post("/packages", status_code=201)
def create_package(payload: PackageCreate):
    """按实际外送内容建立外送包（含检查项、附件编号和版本），关联监察单。"""
    with database() as conn:
        seen: set[str] = set()
        for item in payload.items:
            if item.item_no in seen:
                raise HTTPException(422, detail=f"检查项序号重复：{item.item_no}")
            seen.add(item.item_no)
            if not _elevator_registered(item.elevator_code):
                raise HTTPException(
                    422,
                    detail=f"检查项{item.item_no}所属电梯{item.elevator_code}不在电梯档案中",
                )
        supervise_id, supervise_ref = _supervise_target(payload)
        package_no = payload.package_no or (
            f"PKG-{datetime.now().strftime('%Y%m%d')}-{uuid4().hex[:6]}"
        )
        if conn.execute(
            "SELECT 1 FROM packages WHERE package_no=?", (package_no,)
        ).fetchone():
            raise HTTPException(409, detail=f"外送包编号 {package_no} 已存在")
        created = _stamp()
        cursor = conn.execute(
            "INSERT INTO packages(package_no,supervise_id,supervise_ref,institution,"
            "purpose,state,created_at) VALUES (?,?,?,?,?,?,?)",
            (package_no, supervise_id, supervise_ref, payload.institution,
             payload.purpose, "pending", created),
        )
        package_id = cursor.lastrowid
        for item in payload.items:
            conn.execute(
                "INSERT INTO items(package_id,item_no,check_item,elevator_code,"
                "current_attachment_no,current_attachment_version,"
                "original_attachment_no,original_attachment_version,state) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                (package_id, item.item_no, item.check_item, item.elevator_code,
                 item.attachment_no, item.attachment_version,
                 item.attachment_no, item.attachment_version, "unsigned"),
            )
            conn.execute(
                "INSERT INTO attachments(package_id,item_no,attachment_no,version,"
                "elevator_code,status,created_at) VALUES (?,?,?,?,?,?,?)",
                (package_id, item.item_no, item.attachment_no, item.attachment_version,
                 item.attachment_elevator_code or item.elevator_code, "active", created),
            )
        _record(conn, package_id, "created", {
            "package_no": package_no,
            "institution": payload.institution,
            "supervise_ref": supervise_ref,
            "items": [item.item_no for item in payload.items],
        })
        package = conn.execute("SELECT * FROM packages WHERE id=?", (package_id,)).fetchone()
        return _package_view(conn, package)


@router.get("/packages")
def list_packages(
    supervise_id: int | None = Query(default=None),
    supervise_ref: str | None = Query(default=None),
    institution: str | None = Query(default=None),
    state: str | None = Query(default=None),
):
    """按监察单或机构筛选外送包。"""
    with database() as conn:
        query = "SELECT * FROM packages WHERE 1=1"
        params: list[Any] = []
        if supervise_id is not None:
            query += " AND supervise_id=?"
            params.append(supervise_id)
        if supervise_ref:
            query += " AND supervise_ref=?"
            params.append(supervise_ref)
        if institution:
            query += " AND institution=?"
            params.append(institution)
        if state:
            query += " AND state=?"
            params.append(state)
        query += " ORDER BY id DESC"
        rows = conn.execute(query, params).fetchall()
        items = []
        for row in rows:
            pending = _pending_corrections(conn, row)
            items.append({
                "id": row["id"],
                "package_no": row["package_no"],
                "supervise_id": row["supervise_id"],
                "supervise_ref": row["supervise_ref"],
                "institution": row["institution"],
                "state": row["state"],
                "state_label": PACKAGE_STATE_LABELS.get(row["state"], row["state"]),
                "downloaded_at": row["downloaded_at"],
                "accepted_at": row["accepted_at"],
                "pending_correction_items": pending,
            })
        return {"items": items, "total": len(items)}


@router.get("/packages/{ref}/download")
def download_package(
    ref: str,
    format: str = Query(default="json", pattern="^(json|csv)$"),
):
    """机构下载复查材料：首次下载冻结“实际收到”的快照，之后重复下载内容不变。"""
    with database() as conn:
        package = _find_package(conn, ref)
        if package["downloaded_at"] is None:
            now = _stamp()
            snapshot = {
                "downloaded_at": now,
                "package_no": package["package_no"],
                "supervise_ref": package["supervise_ref"],
                "institution": package["institution"],
                "purpose": package["purpose"],
                "items": [
                    {
                        "item_no": item["item_no"],
                        "check_item": item["check_item"],
                        "elevator_code": item["elevator_code"],
                        "attachment_no": item["current_attachment_no"],
                        "attachment_version": item["current_attachment_version"],
                    }
                    for item in _items(conn, package["id"])
                ],
            }
            conn.execute(
                "UPDATE packages SET downloaded_at=?, as_delivered=? WHERE id=?",
                (now, json.dumps(snapshot, ensure_ascii=False), package["id"]),
            )
            _recompute(conn, package["id"])
            _record(conn, package["id"], "downloaded", snapshot)
        snapshot = _decode(
            conn.execute(
                "SELECT as_delivered FROM packages WHERE id=?", (package["id"],)
            ).fetchone()["as_delivered"]
        )
        if format == "csv":
            output = io.StringIO()
            output.write("﻿")
            writer = csv.writer(output, lineterminator="\n")
            writer.writerow([
                "外送包编号", "检查项序号", "检查项", "电梯编号",
                "附件编号", "附件版本", "下载时间",
            ])
            for entry in snapshot["items"]:
                writer.writerow([
                    snapshot["package_no"], entry["item_no"], entry["check_item"],
                    entry["elevator_code"], entry["attachment_no"],
                    entry["attachment_version"], snapshot["downloaded_at"],
                ])
            return StreamingResponse(
                iter([output.getvalue()]),
                media_type="text/csv; charset=utf-8",
                headers={
                    "Content-Disposition":
                        f'attachment; filename="{snapshot["package_no"]}-manifest.csv"'
                },
            )
        return {
            "ok": True,
            "package_no": package["package_no"],
            "institution": package["institution"],
            "downloaded_at": snapshot["downloaded_at"],
            "received": snapshot,
        }


@router.get("/packages/{ref}")
def get_package(ref: str):
    """外送包办理档案：区分机构当时收到的附件与当前可据以复查的附件。"""
    with database() as conn:
        package = _find_package(conn, ref)
        return _package_view(conn, package)


@router.get("/packages/{ref}/acceptance")
def acceptance_preview(ref: str):
    """核对年检受理实际可办的检查项、采用的附件编号及版本。"""
    with database() as conn:
        package = _find_package(conn, ref)
        return _acceptance(conn, package)


# ---------------------------------------------------------------------------
# 签收回单：在线/离线批量交回，支持重发原包回单
# ---------------------------------------------------------------------------
def _receipt_state(conn: sqlite3.Connection, package_id: int, item_no: str,
                   item: sqlite3.Row, attachment_no: str, version: int
                   ) -> tuple[str, str | None]:
    attachment = _attachment(conn, package_id, item_no, attachment_no, version)
    if attachment is None:
        return "stale", "附件编号或版本不属于本包该检查项"
    if attachment["status"] != "active":
        return "superseded", "附件已撤回，回单仅保留为历史签收事实"
    if (attachment_no, version) != (
        item["current_attachment_no"], item["current_attachment_version"]
    ):
        return "stale", "回单所载附件不是本轮有效附件"
    return "valid", None


def _submit(conn: sqlite3.Connection, package: sqlite3.Row, batch: ReceiptBatch
            ) -> dict[str, Any]:
    if package["downloaded_at"] is None:
        raise HTTPException(409, detail="外送包尚未下载，机构不能交回签收")
    created: list[str] = []
    existing: list[str] = []
    for receipt in batch.receipts:
        prior = conn.execute(
            "SELECT * FROM receipts WHERE package_id=? AND receipt_no=?",
            (package["id"], receipt.receipt_no),
        ).fetchone()
        if prior is not None:
            if prior["item_no"] != receipt.item_no or (
                prior["attachment_no"] != receipt.attachment_no
                or prior["attachment_version"] != receipt.attachment_version
            ):
                raise HTTPException(
                    409,
                    detail=f"回单编号 {receipt.receipt_no} 已用于另一项签收事实",
                )
            if receipt.signed_at is not None:
                incoming = _parse_time(receipt.signed_at, "signed_at")
                recorded = _parse_time(prior["signed_at"], "signed_at")
                if incoming != recorded:
                    raise HTTPException(
                        409,
                        detail=f"回单编号 {receipt.receipt_no} 的签收时间与已登记事实不一致",
                    )
            existing.append(receipt.receipt_no)
            continue
        if batch.replay:
            raise HTTPException(
                409,
                detail=f"原包回单 {receipt.receipt_no} 尚未交回，不能按重发处理",
            )
        if package["accepted_at"] is not None:
            raise HTTPException(
                409, detail="外送包已认可，不能再新增签收事实"
            )
        item = next(
            (row for row in _items(conn, package["id"]) if row["item_no"] == receipt.item_no),
            None,
        )
        if item is None:
            raise HTTPException(422, detail=f"检查项 {receipt.item_no} 不属于外送包")
        signed = _parse_time(receipt.signed_at, "signed_at")
        state, reason = _receipt_state(
            conn, package["id"], receipt.item_no, item,
            receipt.attachment_no, receipt.attachment_version,
        )
        conn.execute(
            "INSERT INTO receipts(package_id,item_no,receipt_no,attachment_no,"
            "attachment_version,signed_at,received_at,channel,signed_by,state,reason) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (package["id"], receipt.item_no, receipt.receipt_no,
             receipt.attachment_no, receipt.attachment_version,
             signed.isoformat(timespec="seconds"), _stamp(), batch.channel,
             receipt.signed_by, state, reason),
        )
        created.append(receipt.receipt_no)
    _recompute(conn, package["id"])
    _record(conn, package["id"], "receipts", {
        "channel": batch.channel,
        "replay": batch.replay,
        "created": created,
        "existing": existing,
    }, actor="机构")
    view = _package_view(conn, conn.execute(
        "SELECT * FROM packages WHERE id=?", (package["id"],)
    ).fetchone())
    return {
        "ok": True,
        "replay": batch.replay,
        "created": created,
        "existing": existing,
        "receipts": view["receipts"],
        "package": view,
        "pending_corrections": view["pending_corrections"],
        "acceptance": view["acceptance"],
    }


@router.post("/packages/{ref}/receipts")
def submit_receipts(ref: str, batch: ReceiptBatch):
    """交回签收回单：同一回单编号幂等，replay 用于重发原包回单且不改动签收事实。"""
    with database() as conn:
        package = _find_package(conn, ref)
        return _submit(conn, package, batch)


@router.post("/packages/{ref}/receipts/offline")
def submit_offline_receipts(ref: str, batch: ReceiptBatch):
    """机构离线期间签收后重连补交：按原包回单所载附件编号/版本登记真实签收事实。"""
    if batch.channel != "offline":
        batch = batch.model_copy(update={"channel": "offline"})
    with database() as conn:
        package = _find_package(conn, ref)
        return _submit(conn, package, batch)


# ---------------------------------------------------------------------------
# 附件撤回与更正件
# ---------------------------------------------------------------------------
@router.post("/packages/{ref}/items/{item_no}/withdraw")
def withdraw_attachment(ref: str, item_no: str, payload: CorrectionIn):
    """撤回检查项当前附件并补发更正件；撤回前对旧附件的签收只保留为历史事实。"""
    with database() as conn:
        package = _find_package(conn, ref)
        if package["downloaded_at"] is None:
            raise HTTPException(409, detail="外送包尚未下载，不能撤回附件")
        if package["accepted_at"] is not None:
            raise HTTPException(409, detail="外送包已认可，不能再撤回附件")
        item = conn.execute(
            "SELECT * FROM items WHERE package_id=? AND item_no=?",
            (package["id"], item_no),
        ).fetchone()
        if item is None:
            raise HTTPException(404, detail=f"检查项 {item_no} 不属于外送包 {ref}")
        current = _attachment(
            conn, package["id"], item_no,
            item["current_attachment_no"], item["current_attachment_version"],
        )
        if current is None or current["status"] != "active":
            raise HTTPException(409, detail=f"检查项 {item_no} 当前附件已撤回，不能重复撤回")
        if payload.elevator_code and payload.elevator_code != item["elevator_code"]:
            raise HTTPException(
                422,
                detail=(
                    f"更正件来自另一台梯 {payload.elevator_code}，"
                    f"检查项 {item_no} 属于 {item['elevator_code']}"
                ),
            )
        if not _elevator_registered(payload.elevator_code or item["elevator_code"]):
            raise HTTPException(422, detail="更正件来源电梯不在电梯档案中")
        if (payload.attachment_no, payload.attachment_version) == (
            item["current_attachment_no"], item["current_attachment_version"]
        ):
            raise HTTPException(422, detail="更正件必须使用新的附件编号或版本")
        if _attachment(
            conn, package["id"], item_no,
            payload.attachment_no, payload.attachment_version,
        ) is not None:
            raise HTTPException(409, detail="该更正件附件编号及版本已存在")
        now = _stamp()
        conn.execute(
            "UPDATE attachments SET status='withdrawn', withdrawn_at=?, reason=? "
            "WHERE id=?",
            (now, payload.reason, current["id"]),
        )
        conn.execute(
            "UPDATE receipts SET state='superseded', reason=? "
            "WHERE package_id=? AND item_no=? AND attachment_no=? "
            "AND attachment_version=? AND state='valid'",
            (
                f"附件{current['attachment_no']} v{current['version']}已撤回："
                f"{payload.reason}",
                package["id"], item_no, current["attachment_no"], current["version"],
            ),
        )
        conn.execute(
            "INSERT INTO attachments(package_id,item_no,attachment_no,version,"
            "elevator_code,status,created_at) VALUES (?,?,?,?,?,?,?)",
            (package["id"], item_no, payload.attachment_no, payload.attachment_version,
             payload.elevator_code or item["elevator_code"], "active", now),
        )
        conn.execute(
            "UPDATE items SET current_attachment_no=?, current_attachment_version=?, "
            "correction_reason=?, correction_at=? WHERE id=?",
            (payload.attachment_no, payload.attachment_version,
             payload.reason, now, item["id"]),
        )
        _recompute(conn, package["id"])
        _record(conn, package["id"], "withdraw", {
            "item_no": item_no,
            "withdrawn_attachment_no": current["attachment_no"],
            "withdrawn_attachment_version": current["version"],
            "withdrawn_attachment_elevator_code": current["elevator_code"],
            "correction_attachment_no": payload.attachment_no,
            "correction_attachment_version": payload.attachment_version,
            "correction_elevator_code": payload.elevator_code or item["elevator_code"],
            "reason": payload.reason,
        }, actor=payload.issued_by or "监察员")
        view = _package_view(conn, conn.execute(
            "SELECT * FROM packages WHERE id=?", (package["id"],)
        ).fetchone())
        return {"ok": True, "package": view,
                "pending_corrections": view["pending_corrections"]}


# ---------------------------------------------------------------------------
# 最终核对与认可
# ---------------------------------------------------------------------------
@router.post("/packages/{ref}/accept")
def accept_package(ref: str, payload: AcceptIn):
    """形成复查结论：只认可当前附件版本的有效签收，并保留“当时收到”的快照。"""
    with database() as conn:
        package = _find_package(conn, ref)
        if package["accepted_report"]:
            return {
                "ok": True,
                "already_accepted": True,
                "package": _package_view(conn, package),
                "accepted_report": _decode(package["accepted_report"]),
            }
        if package["downloaded_at"] is None:
            raise HTTPException(409, detail="外送包尚未下载，不能形成复查结论")
        acceptance = _acceptance(conn, package)
        if not acceptance["ready"]:
            raise HTTPException(409, detail={
                "message": "存在不能进入复查结论的检查项，请先补签更正件",
                "pending": acceptance["pending"],
            })
        now = _stamp()
        for item in _items(conn, package["id"]):
            conn.execute("UPDATE items SET accepted_at=?, state='accepted' WHERE id=?",
                         (now, item["id"]))
        snapshot = _decode(package["as_delivered"])
        report = {
            "package_no": package["package_no"],
            "supervise_id": package["supervise_id"],
            "supervise_ref": package["supervise_ref"],
            "institution": package["institution"],
            "purpose": package["purpose"],
            "accepted_at": now,
            "actor": payload.actor,
            "remark": payload.remark,
            "received": {
                "downloaded_at": snapshot["downloaded_at"] if snapshot else None,
                "items": [
                    {
                        "item_no": entry["item_no"],
                        "attachment_no": entry["attachment_no"],
                        "attachment_version": entry["attachment_version"],
                    }
                    for entry in (snapshot or {}).get("items", [])
                ],
            },
            "accepted_items": [
                {
                    "item_no": item["item_no"],
                    "check_item": item["check_item"],
                    "elevator_code": item["elevator_code"],
                    "attachment_no": item["current_attachment_no"],
                    "attachment_version": item["current_attachment_version"],
                    "receipt_no": _valid_receipt(
                        conn, package["id"], item["item_no"],
                        item["current_attachment_no"],
                        item["current_attachment_version"],
                    )["receipt_no"],
                    "signed_at": _valid_receipt(
                        conn, package["id"], item["item_no"],
                        item["current_attachment_no"],
                        item["current_attachment_version"],
                    )["signed_at"],
                    "corrected": bool(item["correction_at"]),
                }
                for item in _items(conn, package["id"])
            ],
            "pending": [],
        }
        conn.execute(
            "UPDATE packages SET state='accepted', accepted_at=?, accepted_report=? "
            "WHERE id=?",
            (now, json.dumps(report, ensure_ascii=False), package["id"]),
        )
        _record(conn, package["id"], "accepted", report, actor=payload.actor)
        view = _package_view(conn, conn.execute(
            "SELECT * FROM packages WHERE id=?", (package["id"],)
        ).fetchone())
        return {"ok": True, "already_accepted": False, "package": view,
                "accepted_report": report}


@router.get("/packages/{ref}/export")
def export_package(ref: str):
    """导出核对表：并列“机构当时收到的附件”与“本轮最终认可的附件”。"""
    with database() as conn:
        package = _find_package(conn, ref)
        snapshot = _decode(package["as_delivered"]) or {}
        received = {
            entry["item_no"]: entry for entry in snapshot.get("items", [])
        }
        output = io.StringIO()
        output.write("﻿")
        writer = csv.writer(output, lineterminator="\n")
        writer.writerow([
            "外送包编号", "检查项序号", "检查项", "电梯编号",
            "当时收到附件编号", "当时收到附件版本",
            "本轮认可附件编号", "本轮认可附件版本",
            "有效回单编号", "签收时间", "是否更正", "可否进入复查结论",
        ])
        for item in _items(conn, package["id"]):
            valid = _valid_receipt(
                conn, package["id"], item["item_no"],
                item["current_attachment_no"], item["current_attachment_version"],
            )
            entry = received.get(item["item_no"], {})
            writer.writerow([
                package["package_no"], item["item_no"], item["check_item"],
                item["elevator_code"],
                entry.get("attachment_no", item["original_attachment_no"]),
                entry.get("attachment_version", item["original_attachment_version"]),
                item["current_attachment_no"] if valid else "",
                item["current_attachment_version"] if valid else "",
                valid["receipt_no"] if valid else "",
                valid["signed_at"] if valid else "",
                "是" if item["correction_at"] else "否",
                "是" if valid else "否（待补签）",
            ])
        return StreamingResponse(
            iter([output.getvalue()]),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition":
                     f'attachment; filename="{package["package_no"]}-review.csv"'},
        )


# ---------------------------------------------------------------------------
# 原办理（监察单）上的外送交接
# ---------------------------------------------------------------------------
@supervise_router.post("/{entry_id}/handovers", status_code=201)
def create_supervise_handover(entry_id: int, payload: PackageCreate):
    """在监察单原办理上建立外送包：自动绑定该监察单，外送机构据此下载复查材料。"""
    supervise = store.find("supervise", entry_id)
    if supervise is None:
        raise HTTPException(404, detail=f"监察单 {entry_id} 不存在或已归档")
    bound = payload.model_copy(update={
        "supervise_id": entry_id,
        "supervise_ref": payload.supervise_ref or supervise.get("任务编号"),
    })
    return create_package(bound)


@supervise_router.get("/{entry_id}/handovers")
def supervise_handovers(entry_id: int):
    """在监察单原办理上查看外送包，并列出尚待核对的更正项。"""
    supervise = store.find("supervise", entry_id)
    if supervise is None:
        raise HTTPException(404, detail=f"监察单 {entry_id} 不存在或已归档")
    with database() as conn:
        rows = conn.execute(
            "SELECT * FROM packages WHERE supervise_id=? ORDER BY id DESC",
            (entry_id,),
        ).fetchall()
        packages = []
        pending_all: list[dict[str, Any]] = []
        for row in rows:
            pending = _pending_corrections(conn, row)
            acceptance = _acceptance(conn, row)
            packages.append({
                "id": row["id"],
                "package_no": row["package_no"],
                "institution": row["institution"],
                "purpose": row["purpose"],
                "state": row["state"],
                "state_label": PACKAGE_STATE_LABELS.get(row["state"], row["state"]),
                "downloaded_at": row["downloaded_at"],
                "accepted_at": row["accepted_at"],
                "pending_corrections": pending,
                "acceptance_ready": acceptance["ready"],
                "operable_count": acceptance["operable_count"],
                "total_count": acceptance["total_count"],
            })
            for entry in pending:
                pending_all.append({
                    "package_no": row["package_no"],
                    "institution": row["institution"],
                    **entry,
                })
        return {
            "supervise_id": entry_id,
            "supervise_ref": supervise.get("任务编号"),
            "supervise": supervise,
            "packages": packages,
            "pending_corrections": pending_all,
        }
