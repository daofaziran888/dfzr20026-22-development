"""外送包交接：下载、签收、撤回更正、离线补交、重发回单与最终核对。"""
import os
import tempfile
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

SUPERVISE_URL = "/api/supervise/1/handovers"


def _package(items=None):
    return {
        "institution": "市特种设备检验院",
        "purpose": "年检受理",
        "items": items or [
            {
                "item_no": "1",
                "check_item": "限速器动作速度",
                "elevator_code": "TJ-20230001",
                "attachment_no": "ATT-1",
                "attachment_version": 1,
            },
            {
                "item_no": "2",
                "check_item": "制动器间隙",
                "elevator_code": "TJ-20230001",
                "attachment_no": "ATT-2",
                "attachment_version": 1,
                # 监察员发现的错梯附件：来源是另一台梯。
                "attachment_elevator_code": "TJ-20230002",
            },
        ],
    }


class HandoverTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.mkdtemp()
        os.environ["WORKBENCH_DB"] = str(Path(temp) / "workbench.sqlite3")
        os.environ["HANDOVER_DB"] = str(Path(temp) / "handover.sqlite3")
        from app.main import app
        self.client = TestClient(app)
        resp = self.client.post(SUPERVISE_URL, json=_package())
        self.assertEqual(resp.status_code, 201, resp.text)
        self.package = resp.json()
        self.ref = self.package["package_no"]
        resp = self.client.get(f"/api/handover/packages/{self.ref}/download")
        self.assertEqual(resp.status_code, 200, resp.text)

    # --- helpers ---------------------------------------------------------
    def receipt(self, item_no, receipt_no, attachment_no, version,
                signed_at, channel="online", replay=False):
        return {
            "item_no": item_no, "receipt_no": receipt_no,
            "attachment_no": attachment_no, "attachment_version": version,
            "signed_at": signed_at,
        }

    def submit(self, receipts, channel="online", replay=False):
        return self.client.post(
            f"/api/handover/packages/{self.ref}/receipts",
            json={"receipts": receipts, "channel": channel, "replay": replay},
        )

    def withdraw(self, item_no="2", **payload):
        body = {"reason": "附件来自另一台梯", "attachment_no": "ATT-2B",
                "attachment_version": 2, "elevator_code": "TJ-20230001"}
        body.update(payload)
        return self.client.post(
            f"/api/handover/packages/{self.ref}/items/{item_no}/withdraw",
            json=body,
        )

    def detail(self):
        return self.client.get(f"/api/handover/packages/{self.ref}").json()

    def accept(self):
        return self.client.post(f"/api/handover/packages/{self.ref}/accept", json={})

    # --- scenarios -------------------------------------------------------
    def test_correction_first_then_old_receipt_on_wrong_elevator(self):
        # 监察员在第二项回单到达前撤回错梯附件并补发更正件。
        rejected = self.withdraw(elevator_code="TJ-20230002")  # 更正件也来自错梯
        self.assertEqual(rejected.status_code, 422)
        # 正确来源电梯的更正件。
        resp = self.withdraw(elevator_code="TJ-20230001")
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertEqual(resp.json()["pending_corrections"][0]["attachment_no"], "ATT-2B")
        # 第一项有效签收。
        resp = self.submit([self.receipt(
            "1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00")])
        self.assertEqual(resp.status_code, 200, resp.text)
        # 在途回单后来才到：签的是旧件 ATT-2 v1，只能登记为历史事实。
        resp = self.submit([self.receipt(
            "2", "R-2-OLD", "ATT-2", 1, "2026-12-07T10:00:00+00:00")])
        self.assertEqual(resp.status_code, 200, resp.text)
        receipts = {r["receipt_no"]: r for r in resp.json()["receipts"]}
        self.assertEqual(receipts["R-2-OLD"]["state"], "superseded")
        self.assertEqual(receipts["R-1"]["state"], "valid")
        # 第一项不能被作废；第二项不能凭已撤附件形成结论。
        package = self.detail()
        item1 = next(i for i in package["items"] if i["item_no"] == "1")
        item2 = next(i for i in package["items"] if i["item_no"] == "2")
        self.assertTrue(item1["has_valid_receipt"])
        self.assertEqual(item1["accepted_attachment_no"], None)
        self.assertFalse(item2["has_valid_receipt"])
        self.assertEqual(item2["state"], "pending_correction")
        self.assertEqual(
            package["received"]["items"][1]["attachment_no"], "ATT-2"
        )
        self.assertEqual(
            package["pending_corrections"][0]["attachment_no"], "ATT-2B"
        )
        # 结论不成立。
        resp = self.accept()
        self.assertEqual(resp.status_code, 409)
        self.assertEqual(resp.json()["detail"]["pending"][0]["item_no"], "2")
        # 补签更正件后两项都可办。
        resp = self.submit([self.receipt(
            "2", "R-2-NEW", "ATT-2B", 2, "2026-12-07T11:00:00+00:00")])
        self.assertEqual(resp.status_code, 200, resp.text)
        resp = self.accept()
        self.assertEqual(resp.status_code, 200, resp.text)
        report = resp.json()["accepted_report"]
        self.assertEqual(len(report["accepted_items"]), 2)
        self.assertEqual(report["accepted_items"][0]["attachment_no"], "ATT-1")
        self.assertEqual(report["accepted_items"][1]["attachment_no"], "ATT-2B")
        self.assertEqual(report["received"]["items"][1]["attachment_no"], "ATT-2")

    def test_receipt_first_then_correction_invalidates_only_second_item(self):
        # 两张回单按真实签收时间先后（不同时间）到达。
        resp = self.submit([
            self.receipt("1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00"),
            self.receipt("2", "R-2-OLD", "ATT-2", 1, "2026-12-07T09:30:00+00:00"),
        ])
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertEqual(len(resp.json()["created"]), 2)
        # 更正后到：旧回单转为 superseded，第一项保持有效。
        resp = self.withdraw(elevator_code="TJ-20230001")
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertEqual(resp.json()["pending_corrections"][0]["item_no"], "2")
        package = resp.json()["package"]
        receipts = {r["receipt_no"]: r for r in package["receipts"]}
        self.assertEqual(receipts["R-1"]["state"], "valid")
        self.assertEqual(receipts["R-2-OLD"]["state"], "superseded")
        item1 = next(i for i in package["items"] if i["item_no"] == "1")
        self.assertTrue(item1["has_valid_receipt"])
        self.assertEqual(item1["state"], "needs_check")
        # 补签更正件后可形成结论。
        self.submit([self.receipt(
            "2", "R-2-NEW", "ATT-2B", 2, "2026-12-07T12:00:00+00:00")])
        resp = self.accept()
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertFalse(resp.json()["already_accepted"])

    def test_offline_reconnect_returns_signing_facts_and_pending_corrections(self):
        # 机构离线期间已签旧件；监察员在本轮已撤回第二项附件。
        resp = self.withdraw(elevator_code="TJ-20230001")
        self.assertEqual(resp.status_code, 200, resp.text)
        resp = self.client.post(
            f"/api/handover/packages/{self.ref}/receipts/offline",
            json={
                "channel": "online",
                "receipts": [
                    self.receipt("1", "R-1", "ATT-1", 1,
                                 "2026-12-07T08:00:00+00:00"),
                    self.receipt("2", "R-2-OLD", "ATT-2", 1,
                                 "2026-12-07T08:10:00+00:00"),
                ],
            },
        )
        self.assertEqual(resp.status_code, 200, resp.text)
        body = resp.json()
        self.assertEqual(body["package"]["receipts"][0]["channel"], "offline")
        self.assertEqual(body["existing"], [])
        # 真实签收事实：第一项有效，第二项仅历史事实。
        states = {r["receipt_no"]: r["state"] for r in body["receipts"]}
        self.assertEqual(states["R-1"], "valid")
        self.assertEqual(states["R-2-OLD"], "superseded")
        # 原办理上能找到尚待核对的更正项。
        resp = self.client.get(SUPERVISE_URL)
        self.assertEqual(resp.status_code, 200, resp.text)
        pending = resp.json()["pending_corrections"]
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["item_no"], "2")
        self.assertEqual(pending[0]["attachment_no"], "ATT-2B")
        self.assertEqual(pending[0]["attachment_version"], 2)

    def test_replay_original_receipts_is_idempotent_and_keeps_facts(self):
        resp = self.submit([
            self.receipt("1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00"),
        ])
        self.assertEqual(resp.status_code, 200, resp.text)
        before = self.detail()
        resp = self.submit([
            self.receipt("1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00"),
            self.receipt("2", "R-2", "ATT-2", 1, "2026-12-07T09:30:00+00:00"),
        ], replay=True)
        self.assertEqual(resp.status_code, 409)  # R-2 未曾交回，不能按重发
        resp = self.submit([
            self.receipt("1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00"),
        ], replay=True)
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertEqual(resp.json()["existing"], ["R-1"])
        self.assertEqual(resp.json()["created"], [])
        after = self.detail()
        self.assertEqual(len(after["receipts"]), len(before["receipts"]))
        self.assertEqual(after["receipts"][0]["signed_at"],
                         "2026-12-07T09:00:00+00:00")
        # 回单编号不能改绑到另一项。
        resp = self.submit([
            self.receipt("2", "R-1", "ATT-2", 1, "2026-12-07T09:30:00+00:00"),
        ])
        self.assertEqual(resp.status_code, 409)

    def test_cannot_sign_before_download_and_cannot_withdraw_without_download(self):
        resp = self.client.post(SUPERVISE_URL, json=_package())
        ref = resp.json()["package_no"]
        resp = self.client.post(
            f"/api/handover/packages/{ref}/receipts",
            json={"receipts": [self.receipt(
                "1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00")]},
        )
        self.assertEqual(resp.status_code, 409)
        resp = self.client.post(
            f"/api/handover/packages/{ref}/items/1/withdraw",
            json={"reason": "错梯", "attachment_no": "X", "attachment_version": 2},
        )
        self.assertEqual(resp.status_code, 409)

    def test_rejects_wrong_elevator_correction_and_same_version(self):
        wrong = self.withdraw(elevator_code="TJ-20230002")
        self.assertEqual(wrong.status_code, 422)
        same = self.withdraw(attachment_no="ATT-2", attachment_version=1)
        self.assertEqual(same.status_code, 422)

    def test_export_distinguishes_received_from_accepted(self):
        self.submit([
            self.receipt("1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00"),
            self.receipt("2", "R-2-OLD", "ATT-2", 1, "2026-12-07T09:30:00+00:00"),
        ])
        self.withdraw(elevator_code="TJ-20230001")
        resp = self.client.get(f"/api/handover/packages/{self.ref}/export")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("text/csv", resp.headers["content-type"])
        text = resp.content.decode("utf-8-sig")
        self.assertIn("当时收到附件编号", text.splitlines()[0])
        self.assertIn("本轮认可附件编号", text.splitlines()[0])
        self.assertIn("ATT-2", text)
        self.assertIn("否（待补签）", text)

    def test_download_is_stable_after_correction(self):
        first = self.client.get(f"/api/handover/packages/{self.ref}/download").json()
        self.withdraw(elevator_code="TJ-20230001")
        again = self.client.get(f"/api/handover/packages/{self.ref}/download").json()
        self.assertEqual(first["received"], again["received"])
        self.assertEqual(again["received"]["items"][1]["attachment_no"], "ATT-2")

    def test_receipt_for_foreign_attachment_is_stale(self):
        resp = self.submit([self.receipt(
            "1", "R-1-X", "ATT-9", 1, "2026-12-07T09:00:00+00:00")])
        self.assertEqual(resp.status_code, 200, resp.text)
        entry = resp.json()["receipts"][0]
        self.assertEqual(entry["state"], "stale")
        acceptance = resp.json()["acceptance"]
        self.assertFalse(acceptance["ready"])
        self.assertFalse(acceptance["items"][0]["operable"])

    def test_replay_after_acceptance_keeps_report(self):
        self.submit([
            self.receipt("1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00"),
            self.receipt("2", "R-2", "ATT-2", 1, "2026-12-07T10:00:00+00:00"),
        ])
        accepted = self.accept()
        self.assertEqual(accepted.status_code, 200, accepted.text)
        report = accepted.json()["accepted_report"]
        resp = self.submit([
            self.receipt("1", "R-1", "ATT-1", 1, "2026-12-07T09:00:00+00:00"),
            self.receipt("2", "R-2", "ATT-2", 1, "2026-12-07T10:00:00+00:00"),
        ], replay=True)
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertEqual(resp.json()["created"], [])
        self.assertEqual(resp.json()["package"]["accepted_report"], report)
        # 认可后不能新增签收，也不能再撤回附件。
        resp = self.submit([self.receipt(
            "1", "R-1B", "ATT-1", 1, "2026-12-07T09:00:00+00:00")])
        self.assertEqual(resp.status_code, 409)
        resp = self.withdraw(elevator_code="TJ-20230001")
        self.assertEqual(resp.status_code, 409)

    def test_package_rejects_unknown_elevator_and_missing_supervise(self):
        items = _package()["items"]
        items[0]["elevator_code"] = "TJ-99999999"
        resp = self.client.post(SUPERVISE_URL, json=_package(items))
        self.assertEqual(resp.status_code, 422)
        resp = self.client.post("/api/handover/packages", json={
            "institution": "某机构",
            "items": _package()["items"],
        })
        self.assertEqual(resp.status_code, 422)


if __name__ == "__main__":
    unittest.main()
