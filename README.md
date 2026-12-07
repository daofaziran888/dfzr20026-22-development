# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 外送包交接

监察单除 CSV 导出外，还可按实际外送包供外部机构下载复查材料并交回签收结果。
每次下载都返回首次下载时冻结的清单（“机构当时收到了什么”），之后监察员撤回错梯
附件、补发更正件不会改变该快照；最终认可另记（“本轮最终认可什么”）。

```sh
# 在原监察单办理上创建外送包（也可 POST /api/handover/packages 并指定 supervise_id）
curl -X POST http://127.0.0.1:8000/api/supervise/1/handovers -H 'Content-Type: application/json' -d '{
  "institution":"市特种设备检验院",
  "items":[
    {"item_no":"1","check_item":"限速器动作速度","elevator_code":"TJ-20230001","attachment_no":"ATT-1","attachment_version":1},
    {"item_no":"2","check_item":"制动器间隙","elevator_code":"TJ-20230001","attachment_no":"ATT-2","attachment_version":1,"attachment_elevator_code":"TJ-20230002"}
  ]}'
# 机构下载（json 或 format=csv）；同一包重复下载内容不变
curl 'http://127.0.0.1:8000/api/handover/packages/PKG-xxx/download?format=csv'
# 交回签收（可批量）；签名时间按机构实际签收时间填写
curl -X POST http://127.0.0.1:8000/api/handover/packages/PKG-xxx/receipts \
  -H 'Content-Type: application/json' \
  -d '{"receipts":[{"item_no":"1","receipt_no":"R-1","attachment_no":"ATT-1","attachment_version":1,"signed_at":"2026-12-07T09:00:00+08:00"}]}'
# 监察员撤回第二项错梯附件并补发更正件（更正件来源电梯必须与检查项一致）
curl -X POST http://127.0.0.1:8000/api/handover/packages/PKG-xxx/items/2/withdraw \
  -H 'Content-Type: application/json' \
  -d '{"reason":"附件来自另一台梯","attachment_no":"ATT-2B","attachment_version":2,"elevator_code":"TJ-20230001"}'
# 离线机构重连后按原包补交真实签收事实，响应返回尚待补签的更正项
curl -X POST http://127.0.0.1:8000/api/handover/packages/PKG-xxx/receipts/offline \
  -H 'Content-Type: application/json' \
  -d '{"channel":"offline","receipts":[{"item_no":"2","receipt_no":"R-2-OLD","attachment_no":"ATT-2","attachment_version":1,"signed_at":"2026-12-07T10:00:00+08:00"},{"item_no":"2","receipt_no":"R-2-NEW","attachment_no":"ATT-2B","attachment_version":2,"signed_at":"2026-12-07T12:00:00+08:00"}]}'
# 重发原包回单：只做幂等校验，不改动已登记签收事实
curl -X POST http://127.0.0.1:8000/api/handover/packages/PKG-xxx/receipts \
  -H 'Content-Type: application/json' -d '{"replay":true,"receipts":[{"item_no":"1","receipt_no":"R-1","attachment_no":"ATT-1","attachment_version":1,"signed_at":"2026-12-07T09:00:00+08:00"}]}'
# 核对年检受理实际可办的检查项，再形成复查结论
curl http://127.0.0.1:8000/api/handover/packages/PKG-xxx/acceptance
curl -X POST http://127.0.0.1:8000/api/handover/packages/PKG-xxx/accept -H 'Content-Type: application/json' -d '{}'
# 核对表并列出“当时收到 / 本轮认可”的附件编号及版本
curl 'http://127.0.0.1:8000/api/handover/packages/PKG-xxx/export'
```

对已撤回附件的回单只登记为 `superseded` 历史事实，不会让第一项的有效签收作废；
缺少当前附件版本有效签收的检查项不能进入复查结论（`accept` 返回 409 并列出待补签项）。
原监察单上的交接可通过 `GET /api/supervise/{id}/handovers` 查看。交接数据保存在
`backend/runtime/handover.sqlite3`（可用 `HANDOVER_DB` 覆盖）。

