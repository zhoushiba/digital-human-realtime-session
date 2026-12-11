# digital-human-realtime-session

一句话定位：用**原生 WebSocket + 会话状态机 + 事件序号**，把数字人的 `thinking / speaking / idle / interrupted` 状态低延迟、跨端一致地推给前端，并支持心跳保活、断线重连补发、会话级消息路由。HTTP 只做控制面，状态广播走数据面。

技术栈：Python 3.11 + FastAPI + SQLAlchemy 2.0 + SQLite，零构建、零 Docker、默认无 Redis 依赖。

## 版本

当前版本：**v1.0.0**（2026-12-11）。版本号见 [`VERSION`](./VERSION)，变更记录见 [`CHANGELOG.md`](./CHANGELOG.md)。

---

## 1. 架构

```
                HTTP 控制面 /api/v1                     WS 数据面 /ws/{session_id}
 ┌──────────────┐   POST /sessions/{id}/state   ┌────────────────────────────────────┐
 │ LLM/TTS worker│ ────────────────────────────► │  session_service（状态机唯一入口）   │
 │ 管理后台/测试 │   POST /close、GET /events     │  1) 校验状态机 / ended / expected   │
 └──────────────┘                               │  2) 同事务: last_seq+1 + 写 rt_events│
                                                └──────────────┬─────────────────────┘
                                                               │ EventBus.publish(channel)
                                                               ▼
                                         ┌──────────────────────────────────────────┐
                                         │ ConnectionManager（会话房间）              │
                                         │ 每连接: asyncio.Queue(maxsize=64)         │
                                         │        + 独立 writer task                 │
                                         │ 广播 = put_nowait，队列满丢弃并计数       │
                                         │ （慢客户端绝不阻塞广播）                   │
                                         └──────────────┬───────────────────────────┘
                                                        │ 多端扇出
                                        ┌───────────────┼───────────────┐
                                        ▼               ▼               ▼
                                     浏览器 A        浏览器 B         其他端
```

- **控制面**：HTTP `POST /sessions/{id}/state` 模拟 LLM/TTS worker 上报；与 WS 的 `state.set` 复用同一个 service 函数，状态机只有这一个入口。
- **数据面**：WS 建连先拿 `state.snapshot`（含当前 `state` 与 `last_seq`）；之后只接收增量事件；断线重连用 `resume{after_seq}` 从 DB 补发遗漏事件。
- **一致性**：每个状态事件在会话内单调递增（`last_seq + 1`，DB 唯一约束兜底），客户端只认 seq，不依赖到达顺序。
- **EventBus**：默认 `InMemoryEventBus`（进程内直连，无序列化）；`RedisEventBus` 已留代码但未启用（本机未安装 redis，只在 `RT_REDIS_URL` 非空且 import 成功时构造）。
- **心跳**：连接收到任何消息刷新 `last_seen`；后台任务每 `RT_HEARTBEAT_SWEEP_SECONDS` 扫描，超过 `RT_HEARTBEAT_SECONDS` 未活跃的连接 `close(4408)` 并清理。

## 2. 目录结构

```
digital-human-realtime-session/
├── README.md
├── VERSION
├── CHANGELOG.md
├── LICENSE
├── .gitignore
└── backend/
    ├── requirements.txt
    ├── pytest.ini
    ├── app/
    │   ├── main.py              # 应用入口、lifespan（建表+心跳）、/healthz、/demo
    │   ├── config.py            # dataclass + RT_ 环境变量
    │   ├── database.py          # 懒引擎、自动建 data/、测试可重置
    │   ├── models.py            # rt_sessions / rt_events / rt_connections
    │   ├── schemas.py           # HTTP 入参 + {"code":0,"message":"ok","data":...}
    │   ├── errors.py            # AppError 子类 + 全局异常处理器
    │   ├── core/state_machine.py# 状态迁移唯一规则
    │   ├── ws/protocol.py       # 信封、客户端报文解析
    │   ├── ws/manager.py        # 连接房间、队列/writer、心跳、EventBus
    │   ├── ws/endpoint.py       # /ws/{session_id}、state.set/ping/resume/presence
    │   └── api/sessions.py      # service + /api/v1 路由
    ├── static/demo.html         # 纯原生 JS 演示页（无构建、无 CDN）
    └── tests/
        ├── conftest.py          # 临时 SQLite + 重置单例 + TestClient
        └── test_ws.py           # 15 个测试：状态机/广播/resume/心跳/背压...
```

## 3. 数据模型

| 表 | 关键字段 | 说明 |
| --- | --- | --- |
| `rt_sessions` | `id`(uuid4), `biz_type`, `title`, `state`, `owner_id`, `meta_json`, `last_seq`, `created_at`, `ended_at` | 会话主体；`last_seq` 是 seq 分配基准 |
| `rt_events` | `id`(自增), `session_id`(索引), `seq`, `type`, `payload_json`, `created_by`, `created_at` | 事件流；唯一约束 `(session_id, seq)` |
| `rt_connections` | `id`, `session_id`, `conn_id`(unique), `client_id`, `connected_at`, `last_seen_at`, `disconnected_at` | 连接生命周期，排查/观测用 |

## 4. 状态机

```mermaid
stateDiagram-v2
    [*] --> idle
    idle --> thinking
    thinking --> speaking
    thinking --> idle
    speaking --> idle
    speaking --> interrupted
    interrupted --> idle
    interrupted --> thinking
    idle --> ended
    thinking --> ended
    speaking --> ended
    interrupted --> ended
    ended --> [*]
```

规则（`app/core/state_machine.py`）：

- 允许：`idle→thinking`；`thinking→speaking|idle`；`speaking→idle|interrupted`；`interrupted→idle|thinking`；**任意非 ended → ended**。
- `ended` 是终态：任何从 `ended` 出发的迁移（包括 `ended→ended`）都非法，HTTP 409 / WS `error(conflict)`。
- 同状态重复设置：**幂等允许**，不写事件、不广播（`idle→idle` 等）。
- 其他非法迁移：`InvalidTransition` → HTTP 409，WS 回 `error{code:"invalid_transition"}`，且**状态不变**。
- HTTP/WS 共用 `change_session_state()`，WS 的 `state.set` 只是同一函数的另一个入口。

## 5. 协议

### 5.1 信封（所有事件统一）

```json
{"v": 1, "type": "state.changed", "sid": "<session_id>", "seq": 3, "ts": 1796986718196, "data": {...}}
```

`seq` 为事件序号；`presence / pong / error / resume.done` 这类瞬态消息 `seq` 为 `null`。

### 5.2 客户端 → 服务端（`/ws/{session_id}?client_id=xxx&token=xxx`）

| type | data | 说明 |
| --- | --- | --- |
| `state.set` | `{"state":"thinking","reason":"LLM 开始生成","payload":{},"expected_state":null}` | 与 HTTP 控制面同一 service；成功广播 `state.changed`，非法只回给发起者 `error` |
| `ping` | `{"ts": 1796986718196}` | 回 `pong`，`data.ts` 回显客户端 ts，并刷新心跳 |
| `resume` | `{"after_seq": 12}` | 从 DB 补发 `seq > 12` 的事件（最多 `RT_EVENT_REPLAY_LIMIT` 条），最后回 `resume.done` |
| `presence.get` | `{}` | 回 `presence{online:n}` |

### 5.3 服务端 → 客户端

| type | data | 何时发送 |
| --- | --- | --- |
| `state.snapshot` | `{"state":"idle","session":{...}}` | 建连后第一条，`seq=last_seq` |
| `state.changed` | `{"state":"speaking","from":"thinking","reason":"...","payload":{},"by":"api","ts":...}` | 状态变更广播，带宽 `seq` |
| `session.ended` | `{"state":"ended","from":"speaking","reason":"...","by":"api","ts":...}` | `POST /close` 广播，带宽 `seq` |
| `event.replay` | 事件对象 `{"id","seq","type","payload","created_by","created_at"}` | 响应 `resume`，外层 `seq` 为事件 seq |
| `resume.done` | `{"replayed":3,"last_seq":5}` | resume 补发完成 |
| `presence` | `{"online":2}` | 有人上线/下线/心跳超时清理 |
| `pong` | `{"ts":客户端ts,"server_ts":服务端毫秒}` | 响应 ping |
| `error` | `{"code":"invalid_transition","message":"非法状态转换: speaking -> thinking"}` | 只发给发起非法请求的连接 |

关闭码：`4404` 会话不存在；`4408` 心跳超时；`1000` 正常关闭。鉴权占位：`token` 非空标记 `token`，为空标记 `anonymous`（生产环境在此校验，失败应 `close(4401)`）。

## 6. HTTP API（前缀 `/api/v1`，统一响应 `{"code":0,"message":"ok","data":...}`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/sessions` | 创建会话，`state=idle`、`last_seq=0` |
| GET | `/api/v1/sessions/{id}` | 会话详情 + 最近 20 条 `recent_events` |
| POST | `/api/v1/sessions/{id}/state` | 控制面设置状态；`expected_state` 不匹配 → 409（乐观并发） |
| GET | `/api/v1/sessions/{id}/events?after_seq=0&limit=100` | HTTP 兜底回放，按 seq 升序 |
| POST | `/api/v1/sessions/{id}/close` | 置 `ended`、写事件并广播 |
| GET | `/healthz` | 存活检查（含当前 WS 连接数） |
| GET | `/demo` | 演示页（`FileResponse`，路径相对 `__file__`） |

错误信封：`{"code": <http_status>, "message": "...", "data": {"error": "<错误码>", ...}}`，如 409 的 `data.error="conflict"`。

## 7. 运行与测试

```powershell
cd backend

python -m pytest -q                       # 全部测试
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
# 浏览器打开 http://127.0.0.1:8000/demo  （API 文档：http://127.0.0.1:8000/docs）
```

环境变量（前缀 `RT_`，见 `app/config.py`）：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `RT_DATABASE_URL` | `sqlite:///./data/realtime.db` | 启动自动建表、自动建 `data/` |
| `RT_HEARTBEAT_SECONDS` | `30` | 连接最大空闲秒数 |
| `RT_HEARTBEAT_SWEEP_SECONDS` | `5` | 后台扫描周期 |
| `RT_EVENT_REPLAY_LIMIT` | `200` | 单次 resume 最多补发条数 |
| `RT_REDIS_URL` | 空 | 非空且已装 redis 时启用 `RedisEventBus`，否则自动回退 InMemory |

## 8. 真实跑过的结果（本机实测，2026-12-11，Windows / Python 3.11.9）

**测试** `cd backend; python -m pytest -q`：

```
...............                                                          [100%]
15 passed, 1 warning in 2.88s
```

覆盖：创建会话、snapshot、WS 合法/非法迁移、双连接广播、resume 补发、HTTP 控制面一致 + `expected_state` 409、非法状态值 422、`is_expired` 单测、close 后 ended/再设置 409、心跳 4408 集成、ping/pong/presence、未知会话 4404、慢客户端背压丢消息、EventBus、状态机规则。唯一 warning 来自 starlette TestClient 内部 `anyio.abc.BlockingPortal` 的 DeprecationWarning，与本项目代码无关。

**真实 WebSocket 冒烟**：`python -m uvicorn app.main:app --port 8765` 后，用 `httpx + websockets` 作为真实客户端（非 TestClient）跑通：

```
healthz {'status': 'ok', 'service': 'realtime-session', 'connections': 0}
POST /sessions 200 state= idle last_seq= 0
WS snapshot state.snapshot state= idle seq= 0
WS presence online= 1
WS pong {'ts': 123, 'server_ts': 1796986718196}
WS state.set -> thinking seq= 1
WS idempotent state.set: no state.changed, pong.ts = 4
HTTP expected_state -> 200 speaking
WS broadcast from HTTP -> speaking seq= 2
WS illegal transition -> invalid_transition | 非法状态转换: speaking -> thinking
WS resume replayed seqs= [1, 2] done= {'replayed': 2, 'last_seq': 2}
HTTP close -> 200 ended session.ended
HTTP state after ended -> 409 {'error': 'conflict', 'session_id': '7cf64bae-...', 'state': 'ended'}
GET detail state= ended recent_events= 3
HTTP events after_seq=1 -> [2, 3]
GET /demo -> 200 bytes= 10987 has_ws_js= True
WS unknown session closed code= 4404
```

## 9. 手动验证方法

**浏览器 demo**（推荐，最直观）：

1. `cd backend; python -m uvicorn app.main:app --port 8000`
2. 开两个标签页访问 `http://127.0.0.1:8000/demo`，都点「创建会话」拿到同一个 `session_id`（或手动复制），点「连接」。
3. 任一侧点 `thinking / speaking / idle / interrupted`，另一侧应立即收到 `state.changed`，在线人数显示 2；失败会显示 `invalid_transition`。
4. 关闭一端网络/刷新页面，demo 会自动重连并 `resume` 补发断线期间事件；点「关闭会话」后状态变 `ended`，再点状态按钮会收到 `conflict` 错误。
5. 也可以只保留一个连接，用 `curl.exe` 调 HTTP 控制面，观察 WS 端收到广播。

**wscat**（需要网络，仅作可选方式）：

```powershell
npx wscat -c "ws://127.0.0.1:8000/ws/<session_id>?client_id=me"
# 先收到 state.snapshot；粘贴：
{"v":1,"type":"state.set","ts":0,"data":{"state":"thinking","reason":"wscat"}}
{"v":1,"type":"ping","ts":1796986718196,"data":{"ts":1796986718196}}
{"v":1,"type":"resume","data":{"after_seq":0}}
```

**curl.exe（PowerShell 里必须用 curl.exe，避免 curl 别名）**：

```powershell
curl.exe -X POST http://127.0.0.1:8000/api/v1/sessions -H "Content-Type: application/json" -d '{\"title\":\"demo\"}'
curl.exe -X POST http://127.0.0.1:8000/api/v1/sessions/<sid>/state -H "Content-Type: application/json" -d '{\"state\":\"thinking\",\"expected_state\":\"idle\"}'
```

## 10. 生产化要补什么

1. **多实例广播**：`EventBus` 换成 Redis pub/sub（代码已留 `RedisEventBus`），每实例只订阅本地有连接的 session channel；在线人数需 Redis Set 等共享存储，否则单实例内存房间会不一致。
2. **鉴权与租户隔离**：token 现在是占位。生产要校验 JWT/短期票据、校验 session 级 ACL（owner/租户），失败 `close(4401)`；HTTP 控制面同样要做鉴权与接口级限流。
3. **消息持久化与增长治理**：`rt_events` 会无限增长，需要保留策略/分区/归档；`resume` 窗口有限（`RT_EVENT_REPLAY_LIMIT`），更久的断线应改为「快照 + 增量」或让客户端重新拉全量。
4. **可靠投递（Outbox）**：DB 提交与广播不是原子的，进程崩溃可能丢掉一次广播；用 outbox 表 + 后台投递器/消费者补发，客户端靠 seq 去重，语义是 at-least-once。
5. **限流与背压指标**：单连接消息速率、状态变更 QPS、`manager.dropped` 慢客户端丢弃数、队列深度、广播延迟都要进监控（Prometheus/Grafana），否则慢客户端只能被动丢消息。
6. **TLS / 反向代理**：上线走 `wss://`；Nginx/ALB 需正确配置 `Upgrade`/`Connection`、`proxy_read_timeout` 与 idle timeout，并注意多 worker（`uvicorn --workers>1`）下内存房间不共享。
7. **可观测性与数据清理**：会话结束后清理/归档 `rt_connections`；记录 seq 冲突、resume 次数、心跳超时率；状态事件加 trace_id 便于端到端排查。
8. **幂等**：HTTP 控制面支持 `Idempotency-Key`，防止 worker 重试导致重复事件；状态变更再加一层 DB 行锁/乐观锁（`last_seq` 条件更新）。

## 11. 许可证

本项目采用 [MIT License](./LICENSE)，Copyright (c) 2026 zhoushiba。
