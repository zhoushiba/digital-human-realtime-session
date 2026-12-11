"""实时会话参考服务测试：HTTP 控制面 + WS 数据面 + 状态机 + 心跳/背压。"""
from __future__ import annotations

import asyncio
import threading
import time

import pytest
from starlette.testclient import WebSocketTestSession
from starlette.websockets import WebSocketDisconnect

from app.core.state_machine import can_transition, InvalidTransition
from app.ws.manager import InMemoryEventBus, get_event_bus, is_expired, reset_event_bus


# ---------- 测试辅助 ----------
def recv_json(ws: WebSocketTestSession, timeout: float = 3.0) -> dict:
    """TestClient 的 receive 没有超时，这里用守护线程兜底，避免测试挂死。"""
    result: dict = {}
    errors: list[BaseException] = []

    def _read() -> None:
        try:
            result["value"] = ws.receive_json()
        except BaseException as exc:  # noqa: BLE001 - 辅助线程统一收集
            errors.append(exc)

    thread = threading.Thread(target=_read, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        raise AssertionError(f"等待 WS 消息超时（{timeout}s）")
    if errors:
        raise errors[0]
    return result["value"]


def recv_until(ws: WebSocketTestSession, type_: str, timeout: float = 3.0) -> dict:
    """循环读消息直到目标类型，跳过 presence/snapshot 等辅助消息。"""
    deadline = time.monotonic() + timeout
    seen: list[str] = []
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(f"未收到 {type_}，实际收到: {seen}")
        message = recv_json(ws, remaining)
        seen.append(str(message.get("type")))
        if message.get("type") == type_:
            return message


def wait_online(ws: WebSocketTestSession, online: int, timeout: float = 3.0) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        assert remaining > 0, f"等待 presence online={online} 超时"
        message = recv_until(ws, "presence", remaining)
        if message["data"]["online"] == online:
            return message


def send(ws: WebSocketTestSession, type_: str, data: dict | None = None) -> None:
    ws.send_json({"v": 1, "type": type_, "ts": int(time.time() * 1000), "data": data or {}})


def connect(client, session_id: str, client_id: str = "tester") -> WebSocketTestSession:
    return client.websocket_connect(f"/ws/{session_id}?client_id={client_id}")


def http_state(client, session_id: str) -> str:
    resp = client.get(f"/api/v1/sessions/{session_id}")
    assert resp.status_code == 200, resp.text
    return resp.json()["data"]["state"]


# ---------- 1. HTTP 创建会话 ----------
def test_create_session_returns_idle(client):
    resp = client.post("/api/v1/sessions", json={"title": "直播间 A", "owner_id": "u-1"})
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["code"] == 0 and body["message"] == "ok"
    data = body["data"]
    assert data["state"] == "idle"
    assert data["last_seq"] == 0
    assert data["biz_type"] == "digital_human"
    assert data["title"] == "直播间 A"
    assert data["owner_id"] == "u-1"

    detail = client.get(f"/api/v1/sessions/{data['session_id']}").json()["data"]
    assert detail["recent_events"] == []


# ---------- 2. WS 建连快照 ----------
def test_ws_snapshot_on_connect(client, session_id):
    with connect(client, session_id) as ws:
        snapshot = recv_until(ws, "state.snapshot")
        assert snapshot["v"] == 1
        assert snapshot["sid"] == session_id
        assert snapshot["seq"] == 0
        assert snapshot["data"]["state"] == "idle"
        assert snapshot["data"]["session"]["session_id"] == session_id


# ---------- 3. WS 状态机：合法迁移 / 非法迁移只回 error 且状态不变 ----------
def test_ws_state_machine_and_invalid_transition(client, session_id):
    with connect(client, session_id, "alice") as ws:
        recv_until(ws, "state.snapshot")
        recv_until(ws, "presence")

        send(ws, "state.set", {"state": "thinking", "reason": "LLM 开始生成"})
        changed = recv_until(ws, "state.changed")
        assert changed["seq"] == 1
        assert changed["data"]["state"] == "thinking"
        assert changed["data"]["from"] == "idle"

        send(ws, "state.set", {"state": "speaking"})
        changed = recv_until(ws, "state.changed")
        assert changed["seq"] == 2
        assert changed["data"]["state"] == "speaking"
        assert changed["data"]["from"] == "thinking"

        # speaking 只能到 idle / interrupted，speaking → thinking 非法
        send(ws, "state.set", {"state": "thinking"})
        error = recv_until(ws, "error")
        assert error["data"]["code"] == "invalid_transition"
        assert "speaking" in error["data"]["message"]
        assert http_state(client, session_id) == "speaking"  # 状态不变

        # 同状态重复设置：幂等，不回状态变更也不报错
        send(ws, "state.set", {"state": "speaking"})
        send(ws, "ping", {"ts": 1})
        pong = recv_until(ws, "pong")
        assert pong["data"]["ts"] == 1


# ---------- 4. 双连接广播 ----------
def test_two_connections_receive_broadcast(client, session_id):
    with connect(client, session_id, "a") as ws_a:
        recv_until(ws_a, "state.snapshot")
        recv_until(ws_a, "presence")
        with connect(client, session_id, "b") as ws_b:
            recv_until(ws_b, "state.snapshot")
            wait_online(ws_b, 2)
            wait_online(ws_a, 2)

            send(ws_a, "state.set", {"state": "thinking", "reason": "a 发起"})
            changed_a = recv_until(ws_a, "state.changed")
            changed_b = recv_until(ws_b, "state.changed")
            assert changed_a["seq"] == changed_b["seq"] == 1
            assert changed_b["data"]["state"] == "thinking"
            assert changed_b["data"]["from"] == "idle"


# ---------- 5. 断线重连 resume 补发 ----------
def test_resume_replays_missed_events(client, session_id):
    with connect(client, session_id) as ws:
        recv_until(ws, "state.snapshot")
        send(ws, "state.set", {"state": "thinking"})
        recv_until(ws, "state.changed")
        send(ws, "state.set", {"state": "speaking"})
        recv_until(ws, "state.changed")

    # 断线期间由 HTTP 控制面再产生一条事件
    resp = client.post(f"/api/v1/sessions/{session_id}/state", json={"state": "idle", "reason": "worker 停止"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["data"]["last_seq"] == 3

    with connect(client, session_id, "reconnect") as ws:
        snapshot = recv_until(ws, "state.snapshot")
        assert snapshot["seq"] == 3
        assert snapshot["data"]["state"] == "idle"

        send(ws, "resume", {"after_seq": 0})
        replayed: list[dict] = []
        while True:
            message = recv_json(ws, 3.0)
            if message["type"] == "event.replay":
                replayed.append(message)
            elif message["type"] == "resume.done":
                done = message
                break
        assert [m["seq"] for m in replayed] == [1, 2, 3]
        assert all(m["sid"] == session_id for m in replayed)
        assert done["data"] == {"replayed": 3, "last_seq": 3}

    # HTTP 兜底回放接口
    events = client.get(f"/api/v1/sessions/{session_id}/events?after_seq=1&limit=10").json()["data"]
    assert [e["seq"] for e in events["events"]] == [2, 3]
    assert events["last_seq"] == 3


# ---------- 6. HTTP 控制面与 WS 一致 + expected_state 乐观并发 ----------
def test_http_control_plane_and_expected_state(client, session_id):
    resp = client.post(
        f"/api/v1/sessions/{session_id}/state",
        json={"state": "thinking", "reason": "HTTP worker", "payload": {"trace": "t-1"}},
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()["data"]
    assert data["state"] == "thinking"
    assert data["last_seq"] == 1
    assert data["event"]["type"] == "state.changed"
    assert data["event"]["payload"]["payload"] == {"trace": "t-1"}

    # WS 建连能看到 HTTP 控制面写入的状态
    with connect(client, session_id) as ws:
        snapshot = recv_until(ws, "state.snapshot")
        assert snapshot["data"]["state"] == "thinking"
        assert snapshot["seq"] == 1

        # expected_state 匹配 → 成功，并广播到 WS
        resp = client.post(
            f"/api/v1/sessions/{session_id}/state",
            json={"state": "speaking", "expected_state": "thinking"},
        )
        assert resp.status_code == 200
        changed = recv_until(ws, "state.changed")
        assert changed["data"]["state"] == "speaking"

        # expected_state 不匹配 → 409，状态不变
        resp = client.post(
            f"/api/v1/sessions/{session_id}/state",
            json={"state": "idle", "expected_state": "thinking"},
        )
        assert resp.status_code == 409
        body = resp.json()
        assert body["code"] == 409
        assert body["data"]["current"] == "speaking"
        assert http_state(client, session_id) == "speaking"


# ---------- 7. 非法状态值 → 422 ----------
def test_invalid_state_value_returns_422(client, session_id):
    resp = client.post(f"/api/v1/sessions/{session_id}/state", json={"state": "sleeping"})
    assert resp.status_code == 422
    assert resp.json()["code"] == 422

    with connect(client, session_id) as ws:
        recv_until(ws, "state.snapshot")
        send(ws, "state.set", {"state": "sleeping"})
        error = recv_until(ws, "error")
        assert error["data"]["code"] == "invalid_state"
        assert http_state(client, session_id) == "idle"


# ---------- 8. 心跳过期判定单元测试 ----------
def test_is_expired(monkeypatch):
    assert is_expired(99.0, 100.0, timeout=30) is False
    assert is_expired(69.9, 100.0, timeout=30) is True   # 30.1s > 30s
    assert is_expired(70.0, 100.0, timeout=30) is False  # 恰好等于阈值不算过期

    from app.config import settings

    monkeypatch.setattr(settings, "heartbeat_seconds", 0.2)
    now = time.monotonic()
    assert is_expired(now - 1.0, now) is True
    assert is_expired(now - 0.01, now) is False


# ---------- 9. close 后 ended，再设置状态 409 ----------
def test_close_session_then_state_conflict(client, session_id):
    with connect(client, session_id) as ws:
        recv_until(ws, "state.snapshot")
        recv_until(ws, "presence")

        resp = client.post(f"/api/v1/sessions/{session_id}/close", json={"reason": "直播结束"})
        assert resp.status_code == 200, resp.text
        data = resp.json()["data"]
        assert data["state"] == "ended"
        assert data["event"]["type"] == "session.ended"
        ended = recv_until(ws, "session.ended")
        assert ended["data"]["state"] == "ended"
        assert ended["seq"] == 1

        # ended 是终态：再次设置状态 409
        resp = client.post(f"/api/v1/sessions/{session_id}/state", json={"state": "idle"})
        assert resp.status_code == 409
        assert http_state(client, session_id) == "ended"

        send(ws, "state.set", {"state": "idle"})
        error = recv_until(ws, "error")
        assert error["data"]["code"] == "conflict"

        # 重复 close 也 409
        assert client.post(f"/api/v1/sessions/{session_id}/close").status_code == 409


# ---------- 10. 心跳扫描踢掉超时连接（4408） ----------
def test_heartbeat_sweep_closes_stale_connection(client, session_id, monkeypatch):
    from app.config import settings

    monkeypatch.setattr(settings, "heartbeat_seconds", 0.2)  # 后台 sweep 周期 0.05s
    with connect(client, session_id, "sleepy") as ws:
        recv_until(ws, "state.snapshot")
        recv_until(ws, "presence")
        with pytest.raises(WebSocketDisconnect) as exc_info:
            recv_json(ws, timeout=5.0)
        assert exc_info.value.code == 4408
    # 超时连接已被清理
    assert client.get("/healthz").json()["data"]["connections"] == 0


# ---------- 11. ping/pong 与 presence.get ----------
def test_ping_pong_and_presence(client, session_id):
    with connect(client, session_id) as ws:
        recv_until(ws, "state.snapshot")
        recv_until(ws, "presence")
        send(ws, "ping", {"ts": 123456})
        pong = recv_until(ws, "pong")
        assert pong["data"]["ts"] == 123456
        assert isinstance(pong["data"]["server_ts"], int)
        assert pong["seq"] is None

        send(ws, "presence.get")
        presence = recv_until(ws, "presence")
        assert presence["data"]["online"] == 1


# ---------- 12. 会话不存在 → close 4404 ----------
def test_ws_unknown_session_closes_4404(client):
    with client.websocket_connect("/ws/not-a-session?client_id=x") as ws:
        with pytest.raises(WebSocketDisconnect) as exc_info:
            ws.receive_json()
        assert exc_info.value.code == 4404


# ---------- 13. 慢客户端背压：队列满丢消息但不阻塞广播 ----------
def test_manager_drops_messages_for_slow_client(isolated_state):
    from app.ws.manager import ConnectionManager

    class BlockingWebSocket:
        async def send_json(self, message):  # 永不返回：模拟卡死的客户端
            await asyncio.Event().wait()

    async def scenario() -> tuple[int, int, int]:
        manager = ConnectionManager()
        await manager.connect("s-1", BlockingWebSocket(), "slow")
        await asyncio.sleep(0)  # 让 writer 取走第一条后卡住
        for index in range(200):
            manager.broadcast("s-1", {"v": 1, "type": "state.changed", "sid": "s-1", "seq": index})
        counts = (manager.dropped, manager.online_count("s-1"), manager.online_total())
        manager.reset()
        return counts

    dropped, online, total = asyncio.run(scenario())
    assert dropped >= 100, f"慢客户端应触发背压丢消息，dropped={dropped}"
    assert online == 1
    assert total == 1


# ---------- 14. EventBus：默认 InMemory，可发布/订阅 ----------
def test_event_bus_default_is_in_memory(isolated_state):
    reset_event_bus()
    assert isinstance(get_event_bus(), InMemoryEventBus)

    async def scenario() -> list[dict]:
        bus = InMemoryEventBus()
        received: list[dict] = []

        async def handler(message: dict) -> None:
            received.append(message)

        await bus.subscribe("rt:session:x", handler)
        await bus.publish("rt:session:x", {"type": "state.changed", "sid": "x"})
        await bus.unsubscribe("rt:session:x", handler)
        await bus.publish("rt:session:x", {"type": "ignored"})
        return received

    assert asyncio.run(scenario()) == [{"type": "state.changed", "sid": "x"}]


# ---------- 15. 状态机规则单元测试 ----------
def test_state_machine_rules():
    assert can_transition("idle", "thinking") is True
    assert can_transition("thinking", "speaking") is True
    assert can_transition("speaking", "interrupted") is True
    assert can_transition("interrupted", "thinking") is True
    assert can_transition("idle", "idle") is True          # 同状态幂等
    assert can_transition("idle", "speaking") is False
    assert can_transition("speaking", "thinking") is False
    assert can_transition("idle", "ended") is True
    assert can_transition("ended", "ended") is False      # ended 终态
    assert can_transition("ended", "idle") is False

    from app.core.state_machine import assert_transition

    with pytest.raises(InvalidTransition) as exc_info:
        assert_transition("speaking", "thinking")
    assert exc_info.value.code == "invalid_transition"
