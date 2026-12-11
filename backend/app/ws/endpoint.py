"""WS 数据面：鉴权占位、心跳、状态变更、断线重连补发。"""
from __future__ import annotations

import logging
import uuid

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from starlette.concurrency import run_in_threadpool

from app.api import sessions as session_service
from app.config import settings
from app.core.state_machine import STATES
from app.errors import AppError
from app.ws import protocol
from app.ws.manager import Connection, manager

logger = logging.getLogger(__name__)

router = APIRouter(tags=["websocket"])

ANONYMOUS = "anonymous"


@router.websocket("/ws/{session_id}")
async def websocket_session(websocket: WebSocket, session_id: str) -> None:
    # 鉴权占位：生产环境在这里校验 token（JWT/短期票据），失败 close(4401)
    token = (websocket.query_params.get("token") or "").strip()
    raw_client_id = (websocket.query_params.get("client_id") or "").strip()
    auth_mode = "token" if token else ANONYMOUS
    client_id = raw_client_id[:64] or (f"client-{uuid.uuid4().hex[:8]}" if token else ANONYMOUS)

    await websocket.accept()
    snapshot = await run_in_threadpool(session_service.get_session_snapshot, session_id)
    if snapshot is None:
        await websocket.close(code=4404, reason="session not found")
        return

    # 快照必须在任何广播之前直达，保证 seq 基线准确
    await websocket.send_json(
        protocol.envelope(
            "state.snapshot",
            session_id,
            seq=snapshot["last_seq"],
            data={"state": snapshot["state"], "session": snapshot},
        )
    )

    conn = await manager.connect(session_id, websocket, client_id, auth_mode=auth_mode)
    await run_in_threadpool(session_service.record_connection, conn.conn_id, session_id, client_id, True)
    await manager.broadcast_presence(session_id)
    logger.info("WS 连接建立 session=%s client=%s auth=%s", session_id, client_id, auth_mode)

    try:
        while True:
            raw = await websocket.receive_text()
            conn.touch()  # 收到任何消息都刷新心跳
            await _dispatch(conn, raw)
    except WebSocketDisconnect:
        logger.info("WS 客户端断开 session=%s conn=%s", session_id, conn.conn_id)
    except Exception:
        logger.exception("WS 会话异常 session=%s conn=%s", session_id, conn.conn_id)
    finally:
        removed = await manager.disconnect(conn)
        await run_in_threadpool(session_service.record_connection, conn.conn_id, session_id, client_id, False)
        if removed:
            await manager.broadcast_presence(session_id)


async def _dispatch(conn: Connection, raw: str) -> None:
    """按消息类型分发；业务异常转成只回给发起者的 error 事件。"""
    try:
        message = protocol.decode_client_message(raw)
    except protocol.ProtocolError as exc:
        manager.enqueue(conn, protocol.error_envelope("bad_message", str(exc), conn.session_id))
        return

    message_type = message["type"]
    data = message.get("data") or {}
    try:
        if message_type == "ping":
            # 客户端 ts 优先取 data.ts（demo 约定），否则回显信封顶层 ts
            client_ts = data.get("ts", message.get("ts"))
            manager.enqueue(
                conn,
                protocol.envelope(
                    "pong",
                    conn.session_id,
                    data={"ts": client_ts, "server_ts": protocol.now_ms()},
                ),
            )
        elif message_type == "presence.get":
            manager.enqueue(
                conn,
                protocol.envelope(
                    "presence",
                    conn.session_id,
                    data={"online": manager.online_count(conn.session_id)},
                ),
            )
        elif message_type == "resume":
            await _handle_resume(conn, data)
        elif message_type == "state.set":
            await _handle_state_set(conn, data)
        else:
            manager.enqueue(
                conn,
                protocol.error_envelope("unknown_type", f"不支持的消息类型: {message_type}", conn.session_id),
            )
    except AppError as exc:
        manager.enqueue(conn, protocol.error_envelope(exc.code, exc.message, conn.session_id))
    except Exception:
        logger.exception("处理 WS 消息失败 session=%s type=%s", conn.session_id, message_type)
        manager.enqueue(conn, protocol.error_envelope("internal_error", "服务内部错误", conn.session_id))


async def _handle_resume(conn: Connection, data: dict) -> None:
    after_seq = data.get("after_seq", 0)
    if isinstance(after_seq, bool) or not isinstance(after_seq, int) or after_seq < 0:
        manager.enqueue(
            conn,
            protocol.error_envelope("invalid_argument", "after_seq 必须是非负整数", conn.session_id),
        )
        return
    try:
        events, last_seq = await run_in_threadpool(
            session_service.replay_events, conn.session_id, after_seq, settings.event_replay_limit
        )
    except AppError as exc:
        manager.enqueue(conn, protocol.error_envelope(exc.code, exc.message, conn.session_id))
        return
    for event in events:
        manager.enqueue(
            conn,
            protocol.envelope("event.replay", conn.session_id, seq=event["seq"], data=event),
        )
    manager.enqueue(
        conn,
        protocol.envelope(
            "resume.done",
            conn.session_id,
            data={"replayed": len(events), "last_seq": last_seq},
        ),
    )


async def _handle_state_set(conn: Connection, data: dict) -> None:
    target = data.get("state")
    if target not in STATES:
        manager.enqueue(
            conn,
            protocol.error_envelope("invalid_state", f"非法状态值: {target}", conn.session_id),
        )
        return
    expected = data.get("expected_state")
    if expected is not None and expected not in STATES:
        manager.enqueue(
            conn,
            protocol.error_envelope("invalid_state", f"非法期望状态值: {expected}", conn.session_id),
        )
        return
    reason = data.get("reason")
    if reason is not None and not isinstance(reason, str):
        manager.enqueue(conn, protocol.error_envelope("invalid_argument", "reason 必须是字符串", conn.session_id))
        return
    payload = data.get("payload")
    if payload is not None and not isinstance(payload, dict):
        manager.enqueue(conn, protocol.error_envelope("invalid_argument", "payload 必须是对象", conn.session_id))
        return

    # 与 HTTP 控制面共用同一个 service 函数，状态机只有这一个入口
    event, _snapshot = await run_in_threadpool(
        session_service.change_session_state,
        conn.session_id,
        target,
        reason,
        payload,
        expected,
        conn.client_id,
    )
    if event is not None:
        await manager.publish(
            conn.session_id,
            protocol.envelope(event["type"], conn.session_id, seq=event["seq"], data=event["payload"]),
        )
