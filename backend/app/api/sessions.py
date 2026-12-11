"""会话业务 + HTTP 控制面。

WS 数据面（app/ws/endpoint.py）复用这里的 service 函数：状态机只有一个入口，
HTTP 和 WS 走同一条「校验 → 写事件 → 广播」路径。
"""
from __future__ import annotations

import logging
import uuid
from typing import Any

from fastapi import APIRouter, Query
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from starlette.concurrency import run_in_threadpool

from app.core.state_machine import assert_transition
from app.database import get_session_factory
from app.errors import ConflictError, NotFoundError
from app.models import ConnectionRecord, Event, Session, utcnow
from app.schemas import CloseRequest, SessionCreate, StateChangeRequest, ok
from app.ws.manager import manager
from app.ws.protocol import envelope

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["sessions"])

EVENT_PAGE_LIMIT = 500


# ---------- 序列化 ----------
def _iso(value) -> str | None:
    return value.isoformat() if value is not None else None


def _session_to_dict(s: Session, *, with_events: bool = False) -> dict[str, Any]:
    data = {
        "session_id": s.id,
        "biz_type": s.biz_type,
        "title": s.title,
        "state": s.state,
        "owner_id": s.owner_id,
        "meta": s.meta_json or {},
        "last_seq": s.last_seq,
        "created_at": _iso(s.created_at),
        "ended_at": _iso(s.ended_at),
    }
    if with_events:
        data["recent_events"] = []
    return data


def _event_to_dict(e: Event) -> dict[str, Any]:
    return {
        "id": e.id,
        "seq": e.seq,
        "type": e.type,
        "payload": e.payload_json or {},
        "created_by": e.created_by,
        "created_at": _iso(e.created_at),
    }


# ---------- service（同步实现，路由与 WS 都经线程池调用） ----------
def create_session(
    biz_type: str = "digital_human",
    title: str | None = None,
    owner_id: str = "",
    meta: dict | None = None,
) -> dict:
    session = Session(
        id=str(uuid.uuid4()),
        biz_type=biz_type,
        title=title,
        state="idle",
        owner_id=owner_id,
        meta_json=meta or {},
        last_seq=0,
    )
    with get_session_factory()() as db:
        db.add(session)
        db.commit()
        db.refresh(session)
        return _session_to_dict(session)


def get_session_snapshot(session_id: str) -> dict | None:
    """WS 建连快照：不存在返回 None；正常返回会话快照。"""
    with get_session_factory()() as db:
        session = db.get(Session, session_id)
        return _session_to_dict(session) if session is not None else None


def get_session_detail(session_id: str) -> dict:
    with get_session_factory()() as db:
        session = db.get(Session, session_id)
        if session is None:
            raise NotFoundError("会话不存在", data={"session_id": session_id})
        recent = (
            db.execute(
                select(Event)
                .where(Event.session_id == session_id)
                .order_by(Event.seq.desc())
                .limit(20)
            )
            .scalars()
            .all()
        )
        detail = _session_to_dict(session, with_events=True)
        detail["recent_events"] = [_event_to_dict(e) for e in reversed(recent)]
        return detail


def list_events(session_id: str, after_seq: int = 0, limit: int = 100) -> dict:
    with get_session_factory()() as db:
        session = db.get(Session, session_id)
        if session is None:
            raise NotFoundError("会话不存在", data={"session_id": session_id})
        rows = (
            db.execute(
                select(Event)
                .where(Event.session_id == session_id, Event.seq > after_seq)
                .order_by(Event.seq.asc())
                .limit(limit)
            )
            .scalars()
            .all()
        )
        return {
            "events": [_event_to_dict(e) for e in rows],
            "last_seq": session.last_seq,
            "has_more": len(rows) == limit,
        }


def replay_events(session_id: str, after_seq: int, limit: int) -> tuple[list[dict], int]:
    """WS resume 用：返回 (events, 当前 last_seq)，事件按 seq 升序。"""
    with get_session_factory()() as db:
        session = db.get(Session, session_id)
        if session is None:
            raise NotFoundError("会话不存在", data={"session_id": session_id})
        rows = (
            db.execute(
                select(Event)
                .where(Event.session_id == session_id, Event.seq > after_seq)
                .order_by(Event.seq.asc())
                .limit(limit)
            )
            .scalars()
            .all()
        )
        return [_event_to_dict(e) for e in rows], session.last_seq


def _load_session(db, session_id: str) -> Session:
    session = db.get(Session, session_id)
    if session is None:
        raise NotFoundError("会话不存在", data={"session_id": session_id})
    return session


def _append_event(
    db,
    session: Session,
    event_type: str,
    payload: dict,
    created_by: str,
) -> dict:
    """同一事务内：last_seq+1 → 写事件 → 更新会话状态由调用方负责。"""
    seq = session.last_seq + 1
    event = Event(
        session_id=session.id,
        seq=seq,
        type=event_type,
        payload_json=payload,
        created_by=(created_by or "")[:64],
    )
    session.last_seq = seq
    db.add(event)
    try:
        db.commit()
    except IntegrityError:  # 并发下 (session_id, seq) 冲突：乐观失败，交给客户端重试
        db.rollback()
        raise ConflictError("事件序号冲突，请重试", data={"session_id": session.id, "seq": seq})
    db.refresh(event)
    return _event_to_dict(event)


def change_session_state(
    session_id: str,
    to_state: str,
    reason: str | None = None,
    payload: dict | None = None,
    expected_state: str | None = None,
    created_by: str = "",
) -> tuple[dict | None, dict]:
    """状态变更唯一入口；返回 (事件 or None, 最新快照)。

    - 同状态重复设置：幂等，不写事件、不广播（事件为 None）。
    - expected_state 不匹配 / 已 ended / 非法迁移：抛 409 AppError，状态不变。
    """
    with get_session_factory()() as db:
        session = _load_session(db, session_id)
        if session.state == "ended":
            raise ConflictError("会话已结束，无法变更状态", data={"session_id": session_id, "state": "ended"})
        if expected_state is not None and session.state != expected_state:
            raise ConflictError(
                f"状态不匹配：期望 {expected_state}，实际 {session.state}",
                data={"session_id": session_id, "expected": expected_state, "current": session.state},
            )
        if to_state == session.state:
            return None, _session_to_dict(session)
        assert_transition(session.state, to_state)

        from_state = session.state
        now = utcnow()
        event_payload = {
            "state": to_state,
            "from": from_state,
            "reason": reason,
            "payload": payload or {},
            "by": created_by or "",
            "ts": int(now.timestamp() * 1000),
        }
        session.state = to_state
        if to_state == "ended":
            session.ended_at = now
        event = _append_event(db, session, "state.changed", event_payload, created_by)
        return event, _session_to_dict(session)


def close_session(session_id: str, reason: str | None = None, created_by: str = "") -> tuple[dict, dict]:
    with get_session_factory()() as db:
        session = _load_session(db, session_id)
        if session.state == "ended":
            raise ConflictError("会话已结束", data={"session_id": session_id})
        assert_transition(session.state, "ended")
        from_state = session.state
        now = utcnow()
        event_payload = {
            "state": "ended",
            "from": from_state,
            "reason": reason,
            "by": created_by or "",
            "ts": int(now.timestamp() * 1000),
        }
        session.state = "ended"
        session.ended_at = now
        event = _append_event(db, session, "session.ended", event_payload, created_by)
        return event, _session_to_dict(session)


def record_connection(conn_id: str, session_id: str, client_id: str, connected: bool) -> None:
    """记录连接生命周期；失败只记日志，绝不影响 WS 主流程。"""
    try:
        with get_session_factory()() as db:
            record = db.execute(
                select(ConnectionRecord).where(ConnectionRecord.conn_id == conn_id)
            ).scalar_one_or_none()
            now = utcnow()
            if connected:
                if record is None:
                    db.add(
                        ConnectionRecord(
                            session_id=session_id,
                            conn_id=conn_id,
                            client_id=client_id,
                            connected_at=now,
                            last_seen_at=now,
                        )
                    )
                else:
                    record.last_seen_at = now
            elif record is not None:
                record.last_seen_at = now
                record.disconnected_at = now
            db.commit()
    except Exception:
        logger.warning("记录 WS 连接生命周期失败 conn=%s", conn_id, exc_info=True)


async def broadcast_event(session_id: str, event: dict) -> None:
    """HTTP 控制面写库后经 EventBus 广播给该会话所有 WS 连接。"""
    await manager.publish(
        session_id,
        envelope(event["type"], session_id, seq=event["seq"], data=event["payload"]),
    )


# ---------- HTTP 路由 ----------
@router.post("/sessions")
async def http_create_session(body: SessionCreate | None = None) -> dict:
    req = body or SessionCreate()
    snapshot = await run_in_threadpool(
        create_session, req.biz_type, req.title, req.owner_id, req.meta
    )
    return ok(snapshot)


@router.get("/sessions/{session_id}")
async def http_get_session(session_id: str) -> dict:
    detail = await run_in_threadpool(get_session_detail, session_id)
    return ok(detail)


@router.post("/sessions/{session_id}/state")
async def http_change_state(session_id: str, body: StateChangeRequest) -> dict:
    event, snapshot = await run_in_threadpool(
        change_session_state,
        session_id,
        body.state,
        body.reason,
        body.payload,
        body.expected_state,
        "api",
    )
    if event is not None:
        await broadcast_event(session_id, event)
    return ok({**snapshot, "event": event})


@router.get("/sessions/{session_id}/events")
async def http_list_events(
    session_id: str,
    after_seq: int = Query(default=0, ge=0),
    limit: int = Query(default=100, ge=1, le=EVENT_PAGE_LIMIT),
) -> dict:
    data = await run_in_threadpool(list_events, session_id, after_seq, limit)
    return ok(data)


@router.post("/sessions/{session_id}/close")
async def http_close_session(session_id: str, body: CloseRequest | None = None) -> dict:
    req = body or CloseRequest()
    event, snapshot = await run_in_threadpool(close_session, session_id, req.reason, "api")
    await broadcast_event(session_id, event)
    return ok({**snapshot, "event": event})
