"""SQLAlchemy 2.0 数据模型。"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import DateTime, Integer, JSON, String, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    """统一存 naive UTC，避免 SQLite 时区读写不一致。"""
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Base(DeclarativeBase):
    pass


class Session(Base):
    """会话主体：state + last_seq 是 WS 快照/补发的核心。"""

    __tablename__ = "rt_sessions"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    biz_type: Mapped[str] = mapped_column(String(32), nullable=False, default="digital_human")
    title: Mapped[str | None] = mapped_column(String(200), nullable=True)
    state: Mapped[str] = mapped_column(String(16), nullable=False, default="idle")
    owner_id: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    meta_json: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    last_seq: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)


class Event(Base):
    """会话事件流：seq 在会话内单调递增，(session_id, seq) 唯一约束兜底并发。"""

    __tablename__ = "rt_events"
    __table_args__ = (UniqueConstraint("session_id", "seq", name="uq_rt_events_session_seq"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    seq: Mapped[int] = mapped_column(Integer, nullable=False)
    type: Mapped[str] = mapped_column(String(32), nullable=False)
    payload_json: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    created_by: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)


class ConnectionRecord(Base):
    """WS 连接生命周期（排查/观测用，不参与业务判断）。"""

    __tablename__ = "rt_connections"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    conn_id: Mapped[str] = mapped_column(String(36), nullable=False, unique=True, index=True)
    client_id: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    connected_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, default=utcnow)
    disconnected_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
