"""HTTP 入参模型与统一响应体。"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

# 状态字面量：非法状态值在 HTTP 层直接 422，在 WS 层回 error(invalid_state)
SessionState = Literal["idle", "thinking", "speaking", "interrupted", "ended"]


def ok(data: Any = None) -> dict:
    """统一 HTTP 响应信封。"""
    return {"code": 0, "message": "ok", "data": data}


class SessionCreate(BaseModel):
    biz_type: str = Field(default="digital_human", max_length=32)
    title: str | None = Field(default=None, max_length=200)
    owner_id: str = Field(default="", max_length=64)
    meta: dict[str, Any] | None = None


class StateChangeRequest(BaseModel):
    state: SessionState
    reason: str | None = Field(default=None, max_length=200)
    payload: dict[str, Any] | None = None
    expected_state: SessionState | None = None


class CloseRequest(BaseModel):
    reason: str | None = Field(default=None, max_length=200)
