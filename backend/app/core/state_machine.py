"""会话状态机：全局唯一的状态迁移规则。

    idle → thinking
    thinking → speaking / idle
    speaking → idle / interrupted
    interrupted → idle / thinking
    任意非 ended 状态 → ended
    同状态重复设置：幂等允许（ended 除外）
"""
from __future__ import annotations

from app.errors import ConflictError

STATES = ("idle", "thinking", "speaking", "interrupted", "ended")

TRANSITIONS: dict[str, frozenset[str]] = {
    "idle": frozenset({"thinking"}),
    "thinking": frozenset({"speaking", "idle"}),
    "speaking": frozenset({"idle", "interrupted"}),
    "interrupted": frozenset({"idle", "thinking"}),
    "ended": frozenset(),
}


class InvalidTransition(ConflictError):
    """非法状态迁移：HTTP 409，WS 回 error 事件且状态保持不变。"""

    code = "invalid_transition"
    message = "非法状态转换"

    def __init__(self, from_state: str, to_state: str) -> None:
        self.from_state = from_state
        self.to_state = to_state
        super().__init__(
            f"非法状态转换: {from_state} -> {to_state}",
            data={"from": from_state, "to": to_state},
        )


def can_transition(from_state: str, to_state: str) -> bool:
    """判断迁移是否合法。"""
    if from_state not in STATES or to_state not in STATES:
        return False
    if from_state == "ended":
        # ended 是终态，任何从 ended 出发的转换（包括 ended -> ended）都非法
        return False
    if from_state == to_state:
        return True
    if to_state == "ended":
        return True
    return to_state in TRANSITIONS[from_state]


def assert_transition(from_state: str, to_state: str) -> None:
    if not can_transition(from_state, to_state):
        raise InvalidTransition(from_state, to_state)
