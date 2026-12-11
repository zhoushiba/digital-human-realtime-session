"""WS 消息信封与客户端报文解析。"""
from __future__ import annotations

import json
import time
from typing import Any

PROTOCOL_VERSION = 1


def now_ms() -> int:
    return int(time.time() * 1000)


def envelope(
    type_: str,
    session_id: str | None = None,
    *,
    seq: int | None = None,
    data: Any = None,
) -> dict:
    """服务端统一事件信封：presence/pong 这类瞬态消息 seq 为 null。"""
    return {
        "v": PROTOCOL_VERSION,
        "type": type_,
        "sid": session_id,
        "seq": seq,
        "ts": now_ms(),
        "data": {} if data is None else data,
    }


def error_envelope(code: str, message: str, session_id: str | None = None) -> dict:
    return envelope("error", session_id, seq=None, data={"code": code, "message": message})


class ProtocolError(ValueError):
    """客户端报文不符合信封约定。"""


def decode_client_message(raw: str) -> dict:
    """解析并校验客户端信封；非法报文抛 ProtocolError（回 error(bad_message)）。"""
    try:
        message = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ProtocolError("消息不是合法 JSON") from exc
    if not isinstance(message, dict):
        raise ProtocolError("消息必须是 JSON 对象")
    if message.get("v", PROTOCOL_VERSION) != PROTOCOL_VERSION:
        raise ProtocolError(f"不支持的协议版本: {message.get('v')}")
    if not isinstance(message.get("type"), str) or not message["type"]:
        raise ProtocolError("缺少合法的 type 字段")
    data = message.get("data")
    if data is None:
        message["data"] = {}
    elif not isinstance(data, dict):
        raise ProtocolError("data 必须是 JSON 对象")
    return message
