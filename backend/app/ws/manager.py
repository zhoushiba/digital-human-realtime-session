"""WS 连接管理与 EventBus 抽象。

关键设计：每个连接一个 asyncio.Queue + 独立 writer task；广播只做 put_nowait，
队列满就丢该连接的消息并计数，绝不让一个慢客户端阻塞整个广播。
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from app.config import settings
from app.ws.protocol import envelope

logger = logging.getLogger(__name__)

QUEUE_MAXSIZE = 64
Handler = Callable[[dict], Awaitable[None] | None]


def channel_for(session_id: str) -> str:
    return f"rt:session:{session_id}"


def is_expired(last_seen: float, now: float, timeout: float | None = None) -> bool:
    """连接心跳是否超时；timeout 缺省取 RT_HEARTBEAT_SECONDS。"""
    limit = settings.heartbeat_seconds if timeout is None else timeout
    return (now - last_seen) > limit


class EventBus(ABC):
    """事件总线：单机内存实现，Redis pub/sub 实现留作多实例扩散。"""

    @abstractmethod
    async def publish(self, channel: str, message: dict) -> None: ...

    @abstractmethod
    async def subscribe(self, channel: str, handler: Handler) -> None: ...

    @abstractmethod
    async def unsubscribe(self, channel: str, handler: Handler) -> None: ...


class InMemoryEventBus(EventBus):
    """进程内直连：publish 同步分发到本进程的订阅者（无网络、无序列化）。"""

    def __init__(self) -> None:
        self._handlers: dict[str, list[Handler]] = {}

    async def publish(self, channel: str, message: dict) -> None:
        for handler in list(self._handlers.get(channel, [])):
            try:
                result = handler(message)
                if asyncio.iscoroutine(result):
                    await result
            except Exception:
                logger.exception("EventBus handler 执行失败 channel=%s", channel)

    async def subscribe(self, channel: str, handler: Handler) -> None:
        handlers = self._handlers.setdefault(channel, [])
        if handler not in handlers:
            handlers.append(handler)

    async def unsubscribe(self, channel: str, handler: Handler) -> None:
        handlers = self._handlers.get(channel)
        if not handlers:
            return
        if handler in handlers:
            handlers.remove(handler)
        if not handlers:
            self._handlers.pop(channel, None)

    def clear(self) -> None:
        self._handlers.clear()

    def subscription_count(self) -> int:
        return len(self._handlers)


class RedisEventBus(EventBus):
    """Redis pub/sub 多实例扩散实现（生产化示例，本地未安装 redis 时不构造）。

    思路：每个实例订阅本进程有连接的那些 session channel，publish 到 Redis 后
    再经本地 handler 分发给本实例的 WS 连接，从而跨实例最终一致。
    """

    def __init__(self, url: str) -> None:
        import redis.asyncio as aioredis  # 延迟 import：redis 缺失不影响默认路径

        self._redis = aioredis.from_url(url, decode_responses=True)
        self._pubsub = self._redis.pubsub()
        self._handlers: dict[str, list[Handler]] = {}
        self._reader: asyncio.Task | None = None

    async def start(self) -> None:
        if self._reader is None:
            self._reader = asyncio.create_task(self._read_loop(), name="rt-redis-bus-reader")

    async def _read_loop(self) -> None:
        async for raw in self._pubsub.listen():
            if raw.get("type") != "message":
                continue
            channel = str(raw["channel"])
            try:
                message = json.loads(raw["data"])
            except (TypeError, json.JSONDecodeError):
                logger.warning("收到非法 Redis 消息 channel=%s", channel)
                continue
            for handler in list(self._handlers.get(channel, [])):
                result = handler(message)
                if asyncio.iscoroutine(result):
                    await result

    async def publish(self, channel: str, message: dict) -> None:
        await self._redis.publish(channel, json.dumps(message, ensure_ascii=False))

    async def subscribe(self, channel: str, handler: Handler) -> None:
        handlers = self._handlers.setdefault(channel, [])
        if handler not in handlers:
            handlers.append(handler)
        await self.start()
        await self._pubsub.subscribe(channel)

    async def unsubscribe(self, channel: str, handler: Handler) -> None:
        handlers = self._handlers.get(channel, [])
        if handler in handlers:
            handlers.remove(handler)
        if not handlers:
            self._handlers.pop(channel, None)
            await self._pubsub.unsubscribe(channel)


_bus: EventBus | None = None


def create_event_bus() -> EventBus:
    """RT_REDIS_URL 为空或 redis 未安装时回退到 InMemoryEventBus。"""
    if settings.redis_url:
        try:
            return RedisEventBus(settings.redis_url)
        except ImportError:
            logger.warning("已配置 RT_REDIS_URL 但 redis 未安装，回退 InMemoryEventBus")
    return InMemoryEventBus()


def get_event_bus() -> EventBus:
    global _bus
    if _bus is None:
        _bus = create_event_bus()
    return _bus


def reset_event_bus() -> None:
    """测试辅助：丢弃当前总线单例。"""
    global _bus
    bus, _bus = _bus, None
    if isinstance(bus, InMemoryEventBus):
        bus.clear()


@dataclass
class Connection:
    """一条 WS 连接。"""

    session_id: str
    conn_id: str
    client_id: str
    websocket: Any
    queue: asyncio.Queue
    connected_at: float
    last_seen: float = field(default_factory=time.monotonic)
    writer: asyncio.Task | None = None
    auth_mode: str = "anonymous"

    def touch(self) -> None:
        self.last_seen = time.monotonic()

    def enqueue(self, message: dict) -> bool:
        try:
            self.queue.put_nowait(message)
            return True
        except asyncio.QueueFull:
            return False


class ConnectionManager:
    """按会话分房间管理连接，EventBus 订阅随首个/最后一个连接增减。"""

    def __init__(self) -> None:
        self._rooms: dict[str, dict[str, Connection]] = {}
        self._subscribed: set[str] = set()
        self.dropped = 0

    # ---------- 连接生命周期 ----------
    async def connect(
        self,
        session_id: str,
        websocket: Any,
        client_id: str,
        auth_mode: str = "anonymous",
    ) -> Connection:
        conn = Connection(
            session_id=session_id,
            conn_id=str(uuid.uuid4()),
            client_id=client_id,
            websocket=websocket,
            queue=asyncio.Queue(maxsize=QUEUE_MAXSIZE),
            connected_at=time.monotonic(),
            auth_mode=auth_mode,
        )
        await self._ensure_subscribed(session_id)
        self._rooms.setdefault(session_id, {})[conn.conn_id] = conn
        conn.writer = asyncio.create_task(self._writer_loop(conn), name=f"ws-writer-{conn.conn_id[:8]}")
        return conn

    async def disconnect(self, conn: Connection) -> bool:
        """清理连接；返回是否由本调用真正移除（心跳可能已先移除）。"""
        room = self._rooms.get(conn.session_id)
        if not room or conn.conn_id not in room:
            if conn.writer is not None and not conn.writer.done():
                conn.writer.cancel()
            return False
        del room[conn.conn_id]
        if conn.writer is not None and not conn.writer.done():
            conn.writer.cancel()
        if not room:
            self._rooms.pop(conn.session_id, None)
            if conn.session_id in self._subscribed:
                self._subscribed.discard(conn.session_id)
                await get_event_bus().unsubscribe(channel_for(conn.session_id), self._on_bus_message)
        return True

    async def _writer_loop(self, conn: Connection) -> None:
        """每条连接独享的发送协程：串行化 send_json，避免并发写坏帧。"""
        try:
            while True:
                message = await conn.queue.get()
                await conn.websocket.send_json(message)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning(
                "WS writer 退出 session=%s conn=%s", conn.session_id, conn.conn_id, exc_info=True
            )

    # ---------- 广播 ----------
    async def _ensure_subscribed(self, session_id: str) -> None:
        if session_id in self._subscribed:
            return
        self._subscribed.add(session_id)
        await get_event_bus().subscribe(channel_for(session_id), self._on_bus_message)

    async def _on_bus_message(self, message: dict) -> None:
        """EventBus 投递到本实例：只分发给本地该会话的连接。"""
        session_id = message.get("sid")
        if isinstance(session_id, str):
            self.broadcast(session_id, message)

    def enqueue(self, conn: Connection, message: dict) -> None:
        if not conn.enqueue(message):
            self.dropped += 1
            logger.warning("慢客户端丢弃消息 session=%s conn=%s", conn.session_id, conn.conn_id)

    def broadcast(self, session_id: str, message: dict) -> None:
        room = self._rooms.get(session_id)
        if not room:
            return
        for conn in list(room.values()):
            self.enqueue(conn, message)

    def broadcast_all(self, message: dict) -> None:
        for session_id in list(self._rooms):
            self.broadcast(session_id, message)

    async def publish(self, session_id: str, message: dict) -> None:
        """经 EventBus 发布；本机订阅者收到后在本地分发给各连接。"""
        await get_event_bus().publish(channel_for(session_id), message)

    async def broadcast_presence(self, session_id: str) -> None:
        await self.publish(
            session_id,
            envelope("presence", session_id, seq=None, data={"online": self.online_count(session_id)}),
        )

    # ---------- 查询 ----------
    def online_count(self, session_id: str) -> int:
        return len(self._rooms.get(session_id, {}))

    def online_total(self) -> int:
        return sum(len(room) for room in self._rooms.values())

    def connections(self, session_id: str) -> list[Connection]:
        return list(self._rooms.get(session_id, {}).values())

    # ---------- 心跳 ----------
    async def heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(settings.heartbeat_sweep_seconds)
            await self.sweep_once()

    async def sweep_once(self) -> int:
        """扫描并关闭超时连接；返回关闭数量（测试可直接调用）。"""
        now = time.monotonic()
        stale = [
            conn
            for room in list(self._rooms.values())
            for conn in list(room.values())
            if is_expired(conn.last_seen, now)
        ]
        for conn in stale:
            logger.info("心跳超时关闭 session=%s conn=%s", conn.session_id, conn.conn_id)
            try:
                await conn.websocket.close(code=4408)
            except Exception:
                logger.debug("关闭超时连接失败 conn=%s", conn.conn_id, exc_info=True)
            if await self.disconnect(conn):
                await self.broadcast_presence(conn.session_id)
        return len(stale)

    # ---------- 测试/关停 ----------
    async def shutdown(self) -> None:
        for room in list(self._rooms.values()):
            for conn in list(room.values()):
                if conn.writer is not None and not conn.writer.done():
                    conn.writer.cancel()
        self._rooms.clear()
        self._subscribed.clear()

    def reset(self) -> None:
        """同步重置（测试夹具用；调用前事件循环可已关闭）。"""
        for room in self._rooms.values():
            for conn in room.values():
                if conn.writer is not None and not conn.writer.done():
                    conn.writer.cancel()
        self._rooms.clear()
        self._subscribed.clear()
        self.dropped = 0


# 全局单例：endpoint / HTTP 控制面共用同一个房间表
manager = ConnectionManager()
