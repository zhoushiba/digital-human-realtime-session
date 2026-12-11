"""运行配置：dataclass + 环境变量（RT_ 前缀），不依赖 pydantic-settings。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


@dataclass
class Settings:
    """全局配置。测试里可以直接改实例字段临时覆盖（见 tests/conftest.py）。"""

    database_url: str = "sqlite:///./data/realtime.db"
    heartbeat_seconds: float = 30.0
    heartbeat_sweep_seconds: float = 5.0
    event_replay_limit: int = 200
    redis_url: str = ""

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=os.getenv("RT_DATABASE_URL", "sqlite:///./data/realtime.db"),
            heartbeat_seconds=_env_float("RT_HEARTBEAT_SECONDS", 30.0),
            heartbeat_sweep_seconds=_env_float("RT_HEARTBEAT_SWEEP_SECONDS", 5.0),
            event_replay_limit=_env_int("RT_EVENT_REPLAY_LIMIT", 200),
            redis_url=os.getenv("RT_REDIS_URL", ""),
        )


settings = Settings.from_env()
