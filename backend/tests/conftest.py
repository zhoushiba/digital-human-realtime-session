"""pytest 夹具：临时 SQLite + 每个测试重置 manager / EventBus 单例 + TestClient。"""
from __future__ import annotations

import os

# 必须在 import app.* 之前设置：缩小心跳扫描周期，让集成测试不必真等 5s
os.environ.setdefault("RT_HEARTBEAT_SWEEP_SECONDS", "0.05")

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app.config import settings  # noqa: E402
from app.database import init_db, reset_engine  # noqa: E402
from app.main import app  # noqa: E402
from app.ws.manager import manager, reset_event_bus  # noqa: E402


@pytest.fixture(autouse=True)
def isolated_state(tmp_path, monkeypatch):
    """每个测试独立 DB 文件 + 干净的单例状态，避免测试间互相污染。"""
    db_path = tmp_path / "realtime.db"
    monkeypatch.setattr(settings, "database_url", f"sqlite:///{db_path.as_posix()}")
    monkeypatch.setattr(settings, "heartbeat_seconds", 30.0)
    monkeypatch.setattr(settings, "heartbeat_sweep_seconds", 0.05)
    monkeypatch.setattr(settings, "event_replay_limit", 200)
    monkeypatch.setattr(settings, "redis_url", "")

    reset_engine(settings.database_url)
    manager.reset()
    reset_event_bus()
    init_db()

    yield

    reset_engine(settings.database_url)
    manager.reset()
    reset_event_bus()


@pytest.fixture
def client(isolated_state):
    # 用 with 进入 TestClient：启动 lifespan（建表 + 心跳任务）
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def session_id(client) -> str:
    resp = client.post("/api/v1/sessions", json={"title": "测试会话"})
    assert resp.status_code == 200, resp.text
    return resp.json()["data"]["session_id"]
