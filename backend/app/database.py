"""数据库引擎与会话工厂：默认 SQLite，测试可重定向到临时库。"""
from __future__ import annotations

import logging
from pathlib import Path

from sqlalchemy import Engine, create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

from app.config import settings
from app.models import Base

logger = logging.getLogger(__name__)

_engine: Engine | None = None
_session_factory: sessionmaker[Session] | None = None


def get_engine() -> Engine:
    """懒创建引擎：测试可以先改 RT_DATABASE_URL / reset_engine 再触发。"""
    global _engine
    if _engine is None:
        url = settings.database_url
        kwargs: dict = {}
        if url.startswith("sqlite"):
            # TestClient 的线程池与事件循环不在同一线程，SQLite 必须放开该检查
            kwargs["connect_args"] = {"check_same_thread": False}
        _engine = create_engine(url, **kwargs)
        logger.info("数据库引擎已创建: %s", url)
    return _engine


def get_session_factory() -> sessionmaker[Session]:
    global _session_factory
    if _session_factory is None:
        _session_factory = sessionmaker(bind=get_engine(), expire_on_commit=False, autoflush=False)
    return _session_factory


def init_db() -> None:
    """启动建表：sqlite 文件库自动创建 data/ 等父目录。"""
    url = make_url(settings.database_url)
    if url.drivername.startswith("sqlite") and url.database and url.database != ":memory:":
        db_path = Path(url.database)
        if not db_path.is_absolute():
            db_path = Path.cwd() / db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
    Base.metadata.create_all(get_engine())


def reset_engine(url: str | None = None) -> None:
    """测试辅助：销毁当前引擎，可选切换数据库连接串。"""
    global _engine, _session_factory
    if _engine is not None:
        _engine.dispose()
    _engine = None
    _session_factory = None
    if url is not None:
        settings.database_url = url
