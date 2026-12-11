"""应用入口：HTTP 控制面 + WS 数据面 + demo 静态页。"""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse

from app.api.sessions import router as sessions_router
from app.config import settings
from app.database import init_db
from app.errors import register_exception_handlers
from app.schemas import ok
from app.ws import endpoint as ws_endpoint
from app.ws.manager import manager

BASE_DIR = Path(__file__).resolve().parent.parent  # backend/
DEMO_FILE = BASE_DIR / "static" / "demo.html"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    heartbeat_task = asyncio.create_task(manager.heartbeat_loop(), name="rt-heartbeat")
    logger.info(
        "realtime-session 启动 db=%s heartbeat=%ss sweep=%ss",
        settings.database_url,
        settings.heartbeat_seconds,
        settings.heartbeat_sweep_seconds,
    )
    try:
        yield
    finally:
        heartbeat_task.cancel()
        try:
            await heartbeat_task
        except asyncio.CancelledError:
            pass
        await manager.shutdown()
        logger.info("realtime-session 关闭")


app = FastAPI(title="Realtime Session Reference", version="0.1.0", lifespan=lifespan)
register_exception_handlers(app)
app.include_router(sessions_router)
app.include_router(ws_endpoint.router)


@app.get("/healthz")
async def healthz() -> dict:
    return ok({"status": "ok", "service": "realtime-session", "connections": manager.online_total()})


@app.get("/demo", include_in_schema=False)
async def demo() -> FileResponse:
    return FileResponse(DEMO_FILE, media_type="text/html")
