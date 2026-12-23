"""Точка входа сервиса: HTTP GET /health и фоновый Kafka-воркер."""

from __future__ import annotations

import sys
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.config import Config
from app.kafka_worker import KafkaWorker
from app.logging_setup import setup_logging

setup_logging()
cfg = Config.load()
worker = KafkaWorker(cfg)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Запускает воркер при старте и корректно останавливает при SIGINT/SIGTERM."""
    worker.start()
    try:
        yield
    finally:
        worker.stop()


app = FastAPI(title=cfg.service_name, version=cfg.version, lifespan=lifespan)


@app.get("/health")
def health() -> JSONResponse:
    """Единая проверка состояния без авторизации: всегда HTTP 200 + JSON."""
    components = {"messageBroker": worker.broker_status()}
    status = "UP" if all(c["status"] == "UP" for c in components.values()) else "DEGRADED"
    return JSONResponse(status_code=200, content={
        "status": status,
        "service": cfg.service_name,
        "version": cfg.version,
        "components": components,
    })


if __name__ == "__main__":
    if "--check" in sys.argv:
        raise SystemExit(worker.check_connection())
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=cfg.port)
