from __future__ import annotations

import asyncio
import logging
import math
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from ml.prediction.service import (
    PredictionRequest,
    PredictionService,
    build_request_prediction,
)
from ml.prediction.checkpoint import validate_checkpoint_path

logging.basicConfig(level="INFO")
service = PredictionService()


async def stop_consumer(thread, timeout: float) -> None:
    service._stop.set()
    await asyncio.to_thread(thread.join, timeout)
    if thread.is_alive():
        reason = service._consumer_error
        message = "Prediction consumer shutdown incomplete: thread still running"
        raise RuntimeError(f"{message}; {reason}" if reason else message)
    if service._consumer_error is not None:
        raise RuntimeError(f"Prediction consumer failed: {service._consumer_error}")


@asynccontextmanager
async def lifespan(_: FastAPI):
    timeout = float(os.getenv("PREDICTION_SHUTDOWN_TIMEOUT_SECONDS", "30"))
    if not math.isfinite(timeout) or not 0 < timeout <= 300:
        raise ValueError("Prediction shutdown timeout must be between 0 and 300 seconds")
    validate_checkpoint_path(os.getenv("PREDICTION_CHECKPOINT_PATH"))
    thread = service.start_background()
    try:
        yield
    finally:
        await stop_consumer(thread, timeout)


app = FastAPI(title="PMS RUL Prediction Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, object]:
    readiness = service.readiness_status()
    return {
        "status": "ok" if readiness["ready"] else "not_ready",
        "readiness": readiness,
        "checkpoint": str(service.checkpoint_path),
        "input_topic": service.input_topic,
        "output_topic": service.output_topic,
    }


@app.get("/ready")
def ready() -> dict[str, object]:
    readiness = service.readiness_status()
    if not readiness["ready"]:
        raise HTTPException(status_code=503, detail=readiness)
    return readiness


@app.post("/predict")
def predict(request: PredictionRequest):
    return build_request_prediction(service, request)
