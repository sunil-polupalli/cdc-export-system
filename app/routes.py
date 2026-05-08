from datetime import datetime, timezone
from fastapi import APIRouter, Header, HTTPException, Request
from typing import Optional

from app.schemas import ExportJobResponse, WatermarkResponse, HealthResponse
from app.export_service import (
    _new_job_id,
    _output_filename,
    create_job,
    get_watermark,
    start_export_background,
)

router = APIRouter()


@router.get("/health", response_model=HealthResponse)
async def health_check():
    return {
        "status": "ok",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def _require_consumer_id(x_consumer_id: Optional[str]) -> str:
    if not x_consumer_id or not x_consumer_id.strip():
        raise HTTPException(status_code=400, detail="X-Consumer-ID header is required")
    return x_consumer_id.strip()


@router.post("/exports/full", response_model=ExportJobResponse, status_code=202)
async def trigger_full_export(
    request: Request,
    x_consumer_id: Optional[str] = Header(default=None),
):
    consumer_id = _require_consumer_id(x_consumer_id)
    pool = request.app.state.pool

    job_id = _new_job_id()
    filename = _output_filename("full", consumer_id)

    await create_job(pool, job_id, consumer_id, "full", filename)
    start_export_background(pool, "full", job_id, consumer_id, filename)

    return {
        "jobId": job_id,
        "status": "started",
        "exportType": "full",
        "outputFilename": filename,
    }


@router.post("/exports/incremental", response_model=ExportJobResponse, status_code=202)
async def trigger_incremental_export(
    request: Request,
    x_consumer_id: Optional[str] = Header(default=None),
):
    consumer_id = _require_consumer_id(x_consumer_id)
    pool = request.app.state.pool

    job_id = _new_job_id()
    filename = _output_filename("incremental", consumer_id)

    await create_job(pool, job_id, consumer_id, "incremental", filename)
    start_export_background(pool, "incremental", job_id, consumer_id, filename)

    return {
        "jobId": job_id,
        "status": "started",
        "exportType": "incremental",
        "outputFilename": filename,
    }


@router.post("/exports/delta", response_model=ExportJobResponse, status_code=202)
async def trigger_delta_export(
    request: Request,
    x_consumer_id: Optional[str] = Header(default=None),
):
    consumer_id = _require_consumer_id(x_consumer_id)
    pool = request.app.state.pool

    job_id = _new_job_id()
    filename = _output_filename("delta", consumer_id)

    await create_job(pool, job_id, consumer_id, "delta", filename)
    start_export_background(pool, "delta", job_id, consumer_id, filename)

    return {
        "jobId": job_id,
        "status": "started",
        "exportType": "delta",
        "outputFilename": filename,
    }


@router.get("/exports/watermark", response_model=WatermarkResponse)
async def get_consumer_watermark(
    request: Request,
    x_consumer_id: Optional[str] = Header(default=None),
):
    consumer_id = _require_consumer_id(x_consumer_id)
    pool = request.app.state.pool

    watermark = await get_watermark(pool, consumer_id)
    if watermark is None:
        raise HTTPException(
            status_code=404,
            detail=f"No watermark found for consumer '{consumer_id}'",
        )

    return {
        "consumerId": consumer_id,
        "lastExportedAt": watermark.isoformat(),
    }
