from pydantic import BaseModel
from typing import Optional
from datetime import datetime


class HealthResponse(BaseModel):
    status: str
    timestamp: str


class ExportJobResponse(BaseModel):
    jobId: str
    status: str
    exportType: str
    outputFilename: str


class WatermarkResponse(BaseModel):
    consumerId: str
    lastExportedAt: str


class ErrorResponse(BaseModel):
    detail: str
