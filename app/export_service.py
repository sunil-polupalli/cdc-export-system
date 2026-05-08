import asyncio
import csv
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

import asyncpg

from app.config import get_settings
from app.logger import get_logger

logger = get_logger(__name__)


def _new_job_id() -> str:
    return str(uuid.uuid4())


def _timestamp_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")


def _output_filename(export_type: str, consumer_id: str) -> str:
    safe_consumer = consumer_id.replace("/", "_").replace("\\", "_")
    return f"{export_type}_{safe_consumer}_{_timestamp_str()}.csv"


async def get_watermark(pool: asyncpg.Pool, consumer_id: str) -> Optional[datetime]:
    """Return the last_exported_at for a consumer, or None if not found."""
    row = await pool.fetchrow(
        "SELECT last_exported_at FROM watermarks WHERE consumer_id = $1",
        consumer_id,
    )
    return row["last_exported_at"] if row else None


async def upsert_watermark(
    conn: asyncpg.Connection, consumer_id: str, last_exported_at: datetime
) -> None:
    """Insert or update the watermark for a consumer (within an existing connection/tx)."""
    now = datetime.now(timezone.utc)
    await conn.execute(
        """
        INSERT INTO watermarks (consumer_id, last_exported_at, updated_at)
        VALUES ($1, $2, $3)
        ON CONFLICT (consumer_id)
        DO UPDATE SET last_exported_at = EXCLUDED.last_exported_at,
                      updated_at = EXCLUDED.updated_at
        """,
        consumer_id,
        last_exported_at,
        now,
    )


async def _update_job(
    pool: asyncpg.Pool,
    job_id: str,
    status: str,
    rows_exported: Optional[int] = None,
    error_message: Optional[str] = None,
    duration_ms: Optional[int] = None,
) -> None:
    completed_at = datetime.now(timezone.utc) if status in ("completed", "failed") else None
    await pool.execute(
        """
        UPDATE export_jobs
        SET status = $1,
            rows_exported = COALESCE($2, rows_exported),
            error_message = COALESCE($3, error_message),
            duration_ms = COALESCE($4, duration_ms),
            completed_at = COALESCE($5, completed_at)
        WHERE id = $6
        """,
        status,
        rows_exported,
        error_message,
        duration_ms,
        completed_at,
        job_id,
    )


async def create_job(
    pool: asyncpg.Pool,
    job_id: str,
    consumer_id: str,
    export_type: str,
    output_filename: str,
) -> None:
    await pool.execute(
        """
        INSERT INTO export_jobs (id, consumer_id, export_type, status, output_filename, started_at)
        VALUES ($1, $2, $3, 'started', $4, NOW())
        """,
        job_id,
        consumer_id,
        export_type,
        output_filename,
    )


async def run_full_export(
    pool: asyncpg.Pool, job_id: str, consumer_id: str, output_filename: str
) -> None:
    """Background task: export all non-deleted users, then update watermark."""
    settings = get_settings()
    output_path = os.path.join(settings.output_dir, output_filename)
    start_time = time.monotonic()

    logger.info(
        "Export job started",
        extra={"jobId": job_id, "consumerId": consumer_id, "exportType": "full"},
    )

    try:
        async with pool.acquire() as conn:
            async with conn.transaction():
                # Fetch all non-deleted users
                rows = await conn.fetch(
                    """
                    SELECT id, name, email, created_at, updated_at, is_deleted
                    FROM users
                    WHERE is_deleted = FALSE
                    ORDER BY updated_at
                    """
                )

                if not rows:
                    max_updated_at = datetime.now(timezone.utc)
                else:
                    max_updated_at = max(r["updated_at"] for r in rows)

                # Write CSV
                os.makedirs(settings.output_dir, exist_ok=True)
                with open(output_path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    writer.writerow(["id", "name", "email", "created_at", "updated_at", "is_deleted"])
                    for row in rows:
                        writer.writerow([
                            row["id"],
                            row["name"],
                            row["email"],
                            row["created_at"].isoformat(),
                            row["updated_at"].isoformat(),
                            row["is_deleted"],
                        ])

                # Update watermark atomically inside same transaction
                await upsert_watermark(conn, consumer_id, max_updated_at)

        duration_ms = int((time.monotonic() - start_time) * 1000)
        rows_exported = len(rows)

        await _update_job(pool, job_id, "completed", rows_exported=rows_exported, duration_ms=duration_ms)

        logger.info(
            "Export job completed",
            extra={"jobId": job_id, "rowsExported": rows_exported, "duration": duration_ms},
        )

    except Exception as exc:
        duration_ms = int((time.monotonic() - start_time) * 1000)
        error_msg = str(exc)
        await _update_job(pool, job_id, "failed", error_message=error_msg, duration_ms=duration_ms)
        logger.error(
            "Export job failed",
            extra={"jobId": job_id, "error": error_msg},
        )
        # Clean up partial file
        if os.path.exists(output_path):
            os.remove(output_path)


async def run_incremental_export(
    pool: asyncpg.Pool, job_id: str, consumer_id: str, output_filename: str
) -> None:
    """Background task: export changed non-deleted users since last watermark."""
    settings = get_settings()
    output_path = os.path.join(settings.output_dir, output_filename)
    start_time = time.monotonic()

    logger.info(
        "Export job started",
        extra={"jobId": job_id, "consumerId": consumer_id, "exportType": "incremental"},
    )

    try:
        watermark = await get_watermark(pool, consumer_id)

        async with pool.acquire() as conn:
            async with conn.transaction():
                if watermark is None:
                    # No watermark: export everything non-deleted
                    rows = await conn.fetch(
                        """
                        SELECT id, name, email, created_at, updated_at, is_deleted
                        FROM users
                        WHERE is_deleted = FALSE
                        ORDER BY updated_at
                        """
                    )
                else:
                    rows = await conn.fetch(
                        """
                        SELECT id, name, email, created_at, updated_at, is_deleted
                        FROM users
                        WHERE updated_at > $1 AND is_deleted = FALSE
                        ORDER BY updated_at
                        """,
                        watermark,
                    )

                max_updated_at = (
                    max(r["updated_at"] for r in rows)
                    if rows
                    else (watermark or datetime.now(timezone.utc))
                )

                os.makedirs(settings.output_dir, exist_ok=True)
                with open(output_path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    writer.writerow(["id", "name", "email", "created_at", "updated_at", "is_deleted"])
                    for row in rows:
                        writer.writerow([
                            row["id"],
                            row["name"],
                            row["email"],
                            row["created_at"].isoformat(),
                            row["updated_at"].isoformat(),
                            row["is_deleted"],
                        ])

                # Only update watermark if records were exported
                if rows:
                    await upsert_watermark(conn, consumer_id, max_updated_at)

        duration_ms = int((time.monotonic() - start_time) * 1000)
        rows_exported = len(rows)

        await _update_job(pool, job_id, "completed", rows_exported=rows_exported, duration_ms=duration_ms)
        logger.info(
            "Export job completed",
            extra={"jobId": job_id, "rowsExported": rows_exported, "duration": duration_ms},
        )

    except Exception as exc:
        duration_ms = int((time.monotonic() - start_time) * 1000)
        error_msg = str(exc)
        await _update_job(pool, job_id, "failed", error_message=error_msg, duration_ms=duration_ms)
        logger.error(
            "Export job failed",
            extra={"jobId": job_id, "error": error_msg},
        )
        if os.path.exists(output_path):
            os.remove(output_path)


async def run_delta_export(
    pool: asyncpg.Pool, job_id: str, consumer_id: str, output_filename: str
) -> None:
    """Background task: export changed users with operation type (INSERT/UPDATE/DELETE)."""
    settings = get_settings()
    output_path = os.path.join(settings.output_dir, output_filename)
    start_time = time.monotonic()

    logger.info(
        "Export job started",
        extra={"jobId": job_id, "consumerId": consumer_id, "exportType": "delta"},
    )

    try:
        watermark = await get_watermark(pool, consumer_id)

        async with pool.acquire() as conn:
            async with conn.transaction():
                if watermark is None:
                    rows = await conn.fetch(
                        """
                        SELECT id, name, email, created_at, updated_at, is_deleted
                        FROM users
                        ORDER BY updated_at
                        """
                    )
                else:
                    rows = await conn.fetch(
                        """
                        SELECT id, name, email, created_at, updated_at, is_deleted
                        FROM users
                        WHERE updated_at > $1
                        ORDER BY updated_at
                        """,
                        watermark,
                    )

                max_updated_at = (
                    max(r["updated_at"] for r in rows)
                    if rows
                    else (watermark or datetime.now(timezone.utc))
                )

                os.makedirs(settings.output_dir, exist_ok=True)
                with open(output_path, "w", newline="", encoding="utf-8") as f:
                    writer = csv.writer(f)
                    writer.writerow(["operation", "id", "name", "email", "created_at", "updated_at", "is_deleted"])
                    for row in rows:
                        # Determine operation type
                        if row["is_deleted"]:
                            operation = "DELETE"
                        elif row["created_at"] == row["updated_at"]:
                            operation = "INSERT"
                        else:
                            operation = "UPDATE"

                        writer.writerow([
                            operation,
                            row["id"],
                            row["name"],
                            row["email"],
                            row["created_at"].isoformat(),
                            row["updated_at"].isoformat(),
                            row["is_deleted"],
                        ])

                if rows:
                    await upsert_watermark(conn, consumer_id, max_updated_at)

        duration_ms = int((time.monotonic() - start_time) * 1000)
        rows_exported = len(rows)

        await _update_job(pool, job_id, "completed", rows_exported=rows_exported, duration_ms=duration_ms)
        logger.info(
            "Export job completed",
            extra={"jobId": job_id, "rowsExported": rows_exported, "duration": duration_ms},
        )

    except Exception as exc:
        duration_ms = int((time.monotonic() - start_time) * 1000)
        error_msg = str(exc)
        await _update_job(pool, job_id, "failed", error_message=error_msg, duration_ms=duration_ms)
        logger.error(
            "Export job failed",
            extra={"jobId": job_id, "error": error_msg},
        )
        if os.path.exists(output_path):
            os.remove(output_path)


def start_export_background(
    pool: asyncpg.Pool,
    export_type: str,
    job_id: str,
    consumer_id: str,
    output_filename: str,
) -> None:
    """Schedule the appropriate export coroutine as a background asyncio task."""
    if export_type == "full":
        coro = run_full_export(pool, job_id, consumer_id, output_filename)
    elif export_type == "incremental":
        coro = run_incremental_export(pool, job_id, consumer_id, output_filename)
    elif export_type == "delta":
        coro = run_delta_export(pool, job_id, consumer_id, output_filename)
    else:
        raise ValueError(f"Unknown export type: {export_type}")

    asyncio.create_task(coro)
