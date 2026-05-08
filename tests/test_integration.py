"""
Integration tests — require a live PostgreSQL database.
Run inside the app container:

    docker exec <app_container> pytest tests/test_integration.py -v

Or set TEST_DATABASE_URL before running locally.
These tests are automatically skipped if TEST_DATABASE_URL is not set.
"""
import asyncio
import csv
import os
import time
from datetime import datetime, timezone, timedelta

import pytest
import pytest_asyncio

from conftest import skip_integration
from app.export_service import (
    get_watermark,
    upsert_watermark,
    run_full_export,
    run_incremental_export,
    run_delta_export,
)


pytestmark = skip_integration


# ── Schema verification ────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_users_table_exists(real_pool):
    row = await real_pool.fetchrow(
        "SELECT COUNT(*) as cnt FROM information_schema.tables "
        "WHERE table_name = 'users'"
    )
    assert row["cnt"] == 1


@pytest.mark.asyncio
async def test_watermarks_table_exists(real_pool):
    row = await real_pool.fetchrow(
        "SELECT COUNT(*) as cnt FROM information_schema.tables "
        "WHERE table_name = 'watermarks'"
    )
    assert row["cnt"] == 1


@pytest.mark.asyncio
async def test_users_count_at_least_100k(real_pool):
    row = await real_pool.fetchrow("SELECT COUNT(*) as cnt FROM users")
    assert row["cnt"] >= 100_000


@pytest.mark.asyncio
async def test_soft_deleted_at_least_1_percent(real_pool):
    total = (await real_pool.fetchrow("SELECT COUNT(*) as cnt FROM users"))["cnt"]
    deleted = (await real_pool.fetchrow("SELECT COUNT(*) as cnt FROM users WHERE is_deleted = TRUE"))["cnt"]
    assert deleted >= total * 0.01


@pytest.mark.asyncio
async def test_updated_at_spans_at_least_7_days(real_pool):
    row = await real_pool.fetchrow(
        "SELECT MIN(updated_at) as mn, MAX(updated_at) as mx FROM users"
    )
    span = row["mx"] - row["mn"]
    assert span.days >= 7


@pytest.mark.asyncio
async def test_index_on_updated_at_exists(real_pool):
    row = await real_pool.fetchrow(
        """
        SELECT COUNT(*) as cnt
        FROM pg_indexes
        WHERE tablename = 'users' AND indexdef ILIKE '%updated_at%'
        """
    )
    assert row["cnt"] >= 1


# ── Watermark CRUD ─────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_get_watermark_returns_none_for_new_consumer(real_pool, clean_watermarks):
    result = await get_watermark(real_pool, "test-consumer")
    assert result is None


@pytest.mark.asyncio
async def test_upsert_and_get_watermark(real_pool, clean_watermarks):
    ts = datetime.now(timezone.utc).replace(microsecond=0)
    async with real_pool.acquire() as conn:
        await upsert_watermark(conn, "test-consumer", ts)

    result = await get_watermark(real_pool, "test-consumer")
    assert result is not None
    assert abs((result - ts).total_seconds()) < 1


@pytest.mark.asyncio
async def test_upsert_watermark_is_idempotent(real_pool, clean_watermarks):
    ts1 = datetime.now(timezone.utc).replace(microsecond=0)
    ts2 = ts1 + timedelta(hours=1)

    async with real_pool.acquire() as conn:
        await upsert_watermark(conn, "test-consumer", ts1)

    async with real_pool.acquire() as conn:
        await upsert_watermark(conn, "test-consumer", ts2)

    result = await get_watermark(real_pool, "test-consumer")
    assert abs((result - ts2).total_seconds()) < 1


# ── Full export ────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_full_export_creates_csv(real_pool, clean_watermarks, tmp_path):
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("OUTPUT_DIR", str(tmp_path))
        from unittest.mock import patch
        with patch("app.export_service.get_settings") as ms:
            ms.return_value.output_dir = str(tmp_path)
            await run_full_export(real_pool, "int-full-job", "test-full", "full_test.csv")

    csv_path = tmp_path / "full_test.csv"
    assert csv_path.exists()

    with open(csv_path) as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    assert len(rows) > 0
    assert set(rows[0].keys()) == {"id", "name", "email", "created_at", "updated_at", "is_deleted"}


@pytest.mark.asyncio
async def test_full_export_excludes_deleted(real_pool, clean_watermarks, tmp_path):
    with pytest.MonkeyPatch.context() as mp:
        from unittest.mock import patch
        with patch("app.export_service.get_settings") as ms:
            ms.return_value.output_dir = str(tmp_path)
            await run_full_export(real_pool, "int-full-job2", "test-full", "full_test2.csv")

    with open(tmp_path / "full_test2.csv") as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    for row in rows:
        assert row["is_deleted"].lower() in ("false", "0", "f")


@pytest.mark.asyncio
async def test_full_export_updates_watermark(real_pool, clean_watermarks, tmp_path):
    from unittest.mock import patch
    with patch("app.export_service.get_settings") as ms:
        ms.return_value.output_dir = str(tmp_path)
        await run_full_export(real_pool, "int-full-job3", "test-full", "full_test3.csv")

    watermark = await get_watermark(real_pool, "test-full")
    assert watermark is not None


# ── Incremental export ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_incremental_export_uses_watermark(real_pool, clean_watermarks, tmp_path):
    """After a full export, incremental should only return records newer than watermark."""
    from unittest.mock import patch

    # Establish watermark with full export
    with patch("app.export_service.get_settings") as ms:
        ms.return_value.output_dir = str(tmp_path)
        await run_full_export(real_pool, "pre-full", "test-incremental", "inc_base.csv")

    # Update 3 specific records
    async with real_pool.acquire() as conn:
        ids = await conn.fetch("SELECT id FROM users WHERE is_deleted = FALSE LIMIT 3")
        for r in ids:
            await conn.execute(
                "UPDATE users SET updated_at = NOW() WHERE id = $1", r["id"]
            )

    # Run incremental
    with patch("app.export_service.get_settings") as ms:
        ms.return_value.output_dir = str(tmp_path)
        await run_incremental_export(real_pool, "int-inc-job", "test-incremental", "incremental_test.csv")

    with open(tmp_path / "incremental_test.csv") as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    # Should have at least the 3 updated rows
    assert len(rows) >= 3


# ── Delta export ───────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_delta_export_operation_column(real_pool, clean_watermarks, tmp_path):
    """Delta export CSV must contain operation column with INSERT/UPDATE/DELETE."""
    from unittest.mock import patch

    now = datetime.now(timezone.utc)

    # Establish watermark just before now
    async with real_pool.acquire() as conn:
        await upsert_watermark(conn, "test-delta", now - timedelta(seconds=5))

    # Insert a new user (created_at == updated_at)
    async with real_pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO users (name, email, created_at, updated_at, is_deleted)
            VALUES ($1, $2, NOW(), NOW(), FALSE)
            """,
            "Delta Insert", f"delta_insert_{int(time.time())}@test.com"
        )
        # Update an existing user
        victim = await conn.fetchrow(
            "SELECT id, created_at FROM users WHERE is_deleted = FALSE LIMIT 1"
        )
        await conn.execute(
            "UPDATE users SET updated_at = NOW() WHERE id = $1", victim["id"]
        )
        # Soft-delete another user
        delete_victim = await conn.fetchrow(
            "SELECT id FROM users WHERE is_deleted = FALSE AND id != $1 LIMIT 1",
            victim["id"]
        )
        await conn.execute(
            "UPDATE users SET is_deleted = TRUE, updated_at = NOW() WHERE id = $1",
            delete_victim["id"]
        )

    with patch("app.export_service.get_settings") as ms:
        ms.return_value.output_dir = str(tmp_path)
        await run_delta_export(real_pool, "int-delta-job", "test-delta", "delta_test.csv")

    with open(tmp_path / "delta_test.csv") as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    assert len(rows) >= 3
    operations = {r["operation"] for r in rows}
    assert "INSERT" in operations
    assert "UPDATE" in operations
    assert "DELETE" in operations

    # Clean up
    async with real_pool.acquire() as conn:
        await conn.execute("DELETE FROM users WHERE name = 'Delta Insert'")
        await conn.execute(
            "UPDATE users SET is_deleted = FALSE, updated_at = $1 WHERE id = $2",
            now, delete_victim["id"]
        )
