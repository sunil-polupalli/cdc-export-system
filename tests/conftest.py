"""
Shared pytest fixtures for unit and integration tests.

Unit tests mock the database pool.
Integration tests require a real PostgreSQL connection (set TEST_DATABASE_URL).
"""
import os
import asyncio
from datetime import datetime, timezone, timedelta
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from httpx import AsyncClient, ASGITransport

# ── Unit test helpers ──────────────────────────────────────────────────────────

def make_mock_pool(rows=None, watermark_row=None):
    """Build a lightweight mock of an asyncpg Pool."""
    pool = AsyncMock()

    # fetchrow returns watermark_row
    pool.fetchrow = AsyncMock(return_value=watermark_row)

    # fetch returns rows list
    pool.fetch = AsyncMock(return_value=rows or [])

    # execute is a no-op
    pool.execute = AsyncMock(return_value=None)

    # acquire() as context manager → a connection mock
    conn = AsyncMock()
    conn.fetch = AsyncMock(return_value=rows or [])
    conn.fetchrow = AsyncMock(return_value=watermark_row)
    conn.execute = AsyncMock(return_value=None)

    # transaction() as context manager
    tx = AsyncMock()
    tx.__aenter__ = AsyncMock(return_value=tx)
    tx.__aexit__ = AsyncMock(return_value=False)
    conn.transaction = MagicMock(return_value=tx)

    # pool.acquire() as context manager
    acq = AsyncMock()
    acq.__aenter__ = AsyncMock(return_value=conn)
    acq.__aexit__ = AsyncMock(return_value=False)
    pool.acquire = MagicMock(return_value=acq)

    return pool, conn


@pytest.fixture
def mock_pool():
    pool, _ = make_mock_pool()
    return pool


# ── App fixture (no real DB) ───────────────────────────────────────────────────

@pytest.fixture
def app_with_mock_pool(tmp_path):
    """Return a FastAPI app instance wired to a mock pool."""
    from app.main import create_app

    application = create_app()

    pool, _ = make_mock_pool()
    application.state.pool = pool

    # Override output dir to temp directory
    with patch("app.export_service.get_settings") as mock_settings, \
         patch("app.config.get_settings") as mock_config_settings:
        settings_obj = MagicMock()
        settings_obj.output_dir = str(tmp_path)
        mock_settings.return_value = settings_obj
        mock_config_settings.return_value = settings_obj
        yield application, pool, tmp_path


@pytest.fixture
def sync_client(app_with_mock_pool):
    application, pool, tmp = app_with_mock_pool
    with TestClient(application, raise_server_exceptions=False) as client:
        yield client, pool, tmp


# ── Integration test fixture (real DB) ────────────────────────────────────────

INTEGRATION_DB_URL = os.environ.get(
    "TEST_DATABASE_URL",
    os.environ.get("DATABASE_URL", ""),
)

skip_integration = pytest.mark.skipif(
    not INTEGRATION_DB_URL,
    reason="TEST_DATABASE_URL not set – skipping integration tests",
)


@pytest_asyncio.fixture
async def real_pool():
    """A real asyncpg pool for integration tests."""
    if not INTEGRATION_DB_URL:
        pytest.skip("TEST_DATABASE_URL not set")
    import asyncpg
    pool = await asyncpg.create_pool(dsn=INTEGRATION_DB_URL, min_size=1, max_size=3)
    yield pool
    await pool.close()


@pytest_asyncio.fixture
async def clean_watermarks(real_pool):
    """Delete test watermarks before and after each integration test."""
    test_ids = ["test-consumer", "test-full", "test-incremental", "test-delta"]
    async with real_pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM watermarks WHERE consumer_id = ANY($1::text[])", test_ids
        )
    yield
    async with real_pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM watermarks WHERE consumer_id = ANY($1::text[])", test_ids
        )
