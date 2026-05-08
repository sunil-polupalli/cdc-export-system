"""
Unit tests — no real database required.
All DB calls are mocked via conftest fixtures.
"""
import csv
import os
from datetime import datetime, timezone, timedelta
from unittest.mock import AsyncMock, MagicMock, patch, mock_open

import pytest

from app.export_service import (
    _new_job_id,
    _output_filename,
    get_watermark,
    upsert_watermark,
)


# ── Helper factories ──────────────────────────────────────────────────────────

def _make_user_row(
    id: int = 1,
    name: str = "Alice",
    email: str = "alice@example.com",
    created_offset_days: int = 5,
    updated_offset_days: int = 1,
    is_deleted: bool = False,
):
    now = datetime.now(timezone.utc)
    created = now - timedelta(days=created_offset_days)
    updated = now - timedelta(days=updated_offset_days)
    return {
        "id": id,
        "name": name,
        "email": email,
        "created_at": created,
        "updated_at": updated,
        "is_deleted": is_deleted,
    }


# ── _new_job_id ───────────────────────────────────────────────────────────────

class TestNewJobId:
    def test_returns_string(self):
        jid = _new_job_id()
        assert isinstance(jid, str)

    def test_is_unique(self):
        ids = {_new_job_id() for _ in range(100)}
        assert len(ids) == 100

    def test_is_uuid_format(self):
        import uuid
        jid = _new_job_id()
        uuid.UUID(jid)  # raises if not valid UUID


# ── _output_filename ──────────────────────────────────────────────────────────

class TestOutputFilename:
    def test_contains_export_type(self):
        fn = _output_filename("full", "consumer-1")
        assert fn.startswith("full_")

    def test_contains_consumer_id(self):
        fn = _output_filename("incremental", "consumer-1")
        assert "consumer-1" in fn

    def test_ends_with_csv(self):
        fn = _output_filename("delta", "consumer-x")
        assert fn.endswith(".csv")

    def test_sanitizes_slashes(self):
        fn = _output_filename("full", "org/tenant")
        assert "/" not in fn


# ── get_watermark ─────────────────────────────────────────────────────────────

class TestGetWatermark:
    @pytest.mark.asyncio
    async def test_returns_none_when_no_row(self):
        pool = AsyncMock()
        pool.fetchrow = AsyncMock(return_value=None)
        result = await get_watermark(pool, "new-consumer")
        assert result is None

    @pytest.mark.asyncio
    async def test_returns_timestamp_when_row_exists(self):
        ts = datetime.now(timezone.utc)
        pool = AsyncMock()
        pool.fetchrow = AsyncMock(return_value={"last_exported_at": ts})
        result = await get_watermark(pool, "existing-consumer")
        assert result == ts


# ── upsert_watermark ──────────────────────────────────────────────────────────

class TestUpsertWatermark:
    @pytest.mark.asyncio
    async def test_calls_execute_with_correct_params(self):
        conn = AsyncMock()
        ts = datetime.now(timezone.utc)
        await upsert_watermark(conn, "consumer-1", ts)
        conn.execute.assert_called_once()
        call_args = conn.execute.call_args
        assert "consumer-1" in call_args[0]
        assert ts in call_args[0]


# ── Health endpoint ───────────────────────────────────────────────────────────

class TestHealthEndpoint:
    def test_returns_200(self, sync_client):
        client, _, _ = sync_client
        response = client.get("/health")
        assert response.status_code == 200

    def test_returns_ok_status(self, sync_client):
        client, _, _ = sync_client
        data = client.get("/health").json()
        assert data["status"] == "ok"

    def test_returns_iso_timestamp(self, sync_client):
        client, _, _ = sync_client
        data = client.get("/health").json()
        assert "timestamp" in data
        # Should be parseable ISO 8601
        datetime.fromisoformat(data["timestamp"])


# ── /exports/full endpoint ────────────────────────────────────────────────────

class TestFullExportEndpoint:
    def _post_full(self, client, consumer_id="consumer-unit-1"):
        return client.post(
            "/exports/full",
            headers={"X-Consumer-ID": consumer_id},
        )

    def test_returns_202(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        response = self._post_full(client)
        assert response.status_code == 202

    def test_response_has_job_id(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        data = self._post_full(client).json()
        assert "jobId" in data
        assert data["jobId"]

    def test_response_has_correct_export_type(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        data = self._post_full(client).json()
        assert data["exportType"] == "full"

    def test_response_has_started_status(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        data = self._post_full(client).json()
        assert data["status"] == "started"

    def test_response_has_output_filename(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        data = self._post_full(client).json()
        assert data["outputFilename"].endswith(".csv")
        assert "full" in data["outputFilename"]

    def test_missing_consumer_id_returns_400(self, sync_client):
        client, _, _ = sync_client
        response = client.post("/exports/full")
        assert response.status_code == 400


# ── /exports/incremental endpoint ────────────────────────────────────────────

class TestIncrementalExportEndpoint:
    def test_returns_202(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        response = client.post(
            "/exports/incremental",
            headers={"X-Consumer-ID": "consumer-unit-2"},
        )
        assert response.status_code == 202

    def test_response_export_type(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        data = client.post(
            "/exports/incremental",
            headers={"X-Consumer-ID": "consumer-unit-2"},
        ).json()
        assert data["exportType"] == "incremental"

    def test_missing_consumer_id_returns_400(self, sync_client):
        client, _, _ = sync_client
        response = client.post("/exports/incremental")
        assert response.status_code == 400


# ── /exports/delta endpoint ───────────────────────────────────────────────────

class TestDeltaExportEndpoint:
    def test_returns_202(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        response = client.post(
            "/exports/delta",
            headers={"X-Consumer-ID": "consumer-unit-3"},
        )
        assert response.status_code == 202

    def test_response_export_type(self, sync_client):
        client, pool, _ = sync_client
        pool.execute = AsyncMock(return_value=None)
        data = client.post(
            "/exports/delta",
            headers={"X-Consumer-ID": "consumer-unit-3"},
        ).json()
        assert data["exportType"] == "delta"


# ── /exports/watermark endpoint ───────────────────────────────────────────────

class TestWatermarkEndpoint:
    def test_returns_404_when_no_watermark(self, sync_client):
        client, pool, _ = sync_client
        pool.fetchrow = AsyncMock(return_value=None)
        response = client.get(
            "/exports/watermark",
            headers={"X-Consumer-ID": "brand-new-consumer"},
        )
        assert response.status_code == 404

    def test_returns_200_when_watermark_exists(self, sync_client):
        client, pool, _ = sync_client
        ts = datetime.now(timezone.utc)
        pool.fetchrow = AsyncMock(return_value={"last_exported_at": ts})
        response = client.get(
            "/exports/watermark",
            headers={"X-Consumer-ID": "existing-consumer"},
        )
        assert response.status_code == 200

    def test_returns_consumer_id_in_body(self, sync_client):
        client, pool, _ = sync_client
        ts = datetime.now(timezone.utc)
        pool.fetchrow = AsyncMock(return_value={"last_exported_at": ts})
        data = client.get(
            "/exports/watermark",
            headers={"X-Consumer-ID": "existing-consumer"},
        ).json()
        assert data["consumerId"] == "existing-consumer"

    def test_returns_last_exported_at_in_body(self, sync_client):
        client, pool, _ = sync_client
        ts = datetime.now(timezone.utc)
        pool.fetchrow = AsyncMock(return_value={"last_exported_at": ts})
        data = client.get(
            "/exports/watermark",
            headers={"X-Consumer-ID": "existing-consumer"},
        ).json()
        assert "lastExportedAt" in data

    def test_missing_consumer_id_returns_400(self, sync_client):
        client, _, _ = sync_client
        response = client.get("/exports/watermark")
        assert response.status_code == 400


# ── CSV export logic (unit) ───────────────────────────────────────────────────

class TestExportCSVLogic:
    """Test that the export functions produce correct CSV content."""

    @pytest.mark.asyncio
    async def test_full_export_writes_csv(self, tmp_path):
        from app.export_service import run_full_export
        from conftest import make_mock_pool

        rows = [_make_user_row(i, f"User {i}", f"user{i}@test.com") for i in range(1, 4)]
        pool, conn = make_mock_pool(rows=rows)
        # fetchrow for watermark not used in full export directly
        conn.fetch = AsyncMock(return_value=rows)

        job_id = "test-job-1"
        filename = "full_test_001.csv"

        with patch("app.export_service.get_settings") as ms:
            ms.return_value.output_dir = str(tmp_path)
            await run_full_export(pool, job_id, "test-consumer", filename)

        csv_path = tmp_path / filename
        assert csv_path.exists()

        with open(csv_path) as f:
            reader = csv.DictReader(f)
            written_rows = list(reader)

        assert len(written_rows) == 3
        assert set(written_rows[0].keys()) == {
            "id", "name", "email", "created_at", "updated_at", "is_deleted"
        }

    @pytest.mark.asyncio
    async def test_delta_export_sets_correct_operation(self, tmp_path):
        from app.export_service import run_delta_export
        from conftest import make_mock_pool

        now = datetime.now(timezone.utc)
        # INSERT: created_at == updated_at
        row_insert = {
            "id": 1, "name": "New", "email": "new@test.com",
            "created_at": now, "updated_at": now, "is_deleted": False,
        }
        # UPDATE: created_at < updated_at, not deleted
        row_update = {
            "id": 2, "name": "Upd", "email": "upd@test.com",
            "created_at": now - timedelta(days=2),
            "updated_at": now,
            "is_deleted": False,
        }
        # DELETE: is_deleted = True
        row_delete = {
            "id": 3, "name": "Del", "email": "del@test.com",
            "created_at": now - timedelta(days=5),
            "updated_at": now,
            "is_deleted": True,
        }

        rows = [row_insert, row_update, row_delete]
        pool, conn = make_mock_pool(rows=rows, watermark_row=None)
        conn.fetch = AsyncMock(return_value=rows)
        pool.fetchrow = AsyncMock(return_value=None)

        filename = "delta_test_001.csv"
        with patch("app.export_service.get_settings") as ms:
            ms.return_value.output_dir = str(tmp_path)
            await run_delta_export(pool, "test-job-2", "test-consumer", filename)

        csv_path = tmp_path / filename
        with open(csv_path) as f:
            reader = csv.DictReader(f)
            written = {int(r["id"]): r["operation"] for r in reader}

        assert written[1] == "INSERT"
        assert written[2] == "UPDATE"
        assert written[3] == "DELETE"

    @pytest.mark.asyncio
    async def test_watermark_not_updated_on_failure(self, tmp_path):
        """If export fails, watermark execute should not be called."""
        from app.export_service import run_full_export
        from conftest import make_mock_pool

        pool, conn = make_mock_pool()
        # Make fetch raise an error
        conn.fetch = AsyncMock(side_effect=RuntimeError("DB connection lost"))

        upsert_calls = []
        original_execute = conn.execute

        async def track_execute(sql, *args):
            if "watermarks" in sql:
                upsert_calls.append(sql)
            return None

        conn.execute = track_execute

        filename = "full_fail_test.csv"
        with patch("app.export_service.get_settings") as ms:
            ms.return_value.output_dir = str(tmp_path)
            await run_full_export(pool, "fail-job", "fail-consumer", filename)

        # Watermark should NOT have been updated
        assert len(upsert_calls) == 0
