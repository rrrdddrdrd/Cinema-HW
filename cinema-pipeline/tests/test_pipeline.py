from __future__ import annotations

import os
import time
import uuid
from datetime import datetime, timezone

import pytest
import requests
from clickhouse_driver import Client as CHClient
from tenacity import retry, stop_after_attempt, wait_fixed

PRODUCER_URL = os.getenv("PRODUCER_URL", "http://localhost:8000")
CH_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CH_PORT = int(os.getenv("CLICKHOUSE_PORT", "9000"))
CH_DB = os.getenv("CLICKHOUSE_DB", "cinema")
CH_USER = os.getenv("CLICKHOUSE_USER", "cinema_user")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "cinema_pass")

MAX_WAIT = 60
POLL_INTERVAL = 3


def ch_client() -> CHClient:
    return CHClient(
        host=CH_HOST,
        port=CH_PORT,
        database=CH_DB,
        user=CH_USER,
        password=CH_PASS,
    )


@retry(stop=stop_after_attempt(10), wait=wait_fixed(3))
def wait_for_producer():
    resp = requests.get(f"{PRODUCER_URL}/health", timeout=5)
    resp.raise_for_status()


@retry(stop=stop_after_attempt(10), wait=wait_fixed(3))
def wait_for_clickhouse():
    c = ch_client()
    c.execute("SELECT 1")
    c.disconnect()


class TestPipelineEndToEnd:
    @pytest.fixture(autouse=True, scope="class")
    def infrastructure_ready(self):
        wait_for_producer()
        wait_for_clickhouse()

    def _publish_event(self, event_id: str | None = None) -> dict:
        if event_id is None:
            event_id = str(uuid.uuid4())

        payload = {
            "event_id": event_id,
            "user_id": f"test_user_{uuid.uuid4().hex[:8]}",
            "movie_id": "test_movie_001",
            "event_type": "VIEW_STARTED",
            "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
            "device_type": "DESKTOP",
            "session_id": str(uuid.uuid4()),
            "progress_seconds": 0,
        }
        resp = requests.post(f"{PRODUCER_URL}/events", json=payload, timeout=10)
        assert resp.status_code == 202, f"Unexpected status: {resp.status_code} – {resp.text}"
        result = resp.json()
        assert result["event_id"] == event_id
        return payload

    def _poll_clickhouse(self, event_id: str) -> list:
        ch = ch_client()
        deadline = time.time() + MAX_WAIT
        while time.time() < deadline:
            rows = ch.execute(
                "SELECT event_id, user_id, movie_id, event_type, event_ts, "
                "device_type, session_id, progress_seconds "
                "FROM cinema.movie_events "
                "WHERE event_id = %(eid)s "
                "LIMIT 1",
                {"eid": event_id},
            )
            if rows:
                ch.disconnect()
                return rows
            time.sleep(POLL_INTERVAL)
        ch.disconnect()
        return []

    def test_event_appears_in_clickhouse(self):
        payload = self._publish_event()
        rows = self._poll_clickhouse(payload["event_id"])
        assert rows, (
            f"Event {payload['event_id']} did NOT appear in ClickHouse within {MAX_WAIT}s"
        )

    def test_event_fields_match(self):
        payload = self._publish_event()
        rows = self._poll_clickhouse(payload["event_id"])
        assert rows, f"Event {payload['event_id']} not found in ClickHouse"

        row = rows[0]
        assert row[0] == payload["event_id"]
        assert row[1] == payload["user_id"]
        assert row[2] == payload["movie_id"]
        assert row[3] == payload["event_type"]
        assert row[5] == payload["device_type"]
        assert row[6] == payload["session_id"]
        assert row[7] == payload["progress_seconds"]

    def test_idempotent_duplicate_ignored(self):
        payload = self._publish_event()
        resp = requests.post(f"{PRODUCER_URL}/events", json=payload, timeout=10)
        assert resp.status_code == 202

        time.sleep(POLL_INTERVAL * 2)

        ch = ch_client()
        rows = ch.execute(
            "SELECT count() FROM cinema.movie_events FINAL WHERE event_id = %(eid)s",
            {"eid": payload["event_id"]},
        )
        ch.disconnect()
        count = rows[0][0]
        assert count <= 1, f"Expected at most 1 row for event {payload['event_id']}, got {count}"

    def test_invalid_event_returns_422(self):
        bad_payload = {"user_id": "u1", "event_type": "NOT_A_REAL_TYPE"}
        resp = requests.post(f"{PRODUCER_URL}/events", json=bad_payload, timeout=10)
        assert resp.status_code == 422, f"Expected 422, got {resp.status_code}"

    def test_health_endpoint(self):
        resp = requests.get(f"{PRODUCER_URL}/health", timeout=5)
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"
