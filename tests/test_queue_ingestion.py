import json
from typing import Any, Dict, List, Tuple

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.auth_utils import get_current_user, require_admin
from app.database import Base, get_db, settings
from app.main import app
from app.models.models import (
    Asset,
    AssetParameter,
    AssetTypeMaster,
    Division,
    Gateway,
    Role,
    Station,
    Telemetry,
    User,
    Zone,
)
from app.services import mqtt_service as mqtt_mod
from app.services.ingestion_service import ingest_batch_items
from app.services.queue_service import DLQ_STREAM, queue_service, shard_for_gateway
from app.workers.ingest_worker import process_stream_entries

TEST_DB_URL = "sqlite:///:memory:"
engine = create_engine(
    TEST_DB_URL,
    connect_args={"check_same_thread": False},
    poolclass=StaticPool,
)


@event.listens_for(engine, "connect")
def _enable_sqlite_fk(dbapi_connection, connection_record):
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA foreign_keys=ON")
    cursor.close()


TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class FakeAsyncRedis:
    """Minimal in-memory fake supporting XADD and XACK for worker batch tests."""

    def __init__(self) -> None:
        self.streams: Dict[str, List[Tuple[str, Dict[str, str]]]] = {}
        self.acked: List[Tuple[str, str, Tuple[str, ...]]] = []
        self._seq = 0

    async def xadd(self, stream: str, fields: Dict[str, str], **_kwargs) -> str:
        self._seq += 1
        msg_id = f"{self._seq}-0"
        self.streams.setdefault(stream, []).append((msg_id, dict(fields)))
        return msg_id

    async def xack(self, stream: str, group: str, *ids: str) -> int:
        self.acked.append((stream, group, ids))
        return len(ids)


@pytest.fixture()
def queue_db():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    db = TestingSessionLocal()

    role = Role(id=1, name="HQ_ADMIN", display_name="HQ Administrator", level=1, is_active=True)
    db.add(role)
    db.flush()

    user = User(
        id=1,
        full_name="HQ Admin",
        employee_id="hq_admin",
        designation="Director",
        mobile_number="9999999999",
        email="hq@rdpms.in",
        hashed_password="pw",
        role_id=role.id,
        is_active=True,
    )
    db.add(user)

    zone = Zone(id=1, zone_name="Central Railway", zone_code="CR", zone_id_hex="00", status="Active")
    db.add(zone)
    db.flush()

    division = Division(
        id=1,
        division_name="Bhusaval",
        division_code="BSL",
        division_id_hex="00",
        zone_id=zone.id,
        status="Active",
    )
    db.add(division)
    db.flush()

    station = Station(
        id=9,
        station_name="Bhusaval Station",
        station_code="BSLS",
        station_id_hex="00",
        division_id=division.id,
        status="Active",
    )
    db.add(station)
    db.flush()

    atm = AssetTypeMaster(
        id=1,
        asset_type_id="10",
        asset_type_code="LED",
        asset_type_name="Main Signal LED",
        is_equipment_room=False,
    )
    db.add(atm)
    gw = Gateway(id=1, stngw_id="00000001", imei="826387528378989", station_id=station.id)
    db.add(gw)
    db.flush()

    asset = Asset(
        id=1,
        smms_asset_code="SMMS-S1",
        smms_asset_name="Signal S1",
        asset_number_code="S1",
        asset_number_id="01",
        asset_type_hex="10",
        station_gateway_id="00000001",
        station_id=station.id,
    )
    db.add(asset)
    db.flush()
    db.add(AssetParameter(para_id="10013030", asset_id=asset.id, prloc="Location Box", is_assigned=True))
    db.commit()

    def override_get_db():
        try:
            yield db
        finally:
            pass

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[get_current_user] = lambda: user
    app.dependency_overrides[require_admin] = lambda: user
    try:
        yield db
    finally:
        app.dependency_overrides.clear()
        db.close()


def test_shard_for_gateway_determinism():
    s1 = shard_for_gateway("00000001", shards=8)
    s2 = shard_for_gateway(" 00000001 ", shards=8)
    assert s1 == s2
    assert 0 <= s1 < 8
    seen = {shard_for_gateway(f"000000{i:02X}", shards=8) for i in range(64)}
    assert len(seen) > 1


def test_bulk_insert_on_conflict_dedup_and_marks_processed(queue_db):
    payload = {
        "rqi": "RQI-BATCH-1",
        "stngw_id": "00000001",
        "parameters": [
            {"para_id": "10013030", "prv": [110.5, 111.0], "prt": ["09-12-2026 10:00:00.000", "09-12-2026 10:00:05.000"]}
        ],
    }

    outcomes1 = ingest_batch_items([("fixed", payload)], queue_db)
    assert outcomes1 == [("ok", None)]
    rows = queue_db.query(Telemetry).all()
    assert len(rows) == 2
    assert all(r.is_processed is True for r in rows)

    # Resending exact same rows is ignored by ON CONFLICT DO NOTHING
    outcomes2 = ingest_batch_items([("fixed", payload)], queue_db)
    assert outcomes2 == [("ok", None)]
    assert queue_db.query(Telemetry).count() == 2


@pytest.mark.anyio
async def test_mqtt_process_message_queues_when_enabled(monkeypatch):
    enqueued: List[Tuple[str, Dict[str, Any], str, str]] = []

    async def fake_enqueue(kind: str, payload_dict: Dict[str, Any], stngw_id: str, source: str = "mqtt", rqi=None):
        enqueued.append((kind, payload_dict, stngw_id, source))
        return "1-0"

    monkeypatch.setattr(settings, "QUEUE_ENABLED", True)
    monkeypatch.setattr(queue_service, "enqueue_ingestion", fake_enqueue)

    body = json.dumps({
        "rqi": "RQI-MQTT-Q",
        "stngw_id": "00000001",
        "parameters": [{"para_id": "10013030", "prv": [110.2], "prt": ["09-12-2026 10:05:00.000"]}],
    }).encode()
    status = await mqtt_mod.process_message("rdpms/00000001/fixed", body)
    assert status == "ok"
    assert len(enqueued) == 1
    assert enqueued[0][0] == "fixed"
    assert enqueued[0][2] == "00000001"
    assert enqueued[0][3] == "mqtt"


@pytest.mark.anyio
async def test_mqtt_process_message_counts_failed_sync_result_as_error(monkeypatch):
    monkeypatch.setattr(settings, "QUEUE_ENABLED", False)
    monkeypatch.setattr(
        mqtt_mod,
        "_invoke_sync",
        lambda route, payload: {"status": "failed", "errors": [{"error": "boom"}]},
    )

    body = json.dumps({
        "rqi": "RQI-MQTT-FAIL",
        "stngw_id": "00000001",
        "parameters": [{"para_id": "10013030", "prv": [110.2], "prt": ["09-12-2026 10:05:00.000"]}],
    }).encode()
    status = await mqtt_mod.process_message("rdpms/00000001/fixed", body)
    assert status == "error"


def test_http_webhook_queued_and_sync_modes(queue_db, monkeypatch):
    client = TestClient(app)
    headers = {"X-API-Key": settings.API_KEY}
    payload = {
        "rqi": "RQI-HTTP-1",
        "stngw_id": "00000001",
        "parameters": [
            {"para_id": "10013030", "prv": [110.4, 110.8], "prt": ["09-12-2026 10:10:00.000", "09-12-2026 10:10:05.000"]}
        ],
    }

    # Queued mode
    monkeypatch.setattr(settings, "QUEUE_ENABLED", True)
    monkeypatch.setattr(settings, "QUEUE_HTTP_WEBHOOKS", True)
    enqueued = []

    def fake_enqueue_sync(kind, payload_dict, stngw_id, source="http", rqi=None):
        enqueued.append((kind, stngw_id, source, rqi))
        return "42-0"

    monkeypatch.setattr(queue_service, "enqueue_ingestion_sync", fake_enqueue_sync)
    res_q = client.post("/webhook/parameters/fixed", json=payload, headers=headers)
    assert res_q.status_code == 200
    body_q = res_q.json()
    assert body_q["status"] == "queued"
    assert body_q["queued"] is True
    assert body_q["message_id"] == "42-0"
    assert queue_db.query(Telemetry).count() == 0
    assert enqueued == [("fixed", "00000001", "http", "RQI-HTTP-1")]

    # Sync mode fallback
    monkeypatch.setattr(settings, "QUEUE_ENABLED", False)
    res_s1 = client.post("/webhook/parameters/fixed", json=payload, headers=headers)
    assert res_s1.status_code == 200
    assert res_s1.json()["records_saved"] == 2
    assert res_s1.json()["duplicates_skipped"] == 0

    res_s2 = client.post("/webhook/parameters/fixed", json=payload, headers=headers)
    assert res_s2.status_code == 200
    assert res_s2.json()["records_saved"] == 0
    assert res_s2.json()["duplicates_skipped"] == 2


@pytest.mark.anyio
async def test_worker_process_stream_entries_ack_retry_and_dlq(queue_db, monkeypatch):
    fake_redis = FakeAsyncRedis()
    monkeypatch.setattr(settings, "QUEUE_MAX_RETRIES", 2)

    valid_payload = json.dumps({
        "rqi": "RQI-W1",
        "stngw_id": "00000001",
        "parameters": [{"para_id": "10013030", "prv": [111.1], "prt": ["09-12-2026 10:15:00.000"]}],
    })
    unmapped_payload = json.dumps({
        "rqi": "RQI-W2",
        "stngw_id": "FFFFFFFF",
        "parameters": [{"para_id": "10013030", "prv": [111.1], "prt": ["09-12-2026 10:15:00.000"]}],
    })

    entries = [
        ("1-0", {"kind": "fixed", "payload": valid_payload, "attempts": "0"}),
        ("2-0", {"kind": "fixed", "payload": unmapped_payload, "attempts": "0"}),
        ("3-0", {"kind": "fixed", "payload": "{bad-json", "attempts": "0"}),
    ]
    stats = await process_stream_entries(
        fake_redis,
        "rdpms:ingest:0",
        entries,
        session_factory=TestingSessionLocal,
    )
    assert stats == {"ok": 1, "retried": 0, "dlq": 2}
    assert queue_db.query(Telemetry).count() == 1
    assert len(fake_redis.streams[DLQ_STREAM]) == 2
    assert len(fake_redis.acked) >= 2


@pytest.mark.anyio
async def test_worker_retries_transient_error_until_dlq(monkeypatch):
    fake_redis = FakeAsyncRedis()
    monkeypatch.setattr(settings, "QUEUE_MAX_RETRIES", 1)

    def failing_batch(items, db):
        return [("retry", "temporary db timeout") for _ in items]

    monkeypatch.setattr("app.workers.ingest_worker.ingest_batch_items", failing_batch)

    entries = [
        ("10-0", {"kind": "fixed", "payload": json.dumps({"stngw_id": "00000001", "parameters": []}), "attempts": "0"}),
        ("11-0", {"kind": "fixed", "payload": json.dumps({"stngw_id": "00000001", "parameters": []}), "attempts": "1"}),
    ]
    stats = await process_stream_entries(
        fake_redis,
        "rdpms:ingest:0",
        entries,
        session_factory=TestingSessionLocal,
    )
    assert stats == {"ok": 0, "retried": 1, "dlq": 1}
    assert fake_redis.streams["rdpms:ingest:0"][0][1]["attempts"] == "1"
    assert len(fake_redis.streams[DLQ_STREAM]) == 1


def test_admin_queue_status_endpoint(queue_db, monkeypatch):
    client = TestClient(app)
    monkeypatch.setattr(
        queue_service,
        "get_queue_status",
        lambda: {"enabled": True, "shards_configured": 8, "total_stream_length": 0, "dlq_length": 0, "worker_alive": True},
    )
    res = client.get("/admin/queue/status")
    assert res.status_code == 200
    body = res.json()
    assert body["status"] is True
    assert body["data"]["shards_configured"] == 8
    assert body["data"]["worker_alive"] is True


@pytest.mark.anyio
async def test_mqtt_static_topic_jars_queues_and_validates(monkeypatch):
    enqueued: List[Tuple[str, Dict[str, Any], str, str]] = []

    async def fake_enqueue(kind: str, payload_dict: Dict[str, Any], stngw_id: str, source: str = "mqtt", rqi=None):
        enqueued.append((kind, payload_dict, stngw_id, source))
        return "2-0"

    monkeypatch.setattr(settings, "QUEUE_ENABLED", True)
    monkeypatch.setattr(queue_service, "enqueue_ingestion", fake_enqueue)

    # Exact payload format from client AWS IoT Core test screenshot
    body = json.dumps([
        {
            "imei": "866738083745578",
            "stngw_id": "00112233",
            "parameters": [
                {"para_id": "00000000", "prv": [5.2], "prt": ["16-12-2026 16:36:53.000"]}
            ],
        }
    ]).encode()

    status = await mqtt_mod.process_message("JARS/RDPMS/JARS", body)
    assert status == "ok"
    assert len(enqueued) == 1
    assert enqueued[0][0] == "fixed"
    assert enqueued[0][2] == "00112233"
    assert enqueued[0][3] == "mqtt"
    assert "JARS/RDPMS/JARS" in mqtt_mod.mqtt_service._subscriptions()

    unknown_status = await mqtt_mod.process_message("UNKNOWN/TEST/TOPIC", body)
    assert unknown_status == "bad_topic"
