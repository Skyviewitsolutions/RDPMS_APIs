import json
from datetime import datetime, timedelta

import pytest
from fastapi import APIRouter
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.auth_utils import create_access_token, create_refresh_token, get_current_user, hash_password, hash_refresh_token
from app.database import Base, get_db, settings
from app.main import app
from app.middleware import api_logger
from app.models.models import ApiLog, Division, Gateway, RefreshToken, Role, Station, User, Zone

TEST_DB_URL = "sqlite:///:memory:"
engine = create_engine(
    TEST_DB_URL,
    connect_args={"check_same_thread": False},
    poolclass=StaticPool,
)
TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def override_get_db():
    db = TestingSessionLocal()
    try:
        yield db
    finally:
        db.close()


# Register one synthetic route to exercise global_exception_handler once
_boom_router = APIRouter()


@_boom_router.get("/__test_security_boom")
def _boom():
    raise RuntimeError("secret-internal-dsn-password-leak")


if not any(getattr(r, "path", None) == "/__test_security_boom" for r in app.routes):
    app.include_router(_boom_router)


@pytest.fixture()
def sec_db():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    db = TestingSessionLocal()
    try:
        admin_role = Role(id=1, name="HQ_ADMIN", display_name="HQ Admin", level=1, is_active=True)
        maint_role = Role(id=6, name="MAINTENANCE_ENGINEER", display_name="Maint Eng", level=6, is_active=True)
        guest_role = Role(id=7, name="GUEST", display_name="Guest", level=7, is_active=True)
        db.add_all([admin_role, maint_role, guest_role])
        db.flush()

        zone = Zone(id=1, zone_name="Central", zone_code="CR", zone_id_hex="01", status="Active")
        db.add(zone)
        db.flush()

        div = Division(id=1, division_name="Bhusaval", division_code="BSL", division_id_hex="01", zone_id=1, status="Active")
        db.add(div)
        db.flush()

        station = Station(id=1, station_name="Bhusaval Stn", station_code="BSLS", station_id_hex="01", division_id=1, status="Active")
        db.add(station)
        db.flush()

        gw = Gateway(id=1, stngw_id="01010101", station_id=1, mtls_cn="gw-01010101")
        db.add(gw)
        db.flush()

        admin_user = User(
            id=1,
            full_name="Admin User",
            employee_id="EMP_ADMIN",
            designation="Admin",
            role_id=1,
            mobile_number="9999999991",
            email="admin@sec.local",
            hashed_password=hash_password("StrongPass123"),
            is_active=True,
        )
        maint_user = User(
            id=2,
            full_name="Maint User",
            employee_id="EMP_MAINT",
            designation="JE",
            role_id=6,
            mobile_number="9999999992",
            email="maint@sec.local",
            hashed_password=hash_password("StrongPass123"),
            is_active=True,
        )
        guest_user = User(
            id=3,
            full_name="Guest User",
            employee_id="EMP_GUEST",
            designation="Guest",
            role_id=7,
            mobile_number="9999999993",
            email="guest@sec.local",
            hashed_password=hash_password("StrongPass123"),
            is_active=True,
        )
        unmapped_user = User(
            id=4,
            full_name="NoRole User",
            employee_id="EMP_NOROLE",
            designation="None",
            role_id=None,
            mobile_number="9999999994",
            email="norole@sec.local",
            hashed_password=hash_password("StrongPass123"),
            is_active=True,
        )
        db.add_all([admin_user, maint_user, guest_user, unmapped_user])
        db.commit()

        yield db
    finally:
        app.dependency_overrides.clear()
        db.close()


def test_dashboard_routes_require_auth(sec_db):
    app.dependency_overrides[get_db] = override_get_db
    client = TestClient(app)

    for method, path in [
        ("GET", "/api/dashboard/overview"),
        ("GET", "/api/dashboard/map-pins"),
        ("GET", "/api/dashboard/performance-overview"),
        ("GET", "/api/dashboard/mobile-summary"),
        ("GET", "/api/dashboard/performance"),
    ]:
        resp = client.request(method, path)
        assert resp.status_code in (401, 403), f"{method} {path} unexpectedly returned {resp.status_code}"


def test_rbac_blocks_guest_and_non_admin_writes(sec_db):
    app.dependency_overrides[get_db] = override_get_db
    client = TestClient(app)

    def _auth_header(emp_id: str) -> dict[str, str]:
        tok = create_access_token({"sub": emp_id}, timedelta(minutes=15))
        return {"Authorization": f"Bearer {tok}"}

    # GUEST (level 7) and unmapped (99) rejected on both admin & operational writes
    for emp_id in ("EMP_GUEST", "EMP_NOROLE"):
        hdr = _auth_header(emp_id)
        assert client.post("/zones", json={"zone_name": "Test", "zone_code": "TZ"}, headers=hdr).status_code == 403
        assert client.post("/divisions", json={"division_name": "TD", "division_code": "TD", "zone_id": 1}, headers=hdr).status_code == 403
        assert client.post("/stations", json={"station_name": "TS", "station_code": "TS", "division_id": 1}, headers=hdr).status_code == 403
        assert client.post("/api/config/parameters", json={"para_id": "0001021F", "name": "X"}, headers=hdr).status_code == 403
        assert client.post("/maintenance", json={"station_id": 1, "asset_no": "P1"}, headers=hdr).status_code == 403
        assert client.post("/assets/thresholds", json={"asset_type_hex": "00", "parameter_type_hex": "02"}, headers=hdr).status_code == 403

    # MAINTENANCE_ENGINEER (level 6) blocked from admin-only zone creation
    assert client.post("/zones", json={"zone_name": "Test", "zone_code": "TZ"}, headers=_auth_header("EMP_MAINT")).status_code == 403

    # HQ_ADMIN (level 1) allowed
    r_zone = client.post("/zones", json={"zone_name": "Test Zone", "zone_code": "TZ"}, headers=_auth_header("EMP_ADMIN"))
    assert r_zone.status_code == 201, r_zone.text


def test_smms_empty_api_key_rejected(sec_db, monkeypatch):
    app.dependency_overrides[get_db] = override_get_db
    monkeypatch.setattr(settings, "SMMS_API_KEY", "")
    client = TestClient(app)

    resp = client.get("/api/smms/get_asset_telemetry/CR/BSL/BSLS", headers={"X-Api-Key": ""})
    assert resp.status_code == 503


def test_webhook_mtls_cn_binding_enforced_when_required(sec_db, monkeypatch):
    app.dependency_overrides[get_db] = override_get_db
    monkeypatch.setattr(settings, "REQUIRE_MTLS", True)
    monkeypatch.setattr(settings, "QUEUE_ENABLED", False)
    client = TestClient(app)

    payload = {
        "rqi": "MTLS-001",
        "stngw_id": "01010101",
        "parameters": [
            {"para_id": "00010201", "prv": [24.5], "prt": ["09-12-2026 12:00:00.000"]}
        ],
    }

    # Wrong certificate CN for registered gateway 01010101 -> 401
    bad = client.post(
        "/webhook/parameters/fixed",
        json=payload,
        headers={
            "X-API-Key": settings.API_KEY,
            settings.MTLS_VERIFY_HEADER: "SUCCESS",
            settings.MTLS_CN_HEADER: "gw-rogue-client",
        },
    )
    assert bad.status_code == 401

    # Matching certificate CN -> 200
    good = client.post(
        "/webhook/parameters/fixed",
        json=payload,
        headers={
            "X-API-Key": settings.API_KEY,
            settings.MTLS_VERIFY_HEADER: "SUCCESS",
            settings.MTLS_CN_HEADER: "gw-01010101",
        },
    )
    assert good.status_code == 200, good.text


def test_password_policy_and_refresh_revocation_on_change(sec_db):
    app.dependency_overrides[get_db] = override_get_db
    client = TestClient(app)

    # Weak password (<8 chars) rejected by Pydantic validation
    weak = client.post(
        "/auth/register",
        json={
            "full_name": "Weak",
            "employee_id": "EMP_WEAK",
            "designation": "JE",
            "mobile_number": "9999999900",
            "email": "weak@sec.local",
            "password": "123",
            "confirm_password": "123",
        },
    )
    assert weak.status_code == 422

    # Issue a refresh token, change password, and verify refresh token is revoked
    user = sec_db.query(User).filter(User.employee_id == "EMP_ADMIN").first()
    raw_refresh = create_refresh_token()
    sec_db.add(
        RefreshToken(
            user_id=user.id,
            token_hash=hash_refresh_token(raw_refresh),
            expires_at=datetime.utcnow() + timedelta(days=7),
        )
    )
    sec_db.commit()

    app.dependency_overrides[get_current_user] = lambda: user
    chg = client.post(
        "/auth/change-password",
        json={
            "current_password": "StrongPass123",
            "new_password": "NewStrongPass456",
            "confirm_new_password": "NewStrongPass456",
        },
    )
    assert chg.status_code == 200, chg.text

    ref = client.post("/auth/refresh", json={"refresh_token": raw_refresh})
    assert ref.status_code == 401


def test_api_logger_redacts_auth_tokens(sec_db, monkeypatch):
    app.dependency_overrides[get_db] = override_get_db
    monkeypatch.setattr(api_logger, "API_LOGGING_ENABLED", True)
    monkeypatch.setattr(api_logger, "SessionLocal", TestingSessionLocal)
    client = TestClient(app)

    login_resp = client.post(
        "/auth/login",
        json={"employee_id": "EMP_ADMIN", "password": "StrongPass123", "remember_me": False},
    )
    assert login_resp.status_code == 200, login_resp.text
    issued_token = login_resp.json()["data"]["token"]
    issued_refresh = login_resp.json()["data"]["refresh_token"]

    db_check = TestingSessionLocal()
    try:
        log_row = db_check.query(ApiLog).order_by(ApiLog.id.desc()).first()
        assert log_row is not None
        assert log_row.endpoint == "/auth/login"
        assert log_row.response_body == "[REDACTED_AUTH_RESPONSE]"
        assert issued_token not in (log_row.response_body or "")
        assert issued_refresh not in (log_row.response_body or "")
        req_data = json.loads(log_row.request_body)
        assert req_data["password"] == "***"
    finally:
        db_check.close()


def test_global_exception_handler_sanitizes_500(sec_db):
    app.dependency_overrides[get_db] = override_get_db
    client = TestClient(app, raise_server_exceptions=False)

    resp = client.get("/__test_security_boom")
    assert resp.status_code == 500
    body = resp.json()
    assert body["status"] is False
    assert body["message"] == "Internal Server Error"
    assert "secret-internal-dsn-password-leak" not in resp.text
