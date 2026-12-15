import base64
import hashlib
import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from cryptography.fernet import Fernet, InvalidToken
from fastapi import HTTPException
from sqlalchemy.orm import Session

from app.database import SessionLocal, settings
from app.models.models import BackendLicense
from app.services.redis_service import redis_service

REDIS_LICENSE_KEY = "rdpms:license:active"
_CACHE_TTL_SEC = 5.0
_local_cache: Dict[str, Any] = {"checked_at": 0.0, "state": None}


def _get_fernet() -> Fernet:
    raw = (settings.LICENSE_ENCRYPTION_KEY or "").strip()
    if not raw:
        raise HTTPException(status_code=500, detail="LICENSE_ENCRYPTION_KEY is not configured")
    digest = hashlib.sha256(raw.encode("utf-8")).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


def _now_utc_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def generate_license_key(
    days: int, issued_to: Optional[str] = None, notes: Optional[str] = None
) -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    expires_at = now + timedelta(days=days)
    key_id = str(uuid.uuid4())
    payload = {
        "v": 1,
        "key_id": key_id,
        "days": days,
        "iat": int(now.timestamp()),
        "exp": int(expires_at.timestamp()),
        "issued_to": issued_to,
        "notes": notes,
    }
    token = _get_fernet().encrypt(json.dumps(payload).encode("utf-8")).decode("utf-8")
    return {
        "key": token,
        "key_id": key_id,
        "days": days,
        "issued_at": now.isoformat(),
        "expires_at": expires_at.isoformat(),
        "issued_to": issued_to,
    }


def _write_cache(state: Dict[str, Any]) -> None:
    _local_cache["checked_at"] = time.monotonic()
    _local_cache["state"] = state
    if not redis_service.is_fallback and redis_service.client is not None:
        try:
            expires_ts = state.get("exp_ts")
            ttl = max(1, int(expires_ts - time.time())) if expires_ts else 30
            redis_service.client.setex(REDIS_LICENSE_KEY, ttl, json.dumps(state))
        except Exception:
            pass


def verify_and_unlock(token: str, db: Session) -> Dict[str, Any]:
    try:
        decrypted = _get_fernet().decrypt(token.strip().encode("utf-8"))
        data = json.loads(decrypted.decode("utf-8"))
    except (InvalidToken, ValueError, TypeError):
        raise HTTPException(status_code=400, detail="Invalid or tampered license key")

    key_id = str(data.get("key_id") or "")
    exp_ts = int(data.get("exp") or 0)
    iat_ts = int(data.get("iat") or 0)
    days = int(data.get("days") or 0)
    if not key_id or exp_ts <= 0 or days <= 0:
        raise HTTPException(status_code=400, detail="Malformed license payload")

    now_utc = _now_utc_naive()
    expires_at = datetime.fromtimestamp(exp_ts, tz=timezone.utc).replace(tzinfo=None)
    issued_at = datetime.fromtimestamp(iat_ts or exp_ts, tz=timezone.utc).replace(tzinfo=None)

    if now_utc >= expires_at:
        raise HTTPException(status_code=403, detail="License key has already expired")

    key_hash = hashlib.sha256(token.strip().encode("utf-8")).hexdigest()
    existing = db.query(BackendLicense).filter(BackendLicense.key_id == key_id).first()
    if existing and not existing.is_active:
        raise HTTPException(status_code=403, detail="License key was superseded or revoked")

    if not existing:
        db.query(BackendLicense).filter(BackendLicense.is_active == True).update(
            {"is_active": False, "revoked_reason": "superseded"},
            synchronize_session=False,
        )
        db.add(
            BackendLicense(
                key_id=key_id,
                key_hash=key_hash,
                days=days,
                issued_to=data.get("issued_to"),
                notes=data.get("notes"),
                issued_at=issued_at,
                expires_at=expires_at,
                unlocked_at=now_utc,
                is_active=True,
            )
        )
        db.commit()

    remaining_days = max(0, (expires_at - now_utc).days)
    state = {
        "unlocked": True,
        "key_id": key_id,
        "exp_ts": exp_ts,
        "expires_at": expires_at.replace(tzinfo=timezone.utc).isoformat(),
        "issued_to": data.get("issued_to"),
        "days_remaining": remaining_days,
    }
    _write_cache(state)
    return state


def get_active_license_state(force_refresh: bool = False) -> Dict[str, Any]:
    now_mono = time.monotonic()
    cached = _local_cache.get("state")
    if (
        not force_refresh
        and cached is not None
        and (now_mono - _local_cache["checked_at"]) < _CACHE_TTL_SEC
    ):
        if not cached.get("unlocked") or time.time() < float(cached.get("exp_ts") or 0):
            return cached

    if not force_refresh and not redis_service.is_fallback and redis_service.client is not None:
        try:
            raw = redis_service.client.get(REDIS_LICENSE_KEY)
            if raw:
                state = json.loads(raw)
                if state.get("unlocked") and time.time() < float(state.get("exp_ts") or 0):
                    _local_cache["checked_at"] = now_mono
                    _local_cache["state"] = state
                    return state
        except Exception:
            pass

    now_utc = _now_utc_naive()
    with SessionLocal() as db:
        row = (
            db.query(BackendLicense)
            .filter(BackendLicense.is_active == True)
            .order_by(BackendLicense.expires_at.desc())
            .first()
        )
        if row and row.expires_at > now_utc:
            exp_ts = int(row.expires_at.replace(tzinfo=timezone.utc).timestamp())
            state = {
                "unlocked": True,
                "key_id": row.key_id,
                "exp_ts": exp_ts,
                "expires_at": row.expires_at.replace(tzinfo=timezone.utc).isoformat(),
                "issued_to": row.issued_to,
                "days_remaining": max(0, (row.expires_at - now_utc).days),
            }
            _write_cache(state)
            return state

    locked_state = {
        "unlocked": False,
        "reason": "expired" if row else "no_active_license",
        "expires_at": row.expires_at.replace(tzinfo=timezone.utc).isoformat() if row else None,
        "days_remaining": 0,
    }
    _local_cache["checked_at"] = now_mono
    _local_cache["state"] = locked_state
    return locked_state