from typing import Optional
from fastapi import APIRouter, Depends, Header, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.auth_utils import constant_time_equals
from app.database import get_db, settings
from app.limiter import limiter
from app.services.license_service import (
    generate_license_key,
    get_active_license_state,
    verify_and_unlock,
)

router = APIRouter(prefix="/api", tags=["License & Access Gate"])


class GenerateKeyRequest(BaseModel):
    days: int = Field(..., ge=1, le=3650, description="License validity in days (1-3650)")
    issued_to: Optional[str] = Field(None, max_length=120)
    notes: Optional[str] = Field(None, max_length=255)


class UnlockRequest(BaseModel):
    key: str = Field(..., min_length=10)


@router.post("/generate-key")
def generate_key(
    payload: GenerateKeyRequest,
    x_master_key: Optional[str] = Header(None, alias="X-Master-Key"),
):
    if not settings.LICENSE_ALLOW_GENERATE_ENDPOINT:
        raise HTTPException(status_code=403, detail="Key generation endpoint is disabled")
    if not constant_time_equals(x_master_key, settings.LICENSE_MASTER_KEY):
        raise HTTPException(status_code=401, detail="Invalid or missing X-Master-Key")

    data = generate_license_key(
        days=payload.days,
        issued_to=payload.issued_to,
        notes=payload.notes,
    )
    return {"status": True, "message": "License key generated", "data": data}


@router.post("/unlock")
@limiter.limit("10/minute")
def unlock_backend(
    request: Request,
    payload: UnlockRequest,
    db: Session = Depends(get_db),
):
    data = verify_and_unlock(payload.key, db)
    return {"status": True, "message": "Backend unlocked successfully", "data": data}


@router.get("/license/status")
def license_status():
    state = get_active_license_state(force_refresh=True)
    return {
        "status": True,
        "message": "Success",
        "data": {
            "enforcement_enabled": settings.LICENSE_ENFORCEMENT_ENABLED,
            **state,
        },
    }