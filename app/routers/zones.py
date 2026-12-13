from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.orm import Session
from typing import List

from app.auth_utils import require_admin
from app.database import get_db
from app.services.websocket_manager import safe_notify_dashboard
from app.models.models import Zone
from app.models.schemas import ZoneCreate, ZoneUpdate, ZoneResponse, ZoneWithDivisions, DropdownOption, StandardResponse, ZoneDropdownResponse

router = APIRouter(prefix="/zones", tags=["Zones"])


@router.get("", response_model=StandardResponse[List[ZoneResponse]])
@router.get("/", response_model=StandardResponse[List[ZoneResponse]], include_in_schema=False)
def get_all_zones(db: Session = Depends(get_db)):
    """Get all zones"""
    zones = db.query(Zone).order_by(Zone.zone_name).all()
    return {
        "status": True,
        "message": "Success",
        "data": zones
    }


@router.get("/dropdown", response_model=StandardResponse[ZoneDropdownResponse])
def get_zones_dropdown(db: Session = Depends(get_db)):
    """Get zones formatted for frontend dropdown"""
    zones = db.query(Zone).order_by(Zone.zone_name).all()
    options = [
        DropdownOption(id=z.id, label=z.zone_name, code=z.zone_code, hex_id=z.zone_id_hex)
        for z in zones
    ]
    return {
        "status": True,
        "message": "Success",
        "data": {
            "zones": options
        }
    }


@router.get("/{zone_id}", response_model=StandardResponse[ZoneWithDivisions])
def get_zone(zone_id: int, db: Session = Depends(get_db)):
    """Get a single zone with all its divisions"""
    zone = db.query(Zone).filter(Zone.id == zone_id).first()
    if not zone:
        raise HTTPException(status_code=404, detail=f"Zone with id {zone_id} not found")
    return {
        "status": True,
        "message": "Success",
        "data": zone
    }


@router.post("", response_model=StandardResponse[ZoneResponse], status_code=status.HTTP_201_CREATED, dependencies=[Depends(require_admin)])
@router.post("/", response_model=StandardResponse[ZoneResponse], status_code=status.HTTP_201_CREATED, include_in_schema=False, dependencies=[Depends(require_admin)])
def create_zone(payload: ZoneCreate, db: Session = Depends(get_db)):
    """Create a new zone"""
    existing = db.query(Zone).filter(Zone.zone_code == payload.zone_code).first()
    if existing:
        raise HTTPException(status_code=400, detail=f"Zone with code '{payload.zone_code}' already exists")

    zone_data = payload.model_dump()
    if not zone_data.get("zone_id_hex"):
        all_zones = db.query(Zone).all()
        existing_hex_vals = []
        for z in all_zones:
            try:
                existing_hex_vals.append(int(z.zone_id_hex, 16))
            except ValueError:
                pass
        next_val = max(existing_hex_vals) + 1 if existing_hex_vals else 0
        zone_data["zone_id_hex"] = f"{next_val:02X}"

    zone = Zone(**zone_data)
    db.add(zone)
    db.commit()
    db.refresh(zone)
    safe_notify_dashboard("zone_updated")
    return {
        "status": True,
        "message": "Success",
        "data": zone
    }


@router.put("/{zone_id}", response_model=StandardResponse[ZoneResponse], dependencies=[Depends(require_admin)])
def update_zone(zone_id: int, payload: ZoneUpdate, db: Session = Depends(get_db)):
    """Update a zone"""
    zone = db.query(Zone).filter(Zone.id == zone_id).first()
    if not zone:
        raise HTTPException(status_code=404, detail=f"Zone with id {zone_id} not found")

    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(zone, field, value)

    db.commit()
    db.refresh(zone)
    safe_notify_dashboard("zone_updated")
    return {
        "status": True,
        "message": "Success",
        "data": zone
    }


@router.delete("/{zone_id}", status_code=status.HTTP_204_NO_CONTENT, dependencies=[Depends(require_admin)])
def delete_zone(zone_id: int, db: Session = Depends(get_db)):
    """Delete a zone (also deletes related divisions and stations)"""
    zone = db.query(Zone).filter(Zone.id == zone_id).first()
    if not zone:
        raise HTTPException(status_code=404, detail=f"Zone with id {zone_id} not found")

    from app.models.models import User, Division
    div_ids = [d.id for d in db.query(Division).filter(Division.zone_id == zone_id).all()]
    db.query(User).filter(User.zone_id == zone_id).update({"zone_id": None})
    if div_ids:
        db.query(User).filter(User.division_id.in_(div_ids)).update({"division_id": None})

    db.delete(zone)
    db.commit()
    safe_notify_dashboard("zone_updated")
