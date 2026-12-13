"""
Assets router — serves:
  1. Asset type dropdown (with display groups matching the dashboard UI)
  2. Parameter type and representation listings
  3. Threshold CRUD (create / read / update / delete)
"""
import csv
import io
from datetime import date, datetime
from typing import List, Optional, Any, Union

from fastapi import APIRouter, Depends, HTTPException, status, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.auth_utils import require_write_access
from app.database import get_db
from app.services.websocket_manager import safe_notify_dashboard
from app.models.models import AssetInventory, Division, Threshold, Station, Zone, AssetTypeMaster, Asset, Gateway, AssetParameter, Role
from app.models.schemas import (
    AssetDetailResponse,
    AssetDetailRow,
    AssetInventoryCreate,
    AssetInventoryResponse,
    AssetInventoryUpdate,
    AssetMakeOption,
    AssetTypeOption,
    AssetTypeGroupOption,
    ParameterTypeOption,
    ParameterReprOption,
    ThresholdCreate,
    ThresholdUpdate,
    ThresholdResponse,
    ZoneMinimalResponse,
    DivisionMinimalResponse,
    StationMinimalResponse,
    AssetFiltersResponse,
    DropdownOption,
    AlertFilterOption,
    AssetCreate,
    AssetListResponse,
    AssetResponse,
    AssetUpdate,
    AssetParameterUpdate,
    AssetParameterResponse,
    AssetParameterListResponse,
    StandardResponse
)
from app.constants import (
    ASSET_TYPE_MAP,
    ASSET_TYPE_DISPLAY_GROUPS,
    PARAMETER_TYPE_MAP,
    PARAMETER_REPR_MAP,
)

router = APIRouter(prefix="/assets", tags=["Assets & Thresholds"])


def _blank_to_none(value: Optional[str]) -> Optional[str]:
    if not isinstance(value, str):
        return None
    val = value.strip()
    return None if val == "" else val


def _resolve_asset_types_to_hex(db: Session, asset_type: Optional[str]) -> Optional[str]:
    asset_type = _blank_to_none(asset_type)
    if not asset_type:
        return None

    parts = [p.strip() for p in asset_type.split(",") if p.strip()]
    
    # Prioritize resolving parts as hex codes or display group names.
    group_map = {k.lower(): v for k, v in ASSET_TYPE_DISPLAY_GROUPS.items()}
    hex_list = []
    has_resolved = False
    for part in parts:
        part_upper = part.upper()
        part_lower = part.lower()
        if part_upper in ASSET_TYPE_MAP:
            hex_list.append(part_upper)
            has_resolved = True
        elif part_lower in group_map:
            hex_list.extend(group_map[part_lower])
            has_resolved = True
            
    if has_resolved:
        return ",".join(hex_list) if hex_list else "IMPOSSIBLE_HEX"

    # Fallback to database IDs if not matched by hex/group name and all parts are digits
    if all(p.isdigit() for p in parts):
        ids = [int(p) for p in parts]
        db_types = db.query(AssetTypeMaster).filter(AssetTypeMaster.id.in_(ids)).all()
        hexes = [t.asset_type_id for t in db_types if t.asset_type_id]
        if not hexes:
            return "IMPOSSIBLE_HEX"
        return ",".join(hexes)

    return None


def _parse_list_param(param: Any) -> Optional[List[Any]]:
    if param is None:
        return None
    if isinstance(param, (list, tuple)):
        result = []
        for item in param:
            if isinstance(item, str):
                result.extend([p.strip() for p in item.split(",") if p.strip()])
            else:
                result.append(item)
        return result if result else None
    if isinstance(param, str):
        parts = [p.strip() for p in param.split(",") if p.strip()]
        return parts if parts else None
    return [param]


def _resolve_location_ids(
    db: Session,
    zones: Any = None,
    divisions: Any = None,
    stations: Any = None
) -> tuple[Optional[List[int]], Optional[List[int]], Optional[List[int]]]:
    """Resolve zone/division/station codes or IDs to database IDs in a cascading manner."""
    zone_ids = None
    division_ids = None
    station_ids = None

    zones_list = _parse_list_param(zones)
    divisions_list = _parse_list_param(divisions)
    stations_list = _parse_list_param(stations)

    # 1. Resolve Zones
    if zones_list is not None:
        zone_ids = []
        for item in zones_list:
            s_item = str(item).strip()
            if not s_item or s_item.upper() == "ALL" or s_item == "0":
                continue
            if s_item.isdigit():
                z = db.query(Zone).filter(Zone.id == int(s_item)).first()
                if z and z.id not in zone_ids:
                    zone_ids.append(z.id)
            z_codes = db.query(Zone).filter(
                (Zone.zone_code.ilike(s_item)) | (Zone.zone_name.ilike(s_item))
            ).all()
            for z in z_codes:
                if z.id not in zone_ids:
                    zone_ids.append(z.id)
        if not zone_ids and not any(str(x).upper() in ("ALL", "0", "") for x in zones_list):
            zone_ids = []
        elif any(str(x).upper() in ("ALL", "0", "") for x in zones_list) and not zone_ids:
            zone_ids = None

    # 2. Resolve Divisions
    if divisions_list is not None:
        division_ids = []
        for item in divisions_list:
            s_item = str(item).strip()
            if not s_item or s_item.upper() == "ALL" or s_item == "0":
                continue
            query = db.query(Division)
            if zone_ids is not None:
                query = query.filter(Division.zone_id.in_(zone_ids))
            if s_item.isdigit():
                d = query.filter(Division.id == int(s_item)).first()
                if d and d.id not in division_ids:
                    division_ids.append(d.id)
            d_codes = query.filter(
                (Division.division_code.ilike(s_item)) | (Division.division_name.ilike(s_item))
            ).all()
            for d in d_codes:
                if d.id not in division_ids:
                    division_ids.append(d.id)
        if not division_ids and not any(str(x).upper() in ("ALL", "0", "") for x in divisions_list):
            division_ids = []
        elif any(str(x).upper() in ("ALL", "0", "") for x in divisions_list) and not division_ids:
            division_ids = None

    # 3. Resolve Stations
    if stations_list is not None:
        station_ids = []
        for item in stations_list:
            s_item = str(item).strip()
            if not s_item or s_item.upper() == "ALL" or s_item == "0":
                continue
            query = db.query(Station).join(Division, Division.id == Station.division_id)
            if division_ids is not None:
                query = query.filter(Station.division_id.in_(division_ids))
            elif zone_ids is not None:
                query = query.filter(Division.zone_id.in_(zone_ids))

            if s_item.isdigit():
                s = query.filter(Station.id == int(s_item)).first()
                if s and s.id not in station_ids:
                    station_ids.append(s.id)
            s_codes = query.filter(
                (Station.station_code.ilike(s_item)) | (Station.station_name.ilike(s_item))
            ).all()
            for s in s_codes:
                if s.id not in station_ids:
                    station_ids.append(s.id)
        if not station_ids and not any(str(x).upper() in ("ALL", "0", "") for x in stations_list):
            station_ids = []
        elif any(str(x).upper() in ("ALL", "0", "") for x in stations_list) and not station_ids:
            station_ids = None

    return zone_ids, division_ids, station_ids


def _resolve_asset_make(db: Session, raw_make: Optional[str]) -> Optional[str]:
    if not raw_make:
        return None
    s = str(raw_make).strip()
    if not s or s.upper() in ("ALL", "0"):
        return None
    if s.isdigit():
        make_idx = int(s)
        makes_inv = db.query(AssetInventory.asset_make).distinct().all()
        makes_asset = db.query(Asset.make).distinct().all()
        makes_set = {r[0].strip() for r in makes_inv if r[0]} | {r[0].strip() for r in makes_asset if r[0]}
        sorted_makes = sorted(list(makes_set)) or ["Alstom", "Ansaldo", "CEL", "Siemens", "Kernex", "Medha"]
        if 1 <= make_idx <= len(sorted_makes):
            return sorted_makes[make_idx - 1]
    return s


# ── Asset Type Endpoints ──────────────────────────────────────────────────────

@router.get("/types", response_model=StandardResponse[List[AssetTypeOption]])
def list_asset_types(db: Session = Depends(get_db)):
    """
    Return a flat list of all asset types.
    Each entry includes the display group label so the frontend can group them.
    """
    # Build reverse map: hex → group_label
    hex_to_group: dict[str, str] = {}
    for group_label, hexes in ASSET_TYPE_DISPLAY_GROUPS.items():
        for h in hexes:
            hex_to_group[h] = group_label

    db_types = db.query(AssetTypeMaster).order_by(AssetTypeMaster.asset_type_id).all()
    result = []
    for idx, t in enumerate(db_types, start=1):
        result.append(AssetTypeOption(
            id=idx,
            hex_id=t.asset_type_id,
            code=t.asset_type_code,
            label=t.asset_type_name,
            group_label=hex_to_group.get(t.asset_type_id, t.asset_type_name),
        ))
    return {
        "status": True,
        "message": "Success",
        "data": result
    }


@router.get("/types/grouped", response_model=StandardResponse[List[AssetTypeGroupOption]])
def list_asset_types_grouped(db: Session = Depends(get_db)):
    """
    Return asset types grouped by dashboard display group.
    This directly mirrors the Asset Type dropdown in the Telemetry Live screen:
    All / Point Machine / DC Track Circuit / AC Track Circuit /
    Main Signal / Axle Counter / LC Gate / BPAC / IPS / Battery
    """
    db_types_map = {t.asset_type_id: t for t in db.query(AssetTypeMaster).all()}

    groups = []
    group_id = 1
    member_id = 1
    for group_label, hexes in ASSET_TYPE_DISPLAY_GROUPS.items():
        members = []
        for h in hexes:
            t = db_types_map.get(h)
            if t:
                members.append(AssetTypeOption(
                    id=member_id,
                    hex_id=h,
                    code=t.asset_type_code,
                    label=t.asset_type_name,
                    group_label=group_label,
                ))
                member_id += 1
        groups.append(AssetTypeGroupOption(
            id=group_id,
            group_label=group_label,
            asset_type_hexes=hexes,
            members=members,
        ))
        group_id += 1
    return {
        "status": True,
        "message": "Success",
        "data": groups
    }


# ── Parameter Type Endpoints ──────────────────────────────────────────────────

@router.get("/parameters", response_model=StandardResponse[List[ParameterTypeOption]])
def list_parameter_types(
    asset_type: Optional[str] = Query(
        None,
        description="Filter by asset_type database ID to get only relevant parameters"
    ),
    db: Session = Depends(get_db),
):
    """
    Return all known parameter types (bytes 4–5 of para_id).
    These become the chart panel titles (e.g. 'Avg Current (A)', 'Peak Current (A)').

    Optionally filter by asset_type_hex to return only parameters relevant
    to a specific asset — useful for dynamically populating a parameter selector.
    """
    # For now the map is global; asset-specific filtering can be added
    # when a param-to-asset mapping table is defined.
    result = [
        ParameterTypeOption(
            hex_id=hex_id,
            code=info[0],
            label=info[1],
            unit=info[2],
        )
        for hex_id, info in PARAMETER_TYPE_MAP.items()
    ]
    sorted_result = sorted(result, key=lambda x: x.hex_id)
    return {
        "status": True,
        "message": "Success",
        "data": sorted_result
    }


@router.get("/representations", response_model=StandardResponse[List[ParameterReprOption]])
def list_representations():
    """
    Return all parameter representation types (byte 8 of para_id).
    E.g. Instantaneous, Average, Maximum, Minimum, RMS.
    """
    options = [
        ParameterReprOption(hex_id=h, code=info[0], label=info[1])
        for h, info in PARAMETER_REPR_MAP.items()
    ]
    return {
        "status": True,
        "message": "Success",
        "data": options
    }


# ── Asset Inventory / Asset Detail ────────────────────────────────────────────

def _asset_detail_query(
    db: Session,
    zone_id: Optional[Union[int, str]] = None,
    division_id: Optional[Union[int, str]] = None,
    station_id: Optional[Union[int, str]] = None,
    asset_type_hex: Optional[str] = None,
    asset_make: Optional[str] = None,
    zone_ids: Optional[List[int]] = None,
    division_ids: Optional[List[int]] = None,
    station_ids: Optional[List[int]] = None,
):
    q = (
        db.query(
            AssetInventory.id.label("id"),
            Zone,
            Division,
            Station,
            AssetInventory.asset_type_hex.label("asset_type_hex"),
            AssetInventory.asset_make.label("asset_make"),
            func.sum(AssetInventory.count).label("count"),
        )
        .join(Station, Station.id == AssetInventory.station_id)
        .join(Division, Division.id == Station.division_id)
        .join(Zone, Zone.id == Division.zone_id)
    )

    if zone_ids is not None:
        q = q.filter(Zone.id.in_(zone_ids))
    elif zone_id is not None:
        q = q.filter(Zone.id == zone_id)

    if division_ids is not None:
        q = q.filter(Division.id.in_(division_ids))
    elif division_id is not None:
        q = q.filter(Division.id == division_id)

    if station_ids is not None:
        q = q.filter(Station.id.in_(station_ids))
    elif station_id is not None:
        q = q.filter(Station.id == station_id)

    if asset_type_hex:
        hex_list = [h.strip().upper() for h in asset_type_hex.split(",") if h.strip()]
        if len(hex_list) == 1:
            q = q.filter(AssetInventory.asset_type_hex == hex_list[0])
        elif len(hex_list) > 1:
            q = q.filter(AssetInventory.asset_type_hex.in_(hex_list))
    if asset_make:
        q = q.filter(func.lower(AssetInventory.asset_make) == asset_make.lower())

    return (
        q.group_by(
            AssetInventory.id,
            Zone.id,
            Division.id,
            Station.id,
            AssetInventory.asset_type_hex,
            AssetInventory.asset_make,
        )
        .order_by(
            Zone.zone_code,
            Division.division_code,
            Station.station_code,
            AssetInventory.asset_type_hex,
            AssetInventory.asset_make,
        )
    )


def _asset_detail_rows(raw_rows) -> List[AssetDetailRow]:
    rows: List[AssetDetailRow] = []
    for idx, row in enumerate(raw_rows, start=1):
        asset_info = ASSET_TYPE_MAP.get(row.asset_type_hex)
        rows.append(AssetDetailRow(
            id=row.id,
            sr=idx,
            zone_id=row.Zone.id,
            zone=ZoneMinimalResponse.model_validate(row.Zone),
            division_id=row.Division.id,
            division=DivisionMinimalResponse.model_validate(row.Division),
            station_id=row.Station.id,
            station=StationMinimalResponse.model_validate(row.Station),
            asset_type_hex=row.asset_type_hex,
            asset_type=asset_info[1] if asset_info else row.asset_type_hex,
            asset_make=row.asset_make,
            count=int(row.count or 0),
        ))
    return rows


@router.get("/detail", response_model=StandardResponse[AssetDetailResponse])
def get_asset_detail(
    zone_id: Optional[Union[int, str]] = Query(None),
    zone_code: Optional[str] = Query(None),
    zone: Optional[str] = Query(None),
    division_id: Optional[Union[int, str]] = Query(None),
    division_code: Optional[str] = Query(None),
    division: Optional[str] = Query(None),
    station_id: Optional[Union[int, str]] = Query(None),
    station_code: Optional[str] = Query(None),
    station: Optional[str] = Query(None),
    asset_type: Optional[str] = Query(None),
    asset_type_hex: Optional[str] = Query(None),
    asset_make: Optional[str] = Query(None),
    make: Optional[str] = Query(None),
    view: str = Query("table", description="Frontend view mode. Currently supports table data."),
    db: Session = Depends(get_db),
):
    """
    Return Asset Detail report rows for the frontend table.

    Filters map to the UI controls: Zone, Division, Station, Asset Type,
    View, and Asset Make.
    """
    z_param = zone_id if zone_id is not None else (zone_code if zone_code is not None else zone)
    d_param = division_id if division_id is not None else (division_code if division_code is not None else division)
    s_param = station_id if station_id is not None else (station_code if station_code is not None else station)
    zone_ids, division_ids, station_ids = _resolve_location_ids(db, z_param, d_param, s_param)

    raw_type = asset_type or asset_type_hex
    resolved_hex = _resolve_asset_types_to_hex(db, raw_type)
    resolved_make = _resolve_asset_make(db, asset_make or make)

    raw_rows = _asset_detail_query(
        db=db,
        asset_type_hex=resolved_hex,
        asset_make=resolved_make,
        zone_ids=zone_ids,
        division_ids=division_ids,
        station_ids=station_ids,
    ).all()
    rows = _asset_detail_rows(raw_rows)
    response_data = AssetDetailResponse(
        as_on=date.today().isoformat(),
        total=sum(row.count for row in rows),
        rows=rows,
    )
    return {
        "status": True,
        "message": "Success",
        "data": response_data
    }


@router.get("/detail/download")
def download_asset_detail(
    zone_id: Optional[Union[int, str]] = Query(None),
    zone_code: Optional[str] = Query(None),
    zone: Optional[str] = Query(None),
    division_id: Optional[Union[int, str]] = Query(None),
    division_code: Optional[str] = Query(None),
    division: Optional[str] = Query(None),
    station_id: Optional[Union[int, str]] = Query(None),
    station_code: Optional[str] = Query(None),
    station: Optional[str] = Query(None),
    asset_type: Optional[str] = Query(None),
    asset_type_hex: Optional[str] = Query(None),
    asset_make: Optional[str] = Query(None),
    make: Optional[str] = Query(None),
    db: Session = Depends(get_db),
):
    """Download the Asset Detail report as CSV."""
    z_param = zone_id if zone_id is not None else (zone_code if zone_code is not None else zone)
    d_param = division_id if division_id is not None else (division_code if division_code is not None else division)
    s_param = station_id if station_id is not None else (station_code if station_code is not None else station)
    zone_ids, division_ids, station_ids = _resolve_location_ids(db, z_param, d_param, s_param)

    raw_type = asset_type or asset_type_hex
    resolved_hex = _resolve_asset_types_to_hex(db, raw_type)
    resolved_make = _resolve_asset_make(db, asset_make or make)

    raw_rows = _asset_detail_query(
        db=db,
        asset_type_hex=resolved_hex,
        asset_make=resolved_make,
        zone_ids=zone_ids,
        division_ids=division_ids,
        station_ids=station_ids,
    ).all()
    rows = _asset_detail_rows(raw_rows)

    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["SR", "ZONE", "DIVISION", "STATION", "ASSET TYPE", "ASSET MAKE", "COUNT"])
    for row in rows:
        writer.writerow([
            row.sr,
            row.zone.zone_code if row.zone else "",
            row.division.division_code if row.division else "",
            row.station.station_code if row.station else "",
            row.asset_type,
            row.asset_make,
            row.count,
        ])
    writer.writerow(["", "", "", "", "", "Total", sum(row.count for row in rows)])
    output.seek(0)

    filename = f"asset_detail_{date.today().isoformat()}.csv"
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/makes", response_model=StandardResponse[List[AssetMakeOption]])
def list_asset_makes(
    asset_type: Optional[str] = Query(None),
    station_id: Optional[int] = Query(None),
    db: Session = Depends(get_db),
):
    """Return distinct asset makes for the Asset Make dropdown."""
    asset_type_hex = _resolve_asset_types_to_hex(db, asset_type)
    q = db.query(AssetInventory.asset_make).distinct()
    if asset_type_hex:
        hex_list = [h.strip().upper() for h in asset_type_hex.split(",") if h.strip()]
        if len(hex_list) == 1:
            q = q.filter(AssetInventory.asset_type_hex == hex_list[0])
        elif len(hex_list) > 1:
            q = q.filter(AssetInventory.asset_type_hex.in_(hex_list))
    if station_id is not None:
        q = q.filter(AssetInventory.station_id == station_id)

    makes = [row.asset_make for row in q.order_by(AssetInventory.asset_make).all()]
    options = [
        AssetMakeOption(id=idx, label=make, value=make)
        for idx, make in enumerate(makes, start=1)
    ]
    return {
        "status": True,
        "message": "Success",
        "data": options
    }


@router.get("/filters", response_model=StandardResponse[AssetFiltersResponse])
def get_asset_filters(db: Session = Depends(get_db)):
    """Return dropdown data for the Asset Detail / Inventory filter bar."""
    zones = db.query(Zone).order_by(Zone.zone_name).all()
    divisions = db.query(Division).order_by(Division.division_name).all()
    stations = db.query(Station).order_by(Station.station_name).all()

    makes_inv = db.query(AssetInventory.asset_make).distinct().all()
    makes_asset = db.query(Asset.make).distinct().all()
    makes_set = set()
    for row in makes_inv:
        if row[0]:
            makes_set.add(row[0].strip())
    for row in makes_asset:
        if row[0]:
            makes_set.add(row[0].strip())
    makes = sorted(list(makes_set))
    if not makes:
        makes = ["Alstom", "Ansaldo", "CEL", "Siemens", "Kernex", "Medha"]
    asset_makes_list = [
        AssetMakeOption(id=idx, label=make, value=make)
        for idx, make in enumerate(makes, start=1)
    ]

    # Fetch all masters
    all_masters = db.query(AssetTypeMaster).all()
    db_types_by_id = {t.id: t for t in all_masters}
    db_types_map = {t.asset_type_id.upper(): t for t in all_masters}

    # Set of tuples: (hex, zone_id, zone_code, zone_name, division_id, division_code, division_name, station_id, station_code, station_name)
    available_combinations = set()

    # 1. Add from Station.asset_types column
    stations_info = (
        db.query(
            Station.id.label("station_id"),
            Station.station_code.label("station_code"),
            Station.station_name.label("station_name"),
            Station.asset_types.label("station_asset_types"),
            Division.id.label("division_id"),
            Division.division_code.label("division_code"),
            Division.division_name.label("division_name"),
            Zone.id.label("zone_id"),
            Zone.zone_code.label("zone_code"),
            Zone.zone_name.label("zone_name")
        )
        .join(Division, Division.id == Station.division_id)
        .join(Zone, Zone.id == Division.zone_id)
        .all()
    )

    for s in stations_info:
        at_list = s.station_asset_types
        if at_list and isinstance(at_list, list):
            for tid in at_list:
                t_master = db_types_by_id.get(tid)
                if not t_master and isinstance(tid, str):
                    t_master = db_types_map.get(tid.upper())
                if t_master:
                    available_combinations.add((
                        t_master.asset_type_id.upper(),
                        s.zone_id, s.zone_code, s.zone_name,
                        s.division_id, s.division_code, s.division_name,
                        s.station_id, s.station_code, s.station_name
                    ))

    # 2. Add from actual assets in the Asset table (as fallback / extra safety)
    asset_locations = (
        db.query(
            Asset.asset_type_hex.label("asset_type_hex"),
            Station.id.label("station_id"),
            Station.station_code.label("station_code"),
            Station.station_name.label("station_name"),
            Division.id.label("division_id"),
            Division.division_code.label("division_code"),
            Division.division_name.label("division_name"),
            Zone.id.label("zone_id"),
            Zone.zone_code.label("zone_code"),
            Zone.zone_name.label("zone_name")
        )
        .join(Station, Station.id == Asset.station_id)
        .join(Division, Division.id == Station.division_id)
        .join(Zone, Zone.id == Division.zone_id)
        .distinct()
        .all()
    )

    for row in asset_locations:
        if row.asset_type_hex:
            available_combinations.add((
                row.asset_type_hex.upper(),
                row.zone_id, row.zone_code, row.zone_name,
                row.division_id, row.division_code, row.division_name,
                row.station_id, row.station_code, row.station_name
            ))

    flat_asset_types = []
    member_id = 1
    seen_combinations = set()

    for group_label, hexes in ASSET_TYPE_DISPLAY_GROUPS.items():
        # Find all available combinations matching any hex in this display group
        group_combs = []
        for h in hexes:
            t = db_types_map.get(h.upper())
            if t:
                for comb in available_combinations:
                    comb_hex = comb[0]
                    if comb_hex.upper() == h.upper():
                        group_combs.append((t, comb))

        # De-duplicate by (group_label, zone_id, division_id, station_id)
        for t, comb in group_combs:
            comb_key = (group_label, comb[1], comb[4], comb[7])
            if comb_key not in seen_combinations:
                seen_combinations.add(comb_key)
                
                # hex_id represents all hex codes in this group, separated by commas
                group_hex_str = ",".join(hexes)
                
                flat_asset_types.append(AssetTypeOption(
                    id=t.id,
                    hex_id=group_hex_str,
                    code=t.asset_type_code,
                    label=group_label,
                    group_label=group_label,
                    zone_id=comb[1],
                    zone_code=comb[2],
                    zone_name=comb[3],
                    division_id=comb[4],
                    division_code=comb[5],
                    division_name=comb[6],
                    station_id=comb[7],
                    station_code=comb[8],
                    station_name=comb[9],
                ))
                member_id += 1

    zones_by_id = {z.id: z for z in zones}
    divisions_by_id = {d.id: d for d in divisions}

    zones_list = [
        DropdownOption(id=z.id, label=z.zone_name, code=z.zone_code, hex_id=z.zone_id_hex, value=z.zone_code, zone_name=z.zone_name)
        for z in zones
    ]

    divisions_list = []
    for d in divisions:
        z = zones_by_id.get(d.zone_id)
        divisions_list.append(DropdownOption(
            id=d.id,
            label=d.division_name,
            code=d.division_code,
            hex_id=d.division_id_hex,
            value=d.division_code,
            zone_id=d.zone_id,
            zone_code=z.zone_code if z else None,
            zone_name=z.zone_name if z else None,
            division_name=d.division_name
        ))

    stations_list = []
    for s in stations:
        d = divisions_by_id.get(s.division_id)
        z = zones_by_id.get(d.zone_id) if d else None
        stations_list.append(DropdownOption(
            id=s.id,
            label=s.station_name,
            code=s.station_code,
            hex_id=s.station_id_hex,
            value=s.station_code,
            division_id=s.division_id,
            division_code=d.division_code if d else None,
            division_name=d.division_name if d else None,
            zone_id=d.zone_id if d else None,
            zone_code=z.zone_code if z else None,
            zone_name=z.zone_name if z else None,
            station_name=s.station_name
        ))

    roles = db.query(Role).order_by(Role.id).all()
    roles_list = [
        AlertFilterOption(id=r.id, label=r.display_name or r.name, value=str(r.id))
        for r in roles
    ]

    response_data = AssetFiltersResponse(
        zones=zones_list,
        divisions=divisions_list,
        stations=stations_list,
        asset_types=flat_asset_types,
        asset_makes=asset_makes_list,
        roles=roles_list,
    )
    return {
        "status": True,
        "message": "Success",
        "data": response_data
    }


@router.get("/inventory", response_model=StandardResponse[List[AssetInventoryResponse]])
def list_asset_inventory(
    zone_id:        Optional[Union[int, str]] = Query(None, description="Filter by zone ID/code/name"),
    zone_code:      Optional[str]             = Query(None, description="Filter by zone code"),
    zone:           Optional[str]             = Query(None, description="Filter by zone code or name"),
    division_id:    Optional[Union[int, str]] = Query(None, description="Filter by division ID/code/name"),
    division_code:  Optional[str]             = Query(None, description="Filter by division code"),
    division:       Optional[str]             = Query(None, description="Filter by division code or name"),
    station_id:     Optional[Union[int, str]] = Query(None, description="Filter by station ID/code/name"),
    station_code:   Optional[str]             = Query(None, description="Filter by station code"),
    station:        Optional[str]             = Query(None, description="Filter by station code or name"),
    asset_type:     Optional[Union[int, str]] = Query(None, description="Filter by asset type (ID, hex, or name)"),
    asset_type_hex: Optional[str]             = Query(None, description="Filter by asset type hex code"),
    asset_make:     Optional[Union[int, str]] = Query(None, description="Filter by asset make (ID, name, or 'ALL')"),
    make:           Optional[Union[int, str]] = Query(None, description="Filter by asset make"),
    db: Session = Depends(get_db),
):
    """List raw asset inventory records used by the Asset Detail report."""
    z_param = zone_id if zone_id is not None else (zone_code if zone_code is not None else zone)
    d_param = division_id if division_id is not None else (division_code if division_code is not None else division)
    s_param = station_id if station_id is not None else (station_code if station_code is not None else station)
    zone_ids, division_ids, station_ids = _resolve_location_ids(db, z_param, d_param, s_param)

    raw_type = asset_type if asset_type is not None else asset_type_hex
    raw_type_str = str(raw_type) if raw_type is not None else None
    resolved_type_hex = _resolve_asset_types_to_hex(db, raw_type_str)
    resolved_make = _resolve_asset_make(db, str(asset_make) if asset_make is not None else (str(make) if make is not None else None))

    q = db.query(AssetInventory)
    if zone_ids is not None or division_ids is not None or station_ids is not None:
        q = (
            q.join(Station, Station.id == AssetInventory.station_id)
            .join(Division, Division.id == Station.division_id)
            .join(Zone, Zone.id == Division.zone_id)
        )
        if station_ids is not None:
            q = q.filter(Station.id.in_(station_ids))
        if division_ids is not None:
            q = q.filter(Division.id.in_(division_ids))
        if zone_ids is not None:
            q = q.filter(Zone.id.in_(zone_ids))
    elif s_param is not None:
        if str(s_param).isdigit():
            q = q.filter(AssetInventory.station_id == int(s_param))
        else:
            q = q.join(Station, Station.id == AssetInventory.station_id).filter(
                (Station.station_code.ilike(str(s_param))) | (Station.station_name.ilike(str(s_param)))
            )

    if resolved_type_hex:
        hex_list = [h.strip().upper() for h in resolved_type_hex.split(",") if h.strip()]
        if len(hex_list) == 1:
            q = q.filter(AssetInventory.asset_type_hex == hex_list[0])
        elif len(hex_list) > 1:
            q = q.filter(AssetInventory.asset_type_hex.in_(hex_list))
    if resolved_make:
        q = q.filter(func.lower(AssetInventory.asset_make) == resolved_make.lower())

    rows = q.order_by(AssetInventory.station_id, AssetInventory.asset_type_hex, AssetInventory.asset_make).all()
    return {
        "status": True,
        "message": "Success",
        "data": rows
    }


@router.post("/inventory", response_model=StandardResponse[AssetInventoryResponse], status_code=status.HTTP_201_CREATED, dependencies=[Depends(require_write_access)])
def create_asset_inventory(payload: AssetInventoryCreate, db: Session = Depends(get_db)):
    """Create a raw asset inventory record."""
    if payload.asset_type_hex.upper() not in ASSET_TYPE_MAP:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown asset_type_hex '{payload.asset_type_hex}'. See GET /assets/types."
        )
    station = db.query(Station).filter(Station.id == payload.station_id).first()
    if not station:
        raise HTTPException(status_code=404, detail=f"Station {payload.station_id} not found")
    if payload.count < 0:
        raise HTTPException(status_code=400, detail="count must be greater than or equal to 0")

    record = AssetInventory(
        station_id=payload.station_id,
        asset_type_hex=payload.asset_type_hex.upper(),
        asset_make=payload.asset_make.strip(),
        count=payload.count,
    )
    db.add(record)
    try:
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(
            status_code=409,
            detail="Asset inventory for this station_id + asset_type_hex + asset_make already exists. Use PUT to update it."
        )
    db.refresh(record)
    return {
        "status": True,
        "message": "Success",
        "data": record
    }


@router.put("/inventory/{inventory_id}", response_model=StandardResponse[AssetInventoryResponse], dependencies=[Depends(require_write_access)])
def update_asset_inventory(
    inventory_id: int,
    payload: AssetInventoryUpdate,
    db: Session = Depends(get_db),
):
    """Update a raw asset inventory record."""
    record = db.query(AssetInventory).filter(AssetInventory.id == inventory_id).first()
    if not record:
        raise HTTPException(status_code=404, detail=f"Asset inventory {inventory_id} not found")

    data = payload.model_dump(exclude_unset=True)
    if "station_id" in data:
        station = db.query(Station).filter(Station.id == data["station_id"]).first()
        if not station:
            raise HTTPException(status_code=404, detail=f"Station {data['station_id']} not found")
    if "asset_type_hex" in data:
        data["asset_type_hex"] = data["asset_type_hex"].upper()
        if data["asset_type_hex"] not in ASSET_TYPE_MAP:
            raise HTTPException(
                status_code=400,
                detail=f"Unknown asset_type_hex '{data['asset_type_hex']}'. See GET /assets/types."
            )
    if "asset_make" in data:
        data["asset_make"] = data["asset_make"].strip()
    if "count" in data and data["count"] < 0:
        raise HTTPException(status_code=400, detail="count must be greater than or equal to 0")

    for field, value in data.items():
        setattr(record, field, value)

    try:
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(
            status_code=409,
            detail="Asset inventory for this station_id + asset_type_hex + asset_make already exists."
        )
    db.refresh(record)
    return {
        "status": True,
        "message": "Success",
        "data": record
    }


@router.delete("/inventory/{inventory_id}", status_code=status.HTTP_204_NO_CONTENT, dependencies=[Depends(require_write_access)])
def delete_asset_inventory(inventory_id: int, db: Session = Depends(get_db)):
    """Delete a raw asset inventory record."""
    record = db.query(AssetInventory).filter(AssetInventory.id == inventory_id).first()
    if not record:
        raise HTTPException(status_code=404, detail=f"Asset inventory {inventory_id} not found")
    db.delete(record)
    db.commit()


# ── Threshold CRUD ────────────────────────────────────────────────────────────

@router.get("/thresholds", response_model=StandardResponse[List[ThresholdResponse]])
def list_thresholds(
    asset_type: Optional[str] = Query(None),
    station_id: Optional[int] = Query(None),
    db: Session = Depends(get_db),
):
    """
    List thresholds. Filter by asset_type_hex and/or station_id.
    Results with station_id=NULL are global defaults.
    """
    asset_type_hex = _resolve_asset_types_to_hex(db, asset_type)
    q = db.query(Threshold)
    if asset_type_hex:
        hex_list = [h.strip().upper() for h in asset_type_hex.split(",") if h.strip()]
        if len(hex_list) == 1:
            q = q.filter(Threshold.asset_type_hex == hex_list[0])
        elif len(hex_list) > 1:
            q = q.filter(Threshold.asset_type_hex.in_(hex_list))
    if station_id is not None:
        q = q.filter(Threshold.station_id == station_id)
    rows = q.order_by(Threshold.asset_type_hex, Threshold.parameter_type_hex).all()
    return {
        "status": True,
        "message": "Success",
        "data": rows
    }


@router.get("/thresholds/{threshold_id}", response_model=StandardResponse[ThresholdResponse])
def get_threshold(threshold_id: int, db: Session = Depends(get_db)):
    t = db.query(Threshold).filter(Threshold.id == threshold_id).first()
    if not t:
        raise HTTPException(status_code=404, detail=f"Threshold {threshold_id} not found")
    return {
        "status": True,
        "message": "Success",
        "data": t
    }


@router.post("/thresholds", response_model=StandardResponse[ThresholdResponse], status_code=status.HTTP_201_CREATED, dependencies=[Depends(require_write_access)])
def create_threshold(payload: ThresholdCreate, db: Session = Depends(get_db)):
    """
    Create a new threshold.

    Set station_id=null for a global default, or supply a station_id for a
    station-specific override. The lookup always tries station-specific first.

    Example — global default for Point Machine Peak Current:
      {
        "asset_type_hex": "00",
        "parameter_type_hex": "02",
        "warning_high": 9.0,
        "critical_high": 11.0,
        "unit": "A"
      }
    """
    if payload.asset_type_hex.upper() not in ASSET_TYPE_MAP:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown asset_type_hex '{payload.asset_type_hex}'. See GET /assets/types."
        )
    if payload.parameter_type_hex.upper() not in PARAMETER_TYPE_MAP:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown parameter_type_hex '{payload.parameter_type_hex}'. See GET /assets/parameters."
        )
    if payload.station_id:
        stn = db.query(Station).filter(Station.id == payload.station_id).first()
        if not stn:
            raise HTTPException(status_code=404, detail=f"Station {payload.station_id} not found")

    t = Threshold(
        asset_type_hex=payload.asset_type_hex.upper(),
        parameter_type_hex=payload.parameter_type_hex.upper(),
        station_id=payload.station_id,
        warning_low=payload.warning_low,
        warning_high=payload.warning_high,
        critical_low=payload.critical_low,
        critical_high=payload.critical_high,
        unit=payload.unit,
        description=payload.description,
    )
    db.add(t)
    try:
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(
            status_code=409,
            detail="A threshold for this asset_type_hex + parameter_type_hex + station_id already exists. Use PUT to update it."
        )
    db.refresh(t)
    safe_notify_dashboard("threshold_updated")
    return {
        "status": True,
        "message": "Success",
        "data": t
    }


@router.put("/thresholds/{threshold_id}", response_model=StandardResponse[ThresholdResponse], dependencies=[Depends(require_write_access)])
def update_threshold(threshold_id: int, payload: ThresholdUpdate, db: Session = Depends(get_db)):
    """Update threshold values."""
    t = db.query(Threshold).filter(Threshold.id == threshold_id).first()
    if not t:
        raise HTTPException(status_code=404, detail=f"Threshold {threshold_id} not found")

    for field, value in payload.model_dump(exclude_unset=True).items():
        setattr(t, field, value)

    db.commit()
    db.refresh(t)
    safe_notify_dashboard("threshold_updated")
    return {
        "status": True,
        "message": "Success",
        "data": t
    }


@router.delete("/thresholds/{threshold_id}", status_code=status.HTTP_204_NO_CONTENT, dependencies=[Depends(require_write_access)])
def delete_threshold(threshold_id: int, db: Session = Depends(get_db)):
    """Delete a threshold."""
    t = db.query(Threshold).filter(Threshold.id == threshold_id).first()
    if not t:
        raise HTTPException(status_code=404, detail=f"Threshold {threshold_id} not found")
    db.delete(t)
    db.commit()
    safe_notify_dashboard("threshold_updated")


@router.get("/thresholds/resolve/{asset_type_hex}/{parameter_type_hex}",
            response_model=StandardResponse[Optional[ThresholdResponse]])
def resolve_threshold(
    asset_type_hex: str,
    parameter_type_hex: str,
    station_id: Optional[int] = Query(None),
    db: Session = Depends(get_db),
):
    """
    Resolve the effective threshold for a given asset + parameter combination,
    respecting station-specific override priority.

    Returns the station-specific threshold if one exists, otherwise the global default.
    Returns null if no threshold is configured.
    """
    t = None
    if station_id:
        t = db.query(Threshold).filter(
            Threshold.asset_type_hex == asset_type_hex.upper(),
            Threshold.parameter_type_hex == parameter_type_hex.upper(),
            Threshold.station_id == station_id,
        ).first()

    if not t:
        t = db.query(Threshold).filter(
            Threshold.asset_type_hex == asset_type_hex.upper(),
            Threshold.parameter_type_hex == parameter_type_hex.upper(),
            Threshold.station_id.is_(None),
        ).first()

    return {
        "status": True,
        "message": "Success",
        "data": t
    }


# ── Physical Asset CRUD ───────────────────────────────────────────────────────

def _build_response(record: Asset) -> AssetResponse:
    """Resolve joined fields into the response schema."""
    asset_type_name = None
    asset_type_code = None
    if record.asset_type:
        asset_type_name = record.asset_type.asset_type_name
        asset_type_code = record.asset_type.asset_type_code
    else:
        info = ASSET_TYPE_MAP.get(record.asset_type_hex)
        if info:
            asset_type_code, asset_type_name = info[0], info[1]

    return AssetResponse(
        id=record.id,
        smms_asset_code=record.smms_asset_code,
        smms_asset_name=record.smms_asset_name,
        asset_number_code=record.asset_number_code,
        asset_number_id=record.asset_number_id,
        asset_type_hex=record.asset_type_hex,
        asset_type_name=asset_type_name,
        asset_type_code=asset_type_code,
        station_gateway_id=record.station_gateway_id,
        station_id=record.station_id,
        station_code=record.station.station_code if record.station else None,
        station_name=record.station.station_name if record.station else None,
        make=record.make,
        model=record.model,
        attr1=record.attr1,
        attr2=record.attr2,
        location=record.location,
        is_active=record.is_active,
        created_at=record.created_at,
        updated_at=record.updated_at,
    )



# ── Asset Utilization Endpoints ───────────────────────────────────────────────

@router.get("/utilization", response_model=StandardResponse[Any])
def get_asset_utilization(
    zone_id: Optional[Union[int, str]] = Query(None, description="Zone ID or code"),
    zone_code: Optional[str] = Query(None, description="Zone code"),
    zone: Optional[str] = Query(None, description="Zone code or name"),
    division_id: Optional[Union[int, str]] = Query(None, description="Division ID or code"),
    division_code: Optional[str] = Query(None, description="Division code"),
    division: Optional[str] = Query(None, description="Division code or name"),
    station_id: Optional[Union[int, str]] = Query(None, description="Station ID or code"),
    station_code: Optional[str] = Query(None, description="Station code"),
    station: Optional[str] = Query(None, description="Station code or name"),
    asset_type: Optional[str] = Query(None, description="Asset type name or hex code"),
    asset_type_hex: Optional[str] = Query(None, description="Asset type hex code"),
    asset_no: Optional[str] = Query(None, description="Asset number"),
    from_date: Optional[str] = Query(None, description="Start date DD/MM/YYYY"),
    to_date: Optional[str] = Query(None, description="End date DD/MM/YYYY"),
    page: int = Query(1, ge=1, description="Page number"),
    page_size: int = Query(50, ge=1, le=500, description="Page size"),
    db: Session = Depends(get_db)
):
    """
    Asset Utilization API — Returns list of assets with operation counts matching filters.
    """
    from app.models.models import Telemetry

    z_param = zone_id if zone_id is not None else (zone_code if zone_code is not None else zone)
    d_param = division_id if division_id is not None else (division_code if division_code is not None else division)
    s_param = station_id if station_id is not None else (station_code if station_code is not None else station)
    zone_ids, division_ids, station_ids = _resolve_location_ids(db, z_param, d_param, s_param)

    query = (
        db.query(Asset)
        .join(Station, Station.id == Asset.station_id)
        .join(Division, Division.id == Station.division_id)
        .join(Zone, Zone.id == Division.zone_id)
    )

    if station_ids is not None:
        query = query.filter(Station.id.in_(station_ids))
    if division_ids is not None:
        query = query.filter(Division.id.in_(division_ids))
    if zone_ids is not None:
        query = query.filter(Zone.id.in_(zone_ids))

    if isinstance(asset_no, str) and asset_no:
        query = query.filter(Asset.asset_number_code.ilike(f"%{asset_no}%"))

    raw_type = asset_type or asset_type_hex
    asset_hex = _resolve_asset_types_to_hex(db, raw_type)
    if asset_hex:
        hex_list = [h.strip() for h in asset_hex.split(",") if h.strip()]
        query = query.filter(Asset.asset_type_hex.in_(hex_list))

    # 1. Paginate assets first to avoid executing hundreds of heavy count queries
    total_records = query.count()
    total_pages = (total_records + page_size - 1) // page_size if total_records else 0
    offset = (page - 1) * page_size
    paginated_assets = query.order_by(Asset.id).offset(offset).limit(page_size).all()

    rows = []

    # Parse dates if provided
    start_dt = None
    end_dt = None
    if from_date:
        try:
            start_dt = datetime.strptime(from_date, "%d/%m/%Y") if "/" in from_date else datetime.strptime(from_date, "%Y-%m-%d")
        except Exception:
            pass
    if to_date:
        try:
            end_dt = datetime.strptime(to_date, "%d/%m/%Y") if "/" in to_date else datetime.strptime(to_date, "%Y-%m-%d")
        except Exception:
            pass

    for idx, ast in enumerate(paginated_assets, start=offset + 1):
        # Resolve parameter IDs for this specific asset
        asset_prefix = f"{ast.asset_type_hex}{ast.asset_number_id}" if (ast.asset_type_hex and ast.asset_number_id) else None

        # Look up explicitly assigned parameter IDs from AssetParameter
        assigned_pids = [
            r[0] for r in db.query(AssetParameter.para_id).filter(AssetParameter.asset_id == ast.id).all()
        ]

        # Count distinct operation events/timestamps specifically for this asset
        t_query = db.query(func.count(func.distinct(Telemetry.prt))).join(
            Gateway, Gateway.id == Telemetry.gateway_id
        ).filter(
            Gateway.station_id == ast.station_id
        )

        # Filter specifically by this asset's parameters or prefix
        if assigned_pids:
            if asset_prefix:
                t_query = t_query.filter(
                    (Telemetry.para_id.in_(assigned_pids)) | (Telemetry.para_id.startswith(asset_prefix))
                )
            else:
                t_query = t_query.filter(Telemetry.para_id.in_(assigned_pids))
        elif asset_prefix:
            t_query = t_query.filter(Telemetry.para_id.startswith(asset_prefix))
        else:
            t_query = t_query.filter(Telemetry.para_id == "__NONE__")

        if start_dt:
            t_query = t_query.filter(Telemetry.received_at >= start_dt)
        if end_dt:
            t_query = t_query.filter(Telemetry.received_at <= end_dt)

        ops_count = t_query.scalar() or 0

        # Get readable asset type name
        val = ASSET_TYPE_MAP.get(ast.asset_type_hex, ast.asset_type_hex)
        type_name = val[1] if isinstance(val, (tuple, list)) else str(val)

        rows.append({
            "sr_no": idx,
            "zone": ast.station.division.zone.zone_code,
            "division": ast.station.division.division_code,
            "station": ast.station.station_code,
            "asset_type": type_name,
            "asset_no": ast.asset_number_code,
            "number_of_operations": ops_count
        })

    return {
        "status": True,
        "message": "Success",
        "data": {
            "total_records": total_records,
            "page": page,
            "page_size": page_size,
            "total_pages": total_pages,
            "rows": rows
        }
    }


@router.get("/utilization/download")
def download_asset_utilization(
    zone_id: Optional[Union[int, str]] = Query(None),
    zone_code: Optional[str] = Query(None),
    zone: Optional[str] = Query(None),
    division_id: Optional[Union[int, str]] = Query(None),
    division_code: Optional[str] = Query(None),
    division: Optional[str] = Query(None),
    station_id: Optional[Union[int, str]] = Query(None),
    station_code: Optional[str] = Query(None),
    station: Optional[str] = Query(None),
    asset_type: Optional[str] = Query(None),
    asset_type_hex: Optional[str] = Query(None),
    asset_no: Optional[str] = Query(None),
    from_date: Optional[str] = Query(None),
    to_date: Optional[str] = Query(None),
    db: Session = Depends(get_db)
):
    """
    Export Asset Utilization data to CSV format.
    """
    res = get_asset_utilization(
        zone_id=zone_id, zone_code=zone_code, zone=zone,
        division_id=division_id, division_code=division_code, division=division,
        station_id=station_id, station_code=station_code, station=station,
        asset_type=asset_type, asset_type_hex=asset_type_hex, asset_no=asset_no,
        from_date=from_date, to_date=to_date,
        page=1, page_size=100000, db=db
    )
    
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["SR", "ZONE", "DIVISION", "STATION", "ASSET TYPE", "ASSET NUMBER", "NUMBER OF OPERATIONS"])
    
    rows = res.get("data", {}).get("rows", []) if "data" in res else res.get("rows", [])
    for r in rows:
        writer.writerow([
            r["sr_no"], r["zone"], r["division"], r["station"],
            r["asset_type"], r["asset_no"], r["number_of_operations"]
        ])
        
    output.seek(0)
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode('utf-8')),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=asset_utilization.csv"}
    )



@router.get("", response_model=StandardResponse[AssetListResponse])
@router.get("/", response_model=StandardResponse[AssetListResponse], include_in_schema=False)
def list_assets(
    zone_id:        Optional[Union[int, str]] = Query(None, description="Filter by zone ID/code/name"),
    zone_code:      Optional[str]             = Query(None, description="Filter by zone code"),
    zone:           Optional[str]             = Query(None, description="Filter by zone code or name"),
    division_id:    Optional[Union[int, str]] = Query(None, description="Filter by division ID/code/name"),
    division_code:  Optional[str]             = Query(None, description="Filter by division code"),
    division:       Optional[str]             = Query(None, description="Filter by division code or name"),
    station_id:     Optional[Union[int, str]] = Query(None, description="Filter by station ID/code/name"),
    station_code:   Optional[str]             = Query(None, description="Filter by station code"),
    station:        Optional[str]             = Query(None, description="Filter by station code or name"),
    asset_type:     Optional[Union[int, str]] = Query(None, description="Filter by asset type (ID, hex, or name)"),
    asset_type_hex: Optional[str]             = Query(None, description="Filter by asset type hex code"),
    asset_make:     Optional[Union[int, str]] = Query(None, description="Filter by asset make (ID, name, or 'ALL')"),
    make:           Optional[Union[int, str]] = Query(None, description="Filter by asset make"),
    is_active:      Optional[bool]            = Query(None, description="Filter by active status"),
    search:         Optional[str]             = Query(
        None,
        description="Search by asset_number_code, smms_asset_code, or smms_asset_name"
    ),
    page:      int = Query(1,  ge=1),
    page_size: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db),
):
    """
    List all physical asset instances with optional filters and pagination.

    - `zone_id` / `zone_code` / `zone` — filter to one or more zones
    - `division_id` / `division_code` / `division` — filter to one or more divisions
    - `station_id` / `station_code` / `station` — filter to one or more stations
    - `asset_type` / `asset_type_hex` — filter by asset type (ID, hex, or name)
    - `asset_make` / `make` — filter by make (ID or name)
    - `is_active` — `true` / `false`
    - `search` — partial match on asset_number_code, smms_asset_code, or smms_asset_name
    """
    z_param = zone_id if zone_id is not None else (zone_code if zone_code is not None else zone)
    d_param = division_id if division_id is not None else (division_code if division_code is not None else division)
    s_param = station_id if station_id is not None else (station_code if station_code is not None else station)
    zone_ids, division_ids, station_ids = _resolve_location_ids(db, z_param, d_param, s_param)

    raw_type = asset_type if asset_type is not None else asset_type_hex
    raw_type_str = str(raw_type) if raw_type is not None else None
    resolved_type_hex = _resolve_asset_types_to_hex(db, raw_type_str)
    resolved_make = _resolve_asset_make(db, str(asset_make) if asset_make is not None else (str(make) if make is not None else None))

    q = db.query(Asset)

    # Join location tables if any location filter is provided
    if zone_ids is not None or division_ids is not None or station_ids is not None:
        q = (
            q.join(Station, Station.id == Asset.station_id)
            .join(Division, Division.id == Station.division_id)
            .join(Zone, Zone.id == Division.zone_id)
        )
        if station_ids is not None:
            q = q.filter(Station.id.in_(station_ids))
        if division_ids is not None:
            q = q.filter(Division.id.in_(division_ids))
        if zone_ids is not None:
            q = q.filter(Zone.id.in_(zone_ids))
    elif s_param is not None:
        if str(s_param).isdigit():
            q = q.filter(Asset.station_id == int(s_param))
        else:
            q = q.join(Station, Station.id == Asset.station_id).filter(
                (Station.station_code.ilike(str(s_param))) | (Station.station_name.ilike(str(s_param)))
            )

    if resolved_type_hex:
        hex_list = [h.strip().upper() for h in resolved_type_hex.split(",") if h.strip()]
        if len(hex_list) == 1:
            q = q.filter(Asset.asset_type_hex == hex_list[0])
        elif len(hex_list) > 1:
            q = q.filter(Asset.asset_type_hex.in_(hex_list))

    if resolved_make:
        q = q.filter(func.lower(Asset.make) == resolved_make.lower())

    if is_active is not None:
        q = q.filter(Asset.is_active == is_active)

    if search:
        term = f"%{search.strip()}%"
        q = q.filter(
            Asset.asset_number_code.ilike(term)
            | Asset.smms_asset_code.ilike(term)
            | Asset.smms_asset_name.ilike(term)
        )

    total = q.count()
    total_pages = (total + page_size - 1) // page_size if total else 0
    offset = (page - 1) * page_size
    records = (
        q.order_by(Asset.station_id, Asset.asset_type_hex, Asset.asset_number_id)
        .offset(offset)
        .limit(page_size)
        .all()
    )

    response_data = AssetListResponse(
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
        rows=[_build_response(r) for r in records],
    )
    return {
        "status": True,
        "message": "Success",
        "data": response_data
    }


@router.get("/{asset_id}", response_model=StandardResponse[AssetResponse])
def get_asset(asset_id: int, db: Session = Depends(get_db)):
    """Retrieve a single physical asset by its internal ID."""
    record = db.query(Asset).filter(Asset.id == asset_id).first()
    if not record:
        raise HTTPException(status_code=404, detail=f"Asset {asset_id} not found")
    return {
        "status": True,
        "message": "Success",
        "data": _build_response(record)
    }


@router.post("", response_model=StandardResponse[AssetResponse], status_code=status.HTTP_201_CREATED, dependencies=[Depends(require_write_access)])
@router.post("/", response_model=StandardResponse[AssetResponse], status_code=status.HTTP_201_CREATED, include_in_schema=False, dependencies=[Depends(require_write_access)])
def create_asset(payload: AssetCreate, db: Session = Depends(get_db)):
    """
    Register a new physical asset instance.

    - `smms_asset_code` must be globally unique (comes from SMMS).
    - `asset_number_id` (00–FF) is the byte used inside `para_id` for telemetry routing.
    - `station_gateway_id` is the 8-char hex `stngw_id` of the connected gateway.
    """
    # Validate asset type
    if payload.asset_type_hex.upper() not in ASSET_TYPE_MAP:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown asset_type_hex '{payload.asset_type_hex}'. See GET /assets/types."
        )

    # Validate station
    station = db.query(Station).filter(Station.id == payload.station_id).first()
    if not station:
        raise HTTPException(status_code=404, detail=f"Station {payload.station_id} not found")

    # Validate gateway
    gateway = db.query(Gateway).filter(
        Gateway.stngw_id == payload.station_gateway_id
    ).first()
    if not gateway:
        raise HTTPException(
            status_code=404,
            detail=f"Gateway with stngw_id '{payload.station_gateway_id}' not found"
        )

    record = Asset(
        smms_asset_code=payload.smms_asset_code.strip(),
        smms_asset_name=payload.smms_asset_name.strip(),
        asset_number_code=payload.asset_number_code.strip(),
        asset_number_id=payload.asset_number_id.upper(),
        asset_type_hex=payload.asset_type_hex.upper(),
        station_gateway_id=payload.station_gateway_id,
        station_id=payload.station_id,
        make=payload.make,
        model=payload.model,
        attr1=payload.attr1,
        attr2=payload.attr2,
        location=payload.location,
        is_active=payload.is_active,
    )
    db.add(record)
    try:
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(
            status_code=409,
            detail="smms_asset_code must be unique — an asset with this code already exists."
        )
    db.refresh(record)
    safe_notify_dashboard("asset_created")
    return {
        "status": True,
        "message": "Success",
        "data": _build_response(record)
    }


@router.post("/bulk", response_model=StandardResponse[List[AssetResponse]], status_code=status.HTTP_201_CREATED, dependencies=[Depends(require_write_access)])
def create_assets_bulk(payload: List[AssetCreate], db: Session = Depends(get_db)):
    """
    Register multiple physical asset instances in a single request.

    If any single asset validation fails or duplicate exists, the entire transaction is rolled back.
    """
    if not payload:
        raise HTTPException(status_code=400, detail="Asset list cannot be empty")

    # 1. Pre-validate internal list duplicate codes
    smms_codes = [a.smms_asset_code.strip() for a in payload]
    if len(smms_codes) != len(set(smms_codes)):
        raise HTTPException(status_code=400, detail="Duplicate smms_asset_code present in the request list")

    # 2. Bulk check database for existing smms_asset_codes
    existing_codes = {
        a[0] for a in db.query(Asset.smms_asset_code)
        .filter(Asset.smms_asset_code.in_(smms_codes)).all()
    }
    if existing_codes:
        raise HTTPException(
            status_code=409,
            detail=f"Some smms_asset_codes already exist in the database: {list(existing_codes)}"
        )

    # 3. Bulk fetch referenced stations and gateways to validate existence
    station_ids = {a.station_id for a in payload}
    existing_stations = {
        s[0] for s in db.query(Station.id)
        .filter(Station.id.in_(station_ids)).all()
    }
    missing_stations = station_ids - existing_stations
    if missing_stations:
        raise HTTPException(
            status_code=404,
            detail=f"Referenced stations not found: {list(missing_stations)}"
        )

    gateway_ids = {a.station_gateway_id for a in payload}
    existing_gateways = {
        g[0] for g in db.query(Gateway.stngw_id)
        .filter(Gateway.stngw_id.in_(gateway_ids)).all()
    }
    missing_gateways = gateway_ids - existing_gateways
    if missing_gateways:
        raise HTTPException(
            status_code=404,
            detail=f"Referenced gateways not found: {list(missing_gateways)}"
        )

    # 4. Insert assets
    created_assets = []
    for item in payload:
        # Validate asset type
        if item.asset_type_hex.upper() not in ASSET_TYPE_MAP:
            raise HTTPException(
                status_code=400,
                detail=f"Unknown asset_type_hex '{item.asset_type_hex}' for asset '{item.smms_asset_code}'"
            )

        asset = Asset(
            smms_asset_code=item.smms_asset_code.strip(),
            smms_asset_name=item.smms_asset_name.strip(),
            asset_number_code=item.asset_number_code.strip(),
            asset_number_id=item.asset_number_id.upper(),
            asset_type_hex=item.asset_type_hex.upper(),
            station_gateway_id=item.station_gateway_id,
            station_id=item.station_id,
            make=item.make,
            model=item.model,
            attr1=item.attr1,
            attr2=item.attr2,
            location=item.location,
            is_active=item.is_active,
        )
        db.add(asset)
        created_assets.append(asset)

    try:
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(status_code=500, detail="Internal server error during asset bulk insert")

    for asset in created_assets:
        db.refresh(asset)

    safe_notify_dashboard("asset_created")
    return {
        "status": True,
        "message": "Success",
        "data": [_build_response(a) for a in created_assets]
    }


@router.put("/{asset_id}", response_model=StandardResponse[AssetResponse], dependencies=[Depends(require_write_access)])
def update_asset(
    asset_id: int,
    payload: AssetUpdate,
    db: Session = Depends(get_db),
):
    """Partially update an existing physical asset."""
    record = db.query(Asset).filter(Asset.id == asset_id).first()
    if not record:
        raise HTTPException(status_code=404, detail=f"Asset {asset_id} not found")

    data = payload.model_dump(exclude_unset=True)

    if "asset_type_hex" in data:
        data["asset_type_hex"] = data["asset_type_hex"].upper()
        if data["asset_type_hex"] not in ASSET_TYPE_MAP:
            raise HTTPException(
                status_code=400,
                detail=f"Unknown asset_type_hex '{data['asset_type_hex']}'. See GET /assets/types."
            )
    if "asset_number_id" in data:
        data["asset_number_id"] = data["asset_number_id"].upper()
    if "asset_number_code" in data:
        data["asset_number_code"] = data["asset_number_code"].strip()
    if "smms_asset_code" in data and data["smms_asset_code"]:
        data["smms_asset_code"] = data["smms_asset_code"].strip()
    if "station_id" in data:
        stn = db.query(Station).filter(Station.id == data["station_id"]).first()
        if not stn:
            raise HTTPException(status_code=404, detail=f"Station {data['station_id']} not found")
    if "station_gateway_id" in data:
        gw = db.query(Gateway).filter(
            Gateway.stngw_id == data["station_gateway_id"]
        ).first()
        if not gw:
            raise HTTPException(
                status_code=404,
                detail=f"Gateway with stngw_id '{data['station_gateway_id']}' not found"
            )

    for field, value in data.items():
        setattr(record, field, value)

    try:
        db.commit()
    except Exception:
        db.rollback()
        raise HTTPException(
            status_code=409,
            detail="smms_asset_code must be unique — that code is already taken."
        )
    db.refresh(record)
    safe_notify_dashboard("asset_updated")
    return {
        "status": True,
        "message": "Success",
        "data": _build_response(record)
    }


@router.delete("/{asset_id}", status_code=status.HTTP_204_NO_CONTENT, dependencies=[Depends(require_write_access)])
def delete_asset(asset_id: int, db: Session = Depends(get_db)):
    """Permanently delete a physical asset record."""
    record = db.query(Asset).filter(Asset.id == asset_id).first()
    if not record:
        raise HTTPException(status_code=404, detail=f"Asset {asset_id} not found")

    from app.models.models import AlertEvent, MaintenanceMode
    db.query(AlertEvent).filter(AlertEvent.asset_id == asset_id).update({"asset_id": None})
    db.query(MaintenanceMode).filter(MaintenanceMode.asset_id == asset_id).update({"asset_id": None})

    db.delete(record)
    db.commit()
    safe_notify_dashboard("asset_deleted")


# ── Asset Parameters (para_id → asset + prloc assignment) ────────────────────
#
# Backs the vendor's "Configure Slave" admin flow: gateway.py auto-creates an
# unassigned AssetParameter row the first time a para_id is seen in incoming
# telemetry. This screen lets an engineer link that para_id to a real Asset
# and record the prloc (location box) the sensor is physically wired into.
#
# prloc is intentionally stored per-para_id rather than on Asset.location,
# since RDSO Annexure-A/B allows one asset's different sensors to be
# terminated in different location boxes (e.g. current sensor in LB-01,
# voltage sensor in LB-02) — confirmed against the vendor's setup sheet.

def _build_asset_parameter_response(ap: AssetParameter) -> AssetParameterResponse:
    asset_type_hex = ap.para_id[0:2] if ap.para_id and len(ap.para_id) == 8 else None
    parameter_type_hex = ap.para_id[4:6] if ap.para_id and len(ap.para_id) == 8 else None
    param_info = PARAMETER_TYPE_MAP.get(parameter_type_hex) if parameter_type_hex else None

    asset = ap.asset
    return AssetParameterResponse(
        id=ap.id,
        para_id=ap.para_id,
        asset_id=ap.asset_id,
        asset_number_code=asset.asset_number_code if asset else None,
        asset_type_hex=asset_type_hex,
        parameter_type_hex=parameter_type_hex,
        parameter_name=param_info[1] if param_info else None,
        prloc=ap.prloc,
        is_assigned=ap.is_assigned,
        station_id=asset.station_id if asset else None,
        station_code=asset.station.station_code if asset and asset.station else None,
        slave_card_id=ap.slave_card_id,
        channel_number=ap.channel_number,
        created_at=ap.created_at,
        updated_at=ap.updated_at,
    )


@router.get("/parameters/configure", response_model=StandardResponse[AssetParameterListResponse])
def list_asset_parameters(
    is_assigned: Optional[bool] = Query(None, description="Filter to only assigned or only unassigned rows"),
    station_id: Optional[int] = Query(None, description="Filter to parameters whose assigned asset belongs to this station"),
    search: Optional[str] = Query(None, description="Search by para_id or asset_number_code"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db),
 ):
    """
    List discovered para_id → asset/prloc mappings for the 'Configure Slave'
    admin screen. Rows are created automatically by gateway.py on first sight
    of a new para_id; use PUT /assets/parameters/configure/{id} to assign
    asset_id and prloc.
    """
    q = db.query(AssetParameter)
    if is_assigned is not None:
        q = q.filter(AssetParameter.is_assigned == is_assigned)
    if station_id is not None:
        q = q.join(Asset, Asset.id == AssetParameter.asset_id).filter(Asset.station_id == station_id)
    if search:
        term = f"%{search.strip()}%"
        q = q.outerjoin(Asset, Asset.id == AssetParameter.asset_id).filter(
            AssetParameter.para_id.ilike(term) | Asset.asset_number_code.ilike(term)
        )

    total = q.count()
    total_pages = (total + page_size - 1) // page_size if total else 0
    offset = (page - 1) * page_size
    rows = q.order_by(AssetParameter.created_at.desc()).offset(offset).limit(page_size).all()

    response_data = AssetParameterListResponse(
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
        rows=[_build_asset_parameter_response(r) for r in rows],
    )
    return {
        "status": True,
        "message": "Success",
        "data": response_data
    }


@router.get("/parameters/configure/{asset_parameter_id}", response_model=StandardResponse[AssetParameterResponse])
def get_asset_parameter(asset_parameter_id: int, db: Session = Depends(get_db)):
    """Retrieve a single discovered para_id mapping by its internal ID."""
    ap = db.query(AssetParameter).filter(AssetParameter.id == asset_parameter_id).first()
    if not ap:
        raise HTTPException(status_code=404, detail=f"Asset parameter {asset_parameter_id} not found")
    return {
        "status": True,
        "message": "Success",
        "data": _build_asset_parameter_response(ap)
    }


@router.put("/parameters/configure/{asset_parameter_id}", response_model=StandardResponse[AssetParameterResponse], dependencies=[Depends(require_write_access)])
def assign_asset_parameter(
    asset_parameter_id: int,
    payload: AssetParameterUpdate,
    db: Session = Depends(get_db),
):
    """
    Assign a discovered para_id to an asset and/or set its prloc.

    Matches the vendor's 'Configure Slave' flow: after wiring is confirmed,
    an engineer links the channel's para_id to the asset_number_code and
    records the location box (prloc) — e.g. {"asset_id": 5, "prloc": "LB-01"}.

    A row is considered fully assigned (is_assigned=True) once asset_id, prloc,
    slave_card_id, and channel_number are all set.
    """
    ap = db.query(AssetParameter).filter(AssetParameter.id == asset_parameter_id).first()
    if not ap:
        raise HTTPException(status_code=404, detail=f"Asset parameter {asset_parameter_id} not found")

    data = payload.model_dump(exclude_unset=True)

    if "asset_id" in data and data["asset_id"] is not None:
        asset = db.query(Asset).filter(Asset.id == data["asset_id"]).first()
        if not asset:
            raise HTTPException(status_code=404, detail=f"Asset {data['asset_id']} not found")

    if "slave_card_id" in data and data["slave_card_id"] is not None:
        from app.models.models import SlaveCard
        slave_card = db.query(SlaveCard).filter(SlaveCard.id == data["slave_card_id"]).first()
        if not slave_card:
            raise HTTPException(status_code=404, detail=f"SlaveCard {data['slave_card_id']} not found")

    for field, value in data.items():
        setattr(ap, field, value)

    ap.is_assigned = ap.asset_id is not None and bool(ap.prloc) and ap.slave_card_id is not None and bool(ap.channel_number)

    db.commit()
    db.refresh(ap)
    safe_notify_dashboard("parameter_assigned")
    return {
        "status": True,
        "message": "Success",
        "data": _build_asset_parameter_response(ap)
    }


@router.delete("/parameters/configure/{asset_parameter_id}", status_code=status.HTTP_204_NO_CONTENT, dependencies=[Depends(require_write_access)])
def delete_asset_parameter(asset_parameter_id: int, db: Session = Depends(get_db)):
    """
    Delete a discovered para_id mapping — e.g. to clean up a stale/incorrect
    auto-discovered row. Note: if telemetry for this para_id is still being
    ingested, gateway.py will simply re-create an unassigned row for it on
    the next packet.
    """
    ap = db.query(AssetParameter).filter(AssetParameter.id == asset_parameter_id).first()
    if not ap:
        raise HTTPException(status_code=404, detail=f"Asset parameter {asset_parameter_id} not found")
    db.delete(ap)
    db.commit()
    safe_notify_dashboard("parameter_deleted")





