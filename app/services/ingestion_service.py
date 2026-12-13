"""Shared telemetry, health, and asset-information ingestion logic.

Used by both synchronous HTTP `/webhook/*` handlers (when QUEUE_ENABLED=false)
and the asynchronous Redis Streams batch worker (`app/workers/ingest_worker.py`).
"""

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from fastapi import HTTPException
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.constants import ASSET_TYPE_MAP
from app.models.models import (
    AlertEvent,
    Asset,
    AssetParameter,
    EquipmentRoom,
    Gateway,
    Telemetry,
    TelemetryWaveform,
)
from app.routers.gateway import _offset_event_timestamp, _resolve_station_from_stngw_id
from app.services.parameter_config_service import param_config_service
from app.services.redis_service import redis_service
from app.services.timestamp_utils import parse_prt
from app.services.websocket_manager import websocket_manager

logger = logging.getLogger("ingestion_service")

BATCH_SIZE = 1000

_CODE_TO_ASSET_TYPE_HEX: Dict[str, str] = {}
for _hex, (_code, _name) in ASSET_TYPE_MAP.items():
    _CODE_TO_ASSET_TYPE_HEX.setdefault(_code, _hex)


def safe_create_task(coro) -> None:
    """Schedule a coroutine on the running loop or bridge from a worker thread."""
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(coro)
    except RuntimeError:
        try:
            import anyio

            async def await_coro():
                await coro

            anyio.from_thread.run(await_coro)
        except Exception as exc:
            logger.error(f"Background task failed: {exc}")
            coro.close()


def normalize_timestamp(timestamp: str) -> str:
    """Ensure timestamp has exactly 3 decimal places for milliseconds: DD-MM-YYYY HH:mm:ss.SSS."""
    timestamp = timestamp.strip()
    if "." in timestamp:
        main, ms = timestamp.rsplit(".", 1)
        ms = ms[:3].ljust(3, "0")
        return f"{main}.{ms}"
    return f"{timestamp}.000"


def _parse_alert_time(raw_ts: Optional[str], fallback: Optional[datetime] = None) -> datetime:
    if raw_ts:
        parsed = parse_prt(raw_ts)
        if parsed is not None:
            return parsed
        try:
            return datetime.strptime(normalize_timestamp(raw_ts), "%d-%m-%Y %H:%M:%S.%f")
        except ValueError:
            pass
    if fallback is not None:
        return fallback.replace(tzinfo=None) if fallback.tzinfo else fallback
    return datetime.now(timezone.utc)


def get_or_create_gateway_with_station(
    stngw_id: str, db: Session, imei: Optional[str] = None
) -> Gateway:
    stngw_id = stngw_id.upper().strip()
    gateway = db.query(Gateway).filter(Gateway.stngw_id == stngw_id).first()
    if not gateway:
        station_id = _resolve_station_from_stngw_id(stngw_id, db)
        gateway = Gateway(stngw_id=stngw_id, station_id=station_id, imei=imei)
        db.add(gateway)
        db.flush()
    else:
        if gateway.station_id is None:
            gateway.station_id = _resolve_station_from_stngw_id(stngw_id, db)
            db.flush()
        if imei:
            if gateway.imei is None:
                gateway.imei = imei
                db.flush()
            elif gateway.imei != imei:
                logger.warning(
                    f"Gateway {stngw_id} reported imei={imei!r} but has {gateway.imei!r} on record. "
                    f"Not overwriting automatically — investigate before updating."
                )

    if gateway.station_id is None:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Station gateway ID '{stngw_id}' is not mapped to any registered station. "
                "Please register the station with zone/division/station hex codes matching this gateway ID."
            ),
        )
    return gateway


def ensure_asset_parameters_and_mappings(
    candidate_para_ids: Set[str], db: Session
) -> Tuple[Dict[str, str], Dict[str, AssetParameter]]:
    """Auto-register unknown para_ids and return (para_id -> asset_number_code, para_id -> AssetParameter)."""
    if not candidate_para_ids:
        return {}, {}

    ap_rows = (
        db.query(AssetParameter)
        .filter(AssetParameter.para_id.in_(candidate_para_ids))
        .all()
    )
    ap_map = {ap.para_id.upper(): ap for ap in ap_rows}

    missing = candidate_para_ids - set(ap_map.keys())
    if missing:
        for pid in missing:
            ap = AssetParameter(para_id=pid, asset_id=None, prloc=None, is_assigned=False)
            db.add(ap)
            ap_map[pid] = ap
        db.flush()

    mapped_rows = (
        db.query(AssetParameter.para_id, Asset.asset_number_code)
        .join(Asset, Asset.id == AssetParameter.asset_id)
        .filter(AssetParameter.para_id.in_(candidate_para_ids))
        .all()
    )
    asset_mappings = {r.para_id.upper(): r.asset_number_code for r in mapped_rows}
    return asset_mappings, ap_map


def _dedup_in_memory(row_dicts: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], int]:
    """Deduplicate rows within the same batch before bulk INSERT ... ON CONFLICT DO NOTHING."""
    seen: Set[Tuple[int, str, Optional[str], Optional[float]]] = set()
    unique_rows: List[Dict[str, Any]] = []
    skipped = 0
    for row in row_dicts:
        key = (row["gateway_id"], row["para_id"], row["prt"], row["prv"])
        if key in seen:
            skipped += 1
            continue
        seen.add(key)
        unique_rows.append(row)
    return unique_rows, skipped


def bulk_insert_telemetry(
    row_dicts: List[Dict[str, Any]], db: Session
) -> Tuple[List[Dict[str, Any]], int]:
    """Bulk-insert telemetry rows using ON CONFLICT DO NOTHING against uq_telemetry_gateway_para_prt_prv.

    Returns (newly_inserted_row_dicts_with_id, duplicates_skipped).
    """
    if not row_dicts:
        return [], 0

    unique_rows, intra_batch_dups = _dedup_in_memory(row_dicts)
    if not unique_rows:
        return [], intra_batch_dups

    dialect = db.bind.dialect.name if db.bind is not None else ""
    insert_fn = pg_insert if dialect == "postgresql" else sqlite_insert if dialect == "sqlite" else None

    inserted_rows: List[Dict[str, Any]] = []
    if insert_fn is not None:
        for i in range(0, len(unique_rows), BATCH_SIZE):
            chunk = unique_rows[i : i + BATCH_SIZE]
            stmt = (
                insert_fn(Telemetry)
                .values(chunk)
                .on_conflict_do_nothing(
                    index_elements=["gateway_id", "para_id", "prt", "prv"]
                )
                .returning(
                    Telemetry.id,
                    Telemetry.gateway_id,
                    Telemetry.para_id,
                    Telemetry.prv,
                    Telemetry.prt,
                    Telemetry.received_at,
                )
            )
            res = db.execute(stmt)
            for row in res.mappings():
                inserted_rows.append(dict(row))
        db.flush()
    else:
        for row in unique_rows:
            nested = db.begin_nested()
            try:
                obj = Telemetry(**row)
                db.add(obj)
                db.flush()
                inserted_rows.append({
                    "id": obj.id,
                    "gateway_id": obj.gateway_id,
                    "para_id": obj.para_id,
                    "prv": obj.prv,
                    "prt": obj.prt,
                    "received_at": obj.received_at,
                })
                nested.commit()
            except IntegrityError:
                nested.rollback()

    duplicates_skipped = intra_batch_dups + (len(unique_rows) - len(inserted_rows))
    return inserted_rows, duplicates_skipped


def _update_equipment_room_value(
    station_id: Optional[int], para_id_upper: str, latest_value: float, db: Session
) -> None:
    if not station_id or len(para_id_upper) < 6:
        return
    param_type = para_id_upper[4:6]
    if param_type not in ("50", "51", "40"):
        return

    room_type = None
    if para_id_upper.startswith("F0"):
        room_type = "RR"
    elif para_id_upper.startswith("F1"):
        room_type = "IPS"
    elif para_id_upper.startswith("F2"):
        room_type = "BATT"
    if not room_type:
        return

    room = (
        db.query(EquipmentRoom)
        .filter(
            EquipmentRoom.station_id == station_id,
            EquipmentRoom.room_type == room_type,
        )
        .first()
    )
    if not room:
        return
    if param_type == "50":
        room.temperature = latest_value
    elif param_type == "51":
        room.humidity = latest_value
    elif param_type == "40":
        room.door_status = "OPEN" if float(latest_value) == 1.0 else "CLOSED"


def evaluate_alerts_for_rows(
    inserted_rows: Sequence[Dict[str, Any]],
    gateways_by_id: Dict[int, Gateway],
    ap_map: Dict[str, AssetParameter],
    db: Session,
) -> int:
    """Run AlertEngine immediately for newly inserted telemetry rows and mark them processed."""
    if not inserted_rows:
        return 0

    from app.services.alert_engine import alert_engine

    asset_ids = {ap.asset_id for ap in ap_map.values() if ap and ap.asset_id}
    assets_by_id: Dict[int, Asset] = {}
    if asset_ids:
        for asset in db.query(Asset).filter(Asset.id.in_(asset_ids)).all():
            assets_by_id[asset.id] = asset

    processed_ids: List[int] = []
    alert_count = 0

    for row in inserted_rows:
        row_id = row["id"]
        gateway = gateways_by_id.get(row["gateway_id"])
        para_id = (row["para_id"] or "").upper()
        if not gateway:
            processed_ids.append(row_id)
            continue

        ap = ap_map.get(para_id)
        asset = assets_by_id.get(ap.asset_id) if (ap and ap.asset_id) else None

        if not asset and len(para_id) >= 4 and gateway.station_id:
            asset = (
                db.query(Asset)
                .filter(
                    Asset.station_id == gateway.station_id,
                    Asset.asset_type_hex == para_id[0:2],
                    Asset.asset_number_id == para_id[2:4],
                )
                .first()
            )
            if asset:
                assets_by_id[asset.id] = asset
                if ap and not ap.asset_id:
                    ap.asset_id = asset.id
                    ap.is_assigned = True

        if not asset:
            processed_ids.append(row_id)
            continue

        try:
            alerts = alert_engine.evaluate_telemetry(
                gateway_id=gateway.id,
                stngw_id=gateway.stngw_id,
                para_id=para_id,
                value=row["prv"],
                timestamp=row["prt"],
                db=db,
            )
            for alert_data in alerts:
                alert = alert_engine._generate_alert(
                    station_id=gateway.station_id,
                    asset_id=asset.id,
                    asset_number_code=asset.asset_number_code,
                    asset_type_hex=asset.asset_type_hex,
                    cause_code=alert_data["cause_code"],
                    cause_detail=alert_data["cause_detail"],
                    alert_type=alert_data["alert_type"],
                    timestamp=_parse_alert_time(row.get("prt"), fallback=row.get("received_at")),
                    db=db,
                )
                if alert:
                    alert_count += 1
                    try:
                        from app.routers.alerts import _broadcast_alert_update

                        _broadcast_alert_update(alert)
                    except Exception:
                        logger.exception(f"Error broadcasting alert {alert.id}")
        except Exception:
            logger.exception(f"Error evaluating alert for telemetry id={row_id}")
        finally:
            processed_ids.append(row_id)

    if processed_ids:
        for i in range(0, len(processed_ids), BATCH_SIZE):
            chunk_ids = processed_ids[i : i + BATCH_SIZE]
            db.execute(
                update(Telemetry)
                .where(Telemetry.id.in_(chunk_ids))
                .values(is_processed=True)
            )
    return alert_count


def _extract_telemetry_rows_for_fixed(
    payload_dict: Dict[str, Any],
    gateway: Gateway,
    stngw_id: str,
    db: Session,
    errors: Optional[List[Dict[str, str]]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Convert one fixed-parameter payload into telemetry dicts + latest param broadcast events."""
    rqi = payload_dict.get("rqi") or f"RQI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"
    params = payload_dict.get("parameters") or []
    now_utc = datetime.now(timezone.utc)
    rows: List[Dict[str, Any]] = []
    latest_updates: List[Dict[str, Any]] = []
    last_para_id = None
    last_prt = None

    for param in params:
        para_id = param.get("para_id")
        raw_wave = param.get("raw")
        if not para_id and raw_wave:
            if last_para_id:
                db.add(TelemetryWaveform(para_id=last_para_id, prt=last_prt, raw=raw_wave))
            continue
        if not para_id:
            continue

        para_id_upper = para_id.upper()
        prv_list = param.get("prv") or []
        prt_list = param.get("prt") or []
        last_para_id = para_id_upper
        last_prt = prt_list[-1] if prt_list else None

        try:
            if prv_list and prt_list:
                for i, value in enumerate(prv_list):
                    timestamp = prt_list[i]
                    rows.append({
                        "gateway_id": gateway.id,
                        "para_id": para_id_upper,
                        "prv": value,
                        "prt": timestamp,
                        "received_at": now_utc,
                        "is_processed": False,
                        "raw_payload": json.dumps({
                            "rqi": rqi,
                            "stngw_id": stngw_id,
                            "para_id": para_id,
                            "prv": value,
                            "prt": timestamp,
                            "packet_type": "fixed_interval_5_9",
                        }),
                    })

                latest_value = prv_list[-1]
                health = param_config_service.check_parameter_health(
                    para_id=para_id_upper, value=latest_value
                )
                if health["status"] == "warning":
                    logger.warning(f"Parameter {para_id} is in warning state: {health['message']}")
                _update_equipment_room_value(gateway.station_id, para_id_upper, latest_value, db)
                latest_updates.append({
                    "gateway_id": gateway.id,
                    "stngw_id": stngw_id,
                    "station_code": gateway.station.station_code if gateway.station else None,
                    "para_id": para_id_upper,
                    "value": latest_value,
                    "timestamp": prt_list[-1],
                })

            if raw_wave:
                db.add(TelemetryWaveform(para_id=para_id_upper, prt=last_prt, raw=raw_wave))
        except Exception as exc:
            if errors is not None:
                errors.append({"para_id": para_id, "error": str(exc)})
            else:
                raise
    return rows, latest_updates


def _extract_telemetry_rows_for_event(
    payload_dict: Dict[str, Any],
    gateway: Gateway,
    stngw_id: str,
    db: Session,
    errors: Optional[List[Dict[str, str]]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    rqi = payload_dict.get("rqi") or f"RQI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"
    params = payload_dict.get("parameters") or []
    now_utc = datetime.now(timezone.utc)
    rows: List[Dict[str, Any]] = []
    latest_updates: List[Dict[str, Any]] = []

    for param in params:
        para_id = param.get("para_id")
        if not para_id:
            continue
        para_id_upper = para_id.upper()
        prv_list = param.get("prv") or []
        prt_val = param.get("prt")
        raw_wave = param.get("raw")

        try:
            for i, value in enumerate(prv_list):
                timestamp = _offset_event_timestamp(prt_val, i, 20)
                rows.append({
                    "gateway_id": gateway.id,
                    "para_id": para_id_upper,
                    "prv": value,
                    "prt": timestamp,
                    "received_at": now_utc,
                    "is_processed": False,
                    "raw_payload": json.dumps({
                        "rqi": rqi,
                        "stngw_id": stngw_id,
                        "para_id": para_id,
                        "prv": value,
                        "prt": timestamp,
                        "packet_type": "event_based_5_10",
                    }),
                })

            if raw_wave:
                db.add(TelemetryWaveform(
                    para_id=para_id_upper,
                    prt=prt_val if isinstance(prt_val, str) else (prt_val[-1] if prt_val else None),
                    raw=raw_wave,
                ))

            if prv_list:
                latest_value = prv_list[-1]
                _update_equipment_room_value(gateway.station_id, para_id_upper, latest_value, db)
                latest_updates.append({
                    "gateway_id": gateway.id,
                    "stngw_id": stngw_id,
                    "station_code": gateway.station.station_code if gateway.station else None,
                    "para_id": para_id_upper,
                    "value": latest_value,
                    "timestamp": prt_val,
                })
        except Exception as exc:
            if errors is not None:
                errors.append({"para_id": para_id, "error": str(exc)})
            else:
                raise
    return rows, latest_updates


def _extract_telemetry_rows_for_image(
    payload_dict: Dict[str, Any],
    gateway: Gateway,
    stngw_id: str,
    db: Session,
    errors: Optional[List[Dict[str, str]]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    items = payload_dict.get("image") or []
    now_utc = datetime.now(timezone.utc)
    rows: List[Dict[str, Any]] = []
    latest_updates: List[Dict[str, Any]] = []

    for item in items:
        para_id = (item.get("para_id") or "").upper()
        if not para_id:
            continue
        prv_list = item.get("prv") or []
        prt_list = item.get("prt") or []
        try:
            for value, ts in zip(prv_list, prt_list):
                rows.append({
                    "gateway_id": gateway.id,
                    "para_id": para_id,
                    "prv": value,
                    "prt": ts,
                    "received_at": now_utc,
                    "is_processed": False,
                })
            if prv_list and prt_list:
                latest_updates.append({
                    "gateway_id": gateway.id,
                    "stngw_id": stngw_id,
                    "station_code": gateway.station.station_code if gateway.station else None,
                    "para_id": para_id,
                    "value": prv_list[-1],
                    "timestamp": prt_list[-1],
                })
        except Exception as exc:
            if errors is not None:
                errors.append({"para_id": para_id, "error": str(exc)})
            else:
                raise
    return rows, latest_updates


def _dispatch_latest_updates(
    latest_updates: Sequence[Dict[str, Any]],
    asset_mappings: Dict[str, str],
    had_inserts: bool,
) -> None:
    if not had_inserts or not latest_updates:
        return
    for upd in latest_updates:
        para_id = upd["para_id"]
        safe_create_task(
            redis_service.store_latest_parameter(
                stngw_id=upd["stngw_id"],
                para_id=para_id,
                value=upd["value"],
                timestamp=str(upd["timestamp"]),
            )
        )
        if upd.get("station_code"):
            safe_create_task(
                websocket_manager.broadcast_parameter_update(
                    stngw_id=upd["stngw_id"],
                    station_code=upd["station_code"],
                    para_id=para_id,
                    value=upd["value"],
                    timestamp=str(upd["timestamp"]),
                    asset_number_code=asset_mappings.get(para_id),
                )
            )
    if any(u.get("station_code") for u in latest_updates):
        safe_create_task(websocket_manager.broadcast_dashboard_update("telemetry_updated"))


def ingest_fixed_payload(
    payload_dict: Dict[str, Any], db: Session, evaluate_alerts: bool = False
) -> Dict[str, Any]:
    rqi = payload_dict.get("rqi") or f"RQI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"
    stngw_id = payload_dict["stngw_id"].upper().strip()
    gateway = get_or_create_gateway_with_station(stngw_id, db, imei=payload_dict.get("imei"))

    candidate_para_ids = {
        p["para_id"].upper() for p in (payload_dict.get("parameters") or []) if p.get("para_id")
    }
    asset_mappings, ap_map = ensure_asset_parameters_and_mappings(candidate_para_ids, db)

    errors: List[Dict[str, str]] = []
    rows, latest_updates = _extract_telemetry_rows_for_fixed(payload_dict, gateway, stngw_id, db, errors)
    inserted, duplicates_skipped = bulk_insert_telemetry(rows, db)
    if evaluate_alerts and inserted:
        evaluate_alerts_for_rows(inserted, {gateway.id: gateway}, ap_map, db)
    db.commit()

    _dispatch_latest_updates(latest_updates, asset_mappings, had_inserts=bool(inserted))
    saved_count = len(inserted)
    status_msg = "success" if not errors else ("partial_success" if saved_count > 0 else "failed")
    return {
        "status": status_msg,
        "rqi": rqi,
        "message": f"Processed parameters: saved={saved_count}, skipped={duplicates_skipped}, errors={len(errors)}",
        "records_saved": saved_count,
        "duplicates_skipped": duplicates_skipped,
        "errors": errors,
    }


def ingest_event_payload(
    payload_dict: Dict[str, Any], db: Session, evaluate_alerts: bool = False
) -> Dict[str, Any]:
    rqi = payload_dict.get("rqi") or f"RQI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"
    stngw_id = payload_dict["stngw_id"].upper().strip()
    gateway = get_or_create_gateway_with_station(stngw_id, db, imei=payload_dict.get("imei"))

    candidate_para_ids = {
        p["para_id"].upper() for p in (payload_dict.get("parameters") or []) if p.get("para_id")
    }
    asset_mappings, ap_map = ensure_asset_parameters_and_mappings(candidate_para_ids, db)

    errors: List[Dict[str, str]] = []
    rows, latest_updates = _extract_telemetry_rows_for_event(payload_dict, gateway, stngw_id, db, errors)
    inserted, duplicates_skipped = bulk_insert_telemetry(rows, db)
    if evaluate_alerts and inserted:
        evaluate_alerts_for_rows(inserted, {gateway.id: gateway}, ap_map, db)
    db.commit()

    _dispatch_latest_updates(latest_updates, asset_mappings, had_inserts=bool(inserted))
    saved_count = len(inserted)
    status_msg = "success" if not errors else ("partial_success" if saved_count > 0 else "failed")
    return {
        "status": status_msg,
        "rqi": rqi,
        "message": f"Processed event parameters: saved={saved_count}, skipped={duplicates_skipped}, errors={len(errors)}",
        "records_saved": saved_count,
        "duplicates_skipped": duplicates_skipped,
        "errors": errors,
    }


def ingest_health_payload(payload_dict: Dict[str, Any], db: Session) -> Dict[str, Any]:
    rqi = payload_dict.get("rqi") or f"RQI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"
    stngw_id = payload_dict["stngw_id"].upper().strip()
    gateway = get_or_create_gateway_with_station(stngw_id, db, imei=payload_dict.get("imei"))
    station_code = gateway.station.station_code if (gateway and gateway.station) else None

    alerts_created = 0
    alerts_resolved = 0

    stngw_health = payload_dict.get("stngw_health")
    if stngw_health:
        is_healthy = stngw_health.get("stngwh_id") == "00"
        stngwh_t = stngw_health.get("stngwh_t") or ""
        safe_create_task(redis_service.store_gateway_health(stngw_id, is_healthy, stngwh_t))
        if station_code:
            safe_create_task(
                websocket_manager.broadcast_health_update(
                    station_code=station_code,
                    device_type="gateway",
                    device_id=stngw_id,
                    status="healthy" if is_healthy else "faulty",
                    timestamp=stngwh_t,
                )
            )

        if is_healthy:
            existing_alerts = (
                db.query(AlertEvent)
                .filter(
                    AlertEvent.station_id == gateway.station_id,
                    AlertEvent.alert_type == "Failure",
                    AlertEvent.asset_no == "GATEWAY",
                    AlertEvent.cause == "GATEWAY_FAULTY",
                    AlertEvent.alert_status == "Active",
                )
                .all()
            )
            for alert in existing_alerts:
                alert.alert_status = "Cleared"
                alert.rectification_time = datetime.now(timezone.utc)
                alert.remark = "Resolved automatically: Gateway reported healthy status code 00."
                alerts_resolved += 1
        else:
            alert_time = _parse_alert_time(stngwh_t)
            existing_alert = (
                db.query(AlertEvent)
                .filter(
                    AlertEvent.station_id == gateway.station_id,
                    AlertEvent.alert_type == "Failure",
                    AlertEvent.asset_no == "GATEWAY",
                    AlertEvent.cause == "GATEWAY_FAULTY",
                    AlertEvent.alert_status == "Active",
                )
                .first()
            )
            if not existing_alert:
                db.add(
                    AlertEvent(
                        station_id=gateway.station_id,
                        alert_type="Failure",
                        asset_type_hex="00",
                        asset_no="GATEWAY",
                        cause="GATEWAY_FAULTY",
                        alert_status="Active",
                        acknowledged=False,
                        alert_time=alert_time,
                        remark="Gateway reported unhealthy status code 01.",
                    )
                )
                alerts_created += 1

    for sensor in payload_dict.get("sensor_health") or []:
        para_upper = sensor["para_id"].upper()
        is_healthy = sensor.get("sh_id") == "00"
        sh_t = sensor.get("sh_t") or ""
        safe_create_task(redis_service.store_sensor_health(stngw_id, sensor["para_id"], is_healthy, sh_t))
        if station_code:
            safe_create_task(
                websocket_manager.broadcast_health_update(
                    station_code=station_code,
                    device_type="sensor",
                    device_id=para_upper,
                    status="healthy" if is_healthy else "faulty",
                    timestamp=sh_t,
                )
            )

        ap = db.query(AssetParameter).filter(AssetParameter.para_id == para_upper).first()
        asset_id = ap.asset_id if ap else None
        asset = db.query(Asset).filter(Asset.id == asset_id).first() if asset_id else None
        asset_no = asset.asset_number_code if asset else "UNKNOWN"
        asset_type_hex = asset.asset_type_hex if asset else "00"
        cause = f"SENSOR_FAULTY_{para_upper}"

        if is_healthy:
            existing_alerts = (
                db.query(AlertEvent)
                .filter(
                    AlertEvent.station_id == gateway.station_id,
                    AlertEvent.alert_type == "Failure",
                    AlertEvent.asset_no == asset_no,
                    AlertEvent.cause == cause,
                    AlertEvent.alert_status == "Active",
                )
                .all()
            )
            for alert in existing_alerts:
                alert.alert_status = "Cleared"
                alert.rectification_time = datetime.now(timezone.utc)
                alert.remark = f"Resolved automatically: Sensor parameter {sensor['para_id']} reported healthy status code 00."
                alerts_resolved += 1
        else:
            alert_time = _parse_alert_time(sh_t)
            existing_alert = (
                db.query(AlertEvent)
                .filter(
                    AlertEvent.station_id == gateway.station_id,
                    AlertEvent.alert_type == "Failure",
                    AlertEvent.asset_no == asset_no,
                    AlertEvent.cause == cause,
                    AlertEvent.alert_status == "Active",
                )
                .first()
            )
            if not existing_alert:
                db.add(
                    AlertEvent(
                        station_id=gateway.station_id,
                        alert_type="Failure",
                        asset_type_hex=asset_type_hex,
                        asset_no=asset_no,
                        cause=cause,
                        alert_status="Active",
                        acknowledged=False,
                        alert_time=alert_time,
                        remark=f"Sensor parameter {sensor['para_id']} reported unhealthy status code 01.",
                        asset_id=asset_id,
                    )
                )
                alerts_created += 1

    db.commit()
    if alerts_created or alerts_resolved:
        safe_create_task(websocket_manager.broadcast_dashboard_update("alert_updated"))

    return {
        "status": "success",
        "rqi": rqi,
        "message": f"Health data processed: alerts_created={alerts_created}, alerts_resolved={alerts_resolved}",
        "alerts_created": alerts_created,
        "alerts_resolved": alerts_resolved,
    }


def ingest_information_payload(payload_dict: Dict[str, Any], db: Session) -> Dict[str, Any]:
    resi = payload_dict.get("resi") or f"RESI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"
    stngw_id = payload_dict["stngw_id"].upper().strip()
    gateway = get_or_create_gateway_with_station(stngw_id, db, imei=payload_dict.get("imei"))

    assets_created = 0
    assets_updated = 0
    params_mapped = 0
    errors: List[str] = []

    for entry in payload_dict.get("info") or []:
        try:
            para_ids = entry.get("para_id") or []
            prlocs = entry.get("prloc") or []
            asset_type_code = entry.get("asset_type_code")
            if para_ids:
                asset_type_hex = para_ids[0][0:2].upper()
            elif asset_type_code in _CODE_TO_ASSET_TYPE_HEX:
                asset_type_hex = _CODE_TO_ASSET_TYPE_HEX[asset_type_code]
            else:
                errors.append(
                    f"{entry.get('smms_asset_code')}: could not resolve asset_type_hex "
                    f"(no para_id, unknown asset_type_code {asset_type_code!r})"
                )
                continue

            additional = entry.get("additional_info") or {}
            asset = (
                db.query(Asset)
                .filter(
                    Asset.station_gateway_id == stngw_id,
                    Asset.asset_type_hex == asset_type_hex,
                    Asset.asset_number_id == entry["asset_number_id"],
                )
                .first()
            )
            if asset is None:
                asset = Asset(
                    smms_asset_code=entry["smms_asset_code"],
                    smms_asset_name=entry["asset_number_code"],
                    asset_number_code=entry["asset_number_code"],
                    asset_number_id=entry["asset_number_id"],
                    asset_type_hex=asset_type_hex,
                    station_gateway_id=stngw_id,
                    station_id=gateway.station_id,
                    make=additional.get("make"),
                    model=additional.get("model"),
                    attr1=additional.get("attr1"),
                    attr2=additional.get("attr2"),
                    last_sync=datetime.utcnow(),
                )
                db.add(asset)
                db.flush()
                assets_created += 1
            else:
                asset.smms_asset_code = entry["smms_asset_code"]
                asset.asset_number_code = entry["asset_number_code"]
                if "make" in additional:
                    asset.make = additional.get("make")
                if "model" in additional:
                    asset.model = additional.get("model")
                if "attr1" in additional:
                    asset.attr1 = additional.get("attr1")
                if "attr2" in additional:
                    asset.attr2 = additional.get("attr2")
                asset.last_sync = datetime.utcnow()
                assets_updated += 1

            for i, para_id in enumerate(para_ids):
                prloc = prlocs[i] if i < len(prlocs) else None
                asset_param = db.query(AssetParameter).filter(AssetParameter.para_id == para_id).first()
                if asset_param is None:
                    asset_param = AssetParameter(para_id=para_id)
                    db.add(asset_param)
                asset_param.asset_id = asset.id
                if prloc is not None:
                    asset_param.prloc = prloc
                asset_param.is_assigned = True
                params_mapped += 1
        except Exception as exc:
            errors.append(f"{entry.get('smms_asset_code')}: {exc}")

    db.commit()
    if assets_created or assets_updated:
        safe_create_task(websocket_manager.broadcast_dashboard_update("asset_updated"))

    return {
        "status": "success",
        "resi": resi,
        "assets_created": assets_created,
        "assets_updated": assets_updated,
        "params_mapped": params_mapped,
        "errors": errors,
    }


def ingest_image_payload(
    payload_dict: Dict[str, Any], db: Session, evaluate_alerts: bool = False
) -> Dict[str, Any]:
    resi = payload_dict.get("resi") or f"RESI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"
    stngw_id = payload_dict["stngw_id"].upper().strip()
    gateway = get_or_create_gateway_with_station(stngw_id, db, imei=payload_dict.get("imei"))

    candidate_para_ids = {
        item["para_id"].upper() for item in (payload_dict.get("image") or []) if item.get("para_id")
    }
    asset_mappings, ap_map = ensure_asset_parameters_and_mappings(candidate_para_ids, db)

    errors: List[str] = []
    rows, latest_updates = _extract_telemetry_rows_for_image(payload_dict, gateway, stngw_id, db, errors)
    inserted, duplicates_skipped = bulk_insert_telemetry(rows, db)
    if evaluate_alerts and inserted:
        evaluate_alerts_for_rows(inserted, {gateway.id: gateway}, ap_map, db)
    db.commit()

    _dispatch_latest_updates(latest_updates, asset_mappings, had_inserts=bool(inserted))
    return {
        "status": "success",
        "resi": resi,
        "saved": len(inserted),
        "skipped": duplicates_skipped,
        "errors": errors,
    }


def ingest_batch_items(
    items: Sequence[Tuple[str, Dict[str, Any]]], db: Session
) -> List[Tuple[str, Optional[str]]]:
    """Process a batch of queued (kind, payload_dict) items in one DB-efficient pass.

    Returns a list of `(outcome, error_detail)` aligned 1:1 with `items`, where outcome
    is one of: `"ok"`, `"dlq"` (permanent validation/unmapped gateway error), `"retry"`.
    """
    if not items:
        return []

    outcomes: List[Tuple[str, Optional[str]]] = [("ok", None)] * len(items)
    telemetry_indices: List[int] = []
    telemetry_rows: List[Dict[str, Any]] = []
    latest_updates: List[Dict[str, Any]] = []
    gateways_by_id: Dict[int, Gateway] = {}
    gateways_by_stngw: Dict[str, Gateway] = {}
    candidate_para_ids: Set[str] = set()

    # Phase 1: process information/health sequentially in arrival order, and collect telemetry rows.
    for idx, (kind, payload_dict) in enumerate(items):
        if kind in ("health", "information"):
            try:
                if kind == "health":
                    ingest_health_payload(payload_dict, db)
                else:
                    ingest_information_payload(payload_dict, db)
                outcomes[idx] = ("ok", None)
            except HTTPException as exc:
                db.rollback()
                outcomes[idx] = ("dlq" if 400 <= exc.status_code < 500 else "retry", str(exc.detail))
            except Exception as exc:
                db.rollback()
                outcomes[idx] = ("retry", str(exc))
            continue

        if kind not in ("fixed", "event", "image"):
            outcomes[idx] = ("dlq", f"Unsupported queued ingestion kind: {kind}")
            continue

        try:
            stngw_id = payload_dict["stngw_id"].upper().strip()
            gateway = gateways_by_stngw.get(stngw_id)
            if gateway is None:
                gateway = get_or_create_gateway_with_station(
                    stngw_id, db, imei=payload_dict.get("imei")
                )
                gateways_by_stngw[stngw_id] = gateway
                gateways_by_id[gateway.id] = gateway

            if kind == "fixed":
                for p in payload_dict.get("parameters") or []:
                    if p.get("para_id"):
                        candidate_para_ids.add(p["para_id"].upper())
                rows, upds = _extract_telemetry_rows_for_fixed(payload_dict, gateway, stngw_id, db)
            elif kind == "event":
                for p in payload_dict.get("parameters") or []:
                    if p.get("para_id"):
                        candidate_para_ids.add(p["para_id"].upper())
                rows, upds = _extract_telemetry_rows_for_event(payload_dict, gateway, stngw_id, db)
            else:
                for item in payload_dict.get("image") or []:
                    if item.get("para_id"):
                        candidate_para_ids.add(item["para_id"].upper())
                rows, upds = _extract_telemetry_rows_for_image(payload_dict, gateway, stngw_id, db)

            telemetry_rows.extend(rows)
            latest_updates.extend(upds)
            telemetry_indices.append(idx)
        except HTTPException as exc:
            outcomes[idx] = ("dlq" if 400 <= exc.status_code < 500 else "retry", str(exc.detail))
        except Exception as exc:
            outcomes[idx] = ("retry", str(exc))

    # Phase 2: bulk insert collected telemetry rows, evaluate alerts, commit once.
    if telemetry_indices:
        try:
            asset_mappings, ap_map = ensure_asset_parameters_and_mappings(candidate_para_ids, db)
            inserted, _dups = bulk_insert_telemetry(telemetry_rows, db)
            if inserted:
                evaluate_alerts_for_rows(inserted, gateways_by_id, ap_map, db)
            db.commit()
            _dispatch_latest_updates(latest_updates, asset_mappings, had_inserts=bool(inserted))
        except Exception as exc:
            db.rollback()
            logger.exception("Bulk telemetry batch insert failed; marking telemetry items for retry")
            for idx in telemetry_indices:
                outcomes[idx] = ("retry", str(exc))

    return outcomes
