import re
import math
import logging
from datetime import datetime, timezone
from typing import Callable, Dict, Any, List, Optional, Union
from fastapi import APIRouter, Depends, HTTPException, Security, Request
from fastapi.security import APIKeyHeader
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.orm import Session
from prometheus_client import Counter, Histogram

from app.auth_utils import constant_time_equals
from app.database import get_db, settings
from app.models.models import Gateway
from app.services.ingestion_service import (
    get_or_create_gateway_with_station,
    ingest_event_payload,
    ingest_fixed_payload,
    ingest_health_payload,
    ingest_image_payload,
    ingest_information_payload,
    normalize_timestamp,
    safe_create_task,
)
from app.services.queue_service import queue_service
from app.services.websocket_manager import websocket_manager

router = APIRouter(prefix="/webhook", tags=["Webhook Ingestion"])
logger = logging.getLogger("webhook")
security_logger = logging.getLogger("security")

# ============ Metrics Collection ============

webhook_requests = Counter(
    'webhook_requests_total',
    'Total webhook requests',
    ['endpoint', 'status']
)

webhook_latency = Histogram(
    'webhook_latency_seconds',
    'Webhook processing latency',
    ['endpoint']
)

# ============ Authentication ============

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

def verify_api_key(request: Request, api_key: Optional[str] = Security(api_key_header)) -> bool:
    client_ip = request.headers.get("X-Forwarded-For", request.client.host if request.client else "unknown").split(",")[0].strip()
    if not api_key:
        security_logger.warning("Missing API key path=%s ip=%s", request.url.path, client_ip)
        raise HTTPException(
            status_code=401,
            detail="API key missing. Please provide X-API-Key header."
        )
    if not constant_time_equals(api_key, settings.API_KEY):
        security_logger.warning("Invalid API key path=%s ip=%s", request.url.path, client_ip)
        raise HTTPException(
            status_code=401,
            detail="Invalid API key."
        )
    return True

def verify_client_cert(request: Request) -> Optional[str]:
    """
    Verify the reverse proxy performed mTLS client-certificate verification
    (Annexure B §6) before forwarding this request. TLS itself is terminated
    upstream (nginx/Traefik/etc) — this only checks that the proxy set the
    headers it's configured to set after a successful client-cert handshake.
    See deployment/nginx-mtls.conf.example for the proxy config that
    populates these headers.

    No-op (returns None) when settings.REQUIRE_MTLS is False, so this
    doesn't break dev/staging deployments without mTLS configured yet.
    Returns the certificate's Common Name on success, for optional
    per-gateway identity binding via _check_gateway_cert_binding().
    """
    if not settings.REQUIRE_MTLS:
        return None

    verify_status = request.headers.get(settings.MTLS_VERIFY_HEADER)
    if verify_status != "SUCCESS":
        raise HTTPException(
            status_code=401,
            detail="Client certificate verification failed or missing. mTLS is required for this endpoint."
        )

    cn = request.headers.get(settings.MTLS_CN_HEADER)
    if not cn:
        raise HTTPException(
            status_code=401,
            detail="Client certificate Common Name missing from proxy headers."
        )
    return cn

def _check_gateway_cert_binding(cn: Optional[str], gateway: Gateway):
    """
    If this gateway has a registered mtls_cn (bound via admin action once
    its certificate was issued), the presented certificate's CN must match
    it — this is what stops a leaked shared API key from letting someone
    impersonate a DIFFERENT gateway than the one their certificate was
    issued for. If the gateway has no mtls_cn registered yet, this passes
    through permissively (so newly-provisioned gateways aren't blocked
    before an admin has bound their cert) but logs a warning.
    """
    if not settings.REQUIRE_MTLS:
        return
    if gateway.mtls_cn is None:
        logger.warning(f"Gateway {gateway.stngw_id} has no mtls_cn bound yet — allowing request but not identity-verified.")
        return
    if cn != gateway.mtls_cn:
        raise HTTPException(
            status_code=401,
            detail=f"Certificate CN does not match the registered certificate for gateway {gateway.stngw_id}."
        )

# ============ Helper Functions ============

_get_or_create_gateway_with_station = get_or_create_gateway_with_station

BATCH_SIZE = 1000

# ============ Schemas ============

class BaseWebhookPayload(BaseModel):
    rqi: Optional[str] = Field(None, description="Unique request ID (auto-generated if not provided)")
    stngw_id: str = Field(..., description="4 Byte hexadecimal station gateway ID")
    imei: Optional[str] = Field(
        None,
        description="IMEI of this Gateway/Master Card. Each Master Card is its own "
                    "independent Gateway with its own stngw_id AND its own IMEI "
                    "(confirmed in architecture discussion). Stored on the Gateway "
                    "record; previously accepted but silently dropped."
    )

    @field_validator('stngw_id')
    @classmethod
    def validate_stngw_id(cls, v: str) -> str:
        if not re.match(r'^[0-9A-Fa-f]{8}$', v):
            raise ValueError('stngw_id must be 8 character hexadecimal string')
        return v.upper()

class ParameterData(BaseModel):
    para_id: Optional[str] = Field(None, description="4 Byte hexadecimal parameter ID")
    prv: Optional[List[float]] = Field(None, description="List of parameter values")
    prt: Optional[List[str]] = Field(None, description="List of timestamps")
    raw: Optional[List[float]] = Field(
        None,
        description="Optional full raw waveform samples for this reading (e.g. a "
                    "point machine's current/vibration curve during one operation). "
                    "Stored separately in telemetry_waveforms when present; "
                    "previously accepted but silently dropped."
    )

    @field_validator('para_id')
    @classmethod
    def validate_para_id(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if not re.match(r'^[0-9A-Fa-f]{8}$', v):
            raise ValueError('para_id must be 8 character hexadecimal string')
        return v.upper()

    @field_validator('prv')
    @classmethod
    def validate_values(cls, v: Optional[List[float]]) -> Optional[List[float]]:
        if v is None:
            return v
        for val in v:
            if math.isnan(val) or math.isinf(val):
                raise ValueError(f'Invalid value: {val} (NaN or Infinity)')
        return v
    
    @field_validator('prt')
    @classmethod
    def validate_timestamps(cls, v: Optional[List[str]], info) -> Optional[List[str]]:
        if v is None:
            return v
        # Access sibling fields from validation context (if present)
        prv = info.data.get('prv')
        if prv is not None and len(v) != len(prv):
            raise ValueError('Length of prt must match length of prv')
        
        normalized = []
        for timestamp in v:
            norm_ts = normalize_timestamp(timestamp)
            try:
                datetime.strptime(norm_ts, '%d-%m-%Y %H:%M:%S.%f')
            except ValueError:
                raise ValueError(f'Invalid timestamp format: {timestamp}. Expected DD-MM-YYYY HH:mm:ss.SSS')
            normalized.append(norm_ts)
        return normalized

class FixedParameterWebhookPayload(BaseWebhookPayload):
    parameters: List[ParameterData]

class EventParameterData(BaseModel):
    para_id: str = Field(..., description="4 Byte hexadecimal parameter ID")
    prv: List[float] = Field(..., description="List of event parameter values")
    prt: str = Field(..., description="Base timestamp for event")
    raw: Optional[List[float]] = Field(
        None,
        description="Optional full raw waveform samples for this event (e.g. a "
                    "point machine's current/vibration curve during one operation). "
                    "Stored separately in telemetry_waveforms when present."
    )
    
    @field_validator('para_id')
    @classmethod
    def validate_para_id(cls, v: str) -> str:
        if not re.match(r'^[0-9A-Fa-f]{8}$', v):
            raise ValueError('para_id must be 8 character hexadecimal string')
        return v.upper()

    @field_validator('prv')
    @classmethod
    def validate_values(cls, v: List[float]) -> List[float]:
        for val in v:
            if math.isnan(val) or math.isinf(val):
                raise ValueError(f'Invalid value: {val} (NaN or Infinity)')
        return v
    
    @field_validator('prt')
    @classmethod
    def validate_timestamp(cls, v: str) -> str:
        norm_ts = normalize_timestamp(v)
        try:
            datetime.strptime(norm_ts, '%d-%m-%Y %H:%M:%S.%f')
        except ValueError:
            raise ValueError(f'Invalid timestamp format: {v}. Expected DD-MM-YYYY HH:mm:ss.SSS')
        return norm_ts

class EventParameterWebhookPayload(BaseWebhookPayload):
    parameters: List[EventParameterData]

class SensorHealthData(BaseModel):
    para_id: str
    sh_id: str = Field(..., description="00=Healthy, 01=Faulty")
    sh_t: str = Field(..., description="Timestamp")
    
    @field_validator('sh_id')
    @classmethod
    def validate_health_id(cls, v: str) -> str:
        if v not in ['00', '01']:
            raise ValueError('sh_id must be 00 (Healthy) or 01 (Faulty)')
        return v

class IoTHealthData(BaseModel):
    imei: str = Field(..., description="IMEI number")
    ioth_id: str = Field(..., description="00=Healthy, 01=Faulty")
    ioth_t: str = Field(..., description="Timestamp")
    
    @field_validator('ioth_id')
    @classmethod
    def validate_health_id(cls, v: str) -> str:
        if v not in ['00', '01']:
            raise ValueError('ioth_id must be 00 (Healthy) or 01 (Faulty)')
        return v

class GatewayHealthData(BaseModel):
    stngwh_id: str = Field(..., description="00=Healthy, 01=Faulty")
    stngwh_t: str = Field(..., description="Timestamp")
    
    @field_validator('stngwh_id')
    @classmethod
    def validate_health_id(cls, v: str) -> str:
        if v not in ['00', '01']:
            raise ValueError('stngwh_id must be 00 (Healthy) or 01 (Faulty)')
        return v

class NetworkHealthData(BaseModel):
    neth_id: str = Field(..., description="00=Healthy, 01=Faulty")
    net_des: str = Field(..., description="Network description")
    neth_t: str = Field(..., description="Timestamp")
    
    @field_validator('neth_id')
    @classmethod
    def validate_health_id(cls, v: str) -> str:
        if v not in ['00', '01']:
            raise ValueError('neth_id must be 00 (Healthy) or 01 (Faulty)')
        return v

class HealthWebhookPayload(BaseWebhookPayload):
    sensor_health: Optional[List[SensorHealthData]] = None
    iot_health: Optional[List[IoTHealthData]] = None
    stngw_health: Optional[GatewayHealthData] = None
    network_health: Optional[List[NetworkHealthData]] = None

class DiscoveryWebhookPayload(BaseWebhookPayload):
    vcc: str = Field(..., description="Vendor code of RDPMS Application")
    vgc: str = Field(..., description="Vendor code of station field devices")
    stngw_ver: str = Field(..., description="Version of station gateway software")

class TimeSyncWebhookPayload(BaseWebhookPayload):
    cmd: str = Field("TIME_SYNC", description="Command type")
    clt: str = Field(..., description="Timestamp from RDPMS Application")
    
    @field_validator('clt')
    @classmethod
    def validate_timestamp(cls, v: str) -> str:
        norm_ts = normalize_timestamp(v)
        try:
            datetime.strptime(norm_ts, '%d-%m-%Y %H:%M:%S.%f')
        except ValueError:
            raise ValueError(f'Invalid timestamp format: {v}. Expected DD-MM-YYYY HH:mm:ss.SSS')
        return norm_ts

class ConfigData(BaseModel):
    config_id: str = Field(..., description="Configuration ID (one byte hex)")
    config_val: float = Field(..., description="Configuration value")

class ConfigWebhookPayload(BaseWebhookPayload):
    cmd: str = Field("CONFIG", description="Command type")
    config: List[ConfigData]

class AssetInfoData(BaseModel):
    """One asset's metadata + parameter/location mapping — Annexure B §5.6"""
    asset_number_code: str = Field(..., description="Readable asset name, e.g. PT-01")
    asset_number_id: str = Field(..., description="1 Byte hexadecimal")
    asset_type_code: str = Field(..., description="Asset type string code, e.g. EOP")
    smms_asset_code: str = Field(..., description="Asset code as known to SMMS")
    additional_info: Optional[dict] = Field(
        default=None,
        description="Free-form vendor attributes, e.g. {\"make\":..,\"model\":..,\"attr1\":..,\"attr2\":..}"
    )
    para_id: List[str] = Field(default_factory=list, description="4 Byte hex para_ids belonging to this asset")
    prloc: List[str] = Field(default_factory=list, description="Monitoring location per para_id, same length/order as para_id")

    @field_validator('asset_number_id')
    @classmethod
    def validate_asset_number_id(cls, v: str) -> str:
        if not re.match(r'^[0-9A-Fa-f]{2}$', v):
            raise ValueError('asset_number_id must be a 2 character hexadecimal string')
        return v.upper()

    @field_validator('para_id')
    @classmethod
    def validate_para_ids(cls, v: List[str]) -> List[str]:
        for p in v:
            if not re.match(r'^[0-9A-Fa-f]{8}$', p):
                raise ValueError(f'para_id {p!r} must be an 8 character hexadecimal string')
        return [p.upper() for p in v]

class InformationWebhookPayload(BaseModel):
    resi: Optional[str] = Field(None, description="Unique response ID (auto-generated if not provided)")
    stngw_id: str = Field(..., description="4 Byte hexadecimal station gateway ID")
    imei: Optional[str] = Field(None, description="IMEI of this Gateway/Master Card")
    vcc: Optional[str] = None
    vgc: Optional[str] = None
    stngw_ver: Optional[str] = None
    sc: Optional[str] = Field(None, description="Station code")
    station_name: Optional[str] = None
    cmd: str = Field("INFO", description="Command type")
    info: List[AssetInfoData]

    @field_validator('stngw_id')
    @classmethod
    def validate_stngw_id(cls, v: str) -> str:
        if not re.match(r'^[0-9A-Fa-f]{8}$', v):
            raise ValueError('stngw_id must be 8 character hexadecimal string')
        return v.upper()

class ImageData(BaseModel):
    """One parameter's last-known snapshot value — Annexure B §5.8"""
    para_id: str = Field(..., description="4 Byte hexadecimal parameter ID")
    prv: List[float] = Field(..., description="Last value measured for this para_id")
    prt: List[str] = Field(..., description="Last timestamp for this para_id")

    @field_validator('para_id')
    @classmethod
    def validate_para_id(cls, v: str) -> str:
        if not re.match(r'^[0-9A-Fa-f]{8}$', v):
            raise ValueError('para_id must be 8 character hexadecimal string')
        return v.upper()

    @field_validator('prt')
    @classmethod
    def validate_timestamps(cls, v: List[str]) -> List[str]:
        normalized = []
        for timestamp in v:
            norm_ts = normalize_timestamp(timestamp)
            try:
                datetime.strptime(norm_ts, '%d-%m-%Y %H:%M:%S.%f')
            except ValueError:
                raise ValueError(f'Invalid timestamp format: {timestamp}. Expected DD-MM-YYYY HH:mm:ss.SSS')
            normalized.append(norm_ts)
        return normalized

class ImageWebhookPayload(BaseModel):
    resi: Optional[str] = Field(None, description="Unique response ID (auto-generated if not provided)")
    stngw_id: str = Field(..., description="4 Byte hexadecimal station gateway ID")
    imei: Optional[str] = Field(None, description="IMEI of this Gateway/Master Card")
    cmd: str = Field("IMAGE", description="Command type")
    image: List[ImageData]

    @field_validator('stngw_id')
    @classmethod
    def validate_stngw_id(cls, v: str) -> str:
        if not re.match(r'^[0-9A-Fa-f]{8}$', v):
            raise ValueError('stngw_id must be 8 character hexadecimal string')
        return v.upper()

# ============ Endpoints ============

def _unwrap_payload(payload: Any, id_field: str, id_prefix: str) -> Any:
    if isinstance(payload, list):
        if not payload:
            raise HTTPException(status_code=400, detail="Empty payload array")
        payload = payload[0]
    if not getattr(payload, id_field, None):
        setattr(payload, id_field, f"{id_prefix}-{int(datetime.now(timezone.utc).timestamp())}")
    return payload


def _handle_webhook_ingestion(
    kind: str,
    payload: Any,
    id_field: str,
    id_prefix: str,
    sync_fn: Callable[[Dict[str, Any], Session], Dict[str, Any]],
    db: Session,
    mtls_cn: Optional[str] = None,
) -> Dict[str, Any]:
    """Dispatch an HTTP webhook payload to Redis Streams queue or sync ingestion."""
    payload = _unwrap_payload(payload, id_field, id_prefix)
    req_id = getattr(payload, id_field)
    logger.info(f"{id_field.upper()}: {req_id} | GW: {payload.stngw_id} | {kind} ingestion start.")

    with webhook_latency.labels(kind).time():
        try:
            if settings.REQUIRE_MTLS:
                existing_gw = db.query(Gateway).filter(Gateway.stngw_id == payload.stngw_id.upper().strip()).first()
                if existing_gw is not None:
                    _check_gateway_cert_binding(mtls_cn, existing_gw)

            payload_dict = payload.model_dump()
            if settings.QUEUE_ENABLED and settings.QUEUE_HTTP_WEBHOOKS:
                msg_id = queue_service.enqueue_ingestion_sync(
                    kind=kind,
                    payload_dict=payload_dict,
                    stngw_id=payload.stngw_id,
                    source="http",
                    rqi=req_id,
                )
                webhook_requests.labels(kind, "queued").inc()
                return {
                    "status": "queued",
                    id_field: req_id,
                    "queued": True,
                    "message_id": msg_id,
                    "message": "Accepted for asynchronous ingestion",
                }

            response_data = sync_fn(payload_dict, db)
            status_label = response_data.get("status", "success")
            webhook_requests.labels(kind, status_label).inc()
            logger.info(f"{id_field.upper()}: {req_id} | GW: {payload.stngw_id} | {kind} ingestion complete.")
            return response_data
        except HTTPException:
            webhook_requests.labels(kind, "error").inc()
            raise
        except Exception as e:
            db.rollback()
            logger.exception(f"{id_field.upper()}: {req_id} | GW: {payload.stngw_id} | {kind} ingestion failed: {e}")
            webhook_requests.labels(kind, "error").inc()
            raise HTTPException(status_code=500, detail="Internal server error during webhook ingestion")


@router.post("/parameters/fixed", status_code=200)
def receive_fixed_parameters(
    payload: Union[List[FixedParameterWebhookPayload], FixedParameterWebhookPayload],
    db: Session = Depends(get_db),
    api_key: bool = Depends(verify_api_key),
    mtls_cn: Optional[str] = Depends(verify_client_cert)
):
    """
    Receive fixed-interval parameter data (every 5 sec). Supports batch processing and partial success responses.
    Accepts the payload either as a bare object or wrapped in a JSON array.
    """
    return _handle_webhook_ingestion("fixed", payload, "rqi", "RQI-AUTO", ingest_fixed_payload, db, mtls_cn=mtls_cn)


@router.post("/parameters/event", status_code=200)
def receive_event_parameters(
    payload: Union[List[EventParameterWebhookPayload], EventParameterWebhookPayload],
    db: Session = Depends(get_db),
    api_key: bool = Depends(verify_api_key),
    mtls_cn: Optional[str] = Depends(verify_client_cert)
):
    """
    Receive event-based parameter data (Point machine/ELB current sampled every 20ms). Supports batching and partial success.
    Accepts the payload either as a bare object or wrapped in a JSON array.
    """
    return _handle_webhook_ingestion("event", payload, "rqi", "RQI-AUTO", ingest_event_payload, db, mtls_cn=mtls_cn)


@router.post("/health", status_code=200)
def receive_health_data(
    payload: Union[List[HealthWebhookPayload], HealthWebhookPayload],
    db: Session = Depends(get_db),
    api_key: bool = Depends(verify_api_key),
    mtls_cn: Optional[str] = Depends(verify_client_cert)
):
    """
    Receive health status of sensors and gateway. Raises alerts if faulty, resolves alerts when healthy.
    Accepts the payload either as a bare object or wrapped in a JSON array.
    """
    return _handle_webhook_ingestion("health", payload, "rqi", "RQI-AUTO", ingest_health_payload, db, mtls_cn=mtls_cn)

@router.post("/discovery", status_code=200)
def receive_discovery(
    payload: Union[List[DiscoveryWebhookPayload], DiscoveryWebhookPayload],
    db: Session = Depends(get_db),
    api_key: bool = Depends(verify_api_key),
    mtls_cn: Optional[str] = Depends(verify_client_cert)
):
    """
    Receive gateway discovery on startup/reboot.
    Accepts the payload either as a bare object or wrapped in a JSON array.
    """
    if isinstance(payload, list):
        if not payload:
            raise HTTPException(status_code=400, detail="Empty payload array")
        payload = payload[0]
    if not payload.rqi:
        payload.rqi = f"RQI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"

    logger.info(f"RQI: {payload.rqi} | GW: {payload.stngw_id} | Gateway discovery start.")
    with webhook_latency.labels('discovery').time():
        try:
            stngw_id = payload.stngw_id.upper().strip()
            gateway = _get_or_create_gateway_with_station(stngw_id, db, imei=payload.imei)
            _check_gateway_cert_binding(mtls_cn, gateway)

            db.commit()
            safe_create_task(websocket_manager.broadcast_dashboard_update("gateway_updated"))
            
            response_data = {
                "status": "success",
                "rqi": payload.rqi,
                "message": "Gateway registered successfully",
                "action": {
                    "time_sync": "pending",
                    "info_request": "pending",
                    "image_request": "pending"
                }
            }
            logger.info(f"RQI: {payload.rqi} | GW: {payload.stngw_id} | Gateway discovery complete.")
            webhook_requests.labels('discovery', 'success').inc()
            return response_data
        except HTTPException as e:
            webhook_requests.labels('discovery', 'error').inc()
            raise
        except Exception as e:
            db.rollback()
            logger.exception(f"RQI: {payload.rqi} | GW: {payload.stngw_id} | Gateway discovery failed: {e}")
            webhook_requests.labels('discovery', 'error').inc()
            raise HTTPException(status_code=500, detail="Internal server error during gateway discovery")

@router.post("/time_sync_confirm", status_code=200)
def receive_time_sync_confirm(
    payload: Union[List[TimeSyncWebhookPayload], TimeSyncWebhookPayload],
    api_key: bool = Depends(verify_api_key),
    mtls_cn: Optional[str] = Depends(verify_client_cert)
):
    """
    Receive time sync confirmation.
    Accepts the payload either as a bare object or wrapped in a JSON array.
    """
    if isinstance(payload, list):
        if not payload:
            raise HTTPException(status_code=400, detail="Empty payload array")
        payload = payload[0]
    if not payload.rqi:
        payload.rqi = f"RQI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"

    logger.info(f"RQI: {payload.rqi} | GW: {payload.stngw_id} | Time sync confirmation received.")
    with webhook_latency.labels('time_sync_confirm').time():
        webhook_requests.labels('time_sync_confirm', 'success').inc()
        return {
            "status": "success",
            "rqi": payload.rqi,
            "message": "Time sync confirmed"
        }

@router.post("/config_confirm", status_code=200)
def receive_config_confirm(
    payload: Union[List[ConfigWebhookPayload], ConfigWebhookPayload],
    api_key: bool = Depends(verify_api_key),
    mtls_cn: Optional[str] = Depends(verify_client_cert)
):
    """
    Receive configuration confirmation.
    Accepts the payload either as a bare object or wrapped in a JSON array.
    """
    if isinstance(payload, list):
        if not payload:
            raise HTTPException(status_code=400, detail="Empty payload array")
        payload = payload[0]
    if not payload.rqi:
        payload.rqi = f"RQI-AUTO-{int(datetime.now(timezone.utc).timestamp())}"

    logger.info(f"RQI: {payload.rqi} | GW: {payload.stngw_id} | Config confirmation received. Items count={len(payload.config)}")
    with webhook_latency.labels('config_confirm').time():
        webhook_requests.labels('config_confirm', 'success').inc()
        return {
            "status": "success",
            "rqi": payload.rqi,
            "message": "Configuration confirmed",
            "config_items": len(payload.config)
        }

@router.post("/information", status_code=200)
def receive_information(
    payload: Union[List[InformationWebhookPayload], InformationWebhookPayload],
    db: Session = Depends(get_db),
    api_key: bool = Depends(verify_api_key),
    mtls_cn: Optional[str] = Depends(verify_client_cert)
):
    """
    Receive asset Information data (Annexure B §5.6). Upserts Asset rows and
    maps each para_id to its asset + monitoring location (prloc), the same
    data the "Configure Slave" admin flow would otherwise set by hand.
    Accepts the payload either as a bare object or wrapped in a JSON array.
    """
    return _handle_webhook_ingestion("information", payload, "resi", "RESI-AUTO", ingest_information_payload, db, mtls_cn=mtls_cn)


@router.post("/image", status_code=200)
def receive_image(
    payload: Union[List[ImageWebhookPayload], ImageWebhookPayload],
    db: Session = Depends(get_db),
    api_key: bool = Depends(verify_api_key),
    mtls_cn: Optional[str] = Depends(verify_client_cert)
):
    """
    Receive Image data (Annexure B §5.8) — a full snapshot of every
    parameter's last known value at one instant. Stored the same way as a
    fixed-interval reading (dedup + auto-register unmapped para_id).
    Accepts the payload either as a bare object or wrapped in a JSON array.
    """
    return _handle_webhook_ingestion("image", payload, "resi", "RESI-AUTO", ingest_image_payload, db, mtls_cn=mtls_cn)
