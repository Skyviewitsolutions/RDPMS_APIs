"""MQTT ingestion: subscribes to the broker and passes each message to the same
handlers as the /webhook/* endpoints. Topic layout comes from MQTT_TOPIC_TEMPLATE
and MQTT_KIND_NAMES. See deployment/mqtt.md."""
import asyncio
import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple, Union

import aiomqtt
from fastapi import HTTPException
from prometheus_client import Counter
from pydantic import TypeAdapter, ValidationError
from starlette.concurrency import run_in_threadpool

from app.database import SessionLocal, settings
from app.routers import webhook as wh
from app.services.queue_service import queue_service

logger = logging.getLogger("mqtt")

_QUEUED_KINDS = {"fixed", "event", "health", "information", "image"}

mqtt_messages = Counter(
    "mqtt_messages_total",
    "MQTT messages received by the ingestion subscriber",
    ["kind", "status"],
)

_STNGW_RE = re.compile(r"^[0-9A-Fa-f]{8}$")


@dataclass(frozen=True)
class _Route:
    model: type
    handler: Callable[..., Any]
    needs_db: bool = True


# kind -> (payload model, existing webhook endpoint function)
_ROUTES: Dict[str, _Route] = {
    "fixed": _Route(wh.FixedParameterWebhookPayload, wh.receive_fixed_parameters),
    "event": _Route(wh.EventParameterWebhookPayload, wh.receive_event_parameters),
    "health": _Route(wh.HealthWebhookPayload, wh.receive_health_data),
    "discovery": _Route(wh.DiscoveryWebhookPayload, wh.receive_discovery),
    "information": _Route(wh.InformationWebhookPayload, wh.receive_information),
    "image": _Route(wh.ImageWebhookPayload, wh.receive_image),
    "time_sync_confirm": _Route(wh.TimeSyncWebhookPayload, wh.receive_time_sync_confirm, needs_db=False),
    "config_confirm": _Route(wh.ConfigWebhookPayload, wh.receive_config_confirm, needs_db=False),
}

# Same "bare object or one-element array" tolerance as the HTTP endpoints.
_ADAPTERS: Dict[str, TypeAdapter] = {
    kind: TypeAdapter(Union[List[r.model], r.model]) for kind, r in _ROUTES.items()
}


def _invoke_sync(route: _Route, payload: Any) -> Any:
    """Runs in a worker thread (the endpoint functions are blocking/sync)."""
    if not route.needs_db:
        return route.handler(payload=payload, api_key=True, mtls_cn=None)
    db = SessionLocal()
    try:
        return route.handler(payload=payload, db=db, api_key=True, mtls_cn=None)
    finally:
        db.close()


# ------------------------------------------------------------ topic layout

KINDS = tuple(_ROUTES)
DEFAULT_TOPIC_TEMPLATE = "rdpms/{stngw_id}/{kind}"
_PLACEHOLDER_RE = re.compile(r"(\{stngw_id\}|\{kind\})")
_STNGW_PATTERN = "([0-9A-Fa-f]{8})"


def _bad_topic_text(text: str) -> bool:
    return (
        not text
        or any(c in text for c in "+#\x00 ")
        or text.startswith("/")
        or text.endswith("/")
        or "//" in text
    )


def validate_topic_config(
    template: str,
    kind_names: Optional[Mapping[str, str]] = None,
    static_topics: Optional[Mapping[str, str]] = None,
) -> List[str]:
    """Return a list of problems with the topic settings (empty = valid)."""
    errors: List[str] = []
    kind_names = kind_names or {}
    static_topics = static_topics or {}

    for placeholder in ("{stngw_id}", "{kind}"):
        if template.count(placeholder) != 1:
            errors.append(f"MQTT_TOPIC_TEMPLATE must contain {placeholder} exactly once")
    literal = _PLACEHOLDER_RE.sub("x", template)
    if "{" in literal or "}" in literal:
        errors.append("MQTT_TOPIC_TEMPLATE may only use the placeholders {stngw_id} and {kind}")
    elif _bad_topic_text(literal):
        errors.append(
            "MQTT_TOPIC_TEMPLATE must not be empty, contain '+', '#' or spaces, "
            "start/end with '/', or contain '//'"
        )
    elif literal.startswith("$"):
        errors.append("MQTT_TOPIC_TEMPLATE must not start with '$' (reserved by the broker)")

    for kind, name in kind_names.items():
        if kind not in _ROUTES:
            errors.append(f"MQTT_KIND_NAMES has unknown kind {kind!r}; valid kinds: {', '.join(KINDS)}")
        elif _bad_topic_text(name):
            errors.append(f"MQTT_KIND_NAMES[{kind!r}]={name!r} is not a valid topic segment")

    effective = {k: (kind_names.get(k) or k) for k in KINDS}
    if len(set(effective.values())) != len(effective):
        errors.append("MQTT_KIND_NAMES: two kinds resolve to the same topic name")

    for raw_topic, kind in static_topics.items():
        t = (raw_topic or "").strip()
        if _bad_topic_text(t) or "{" in t or "}" in t or t.startswith("$"):
            errors.append(f"MQTT_STATIC_TOPICS key {raw_topic!r} is not a valid concrete MQTT topic")
        if kind not in _ROUTES:
            errors.append(f"MQTT_STATIC_TOPICS[{raw_topic!r}]={kind!r} is unknown; valid kinds: {', '.join(KINDS)}")
    return errors


@dataclass(frozen=True)
class TopicRoute:
    kind: str
    subscription: str      # broker topic filter, "+" in place of the gateway id
    pattern: "re.Pattern"  # matches a concrete topic and captures the gateway id


@lru_cache(maxsize=16)
def _compile_routes(template: str, names: Tuple[Tuple[str, str], ...]) -> Tuple[TopicRoute, ...]:
    name_for = dict(names)
    routes = []
    for kind in KINDS:
        name = name_for.get(kind) or kind
        regex = "".join(
            _STNGW_PATTERN if part == "{stngw_id}" else re.escape(name) if part == "{kind}" else re.escape(part)
            for part in _PLACEHOLDER_RE.split(template)
            if part != ""
        )
        routes.append(
            TopicRoute(
                kind=kind,
                subscription=template.replace("{stngw_id}", "+").replace("{kind}", name),
                pattern=re.compile(f"^{regex}$"),
            )
        )
    return tuple(routes)


def topic_routes(template: Optional[str] = None, kind_names: Optional[Mapping[str, str]] = None) -> Tuple[TopicRoute, ...]:
    template = settings.MQTT_TOPIC_TEMPLATE if template is None else template
    kind_names = settings.MQTT_KIND_NAMES if kind_names is None else kind_names
    return _compile_routes(template, tuple(sorted(kind_names.items())))


def parse_topic(
    topic: str,
    template: Optional[str] = None,
    kind_names: Optional[Mapping[str, str]] = None,
    static_topics: Optional[Mapping[str, str]] = None,
) -> Optional[tuple]:
    """Return (stngw_id_or_None, kind) for an ingestion topic, or None if it isn't one."""
    for route in topic_routes(template, kind_names):
        m = route.pattern.match(topic)
        if m:
            return m.group(1).upper(), route.kind
    resolved_static = settings.MQTT_STATIC_TOPICS if static_topics is None else static_topics
    kind = resolved_static.get(topic)
    if kind in _ROUTES:
        return None, kind
    return None


# ----------------------------------------------------------------- status

_MAX_TRACKED_GATEWAYS = 5000


def _iso(dt: Optional[datetime]) -> Optional[str]:
    return dt.isoformat().replace("+00:00", "Z") if dt else None


class MqttStats:
    """In-memory counters for the admin status view. Reset on restart."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.since = datetime.now(timezone.utc)
        self.last_message_at: Optional[datetime] = None
        self.by_kind: Dict[str, Dict[str, Any]] = {}
        self.gateways: Dict[str, Dict[str, Any]] = {}
        self.untracked_gateways = 0
        self.unknown_topic_messages = 0

    def record(self, kind: str, status: str, stngw_id: Optional[str] = None) -> None:
        now = datetime.now(timezone.utc)
        self.last_message_at = now
        entry = self.by_kind.setdefault(kind, {"by_status": {}, "last_received_at": None, "last_ok_at": None})
        entry["by_status"][status] = entry["by_status"].get(status, 0) + 1
        entry["last_received_at"] = now
        if status == "ok":
            entry["last_ok_at"] = now
            if stngw_id:
                gw = self.gateways.get(stngw_id)
                if gw is None and len(self.gateways) < _MAX_TRACKED_GATEWAYS:
                    gw = self.gateways[stngw_id] = {"messages": 0, "last_seen": now}
                if gw is not None:
                    gw["messages"] += 1
                    gw["last_seen"] = now
                else:
                    self.untracked_gateways += 1


stats = MqttStats()


async def process_message(topic: str, raw: bytes) -> str:
    """Validate and ingest one MQTT message and return a status string. Never raises."""
    parsed = parse_topic(topic)
    if parsed is None:
        logger.warning(f"Ignoring message on unexpected topic {topic!r}")
        mqtt_messages.labels("unknown", "bad_topic").inc()
        stats.last_message_at = datetime.now(timezone.utc)
        stats.unknown_topic_messages += 1
        return "bad_topic"
    topic_gw, kind = parsed
    effective_gw: Optional[str] = topic_gw

    def done(status: str) -> str:
        mqtt_messages.labels(kind, status).inc()
        stats.record(kind, status, effective_gw)
        return status

    if len(raw) > settings.MQTT_MAX_PAYLOAD_BYTES:
        logger.warning(f"GW: {topic_gw or 'static'} | {kind}: payload of {len(raw)} bytes exceeds limit, dropped")
        return done("too_large")

    try:
        data = json.loads(raw)
    except (ValueError, UnicodeDecodeError) as exc:
        logger.warning(f"GW: {topic_gw or 'static'} | {kind}: invalid JSON, dropped ({exc})")
        return done("bad_json")

    try:
        payload = _ADAPTERS[kind].validate_python(data)
    except ValidationError as exc:
        logger.warning(f"GW: {topic_gw or 'static'} | {kind}: payload failed validation, dropped: {exc.errors(include_url=False)}")
        return done("invalid")

    if isinstance(payload, list) and not payload:
        logger.warning(f"GW: {topic_gw or 'static'} | {kind}: empty payload array, dropped")
        return done("invalid")
    first = payload[0] if isinstance(payload, list) else payload
    effective_gw = first.stngw_id.upper()
    if topic_gw is not None and effective_gw != topic_gw:
        logger.warning(
            f"GW: {topic_gw} | {kind}: payload stngw_id {first.stngw_id!r} does not match topic, dropped"
        )
        return done("id_mismatch")

    try:
        if settings.QUEUE_ENABLED and kind in _QUEUED_KINDS:
            req_id = getattr(first, "rqi", None) or getattr(first, "resi", None)
            await queue_service.enqueue_ingestion(
                kind=kind,
                payload_dict=first.model_dump(),
                stngw_id=effective_gw,
                source="mqtt",
                rqi=req_id,
            )
            return done("ok")

        result = await run_in_threadpool(_invoke_sync, _ROUTES[kind], payload)
        if isinstance(result, dict) and result.get("status") == "failed":
            logger.warning(f"GW: {effective_gw} | {kind}: handler returned failed: {result.get('errors')}")
            return done("error")
        return done("ok")
    except HTTPException as exc:
        # e.g. 400 "station gateway ID is not mapped to any registered station"
        logger.warning(f"GW: {effective_gw} | {kind}: rejected ({exc.status_code}): {exc.detail}")
        return done("rejected")
    except Exception:
        logger.exception(f"GW: {effective_gw} | {kind}: unexpected error while ingesting")
        return done("error")


class MqttIngestService:
    def __init__(self) -> None:
        self._task: Optional[asyncio.Task] = None
        self._status_task: Optional[asyncio.Task] = None
        self.connected = False
        self.connected_since: Optional[datetime] = None
        self.last_error: Optional[str] = None
        self.last_error_at: Optional[datetime] = None

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> None:
        if not settings.MQTT_ENABLED:
            logger.info("MQTT ingestion disabled (MQTT_ENABLED is not set)")
            return
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="mqtt-ingest")
        if settings.QUEUE_ENABLED and (self._status_task is None or self._status_task.done()):
            self._status_task = asyncio.create_task(self._status_publish_loop(), name="mqtt-status-pub")

    async def stop(self) -> None:
        for task in (self._status_task, self._task):
            if task is not None:
                task.cancel()
        for task in (self._status_task, self._task):
            if task is not None:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._task = None
        self._status_task = None
        self._set_connected(False)

    async def _status_publish_loop(self) -> None:
        while True:
            try:
                await queue_service.publish_mqtt_status(self.status())
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(5)

    # -- status (read-only, for the admin panel) ---------------------------
    def status(self) -> Dict[str, Any]:
        routes = topic_routes()
        kinds = {}
        static_by_kind: Dict[str, List[str]] = {}
        for s_topic, s_kind in (settings.MQTT_STATIC_TOPICS or {}).items():
            static_by_kind.setdefault(s_kind, []).append(s_topic)
        for r in routes:
            entry = stats.by_kind.get(r.kind, {})
            by_status = dict(entry.get("by_status", {}))
            kind_payload: Dict[str, Any] = {
                "topic": r.subscription,
                "received": sum(by_status.values()),
                "ok": by_status.get("ok", 0),
                "by_status": by_status,
                "last_received_at": _iso(entry.get("last_received_at")),
                "last_ok_at": _iso(entry.get("last_ok_at")),
            }
            if r.kind in static_by_kind:
                kind_payload["extra_topics"] = static_by_kind[r.kind]
            kinds[r.kind] = kind_payload
        gateways = sorted(stats.gateways.items(), key=lambda kv: kv[1]["last_seen"], reverse=True)
        return {
            "enabled": settings.MQTT_ENABLED,
            "connected": self.connected,
            "connected_since": _iso(self.connected_since),
            "broker": {
                "host": settings.MQTT_HOST,
                "port": settings.MQTT_PORT,
                "tls": settings.MQTT_TLS,
                "client_id": settings.MQTT_CLIENT_ID,
                "qos": settings.MQTT_QOS,
                "shared_group": settings.MQTT_SHARED_GROUP or None,
            },
            "topic_template": settings.MQTT_TOPIC_TEMPLATE,
            "last_error": self.last_error,
            "last_error_at": _iso(self.last_error_at),
            "stats_since": _iso(stats.since),
            "last_message_at": _iso(stats.last_message_at),
            "messages_on_unknown_topics": stats.unknown_topic_messages,
            "kinds": kinds,
            "gateway_count": len(stats.gateways) + stats.untracked_gateways,
            "gateways": [
                {"stngw_id": gw_id, "messages": v["messages"], "last_seen": _iso(v["last_seen"])}
                for gw_id, v in gateways[:200]
            ],
        }

    # -- internals ---------------------------------------------------------
    def _set_connected(self, value: bool) -> None:
        self.connected = value
        self.connected_since = datetime.now(timezone.utc) if value else None

    def _note_error(self, text: str) -> None:
        self.last_error = text
        self.last_error_at = datetime.now(timezone.utc)

    def _subscriptions(self) -> List[str]:
        group = settings.MQTT_SHARED_GROUP.strip()
        topics = [r.subscription for r in topic_routes()]
        for raw_topic in (settings.MQTT_STATIC_TOPICS or {}):
            clean_topic = raw_topic.strip()
            if clean_topic and clean_topic not in topics:
                topics.append(clean_topic)
        return [f"$share/{group}/{t}" if group else t for t in topics]

    def _client(self) -> aiomqtt.Client:
        tls_params = None
        if settings.MQTT_TLS:
            tls_params = aiomqtt.TLSParameters(
                ca_certs=settings.MQTT_TLS_CA_CERT,
                certfile=settings.MQTT_TLS_CLIENT_CERT,
                keyfile=settings.MQTT_TLS_CLIENT_KEY,
            )
        return aiomqtt.Client(
            hostname=settings.MQTT_HOST,
            port=settings.MQTT_PORT,
            username=settings.MQTT_USERNAME,
            password=settings.MQTT_PASSWORD,
            identifier=settings.MQTT_CLIENT_ID,
            # persistent session: the broker queues QoS 1 messages while we are down
            clean_session=False,
            keepalive=30,
            tls_params=tls_params,
        )

    async def _run(self) -> None:
        delay = 1
        while True:
            try:
                async with self._client() as client:
                    topics = self._subscriptions()
                    for topic in topics:
                        await client.subscribe(topic, qos=settings.MQTT_QOS)
                    self._set_connected(True)
                    delay = 1
                    logger.info(f"MQTT connected to {settings.MQTT_HOST}:{settings.MQTT_PORT}, subscribed to {topics}")
                    # sequential on purpose: keeps per-gateway ordering
                    async for message in client.messages:
                        payload = message.payload
                        raw = payload if isinstance(payload, (bytes, bytearray)) else str(payload or "").encode()
                        await process_message(str(message.topic), bytes(raw))
            except asyncio.CancelledError:
                raise
            except aiomqtt.MqttError as exc:
                self._note_error(str(exc))
                logger.warning(f"MQTT connection lost/unavailable: {exc}. Reconnecting in {delay}s")
            except Exception as exc:
                self._note_error(f"{type(exc).__name__}: {exc}")
                logger.exception(f"MQTT subscriber crashed. Restarting in {delay}s")
            finally:
                self._set_connected(False)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


mqtt_service = MqttIngestService()
