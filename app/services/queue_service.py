"""Redis Streams ingestion queue, dead-letter queue, and WebSocket Pub/Sub relay."""

import json
import logging
import os
import zlib
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import redis
import redis.asyncio as aioredis
from prometheus_client import Counter, Histogram

from app.database import settings

logger = logging.getLogger("queue_service")

STREAM_PREFIX = "rdpms:ingest"
DLQ_STREAM = "rdpms:ingest:dlq"
CONSUMER_GROUP = "rdpms-workers"
WS_CHANNEL = "rdpms:ws:broadcast"
MQTT_STATUS_KEY = "rdpms:mqtt:status"
WORKER_HEARTBEAT_KEY = "rdpms:worker:heartbeat"

queue_enqueued_total = Counter(
    "queue_enqueued_total",
    "Total messages enqueued to Redis Streams",
    ["kind", "source"],
)
queue_processed_total = Counter(
    "queue_processed_total",
    "Total queued messages processed by ingest worker",
    ["kind", "status"],
)
queue_dlq_total = Counter(
    "queue_dlq_total",
    "Total messages moved to dead-letter queue",
    ["kind"],
)
queue_batch_size = Histogram(
    "queue_batch_size",
    "Batch size drained per ingest worker cycle",
    buckets=(1, 10, 50, 100, 250, 500, 1000),
)


def shard_for_gateway(stngw_id: str, shards: Optional[int] = None) -> int:
    """Deterministically map a gateway ID to a shard index for strict per-gateway ordering."""
    total_shards = max(1, shards or settings.QUEUE_SHARDS)
    normalized = (stngw_id or "").upper().strip().encode("utf-8")
    return zlib.crc32(normalized) % total_shards


def stream_key_for_shard(shard: int) -> str:
    return f"{STREAM_PREFIX}:{shard}"


def _build_redis_url() -> Optional[str]:
    if getattr(settings, "REDIS_URL", None):
        return settings.REDIS_URL
    host = os.getenv("REDIS_HOST") or getattr(settings, "REDIS_HOST", None)
    if not host:
        return None
    port = getattr(settings, "REDIS_PORT", 6379)
    db = getattr(settings, "REDIS_DB", 0)
    password = getattr(settings, "REDIS_PASSWORD", None)
    if password:
        return f"redis://:{password}@{host}:{port}/{db}"
    return f"redis://{host}:{port}/{db}"


def _build_fields(
    kind: str,
    payload_dict: Dict[str, Any],
    stngw_id: str,
    source: str,
    rqi: Optional[str] = None,
    attempts: int = 0,
) -> Dict[str, str]:
    return {
        "kind": kind,
        "stngw_id": (stngw_id or "").upper().strip(),
        "source": source,
        "rqi": rqi or payload_dict.get("rqi") or payload_dict.get("resi") or "",
        "enqueued_at": datetime.now(timezone.utc).isoformat(),
        "attempts": str(attempts),
        "payload": json.dumps(payload_dict, separators=(",", ":")),
    }


class QueueService:
    """Manages Redis Streams producers, Pub/Sub relay, and queue diagnostics."""

    def __init__(self) -> None:
        self._sync_client: Optional[redis.Redis] = None
        self._async_client: Optional[aioredis.Redis] = None

    def get_sync_client(self) -> redis.Redis:
        if self._sync_client is not None:
            return self._sync_client
        from app.services.redis_service import redis_service

        if redis_service.client is not None and not redis_service.is_fallback:
            self._sync_client = redis_service.client
            return self._sync_client

        url = _build_redis_url()
        if not url:
            raise RuntimeError("Redis is not configured (set REDIS_URL or REDIS_HOST)")
        self._sync_client = redis.Redis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=5,
        )
        return self._sync_client

    async def get_async_client(self) -> aioredis.Redis:
        if self._async_client is not None:
            return self._async_client
        url = _build_redis_url()
        if not url:
            raise RuntimeError("Redis is not configured (set REDIS_URL or REDIS_HOST)")
        self._async_client = aioredis.from_url(
            url,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=5,
        )
        return self._async_client

    async def close(self) -> None:
        if self._async_client is not None:
            try:
                await self._async_client.aclose()
            except Exception:
                logger.debug("Error closing async queue Redis client", exc_info=True)
            self._async_client = None
        self._sync_client = None

    def enqueue_ingestion_sync(
        self,
        kind: str,
        payload_dict: Dict[str, Any],
        stngw_id: str,
        source: str = "http",
        rqi: Optional[str] = None,
    ) -> str:
        """Synchronous enqueue for FastAPI sync route handlers."""
        client = self.get_sync_client()
        shard = shard_for_gateway(stngw_id)
        stream = stream_key_for_shard(shard)
        fields = _build_fields(kind, payload_dict, stngw_id, source, rqi=rqi)
        msg_id = client.xadd(
            stream,
            fields,
            maxlen=settings.QUEUE_STREAM_MAXLEN,
            approximate=True,
        )
        queue_enqueued_total.labels(kind=kind, source=source).inc()
        return msg_id

    async def enqueue_ingestion(
        self,
        kind: str,
        payload_dict: Dict[str, Any],
        stngw_id: str,
        source: str = "mqtt",
        rqi: Optional[str] = None,
    ) -> str:
        """Async enqueue for MQTT subscriber and async callers."""
        client = await self.get_async_client()
        shard = shard_for_gateway(stngw_id)
        stream = stream_key_for_shard(shard)
        fields = _build_fields(kind, payload_dict, stngw_id, source, rqi=rqi)
        msg_id = await client.xadd(
            stream,
            fields,
            maxlen=settings.QUEUE_STREAM_MAXLEN,
            approximate=True,
        )
        queue_enqueued_total.labels(kind=kind, source=source).inc()
        return msg_id

    def publish_realtime_event_sync(self, event: Dict[str, Any]) -> bool:
        """Publish a WebSocket broadcast payload to Redis Pub/Sub from sync code."""
        try:
            client = self.get_sync_client()
            client.publish(WS_CHANNEL, json.dumps(event))
            return True
        except Exception:
            logger.debug("Failed to publish sync realtime WS event", exc_info=True)
            return False

    async def publish_realtime_event(self, event: Dict[str, Any]) -> bool:
        """Publish a WebSocket broadcast payload to Redis Pub/Sub from async code."""
        try:
            client = await self.get_async_client()
            await client.publish(WS_CHANNEL, json.dumps(event))
            return True
        except Exception:
            logger.debug("Failed to publish async realtime WS event", exc_info=True)
            return False

    async def publish_mqtt_status(self, status_payload: Dict[str, Any], ttl_seconds: int = 30) -> None:
        """Persist MQTT subscriber status in Redis so any web worker can read /admin/mqtt/status."""
        try:
            client = await self.get_async_client()
            await client.setex(MQTT_STATUS_KEY, ttl_seconds, json.dumps(status_payload))
        except Exception:
            logger.debug("Failed to publish MQTT status snapshot to Redis", exc_info=True)

    def get_published_mqtt_status(self) -> Optional[Dict[str, Any]]:
        """Read MQTT subscriber status published by the worker process, if present."""
        try:
            client = self.get_sync_client()
            raw = client.get(MQTT_STATUS_KEY)
            return json.loads(raw) if raw else None
        except Exception:
            return None

    async def publish_worker_heartbeat(self, info: Dict[str, Any], ttl_seconds: int = 20) -> None:
        try:
            client = await self.get_async_client()
            await client.setex(WORKER_HEARTBEAT_KEY, ttl_seconds, json.dumps(info))
        except Exception:
            logger.debug("Failed to publish worker heartbeat", exc_info=True)

    def get_queue_status(self) -> Dict[str, Any]:
        """Inspect Redis Streams shard lengths, consumer group lag, DLQ depth, and worker heartbeat."""
        shards: List[Dict[str, Any]] = []
        total_depth = 0
        total_pending = 0
        dlq_depth = 0
        redis_connected = False
        heartbeat: Optional[Dict[str, Any]] = None
        error_msg: Optional[str] = None

        try:
            client = self.get_sync_client()
            client.ping()
            redis_connected = True

            for shard in range(max(1, settings.QUEUE_SHARDS)):
                key = stream_key_for_shard(shard)
                length = client.xlen(key)
                pending_count = 0
                try:
                    pending_info = client.xpending(key, CONSUMER_GROUP)
                    if isinstance(pending_info, dict):
                        pending_count = int(pending_info.get("pending", 0) or 0)
                except redis.ResponseError:
                    pending_count = 0
                total_depth += length
                total_pending += pending_count
                shards.append({
                    "shard": shard,
                    "stream": key,
                    "length": length,
                    "pending": pending_count,
                })

            dlq_depth = client.xlen(DLQ_STREAM)
            raw_hb = client.get(WORKER_HEARTBEAT_KEY)
            if raw_hb:
                heartbeat = json.loads(raw_hb)
        except Exception as exc:
            error_msg = str(exc)

        return {
            "enabled": settings.QUEUE_ENABLED,
            "http_webhooks_queued": settings.QUEUE_HTTP_WEBHOOKS,
            "redis_connected": redis_connected,
            "shards_configured": settings.QUEUE_SHARDS,
            "batch_size": settings.QUEUE_BATCH_SIZE,
            "flush_ms": settings.QUEUE_FLUSH_MS,
            "max_retries": settings.QUEUE_MAX_RETRIES,
            "total_stream_length": total_depth,
            "total_pending": total_pending,
            "dlq_stream": DLQ_STREAM,
            "dlq_length": dlq_depth,
            "worker": heartbeat,
            "worker_alive": heartbeat is not None,
            "shards": shards,
            "error": error_msg,
        }


queue_service = QueueService()
