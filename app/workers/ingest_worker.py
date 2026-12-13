"""Standalone Redis Streams ingestion worker.

Run with:
    python -m app.workers.ingest_worker

Consumes sharded `rdpms:ingest:{shard}` streams with `XREADGROUP`, batches DB
writes via `ingestion_service.ingest_batch_items` (`INSERT ... ON CONFLICT DO
NOTHING` + immediate alert evaluation), publishes WebSocket updates via Redis
Pub/Sub, and routes permanently failing messages to `rdpms:ingest:dlq`.
"""

import asyncio
import json
import logging
import os
import signal
import socket
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import redis
from starlette.concurrency import run_in_threadpool

from app.database import SessionLocal, settings, validate_security_settings
from app.services.ingestion_service import ingest_batch_items
from app.services.mqtt_service import mqtt_service
from app.services.queue_service import (
    CONSUMER_GROUP,
    DLQ_STREAM,
    queue_batch_size,
    queue_dlq_total,
    queue_processed_total,
    queue_service,
    stream_key_for_shard,
)
from app.services.redis_service import redis_service

logger = logging.getLogger("ingest_worker")


async def ensure_consumer_group(client: Any, stream: str, group: str = CONSUMER_GROUP) -> None:
    try:
        await client.xgroup_create(name=stream, groupname=group, id="0", mkstream=True)
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _decode_stream_entry(
    msg_id: str, fields: Dict[str, Any]
) -> Tuple[Optional[str], Optional[Dict[str, Any]], int, Optional[str]]:
    kind = fields.get("kind")
    attempts_raw = fields.get("attempts", "0")
    try:
        attempts = int(attempts_raw)
    except (TypeError, ValueError):
        attempts = 0
    raw_payload = fields.get("payload")
    if not kind or not raw_payload:
        return kind, None, attempts, f"Missing kind or payload in stream entry {msg_id}"
    try:
        payload_dict = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
        if not isinstance(payload_dict, dict):
            return kind, None, attempts, "Decoded payload is not a JSON object"
        return kind, payload_dict, attempts, None
    except Exception as exc:
        return kind, None, attempts, f"Corrupt JSON payload in stream entry {msg_id}: {exc}"


async def _send_to_dlq(
    client: Any,
    source_stream: str,
    msg_id: str,
    fields: Dict[str, Any],
    reason: str,
) -> None:
    kind = str(fields.get("kind") or "unknown")
    dlq_fields = {
        **{str(k): str(v) for k, v in fields.items()},
        "source_stream": source_stream,
        "original_id": str(msg_id),
        "error": reason[:1000],
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    await client.xadd(
        DLQ_STREAM,
        dlq_fields,
        maxlen=settings.QUEUE_STREAM_MAXLEN,
        approximate=True,
    )
    queue_dlq_total.labels(kind=kind).inc()


async def process_stream_entries(
    client: Any,
    stream: str,
    entries: Sequence[Tuple[str, Dict[str, Any]]],
    session_factory: Callable[[], Any] = SessionLocal,
    group: str = CONSUMER_GROUP,
) -> Dict[str, int]:
    """Process one drained batch of Redis Stream entries and ACK/retry/DLQ each message."""
    if not entries:
        return {"ok": 0, "retried": 0, "dlq": 0}

    queue_batch_size.observe(len(entries))

    valid_items: List[Tuple[str, Dict[str, Any]]] = []
    valid_meta: List[Tuple[str, Dict[str, Any], int]] = []
    stats = {"ok": 0, "retried": 0, "dlq": 0}

    for msg_id, fields in entries:
        kind, payload_dict, attempts, decode_err = _decode_stream_entry(msg_id, fields)
        if decode_err or payload_dict is None or kind is None:
            await _send_to_dlq(client, stream, msg_id, fields, decode_err or "Invalid entry")
            await client.xack(stream, group, msg_id)
            stats["dlq"] += 1
            continue
        valid_items.append((kind, payload_dict))
        valid_meta.append((msg_id, fields, attempts))

    if not valid_items:
        return stats

    def _run_db_batch():
        db = session_factory()
        try:
            return ingest_batch_items(valid_items, db)
        finally:
            db.close()

    outcomes = await run_in_threadpool(_run_db_batch)

    ack_ids: List[str] = []
    for (msg_id, fields, attempts), (kind, _payload), (outcome, err_detail) in zip(
        valid_meta, valid_items, outcomes
    ):
        if outcome == "ok":
            ack_ids.append(msg_id)
            queue_processed_total.labels(kind=kind, status="ok").inc()
            stats["ok"] += 1
        elif outcome == "dlq" or (attempts + 1) >= max(1, settings.QUEUE_MAX_RETRIES + 1):
            reason = err_detail or "Permanent ingestion failure"
            await _send_to_dlq(client, stream, msg_id, fields, reason)
            ack_ids.append(msg_id)
            queue_processed_total.labels(kind=kind, status="dlq").inc()
            stats["dlq"] += 1
        else:
            retry_fields = {**{str(k): str(v) for k, v in fields.items()}, "attempts": str(attempts + 1)}
            if err_detail:
                retry_fields["last_error"] = err_detail[:500]
            await client.xadd(
                stream,
                retry_fields,
                maxlen=settings.QUEUE_STREAM_MAXLEN,
                approximate=True,
            )
            ack_ids.append(msg_id)
            queue_processed_total.labels(kind=kind, status="retried").inc()
            stats["retried"] += 1

    if ack_ids:
        await client.xack(stream, group, *ack_ids)

    return stats


class IngestWorker:
    """Async multi-shard Redis Streams consumer worker."""

    def __init__(self, shards: Optional[List[int]] = None) -> None:
        self.shards = shards if shards is not None else list(range(max(1, settings.QUEUE_SHARDS)))
        self.consumer_name = f"{socket.gethostname()}-{os.getpid()}"
        self.is_running = False
        self._tasks: List[asyncio.Task] = []
        self._processed_total = 0

    async def start(self) -> None:
        self.is_running = True
        client = await queue_service.get_async_client()
        for shard in self.shards:
            await ensure_consumer_group(client, stream_key_for_shard(shard), CONSUMER_GROUP)

        if settings.MQTT_ENABLED and settings.MQTT_RUN_IN_WORKER:
            mqtt_service.start()

        self._tasks = [
            asyncio.create_task(self._consume_shard(shard), name=f"ingest-shard-{shard}")
            for shard in self.shards
        ]
        self._tasks.append(asyncio.create_task(self._heartbeat_loop(), name="worker-heartbeat"))
        logger.info(
            f"IngestWorker started (consumer={self.consumer_name}, shards={self.shards}, "
            f"batch_size={settings.QUEUE_BATCH_SIZE}, flush_ms={settings.QUEUE_FLUSH_MS})"
        )

    async def stop(self) -> None:
        self.is_running = False
        if settings.MQTT_ENABLED and settings.MQTT_RUN_IN_WORKER:
            await mqtt_service.stop()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        await queue_service.close()
        redis_service.close()
        logger.info("IngestWorker stopped")

    async def _heartbeat_loop(self) -> None:
        while self.is_running:
            try:
                await queue_service.publish_worker_heartbeat({
                    "consumer": self.consumer_name,
                    "shards": self.shards,
                    "processed_total": self._processed_total,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                })
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(5)

    async def _reclaim_stale(self, client: Any, stream: str) -> None:
        try:
            res = await client.xautoclaim(
                name=stream,
                groupname=CONSUMER_GROUP,
                consumername=self.consumer_name,
                min_idle_time=30_000,
                start_id="0-0",
                count=settings.QUEUE_BATCH_SIZE,
            )
            # redis-py returns (next_start_id, entries, deleted_ids)
            entries = res[1] if isinstance(res, (list, tuple)) and len(res) >= 2 else []
            if entries:
                summary = await process_stream_entries(client, stream, entries)
                self._processed_total += summary["ok"]
        except Exception:
            logger.debug(f"XAUTOCLAIM skipped on {stream}", exc_info=True)

    async def _consume_shard(self, shard: int) -> None:
        stream = stream_key_for_shard(shard)
        client = await queue_service.get_async_client()
        await self._reclaim_stale(client, stream)
        cycle = 0

        while self.is_running:
            try:
                cycle += 1
                if cycle % 150 == 0:
                    await self._reclaim_stale(client, stream)

                resp = await client.xreadgroup(
                    groupname=CONSUMER_GROUP,
                    consumername=self.consumer_name,
                    streams={stream: ">"},
                    count=settings.QUEUE_BATCH_SIZE,
                    block=settings.QUEUE_FLUSH_MS,
                )
                if not resp:
                    continue
                for _stream_name, entries in resp:
                    if entries:
                        summary = await process_stream_entries(client, stream, entries)
                        self._processed_total += summary["ok"]
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception(f"Error consuming {stream}: {exc}")
                await asyncio.sleep(1)


async def run_worker() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    validate_security_settings()

    worker = IngestWorker()
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    await worker.start()
    try:
        await stop_event.wait()
    finally:
        await worker.stop()


if __name__ == "__main__":
    asyncio.run(run_worker())
