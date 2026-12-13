import asyncio
import json
from typing import Dict, Set, Optional, List, Any
from datetime import datetime, timedelta
from fastapi import WebSocket, WebSocketDisconnect
import logging
from dataclasses import dataclass

logger = logging.getLogger("websocket_manager")

@dataclass
class ConnectionMetadata:
    connection_id: str
    station_code: str
    websocket: WebSocket
    connected_at: datetime
    last_ping: datetime
    last_pong: datetime
    subscriptions: Dict[str, Any]
    is_alive: bool = True

class ConnectionManager:
    """
    WebSocket connection manager for real-time updates.
    Supports multiple clients per station and subscription filtering.
    """
    
    def __init__(self):
        # station_code -> set of WebSocket connections
        self.station_connections: Dict[str, Set[WebSocket]] = {}
        # connection_id -> ConnectionMetadata
        self.connection_metadata: Dict[str, ConnectionMetadata] = {}
        self.connection_counter = 0
        self.heartbeat_interval = 30  # seconds
        self.heartbeat_timeout = 60  # seconds
        self._pubsub_task: Optional[asyncio.Task] = None
    
    async def connect(self, websocket: WebSocket, station_code: str, client_info: Dict[str, Any] = None):
        """Accept a new WebSocket connection and register it"""
        await websocket.accept()
        
        # Generate unique connection ID
        self.connection_counter += 1
        connection_id = f"conn_{self.connection_counter}"
        
        # Store connection
        if station_code not in self.station_connections:
            self.station_connections[station_code] = set()
        self.station_connections[station_code].add(websocket)
        
        # Store metadata with heartbeat tracking
        now = datetime.now()
        self.connection_metadata[connection_id] = ConnectionMetadata(
            connection_id=connection_id,
            station_code=station_code,
            websocket=websocket,
            connected_at=now,
            last_ping=now,
            last_pong=now,
            subscriptions=client_info or {}
        )
        
        # Start heartbeat for this connection
        asyncio.create_task(self._heartbeat_loop(connection_id))
        
        logger.info(f"WebSocket connected: {connection_id} for station {station_code}")
        return connection_id
    
    async def _heartbeat_loop(self, connection_id: str):
        """Send periodic pings to keep connection alive"""
        while True:
            try:
                await asyncio.sleep(self.heartbeat_interval)
                
                if connection_id not in self.connection_metadata:
                    break
                
                metadata = self.connection_metadata[connection_id]
                
                # Check if connection is stale
                now = datetime.now()
                time_since_pong = (now - metadata.last_pong).total_seconds()
                
                if time_since_pong > self.heartbeat_timeout:
                    logger.warning(f"Connection {connection_id} timed out (no pong for {time_since_pong}s)")
                    await self._close_connection(connection_id)
                    break
                
                # Send ping
                await metadata.websocket.send_text(json.dumps({
                    "type": "ping",
                    "timestamp": now.isoformat()
                }))
                metadata.last_ping = now
                
            except Exception as e:
                logger.error(f"Error in heartbeat loop for {connection_id}: {e}")
                await self._close_connection(connection_id)
                break
    
    async def _close_connection(self, connection_id: str):
        """Close a connection and clean up"""
        if connection_id not in self.connection_metadata:
            return
        
        metadata = self.connection_metadata[connection_id]
        
        # Remove from station connections
        if metadata.station_code in self.station_connections:
            if metadata.websocket in self.station_connections[metadata.station_code]:
                self.station_connections[metadata.station_code].remove(metadata.websocket)
            if not self.station_connections[metadata.station_code]:
                del self.station_connections[metadata.station_code]
        
        # Close websocket
        try:
            await metadata.websocket.close()
        except Exception:
            pass
        
        # Remove metadata
        del self.connection_metadata[connection_id]
        logger.info(f"Closed connection {connection_id}")
        
    def handle_pong(self, connection_id: str):
        """Handle pong response from client"""
        if connection_id in self.connection_metadata:
            self.connection_metadata[connection_id].last_pong = datetime.now()
    
    def disconnect(self, websocket: WebSocket):
        """Remove a disconnected WebSocket"""
        for conn_id, meta in list(self.connection_metadata.items()):
            if meta.websocket == websocket:
                asyncio.create_task(self._close_connection(conn_id))
                break
    
    async def _local_broadcast_to_station(
        self,
        station_code: str,
        message: Dict[str, Any],
        exclude: Optional[WebSocket] = None,
    ):
        """Send a message to WebSocket clients connected to this process for `station_code`."""
        if station_code not in self.station_connections:
            return

        message_str = json.dumps(message)
        disconnected = []

        for connection in self.station_connections[station_code]:
            if connection == exclude:
                continue

            try:
                await connection.send_text(message_str)
            except Exception as e:
                logger.error(f"Error sending to WebSocket: {e}")
                disconnected.append(connection)

        for conn in disconnected:
            self.disconnect(conn)

    async def broadcast_to_station(
        self,
        station_code: str,
        message: Dict[str, Any],
        exclude: Optional[WebSocket] = None
    ):
        """Broadcast a message locally or across processes via Redis Pub/Sub when QUEUE_ENABLED=true."""
        from app.database import settings

        if settings.QUEUE_ENABLED and exclude is None:
            from app.services.queue_service import queue_service

            published = await queue_service.publish_realtime_event({
                "station_code": station_code,
                "message": message,
            })
            if published:
                return

        await self._local_broadcast_to_station(station_code, message, exclude=exclude)

    def start_pubsub_listener(self) -> None:
        """Listen on Redis Pub/Sub and forward worker-emitted events to local WebSocket clients."""
        from app.database import settings

        if not settings.QUEUE_ENABLED:
            return
        if self._pubsub_task is None or self._pubsub_task.done():
            self._pubsub_task = asyncio.create_task(self._pubsub_loop(), name="ws-pubsub-relay")

    async def stop_pubsub_listener(self) -> None:
        if self._pubsub_task is None:
            return
        self._pubsub_task.cancel()
        try:
            await self._pubsub_task
        except asyncio.CancelledError:
            pass
        self._pubsub_task = None

    async def _pubsub_loop(self) -> None:
        from app.services.queue_service import WS_CHANNEL, queue_service

        delay = 1
        while True:
            pubsub = None
            try:
                client = await queue_service.get_async_client()
                pubsub = client.pubsub()
                await pubsub.subscribe(WS_CHANNEL)
                delay = 1
                logger.info(f"WebSocket Pub/Sub relay subscribed to {WS_CHANNEL}")
                async for item in pubsub.listen():
                    if item.get("type") != "message":
                        continue
                    try:
                        payload = json.loads(item["data"])
                        station_code = payload.get("station_code")
                        message = payload.get("message")
                        if station_code and isinstance(message, dict):
                            await self._local_broadcast_to_station(station_code, message)
                    except Exception:
                        logger.debug("Invalid WebSocket Pub/Sub payload ignored", exc_info=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"WebSocket Pub/Sub relay error: {exc}. Reconnecting in {delay}s")
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
            finally:
                if pubsub is not None:
                    try:
                        await pubsub.unsubscribe(WS_CHANNEL)
                        await pubsub.aclose()
                    except Exception:
                        pass
    
    async def send_to_connection(self, websocket: WebSocket, message: Dict[str, Any]):
        """Send a message to a specific connection"""
        try:
            await websocket.send_text(json.dumps(message))
            return True
        except Exception as e:
            logger.error(f"Error sending to connection: {e}")
            return False
    
    async def broadcast_parameter_update(
        self,
        stngw_id: str,
        station_code: str,
        para_id: str,
        value: float,
        timestamp: str,
        asset_number_code: Optional[str] = None
    ):
        """Broadcast a parameter update to all clients"""
        message = {
            "type": "telemetry_update",
            "data": {
                "stngw_id": stngw_id,
                "station_code": station_code,
                "para_id": para_id,
                "value": value,
                "timestamp": timestamp,
                "asset_number_code": asset_number_code
            }
        }
        await self.broadcast_to_station(station_code, message)
    
    async def broadcast_alert(
        self,
        alert: Dict[str, Any],
        station_code: str
    ):
        """Broadcast a new alert to all clients"""
        message = {
            "type": "new_alert",
            "data": alert
        }
        await self.broadcast_to_station(station_code, message)
    
    async def broadcast_health_update(
        self,
        station_code: str,
        device_type: str,
        device_id: str,
        status: str,
        timestamp: str
    ):
        """Broadcast a health status update"""
        message = {
            "type": "health_update",
            "data": {
                "device_type": device_type,
                "device_id": device_id,
                "status": status,
                "timestamp": timestamp
            }
        }
        await self.broadcast_to_station(station_code, message)
        
    async def broadcast_dashboard_update(self, reason: str):
        """Notify main-dashboard clients that the overview data changed."""
        await self.broadcast_to_station("__dashboard__", {
            "type": "dashboard_update",
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "reason": reason
        })

    async def broadcast_maintenance_mode(
        self,
        station_code: str,
        asset_number_code: str,
        action: str,  # "activated" or "cleared"
        from_time: Optional[str] = None,
        to_time: Optional[str] = None
    ):
        """Broadcast maintenance mode status change"""
        message = {
            "type": "maintenance_update",
            "data": {
                "asset_number_code": asset_number_code,
                "action": action,
                "from_time": from_time,
                "to_time": to_time
            }
        }
        await self.broadcast_to_station(station_code, message)
    
    def get_connection_count(self) -> int:
        """Get total active connections"""
        return sum(len(conns) for conns in self.station_connections.values())
    
    def get_station_connections(self, station_code: str) -> int:
        """Get connection count for a station"""
        return len(self.station_connections.get(station_code, set()))

# Singleton instance
websocket_manager = ConnectionManager()


def safe_notify_dashboard(reason: str):
    """
    Safely trigger broadcast_dashboard_update from both sync and async FastAPI routes.
    """
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(websocket_manager.broadcast_dashboard_update(reason))
    except RuntimeError:
        try:
            import anyio

            async def await_coro():
                await websocket_manager.broadcast_dashboard_update(reason)

            anyio.from_thread.run(await_coro)
        except Exception as exc:
            logger.error(f"Dashboard notification failed: {exc}")
