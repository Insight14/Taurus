"""WebSocket telemetry broadcaster with bounded per-client queues and drop-oldest."""

from __future__ import annotations

import asyncio
from contextlib import suppress

from fastapi import APIRouter, Response, WebSocket, WebSocketDisconnect
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from app.core.telemetry import TELEMETRY_CHANNEL, WS_DROPPED_TOTAL

ws_router = APIRouter()


class TelemetryBroadcaster:
    """Subscribes to Redis Pub/Sub and broadcasts to WebSocket clients without blocking."""

    def __init__(self, redis_url: str, client_queue_size: int = 128) -> None:
        self._redis_url = redis_url
        self._client_queue_size = client_queue_size
        self._clients: set[asyncio.Queue[str]] = set()
        self._stop_event = asyncio.Event()
        self._listener_task: asyncio.Task[None] | None = None
        self.dropped_messages = 0

    def start(self) -> None:
        self._stop_event.clear()
        if self._listener_task is None:
            self._listener_task = asyncio.create_task(self._pubsub_loop())

    async def stop(self) -> None:
        self._stop_event.set()
        if self._listener_task is not None:
            self._listener_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._listener_task
            self._listener_task = None
        self._clients.clear()

    @property
    def is_stopping(self) -> bool:
        return self._stop_event.is_set()

    def register(self) -> asyncio.Queue[str]:
        q: asyncio.Queue[str] = asyncio.Queue(maxsize=self._client_queue_size)
        self._clients.add(q)
        return q

    def unregister(self, q: asyncio.Queue[str]) -> None:
        self._clients.discard(q)

    def fanout(self, message: str) -> None:
        """Deliver message to every connected client queue, dropping oldest if full."""
        for q in list(self._clients):
            if q.full():
                with suppress(asyncio.QueueEmpty):
                    q.get_nowait()
                    self.dropped_messages += 1
                    WS_DROPPED_TOTAL.inc()
            with suppress(asyncio.QueueFull):
                q.put_nowait(message)

    async def _pubsub_loop(self) -> None:
        while not self._stop_event.is_set():
            # Dedicated connection without short socket_timeout so idle pubsub does not time out.
            sub_redis = Redis.from_url(
                self._redis_url, decode_responses=True, socket_timeout=None
            )
            pubsub = sub_redis.pubsub()
            try:
                await pubsub.subscribe(TELEMETRY_CHANNEL)
                while not self._stop_event.is_set():
                    msg = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=0.5
                    )
                    if msg and msg.get("type") == "message":
                        data = msg.get("data")
                        if isinstance(data, bytes):
                            data = data.decode("utf-8", errors="replace")
                        if isinstance(data, str):
                            self.fanout(data)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.25)
            finally:
                with suppress(Exception):
                    await pubsub.unsubscribe(TELEMETRY_CHANNEL)
                with suppress(Exception):
                    await pubsub.aclose()
                with suppress(Exception):
                    await sub_redis.aclose()


@ws_router.websocket("/ws/telemetry")
async def telemetry_ws(websocket: WebSocket) -> None:
    await websocket.accept()
    broadcaster: TelemetryBroadcaster = websocket.app.state.broadcaster
    queue = broadcaster.register()

    async def _watch_disconnect() -> None:
        with suppress(WebSocketDisconnect, Exception):
            while True:
                await websocket.receive()

    recv_task = asyncio.create_task(_watch_disconnect())
    try:
        while not broadcaster.is_stopping and not recv_task.done():
            get_task = asyncio.create_task(queue.get())
            done, _ = await asyncio.wait(
                {get_task, recv_task},
                timeout=0.5,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if recv_task in done:
                get_task.cancel()
                with suppress(asyncio.CancelledError):
                    await get_task
                break
            if get_task in done:
                payload = get_task.result()
                await websocket.send_text(payload)
            else:
                get_task.cancel()
                with suppress(asyncio.CancelledError):
                    await get_task
    except (WebSocketDisconnect, asyncio.CancelledError):
        pass
    finally:
        recv_task.cancel()
        with suppress(asyncio.CancelledError):
            await recv_task
        broadcaster.unregister(queue)


@ws_router.get("/metrics")
async def prometheus_metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
