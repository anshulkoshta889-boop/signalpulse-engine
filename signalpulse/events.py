"""In-memory event bus (optional Redis Streams mirror) and signed outbound dispatcher."""

import json
import logging
import queue
import threading
import urllib.error
import urllib.request
from collections import deque
from typing import Any, Callable

from signalpulse.models import utcnow
from signalpulse.signing import canonical_json, sign_body
from signalpulse.storage import Storage

log = logging.getLogger("signalpulse.events")

APPROVED_SEND = "reply.approved_send"
REFERRAL_DISCOVERED = "referral.discovered"
MAX_DELIVERY_ATTEMPTS = 5


class Subscription:
    """A bounded, thread-safe mailbox for one telemetry consumer."""

    def __init__(self, maxsize: int = 1000):
        self._q: queue.Queue = queue.Queue(maxsize=maxsize)
        self.dropped = 0

    def put(self, message: dict[str, Any]) -> None:
        try:
            self._q.put_nowait(message)
        except queue.Full:
            self.dropped += 1

    def get_nowait(self) -> dict[str, Any] | None:
        try:
            return self._q.get_nowait()
        except queue.Empty:
            return None

    def get(self, timeout: float = 1.0) -> dict[str, Any] | None:
        try:
            return self._q.get(timeout=timeout)
        except queue.Empty:
            return None


class EventBus:
    """Fan-out bus. Local by default; mirrors to Redis Streams when ``redis_url`` is set and reachable."""

    def __init__(self, redis_url: str | None = None, stream: str = "signalpulse.events", history_size: int = 500):
        self._lock = threading.Lock()
        self._subs: list[Subscription] = []
        self._history: deque[dict[str, Any]] = deque(maxlen=history_size)
        self._seq = 0
        self.published = 0
        self.stream = stream
        self._redis: Any = None
        self.redis_status = "disabled"
        if redis_url:
            self._connect_redis(redis_url)

    def _connect_redis(self, url: str) -> None:
        try:
            import redis  # type: ignore

            client = redis.Redis.from_url(url, socket_connect_timeout=1.5, socket_timeout=1.5)
            client.ping()
            self._redis = client
            self.redis_status = "connected"
        except Exception as exc:  # optional dependency / unreachable server must never break the service
            log.warning("Redis Streams disabled (%s); using in-memory bus only", exc)
            self.redis_status = "unavailable"

    def subscribe(self, maxsize: int = 1000) -> Subscription:
        sub = Subscription(maxsize)
        with self._lock:
            self._subs.append(sub)
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        with self._lock:
            if sub in self._subs:
                self._subs.remove(sub)

    @property
    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subs)

    def publish(self, event_type: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._lock:
            self._seq += 1
            message = {
                "seq": self._seq,
                "type": event_type,
                "ts": utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "payload": payload or {},
            }
            self._history.append(message)
            self.published += 1
            subs = list(self._subs)
        for sub in subs:
            sub.put(message)
        if self._redis is not None:
            try:
                self._redis.xadd(self.stream, {"data": json.dumps(message, default=str)}, maxlen=10000, approximate=True)
            except Exception as exc:
                log.warning("Redis XADD failed (%s); disabling mirror", exc)
                self._redis = None
                self.redis_status = "unavailable"
        return message

    def history(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._history)[-limit:]

    def stats(self) -> dict[str, Any]:
        return {"published": self.published, "subscribers": self.subscriber_count, "redis": self.redis_status}


def urllib_post(url: str, headers: dict[str, str], body: bytes, timeout: float) -> int:
    """Default HTTP transport for webhook delivery; returns the HTTP status code."""
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - operator-configured URL
            return int(resp.status)
    except urllib.error.HTTPError as exc:
        return int(exc.code)


class OutboundDispatcher:
    """Queues signed events in the outbox and (optionally) delivers them over HTTP."""

    def __init__(
        self,
        storage: Storage,
        bus: EventBus,
        secret: str,
        deliver_enabled: bool = False,
        http_post: Callable[[str, dict[str, str], bytes, float], int] | None = None,
        timeout: float = 4.0,
    ):
        self.storage = storage
        self.bus = bus
        self.secret = secret
        self.deliver_enabled = deliver_enabled
        self.http_post = http_post or urllib_post
        self.timeout = timeout

    def emit(self, event_type: str, payload: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        """Persist + sign + publish. Re-emitting the same idempotency key is a no-op returning the first record."""
        body = canonical_json(payload)
        signature = sign_body(self.secret, body)
        row, created = self.storage.enqueue_outbound(event_type, payload, idempotency_key, signature)
        if created:
            self.bus.publish(event_type, {"outbox_id": row["outbox_id"], **payload})
        return {
            "event_type": event_type,
            "payload": json.loads(row["payload_json"]),
            "signature": row["signature"],
            "outbox_id": row["outbox_id"],
            "created": created,
            "delivery_status": row["status"],
        }

    def deliver(self, outbox_id: int, url: str) -> str:
        """Attempt delivery of one outbox row; returns the resulting status."""
        row = self.storage.get_outbound(outbox_id)
        if row is None:
            return "MISSING"
        if row["status"] == "DELIVERED":
            return "DELIVERED"
        payload = json.loads(row["payload_json"])
        body = canonical_json(payload)
        signature = sign_body(self.secret, body)
        headers = {
            "Content-Type": "application/json",
            "X-SignalPulse-Event": row["event_type"],
            "X-SignalPulse-Idempotency-Key": row["idempotency_key"],
            "X-SignalPulse-Signature": signature,
        }
        try:
            code = self.http_post(url, headers, body, self.timeout)
            if 200 <= code < 300:
                self.storage.mark_outbound(outbox_id, "DELIVERED", None, signature)
                self.bus.publish("outbound.delivered", {"outbox_id": outbox_id, "http_status": code})
                return "DELIVERED"
            error = f"HTTP {code}"
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
        status = "DEAD" if int(row["attempts"]) + 1 >= MAX_DELIVERY_ATTEMPTS else "FAILED"
        self.storage.mark_outbound(outbox_id, status, error, signature)
        self.bus.publish("outbound.failed", {"outbox_id": outbox_id, "error": error, "status": status})
        return status

    def deliver_pending(self, url: str, limit: int = 20) -> int:
        """Retry QUEUED/FAILED ``reply.approved_send`` rows; returns how many were delivered."""
        if not self.deliver_enabled:
            return 0
        delivered = 0
        for status in ("QUEUED", "FAILED"):
            for row in self.storage.list_outbound(APPROVED_SEND, status, limit):
                if self.deliver(row["outbox_id"], url) == "DELIVERED":
                    delivered += 1
        return delivered
