"""Supervised worker base class with exponential-backoff crash recovery."""

import logging
import threading
import time

from signalpulse.events import EventBus
from signalpulse.models import WorkerHeartbeat, utcnow
from signalpulse.storage import Storage

log = logging.getLogger("signalpulse.workers")


class BaseWorker:
    """Subclasses implement :meth:`run_once`; :meth:`step` wraps it with crash accounting."""

    name = "base"

    def __init__(
        self,
        storage: Storage,
        bus: EventBus | None = None,
        interval: float = 0.5,
        base_backoff: float = 1.0,
        max_backoff: float = 30.0,
    ):
        self.storage = storage
        self.bus = bus
        self.interval = interval
        self.base_backoff = base_backoff
        self.max_backoff = max_backoff
        self.processed_count = 0
        self.crash_count = 0
        self.restart_count = 0
        self.consecutive_failures = 0
        self.backoff_seconds = 0.0
        self.last_error: str | None = None
        self.status = "STOPPED"
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_hb_at = 0.0
        self._last_hb_status = ""

    # -- to be overridden -------------------------------------------------
    def run_once(self) -> int:
        raise NotImplementedError

    # -- supervision ------------------------------------------------------
    def compute_backoff(self, consecutive_failures: int) -> float:
        """base * 2^(n-1), capped: 1, 2, 4, 8 ... up to ``max_backoff``."""
        if consecutive_failures <= 0:
            return 0.0
        return float(min(self.max_backoff, self.base_backoff * (2 ** (consecutive_failures - 1))))

    def step(self) -> float:
        """One supervised iteration. Returns the number of seconds to wait before the next one."""
        try:
            done = self.run_once()
            self.processed_count += int(done or 0)
            self.consecutive_failures = 0
            self.backoff_seconds = 0.0
            self.status = "RUNNING"
            self.heartbeat()
            return self.interval
        except Exception as exc:
            self.crash_count += 1
            self.consecutive_failures += 1
            self.backoff_seconds = self.compute_backoff(self.consecutive_failures)
            self.last_error = f"{type(exc).__name__}: {exc}"
            self.status = "BACKOFF"
            log.exception("worker %s crashed (failure #%d); backing off %.1fs", self.name, self.consecutive_failures, self.backoff_seconds)
            self.heartbeat(force=True)
            if self.bus is not None:
                self.bus.publish("worker.crashed", {
                    "worker": self.name, "error": self.last_error, "backoff_seconds": self.backoff_seconds,
                })
            return self.backoff_seconds

    def heartbeat(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and self.status == self._last_hb_status and now - self._last_hb_at < 2.0:
            return
        self._last_hb_at, self._last_hb_status = now, self.status
        try:
            self.storage.upsert_heartbeat(self.snapshot())
        except Exception:  # health reporting must never kill a worker
            log.exception("heartbeat write failed for %s", self.name)

    def snapshot(self) -> WorkerHeartbeat:
        return WorkerHeartbeat(
            worker_name=self.name,
            status=self.status,
            last_heartbeat_utc=utcnow(),
            processed_count=self.processed_count,
            crash_count=self.crash_count,
            restart_count=self.restart_count,
            backoff_seconds=self.backoff_seconds,
            last_error=self.last_error,
        )

    # -- thread lifecycle -------------------------------------------------
    def _loop(self) -> None:
        while not self._stop.is_set():
            delay = self.step()
            self._stop.wait(delay)

    def start(self) -> None:
        if self.is_alive():
            return
        self._stop.clear()
        self.status = "STARTING"
        self.heartbeat(force=True)
        self._thread = threading.Thread(target=self._loop, name=f"signalpulse-{self.name}", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout)
        self.status = "STOPPED"
        self.heartbeat(force=True)

    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    @property
    def stopped(self) -> bool:
        return self._stop.is_set()
