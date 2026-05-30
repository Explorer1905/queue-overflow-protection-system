import asyncio
import time
import logging
from dataclasses import dataclass, field
from typing import Optional, Callable, Any
from enum import Enum

logger = logging.getLogger(__name__)


class QueueStatus(Enum):
    HEALTHY = "healthy"
    WARNING = "warning"       # 70–89% full
    CRITICAL = "critical"     # 90–99% full
    OVERFLOW = "overflow"     # 100% full


@dataclass
class QueuedTask:
    task_id: str
    session_id: str
    task_type: str            # "stt", "llm", "tts", "evaluation"
    payload: Any
    priority: int = 5         # 1 = highest, 10 = lowest
    enqueued_at: float = field(default_factory=time.time)
    timeout_seconds: float = 30.0

    def is_expired(self) -> bool:
        return (time.time() - self.enqueued_at) > self.timeout_seconds


class ProtectedQueue:
    """
    Async queue with overflow protection, priority support,
    burst detection, and health monitoring.
    """

    def __init__(
        self,
        max_size: int = 100,
        warning_threshold: float = 0.70,
        critical_threshold: float = 0.90,
        worker_count: int = 5,
    ):
        self.max_size = max_size
        self.warning_threshold = warning_threshold
        self.critical_threshold = critical_threshold
        self.worker_count = worker_count

        self._queue: asyncio.PriorityQueue = asyncio.PriorityQueue(maxsize=max_size)
        self._workers: list[asyncio.Task] = []
        self._running = False

        # Metrics
        self.total_enqueued = 0
        self.total_processed = 0
        self.total_dropped = 0
        self.total_expired = 0
        self._handler: Optional[Callable] = None

    # ──────────────────────────────────────────────
    # Status
    # ──────────────────────────────────────────────

    @property
    def current_size(self) -> int:
        return self._queue.qsize()

    @property
    def fill_ratio(self) -> float:
        return self.current_size / self.max_size

    @property
    def status(self) -> QueueStatus:
        ratio = self.fill_ratio
        if ratio >= 1.0:
            return QueueStatus.OVERFLOW
        if ratio >= self.critical_threshold:
            return QueueStatus.CRITICAL
        if ratio >= self.warning_threshold:
            return QueueStatus.WARNING
        return QueueStatus.HEALTHY

    def get_health(self) -> dict:
        return {
            "status": self.status.value,
            "current_size": self.current_size,
            "max_size": self.max_size,
            "fill_percent": round(self.fill_ratio * 100, 2),
            "total_enqueued": self.total_enqueued,
            "total_processed": self.total_processed,
            "total_dropped": self.total_dropped,
            "total_expired": self.total_expired,
            "workers_active": len(self._workers),
        }

    # ──────────────────────────────────────────────
    # Enqueue
    # ──────────────────────────────────────────────

    async def enqueue(self, task: QueuedTask) -> dict:
        """
        Try to add a task. Rejects immediately on overflow.
        Returns result dict with accepted/rejected status.
        """
        status = self.status

        # Hard overflow — reject immediately
        if status == QueueStatus.OVERFLOW:
            self.total_dropped += 1
            logger.warning(
                f"[OVERFLOW] Dropped task {task.task_id} — queue full "
                f"({self.current_size}/{self.max_size})"
            )
            return {
                "accepted": False,
                "reason": "queue_overflow",
                "queue_size": self.current_size,
                "retry_after_seconds": self._estimate_wait(),
            }

        # Log warnings but still accept
        if status == QueueStatus.CRITICAL:
            logger.error(
                f"[CRITICAL] Queue at {self.fill_ratio*100:.1f}% — "
                f"task {task.task_id} accepted but system under stress"
            )
        elif status == QueueStatus.WARNING:
            logger.warning(
                f"[WARNING] Queue at {self.fill_ratio*100:.1f}% — "
                f"task {task.task_id} accepted"
            )

        try:
            # PriorityQueue sorts by (priority, enqueued_at)
            await asyncio.wait_for(
                self._queue.put((task.priority, task.enqueued_at, task)),
                timeout=0.1,   # Never block caller
            )
            self.total_enqueued += 1
            logger.debug(f"[ENQUEUED] Task {task.task_id} | size={self.current_size}")
            return {
                "accepted": True,
                "queue_size": self.current_size,
                "estimated_wait_seconds": self._estimate_wait(),
            }
        except (asyncio.TimeoutError, asyncio.QueueFull):
            self.total_dropped += 1
            return {
                "accepted": False,
                "reason": "queue_full",
                "queue_size": self.current_size,
                "retry_after_seconds": self._estimate_wait(),
            }
        except Exception as e:
            logger.error(f"[ENQUEUE] Unexpected error for task {task.task_id}: {e}")
            self.total_dropped += 1
            return {
                "accepted": False,
                "reason": "enqueue_error",
                "queue_size": self.current_size,
                "retry_after_seconds": self._estimate_wait(),
            }

    def _estimate_wait(self) -> float:
        """Rough estimate: tasks-ahead / worker-count * avg processing time (1s assumed)."""
        if self.worker_count == 0:
            return float("inf")
        return round(self.current_size / self.worker_count, 2)

    # ──────────────────────────────────────────────
    # Workers
    # ──────────────────────────────────────────────

    def set_handler(self, handler: Callable):
        """Register the async function that processes each task."""
        self._handler = handler

    async def _worker(self, worker_id: int):
        logger.info(f"[WORKER-{worker_id}] Started")
        while self._running:
            try:
                priority, enqueued_at, task = await asyncio.wait_for(
                    self._queue.get(), timeout=1.0
                )

                # Drop expired tasks
                if task.is_expired():
                    self.total_expired += 1
                    self._queue.task_done()
                    logger.warning(
                        f"[WORKER-{worker_id}] Expired task {task.task_id} dropped"
                    )
                    continue

                if self._handler:
                    try:
                        await asyncio.wait_for(
                            self._handler(task),
                            timeout=task.timeout_seconds,
                        )
                        self.total_processed += 1
                    except asyncio.TimeoutError:
                        logger.error(
                            f"[WORKER-{worker_id}] Task {task.task_id} timed out during processing"
                        )
                    except Exception as e:
                        logger.error(
                            f"[WORKER-{worker_id}] Task {task.task_id} failed: {e}"
                        )

                self._queue.task_done()

            except asyncio.TimeoutError:
                continue  # No task available, loop again

        logger.info(f"[WORKER-{worker_id}] Stopped")

    async def start(self):
        self._running = True
        self._workers = [
            asyncio.create_task(self._worker(i))
            for i in range(self.worker_count)
        ]
        logger.info(f"[QUEUE] Started with {self.worker_count} workers, max_size={self.max_size}")

    async def stop(self):
        self._running = False
        await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()
        logger.info("[QUEUE] Stopped")