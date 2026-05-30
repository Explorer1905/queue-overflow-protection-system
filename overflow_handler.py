import asyncio
import time
import logging
from enum import Enum
from typing import Callable, Optional

logger = logging.getLogger(__name__)


class OverflowStrategy(Enum):
    REJECT = "reject"               # Immediately reject new tasks
    SHED_LOW_PRIORITY = "shed"      # Drop low-priority tasks to make room
    PAUSE_INTAKE = "pause"          # Temporarily halt intake


class OverflowHandler:
    """
    Detects queue overflow conditions and applies
    configurable shedding / rejection strategies.
    """

    def __init__(
        self,
        strategy: OverflowStrategy = OverflowStrategy.SHED_LOW_PRIORITY,
        shed_priority_threshold: int = 7,   # Drop tasks with priority >= this
        pause_intake_seconds: float = 5.0,
        alert_callback: Optional[Callable] = None,
    ):
        self.strategy = strategy
        self.shed_priority_threshold = shed_priority_threshold
        self.pause_intake_seconds = pause_intake_seconds
        self.alert_callback = alert_callback

        self._intake_paused = False
        self._pause_until: float = 0.0
        self._overflow_count = 0
        self._last_overflow_time: Optional[float] = None

    @property
    def intake_paused(self) -> bool:
        if self._intake_paused and time.monotonic() > self._pause_until:
            self._intake_paused = False
            logger.info("[OVERFLOW] Intake pause lifted")
        return self._intake_paused

    async def handle_overflow(self, queue, incoming_task) -> dict:
        """
        Called when the queue is at or near capacity.
        Returns action taken.
        """
        self._overflow_count += 1
        self._last_overflow_time = time.monotonic()

        logger.error(
            f"[OVERFLOW] Overflow #{self._overflow_count} triggered. "
            f"Strategy: {self.strategy.value} | "
            f"Task: {incoming_task.task_id} | "
            f"Queue: {queue.current_size}/{queue.max_size}"
        )

        if self.alert_callback:
            try:
                await self.alert_callback({
                    "event": "queue_overflow",
                    "overflow_count": self._overflow_count,
                    "queue_fill": queue.fill_ratio,
                    "task_id": incoming_task.task_id,
                    "strategy": self.strategy.value,
                })
            except Exception as e:
                logger.warning(f"[OVERFLOW] Alert callback failed: {e}")

        if self.strategy == OverflowStrategy.REJECT:
            return await self._reject(incoming_task, queue)

        if self.strategy == OverflowStrategy.SHED_LOW_PRIORITY:
            return await self._shed_and_retry(incoming_task, queue)

        if self.strategy == OverflowStrategy.PAUSE_INTAKE:
            return await self._pause_and_reject(incoming_task, queue)

        return {"action": "unknown", "accepted": False}

    async def _reject(self, task, queue) -> dict:
        return {
            "action": "rejected",
            "accepted": False,
            "reason": "queue_overflow",
            "retry_after_seconds": queue._estimate_wait(),
        }

    async def _shed_and_retry(self, incoming_task, queue) -> dict:
        """
        Drain expired or low-priority tasks from the queue
        to make room for the incoming task.
        """
        shed_count = 0
        temp_items = []

        # Drain the queue into a temp list
        while not queue._queue.empty():
            try:
                item = queue._queue.get_nowait()
                priority, enqueued_at, task = item

                # Drop expired tasks unconditionally
                if task.is_expired():
                    queue.total_expired += 1
                    shed_count += 1
                    logger.debug(f"[SHED] Expired task {task.task_id} removed")
                    continue

                # Drop low-priority tasks if threshold met
                if priority >= self.shed_priority_threshold:
                    queue.total_dropped += 1
                    shed_count += 1
                    logger.debug(
                        f"[SHED] Low-priority task {task.task_id} "
                        f"(priority={priority}) removed"
                    )
                    continue

                temp_items.append(item)
            except asyncio.QueueEmpty:
                break

        # Re-enqueue retained items
        for item in temp_items:
            try:
                queue._queue.put_nowait(item)
            except asyncio.QueueFull:
                queue.total_dropped += 1

        logger.info(f"[SHED] Shed {shed_count} tasks. Queue now: {queue.current_size}")

        # Now try to enqueue the incoming task
        if shed_count > 0:
            result = await queue.enqueue(incoming_task)
            result["shed_count"] = shed_count
            result["action"] = "shed_and_enqueued" if result["accepted"] else "shed_but_still_full"
            return result

        return {
            "action": "shed_failed",
            "accepted": False,
            "reason": "no_tasks_shed",
            "shed_count": 0,
        }

    async def _pause_and_reject(self, task, queue) -> dict:
        self._intake_paused = True
        self._pause_until = time.monotonic() + self.pause_intake_seconds
        logger.warning(
            f"[OVERFLOW] Intake paused for {self.pause_intake_seconds}s"
        )
        return {
            "action": "intake_paused",
            "accepted": False,
            "reason": "overflow_pause_active",
            "retry_after_seconds": self.pause_intake_seconds,
        }

    def get_stats(self) -> dict:
        return {
            "overflow_count": self._overflow_count,
            "strategy": self.strategy.value,
            "intake_paused": self.intake_paused,
            "last_overflow_time": self._last_overflow_time,
        }