import time
import asyncio
import logging
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

logger = logging.getLogger(__name__)


@dataclass
class RateLimitConfig:
    session_requests_per_minute: int = 20
    session_requests_per_second: int = 3
    session_burst_limit: int = 8
    global_requests_per_second: int = 50
    global_requests_per_minute: int = 2000
    penalty_duration_seconds: float = 30.0
    max_violations_before_ban: int = 5


class TokenBucket:
    """
    Lock-free token bucket.
    Safe for single-threaded async (FastAPI default).
    """

    def __init__(self, rate: float, capacity: float):
        self.rate = rate
        self.capacity = capacity
        self.tokens = capacity
        self._last_refill = time.monotonic()

    def consume(self, tokens: float = 1.0) -> bool:
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._last_refill = now
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
        if self.tokens >= tokens:
            self.tokens -= tokens
            return True
        return False

    @property
    def available(self) -> float:
        return round(self.tokens, 2)


class SlidingWindowCounter:
    """Lock-free sliding window counter."""

    def __init__(self, window_seconds: float, max_requests: int):
        self.window_seconds = window_seconds
        self.max_requests = max_requests
        self._timestamps: deque = deque()

    def _evict(self):
        now = time.monotonic()
        while self._timestamps and now - self._timestamps[0] > self.window_seconds:
            self._timestamps.popleft()

    def record_and_check(self) -> bool:
        self._evict()
        if len(self._timestamps) >= self.max_requests:
            return False
        self._timestamps.append(time.monotonic())
        return True

    @property
    def current_count(self) -> int:
        self._evict()
        return len(self._timestamps)

    def time_until_slot(self) -> float:
        self._evict()
        if not self._timestamps:
            return 0.0
        return max(0.0, self.window_seconds - (time.monotonic() - self._timestamps[0]))


@dataclass
class SessionLimitState:
    session_id: str
    per_second_bucket: TokenBucket = field(
        default_factory=lambda: TokenBucket(3, 8)
    )
    per_minute_window: SlidingWindowCounter = field(
        default_factory=lambda: SlidingWindowCounter(60, 20)
    )
    violations: int = 0
    penalized_until: float = 0.0
    created_at: float = field(default_factory=time.monotonic)

    def is_penalized(self) -> bool:
        return time.monotonic() < self.penalized_until


class RateLimiter:

    def __init__(self, config: Optional[RateLimitConfig] = None):
        self.config = config or RateLimitConfig()
        self._sessions: dict[str, SessionLimitState] = {}
        self._cleanup_task: Optional[asyncio.Task] = None

        self._global_bucket = TokenBucket(
            rate=self.config.global_requests_per_second,
            capacity=self.config.global_requests_per_second * 2,
        )
        self._global_minute_window = SlidingWindowCounter(
            60, self.config.global_requests_per_minute
        )

    def _get_session_state(self, session_id: str) -> SessionLimitState:
        if session_id not in self._sessions:
            self._sessions[session_id] = SessionLimitState(
                session_id=session_id,
                per_second_bucket=TokenBucket(
                    rate=self.config.session_requests_per_second,
                    capacity=self.config.session_burst_limit,
                ),
                per_minute_window=SlidingWindowCounter(
                    60, self.config.session_requests_per_minute
                ),
            )
        return self._sessions[session_id]

    async def check(self, session_id: str) -> dict:
        state = self._get_session_state(session_id)

        # 1. Penalty check
        if state.is_penalized():
            return {
                "allowed": False,
                "reason": "session_penalized",
                "retry_after_seconds": round(
                    state.penalized_until - time.monotonic(), 1
                ),
            }

        # 2. Global minute window
        if not self._global_minute_window.record_and_check():
            return {
                "allowed": False,
                "reason": "global_rate_limit_minute",
                "retry_after_seconds": self._global_minute_window.time_until_slot(),
            }

        # 3. Global per-second bucket
        if not self._global_bucket.consume():
            return {
                "allowed": False,
                "reason": "global_rate_limit_second",
                "retry_after_seconds": 1.0,
            }

        # 4. Session per-minute window
        if not state.per_minute_window.record_and_check():
            state.violations += 1
            self._maybe_penalize(state)
            return {
                "allowed": False,
                "reason": "session_rate_limit_minute",
                "retry_after_seconds": state.per_minute_window.time_until_slot(),
                "violations": state.violations,
            }

        # 5. Session per-second bucket
        if not state.per_second_bucket.consume():
            state.violations += 1
            self._maybe_penalize(state)
            return {
                "allowed": False,
                "reason": "session_rate_limit_second",
                "retry_after_seconds": 1.0,
                "violations": state.violations,
            }

        return {"allowed": True, "violations": state.violations}

    def _maybe_penalize(self, state: SessionLimitState):
        if state.violations >= self.config.max_violations_before_ban:
            state.penalized_until = (
                time.monotonic() + self.config.penalty_duration_seconds
            )
            logger.warning(
                f"[RATE LIMITER] Session {state.session_id} penalized "
                f"for {self.config.penalty_duration_seconds}s"
            )

    def get_session_stats(self, session_id: str) -> dict:
        if session_id not in self._sessions:
            return {"session_id": session_id, "known": False}
        s = self._sessions[session_id]
        return {
            "session_id": session_id,
            "violations": s.violations,
            "is_penalized": s.is_penalized(),
            "current_minute_requests": s.per_minute_window.current_count,
            "token_bucket_available": s.per_second_bucket.available,
        }

    async def start_cleanup(self):
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())

    async def _cleanup_loop(self):
        while True:
            await asyncio.sleep(300)
            now = time.monotonic()
            stale = [
                sid for sid, state in self._sessions.items()
                if now - state.created_at > 600
            ]
            for sid in stale:
                del self._sessions[sid]
            if stale:
                logger.info(f"[RATE LIMITER] Cleaned {len(stale)} stale sessions")