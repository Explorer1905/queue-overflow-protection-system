import asyncio
import uuid
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Optional

from queue_manager import ProtectedQueue, QueuedTask
from rate_limiter import RateLimiter, RateLimitConfig
from overflow_handler import OverflowHandler, OverflowStrategy

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────
# Singletons
# ──────────────────────────────────────────────

queue = ProtectedQueue(
    max_size=100,
    warning_threshold=0.70,
    critical_threshold=0.90,
    worker_count=5,
)

rate_limiter = RateLimiter(
    config=RateLimitConfig(
        session_requests_per_minute=20,
        session_requests_per_second=3,
        session_burst_limit=8,
        global_requests_per_second=50,
        global_requests_per_minute=2000,
        penalty_duration_seconds=30.0,
        max_violations_before_ban=5,
    )
)

overflow_handler = OverflowHandler(
    strategy=OverflowStrategy.REJECT,
    shed_priority_threshold=7,
)


# ──────────────────────────────────────────────
# Example task handler
# ──────────────────────────────────────────────

async def process_task(task: QueuedTask):
    """
    Replace this with actual STT / LLM / TTS processing.
    """
    logger.info(
        f"[PROCESSING] Task {task.task_id} | type={task.task_type} | "
        f"session={task.session_id}"
    )
    await asyncio.sleep(3)   # Simulate work
    logger.info(f"[DONE] Task {task.task_id}")


# ──────────────────────────────────────────────
# App lifecycle
# ──────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    queue.set_handler(process_task)
    await queue.start()
    await rate_limiter.start_cleanup()
    logger.info("[STARTUP] Queue protection system online")
    yield
    await queue.stop()
    logger.info("[SHUTDOWN] Queue protection system offline")


app = FastAPI(
    title="AI Voice Interview — Queue Overflow Protection",
    lifespan=lifespan,
)


# ──────────────────────────────────────────────
# Middleware — Rate limit every request
# ──────────────────────────────────────────────

@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    session_id = request.headers.get("X-Session-ID", "anonymous")

    # Skip internal/monitoring routes
    if request.url.path in ("/health", "/queue/status", "/docs", "/openapi.json", "/redoc"):
        return await call_next(request)

    # Also skip the bulk test route — it has no rate limiting by design
    if request.url.path == "/interview/submit-task-bulk":
        return await call_next(request)

    try:
        result = await rate_limiter.check(session_id)
    except Exception as e:
        logger.error(f"[MIDDLEWARE] rate_limiter.check() threw: {e}")
        return await call_next(request)  # fail open

    if not result["allowed"]:
        return JSONResponse(
            status_code=429,
            content={
                "error": "rate_limit_exceeded",
                "reason": result.get("reason"),
                "retry_after_seconds": result.get("retry_after_seconds"),
                "violations": result.get("violations", 0),
            },
            headers={
                "Retry-After": str(int(result.get("retry_after_seconds", 1))),
                "X-RateLimit-Violations": str(result.get("violations", 0)),
            },
        )

    return await call_next(request)


# ──────────────────────────────────────────────
# Request / Response Models
# ──────────────────────────────────────────────

class InterviewTaskRequest(BaseModel):
    session_id: str
    task_type: str = Field(..., pattern="^(stt|llm|tts|evaluation)$")
    payload: dict
    priority: int = Field(default=5, ge=1, le=10)
    timeout_seconds: float = Field(default=30.0, ge=5.0, le=120.0)


# ──────────────────────────────────────────────
# Routes
# ──────────────────────────────────────────────

@app.post("/interview/submit-task")
async def submit_task(body: InterviewTaskRequest):
    """
    Submit a task (STT/LLM/TTS/evaluation) to the processing queue.
    Enforces rate limits and overflow protection.
    """
    # Check if intake is paused due to overflow
    if overflow_handler.intake_paused:
        raise HTTPException(
            status_code=503,
            detail={
                "error": "service_temporarily_unavailable",
                "reason": "overflow_pause_active",
                "retry_after_seconds": overflow_handler.pause_intake_seconds,
            },
        )

    task = QueuedTask(
        task_id=str(uuid.uuid4()),
        session_id=body.session_id,
        task_type=body.task_type,
        payload=body.payload,
        priority=body.priority,
        timeout_seconds=body.timeout_seconds,
    )

    # Attempt enqueue
    result = await queue.enqueue(task)

    if not result["accepted"]:
        # Trigger overflow handler
        overflow_result = await overflow_handler.handle_overflow(queue, task)
        if not overflow_result.get("accepted"):
            raise HTTPException(
                status_code=503,
                detail={
                    "error": "queue_overflow",
                    **overflow_result,
                },
            )
        return {
            "task_id": task.task_id,
            "status": "accepted_after_shed",
            **overflow_result,
        }

    return {
        "task_id": task.task_id,
        "status": "queued",
        "queue_size": result["queue_size"],
        "estimated_wait_seconds": result["estimated_wait_seconds"],
    }


@app.get("/queue/status")
async def queue_status():
    """Real-time queue health dashboard."""
    return {
        "queue": queue.get_health(),
        "overflow": overflow_handler.get_stats(),
    }


@app.get("/queue/session/{session_id}")
async def session_rate_stats(session_id: str):
    """Per-session rate limit stats."""
    return rate_limiter.get_session_stats(session_id)

@app.post("/interview/submit-task-bulk")
async def submit_task_bulk(body: InterviewTaskRequest):
    """
    Same as submit-task but skips rate limiting.
    Used only for overflow testing.
    """
    if overflow_handler.intake_paused:
        raise HTTPException(status_code=503, detail={"reason": "overflow_pause_active"})

    task = QueuedTask(
        task_id=str(uuid.uuid4()),
        session_id=body.session_id,
        task_type=body.task_type,
        payload=body.payload,
        priority=body.priority,
        timeout_seconds=body.timeout_seconds,
    )

    result = await queue.enqueue(task)

    if not result["accepted"]:
        overflow_result = await overflow_handler.handle_overflow(queue, task)
        if not overflow_result.get("accepted"):
            raise HTTPException(status_code=503, detail={"error": "queue_overflow", **overflow_result})
        return {"task_id": task.task_id, "status": "accepted_after_shed", **overflow_result}

    return {
        "task_id": task.task_id,
        "status": "queued",
        "queue_size": result["queue_size"],
        "estimated_wait_seconds": result["estimated_wait_seconds"],
    }

@app.get("/health")
async def health():
    status = queue.status.value
    return {
        "status": "ok" if status == "healthy" else status,
        "queue_fill_percent": round(queue.fill_ratio * 100, 2),
    }