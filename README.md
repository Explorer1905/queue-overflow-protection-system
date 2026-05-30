# Queue Overflow Protection System
### Task 11 — AI Voice Interview System

A production-ready queue overflow protection system built for the AI Voice Interview backend. Protects the server from crashes during high traffic by combining rate limiting, priority queuing, and overflow handling.

---

## Project Structure

```
queue-overflow-protection-system/
├── queue_manager.py       # Core priority queue with overflow detection
├── rate_limiter.py        # Token bucket + sliding window rate limiting
├── overflow_handler.py    # Overflow strategies (reject/shed/pause)
├── integration.py         # FastAPI app with middleware and endpoints
└── test_task11.py         # All test cases
```

---

## Features

- **Priority Queue** — Tasks processed by priority (1 = highest, 10 = lowest). Live STT tasks jump ahead of batch evaluation tasks.
- **Queue Health Monitoring** — Four status levels: `healthy` (0–69%), `warning` (70–89%), `critical` (90–99%), `overflow` (100%)
- **Rate Limiting** — Per-session token bucket (burst control) + sliding window (sustained limit). Global limits across all sessions.
- **Penalty System** — Sessions blocked for 30 seconds after 5 violations.
- **Overflow Strategies** — Three configurable strategies: REJECT, SHED_LOW_PRIORITY, PAUSE_INTAKE
- **Expired Task Cleanup** — Tasks with exceeded TTL are dropped automatically at dequeue time.
- **Live Metrics** — Real-time tracking of enqueued, processed, dropped, and expired task counts.

---

## Setup

**Install dependencies:**
```bash
pip install fastapi uvicorn httpx
```

**Start the server:**

```
uvicorn integration:app --reload --port 8000
```

**Run tests (in a second terminal):**

```
python test_task11.py
```

---

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/interview/submit-task` | Submit a task with rate limiting |
| POST | `/interview/submit-task-bulk` | Submit task bypassing rate limit (testing only) |
| GET | `/queue/status` | Live queue health dashboard |
| GET | `/queue/session/{session_id}` | Per-session rate limit stats |
| GET | `/health` | Quick server health check |

---

## Request Format

```
POST /interview/submit-task
Headers: X-Session-ID: your-session-id

{
  "session_id": "session-001",
  "task_type": "stt",
  "payload": {"audio_chunk": "base64data"},
  "priority": 3,
  "timeout_seconds": 30
}
```

`task_type` must be one of: `stt`, `llm`, `tts`, `evaluation`

---

## Rate Limits

| Limit | Value |
|-------|-------|
| Per session — requests/second | 3 |
| Per session — burst limit | 8 |
| Per session — requests/minute | 20 |
| Global — requests/second | 50 |
| Global — requests/minute | 2000 |
| Penalty duration after 5 violations | 30 seconds |

---

## Queue Configuration

| Setting | Value |
|---------|-------|
| Max queue size | 100 tasks |
| Warning threshold | 70% full |
| Critical threshold | 90% full |
| Worker count | 5 async workers |
| Overflow strategy | REJECT |

---

## Test Results

| Test | What was tested | Result |
|------|-----------------|--------|
| Test 1 | Server health on startup | `status: ok, fill: 0%` ✅ |
| Test 2 | Single valid task submission | HTTP 200, task queued ✅ |
| Test 3 | 25 burst requests from same session | 429s fired after burst limit ✅ |
| Test 4 | 150 concurrent requests to fill queue | `{200: 95, 503: 55}` ✅ |
| Test 5 | Queue metrics after overflow | Dropped and overflow count tracked ✅ |
| Test 6 | Session stats after violations | Session penalized, token bucket drained ✅ |

---

## Sample Queue Status Response

```json
{
  "queue": {
    "status": "healthy",
    "current_size": 4,
    "max_size": 100,
    "fill_percent": 4.0,
    "total_enqueued": 101,
    "total_processed": 97,
    "total_dropped": 58,
    "total_expired": 0,
    "workers_active": 5
  },
  "overflow": {
    "overflow_count": 58,
    "strategy": "reject",
    "intake_paused": false,
    "last_overflow_time": null
  }
}
```

---

## How It Works

```
Incoming Request
      │
      ▼
[Rate Limit Middleware]     ← 429 if session/global limit hit
      │
      ▼
[/interview/submit-task]
      │
      ├─ intake paused? ──► 503
      │
      ▼
[ProtectedQueue.enqueue()]
      │
      ├─ HEALTHY/WARNING/CRITICAL ──► accepted, workers process
      │
      └─ OVERFLOW ──► OverflowHandler
                           │
                           ├─ REJECT          → 503
                           ├─ SHED_LOW_PRIORITY → drop old tasks, retry
                           └─ PAUSE_INTAKE    → halt intake, 503
```

---

## Author

Shravani — Task 11, AI Voice Interview System
