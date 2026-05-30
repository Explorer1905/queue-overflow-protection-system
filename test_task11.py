import httpx
import asyncio
import concurrent.futures
from collections import Counter
import json
import time

BASE = "http://localhost:8000"

def separator(title):
    print(f"\n{'='*50}\n  {title}\n{'='*50}")

# ── Pre-test: drain queue from any previous run ──
separator("PRE-TEST: Waiting for queue to drain")
for _ in range(30):
    r = httpx.get(f"{BASE}/queue/status")
    fill = r.json()["queue"]["fill_percent"]
    print(f"  Queue fill: {fill}%")
    if fill < 5:
        print("✅ Queue drained, starting tests")
        break
    time.sleep(0.5)

# ── Test 1: Health ──
separator("TEST 1: Health Check")
r = httpx.get(f"{BASE}/health")
print(r.json())

# ── Test 2: Single valid task ──
separator("TEST 2: Single Valid Task")
r = httpx.post(
    f"{BASE}/interview/submit-task",
    headers={"X-Session-ID": "test-session"},
    json={
        "session_id": "test-session",
        "task_type": "stt",
        "payload": {"chunk": "audio_data"},
        "priority": 3
    }
)
print(f"Status: {r.status_code}")
print(r.json())

# ── Test 3: Rate limiting (FIXED — async burst) ──
separator("TEST 3: Rate Limiting (async burst — expect 429s)")

async def burst_requests():
    statuses = []
    async with httpx.AsyncClient() as client:
        # Send all 25 requests at the SAME TIME
        tasks = [
            client.post(
                f"{BASE}/interview/submit-task",
                headers={"X-Session-ID": "spam-session"},
                json={
                    "session_id": "spam-session",
                    "task_type": "llm",
                    "payload": {"q": i},
                    "priority": 5
                }
            )
            for i in range(25)
        ]
        responses = await asyncio.gather(*tasks)
        for i, r in enumerate(responses):
            statuses.append(r.status_code)
            print(f"  Request {i+1}: {r.status_code}")
    return statuses

statuses = asyncio.run(burst_requests())
print(f"\n200s: {statuses.count(200)} | 429s: {statuses.count(429)}")
assert 429 in statuses, "❌ Rate limiter never fired!"
print("✅ PASSED — Rate limiter working")

# ── Test 4: Queue Overflow ──
separator("TEST 4: Queue Overflow (expect 503s)")

async def overflow_requests():
    async with httpx.AsyncClient(timeout=10) as client:
        tasks = [
            client.post(
                f"{BASE}/interview/submit-task-bulk",   # ← bulk route
                headers={"X-Session-ID": f"bulk-{i}"},
                json={
                    "session_id": f"bulk-{i}",
                    "task_type": "evaluation",
                    "payload": {"ans": i},
                    "priority": 9,
                    "timeout_seconds": 60
                }
            )
            for i in range(150)
        ]
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        codes = []
        for r in responses:
            if isinstance(r, Exception):
                codes.append(0)
            else:
                codes.append(r.status_code)
        return codes

codes = asyncio.run(overflow_requests())
print("Status breakdown:", dict(Counter(codes)))
assert 503 in codes, "❌ Overflow never triggered!"
print("✅ PASSED — Overflow protection working")

# ── Test 5: Queue status ──
separator("TEST 5: Queue Status")
r = httpx.get(f"{BASE}/queue/status")
print(json.dumps(r.json(), indent=2))

# ── Test 6: Session stats ──
separator("TEST 6: Session Stats for spam-session")
r = httpx.get(f"{BASE}/queue/session/spam-session")
print(r.json())

separator("ALL TESTS DONE")