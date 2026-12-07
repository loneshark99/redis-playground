"""
Lab 01: Strings — Cache-Aside, Distributed Lock (SET NX PX + Lua), Fixed-Window Rate Limiter

System Design interview topics covered:
  1. Cache-aside (lazy loading) with TTL & jitter to reduce thundering herd
  2. Distributed lock with unique owner token + atomic Lua compare-and-delete
  3. Fixed-window rate limiter using atomic INCR + EXPIRE (and its boundary burst flaw)
"""

import json
import random
import time
import uuid

import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)

# ---------------------------------------------------------------------------
# 1. Cache-Aside Pattern (with TTL jitter)
# ---------------------------------------------------------------------------
FAKE_DB = {
    "user:42": {"id": 42, "name": "Ada Lovelace", "plan": "pro"},
}


def get_user_profile(user_id: str) -> dict:
    cache_key = f"lab01:cache:{user_id}"
    cached = r.get(cache_key)
    if cached is not None:
        print(f"  [CACHE HIT]  {cache_key} (TTL={r.ttl(cache_key)}s)")
        return json.loads(cached)

    # Simulate slow DB fetch
    print(f"  [CACHE MISS] Fetching {user_id} from primary DB...")
    time.sleep(0.05)
    record = FAKE_DB[user_id]

    # Add small random jitter to TTL so many keys don't expire at the exact same second
    ttl_seconds = 60 + random.randint(0, 15)
    r.set(cache_key, json.dumps(record), ex=ttl_seconds)
    return record


# ---------------------------------------------------------------------------
# 2. Distributed Lock (SET NX PX + Atomic Lua Unlock)
# ---------------------------------------------------------------------------
# Why Lua? A naive GET + DEL has a race condition:
#   Worker A's lock expires -> Worker B acquires lock -> Worker A calls DEL and deletes B's lock!
UNLOCK_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end
"""
unlock_script = r.register_script(UNLOCK_LUA)


def acquire_lock(lock_key: str, ttl_ms: int = 5000) -> str | None:
    token = str(uuid.uuid4())
    acquired = r.set(lock_key, token, nx=True, px=ttl_ms)
    return token if acquired else None


def release_lock(lock_key: str, token: str) -> bool:
    return bool(unlock_script(keys=[lock_key], args=[token]))


# ---------------------------------------------------------------------------
# 3. Fixed-Window Rate Limiter (INCR + EXPIRE)
# ---------------------------------------------------------------------------
def allow_fixed_window(user_id: str, limit: int = 5, window_sec: int = 10) -> tuple[bool, int]:
    bucket = int(time.time() // window_sec)
    key = f"lab01:ratelimit:{user_id}:{bucket}"
    count = r.incr(key)
    if count == 1:
        r.expire(key, window_sec)
    return count <= limit, count


if __name__ == "__main__":
    print("=== 1. Cache-Aside ===")
    r.delete("lab01:cache:user:42")
    get_user_profile("user:42")  # Miss
    get_user_profile("user:42")  # Hit

    print("\n=== 2. Distributed Lock (SET NX PX + Lua Unlock) ===")
    lock_key = "lab01:lock:order:999"
    r.delete(lock_key)

    token_a = acquire_lock(lock_key, ttl_ms=5000)
    print(f"  Worker A acquired lock: {token_a is not None}")

    token_b = acquire_lock(lock_key, ttl_ms=5000)
    print(f"  Worker B tried to acquire same lock: {token_b is not None} (expected False)")

    wrong_release = release_lock(lock_key, "fake-token-from-worker-b")
    print(f"  Worker B tried to unlock with wrong token: {wrong_release} (expected False)")

    ok_release = release_lock(lock_key, token_a)
    print(f"  Worker A unlocked with its own token: {ok_release} (expected True)")

    print("\n=== 3. Fixed-Window Rate Limiter (5 req / 10s) ===")
    for i in range(1, 8):
        allowed, count = allow_fixed_window("client_1", limit=5, window_sec=10)
        print(f"  Request #{i}: allowed={allowed} (count={count})")

    print("\nInterview talking points:")
    print("  - Cache stampede mitigation: TTL jitter, singleflight/request coalescing, probabilistic early refresh.")
    print("  - Lock safety: Always store a unique token + Lua compare-and-delete; discuss fencing tokens for strict correctness.")
    print("  - Fixed-window flaw: 2x burst possible at window edges -> see Lab 02 for Sliding-Window with Sorted Sets.")
    print("\nInspect keys in RedisInsight (http://localhost:8001) under prefix 'lab01:*'.")
