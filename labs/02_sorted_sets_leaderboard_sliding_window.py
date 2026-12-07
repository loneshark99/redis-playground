"""
Lab 02: Sorted Sets (ZSET) — Real-Time Leaderboard & Sliding-Window Rate Limiter

System Design interview topics covered:
  1. Real-time gaming leaderboard: O(log N) updates & rank queries via skip list + hash table
  2. Atomic Sliding-Window Log Rate Limiter using ZREMRANGEBYSCORE + ZCARD + ZADD in Lua
"""

import time
import uuid

import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)

# ---------------------------------------------------------------------------
# 1. Real-Time Gaming Leaderboard
# ---------------------------------------------------------------------------
def demo_leaderboard() -> None:
    key = "lab02:leaderboard:global"
    r.delete(key)

    players = {
        "alice": 1500,
        "bob": 2400,
        "charlie": 1950,
        "diana": 3100,
        "eve": 2750,
    }
    r.zadd(key, players)

    # Atomic score increment when alice wins a match
    new_score = r.zincrby(key, 1700, "alice")
    print(f"  Alice won +1700 pts -> new score: {new_score:.0f}")

    # Top 3 players (highest score first)
    top3 = r.zrevrange(key, 0, 2, withscores=True)
    print("  Top 3 Leaderboard:")
    for rank, (player, score) in enumerate(top3, start=1):
        print(f"    #{rank} {player:<10} {score:.0f}")

    # Query a single user's rank in O(log N)
    bob_rank = r.zrevrank(key, "bob")
    print(f"  Bob's rank: #{bob_rank + 1} (0-indexed: {bob_rank})")
    print(f"  Internal encoding: {r.object('encoding', key)} | Memory: {r.memory_usage(key)} bytes")


# ---------------------------------------------------------------------------
# 2. Atomic Sliding-Window Rate Limiter (Lua + ZSET)
# ---------------------------------------------------------------------------
# Each request is stored in a Sorted Set with score = timestamp_ms, member = unique_req_id.
# Lua ensures prune -> count -> add happens atomically without race conditions.
SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

-- 1. Remove timestamps older than the sliding window
redis.call("ZREMRANGEBYSCORE", key, 0, now_ms - window_ms)

-- 2. Count requests remaining in window
local current = redis.call("ZCARD", key)
if current >= limit then
    return {0, current}
end

-- 3. Record this request & refresh key TTL
redis.call("ZADD", key, now_ms, member)
redis.call("PEXPIRE", key, window_ms)
return {1, current + 1}
"""
sliding_window_script = r.register_script(SLIDING_WINDOW_LUA)


def allow_sliding_window(user_id: str, limit: int = 5, window_ms: int = 2000) -> tuple[bool, int]:
    key = f"lab02:sliding_rl:{user_id}"
    now_ms = int(time.time() * 1000)
    member = f"{now_ms}-{uuid.uuid4().hex[:8]}"
    allowed, count = sliding_window_script(keys=[key], args=[now_ms, window_ms, limit, member])
    return bool(allowed), int(count)


if __name__ == "__main__":
    print("=== 1. Real-Time Leaderboard (ZSET) ===")
    demo_leaderboard()

    print("\n=== 2. Atomic Sliding-Window Rate Limiter (5 req / 2s) ===")
    r.delete("lab02:sliding_rl:user_7")

    for i in range(1, 8):
        allowed, count = allow_sliding_window("user_7", limit=5, window_ms=2000)
        print(f"  Burst req #{i}: allowed={allowed} (in-window={count})")
        time.sleep(0.1)

    print("  Waiting 2.1s for window to slide...")
    time.sleep(2.1)
    allowed, count = allow_sliding_window("user_7", limit=5, window_ms=2000)
    print(f"  After window slides: allowed={allowed} (in-window={count})")

    print("\nInterview talking points:")
    print("  - ZSET complexity: O(log N) insert/rank, O(log N + K) range query.")
    print("  - Sliding-window log trade-off: Exact (no boundary burst), but stores 1 entry per request -> high memory at high QPS.")
    print("  - For very high QPS, discuss Token Bucket or Sliding-Window Counter (O(1) memory per user).")
