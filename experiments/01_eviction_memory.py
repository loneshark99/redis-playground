"""
Experiment 01: Eviction Policies & Memory Pressure (5 MB Capped Redis)

Prerequisites:
  docker compose -f docker-compose.experiments.yml --profile eviction up -d

What you'll observe:
  1. Under `allkeys-lru`, writing >5 MB of data automatically evicts older/unused keys
     (hot keys you keep reading survive longer).
  2. Under `noeviction`, Redis rejects writes with `OOM command not allowed` once full.
"""

import sys

import redis

r = redis.Redis(host="localhost", port=6380, decode_responses=True)


def main() -> None:
    try:
        r.ping()
    except redis.ConnectionError:
        print("Could not connect to redis-eviction-lab on port 6380.")
        print("Start it first with:")
        print("  docker compose -f docker-compose.experiments.yml --profile eviction up -d")
        sys.exit(1)

    r.flushdb()
    r.config_set("maxmemory-policy", "allkeys-lfu")

    payload = "x" * 10_000  # ~10 KB per key
    print("=== Phase 1: Writing 700 x 10 KB (~7 MB) into a 5 MB Redis (allkeys-lfu) ===")

    # Seed a "hot" key and read it frequently so LFU keeps it alive under eviction
    r.set("hot_key", payload)
    for _ in range(50):
        r.get("hot_key")

    for i in range(700):
        r.set(f"cold:{i}", payload)
        if i % 10 == 0:
            r.get("hot_key")  # boost frequency of hot_key

    mem = r.info("memory")
    stats = r.info("stats")
    print(f"  used_memory_human : {mem['used_memory_human']} / maxmemory={mem['maxmemory_human']}")
    print(f"  evicted_keys      : {stats['evicted_keys']}")
    print(f"  keys remaining    : {r.dbsize()} (out of 701 written)")
    print(f"  hot_key survived? : {r.exists('hot_key') == 1}")
    print(f"  cold:0 survived?  : {r.exists('cold:0') == 1}")

    print("\n=== Phase 2: Switching policy live to 'noeviction' ===")
    r.config_set("maxmemory-policy", "noeviction")
    try:
        for i in range(50):
            r.set(f"overflow:{i}", payload)
        print("  Writes succeeded (memory wasn't quite full yet).")
    except redis.ResponseError as exc:
        print(f"  Caught expected error: {exc}")
    finally:
        # Restore LRU so subsequent runs behave predictably
        r.config_set("maxmemory-policy", "allkeys-lru")

    print("\nInterview talking points:")
    print("  - Use `allkeys-lru` / `allkeys-lfu` when Redis is a pure cache.")
    print("  - Use `volatile-lru` when mixing persistent keys (no TTL) + cache keys (with TTL).")
    print("  - Redis LRU is approximated (samples N random keys, default 5) for O(1) speed and low memory.")


if __name__ == "__main__":
    main()
