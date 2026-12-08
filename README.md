# Redis Playground — System Design Interview Labs

Hands-on Redis labs built around **real System Design interview patterns**, running on `redis/redis-stack` (Redis + RedisInsight UI + Bloom Filters/JSON/Search).

## Quick Start

```bash
# 1. Start Redis Stack (Redis on :6379, RedisInsight UI on http://localhost:8001)
docker compose up -d

# 2. Warm up with raw redis-cli
docker exec -it redis-lab redis-cli

# 3. Run any lab using Python OR C# (.NET 8)
.venv/bin/python labs/01_strings_cache_lock_ratelimit.py

# Or run the C# (.NET 8 + StackExchange.Redis) version:
cd csharp && dotnet run -- lab01   # or `dotnet run -- labs` to run all 6
```

> **Languages:** All 6 labs and experiments are available in both **Python** (`labs/`, `experiments/`) and **C# (.NET 8)** ([`csharp/`](csharp/README.md)).

Open **RedisInsight** at `http://localhost:8001` after running each lab to visually inspect keys, TTLs, encodings, and memory usage.

---

## Suggested 3-Evening Study Plan

### Evening 1 — CLI Warm-Up + Core Caching & Rate Limiting
Start with the full guided CLI walkthrough in [`labs/00_redis_cli_warmup.md`](labs/00_redis_cli_warmup.md) (covers `SET`, `EXPIRE`, `TTL`, `INCR`, `ZADD`, `HSET`, `HEXPIRE`, `OBJECT ENCODING`, `MEMORY USAGE`, `SCAN`, `WATCH`/`MULTI`, inline `EVAL`, plus an 8-question self-check quiz), then run:
1. `labs/01_strings_cache_lock_ratelimit.py` — Cache-aside, Distributed Lock (`SET NX PX` + Lua unlock), Fixed-window rate limiter.
2. `labs/02_sorted_sets_leaderboard_sliding_window.py` — Real-time leaderboard + atomic Sliding-window rate limiter (Lua + `ZSET`).
3. `labs/03_hashes_sessions_cart.py` — Session/cart partial updates + `MEMORY USAGE` comparison vs JSON strings.

### Evening 2 — Messaging, Counting at Scale & Geo/Probabilistic Structures
4. `labs/04_lists_pubsub_streams.py` — Side-by-side comparison: Lists (queue) vs Pub/Sub (fire-and-forget) vs Streams (persistent consumer groups + `XACK`).
5. `labs/05_sets_bitmaps_hll.py` — DAU & mutual friends: exact memory comparison of `SET` vs `BITMAP` vs `HyperLogLog` on 50,000 users.
6. `labs/06_geo_bloom.py` — Nearby drivers (`GEOADD`/`GEOSEARCH`) + Cache Penetration protection with Redis Stack Bloom Filters (`BF.ADD`/`BF.EXISTS`).

### Evening 3 — Production Failure Modes & Scaling Experiments
1. `experiments/01_eviction_memory.py` — Cap Redis to 5 MB with `allkeys-lru` and watch evictions happen (`--profile eviction`).
2. `experiments/02_persistence_crash_test.sh` — Compare RDB vs AOF across a hard `docker kill` crash.
3. `experiments/03_pipelining_and_lua.py` — Benchmark 1,000 sequential calls vs Pipelining vs Lua (`EVAL`), plus `SCAN` vs `KEYS *`.
4. `experiments/04_replication_failover.py` — Primary + 2 Replicas (`--profile replication`), write/read split, replication lag/info, and manual failover promotion (`REPLICAOF NO ONE`).

---

## Useful `redis-cli` Interview Commands

```text
INFO memory                 # Used memory, fragmentation ratio, maxmemory policy
INFO stats                  # evicted_keys, keyspace_hits, keyspace_misses
MEMORY USAGE <key>          # Exact bytes used by a single key
OBJECT ENCODING <key>       # Internal encoding (embstr, listpack, skiplist, etc.)
SCAN 0 MATCH user:* COUNT 100  # Safe production key iteration (never KEYS *!)
SLOWLOG GET 10              # Inspect slow commands blocking the event loop
MONITOR                     # Live stream of every command hitting Redis (dev only!)
```
