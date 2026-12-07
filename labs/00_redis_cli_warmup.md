# Lab 00: Deep-Dive `redis-cli` Hands-On Warm-Up (System Design Interview Guide)

> **Goal:** Build muscle memory with raw Redis commands, understand how Redis encodes data in RAM, practice production diagnostics (`SCAN`, `MEMORY USAGE`, `SLOWLOG`, `INFO`), and internalize the trade-offs interviewers actually probe.
>
> **Time:** ~30–45 minutes | **Tested on:** Redis Stack `7.4.x` (`redis-lab` container)

---

## 0. Setup: Open `redis-cli` + Live Observability

Make sure Redis Stack is running:
```bash
docker compose up -d
```

Open an interactive `redis-cli` session:
```bash
docker exec -it redis-lab redis-cli
```

Verify connectivity:
```redis
PING
# -> PONG
```

**Pro Tip (Side-by-Side Visibility):**
- Open **RedisInsight** at `http://localhost:8001` in your browser so you can watch keys appear, expire, and change encodings as you type commands.
- *(Optional)* Open a second terminal and run `docker exec -it redis-lab redis-cli --stat` to watch live key count, memory, and ops/sec tick every second.

> All keys in this guide use the prefix `warmup:*` so you can easily find them in RedisInsight and clean them up at the end.

---

## Module 1: Strings, TTLs, Atomic Counters & Locks

Strings are binary-safe byte arrays up to **512 MB**. They power caching, counters, feature flags, and distributed locks.

### 1.1 Basic Read/Write & Batching (`SET`, `GET`, `MSET`, `MGET`)
```redis
SET warmup:greeting "hello redis"
GET warmup:greeting
# -> "hello redis"

STRLEN warmup:greeting
# -> (integer) 11

# Batch multiple keys in ONE network round-trip (crucial for latency!)
MSET warmup:cfg:theme "dark" warmup:cfg:lang "en" warmup:cfg:region "us-west-2"
MGET warmup:cfg:theme warmup:cfg:lang warmup:cfg:missing
# -> 1) "dark"
# -> 2) "en"
# -> 3) (nil)
```

### 1.2 Expiration & TTL Semantics (`EX`, `PX`, `EXPIRE`, `TTL`, `PTTL`, `PERSIST`)
```redis
# Set a key that automatically expires in 30 seconds
SET warmup:session:u1 "active" EX 30

# Check remaining lifetime in seconds (TTL) and milliseconds (PTTL)
TTL warmup:session:u1
# -> (integer) 28  (counts down)
PTTL warmup:session:u1
# -> (integer) 27431

# Add expiry to an existing key that had no TTL
TTL warmup:greeting
# -> (integer) -1   <-- -1 means key EXISTS with NO expiration!
EXPIRE warmup:greeting 20
TTL warmup:greeting
# -> (integer) 19

# Remove an expiration so the key lives forever again
PERSIST warmup:greeting
TTL warmup:greeting
# -> (integer) -1

# Check a non-existent (or already expired) key
TTL warmup:does_not_exist
# -> (integer) -2   <-- -2 means key DOES NOT EXIST (or expired)!
```

> **Interview Deep-Dive — How does Redis actually expire keys?**
> Redis uses **two mechanisms combined**:
> 1. **Lazy expiration:** When a client accesses a key (`GET`), Redis checks if it's expired; if so, it deletes it and returns `(nil)`. Zero wasted CPU, but unaccessed expired keys would sit in RAM forever.
> 2. **Active (periodic) expiration:** 10 times/second, Redis samples 20 random keys with TTLs, deletes expired ones, and repeats immediately if >25% of the sample were expired (bounded to <=25% CPU time).

### 1.3 Atomic Counters (`INCR`, `DECR`, `INCRBY`, `INCRBYFLOAT`)
```redis
INCR warmup:views:post1
# -> (integer) 1   (creates the key at 0, then increments to 1 atomically!)
INCR warmup:views:post1
# -> (integer) 2
INCRBY warmup:views:post1 10
# -> (integer) 12
DECR warmup:views:post1
# -> (integer) 11

INCRBYFLOAT warmup:price:btc 0.25
# -> "0.25"
INCRBYFLOAT warmup:price:btc 1.5
# -> "1.75"
```

> **Why is `INCR` interview-critical?**
> Because Redis executes commands sequentially on a single-threaded event loop, `INCR` has **no lost updates** even if 10,000 API servers increment the same counter simultaneously. A naive `GET` → add 1 in app code → `SET` loses updates under concurrency.

### 1.4 Conditional Writes & Distributed Lock Primitive (`NX`, `XX`, `GET`)
```redis
# NX = set ONLY if key does NOT exist (atomic acquire)
# PX 15000 = auto-expire after 15 seconds (prevents deadlock if worker crashes!)
SET warmup:lock:order42 "worker-A-uuid" NX PX 15000
# -> OK

# Second worker tries to acquire the same lock -> rejected!
SET warmup:lock:order42 "worker-B-uuid" NX PX 15000
# -> (nil)

# XX = set ONLY if key ALREADY exists (useful for updating/extending an existing key)
SET warmup:lock:order42 "worker-A-uuid" XX PX 20000
# -> OK

# Atomically get AND delete a one-time token (e.g., password reset / OTP)
SET warmup:otp:u1 "482910" EX 120
GETDEL warmup:otp:u1
# -> "482910"
GETDEL warmup:otp:u1
# -> (nil)
```

> **Warning for Interviews:** Never unlock a distributed lock with a plain `DEL`—if Worker A stalls past the TTL, Worker B acquires the lock, and Worker A's late `DEL` deletes Worker B's lock! Always use an atomic **Lua compare-and-delete** script (see Module 7 and `labs/01_strings_cache_lock_ratelimit.py`).

---

## Module 2: Sorted Sets (`ZSET`) — Leaderboards, Priority Queues & Sliding Windows

Every member in a `ZSET` is unique and paired with a 64-bit floating-point **score**. Redis maintains both a **hash table** (`member -> score`, O(1) lookup) and a **skip list** (ordered by `score`, O(log N) range/rank queries)—or a compact `listpack` when small.

### 2.1 Building & Updating a Leaderboard (`ZADD`, `ZINCRBY`, `ZSCORE`, `ZCARD`)
```redis
ZADD warmup:lb 1500 alice 2400 bob 1950 charlie 3100 diana 2750 eve
# -> (integer) 5

# Update score ONLY if new score is GREATER than existing score (GT = personal best!)
ZADD warmup:lb GT 1200 alice    # ignored (1200 < 1500)
ZSCORE warmup:lb alice
# -> "1500"

ZADD warmup:lb GT 2900 alice    # updated!
ZSCORE warmup:lb alice
# -> "2900"

# Atomic increment
ZINCRBY warmup:lb 350 alice
# -> "3250"

ZCARD warmup:lb
# -> (integer) 5
```

### 2.2 Ranking & Range Queries (`ZRANGE`, `ZREVRANGE`, `ZREVRANK`)
```redis
# Top 3 highest scores (0-indexed, inclusive)
ZREVRANGE warmup:lb 0 2 WITHSCORES
# -> 1) "alice"   2) "3250"
# -> 3) "diana"   4) "3100"
# -> 5) "eve"     6) "2750"

# Modern unified ZRANGE syntax (Redis 6.2+): reverse + pagination with LIMIT
ZRANGE warmup:lb 0 2 REV WITHSCORES
ZRANGE warmup:lb 3000 2000 BYSCORE REV WITHSCORES LIMIT 0 2

# Individual player's rank in O(log N) (0 = #1 place!)
ZREVRANK warmup:lb alice
# -> (integer) 0
ZREVRANK warmup:lb bob
# -> (integer) 3   (4th place)
```

### 2.3 Pruning & Priority Queue Ops (`ZREMRANGEBYSCORE`, `ZPOPMIN`, `ZPOPMAX`)
```redis
# Simulate a sliding-window log or delayed job queue (score = unix timestamp)
ZADD warmup:delayed_jobs 1000 "job:a" 1005 "job:b" 1020 "job:c" 1050 "job:d"

# Fetch all jobs due on or before timestamp 1010
ZRANGE warmup:delayed_jobs -inf 1010 BYSCORE WITHSCORES
# -> job:a (1000), job:b (1005)

# Pop the lowest-score item (earliest due job) atomically
ZPOPMIN warmup:delayed_jobs 1
# -> 1) "job:a"  2) "1000"

# Prune everything with score <= 1010 (exactly how sliding-window rate limiters prune old timestamps)
ZREMRANGEBYSCORE warmup:delayed_jobs -inf 1010
# -> (integer) 1   (removed job:b)
```

> **Complexity Cheat Sheet:** `ZADD` / `ZREM` / `ZINCRBY` / `ZRANK` = **O(log N)** | `ZSCORE` / `ZCARD` = **O(1)** | `ZRANGE` = **O(log N + M)** where M is items returned.

---

## Module 3: Hashes — Objects, User Sessions & Shopping Carts

Hashes map field names to string values inside a single key—ideal for flat objects where you read/write individual fields frequently.

### 3.1 Field Operations (`HSET`, `HGET`, `HMGET`, `HGETALL`, `HINCRBY`, `HDEL`)
```redis
HSET warmup:user:42 name "Yash" email "yash@example.com" tier "pro" logins 1
# -> (integer) 4

HGET warmup:user:42 tier
# -> "pro"

HMGET warmup:user:42 name tier missing_field
# -> 1) "Yash"  2) "pro"  3) (nil)

# Atomic increment on a single field (no Read-Modify-Write race condition!)
HINCRBY warmup:user:42 logins 1
# -> (integer) 2

HLEN warmup:user:42
# -> (integer) 4

HGETALL warmup:user:42
```

### 3.2 Per-Field Expiration (`HEXPIRE`, `HTTL` — Redis 7.4+)
Previously, you could only expire an entire Hash key. Since Redis 7.4 (running in your `redis-lab` container!), you can expire **individual fields** inside a Hash—great for temporary session flags or per-feature caches:
```redis
HSET warmup:user:42 temp_promo "SAVE20"
HEXPIRE warmup:user:42 20 FIELDS 1 temp_promo
# -> 1) (integer) 1

HTTL warmup:user:42 FIELDS 2 name temp_promo
# -> 1) (integer) -1   (name never expires)
# -> 2) (integer) 18   (temp_promo expires in 18s!)
```

> **Interview Deep-Dive — Hash vs. JSON String?**
> - Choose **Hash** when updating/reading individual fields (`HINCRBY cart:1 sku:9 1`)—saves bandwidth, avoids concurrent overwrite races, and uses compact `listpack` memory when small.
> - Choose **JSON String** (or `RedisJSON`) when the object is deeply nested or always read/written as a single immutable blob.

---

## Module 4: Lists, Sets & Streams

### 4.1 Lists — FIFO Queues & Capped Activity Feeds (`LPUSH`, `RPOP`, `LRANGE`, `LTRIM`)
```redis
# FIFO queue: producer pushes left (LPUSH), consumer pops right (RPOP / BRPOP)
LPUSH warmup:queue "job:1" "job:2" "job:3"
RPOP warmup:queue
# -> "job:1"   (oldest first!)

# Capped "Last 3 Recent Searches" feed (O(1) push + O(1) trim!)
LPUSH warmup:recent:u1 "redis" "kafka" "docker" "kubernetes" "postgres"
LTRIM warmup:recent:u1 0 2
LRANGE warmup:recent:u1 0 -1
# -> 1) "postgres"  2) "kubernetes"  3) "docker"
```

### 4.2 Sets — Uniqueness, Tagging & Set Algebra (`SADD`, `SISMEMBER`, `SINTER`, `SDIFF`, `SRANDMEMBER`)
```redis
SADD warmup:friends:alice bob charlie diana eve
SADD warmup:friends:frank charlie eve grace

SISMEMBER warmup:friends:alice diana
# -> (integer) 1  (O(1)!)

# Mutual friends (intersection)
SINTER warmup:friends:alice warmup:friends:frank
# -> "charlie", "eve"

# People Alice follows that Frank doesn't (friend recommendations!)
SDIFF warmup:friends:alice warmup:friends:frank
# -> "bob", "diana"

# Random sampling without removing (lottery / A/B test / random feed item)
SRANDMEMBER warmup:friends:alice 2
```

### 4.3 Streams — Persistent Event Log + Consumer Groups (`XADD`, `XRANGE`, `XGROUP`, `XREADGROUP`, `XACK`)
```redis
# Append events (* = auto-generated "<epoch_ms>-<seq>" ID; MAXLEN ~ 1000 caps memory)
XADD warmup:events MAXLEN ~ 1000 * type signup user u1
XADD warmup:events MAXLEN ~ 1000 * type purchase user u1 amount 49
XLEN warmup:events
# -> (integer) 2

# Read full history (unlike Pub/Sub, messages persist!)
XRANGE warmup:events - +

# Create a consumer group starting from the beginning ("0")
XGROUP CREATE warmup:events analytics-group 0

# Consumer 1 pulls 1 unread message (">" means never-delivered messages)
XREADGROUP GROUP analytics-group consumer-1 COUNT 1 STREAMS warmup:events >
# Note the returned entry ID (e.g. 1796650000000-0)

# Inspect unacknowledged (in-flight) messages
XPENDING warmup:events analytics-group

# Acknowledge once processed (replace <ID> with the actual entry ID from XREADGROUP)
# XACK warmup:events analytics-group <ID>
```

---

## Module 5: Bitmaps, HyperLogLog, Geo & Bloom Filters

### 5.1 Bitmaps — 1 Bit Per User ID (`SETBIT`, `BITCOUNT`, `BITOP`)
```redis
# Track Daily Active Users (user IDs 10, 42, 999 logged in on Day 1)
SETBIT warmup:dau:day1 10 1
SETBIT warmup:dau:day1 42 1
SETBIT warmup:dau:day1 999 1

# User IDs 42 and 999 returned on Day 2
SETBIT warmup:dau:day2 42 1
SETBIT warmup:dau:day2 999 1

BITCOUNT warmup:dau:day1
# -> (integer) 3

# Exact Day-1 AND Day-2 retention via bitwise AND
BITOP AND warmup:dau:retained warmup:dau:day1 warmup:dau:day2
BITCOUNT warmup:dau:retained
# -> (integer) 2

# Check if specific user 42 was retained
GETBIT warmup:dau:retained 42
# -> (integer) 1
```
> **Gotcha:** Bitmaps allocate memory up to `max_offset / 8` bytes. If you do `SETBIT key 1000000000 1` for a single sparse user ID, Redis immediately allocates **~125 MB**! Only use Bitmaps with dense sequential integer IDs.

### 5.2 HyperLogLog — Cardinality in ~12 KB (`PFADD`, `PFCOUNT`, `PFMERGE`)
```redis
PFADD warmup:hll:page1 u1 u2 u3 u4 u5 u1 u2   # duplicates ignored
PFADD warmup:hll:page2 u4 u5 u6 u7 u8
PFCOUNT warmup:hll:page1
# -> (integer) 5

# Union across multiple HLLs (e.g., Weekly Active Users from 7 daily HLLs!)
PFMERGE warmup:hll:total warmup:hll:page1 warmup:hll:page2
PFCOUNT warmup:hll:total
# -> (integer) 8
```

### 5.3 Geospatial Index (`GEOADD`, `GEODIST`, `GEOSEARCH`)
```redis
# Format: GEOADD key longitude latitude member
GEOADD warmup:drivers -122.4194 37.7749 driver:1 -122.4089 37.7858 driver:2 -122.2711 37.8044 driver:3

GEODIST warmup:drivers driver:1 driver:2 km
# -> "1.52..."

# Find drivers within 3 km of (-122.4100, 37.7800), sorted nearest first
GEOSEARCH warmup:drivers FROMLONLAT -122.4100 37.7800 BYRADIUS 3 km ASC WITHDIST

TYPE warmup:drivers
# -> zset   <-- GEO is internally a Sorted Set with 52-bit Geohash scores!
```

### 5.4 Bloom Filter (`BF.RESERVE`, `BF.ADD`, `BF.EXISTS`, `BF.INFO` — Redis Stack)
```redis
BF.RESERVE warmup:bf:emails 0.01 10000
BF.MADD warmup:bf:emails alice@example.com bob@example.com

BF.EXISTS warmup:bf:emails alice@example.com
# -> (integer) 1  (possibly exists — zero false negatives)
BF.EXISTS warmup:bf:emails nobody@example.com
# -> (integer) 0  (DEFINITELY does not exist — skip DB lookup!)

BF.INFO warmup:bf:emails
```

---

## Module 6: Internals, Memory & Production Diagnostics

This is the module that impresses senior/staff interviewers.

### 6.1 Watch Internal Encodings Change (`OBJECT ENCODING`)
Redis picks memory-optimized C data structures under the hood and automatically promotes them when values grow:
```redis
# 1. Integer stored directly as a 64-bit int (no string allocation!)
SET warmup:enc:1 12345
OBJECT ENCODING warmup:enc:1
# -> "int"

# 2. Short string (<= 44 bytes) -> "embstr" (single contiguous allocation for header + bytes)
SET warmup:enc:2 "short string"
OBJECT ENCODING warmup:enc:2
# -> "embstr"

# 3. Long string (> 44 bytes) -> "raw" (separate SDS buffer allocation)
SET warmup:enc:3 "this string is definitely longer than forty four bytes in length"
OBJECT ENCODING warmup:enc:3
# -> "raw"

# 4. Small Hash / ZSET -> "listpack" (flat contiguous array, super cache-friendly!)
OBJECT ENCODING warmup:user:42
# -> "listpack"
OBJECT ENCODING warmup:lb
# -> "listpack"
```

### 6.2 Measure Real Memory Footprint (`MEMORY USAGE`, `MEMORY STATS`, `MEMORY DOCTOR`)
```redis
MEMORY USAGE warmup:enc:1
MEMORY USAGE warmup:enc:3
MEMORY USAGE warmup:user:42

# If you ran Lab 05 already, compare 50,000 users across all 3 structures:
MEMORY USAGE lab05:dau:set:2026-12-07
MEMORY USAGE lab05:dau:bitmap:2026-12-07
MEMORY USAGE lab05:dau:hll:2026-12-07

MEMORY DOCTOR
```

### 6.3 Safe Key Iteration (`SCAN` — NEVER `KEYS *` in Prod!)
`KEYS *` is **O(N)** and blocks the single-threaded event loop for seconds on millions of keys, causing cascading timeouts across your entire fleet. Always use cursor-based `SCAN` (or `HSCAN`/`SSCAN`/`ZSCAN` for large collections):
```redis
SCAN 0 MATCH warmup:* COUNT 10
# Returns:
#   1) "<next_cursor>"   <-- pass this back into the next SCAN call!
#   2) 1) "warmup:..."
#      2) "warmup:..."
# Repeat until <next_cursor> returns "0".
```
*(Note: `COUNT` is a hint, not an exact limit, and `SCAN` may occasionally return duplicates during rehashing—always deduplicate on the client side if needed.)*

### 6.4 Server Health, Hit Rate & Slow Queries (`INFO`, `SLOWLOG`, CLI Flags)
```redis
# Memory usage, fragmentation ratio (>1.5 indicates fragmentation), maxmemory policy
INFO memory

# Cache hit rate = keyspace_hits / (keyspace_hits + keyspace_misses), plus evicted_keys!
INFO stats

# Connected clients & blocked clients
INFO clients

# Inspect commands slower than slowlog-log-slower-than (default 10ms = 10000us)
CONFIG GET slowlog-log-slower-than
SLOWLOG GET 10
```

Exit `redis-cli` (`exit`) and try these **production CLI diagnostic flags** from your host shell:
```bash
# Find "Big Keys" (huge collections causing latency spikes & network saturation)
docker exec redis-lab redis-cli --bigkeys

# Live 1-second dashboard (keys, mem, clients, ops/sec) — Ctrl+C to stop
docker exec redis-lab redis-cli --stat

# Measure intrinsic latency on the host
docker exec redis-lab redis-cli --latency -c 5
```

---

## Module 7: Transactions (`WATCH`/`MULTI`/`EXEC`) & Inline Lua (`EVAL`)

### 7.1 Optimistic Locking with `WATCH` + `MULTI`/`EXEC`
```redis
SET warmup:balance:u1 100

# Watch key for external modifications before starting transaction
WATCH warmup:balance:u1
MULTI
DECRBY warmup:balance:u1 30
INCRBY warmup:balance:u2 30
EXEC
# -> 1) (integer) 70
# -> 2) (integer) 30
# If ANY other client modified warmup:balance:u1 between WATCH and EXEC,
# EXEC aborts and returns (nil) so your app can retry!
```

> **Classic Interview Gotcha — Does `MULTI`/`EXEC` roll back on errors?**
> **NO!** Syntax errors at queue time abort the whole transaction, **but runtime errors** (e.g., calling `INCR` on a string `"abc"`) fail **only that single command** while all other queued commands STILL execute! Redis prioritizes simplicity and speed over SQL-style rollback.

### 7.2 Inline Lua Script (`EVAL`) — Atomic Compare-and-Delete Lock
Lua scripts execute **atomically** on the server in a single round-trip:
```redis
SET warmup:mylock "token-123" NX PX 30000

# Syntax: EVAL "<lua_script>" <numkeys> <key1 ...> <arg1 ...>
# Try unlocking with WRONG token -> returns 0, lock stays intact!
EVAL "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end" 1 warmup:mylock "wrong-token"
# -> (integer) 0

# Unlock with CORRECT token -> returns 1, lock deleted!
EVAL "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end" 1 warmup:mylock "token-123"
# -> (integer) 1
```

---

## Module 8: Cleanup

Clean up only your `warmup:*` keys without touching `lab01:*`–`lab06:*` (run from your host shell):
```bash
docker exec redis-lab sh -c 'redis-cli --scan --pattern "warmup:*" | xargs -r redis-cli UNLINK'
```
> Notice `UNLINK` instead of `DEL`! `UNLINK` frees large keys **asynchronously in a background thread** so deleting a 500 MB Hash or Set doesn't freeze the main event loop.

---

## Self-Check System Design Interview Quiz

Test yourself before moving on to `labs/01_strings_cache_lock_ratelimit.py`!

<details>
<summary><strong>1. What is the difference between <code>TTL</code> returning <code>-1</code> vs <code>-2</code>?</strong></summary>

- `-1`: Key **exists**, but has **no expiration** set.
- `-2`: Key **does not exist** (never existed, or already expired/deleted).
</details>

<details>
<summary><strong>2. Why is <code>DEL</code> dangerous for deleting a massive 10M-element Set in production? What should you use instead?</strong></summary>

`DEL` reclaims memory **synchronously** on Redis's single-threaded event loop, stalling all other client requests for hundreds of milliseconds. Use `UNLINK`, which unlinks the key from the keyspace in O(1) and frees memory asynchronously in a background thread.
</details>

<details>
<summary><strong>3. Why is <code>KEYS *</code> banned in production, and what are the caveats of <code>SCAN</code>?</strong></summary>

`KEYS *` scans the entire keyspace in one blocking O(N) call. `SCAN` iterates incrementally with a cursor without blocking, **but** it provides no point-in-time snapshot, may return duplicate keys during hash table resizing, and `COUNT` is only a hint.
</details>

<details>
<summary><strong>4. Why does a Redis Distributed Lock need BOTH a unique owner token AND a Lua script on unlock?</strong></summary>

Without a unique token + atomic Lua compare-and-delete, Worker A can pause (GC/network stall) past the lock TTL, Worker B acquires the lock, and Worker A wakes up and blindly calls `DEL`, deleting Worker B's active lock.
</details>

<details>
<summary><strong>5. When would you choose HyperLogLog vs. Bitmap vs. Set for counting Daily Active Users?</strong></summary>

- **HyperLogLog:** ~12 KB fixed RAM even for 100M+ users, supports `PFMERGE`, ~0.81% error, **cannot** check individual membership.
- **Bitmap:** Exact count + super-fast `BITOP AND/OR` retention queries, 1 bit/user—**only** if user IDs are dense integers.
- **Set:** Exact count + `SISMEMBER` membership checks + arbitrary string IDs, at the cost of O(N) memory (~several MB per 100k users).
</details>

<details>
<summary><strong>6. Does a Redis <code>MULTI</code>/<code>EXEC</code> transaction roll back if a command fails mid-execution?</strong></summary>

**No.** If a command fails at runtime (e.g., wrong data type), Redis still executes all the other commands in the transaction.
</details>

<details>
<summary><strong>7. How does Redis implement Geospatial indexes (<code>GEOADD</code> / <code>GEOSEARCH</code>), and how do you remove a driver?</strong></summary>

Internally, Redis encodes `(longitude, latitude)` into a **52-bit Geohash** and stores it as the score in a standard **Sorted Set (`ZSET`)**. Because it's a `ZSET`, you remove an offline driver with `ZREM`.
</details>

<details>
<summary><strong>8. What is the difference between Redis Pub/Sub, Lists, and Streams for messaging?</strong></summary>

- **Pub/Sub:** Fire-and-forget broadcast, ultra-low latency, **zero durability** (offline subscribers lose messages).
- **Lists (`LPUSH`/`BRPOP`):** Simple FIFO work queue; once popped, the message is deleted (no fan-out or replay).
- **Streams (`XADD`/`XREADGROUP`/`XACK`):** Persistent append-only log with consumer groups, acknowledgments, and pending-entry recovery (`XAUTOCLAIM`)—like a lightweight in-RAM Kafka.
</details>
