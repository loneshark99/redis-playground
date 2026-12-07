"""
Experiment 03: Network RTT, Pipelining, Lua Scripts & Safe SCAN

System Design interview topics covered:
  1. Why network round-trip time (RTT) dominates Redis latency, not Redis CPU
  2. Comparing 1,000 sequential commands vs. Pipelining vs. Server-side Lua script
  3. Safe key iteration with SCAN (cursor-based, non-blocking) instead of `KEYS *`
"""

import time

import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)

N = 1_000


def bench_sequential() -> float:
    key = "exp03:counter:seq"
    r.delete(key)
    start = time.perf_counter()
    for _ in range(N):
        r.incr(key)
    return (time.perf_counter() - start) * 1000


def bench_pipelined() -> float:
    key = "exp03:counter:pipe"
    r.delete(key)
    start = time.perf_counter()
    pipe = r.pipeline(transaction=False)
    for _ in range(N):
        pipe.incr(key)
    pipe.execute()
    return (time.perf_counter() - start) * 1000


def bench_lua() -> float:
    key = "exp03:counter:lua"
    r.delete(key)
    lua_incr_n = r.register_script(
        """
        for i = 1, tonumber(ARGV[1]) do
            redis.call("INCR", KEYS[1])
        end
        return redis.call("GET", KEYS[1])
        """
    )
    start = time.perf_counter()
    lua_incr_n(keys=[key], args=[N])
    return (time.perf_counter() - start) * 1000


def demo_scan() -> None:
    pipe = r.pipeline(transaction=False)
    for i in range(50):
        pipe.set(f"exp03:scan_item:{i}", i, ex=300)
    pipe.execute()

    found = []
    cursor = 0
    iterations = 0
    while True:
        cursor, batch = r.scan(cursor=cursor, match="exp03:scan_item:*", count=15)
        found.extend(batch)
        iterations += 1
        if cursor == 0:
            break
    print(f"  SCAN found {len(found)} keys across {iterations} incremental non-blocking calls.")


if __name__ == "__main__":
    print(f"=== Benchmarking {N:,} INCR operations ===")
    t_seq = bench_sequential()
    t_pipe = bench_pipelined()
    t_lua = bench_lua()

    print(f"  1. Sequential ({N} round-trips) : {t_seq:7.2f} ms ({N / (t_seq / 1000):,.0f} ops/sec)")
    print(f"  2. Pipelined  (1 round-trip)     : {t_pipe:7.2f} ms ({t_seq / t_pipe:.1f}x faster)")
    print(f"  3. Lua script (1 round-trip)     : {t_lua:7.2f} ms ({t_seq / t_lua:.1f}x faster)")

    print("\n=== Safe Key Iteration (SCAN vs KEYS *) ===")
    demo_scan()

    print("\nInterview talking points:")
    print("  - Redis executes commands on a single-threaded event loop -> one slow command (`KEYS *`, huge `HGETALL`) blocks ALL clients.")
    print("  - Pipelining batches commands to eliminate RTT overhead (NOT atomic—other clients' commands can interleave).")
    print("  - Lua (`EVAL`/`EVALSHA`) IS atomic & eliminates RTT, but keep Lua scripts short so they don't block the event loop.")
