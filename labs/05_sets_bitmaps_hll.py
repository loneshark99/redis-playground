"""
Lab 05: Sets, Bitmaps & HyperLogLog — DAU Counting & Mutual Friends at Scale

System Design interview topics covered:
  1. Sets (SADD / SINTER): Exact unique tracking + mutual friends / common tags
  2. Bitmaps (SETBIT / BITCOUNT / BITOP): 1 bit per integer user ID -> retention (Day 1 AND Day 2)
  3. HyperLogLog (PFADD / PFCOUNT): ~12 KB fixed memory for BILLIONS of unique items (~0.81% std error)
  4. Real MEMORY USAGE comparison across all 3 structures for 50,000 users!
"""

import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)


def demo_mutual_friends() -> None:
    r.delete("lab05:friends:alice", "lab05:friends:bob")
    r.sadd("lab05:friends:alice", "charlie", "diana", "eve", "frank")
    r.sadd("lab05:friends:bob", "diana", "frank", "grace")

    mutual = r.sinter("lab05:friends:alice", "lab05:friends:bob")
    print(f"  Alice & Bob mutual friends (SINTER): {sorted(mutual)}")


def demo_dau_memory_tradeoff(num_users: int = 50_000) -> None:
    set_key = "lab05:dau:set:2026-12-07"
    bmp_key = "lab05:dau:bitmap:2026-12-07"
    bmp_day2 = "lab05:dau:bitmap:2026-12-08"
    bmp_both = "lab05:dau:bitmap:retained"
    hll_key = "lab05:dau:hll:2026-12-07"

    r.delete(set_key, bmp_key, bmp_day2, bmp_both, hll_key)

    print(f"  Inserting {num_users:,} unique user IDs into Set, Bitmap, and HyperLogLog (pipelined)...")
    pipe = r.pipeline(transaction=False)
    batch_size = 5_000

    for start in range(0, num_users, batch_size):
        end = min(start + batch_size, num_users)
        user_ids = [f"user:{uid}" for uid in range(start, end)]
        pipe.sadd(set_key, *user_ids)
        pipe.pfadd(hll_key, *user_ids)
        for uid in range(start, end):
            pipe.setbit(bmp_key, uid, 1)
        pipe.execute()

    # Simulate Day 2 logins (users 25,000..49,999 returned -> 50% Day-2 retention)
    pipe = r.pipeline(transaction=False)
    for uid in range(num_users // 2, num_users):
        pipe.setbit(bmp_day2, uid, 1)
    pipe.execute()

    # Bitwise AND gives exact count of users active on BOTH days!
    r.bitop("AND", bmp_both, bmp_key, bmp_day2)
    retained = r.bitcount(bmp_both)

    set_count = r.scard(set_key)
    bmp_count = r.bitcount(bmp_key)
    hll_count = r.pfcount(hll_key)

    set_mem = r.memory_usage(set_key)
    bmp_mem = r.memory_usage(bmp_key)
    hll_mem = r.memory_usage(hll_key)

    err_pct = abs(hll_count - num_users) / num_users * 100

    print("\n  Structure    | Count     | Exact? | Memory Usage")
    print("  -------------|-----------|--------|------------------")
    print(f"  Set          | {set_count:<9,} | Yes    | {set_mem:>10,} bytes ({set_mem / 1024:.1f} KB)")
    print(f"  Bitmap       | {bmp_count:<9,} | Yes    | {bmp_mem:>10,} bytes ({bmp_mem / 1024:.1f} KB)")
    print(f"  HyperLogLog  | {hll_count:<9,} | ~{err_pct:.2f}% | {hll_mem:>10,} bytes ({hll_mem / 1024:.1f} KB)")
    print(f"\n  Day-1 AND Day-2 retained users via BITOP AND: {retained:,}")


if __name__ == "__main__":
    print("=== 1. Sets (Mutual Friends) ===")
    demo_mutual_friends()

    print("\n=== 2. DAU Counting: Set vs Bitmap vs HyperLogLog ===")
    demo_dau_memory_tradeoff(50_000)

    print("\nInterview talking points:")
    print("  - Set: Need membership checks (SISMEMBER) or arbitrary string IDs, but O(N) memory (~several MB per 100k users).")
    print("  - Bitmap: Amazing for dense integer user IDs + fast BITOP AND/OR retention analytics; beware sparse huge offsets!")
    print("  - HyperLogLog: Always <= ~12 KB even for 100M+ unique visitors, supports PFMERGE across days, ~0.81% error,")
    print("    but CANNOT answer 'was user X seen?' (cardinality only).")
