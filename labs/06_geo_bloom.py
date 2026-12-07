"""
Lab 06: Geo Indexes & Bloom Filters — Nearby Drivers (Uber/Yelp) & Cache Penetration Defense

System Design interview topics covered:
  1. Geospatial queries (GEOADD / GEOSEARCH): Find drivers within radius X km
     (Internally stored as a Sorted Set with 52-bit Geohash scores!)
  2. Bloom Filter (BF.RESERVE / BF.ADD / BF.EXISTS via Redis Stack):
     Block requests for non-existent IDs before they hammer the primary database (Cache Penetration)
"""

import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)


# ---------------------------------------------------------------------------
# 1. Geospatial Index — Nearby Drivers (San Francisco coordinates)
# ---------------------------------------------------------------------------
def demo_geo_drivers() -> None:
    key = "lab06:drivers:sf"
    r.delete(key)

    # Note: Redis GEOADD takes (longitude, latitude, member)
    drivers = [
        (-122.4194, 37.7749, "driver:civic_center"),
        (-122.4089, 37.7858, "driver:union_square"),
        (-122.3937, 37.7955, "driver:ferry_building"),
        (-122.4783, 37.8199, "driver:golden_gate"),
        (-122.2711, 37.8044, "driver:oakland"),
    ]
    for lon, lat, name in drivers:
        r.geoadd(key, (lon, lat, name))

    # Rider is near Market St / Powell St (-122.4080, 37.7840); find drivers within 3 km
    nearby = r.geosearch(
        key,
        longitude=-122.4080,
        latitude=37.7840,
        radius=3,
        unit="km",
        withdist=True,
        sort="ASC",
    )

    print("  Drivers within 3 km of rider (sorted nearest-first):")
    for name, dist_km in nearby:
        print(f"    {name:<24} {dist_km:.2f} km away")

    print(f"  Redis TYPE of geo key: '{r.type(key)}' (encoding: {r.object('encoding', key)})")
    print("  -> Because GEO is just a ZSET, you remove offline drivers with ZREM!")


# ---------------------------------------------------------------------------
# 2. Bloom Filter — Defending Against Cache Penetration
# ---------------------------------------------------------------------------
def demo_bloom_filter() -> None:
    bf_key = "lab06:bf:valid_products"
    r.delete(bf_key)

    # Reserve Bloom filter for 10,000 items with 1% false-positive rate
    r.bf().reserve(bf_key, errorRate=0.01, capacity=10_000)

    # Populate with 2,000 real product IDs
    real_ids = [f"prod:{i}" for i in range(2_000)]
    r.bf().madd(bf_key, *real_ids)

    # 1. Verify zero false negatives on real items
    present_checks = r.bf().mexists(bf_key, "prod:0", "prod:999", "prod:1999")
    print(f"  Real products check (must all be True): {present_checks}")

    # 2. Simulate 1,000 bogus/malicious product lookups (cache penetration attack)
    bogus_ids = [f"prod:bogus_{i}" for i in range(1_000)]
    results = r.bf().mexists(bf_key, *bogus_ids)
    false_positives = sum(results)
    blocked = len(bogus_ids) - false_positives

    print(f"  1,000 non-existent IDs queried -> {blocked} blocked immediately, {false_positives} false positives (~{false_positives / 10:.1f}%)")
    print(f"  Bloom Filter memory for 10,000-capacity filter: {r.memory_usage(bf_key):,} bytes")


if __name__ == "__main__":
    print("=== 1. Geospatial Index (Nearby Drivers) ===")
    demo_geo_drivers()

    print("\n=== 2. Bloom Filter (Cache Penetration Defense) ===")
    demo_bloom_filter()

    print("\nInterview talking points:")
    print("  - GEO: Uses a 52-bit Geohash stored as a ZSET score. Great for radius searches; combine with periodic")
    print("    location updates + background cleanup of stale driver IDs (ZREM).")
    print("  - Bloom Filter: Zero false negatives, small tunable false-positive rate, tiny memory footprint.")
    print("    Limitation: Standard Bloom filters do NOT support deletes (mention Cuckoo Filter / Counting Bloom Filter).")
