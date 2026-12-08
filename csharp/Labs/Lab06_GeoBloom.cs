using StackExchange.Redis;

namespace RedisPlayground.Labs;

/// <summary>
/// Lab 06: Geo Indexes & Bloom Filters — Nearby Drivers (Uber/Yelp) & Cache Penetration Defense
///
/// System Design interview topics covered:
///   1. Geospatial queries (GEOADD / GEOSEARCH): Find drivers within radius X km
///      (Internally stored as a Sorted Set with 52-bit Geohash scores!)
///   2. Bloom Filter (BF.RESERVE / BF.MADD / BF.MEXISTS via Redis Stack):
///      Block requests for non-existent IDs before they hammer the primary database (Cache Penetration)
/// </summary>
public static class Lab06_GeoBloom
{
    public static async Task RunAsync()
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
        var db = mux.GetDatabase();

        Console.WriteLine("=== 1. Geospatial Index (Nearby Drivers) ===");
        await DemoGeoDriversAsync(db);

        Console.WriteLine("\n=== 2. Bloom Filter (Cache Penetration Defense) ===");
        await DemoBloomFilterAsync(db);

        Console.WriteLine("\nInterview talking points:");
        Console.WriteLine("  - GEO: Uses a 52-bit Geohash stored as a ZSET score. Great for radius searches; combine with periodic");
        Console.WriteLine("    location updates + background cleanup of stale driver IDs (ZREM).");
        Console.WriteLine("  - Bloom Filter: Zero false negatives, small tunable false-positive rate, tiny memory footprint.");
        Console.WriteLine("    Limitation: Standard Bloom filters do NOT support deletes (mention Cuckoo Filter / Counting Bloom Filter).");
    }

    private static async Task DemoGeoDriversAsync(IDatabase db)
    {
        const string key = "cs:lab06:drivers:sf";
        await db.KeyDeleteAsync(key);

        // Note: GeoEntry takes (longitude, latitude, member)
        await db.GeoAddAsync(key, new GeoEntry[]
        {
            new(-122.4194, 37.7749, "driver:civic_center"),
            new(-122.4089, 37.7858, "driver:union_square"),
            new(-122.3937, 37.7955, "driver:ferry_building"),
            new(-122.4783, 37.8199, "driver:golden_gate"),
            new(-122.2711, 37.8044, "driver:oakland")
        });

        // Rider is near Market St / Powell St (-122.4080, 37.7840); find drivers within 3 km
        var nearby = await db.GeoSearchAsync(
            key,
            longitude: -122.4080,
            latitude: 37.7840,
            shape: new GeoSearchCircle(3, GeoUnit.Kilometers),
            order: Order.Ascending,
            options: GeoRadiusOptions.WithDistance
        );

        Console.WriteLine("  Drivers within 3 km of rider (sorted nearest-first):");
        foreach (var result in nearby)
        {
            Console.WriteLine($"    {result.Member,-24} {result.Distance:F2} km away");
        }

        var keyType = await db.KeyTypeAsync(key);
        var encoding = await db.ExecuteAsync("OBJECT", "ENCODING", key);
        Console.WriteLine($"  Redis TYPE of geo key: '{keyType.ToString().ToLowerInvariant()}' (encoding: {encoding})");
        Console.WriteLine("  -> Because GEO is just a ZSET, you remove offline drivers with ZREM!");
    }

    private static async Task DemoBloomFilterAsync(IDatabase db)
    {
        const string bfKey = "cs:lab06:bf:valid_products";
        await db.KeyDeleteAsync(bfKey);

        // Reserve Bloom filter for 10,000 items with 1% false-positive rate (Redis Stack module command)
        await db.ExecuteAsync("BF.RESERVE", bfKey, 0.01, 10_000);

        // Populate with 2,000 real product IDs
        var addArgs = new object[2_001];
        addArgs[0] = bfKey;
        for (int i = 0; i < 2_000; i++) addArgs[i + 1] = $"prod:{i}";
        await db.ExecuteAsync("BF.MADD", addArgs);

        // 1. Verify zero false negatives on real items
        var present = (RedisResult[]?)await db.ExecuteAsync("BF.MEXISTS", bfKey, "prod:0", "prod:999", "prod:1999");
        var presentFlags = present!.Select(r => (int)r == 1).ToArray();
        Console.WriteLine($"  Real products check (must all be True): [{string.Join(", ", presentFlags)}]");

        // 2. Simulate 1,000 bogus/malicious product lookups (cache penetration attack)
        var bogusArgs = new object[1_001];
        bogusArgs[0] = bfKey;
        for (int i = 0; i < 1_000; i++) bogusArgs[i + 1] = $"prod:bogus_{i}";
        var bogusResults = (RedisResult[]?)await db.ExecuteAsync("BF.MEXISTS", bogusArgs);

        int falsePositives = bogusResults!.Count(r => (int)r == 1);
        int blocked = 1_000 - falsePositives;
        long memory = (long)await db.ExecuteAsync("MEMORY", "USAGE", bfKey);

        Console.WriteLine($"  1,000 non-existent IDs queried -> {blocked} blocked immediately, {falsePositives} false positives (~{falsePositives / 10.0:F1}%)");
        Console.WriteLine($"  Bloom Filter memory for 10,000-capacity filter: {memory:N0} bytes");
    }
}
