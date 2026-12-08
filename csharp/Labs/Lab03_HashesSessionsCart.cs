using System.Text.Json;
using StackExchange.Redis;

namespace RedisPlayground.Labs;

/// <summary>
/// Lab 03: Hashes — User Sessions, Shopping Cart & Memory vs JSON String
///
/// System Design interview topics covered:
///   1. Partial updates (HSET / HINCRBY) vs Read-Modify-Write race conditions on JSON strings
///   2. Memory efficiency of Redis Hashes (listpack encoding) vs serialized JSON strings
/// </summary>
public static class Lab03_HashesSessionsCart
{
    public static async Task RunAsync()
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
        var db = mux.GetDatabase();

        Console.WriteLine("=== 1. Shopping Cart (Hashes + Atomic HINCRBY) ===");
        await DemoShoppingCartAsync(db);

        Console.WriteLine("\n=== 2. Hash vs JSON String (Memory & Partial Updates) ===");
        await DemoMemoryComparisonAsync(db);

        Console.WriteLine("\nInterview talking points:");
        Console.WriteLine("  - Hashes avoid Read-Modify-Write race conditions when two services update different fields simultaneously.");
        Console.WriteLine("  - Small hashes use compact 'listpack' encoding (low pointer overhead); large hashes convert to 'hashtable'.");
        Console.WriteLine("  - Bonus (Redis 7.4+): HEXPIRE lets you set per-field TTLs inside a Hash (great for feature flags/sessions).");
    }

    private static async Task DemoShoppingCartAsync(IDatabase db)
    {
        const string cartKey = "cs:lab03:cart:user_101";
        await db.KeyDeleteAsync(cartKey);

        // Add items and atomically increment quantities without fetching the whole cart
        await db.HashSetAsync(cartKey, new HashEntry[]
        {
            new("sku:laptop", 1),
            new("sku:mouse", 2),
            new("sku:usb_hub", 1)
        });
        await db.HashIncrementAsync(cartKey, "sku:mouse", 1); // atomic +1, safe under concurrent tabs!
        await db.HashDeleteAsync(cartKey, "sku:usb_hub");
        await db.KeyExpireAsync(cartKey, TimeSpan.FromHours(1));

        var entries = await db.HashGetAllAsync(cartKey);
        var formatted = string.Join(", ", entries.Select(e => $"{e.Name}: {e.Value}"));
        var encoding = await db.ExecuteAsync("OBJECT", "ENCODING", cartKey);
        var ttl = await db.KeyTimeToLiveAsync(cartKey);

        Console.WriteLine($"  Cart contents: {{ {formatted} }}");
        Console.WriteLine($"  Encoding: {encoding} | TTL: {ttl?.TotalSeconds:F0}s");
    }

    private static async Task DemoMemoryComparisonAsync(IDatabase db)
    {
        const string hashKey = "cs:lab03:profile:hash:1";
        const string jsonKey = "cs:lab03:profile:json:1";
        await db.KeyDeleteAsync(new RedisKey[] { hashKey, jsonKey });

        var profile = new Dictionary<string, string>
        {
            ["user_id"] = "10042",
            ["username"] = "yash_dev",
            ["email"] = "yash@example.com",
            ["tier"] = "enterprise",
            ["region"] = "us-west-2",
            ["login_count"] = "148",
            ["last_ip"] = "192.168.1.42"
        };

        await db.HashSetAsync(hashKey, profile.Select(kv => new HashEntry(kv.Key, kv.Value)).ToArray());
        await db.StringSetAsync(jsonKey, JsonSerializer.Serialize(profile));

        var hashEnc = await db.ExecuteAsync("OBJECT", "ENCODING", hashKey);
        var jsonEnc = await db.ExecuteAsync("OBJECT", "ENCODING", jsonKey);
        var hashMem = await db.ExecuteAsync("MEMORY", "USAGE", hashKey);
        var jsonMem = await db.ExecuteAsync("MEMORY", "USAGE", jsonKey);

        Console.WriteLine($"  Hash key -> encoding={hashEnc,-10} memory={hashMem} bytes");
        Console.WriteLine($"  JSON key -> encoding={jsonEnc,-10} memory={jsonMem} bytes");

        // Partial update on Hash = 1 atomic command, only sends the changed field over the network
        long newLogins = await db.HashIncrementAsync(hashKey, "login_count", 1);
        Console.WriteLine($"  Atomic HINCRBY login_count -> {newLogins}");
    }
}
