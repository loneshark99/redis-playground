using System.Text.Json;
using StackExchange.Redis;

namespace RedisPlayground.Labs;

/// <summary>
/// Lab 01: Strings — Cache-Aside, Distributed Lock (SET NX PX + Lua), Fixed-Window Rate Limiter
///
/// System Design interview topics covered:
///   1. Cache-aside (lazy loading) with TTL & jitter to reduce thundering herd
///   2. Distributed lock with unique owner token + atomic Lua compare-and-delete
///   3. Fixed-window rate limiter using atomic INCR + EXPIRE (and its boundary burst flaw)
/// </summary>
public static class Lab01_StringsCacheLockRateLimit
{
    private record UserProfile(int Id, string Name, string Plan);

    private static readonly Dictionary<string, UserProfile> FakeDb = new()
    {
        ["user:42"] = new UserProfile(42, "Ada Lovelace", "pro")
    };

    // Why Lua? A naive GET + DEL has a race condition:
    //   Worker A's lock expires -> Worker B acquires lock -> Worker A calls DEL and deletes B's lock!
    private const string UnlockLua = """
        if redis.call("GET", KEYS[1]) == ARGV[1] then
            return redis.call("DEL", KEYS[1])
        else
            return 0
        end
        """;

    public static async Task RunAsync()
    {
        // Note: In production ASP.NET Core apps, share ONE IConnectionMultiplexer as a Singleton.
        await using var mux = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
        var db = mux.GetDatabase();

        Console.WriteLine("=== 1. Cache-Aside ===");
        await db.KeyDeleteAsync("cs:lab01:cache:user:42");
        await GetUserProfileAsync(db, "user:42"); // Miss
        await GetUserProfileAsync(db, "user:42"); // Hit

        Console.WriteLine("\n=== 2. Distributed Lock (SET NX PX + Lua Unlock) ===");
        const string lockKey = "cs:lab01:lock:order:999";
        await db.KeyDeleteAsync(lockKey);

        var tokenA = await AcquireLockAsync(db, lockKey, TimeSpan.FromSeconds(5));
        Console.WriteLine($"  Worker A acquired lock: {tokenA is not null}");

        var tokenB = await AcquireLockAsync(db, lockKey, TimeSpan.FromSeconds(5));
        Console.WriteLine($"  Worker B tried to acquire same lock: {tokenB is not null} (expected False)");

        var wrongRelease = await ReleaseLockAsync(db, lockKey, "fake-token-from-worker-b");
        Console.WriteLine($"  Worker B tried to unlock with wrong token: {wrongRelease} (expected False)");

        var okRelease = await ReleaseLockAsync(db, lockKey, tokenA!);
        Console.WriteLine($"  Worker A unlocked with its own token: {okRelease} (expected True)");

        Console.WriteLine("\n=== 3. Fixed-Window Rate Limiter (5 req / 10s) ===");
        for (int i = 1; i <= 7; i++)
        {
            var (allowed, count) = await AllowFixedWindowAsync(db, "client_1", limit: 5, windowSec: 10);
            Console.WriteLine($"  Request #{i}: allowed={allowed} (count={count})");
        }

        Console.WriteLine("\nInterview talking points:");
        Console.WriteLine("  - Cache stampede mitigation: TTL jitter, singleflight/request coalescing, probabilistic early refresh.");
        Console.WriteLine("  - Lock safety: Always store a unique token + Lua compare-and-delete; discuss fencing tokens for strict correctness.");
        Console.WriteLine("  - Fixed-window flaw: 2x burst possible at window edges -> see Lab 02 for Sliding-Window with Sorted Sets.");
        Console.WriteLine("\nInspect keys in RedisInsight (http://localhost:8001) under prefix 'cs:lab01:*'.");
    }

    private static async Task<UserProfile> GetUserProfileAsync(IDatabase db, string userId)
    {
        var cacheKey = $"cs:lab01:cache:{userId}";
        var cached = await db.StringGetAsync(cacheKey);
        if (cached.HasValue)
        {
            var ttl = await db.KeyTimeToLiveAsync(cacheKey);
            Console.WriteLine($"  [CACHE HIT]  {cacheKey} (TTL={ttl?.TotalSeconds:F0}s)");
            return JsonSerializer.Deserialize<UserProfile>(cached!)!;
        }

        // Simulate slow DB fetch
        Console.WriteLine($"  [CACHE MISS] Fetching {userId} from primary DB...");
        await Task.Delay(50);
        var record = FakeDb[userId];

        // Add small random jitter to TTL so many keys don't expire at the exact same second
        var ttlSeconds = 60 + Random.Shared.Next(0, 16);
        await db.StringSetAsync(cacheKey, JsonSerializer.Serialize(record), TimeSpan.FromSeconds(ttlSeconds));
        return record;
    }

    private static async Task<string?> AcquireLockAsync(IDatabase db, string lockKey, TimeSpan ttl)
    {
        var token = Guid.NewGuid().ToString();
        bool acquired = await db.StringSetAsync(lockKey, token, ttl, When.NotExists);
        return acquired ? token : null;
    }

    private static async Task<bool> ReleaseLockAsync(IDatabase db, string lockKey, string token)
    {
        var result = (int)await db.ScriptEvaluateAsync(
            UnlockLua,
            keys: new RedisKey[] { lockKey },
            values: new RedisValue[] { token }
        );
        return result == 1;
    }

    private static async Task<(bool Allowed, long Count)> AllowFixedWindowAsync(
        IDatabase db, string userId, int limit = 5, int windowSec = 10)
    {
        long bucket = DateTimeOffset.UtcNow.ToUnixTimeSeconds() / windowSec;
        var key = $"cs:lab01:ratelimit:{userId}:{bucket}";
        long count = await db.StringIncrementAsync(key);
        if (count == 1)
        {
            await db.KeyExpireAsync(key, TimeSpan.FromSeconds(windowSec));
        }
        return (count <= limit, count);
    }
}
