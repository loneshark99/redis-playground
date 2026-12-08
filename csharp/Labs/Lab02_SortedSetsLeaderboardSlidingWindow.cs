using StackExchange.Redis;

namespace RedisPlayground.Labs;

/// <summary>
/// Lab 02: Sorted Sets (ZSET) — Real-Time Leaderboard & Sliding-Window Rate Limiter
///
/// System Design interview topics covered:
///   1. Real-time gaming leaderboard: O(log N) updates & rank queries via skip list + hash table
///   2. Atomic Sliding-Window Log Rate Limiter using ZREMRANGEBYSCORE + ZCARD + ZADD in Lua
/// </summary>
public static class Lab02_SortedSetsLeaderboardSlidingWindow
{
    private const string SlidingWindowLua = """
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
        """;

    public static async Task RunAsync()
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
        var db = mux.GetDatabase();

        Console.WriteLine("=== 1. Real-Time Leaderboard (ZSET) ===");
        await DemoLeaderboardAsync(db);

        Console.WriteLine("\n=== 2. Atomic Sliding-Window Rate Limiter (5 req / 2s) ===");
        await db.KeyDeleteAsync("cs:lab02:sliding_rl:user_7");

        for (int i = 1; i <= 7; i++)
        {
            var (allowed, count) = await AllowSlidingWindowAsync(db, "user_7", limit: 5, windowMs: 2000);
            Console.WriteLine($"  Burst req #{i}: allowed={allowed} (in-window={count})");
            await Task.Delay(100);
        }

        Console.WriteLine("  Waiting 2.1s for window to slide...");
        await Task.Delay(2100);
        var after = await AllowSlidingWindowAsync(db, "user_7", limit: 5, windowMs: 2000);
        Console.WriteLine($"  After window slides: allowed={after.Allowed} (in-window={after.Count})");

        Console.WriteLine("\nInterview talking points:");
        Console.WriteLine("  - ZSET complexity: O(log N) insert/rank, O(log N + K) range query.");
        Console.WriteLine("  - Sliding-window log trade-off: Exact (no boundary burst), but stores 1 entry per request -> high memory at high QPS.");
        Console.WriteLine("  - For very high QPS, discuss Token Bucket or Sliding-Window Counter (O(1) memory per user).");
    }

    private static async Task DemoLeaderboardAsync(IDatabase db)
    {
        const string key = "cs:lab02:leaderboard:global";
        await db.KeyDeleteAsync(key);

        await db.SortedSetAddAsync(key, new SortedSetEntry[]
        {
            new("alice", 1500),
            new("bob", 2400),
            new("charlie", 1950),
            new("diana", 3100),
            new("eve", 2750)
        });

        // Atomic score increment when alice wins a match
        double newScore = await db.SortedSetIncrementAsync(key, "alice", 1700);
        Console.WriteLine($"  Alice won +1700 pts -> new score: {newScore:F0}");

        // Top 3 players (highest score first)
        var top3 = await db.SortedSetRangeByRankWithScoresAsync(key, 0, 2, Order.Descending);
        Console.WriteLine("  Top 3 Leaderboard:");
        for (int i = 0; i < top3.Length; i++)
        {
            Console.WriteLine($"    #{i + 1} {top3[i].Element,-10} {top3[i].Score:F0}");
        }

        // Query a single user's rank in O(log N)
        long? bobRank = await db.SortedSetRankAsync(key, "bob", Order.Descending);
        var encoding = await db.ExecuteAsync("OBJECT", "ENCODING", key);
        var memory = await db.ExecuteAsync("MEMORY", "USAGE", key);
        Console.WriteLine($"  Bob's rank: #{bobRank + 1} (0-indexed: {bobRank})");
        Console.WriteLine($"  Internal encoding: {encoding} | Memory: {memory} bytes");
    }

    private static async Task<(bool Allowed, long Count)> AllowSlidingWindowAsync(
        IDatabase db, string userId, int limit = 5, int windowMs = 2000)
    {
        var key = $"cs:lab02:sliding_rl:{userId}";
        long nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var member = $"{nowMs}-{Guid.NewGuid():N}"[..22];

        var result = (RedisResult[]?)await db.ScriptEvaluateAsync(
            SlidingWindowLua,
            keys: new RedisKey[] { key },
            values: new RedisValue[] { nowMs, windowMs, limit, member }
        );

        bool allowed = (int)result![0] == 1;
        long count = (long)result[1];
        return (allowed, count);
    }
}
