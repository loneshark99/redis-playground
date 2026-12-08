using StackExchange.Redis;

namespace RedisPlayground.Experiments;

/// <summary>
/// Experiment 01: Eviction Policies & Memory Pressure (5 MB Capped Redis)
///
/// Prerequisites:
///   docker compose -f docker-compose.experiments.yml --profile eviction up -d
///
/// What you'll observe:
///   1. Under `allkeys-lfu`, writing >5 MB of data automatically evicts cold keys
///      while frequently read hot keys survive.
///   2. Under `noeviction`, Redis rejects writes with `OOM command not allowed` once full.
/// </summary>
public static class Exp01_EvictionMemory
{
    public static async Task RunAsync()
    {
        ConnectionMultiplexer mux;
        try
        {
            mux = await ConnectionMultiplexer.ConnectAsync("localhost:6380,allowAdmin=true,connectTimeout=2000");
        }
        catch (RedisConnectionException)
        {
            Console.WriteLine("Could not connect to redis-eviction-lab on port 6380.");
            Console.WriteLine("Start it first from the repo root with:");
            Console.WriteLine("  docker compose -f docker-compose.experiments.yml --profile eviction up -d");
            return;
        }

        await using (mux)
        {
            var db = mux.GetDatabase();
            var server = mux.GetServer("localhost", 6380);

            await server.FlushDatabaseAsync();
            await server.ConfigSetAsync("maxmemory-policy", "allkeys-lfu");

            string payload = new('x', 10_000); // ~10 KB per key
            Console.WriteLine("=== Phase 1: Writing 700 x 10 KB (~7 MB) into a 5 MB Redis (allkeys-lfu) ===");

            // Seed a "hot" key and read it frequently so LFU keeps it alive under eviction
            await db.StringSetAsync("hot_key", payload);
            for (int r = 0; r < 50; r++)
            {
                await db.StringGetAsync("hot_key");
            }

            for (int i = 0; i < 700; i++)
            {
                await db.StringSetAsync($"cold:{i}", payload);
                if (i % 10 == 0)
                {
                    await db.StringGetAsync("hot_key"); // boost frequency of hot_key
                }
            }

            var memInfo = (await server.InfoAsync("memory"))
                .SelectMany(g => g)
                .ToDictionary(kv => kv.Key, kv => kv.Value);
            var statsInfo = (await server.InfoAsync("stats"))
                .SelectMany(g => g)
                .ToDictionary(kv => kv.Key, kv => kv.Value);

            Console.WriteLine($"  used_memory_human : {memInfo["used_memory_human"]} / maxmemory={memInfo["maxmemory_human"]}");
            Console.WriteLine($"  evicted_keys      : {statsInfo["evicted_keys"]}");
            Console.WriteLine($"  keys remaining    : {await server.DatabaseSizeAsync()} (out of 701 written)");
            Console.WriteLine($"  hot_key survived? : {await db.KeyExistsAsync("hot_key")}");
            Console.WriteLine($"  cold:0 survived?  : {await db.KeyExistsAsync("cold:0")}");

            Console.WriteLine("\n=== Phase 2: Switching policy live to 'noeviction' ===");
            await server.ConfigSetAsync("maxmemory-policy", "noeviction");
            try
            {
                for (int i = 0; i < 50; i++)
                {
                    await db.StringSetAsync($"overflow:{i}", payload);
                }
                Console.WriteLine("  Writes succeeded (memory wasn't quite full yet).");
            }
            catch (RedisServerException ex)
            {
                Console.WriteLine($"  Caught expected error: {ex.Message}");
            }
            finally
            {
                await server.ConfigSetAsync("maxmemory-policy", "allkeys-lru");
            }

            Console.WriteLine("\nInterview talking points:");
            Console.WriteLine("  - Use `allkeys-lru` / `allkeys-lfu` when Redis is a pure cache.");
            Console.WriteLine("  - Use `volatile-lru` when mixing persistent keys (no TTL) + cache keys (with TTL).");
            Console.WriteLine("  - Redis LRU is approximated (samples N random keys, default 5) for O(1) speed and low memory.");
        }
    }
}
