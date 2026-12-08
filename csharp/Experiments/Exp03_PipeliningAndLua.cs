using System.Diagnostics;
using StackExchange.Redis;

namespace RedisPlayground.Experiments;

/// <summary>
/// Experiment 03: Network RTT, Pipelining (IBatch), Lua Scripts & Safe SCAN
///
/// System Design interview topics covered:
///   1. Why network round-trip time (RTT) dominates Redis latency, not Redis CPU
///   2. Comparing 1,000 sequential commands vs. Pipelining (IBatch) vs. Server-side Lua script
///   3. Safe key iteration with SCAN (cursor-based, non-blocking) instead of `KEYS *`
/// </summary>
public static class Exp03_PipeliningAndLua
{
    private const int N = 1_000;

    private const string LuaIncrN = """
        for i = 1, tonumber(ARGV[1]) do
            redis.call("INCR", KEYS[1])
        end
        return redis.call("GET", KEYS[1])
        """;

    public static async Task RunAsync()
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
        var db = mux.GetDatabase();

        // Warm up connection / JIT before timing
        await db.PingAsync();

        Console.WriteLine($"=== Benchmarking {N:N0} INCR operations ===");
        double tSeq = await BenchSequentialAsync(db);
        double tPipe = await BenchPipelinedAsync(db);
        double tLua = await BenchLuaAsync(db);

        Console.WriteLine($"  1. Sequential ({N} round-trips) : {tSeq,7:F2} ms ({N / (tSeq / 1000.0):N0} ops/sec)");
        Console.WriteLine($"  2. Pipelined  (1 round-trip)     : {tPipe,7:F2} ms ({tSeq / tPipe:F1}x faster)");
        Console.WriteLine($"  3. Lua script (1 round-trip)     : {tLua,7:F2} ms ({tSeq / tLua:F1}x faster)");

        Console.WriteLine("\n=== Safe Key Iteration (SCAN vs KEYS *) ===");
        await DemoScanAsync(db);

        Console.WriteLine("\nInterview talking points:");
        Console.WriteLine("  - Redis executes commands on a single-threaded event loop -> one slow command (`KEYS *`, huge `HGETALL`) blocks ALL clients.");
        Console.WriteLine("  - Pipelining (`db.CreateBatch()`) batches commands to eliminate RTT overhead (NOT atomic—other clients can interleave).");
        Console.WriteLine("  - Lua (`EVAL`/`EVALSHA`) IS atomic & eliminates RTT, but keep Lua scripts short so they don't block the event loop.");
    }

    private static async Task<double> BenchSequentialAsync(IDatabase db)
    {
        const string key = "cs:exp03:counter:seq";
        await db.KeyDeleteAsync(key);
        var sw = Stopwatch.StartNew();
        for (int i = 0; i < N; i++)
        {
            await db.StringIncrementAsync(key);
        }
        sw.Stop();
        return sw.Elapsed.TotalMilliseconds;
    }

    private static async Task<double> BenchPipelinedAsync(IDatabase db)
    {
        const string key = "cs:exp03:counter:pipe";
        await db.KeyDeleteAsync(key);
        var sw = Stopwatch.StartNew();
        var batch = db.CreateBatch();
        var tasks = new Task<long>[N];
        for (int i = 0; i < N; i++)
        {
            tasks[i] = batch.StringIncrementAsync(key);
        }
        batch.Execute();
        await Task.WhenAll(tasks);
        sw.Stop();
        return sw.Elapsed.TotalMilliseconds;
    }

    private static async Task<double> BenchLuaAsync(IDatabase db)
    {
        const string key = "cs:exp03:counter:lua";
        await db.KeyDeleteAsync(key);
        var sw = Stopwatch.StartNew();
        await db.ScriptEvaluateAsync(
            LuaIncrN,
            keys: new RedisKey[] { key },
            values: new RedisValue[] { N }
        );
        sw.Stop();
        return sw.Elapsed.TotalMilliseconds;
    }

    private static async Task DemoScanAsync(IDatabase db)
    {
        var batch = db.CreateBatch();
        var tasks = new Task[50];
        for (int i = 0; i < 50; i++)
        {
            tasks[i] = batch.StringSetAsync($"cs:exp03:scan_item:{i}", i, TimeSpan.FromMinutes(5));
        }
        batch.Execute();
        await Task.WhenAll(tasks);

        var found = new HashSet<string>();
        string cursor = "0";
        int iterations = 0;
        do
        {
            var res = (RedisResult[]?)await db.ExecuteAsync("SCAN", cursor, "MATCH", "cs:exp03:scan_item:*", "COUNT", 15);
            cursor = (string)res![0]!;
            var keys = (RedisResult[]?)res[1];
            foreach (var k in keys!) found.Add((string)k!);
            iterations++;
        } while (cursor != "0");

        Console.WriteLine($"  SCAN found {found.Count} keys across {iterations} incremental non-blocking calls.");
    }
}
