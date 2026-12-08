using RedisPlayground.Experiments;
using RedisPlayground.Labs;

var runners = new Dictionary<string, (string Description, Func<Task> Run)>(StringComparer.OrdinalIgnoreCase)
{
    ["lab01"] = ("Strings: Cache-Aside, Distributed Lock (Lua), Fixed-Window Rate Limiter", Lab01_StringsCacheLockRateLimit.RunAsync),
    ["lab02"] = ("Sorted Sets: Real-Time Leaderboard & Atomic Sliding-Window Rate Limiter", Lab02_SortedSetsLeaderboardSlidingWindow.RunAsync),
    ["lab03"] = ("Hashes: Shopping Cart & Memory vs JSON String", Lab03_HashesSessionsCart.RunAsync),
    ["lab04"] = ("Messaging: Lists vs Pub/Sub vs Streams Consumer Groups", Lab04_ListsPubSubStreams.RunAsync),
    ["lab05"] = ("Counting at Scale: Sets vs Bitmaps vs HyperLogLog (50k users)", Lab05_SetsBitmapsHll.RunAsync),
    ["lab06"] = ("Geo Indexes (Nearby Drivers) & Bloom Filters (Cache Penetration)", Lab06_GeoBloom.RunAsync),
    ["exp01"] = ("Eviction Policies & 5 MB Memory Cap (requires --profile eviction)", Exp01_EvictionMemory.RunAsync),
    ["exp03"] = ("Benchmark: Sequential vs Pipelining (IBatch) vs Lua + SCAN", Exp03_PipeliningAndLua.RunAsync),
    ["exp04"] = ("Primary-Replica Replication & WAIT (requires --profile replication)", Exp04_ReplicationFailover.RunAsync),
};

if (args.Length == 0 || args[0] is "-h" or "--help")
{
    Console.WriteLine("Redis Playground (.NET 8 + StackExchange.Redis)");
    Console.WriteLine("Usage: dotnet run -- <target>\n");
    Console.WriteLine("Targets:");
    foreach (var (key, (desc, _)) in runners)
    {
        Console.WriteLine($"  {key,-8} {desc}");
    }
    Console.WriteLine($"  {"labs",-8} Run all 6 core labs (lab01..lab06)");
    return 0;
}

string target = args[0];

if (target.Equals("labs", StringComparison.OrdinalIgnoreCase))
{
    foreach (var key in new[] { "lab01", "lab02", "lab03", "lab04", "lab05", "lab06" })
    {
        Console.WriteLine($"\n==================== {key.ToUpperInvariant()} ====================");
        await runners[key].Run();
    }
    return 0;
}

if (!runners.TryGetValue(target, out var selected))
{
    Console.Error.WriteLine($"Unknown target '{target}'. Run `dotnet run` with no arguments to see available targets.");
    return 1;
}

await selected.Run();
return 0;
