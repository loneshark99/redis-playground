using StackExchange.Redis;

namespace RedisPlayground.Labs;

/// <summary>
/// Lab 05: Sets, Bitmaps & HyperLogLog — DAU Counting & Mutual Friends at Scale
///
/// System Design interview topics covered:
///   1. Sets (SADD / SINTER): Exact unique tracking + mutual friends / common tags
///   2. Bitmaps (SETBIT / BITCOUNT / BITOP): 1 bit per integer user ID -> retention (Day 1 AND Day 2)
///   3. HyperLogLog (PFADD / PFCOUNT): ~12 KB fixed memory for BILLIONS of unique items (~0.81% std error)
///   4. Real MEMORY USAGE comparison across all 3 structures for 50,000 users!
/// </summary>
public static class Lab05_SetsBitmapsHll
{
    public static async Task RunAsync()
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
        var db = mux.GetDatabase();

        Console.WriteLine("=== 1. Sets (Mutual Friends) ===");
        await DemoMutualFriendsAsync(db);

        Console.WriteLine("\n=== 2. DAU Counting: Set vs Bitmap vs HyperLogLog ===");
        await DemoDauMemoryTradeoffAsync(db, numUsers: 50_000);

        Console.WriteLine("\nInterview talking points:");
        Console.WriteLine("  - Set: Need membership checks (SISMEMBER) or arbitrary string IDs, but O(N) memory (~several MB per 100k users).");
        Console.WriteLine("  - Bitmap: Amazing for dense integer user IDs + fast BITOP AND/OR retention analytics; beware sparse huge offsets!");
        Console.WriteLine("  - HyperLogLog: Always <= ~12 KB even for 100M+ unique visitors, supports PFMERGE across days, ~0.81% error,");
        Console.WriteLine("    but CANNOT answer 'was user X seen?' (cardinality only).");
    }

    private static async Task DemoMutualFriendsAsync(IDatabase db)
    {
        const string aliceKey = "cs:lab05:friends:alice";
        const string bobKey = "cs:lab05:friends:bob";
        await db.KeyDeleteAsync(new RedisKey[] { aliceKey, bobKey });

        await db.SetAddAsync(aliceKey, new RedisValue[] { "charlie", "diana", "eve", "frank" });
        await db.SetAddAsync(bobKey, new RedisValue[] { "diana", "frank", "grace" });

        var mutual = await db.SetCombineAsync(SetOperation.Intersect, aliceKey, bobKey);
        var sorted = mutual.Select(x => x.ToString()).OrderBy(x => x);
        Console.WriteLine($"  Alice & Bob mutual friends (SINTER): [{string.Join(", ", sorted)}]");
    }

    private static async Task DemoDauMemoryTradeoffAsync(IDatabase db, int numUsers)
    {
        const string setKey = "cs:lab05:dau:set:2026-12-07";
        const string bmpKey = "cs:lab05:dau:bitmap:2026-12-07";
        const string bmpDay2 = "cs:lab05:dau:bitmap:2026-12-08";
        const string bmpBoth = "cs:lab05:dau:bitmap:retained";
        const string hllKey = "cs:lab05:dau:hll:2026-12-07";

        await db.KeyDeleteAsync(new RedisKey[] { setKey, bmpKey, bmpDay2, bmpBoth, hllKey });

        Console.WriteLine($"  Inserting {numUsers:N0} unique user IDs into Set, Bitmap, and HyperLogLog (batched)...");
        const int batchSize = 5_000;

        for (int start = 0; start < numUsers; start += batchSize)
        {
            int end = Math.Min(start + batchSize, numUsers);
            var userIds = Enumerable.Range(start, end - start)
                .Select(uid => (RedisValue)$"user:{uid}")
                .ToArray();

            var batch = db.CreateBatch();
            var tasks = new List<Task>
            {
                batch.SetAddAsync(setKey, userIds),
                batch.HyperLogLogAddAsync(hllKey, userIds)
            };
            for (int uid = start; uid < end; uid++)
            {
                tasks.Add(batch.StringSetBitAsync(bmpKey, uid, true));
            }
            batch.Execute();
            await Task.WhenAll(tasks);
        }

        // Simulate Day 2 logins (users 25,000..49,999 returned -> 50% Day-2 retention)
        for (int start = numUsers / 2; start < numUsers; start += batchSize)
        {
            int end = Math.Min(start + batchSize, numUsers);
            var batch = db.CreateBatch();
            var tasks = new List<Task>();
            for (int uid = start; uid < end; uid++)
            {
                tasks.Add(batch.StringSetBitAsync(bmpDay2, uid, true));
            }
            batch.Execute();
            await Task.WhenAll(tasks);
        }

        // Bitwise AND gives exact count of users active on BOTH days!
        await db.StringBitOperationAsync(Bitwise.And, bmpBoth, bmpKey, bmpDay2);
        long retained = await db.StringBitCountAsync(bmpBoth);

        long setCount = await db.SetLengthAsync(setKey);
        long bmpCount = await db.StringBitCountAsync(bmpKey);
        long hllCount = await db.HyperLogLogLengthAsync(hllKey);

        long setMem = (long)await db.ExecuteAsync("MEMORY", "USAGE", setKey);
        long bmpMem = (long)await db.ExecuteAsync("MEMORY", "USAGE", bmpKey);
        long hllMem = (long)await db.ExecuteAsync("MEMORY", "USAGE", hllKey);

        double errPct = Math.Abs(hllCount - numUsers) / (double)numUsers * 100.0;

        Console.WriteLine("\n  Structure    | Count     | Exact? | Memory Usage");
        Console.WriteLine("  -------------|-----------|--------|------------------");
        Console.WriteLine($"  Set          | {setCount,-9:N0} | Yes    | {setMem,10:N0} bytes ({setMem / 1024.0:F1} KB)");
        Console.WriteLine($"  Bitmap       | {bmpCount,-9:N0} | Yes    | {bmpMem,10:N0} bytes ({bmpMem / 1024.0:F1} KB)");
        Console.WriteLine($"  HyperLogLog  | {hllCount,-9:N0} | ~{errPct:F2}% | {hllMem,10:N0} bytes ({hllMem / 1024.0:F1} KB)");
        Console.WriteLine($"\n  Day-1 AND Day-2 retained users via BITOP AND: {retained:N0}");
    }
}
