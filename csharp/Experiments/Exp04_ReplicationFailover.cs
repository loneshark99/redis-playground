using StackExchange.Redis;

namespace RedisPlayground.Experiments;

/// <summary>
/// Experiment 04: Primary-Replica Replication & Read Scaling
///
/// Prerequisites:
///   docker compose -f docker-compose.experiments.yml --profile replication up -d
///
/// What you'll observe:
///   1. Writes go to Primary (:6381) and replicate asynchronously to Replicas (:6382, :6383).
///   2. Replicas reject write commands by default (replica-read-only = yes).
///   3. Inspecting `INFO replication` shows connected replicas and replication offsets.
/// </summary>
public static class Exp04_ReplicationFailover
{
    public static async Task RunAsync()
    {
        ConnectionMultiplexer primaryMux, replica1Mux, replica2Mux;
        try
        {
            primaryMux = await ConnectionMultiplexer.ConnectAsync("localhost:6381,allowAdmin=true,connectTimeout=2000");
            replica1Mux = await ConnectionMultiplexer.ConnectAsync("localhost:6382,connectTimeout=2000");
            replica2Mux = await ConnectionMultiplexer.ConnectAsync("localhost:6383,connectTimeout=2000");
        }
        catch (RedisConnectionException)
        {
            Console.WriteLine("Could not connect to replication containers on ports 6381-6383.");
            Console.WriteLine("Start them first from the repo root with:");
            Console.WriteLine("  docker compose -f docker-compose.experiments.yml --profile replication up -d");
            return;
        }

        await using (primaryMux)
        await using (replica1Mux)
        await using (replica2Mux)
        {
            var primary = primaryMux.GetDatabase();
            var replica1 = replica1Mux.GetDatabase();
            var replica2 = replica2Mux.GetDatabase();

            Console.WriteLine("=== 1. Write to Primary (:6381) & Read from Replicas (:6382, :6383) ===");
            var val = $"replicated-at-{DateTimeOffset.UtcNow.ToUnixTimeSeconds()}";
            await primary.StringSetAsync("cs:exp04:greeting", val);

            // WAIT blocks until at least 2 replicas acknowledge the write (up to 3000ms)
            long acked = (long)await primary.ExecuteAsync("WAIT", 2, 3000);
            Console.WriteLine($"  WAIT confirmed replication to {acked} replicas.");

            Console.WriteLine($"  Primary   (:6381) -> {await primary.StringGetAsync("cs:exp04:greeting")}");
            Console.WriteLine($"  Replica 1 (:6382) -> {await replica1.StringGetAsync("cs:exp04:greeting")}");
            Console.WriteLine($"  Replica 2 (:6383) -> {await replica2.StringGetAsync("cs:exp04:greeting")}");

            Console.WriteLine("\n=== 2. Attempting a Write Directly on Replica 1 ===");
            try
            {
                await replica1.StringSetAsync("cs:exp04:illegal", "nope");
            }
            catch (RedisException ex)
            {
                // StackExchange.Redis inspects node roles and blocks writes to replicas automatically!
                Console.WriteLine($"  Expected read-only rejection: {ex.Message.Split(',')[0]}");
            }

            Console.WriteLine("\n=== 3. Replication Topology (INFO replication on Primary) ===");
            var primaryServer = primaryMux.GetServer("localhost", 6381);
            var replInfo = (await primaryServer.InfoAsync("replication"))
                .SelectMany(g => g)
                .ToDictionary(kv => kv.Key, kv => kv.Value);

            Console.WriteLine($"  role               : {replInfo["role"]}");
            Console.WriteLine($"  connected_slaves   : {replInfo["connected_slaves"]}");
            Console.WriteLine($"  master_repl_offset : {replInfo["master_repl_offset"]}");

            Console.WriteLine("\nTry manual failover yourself in a terminal:");
            Console.WriteLine("  docker stop redis-primary-lab");
            Console.WriteLine("  docker exec redis-replica-1-lab redis-cli REPLICAOF NO ONE");
            Console.WriteLine("  (In production, Redis Sentinel automates this failover via quorum voting.)");

            Console.WriteLine("\nInterview talking points:");
            Console.WriteLine("  - Replication is ASYNCHRONOUS -> great for read scaling, but a primary crash can lose un-replicated writes.");
            Console.WriteLine("  - High Availability (HA): Redis Sentinel monitors primaries and promotes a replica automatically.");
            Console.WriteLine("  - Horizontal Write/Memory Scaling: Redis Cluster shards across 16,384 hash slots; use {hash_tags} for multi-key ops.");
        }
    }
}
