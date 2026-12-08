using StackExchange.Redis;

namespace RedisPlayground.Labs;

/// <summary>
/// Lab 04: Lists vs. Pub/Sub vs. Streams — Choosing the Right Redis Messaging Primitive
///
/// System Design interview topics covered:
///   1. Lists (LPUSH/RPOP): Simple FIFO work queue (no consumer groups, no replay, pop = delete)
///   2. Pub/Sub (PUBLISH/SUBSCRIBE): Fire-and-forget broadcast (offline consumers MISS messages!)
///   3. Streams (XADD/XREADGROUP/XACK): Append-only log with persistence, consumer groups, and pending-entry recovery
/// </summary>
public static class Lab04_ListsPubSubStreams
{
    public static async Task RunAsync()
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
        var db = mux.GetDatabase();

        Console.WriteLine("=== 1. Lists (Simple Work Queue) ===");
        await DemoListQueueAsync(db);

        Console.WriteLine("\n=== 2. Pub/Sub (Fire-and-Forget) ===");
        await DemoPubSubAsync(mux);

        Console.WriteLine("\n=== 3. Streams (Persistent Log + Consumer Groups + XACK) ===");
        await DemoStreamsAsync(db);

        Console.WriteLine("\nInterview talking points:");
        Console.WriteLine("  - Pub/Sub: Ultra-low-latency fan-out (live notifications/presence), zero durability.");
        Console.WriteLine("  - Lists: Simple queue; use LMOVE/BLMOVE to a 'processing' list for basic at-least-once delivery.");
        Console.WriteLine("    (.NET tip: StackExchange.Redis omits blocking BRPOP because it multiplexes all callers onto one TCP connection.)");
        Console.WriteLine("  - Streams: Closest thing to Kafka inside Redis (fan-out via multiple groups, replay, XACK, XAUTOCLAIM),");
        Console.WriteLine("    but still bounded by RAM -> choose Kafka/Pulsar for massive multi-day retention & high throughput.");
    }

    private static async Task DemoListQueueAsync(IDatabase db)
    {
        const string qKey = "cs:lab04:queue:emails";
        await db.KeyDeleteAsync(qKey);

        await db.ListLeftPushAsync(qKey, new RedisValue[]
        {
            "job:welcome_alice",
            "job:invoice_bob",
            "job:reset_pw_charlie"
        });
        Console.WriteLine($"  Enqueued 3 jobs into {qKey} (len={await db.ListLengthAsync(qKey)})");

        while (true)
        {
            var item = await db.ListRightPopAsync(qKey);
            if (!item.HasValue) break;
            Console.WriteLine($"  Worker popped & processed: {item}");
        }
        Console.WriteLine("  Notice: Once popped, the message is gone (if the worker crashes mid-job, it's lost unless moved to a processing list).");
    }

    private static async Task DemoPubSubAsync(IConnectionMultiplexer mux)
    {
        var channel = RedisChannel.Literal("cs:lab04:chat:room1");
        var sub = mux.GetSubscriber();
        var received = new List<string>();

        // Publish BEFORE subscriber connects -> message is permanently lost!
        long subsCount = await sub.PublishAsync(channel, "msg-0 (sent while nobody is listening)");
        Console.WriteLine($"  Published msg-0 to {subsCount} subscribers -> LOST forever");

        await sub.SubscribeAsync(channel, (_, msg) =>
        {
            lock (received) received.Add(msg.ToString());
        });

        await sub.PublishAsync(channel, "msg-1 (live)");
        await sub.PublishAsync(channel, "msg-2 (live)");
        await Task.Delay(200);
        await sub.UnsubscribeAsync(channel);

        Console.WriteLine($"  Online subscriber received: [{string.Join(", ", received)}]");
    }

    private static async Task DemoStreamsAsync(IDatabase db)
    {
        const string streamKey = "cs:lab04:stream:orders";
        const string group = "order-processors";
        await db.KeyDeleteAsync(streamKey);

        // Producer appends events even BEFORE any consumer group exists (persisted!)
        for (int orderId = 101; orderId <= 104; orderId++)
        {
            var msgId = await db.StreamAddAsync(
                streamKey,
                new NameValueEntry[]
                {
                    new("order_id", orderId.ToString()),
                    new("amount", (orderId * 10).ToString())
                },
                maxLength: 1000
            );
            Console.WriteLine($"  XADD -> id={msgId} order_id={orderId}");
        }

        // Create consumer group starting from "0-0" (replay all historical messages)
        await db.StreamCreateConsumerGroupAsync(streamKey, group, "0-0", createStream: true);

        // Two competing consumers share the workload
        var batchW1 = await db.StreamReadGroupAsync(streamKey, group, "worker-1", ">", count: 2);
        var batchW2 = await db.StreamReadGroupAsync(streamKey, group, "worker-2", ">", count: 2);

        // worker-1 processes and ACKs its messages
        foreach (var entry in batchW1)
        {
            var fields = string.Join(", ", entry.Values.Select(v => $"{v.Name}={v.Value}"));
            Console.WriteLine($"  worker-1 processed & XACKed {entry.Id}: {{{fields}}}");
            await db.StreamAcknowledgeAsync(streamKey, group, entry.Id);
        }

        // worker-2 receives messages but "crashes" BEFORE calling XACK!
        foreach (var entry in batchW2)
        {
            var fields = string.Join(", ", entry.Values.Select(v => $"{v.Name}={v.Value}"));
            Console.WriteLine($"  worker-2 received {entry.Id} ({{{fields}}}) but CRASHED before XACK!");
        }

        var pending = await db.StreamPendingAsync(streamKey, group);
        var consumers = string.Join(", ", pending.Consumers.Select(c => $"{c.Name}:{c.PendingMessageCount}"));
        Console.WriteLine($"  XPENDING summary -> unacked={pending.PendingMessageCount}, consumers=[{consumers}]");
        Console.WriteLine("  Another worker can reclaim crashed worker-2's pending messages using XAUTOCLAIM!");
    }
}
