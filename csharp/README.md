# Redis Playground — C# (.NET 8 + `StackExchange.Redis`)

C# port of all Redis System Design interview labs and experiments, built on **.NET 8** and **[`StackExchange.Redis`](https://stackexchange.github.io/StackExchange.Redis/)** (the industry-standard .NET Redis client).

> **Note:** The folder is named `csharp/` rather than `c#/` to avoid `#` path-escaping issues in MSBuild / `dotnet` tooling and URLs.

## Prerequisites

1. Start Redis Stack from the repository root:
   ```bash
   docker compose up -d
   ```
2. Ensure the .NET 8 SDK is installed (`dotnet --version`).

## Running the Labs & Experiments

```bash
cd csharp

# Show all available targets
dotnet run

# Run all 6 core data structure labs in sequence
dotnet run -- labs

# Or run any individual lab / experiment
dotnet run -- lab01   # Strings: Cache-Aside, Distributed Lock (Lua), Fixed-Window Rate Limiter
dotnet run -- lab02   # Sorted Sets: Leaderboard & Sliding-Window Rate Limiter
dotnet run -- lab03   # Hashes: Shopping Cart & Memory vs JSON String
dotnet run -- lab04   # Lists vs Pub/Sub vs Streams Consumer Groups
dotnet run -- lab05   # Sets vs Bitmaps vs HyperLogLog (50k users MEMORY USAGE)
dotnet run -- lab06   # Geo Indexes (Nearby Drivers) & Bloom Filters (BF.*)
dotnet run -- exp03   # Benchmark: Sequential vs Pipelining (IBatch) vs Lua + SCAN
```

### Optional Docker Profile Experiments
```bash
# Experiment 01 — Eviction policies on a 5 MB capped Redis (:6380)
docker compose -f ../docker-compose.experiments.yml --profile eviction up -d
dotnet run -- exp01

# Experiment 02 — RDB vs AOF hard crash test (Docker bash script, language-agnostic)
../experiments/02_persistence_crash_test.sh

# Experiment 04 — Primary + 2 Replicas (:6381-:6383)
docker compose -f ../docker-compose.experiments.yml --profile replication up -d
dotnet run -- exp04
```

## .NET-Specific Redis Interview Tips

- **Share one `IConnectionMultiplexer` as a Singleton:** Creating a new `ConnectionMultiplexer` per HTTP request is the #1 .NET Redis anti-pattern—it's thread-safe and designed to multiplex all concurrent calls over a single TCP connection.
- **No `BRPOP` in `StackExchange.Redis`:** Because all callers share one multiplexed TCP connection, blocking commands (`BRPOP`/`BLPOP`) would block other callers on the same connection. Use polling/backoff, Redis Streams, or a dedicated connection if you truly need blocking pops.
- **Pipelining via `db.CreateBatch()`:** Queue multiple `*Async` operations on an `IBatch`, call `batch.Execute()`, and `await Task.WhenAll(...)` to collapse N network round-trips into 1.
- **Admin commands (`FLUSHDB`, `INFO`, `CONFIG`):** Require `allowAdmin=true` in the connection string.
