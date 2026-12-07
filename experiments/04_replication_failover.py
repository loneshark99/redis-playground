"""
Experiment 04: Primary-Replica Replication & Read Scaling

Prerequisites:
  docker compose -f docker-compose.experiments.yml --profile replication up -d

What you'll observe:
  1. Writes go to Primary (:6381) and replicate asynchronously to Replicas (:6382, :6383).
  2. Replicas reject write commands by default (replica-read-only = yes).
  3. Inspecting `INFO replication` shows connected replicas and replication offsets.
"""

import sys
import time

import redis

primary = redis.Redis(host="localhost", port=6381, decode_responses=True)
replica1 = redis.Redis(host="localhost", port=6382, decode_responses=True)
replica2 = redis.Redis(host="localhost", port=6383, decode_responses=True)


def main() -> None:
    try:
        primary.ping()
        replica1.ping()
        replica2.ping()
    except redis.ConnectionError:
        print("Could not connect to replication containers on ports 6381-6383.")
        print("Start them first with:")
        print("  docker compose -f docker-compose.experiments.yml --profile replication up -d")
        sys.exit(1)

    print("=== 1. Write to Primary (:6381) & Read from Replicas (:6382, :6383) ===")
    val = f"replicated-at-{int(time.time())}"
    primary.set("exp04:greeting", val)
    # WAIT blocks until at least 2 replicas acknowledge the write (up to 3000ms)
    acked = primary.wait(2, 3000)
    print(f"  WAIT confirmed replication to {acked} replicas.")

    print(f"  Primary   (:6381) -> {primary.get('exp04:greeting')}")
    print(f"  Replica 1 (:6382) -> {replica1.get('exp04:greeting')}")
    print(f"  Replica 2 (:6383) -> {replica2.get('exp04:greeting')}")

    print("\n=== 2. Attempting a Write Directly on Replica 1 ===")
    try:
        replica1.set("exp04:illegal", "nope")
    except redis.ReadOnlyError as exc:
        print(f"  Expected ReadOnlyError: {exc}")

    print("\n=== 3. Replication Topology (INFO replication on Primary) ===")
    info = primary.info("replication")
    print(f"  role               : {info['role']}")
    print(f"  connected_slaves   : {info['connected_slaves']}")
    print(f"  master_repl_offset : {info['master_repl_offset']}")

    print("\nTry manual failover yourself in a terminal:")
    print("  docker stop redis-primary-lab")
    print("  docker exec redis-replica-1-lab redis-cli REPLICAOF NO ONE")
    print("  (In production, Redis Sentinel automates this failover via quorum voting.)")

    print("\nInterview talking points:")
    print("  - Replication is ASYNCHRONOUS -> great for read scaling, but a primary crash can lose un-replicated writes.")
    print("  - High Availability (HA): Redis Sentinel monitors primaries and promotes a replica automatically.")
    print("  - Horizontal Write/Memory Scaling: Redis Cluster shards across 16,384 hash slots; use {hash_tags} for multi-key ops.")


if __name__ == "__main__":
    main()
