"""
Lab 04: Lists vs. Pub/Sub vs. Streams — Choosing the Right Redis Messaging Primitive

System Design interview topics covered:
  1. Lists (LPUSH/BRPOP): Simple FIFO work queue (no consumer groups, no replay, pop = delete)
  2. Pub/Sub (PUBLISH/SUBSCRIBE): Fire-and-forget broadcast (offline consumers MISS messages!)
  3. Streams (XADD/XREADGROUP/XACK): Append-only log with persistence, consumer groups, and pending-entry recovery
"""

import threading
import time

import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)


# ---------------------------------------------------------------------------
# 1. Lists as a Simple Work Queue (LPUSH + BRPOP)
# ---------------------------------------------------------------------------
def demo_list_queue() -> None:
    q_key = "lab04:queue:emails"
    r.delete(q_key)

    r.lpush(q_key, "job:welcome_alice", "job:invoice_bob", "job:reset_pw_charlie")
    print(f"  Enqueued 3 jobs into {q_key} (len={r.llen(q_key)})")

    while True:
        item = r.brpop(q_key, timeout=1)
        if item is None:
            break
        _, payload = item
        print(f"  Worker popped & processed: {payload}")
    print("  Notice: Once popped, the message is gone (if the worker crashes mid-job, it's lost unless you use LMOVE/BLMOVE).")


# ---------------------------------------------------------------------------
# 2. Pub/Sub (Fire-and-Forget Broadcast)
# ---------------------------------------------------------------------------
def demo_pubsub() -> None:
    channel = "lab04:chat:room1"
    received: list[str] = []

    # Publish BEFORE subscriber connects -> message is permanently lost!
    subs_count = r.publish(channel, "msg-0 (sent while nobody is listening)")
    print(f"  Published msg-0 to {subs_count} subscribers -> LOST forever")

    pubsub = r.pubsub(ignore_subscribe_messages=True)
    pubsub.subscribe(channel)

    def listener() -> None:
        deadline = time.time() + 1.0
        while time.time() < deadline:
            msg = pubsub.get_message(timeout=0.2)
            if msg and msg["type"] == "message":
                received.append(msg["data"])

    t = threading.Thread(target=listener, daemon=True)
    t.start()
    time.sleep(0.1)

    r.publish(channel, "msg-1 (live)")
    r.publish(channel, "msg-2 (live)")
    t.join()
    pubsub.close()

    print(f"  Online subscriber received: {received}")


# ---------------------------------------------------------------------------
# 3. Streams + Consumer Groups (Kafka-lite inside Redis)
# ---------------------------------------------------------------------------
def demo_streams() -> None:
    stream_key = "lab04:stream:orders"
    group = "order-processors"
    r.delete(stream_key)

    # Producer appends events even BEFORE any consumer group exists (persisted!)
    for order_id in range(101, 105):
        msg_id = r.xadd(stream_key, {"order_id": str(order_id), "amount": str(order_id * 10)}, maxlen=1000)
        print(f"  XADD -> id={msg_id} order_id={order_id}")

    # Create consumer group starting from ID "0" (replay all historical messages)
    r.xgroup_create(stream_key, group, id="0", mkstream=True)

    # Two competing consumers share the workload
    batch_w1 = r.xreadgroup(group, "worker-1", {stream_key: ">"}, count=2)
    batch_w2 = r.xreadgroup(group, "worker-2", {stream_key: ">"}, count=2)

    # worker-1 processes and ACKs its messages
    for _, entries in batch_w1:
        for entry_id, fields in entries:
            print(f"  worker-1 processed & XACKed {entry_id}: {fields}")
            r.xack(stream_key, group, entry_id)

    # worker-2 receives messages but "crashes" BEFORE calling XACK!
    for _, entries in batch_w2:
        for entry_id, fields in entries:
            print(f"  worker-2 received {entry_id} ({fields}) but CRASHED before XACK!")

    pending = r.xpending(stream_key, group)
    print(f"  XPENDING summary -> unacked={pending['pending']}, consumers={pending['consumers']}")
    print("  Another worker can reclaim crashed worker-2's pending messages using XAUTOCLAIM!")


if __name__ == "__main__":
    print("=== 1. Lists (Simple Work Queue) ===")
    demo_list_queue()

    print("\n=== 2. Pub/Sub (Fire-and-Forget) ===")
    demo_pubsub()

    print("\n=== 3. Streams (Persistent Log + Consumer Groups + XACK) ===")
    demo_streams()

    print("\nInterview talking points:")
    print("  - Pub/Sub: Ultra-low-latency fan-out (live notifications/presence), zero durability.")
    print("  - Lists: Simple queue; use BLMOVE to a 'processing' list for basic at-least-once delivery.")
    print("  - Streams: Closest thing to Kafka inside Redis (fan-out via multiple groups, replay, XACK, XAUTOCLAIM),")
    print("    but still bounded by RAM -> choose Kafka/Pulsar for massive multi-day retention & high throughput.")
