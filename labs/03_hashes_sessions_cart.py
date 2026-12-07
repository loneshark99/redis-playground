"""
Lab 03: Hashes — User Sessions, Shopping Cart & Memory vs JSON String

System Design interview topics covered:
  1. Partial updates (HSET / HINCRBY) vs Read-Modify-Write race conditions on JSON strings
  2. Memory efficiency of Redis Hashes (listpack encoding) vs serialized JSON strings
"""

import json

import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)


def demo_shopping_cart() -> None:
    cart_key = "lab03:cart:user_101"
    r.delete(cart_key)

    # Add items and atomically increment quantities without fetching the whole cart
    r.hset(cart_key, mapping={"sku:laptop": 1, "sku:mouse": 2, "sku:usb_hub": 1})
    r.hincrby(cart_key, "sku:mouse", 1)  # atomic +1, safe under concurrent tabs!
    r.hdel(cart_key, "sku:usb_hub")
    r.expire(cart_key, 3600)

    print(f"  Cart contents: {r.hgetall(cart_key)}")
    print(f"  Encoding: {r.object('encoding', cart_key)} | TTL: {r.ttl(cart_key)}s")


def demo_memory_comparison() -> None:
    hash_key = "lab03:profile:hash:1"
    json_key = "lab03:profile:json:1"
    r.delete(hash_key, json_key)

    profile = {
        "user_id": "10042",
        "username": "yash_dev",
        "email": "yash@example.com",
        "tier": "enterprise",
        "region": "us-west-2",
        "login_count": "148",
        "last_ip": "192.168.1.42",
    }

    r.hset(hash_key, mapping=profile)
    r.set(json_key, json.dumps(profile))

    hash_mem = r.memory_usage(hash_key)
    json_mem = r.memory_usage(json_key)

    print(f"  Hash key -> encoding={r.object('encoding', hash_key):<10} memory={hash_mem} bytes")
    print(f"  JSON key -> encoding={r.object('encoding', json_key):<10} memory={json_mem} bytes")

    # Partial update on Hash = 1 atomic command, only sends the changed field over the network
    r.hincrby(hash_key, "login_count", 1)
    print(f"  Atomic HINCRBY login_count -> {r.hget(hash_key, 'login_count')}")


if __name__ == "__main__":
    print("=== 1. Shopping Cart (Hashes + Atomic HINCRBY) ===")
    demo_shopping_cart()

    print("\n=== 2. Hash vs JSON String (Memory & Partial Updates) ===")
    demo_memory_comparison()

    print("\nInterview talking points:")
    print("  - Hashes avoid Read-Modify-Write race conditions when two services update different fields simultaneously.")
    print("  - Small hashes use compact 'listpack' encoding (low pointer overhead); large hashes convert to 'hashtable'.")
    print("  - Bonus (Redis 7.4+): HEXPIRE lets you set per-field TTLs inside a Hash (great for feature flags/sessions).")
