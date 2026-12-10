import argparse
import json
import statistics
import time
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

KITCHEN_DONE = {"ACCEPTED", "CANCELLED", "PAID", "PAYMENT_FAILED", "ON_THE_WAY", "DELIVERED"}


def call(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status, json.loads(r.read())


def place_order(api, customer, dish):
    started = time.perf_counter()
    try:
        status, _ = call("POST", f"{api}/orders",
                         {"customer": customer, "address": "Almaty, Abay 10", "items": [{"dish": dish, "qty": 1}]},
                         {"Idempotency-Key": str(uuid.uuid4())})
    except Exception:
        status = 0
    return status, (time.perf_counter() - started) * 1000


def percentile(values, p):
    values = sorted(values)
    return values[min(len(values) - 1, int(len(values) * p / 100))]


def main():
    parser = argparse.ArgumentParser(description="Load test: many orders at once, then watch the kitchen catch up")
    parser.add_argument("--orders", type=int, default=60)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--dish", default="burger")
    parser.add_argument("--api", default="http://localhost:8000")
    parser.add_argument("--payments", default="http://localhost:8001")
    args = parser.parse_args()
    customer = f"load-{uuid.uuid4().hex[:6]}"

    call("POST", f"{args.payments}/wallets/{customer}/topup", {"amount": args.orders * 5000})
    print(f"customer {customer}: wallet topped up, sending {args.orders} orders with {args.concurrency} parallel clients")

    started = time.perf_counter()
    with ThreadPoolExecutor(args.concurrency) as pool:
        results = list(pool.map(lambda _: place_order(args.api, customer, args.dish), range(args.orders)))
    api_seconds = time.perf_counter() - started
    latencies = [ms for code, ms in results if code == 201]
    errors = sum(1 for code, _ in results if code != 201)

    print("\n=== API (synchronous part: save order + outbox row)")
    print(f"accepted {len(latencies)}/{args.orders} in {api_seconds:.2f} s -> throughput {len(latencies) / api_seconds:.0f} orders/s")
    if latencies:
        print(f"latency ms: p50 {statistics.median(latencies):.0f} | p95 {percentile(latencies, 95):.0f} | "
              f"p99 {percentile(latencies, 99):.0f} | max {max(latencies):.0f}")
    print(f"errors: {errors}")

    print("\n=== Asynchronous part: the kitchen reserves dishes (watch consumer lag in Kafka UI)")
    while True:
        _, orders = call("GET", f"{args.api}/orders?customer={customer}&limit={args.orders}")
        statuses = Counter(o["status"] for o in orders)
        done = sum(n for s, n in statuses.items() if s in KITCHEN_DONE)
        elapsed = time.perf_counter() - started
        print(f"{elapsed:6.1f} s  kitchen finished {done}/{args.orders}  {dict(statuses)}")
        if done >= args.orders:
            break
        time.sleep(3)
    print(f"\nall orders went through the kitchen in {elapsed:.1f} s -> {args.orders / elapsed:.2f} orders/s end-to-end")
    print("final statuses:", dict(statuses))


if __name__ == "__main__":
    main()
