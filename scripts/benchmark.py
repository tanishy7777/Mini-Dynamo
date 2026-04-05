#!/usr/bin/env python3
import argparse
import concurrent.futures
import json
import random
import statistics
import time
import urllib.error
import urllib.request


def request(method, url, payload=None, timeout=2.0):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            ok = 200 <= resp.status < 300
            return ok, (time.perf_counter() - start) * 1000, json.loads(body or b"{}")
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        return False, (time.perf_counter() - start) * 1000, {"error": str(exc)}


def percentile(values, pct):
    if not values:
        return 0.0
    values = sorted(values)
    idx = min(len(values) - 1, int(len(values) * pct / 100))
    return values[idx]


def main():
    parser = argparse.ArgumentParser(description="Mini-Dynamo mixed workload benchmark")
    parser.add_argument("--nodes", default="http://localhost:8081,http://localhost:8082,http://localhost:8083")
    parser.add_argument("--ops", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--write-ratio", type=float, default=0.2)
    parser.add_argument("--keys", type=int, default=200)
    args = parser.parse_args()

    nodes = [n.strip().rstrip("/") for n in args.nodes.split(",") if n.strip()]

    def one_op(i):
        node = random.choice(nodes)
        key = f"bench-{random.randrange(args.keys)}"
        if random.random() < args.write_ratio:
            return request("PUT", f"{node}/kv/{key}", {"value": f"value-{i}"})
        return request("GET", f"{node}/kv/{key}")

    start = time.perf_counter()
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        for result in pool.map(one_op, range(args.ops)):
            results.append(result)
    elapsed = time.perf_counter() - start
    latencies = [r[1] for r in results]
    success = sum(1 for ok, _, _ in results if ok)
    conflicts = sum(1 for ok, _, body in results if ok and body.get("conflict"))

    report = {
        "ops": args.ops,
        "success": success,
        "success_rate": round(success / args.ops, 4),
        "rps": round(args.ops / elapsed, 2),
        "p50_ms": round(statistics.median(latencies), 2) if latencies else 0,
        "p95_ms": round(percentile(latencies, 95), 2),
        "p99_ms": round(percentile(latencies, 99), 2),
        "conflicts": conflicts,
    }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
