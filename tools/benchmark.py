import argparse
import asyncio
import itertools
import json
import math
import os
import platform
import random
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

import httpx

from tools.local_cluster import LocalCluster


def latency_summary(samples: list[float]) -> dict:
    ordered = sorted(samples)

    def percentile(fraction):
        return round(ordered[max(0, math.ceil(len(ordered) * fraction) - 1)] * 1000, 3) if ordered else None

    return {"samples": len(ordered), "p50_ms": percentile(0.5), "p99_ms": percentile(0.99)}


def environment() -> dict:
    return {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "logical_cpus": os.cpu_count(),
        "grpcio": version("grpcio"),
        "fastapi": version("fastapi"),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }


async def run_load(urls: list[str], requests: int, concurrency: int, value_bytes: int) -> dict:
    prefix = f"bench/{uuid.uuid4().hex}"
    payload = {"payload": "x" * value_bytes}
    latencies = {"GET": [], "PUT": []}
    errors = Counter()
    counter = itertools.count()
    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(timeout=5, limits=limits, trust_env=False) as client:
        for index in range(32):
            response = await client.put(f"{urls[index % len(urls)]}/kv/{prefix}/seed/{index}", json={"value": payload})
            response.raise_for_status()

        async def worker(worker_id):
            generator = random.Random(2026 + worker_id)
            while (index := next(counter)) < requests:
                method = "GET" if index % 2 == 0 else "PUT"
                key = f"{prefix}/seed/{generator.randrange(32)}" if method == "GET" else f"{prefix}/write/{index}"
                url = f"{urls[generator.randrange(len(urls))]}/kv/{key}"
                started = time.perf_counter()
                try:
                    response = await client.request(method, url, json={"value": payload} if method == "PUT" else None)
                    if response.status_code != 200:
                        errors[f"HTTP {response.status_code}"] += 1
                    elif response.json()["value"] != payload:
                        errors["value mismatch"] += 1
                    else:
                        latencies[method].append(time.perf_counter() - started)
                except httpx.HTTPError as error:
                    errors[type(error).__name__] += 1

        started = time.perf_counter()
        await asyncio.gather(*(worker(index) for index in range(concurrency)))
        elapsed = time.perf_counter() - started
    all_samples = latencies["GET"] + latencies["PUT"]
    return {
        "environment": environment(),
        "configuration": {
            "requests": requests, "concurrency": concurrency, "payload_string_bytes": value_bytes,
            "read_write_ratio": "50:50", "nodes": len(urls), "warmup_writes": 32,
            "latencies": "Successful HTTP requests only, including client/network time",
        },
        "results": {
            "duration_seconds": round(elapsed, 3),
            "successful_operations": len(all_samples), "errors": dict(errors),
            "throughput_ops_per_second": round(len(all_samples) / elapsed, 2),
            "overall": latency_summary(all_samples),
            "reads": latency_summary(latencies["GET"]), "writes": latency_summary(latencies["PUT"]),
        },
    }


def main():
    parser = argparse.ArgumentParser(description="Measure HTTP throughput and p50/p99 latency")
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--local", action="store_true", help="Launch three temporary durable subprocess nodes")
    target.add_argument("--urls", nargs="+", help="Existing HTTP node URLs")
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--value-bytes", type=int, default=128)
    parser.add_argument("--output", type=Path, default=Path("benchmark-results.local.json"))
    arguments = parser.parse_args()
    if min(arguments.requests, arguments.concurrency, arguments.value_bytes) < 1:
        parser.error("Request count, concurrency, and payload size must be positive")
    if arguments.local:
        with LocalCluster() as cluster:
            report = asyncio.run(run_load(cluster.urls, arguments.requests, arguments.concurrency, arguments.value_bytes))
        report["configuration"]["deployment"] = "Three durable Python subprocesses on one host"
    else:
        urls = [url.rstrip("/") for url in arguments.urls]
        report = asyncio.run(run_load(urls, arguments.requests, arguments.concurrency, arguments.value_bytes))
        report["configuration"]["deployment"] = "User-provided HTTP endpoints"
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    arguments.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    if report["results"]["errors"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()