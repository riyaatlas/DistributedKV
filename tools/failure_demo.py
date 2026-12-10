import argparse
import asyncio
import itertools
import json
import time
import uuid
from pathlib import Path

import grpc
import httpx

from kvstore.proto import replication_pb2 as messages
from kvstore.proto import replication_pb2_grpc as services
from tools.benchmark import environment, latency_summary
from tools.local_cluster import LocalCluster


async def run_demo(requests: int = 300, concurrency: int = 8) -> dict:
    with LocalCluster() as cluster:
        acknowledged = {}
        latencies = []
        retries = 0
        killed = False
        inflight = 0
        inflight_at_kill = 0
        acknowledged_before_kill = 0
        counter = itertools.count()
        prefix = f"failure/{uuid.uuid4().hex}"
        async with httpx.AsyncClient(timeout=5, trust_env=False) as client:
            async def worker():
                nonlocal retries, killed, inflight, inflight_at_kill, acknowledged_before_kill
                while (index := next(counter)) < requests:
                    key = f"{prefix}/{index}"
                    value = {"index": index, "payload": "x" * 128}
                    started = time.perf_counter()
                    for attempt in range(6):
                        urls = cluster.live_urls
                        url = urls[(index + attempt) % len(urls)]
                        inflight += 1
                        try:
                            response = await client.put(f"{url}/kv/{key}", json={"value": value})
                            response.raise_for_status()
                        except httpx.HTTPError:
                            retries += 1
                            await asyncio.sleep(0.02)
                        else:
                            acknowledged[key] = value
                            latencies.append(time.perf_counter() - started)
                            break
                        finally:
                            inflight -= 1
                    else:
                        raise RuntimeError("Write did not succeed after six attempts")
                    if not killed and len(acknowledged) >= requests // 3:
                        killed = True
                        inflight_at_kill = inflight
                        acknowledged_before_kill = len(acknowledged)
                        await asyncio.to_thread(cluster.kill, 0)

            started = time.perf_counter()
            await asyncio.gather(*(worker() for _ in range(concurrency)))
            duration = time.perf_counter() - started
            semaphore = asyncio.Semaphore(concurrency)

            async def verify(url, key, value):
                async with semaphore:
                    response = await client.get(f"{url}/kv/{key}")
                    if response.status_code == 200 and response.json()["value"] == value:
                        return None
                    return f"{url}/kv/{key}: HTTP {response.status_code}, body={response.text[:200]}"

            checks = await asyncio.gather(*(
                verify(url, key, value)
                for url in cluster.live_urls for key, value in acknowledged.items()
            ))
            failures = [check for check in checks if check is not None]
            lost = len(failures)
            if failures:
                raise AssertionError(
                    f"{lost} acknowledged-write checks failed; examples: {'; '.join(failures[:3])}"
                )
            await asyncio.to_thread(cluster.start, 0)

        async with grpc.aio.insecure_channel(cluster.peers["node1"]) as channel:
            stub = services.ReplicationStub(channel)

            async def locally_present(key, value):
                async with semaphore:
                    response = await stub.Get(messages.Key(key=key), timeout=2)
                    return response.found and not response.record.deleted and json.loads(response.record.value_json) == value

            deadline = time.monotonic() + 30
            while True:
                restored = await asyncio.gather(*(locally_present(key, value) for key, value in acknowledged.items()))
                if all(restored):
                    break
                if time.monotonic() >= deadline:
                    raise AssertionError("Restarted replica did not converge within 30 seconds")
                await asyncio.sleep(0.1)

        return {
            "environment": environment(),
            "configuration": {"nodes": 3, "requests": requests, "concurrency": concurrency, "payload_string_bytes": 128},
            "results": {
                "acknowledged_writes": len(acknowledged),
                "acknowledged_before_kill": acknowledged_before_kill,
                "acknowledged_after_kill": len(acknowledged) - acknowledged_before_kill,
                "other_requests_in_flight_at_kill": inflight_at_kill,
                "transport_or_http_retries": retries,
                "survivor_read_checks": len(checks), "lost_acknowledged_write_checks": lost,
                "restarted_node_local_records_verified": sum(restored),
                "load_duration_seconds": round(duration, 3),
                "throughput_writes_per_second": round(len(acknowledged) / duration, 2),
                "write_latency_including_retries": latency_summary(latencies),
                "failure_method": "OS process kill of node1 during concurrent HTTP writes",
            },
        }


def main():
    parser = argparse.ArgumentParser(description="Kill one node under load and verify every acknowledged write")
    parser.add_argument("--requests", type=int, default=300)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--output", type=Path, default=Path("benchmark-results.local.json"))
    arguments = parser.parse_args()
    if arguments.requests < 6 or arguments.concurrency < 2:
        parser.error("Use at least six requests and two concurrent workers")
    report = asyncio.run(run_demo(arguments.requests, arguments.concurrency))
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    arguments.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
