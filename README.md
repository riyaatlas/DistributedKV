# RingKV | Distributed Key-Value Store

A small, leaderless key-value database built with Python, FastAPI, and gRPC. RingKV combines consistent hashing, durable local storage, quorum replication, and replica repair to explore how distributed databases behave when nodes fail.

This is an educational implementation, not a production database. Clients can send requests to any running node; that node coordinates access to the key's replicas.

## Architecture

```mermaid
flowchart TD
    client[Client: PUT / GET / DELETE]
    api[Any node: FastAPI HTTP API]
    router[Coordinator: consistent hash ring<br/>100 virtual nodes per node]
    client --> api --> router

    subgraph replicas[Three distinct owners for each key]
        a[Replica A: local storage engine]
        b[Replica B: local storage engine]
        c[Replica C: local storage engine]
    end

    router -->|Local call or gRPC| a
    router -->|Local call or gRPC| b
    router -->|Local call or gRPC| c
    a --> wa[WAL + fsync, then memory<br/>Periodic snapshot]
    b --> wb[WAL + fsync, then memory<br/>Periodic snapshot]
    c --> wc[WAL + fsync, then memory<br/>Periodic snapshot]
    repair[Peer heartbeats + background repair]
    repair -.-> a
    repair -.-> b
    repair -.-> c
```

There is no master node, external primary database, or separate cache layer. Each node runs the API, coordinator, gRPC replication service, and storage engine.

### Request Flow

1. A client sends an HTTP request to any node.
2. The coordinator hashes the key and selects three distinct owners on the ring.
3. Writes are sent to those replicas. Each accepting replica appends a checksummed WAL record and calls `fsync` before updating memory. Success requires two replicas to acknowledge the submitted version.
4. Reads require responses from at least two owners. The coordinator selects the newest version and attempts to repair stale responding replicas before returning.
5. Deletes follow the write path using tombstones, preventing older values from reappearing during repair.

The replication settings are **N=3, W=2, R=2**. Conflicts use timestamp-based last-write-wins with deterministic tie-breaking. Quorum overlap does not make this a linearizable database.

## Features

- JSON values with HTTP `PUT`, `GET`, and `DELETE` operations.
- Memory-only standalone mode and durable standalone or cluster modes.
- Checksummed write-ahead logging, startup replay, and incomplete trailing-record recovery.
- Periodic snapshots followed by WAL truncation.
- Consistent hashing with 100 virtual nodes per node by default.
- gRPC replication, quorum reads and writes, and deletion tombstones.
- Heartbeat-based failure detection, background replica repair, and read repair.
- Unit, integration, process-crash, and multi-process failure tests.
- Load and failure-demo scripts that emit JSON reports.

## Quick Start

Requires **Python 3.12 or newer**. Run commands from the repository root. The examples below use Windows PowerShell.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m kvstore --data-dir data/local --port 8000
```

The requirements file installs the project in editable mode, including runtime dependencies, tests, linting, and protobuf generation tools. Dependency versions are maintained in `pyproject.toml`.

If PowerShell activation is restricted, use `.\.venv\Scripts\python.exe` instead of `python`; activation is optional. On Linux or macOS, create the environment with `python3 -m venv .venv` and activate it with `source .venv/bin/activate`.

The server is available at `http://127.0.0.1:8000`. Interactive API documentation is at `http://127.0.0.1:8000/docs`.

For a non-durable, memory-only instance:

```powershell
python -m kvstore --memory --port 8000
```

### Try the API

In a second terminal:

```powershell
Invoke-RestMethod -Method Put -Uri 'http://127.0.0.1:8000/kv/user:42' -ContentType 'application/json' -Body '{"value":"Riya"}'
Invoke-RestMethod -Uri 'http://127.0.0.1:8000/kv/user:42'
Invoke-RestMethod -Method Delete -Uri 'http://127.0.0.1:8000/kv/user:42'
```

Successful operations return the key, value, timestamp, origin node, and deletion flag. Reading a missing or deleted key returns HTTP `404`.

| Endpoint | Purpose |
| --- | --- |
| `PUT /kv/{key}` | Store a JSON value using a `{"value": ...}` request body |
| `GET /kv/{key}` | Read the newest version found by the read quorum |
| `DELETE /kv/{key}` | Write a deletion tombstone |
| `GET /ring/{key}` | Inspect the key's configured replica owners |
| `GET /health` | Inspect node mode, peer health, and local record count |

Keys are limited to 1,024 characters. Values are limited to 1 MiB of encoded JSON. An unavailable quorum returns HTTP `503`; a detected newer winning version can cause a write to return HTTP `409`. A failed write may have partially applied.

## Run Three Nodes

### Docker Compose

With Docker and the Compose plugin installed, start three durable nodes from the repository root:

```powershell
docker compose up --build -d
```

The HTTP APIs are available on `127.0.0.1:8001`, `127.0.0.1:8002`, and `127.0.0.1:8003`. For example:

```powershell
Invoke-RestMethod -Method Put -Uri 'http://127.0.0.1:8001/kv/user:42' -ContentType 'application/json' -Body '{"value":"Riya"}'
Invoke-RestMethod -Uri 'http://127.0.0.1:8002/kv/user:42'
```

Use `docker compose stop node1` to stop one node, `docker compose start node1` to restart it, and `docker compose down` to stop the cluster. Each node has a separate named volume that persists across restarts and `down`; `docker compose down --volumes` deletes the stored data.

### Local Processes

Open three terminals, activate the environment in each, and set the same peer map in **every terminal**:

```powershell
$env:PEERS = '{"node1":"127.0.0.1:50051","node2":"127.0.0.1:50052","node3":"127.0.0.1:50053"}'
```

Run one command per terminal:

```powershell
# Terminal 1
python -m kvstore --node-id node1 --port 8001 --grpc-bind 127.0.0.1:50051 --data-dir data/node1
```

```powershell
# Terminal 2
python -m kvstore --node-id node2 --port 8002 --grpc-bind 127.0.0.1:50052 --data-dir data/node2
```

```powershell
# Terminal 3
python -m kvstore --node-id node3 --port 8003 --grpc-bind 127.0.0.1:50053 --data-dir data/node3
```

Write through port `8001`, then read the same key through `8002` or `8003`. Each process needs a distinct data directory. Cluster mode requires durable storage and at least three configured peers. Stop a node with `Ctrl+C`; restart it with the same command to recover its local data.

With exactly three nodes and three replicas, **every node stores every key**. Four or more nodes are needed to demonstrate storage partitioning or to restore three live copies while one node is down. Peer membership is configured at startup, not discovered dynamically.

## Tests

```powershell
python -m pytest -q
python -m ruff check kvstore tests tools
```

Tests cover storage and snapshots, HTTP behavior, hash-ring movement, quorum behavior, stale-replica repair, replacement replication, and process failures. The crash test kills a writer between WAL append and sync, then checks earlier acknowledged writes. The multi-process test kills a node during concurrent writes and checks surviving reads and the restarted node's local records.

The GitHub Actions workflow runs lint and tests on Python 3.13/Linux for pushes and pull requests after it is added to the repository. The Windows snapshot test has also shown an intermittent file-access failure during concurrent snapshot replacement.

## Benchmarks and Failure Demo

Each `--local` benchmark launches three temporary durable subprocess nodes and cleans them up afterward. These are single-host experiments, not measurements across separate machines.

```powershell
python -m tools.benchmark --local --requests 1000 --concurrency 16 --output benchmark-results.local.json
python -m tools.failure_demo --requests 300 --concurrency 8 --output failure-results.local.json
```

To benchmark an already-running cluster:

```powershell
python -m tools.benchmark --urls http://127.0.0.1:8001 http://127.0.0.1:8002 http://127.0.0.1:8003 --requests 1000 --concurrency 16
```

The benchmark uses a 50:50 read/write mix and reports successful-operation throughput, p50/p99 latency, errors, workload settings, and environment details. Latencies include client and network time and are calculated for successful requests only.

The failure demo kills one node during writes, checks acknowledged writes through survivors, restarts the killed node, and verifies its local replicas. Review both lost-write checks and restarted-node verification in the generated report. Passing a finite demo is not a universal zero-data-loss guarantee.

### Results

Single runs on one laptop: Intel Core Ultra 7 268V (8 logical CPUs), Windows 11, Python 3.13.14, grpcio 1.86.0. Three durable nodes ran as local processes, so network latency is not included.

**Benchmark:** 1,000 requests, concurrency 16, 50:50 reads and writes, 128-byte values.

| Operations | Throughput | p50 | p99 | Errors |
| --- | --- | --- | --- | --- |
| All | 125.8 ops/s | 103.3 ms | 397.0 ms | 0 |
| Reads | | 95.4 ms | 395.3 ms | 0 |
| Writes | | 111.6 ms | 397.0 ms | 0 |

**Failure demo:** 300 writes, concurrency 8; one node was killed after 100 acknowledged writes.

| Result | Value |
| --- | --- |
| Acknowledged writes (before / after kill) | 300 (100 / 200) |
| Failed acknowledged-write reads on surviving nodes | 0 of 600 |
| Records verified on the restarted node | 300 of 300 |
| Write p50 / p99 | 61.7 ms / 265.5 ms |

Before acknowledging a write, the coordinating node waits for responses from all three replicas, and each replica syncs the write to disk. Results vary with hardware, storage, and load.

## Project Layout

| Path | Responsibility |
| --- | --- |
| [kvstore/storage.py](kvstore/storage.py) | In-memory state, WAL, snapshots, and recovery |
| [kvstore/ring.py](kvstore/ring.py) | Consistent hashing and replica selection |
| [kvstore/cluster.py](kvstore/cluster.py) | gRPC, quorum coordination, heartbeats, and repair |
| [kvstore/api.py](kvstore/api.py) | HTTP endpoints and application lifecycle |
| [kvstore/__main__.py](kvstore/__main__.py) | Node CLI and configuration |
| [kvstore/proto/replication.proto](kvstore/proto/replication.proto) | Inter-node protocol definition |
| [tests](tests) | Unit, integration, and crash tests |
| [tools](tools) | Local process launcher, benchmark, and failure demo |
| [DESIGN.md](DESIGN.md) | Architecture decisions, trade-offs, and limitations |

## Trade-Offs and Limitations

- **Last-write-wins:** simple conflict resolution, but concurrent updates can overwrite one another and clock skew affects ordering.
- **Quorums:** one unavailable owner is tolerated when the other two respond; two unavailable owners prevent successful reads and writes. Failure detection does not change the configured quorum owners.
- **Repair:** background repair copies records to configured owners and live-ring replacement targets. It scans local records rather than using scalable anti-entropy trees.
- **Storage:** all records remain in memory. Tombstones and extra replacement copies are not garbage-collected.
- **Durability:** WAL sync protects acknowledged local writes against process crashes, subject to filesystem and hardware guarantees. Power-loss behavior has not been certified; directory syncing is skipped on Windows.
- **Security:** no authentication or TLS. Run only on trusted local networks.
- **Benchmarks:** published results are single runs on one machine, not measurements across separate hosts.