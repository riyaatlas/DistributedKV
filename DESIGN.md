# RingKV Design Decisions

RingKV is an educational, leaderless key-value store, not a production database. This document describes the current implementation and its trade-offs, not guarantees for every failure scenario.

## Architecture and Protocols

Each node runs an HTTP API, a coordinator, a gRPC replication service, and a local store. A client can send a request to any node; that node selects the key's owners and coordinates the operation. HTTP and JSON make the client API easy to inspect, while gRPC and Protocol Buffers provide a structured inter-node protocol.

This keeps deployment and coordination simple, but every node carries the full responsibilities of an API server and coordinator. Cluster membership is configured at startup; there is no discovery or coordinated membership change. Inter-node traffic has no authentication or TLS.

## Local Storage and Durability

The store keeps its current records in memory. In durable mode, it appends a checksummed record to the write-ahead log (WAL) and calls `fsync` before applying an accepted version in memory. A local persistence error prevents further writes until the store is restarted. Standalone memory-only mode intentionally skips persistence; cluster mode requires durable storage.

The WAL gives recovery a record of accepted writes, at the cost of a disk sync on every accepted update. On startup, the store loads the snapshot and replays the WAL. It discards an incomplete trailing record and rejects a complete record with a checksum mismatch instead of silently ignoring it. A periodic snapshot writes and syncs a temporary file, replaces the previous snapshot, and then truncates and syncs the WAL. This bounds replay work, but snapshots serialize the in-memory state and block local store operations while they run.

These durability measures depend on the filesystem and hardware honoring sync requests. Directory syncing is skipped on Windows, and power-loss durability has not been certified. The crash test checks previously acknowledged writes after killing a process before an in-flight WAL sync; it does not prove safety for every crash or power-loss point.

## Partitioning and Replica Placement

The consistent hash ring uses SHA-256 and 100 virtual nodes per configured node by default. A key's owners are the next three distinct physical nodes on the ring. Virtual nodes improve distribution compared with a single position per node; consistent hashing limits primary-owner movement when membership changes.

The ring test measures primary-owner movement when adding or removing a node. It does not establish a bound for all replica movement or workload distributions. With exactly three configured nodes and three replicas, every node stores every key. Four or more nodes are needed to demonstrate partitioning or to place a third live copy elsewhere after a failure.

## Quorum Reads and Writes

RingKV uses three configured owners per key (`N=3`), requires two acknowledgements for a write (`W=2`), and requires two responses for a read (`R=2`). Read and write quorums overlap because `R + W > N`. This allows operations to succeed when one configured owner is unavailable, provided the other two respond.

The coordinator sends requests to all three owners and waits for their responses or timeouts; it does not return immediately upon receiving two. A write succeeds only when two owners report the submitted version. A read selects the highest version among responding owners. Two unavailable owners prevent a quorum; a failed write may still have reached one or more replicas, so failure does not imply rollback. A conflicting newer version can produce a conflict response.

Quorum overlap alone does not make this implementation linearizable: concurrent writes, timestamp ordering, and clock skew affect the winner. The quorum uses the configured owners even when heartbeats mark a node dead; replacement copies do not become substitute quorum owners.

## Conflict Resolution and Deletes

Records use last-write-wins ordering: the coordinator assigns a timestamp based on its wall clock and local logical clock, and replicas compare `(timestamp, origin, deleted, value_json)` for deterministic tie-breaking. Nodes advance their local clock when they observe a newer record.

This is simple and lets replicas converge on one winner, but it does not preserve concurrent updates or merge values. Clock skew can cause an update that happens later in real time to lose to a higher timestamp. There is no compare-and-set or causal conflict tracking.

Deletes are versioned tombstones rather than immediate removal. This prevents an older value from winning during later repair, but tombstones are not garbage-collected and consume memory and storage indefinitely.

## Failure Detection and Repair

Nodes probe peers with heartbeats and mark them unhealthy after a configured number of missed probes. Heartbeats are a local suspicion mechanism, not consensus: a slow or partitioned peer can be marked unhealthy even if it is still running.

On a read, the coordinator attempts to apply the newest response to stale or missing responding owners. Background repair scans local records and sends them to healthy configured owners and to owners on the locally perceived live ring. With a spare node, this can create a replacement copy; a recovered configured owner can receive missed updates later. Repair is best effort, and its RPC errors are not returned to the client.

Scanning all local records is straightforward but grows expensive with data size. Failure views can differ across nodes, replacement copies are not garbage-collected, and repair does not change the fixed read/write quorum. There are no Merkle trees, hints, or coordinated rebalancing.

## Verification and Scope

The tests cover local storage, snapshot recovery, primary-owner movement, quorum behavior, read repair, replacement replication, and process failures. The failure demo checks acknowledged writes after killing one of three local processes and checks the restarted node's records. It is a finite single-host experiment, not a proof of zero data loss under arbitrary failures.

Throughput and latency depend on the workload, machine, storage, and network. Benchmark results should include those conditions and error counts; no performance figures are assumed here.