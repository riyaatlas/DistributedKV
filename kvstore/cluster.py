from __future__ import annotations

import asyncio
import logging
from dataclasses import asdict, dataclass, field

import grpc

from kvstore.proto import replication_pb2 as messages
from kvstore.proto import replication_pb2_grpc as services
from kvstore.ring import HashRing
from kvstore.storage import Record, Store

logger = logging.getLogger(__name__)

# gRPC's default reconnect backoff grows to 120s, leaving a restarted peer unreachable.
CHANNEL_OPTIONS = [
    ("grpc.initial_reconnect_backoff_ms", 100),
    ("grpc.max_reconnect_backoff_ms", 1000),
]


class Unavailable(Exception):
    pass


class Conflict(Exception):
    pass


@dataclass
class ClusterConfig:
    node_id: str
    peers: dict[str, str]
    bind: str = "127.0.0.1:50051"
    rpc_timeout: float = 0.35
    heartbeat_interval: float = 1.0
    failure_threshold: int = 3
    repair_interval: float = 5.0
    virtual_nodes: int = 100

    def __post_init__(self):
        if self.node_id not in self.peers or len(self.peers) < 3:
            raise ValueError("Cluster mode needs at least three peers, including this node")
        if min(self.rpc_timeout, self.heartbeat_interval, self.repair_interval) <= 0:
            raise ValueError("Intervals and timeouts must be positive")
        if self.failure_threshold < 1:
            raise ValueError("Failure threshold must be positive")


def to_message(record: Record) -> messages.Record:
    return messages.Record(**asdict(record))


def from_message(record: messages.Record) -> Record:
    return Record(record.key, record.value_json, record.timestamp, record.origin, record.deleted)


def reply(record: Record | None) -> messages.RecordReply:
    if record is None:
        return messages.RecordReply(found=False)
    return messages.RecordReply(found=True, record=to_message(record))


class ReplicationService(services.ReplicationServicer):
    def __init__(self, store: Store):
        self.store = store

    async def Ping(self, request, context):
        return messages.Empty()

    async def Get(self, request, context):
        return reply(await asyncio.to_thread(self.store.get, request.key))

    async def Apply(self, request, context):
        record = from_message(request)
        await asyncio.to_thread(self.store.apply, record)
        return reply(await asyncio.to_thread(self.store.get, record.key))

    async def Scan(self, request, context):
        for record in await asyncio.to_thread(self.store.records):
            yield to_message(record)


@dataclass
class Node:
    config: ClusterConfig
    store: Store
    alive: dict[str, bool] = field(init=False)

    def __post_init__(self):
        self.ring = HashRing(self.config.peers, self.config.virtual_nodes)
        self.alive = dict.fromkeys(self.config.peers, True)
        self.reachable = {peer: peer == self.config.node_id for peer in self.config.peers}
        self._misses = dict.fromkeys(self.config.peers, 0)
        self._channels: dict[str, grpc.aio.Channel] = {}
        self._stubs: dict[str, services.ReplicationStub] = {}
        self._tasks: list[asyncio.Task] = []
        self._server = None

    async def start(self, background: bool = True) -> int:
        self._server = grpc.aio.server()
        services.add_ReplicationServicer_to_server(ReplicationService(self.store), self._server)
        port = self._server.add_insecure_port(self.config.bind)
        if port == 0:
            raise OSError(f"Cannot bind gRPC server: {self.config.bind}")
        await self._server.start()
        if background:
            self._tasks = [asyncio.create_task(self._maintain())]
        return port

    def _stub(self, node_id: str) -> services.ReplicationStub:
        if node_id not in self._stubs:
            channel = grpc.aio.insecure_channel(self.config.peers[node_id], options=CHANNEL_OPTIONS)
            self._channels[node_id] = channel
            self._stubs[node_id] = services.ReplicationStub(channel)
        return self._stubs[node_id]

    async def _get(self, node_id: str, key: str) -> Record | None:
        if node_id == self.config.node_id:
            return await asyncio.to_thread(self.store.get, key)
        response = await self._stub(node_id).Get(messages.Key(key=key), timeout=self.config.rpc_timeout)
        return from_message(response.record) if response.found else None

    async def _apply(self, node_id: str, record: Record) -> Record:
        if node_id == self.config.node_id:
            await asyncio.to_thread(self.store.apply, record)
            return await asyncio.to_thread(self.store.get, record.key)
        response = await self._stub(node_id).Apply(to_message(record), timeout=self.config.rpc_timeout)
        return from_message(response.record)

    async def write(self, key: str, value, deleted: bool = False) -> Record:
        record = self.store.new_record(key, value, self.config.node_id, deleted)
        results = await asyncio.gather(
            *(self._apply(owner, record) for owner in self.ring.owners(key)),
            return_exceptions=True,
        )
        acknowledged = sum(isinstance(item, Record) and item.version == record.version for item in results)
        if acknowledged < 2:
            newer = [item for item in results if isinstance(item, Record) and item.version > record.version]
            if newer:
                self.store.observe(max(newer, key=lambda item: item.version))
                raise Conflict("A newer version won; retry the operation")
            raise Unavailable("Write quorum unavailable; the write may have partially applied")
        return record

    async def read(self, key: str) -> Record | None:
        owners = self.ring.owners(key)
        results = await asyncio.gather(*(self._get(owner, key) for owner in owners), return_exceptions=True)
        responses = [(owner, item) for owner, item in zip(owners, results) if not isinstance(item, BaseException)]
        if len(responses) < 2:
            raise Unavailable("Read quorum unavailable")
        records = [item for _, item in responses if item is not None]
        if not records:
            return None
        newest = max(records, key=lambda item: item.version)
        self.store.observe(newest)
        await asyncio.gather(
            *(self._apply(owner, newest) for owner, item in responses if item != newest),
            return_exceptions=True,
        )
        return newest

    async def heartbeat(self) -> None:
        async def probe(peer: str):
            if peer == self.config.node_id:
                return
            try:
                await self._stub(peer).Ping(messages.Empty(), timeout=self.config.rpc_timeout)
            except grpc.RpcError:
                self.reachable[peer] = False
                self._misses[peer] += 1
                if self._misses[peer] >= self.config.failure_threshold:
                    self.alive[peer] = False
            else:
                self.reachable[peer] = True
                self._misses[peer] = 0
                self.alive[peer] = True

        await asyncio.gather(*(probe(peer) for peer in self.config.peers))

    async def repair_once(self) -> None:
        live = [peer for peer, healthy in self.alive.items() if healthy]
        live_ring = HashRing(live, self.config.virtual_nodes)
        for record in await asyncio.to_thread(self.store.records):
            targets = set(self.ring.owners(record.key)) | set(live_ring.owners(record.key))
            await asyncio.gather(
                *(self._apply(peer, record) for peer in targets if self.alive[peer] and peer != self.config.node_id),
                return_exceptions=True,
            )

    async def _maintain(self) -> None:
        next_repair = 0.0
        while True:
            try:
                await self.heartbeat()
                now = asyncio.get_running_loop().time()
                if now >= next_repair:
                    await self.repair_once()
                    next_repair = now + self.config.repair_interval
            except Exception:
                logger.exception("Background repair failed; retrying next cycle")
            await asyncio.sleep(self.config.heartbeat_interval)

    async def close(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if self._server is not None:
            await self._server.stop(0)
        await asyncio.gather(*(channel.close() for channel in self._channels.values()))
