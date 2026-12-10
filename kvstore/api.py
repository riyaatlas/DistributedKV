from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any

from fastapi import FastAPI, HTTPException, Path as ApiPath
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from kvstore.cluster import ClusterConfig, Conflict, Node, Unavailable
from kvstore.storage import Record, Store, encode

logger = logging.getLogger(__name__)
Key = Annotated[str, ApiPath(min_length=1, max_length=1024)]


class PutValue(BaseModel):
    value: Any = Field(...)

    @field_validator("value")
    @classmethod
    def bounded_json(cls, value: Any) -> Any:
        if len(encode(value)) > 1024 * 1024:
            raise ValueError("Values must fit in 1 MiB of encoded JSON")
        return value


def document(record: Record) -> dict:
    return {
        "key": record.key,
        "value": record.value,
        "timestamp": str(record.timestamp),
        "origin": record.origin,
        "deleted": record.deleted,
    }


def create_app(
    directory: Path | None = Path("data/local"),
    cluster: ClusterConfig | None = None,
    snapshot_interval: float = 30.0,
    node_id: str = "local",
) -> FastAPI:
    if snapshot_interval <= 0:
        raise ValueError("Snapshot interval must be positive")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = Store(directory)
        node = Node(cluster, store) if cluster is not None else None
        app.state.store = store
        app.state.node = node

        async def snapshots():
            while True:
                await asyncio.sleep(snapshot_interval)
                try:
                    await asyncio.to_thread(store.snapshot)
                except Exception:
                    logger.exception("Snapshot failed; the WAL is retained")

        snapshot_task = None
        try:
            if node is not None:
                await node.start()
            if directory is not None:
                snapshot_task = asyncio.create_task(snapshots())
            yield
        finally:
            if snapshot_task is not None:
                snapshot_task.cancel()
                await asyncio.gather(snapshot_task, return_exceptions=True)
            if node is not None:
                await node.close()
            await asyncio.to_thread(store.close)

    app = FastAPI(title="RingKV", version="0.1.0", lifespan=lifespan)

    @app.exception_handler(Unavailable)
    async def quorum_error(request, error):
        return JSONResponse(status_code=503, content={"detail": str(error)})

    @app.exception_handler(Conflict)
    async def conflict_error(request, error):
        return JSONResponse(status_code=409, content={"detail": str(error)})

    @app.exception_handler(OSError)
    async def storage_error(request, error):
        logger.error("Persistence operation failed: %s", error)
        return JSONResponse(status_code=503, content={"detail": "Persistence unavailable; restart the node"})

    @app.get("/health")
    async def health():
        node = app.state.node
        return {
            "node_id": cluster.node_id if cluster else node_id,
            "mode": "cluster" if node else "standalone",
            "peers": dict(node.alive) if node else {},
            "reachable": dict(node.reachable) if node else {},
            "records": len(await asyncio.to_thread(app.state.store.records)),
        }

    @app.get("/ring/{key:path}")
    async def owners(key: Key):
        node = app.state.node
        return {"key": key, "owners": node.ring.owners(key) if node else [node_id]}

    @app.put("/kv/{key:path}")
    async def put(key: Key, body: PutValue):
        node = app.state.node
        record = await node.write(key, body.value) if node else await asyncio.to_thread(
            app.state.store.put, key, body.value, node_id
        )
        return document(record)

    @app.get("/kv/{key:path}")
    async def get(key: Key):
        node = app.state.node
        record = await node.read(key) if node else await asyncio.to_thread(app.state.store.get, key)
        if record is None or record.deleted:
            raise HTTPException(status_code=404, detail="Key not found")
        return document(record)

    @app.delete("/kv/{key:path}")
    async def delete(key: Key):
        node = app.state.node
        record = await node.write(key, None, deleted=True) if node else await asyncio.to_thread(
            app.state.store.delete, key, node_id
        )
        return document(record)

    return app
