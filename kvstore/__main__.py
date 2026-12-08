import argparse
import json
import logging
import os
from pathlib import Path

import uvicorn

from kvstore.api import create_app
from kvstore.cluster import ClusterConfig


def positive(value: str) -> float:
    number = float(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("Must be positive")
    return number


def main():
    parser = argparse.ArgumentParser(description="Run one standalone or replicated RingKV node")
    parser.add_argument("--node-id", default=os.getenv("NODE_ID", "local"))
    parser.add_argument("--peers", default=os.getenv("PEERS", "{}"), help="JSON mapping node IDs to gRPC host:port")
    parser.add_argument("--data-dir", type=Path, default=Path(os.getenv("DATA_DIR", "data/local")))
    parser.add_argument("--memory", action="store_true", help="Disable local durability (phase 1 only)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--grpc-bind", default="127.0.0.1:50051")
    parser.add_argument("--snapshot-interval", type=positive, default=30.0)
    parser.add_argument("--heartbeat-interval", type=positive, default=1.0)
    parser.add_argument("--repair-interval", type=positive, default=5.0)
    parser.add_argument("--rpc-timeout", type=positive, default=0.35)
    arguments = parser.parse_args()
    try:
        peers = json.loads(arguments.peers)
        if not isinstance(peers, dict) or not all(
            isinstance(name, str) and name and isinstance(address, str) and address
            for name, address in peers.items()
        ):
            raise ValueError("Peers must be a JSON object mapping nonempty IDs to addresses")
        if peers and arguments.memory:
            raise ValueError("Cluster mode requires durable storage; omit --memory")
        cluster = ClusterConfig(
            arguments.node_id,
            peers,
            bind=arguments.grpc_bind,
            rpc_timeout=arguments.rpc_timeout,
            heartbeat_interval=arguments.heartbeat_interval,
            repair_interval=arguments.repair_interval,
        ) if peers else None
    except (ValueError, TypeError) as error:
        parser.error(str(error))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    app = create_app(
        None if arguments.memory else arguments.data_dir,
        cluster,
        arguments.snapshot_interval,
        arguments.node_id,
    )
    uvicorn.run(app, host=arguments.host, port=arguments.port, workers=1)


if __name__ == "__main__":
    main()