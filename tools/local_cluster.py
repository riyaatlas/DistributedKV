from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


class LocalCluster:
    def __init__(self, count: int = 3):
        self.count = count
        self.processes: dict[int, subprocess.Popen] = {}
        self._logs = []
        self._temporary = None

    def __enter__(self):
        self._temporary = tempfile.TemporaryDirectory(prefix="ringkv-")
        self.directory = Path(self._temporary.name)
        with ExitStack() as stack:
            ports = []
            for _ in range(self.count * 2):
                stream = stack.enter_context(socket.socket())
                stream.bind(("127.0.0.1", 0))
                ports.append(stream.getsockname()[1])
        self.http_ports = ports[:self.count]
        self.grpc_ports = ports[self.count:]
        self.peers = {f"node{index + 1}": f"127.0.0.1:{port}" for index, port in enumerate(self.grpc_ports)}
        self.urls = [f"http://127.0.0.1:{port}" for port in self.http_ports]
        try:
            for index in range(self.count):
                self.start(index, wait=False)
            for index in range(self.count):
                self.wait_ready(index)
            self.wait_connected()
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def start(self, index: int, wait: bool = True):
        existing = self.processes.get(index)
        if existing is not None and existing.poll() is None:
            raise ValueError("Node is already running")
        log = (self.directory / f"node{index + 1}.log").open("ab")
        self._logs.append(log)
        command = [
            sys.executable, "-m", "kvstore", "--node-id", f"node{index + 1}",
            "--peers", json.dumps(self.peers), "--port", str(self.http_ports[index]),
            "--grpc-bind", self.peers[f"node{index + 1}"],
            "--data-dir", str(self.directory / f"node{index + 1}"),
            "--heartbeat-interval", "0.2", "--repair-interval", "0.5",
            "--rpc-timeout", "0.2", "--snapshot-interval", "2",
        ]
        environment = dict(os.environ, PYTHONUNBUFFERED="1")
        self.processes[index] = subprocess.Popen(
            command, cwd=ROOT, env=environment, stdout=log, stderr=subprocess.STDOUT,
        )
        if wait:
            self.wait_ready(index)

    def wait_ready(self, index: int):
        deadline = time.monotonic() + 30
        with httpx.Client(timeout=0.5, trust_env=False) as client:
            while time.monotonic() < deadline:
                if self.processes[index].poll() is not None:
                    log = (self.directory / f"node{index + 1}.log").read_text(errors="replace")
                    raise RuntimeError(f"Node {index + 1} exited:\n{log[-4000:]}")
                try:
                    if client.get(self.urls[index] + "/health").status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                time.sleep(0.05)
        raise TimeoutError(f"Node {index + 1} never became ready")

    def wait_connected(self):
        deadline = time.monotonic() + 30
        with httpx.Client(timeout=0.5, trust_env=False) as client:
            while time.monotonic() < deadline:
                try:
                    if all(
                        all(client.get(url + "/health").json()["reachable"].values())
                        for url in self.live_urls
                    ):
                        return
                except httpx.HTTPError:
                    pass
                time.sleep(0.05)
        raise TimeoutError("Nodes never established gRPC connectivity to all peers")

    def kill(self, index: int):
        process = self.processes[index]
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)

    @property
    def live_urls(self):
        return [self.urls[index] for index, process in self.processes.items() if process.poll() is None]

    def __exit__(self, *args):
        for process in self.processes.values():
            if process.poll() is None:
                process.terminate()
        for process in self.processes.values():
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
        for log in self._logs:
            log.close()
        if self._temporary is not None:
            for attempt in range(20):
                try:
                    self._temporary.cleanup()
                    break
                except PermissionError:
                    if os.name != "nt" or attempt == 19:
                        raise
                    time.sleep(0.05)
