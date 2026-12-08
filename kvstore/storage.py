from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from filelock import FileLock


@dataclass(frozen=True)
class Record:
    key: str
    value_json: str
    timestamp: int
    origin: str
    deleted: bool = False

    @property
    def version(self) -> tuple[int, str, bool, str]:
        return self.timestamp, self.origin, self.deleted, self.value_json

    @property
    def value(self) -> Any:
        return json.loads(self.value_json)


def encode(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sync_directory(path: Path) -> None:
    if os.name != "nt":
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


class Store:
    def __init__(self, directory: Path | None = None):
        self._records: dict[str, Record] = {}
        self._lock = threading.RLock()
        self._clock = 0
        self._poisoned = False
        self._directory = directory
        self._file_lock: FileLock | None = None
        self._wal = None
        if directory is not None:
            directory.mkdir(parents=True, exist_ok=True)
            self._file_lock = FileLock(str(directory / "store.lock"), thread_local=False)
            self._file_lock.acquire(timeout=0)
            try:
                self._recover(directory)
                self._wal = (directory / "wal.jsonl").open("ab", buffering=0)
                sync_directory(directory)
            except BaseException:
                self._file_lock.release()
                raise

    def _recover(self, directory: Path) -> None:
        snapshot = directory / "snapshot.json"
        if snapshot.exists():
            for entry in json.loads(snapshot.read_bytes()):
                self._restore(Record(**entry))
        wal = directory / "wal.jsonl"
        if not wal.exists():
            return
        with wal.open("r+b") as stream:
            while line := stream.readline():
                if not line.endswith(b"\n"):
                    stream.truncate(stream.tell() - len(line))
                    stream.flush()
                    os.fsync(stream.fileno())
                    break
                envelope = json.loads(line)
                payload = encode(envelope["record"])
                if hashlib.sha256(payload).hexdigest() != envelope["sha256"]:
                    raise ValueError("WAL checksum mismatch; refusing silent data loss")
                self._restore(Record(**envelope["record"]))

    def _restore(self, record: Record) -> None:
        self._clock = max(self._clock, record.timestamp)
        current = self._records.get(record.key)
        if current is None or record.version > current.version:
            self._records[record.key] = record

    def new_record(self, key: str, value: Any, origin: str, deleted: bool = False) -> Record:
        with self._lock:
            self._clock = max(time.time_ns(), self._clock + 1)
            return Record(key, encode(value).decode(), self._clock, origin, deleted)

    def observe(self, record: Record) -> None:
        with self._lock:
            self._clock = max(self._clock, record.timestamp)

    def apply(self, record: Record) -> bool:
        with self._lock:
            if self._poisoned:
                raise OSError("Store must be restarted after a persistence failure")
            current = self._records.get(record.key)
            if current is not None and current.version >= record.version:
                return False
            if self._wal is not None:
                entry = asdict(record)
                line = encode({"record": entry, "sha256": hashlib.sha256(encode(entry)).hexdigest()}) + b"\n"
                try:
                    written = self._wal.write(line)
                    if written != len(line):
                        raise OSError("Short WAL write")
                    os.fsync(self._wal.fileno())
                except OSError:
                    self._poisoned = True
                    raise
            self._restore(record)
            return True

    def put(self, key: str, value: Any, origin: str = "local") -> Record:
        with self._lock:
            record = self.new_record(key, value, origin)
            self.apply(record)
            return record

    def delete(self, key: str, origin: str = "local") -> Record:
        with self._lock:
            record = self.new_record(key, None, origin, deleted=True)
            self.apply(record)
            return record

    def get(self, key: str) -> Record | None:
        with self._lock:
            return self._records.get(key)

    def records(self) -> list[Record]:
        with self._lock:
            return list(self._records.values())

    def snapshot(self) -> None:
        with self._lock:
            if self._directory is None:
                return
            if self._poisoned:
                raise OSError("Store must be restarted after a persistence failure")
            temporary = self._directory / "snapshot.tmp"
            with temporary.open("wb") as stream:
                stream.write(encode([asdict(record) for record in self._records.values()]))
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self._directory / "snapshot.json")
            sync_directory(self._directory)
            try:
                self._wal.truncate(0)
                os.fsync(self._wal.fileno())
            except OSError:
                self._poisoned = True
                raise

    def close(self) -> None:
        with self._lock:
            if self._wal is not None:
                self._wal.close()
                self._wal = None
            if self._file_lock is not None:
                self._file_lock.release()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()