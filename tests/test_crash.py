import multiprocessing
from pathlib import Path
from unittest.mock import patch

from kvstore.storage import Store


def crash_writer(directory: str, connection):
    with Store(Path(directory)) as store:
        for index in range(25):
            store.put(str(index), {"index": index, "payload": "x" * 1024})
            connection.send(("ack", index))
            if index % 7 == 0:
                store.snapshot()

        def interrupted_sync(descriptor):
            connection.send(("before-sync", None))
            connection.recv()

        with patch("kvstore.storage.os.fsync", side_effect=interrupted_sync):
            store.put("in-flight", "not acknowledged")


def test_kill_between_wal_append_and_sync_preserves_acknowledged_writes(tmp_path):
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe()
    process = context.Process(target=crash_writer, args=(str(tmp_path), child))
    process.start()
    child.close()
    acknowledged = []
    try:
        while True:
            assert parent.poll(15), "Writer failed to reach the crash barrier"
            state, index = parent.recv()
            if state == "before-sync":
                break
            acknowledged.append(index)
        process.kill()
        process.join(10)
        assert not process.is_alive()
        assert len(acknowledged) == 25
        with Store(tmp_path) as recovered:
            for index in acknowledged:
                assert recovered.get(str(index)).value["index"] == index
    finally:
        if process.is_alive():
            process.kill()
            process.join(10)
        parent.close()