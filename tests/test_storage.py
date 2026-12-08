import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from filelock import Timeout

from kvstore.storage import Record, Store


class StoreTests(unittest.TestCase):
    def test_memory_crud_and_tombstones(self):
        with Store() as store:
            self.assertIsNone(store.get("missing"))
            store.put("user:42", {"name": "Riya"})
            self.assertEqual(store.get("user:42").value, {"name": "Riya"})
            old = store.get("user:42")
            store.delete("user:42")
            self.assertTrue(store.get("user:42").deleted)
            self.assertFalse(store.apply(old))

    def test_replay_snapshot_and_torn_tail(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            with Store(directory) as store:
                store.put("before", 1)
                store.put("deleted", 2)
                store.delete("deleted")
                store.snapshot()
                self.assertEqual((directory / "wal.jsonl").stat().st_size, 0)
                store.put("after", 3)
            with (directory / "wal.jsonl").open("ab") as stream:
                stream.write(b'{"record":')
            with Store(directory) as store:
                self.assertEqual(store.get("before").value, 1)
                self.assertEqual(store.get("after").value, 3)
                self.assertTrue(store.get("deleted").deleted)
                store.put("next", 4)
            with Store(directory) as store:
                self.assertEqual(store.get("next").value, 4)

    def test_fsync_failure_does_not_apply_in_memory(self):
        with tempfile.TemporaryDirectory() as temporary:
            with Store(Path(temporary)) as store:
                with patch("kvstore.storage.os.fsync", side_effect=OSError("disk failed")):
                    with self.assertRaises(OSError):
                        store.put("not-acknowledged", 1)
                self.assertIsNone(store.get("not-acknowledged"))
                with self.assertRaises(OSError):
                    store.put("blocked", 2)

    def test_corruption_is_not_silently_discarded(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            with Store(directory) as store:
                store.put("key", 1)
            wal = directory / "wal.jsonl"
            envelope = json.loads(wal.read_bytes())
            envelope["record"]["value_json"] = "99"
            wal.write_text(json.dumps(envelope) + "\n")
            with self.assertRaisesRegex(ValueError, "checksum"):
                Store(directory)

    def test_one_process_owns_directory(self):
        with tempfile.TemporaryDirectory() as temporary:
            with Store(Path(temporary)):
                with self.assertRaises(Timeout):
                    Store(Path(temporary))

    def test_lww_ties_are_deterministic(self):
        first = Record("key", '"a"', 42, "node-a")
        second = Record("key", '"b"', 42, "node-b")
        with Store() as left, Store() as right:
            for record in (first, second):
                left.apply(record)
            for record in (second, first):
                right.apply(record)
            self.assertEqual(left.get("key"), right.get("key"))


if __name__ == "__main__":
    unittest.main()