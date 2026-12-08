import unittest

from kvstore.cluster import ClusterConfig, Node, Unavailable
from kvstore.storage import Store


class ClusterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.peers = dict.fromkeys(["a", "b", "c", "d"], "127.0.0.1:1")
        self.nodes = {}
        for name in self.peers:
            node = Node(ClusterConfig(name, self.peers, bind="127.0.0.1:0", rpc_timeout=0.15), Store())
            port = await node.start(background=False)
            self.peers[name] = f"127.0.0.1:{port}"
            self.nodes[name] = node

    async def asyncTearDown(self):
        for node in self.nodes.values():
            await node.close()
            node.store.close()

    async def test_any_node_routes_and_delete_repairs(self):
        record = await self.nodes["a"].write("user:42", "Riya")
        owners = self.nodes["a"].ring.owners("user:42")
        for name, node in self.nodes.items():
            self.assertEqual(await node.read("user:42"), record)
            self.assertEqual(node.store.get("user:42") is not None, name in owners)
        tombstone = await self.nodes["d"].write("user:42", None, deleted=True)
        self.assertTrue((await self.nodes["b"].read("user:42")).deleted)
        self.assertGreater(tombstone.timestamp, record.timestamp)

    async def test_one_failure_survives_two_failures_reject(self):
        node = self.nodes["a"]
        owners = node.ring.owners("key")
        await node.write("key", 1)
        await self.nodes[owners[0]].close()
        await node.write("key", 2)
        self.assertEqual((await node.read("key")).value, 2)
        await self.nodes[owners[1]].close()
        coordinator = next(item for name, item in self.nodes.items() if name not in owners[:2])
        with self.assertRaises(Unavailable):
            await coordinator.read("key")
        with self.assertRaises(Unavailable):
            await coordinator.write("key", 3)

    async def test_read_repairs_missing_replica_and_tombstone(self):
        node = self.nodes["a"]
        owners = node.ring.owners("repair")
        newest = node.store.new_record("repair", None, "a", deleted=True)
        for owner in owners[:2]:
            self.nodes[owner].store.apply(newest)
        self.assertEqual(await node.read("repair"), newest)
        self.assertEqual(self.nodes[owners[2]].store.get("repair"), newest)

    async def test_failure_detection_and_rereplication_to_fourth_node(self):
        node = self.nodes["a"]
        key = "rereplicate"
        owners = node.ring.owners(key)
        record = await node.write(key, 123)
        spare = next(name for name in self.nodes if name not in owners)
        self.assertIsNone(self.nodes[spare].store.get(key))
        dead = owners[0]
        await self.nodes[dead].close()
        survivor = self.nodes[owners[1]]
        for _ in range(survivor.config.failure_threshold):
            await survivor.heartbeat()
        self.assertFalse(survivor.alive[dead])
        await survivor.repair_once()
        self.assertEqual(self.nodes[spare].store.get(key), record)