import bisect
import hashlib
from collections.abc import Iterable


def token(value: str) -> int:
    return int.from_bytes(hashlib.sha256(value.encode()).digest(), "big")


class HashRing:
    def __init__(self, nodes: Iterable[str], virtual_nodes: int = 100):
        self.nodes = tuple(sorted(set(nodes)))
        if not self.nodes or virtual_nodes < 1:
            raise ValueError("A ring requires nodes and at least one virtual node")
        self._points = sorted(
            (token(f"{node}:{index}"), node)
            for node in self.nodes
            for index in range(virtual_nodes)
        )
        self._tokens = [point[0] for point in self._points]

    def owners(self, key: str, replicas: int = 3) -> list[str]:
        if replicas < 1:
            raise ValueError("Replica count must be positive")
        start = bisect.bisect_left(self._tokens, token(key))
        owners: list[str] = []
        for offset in range(len(self._points)):
            node = self._points[(start + offset) % len(self._points)][1]
            if node not in owners:
                owners.append(node)
                if len(owners) == min(replicas, len(self.nodes)):
                    break
        return owners