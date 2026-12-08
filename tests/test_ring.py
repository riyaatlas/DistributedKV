from kvstore.ring import HashRing


def test_deterministic_distinct_replicas():
    left = HashRing(["a", "b", "c"])
    right = HashRing(["c", "a", "b"])
    for index in range(1000):
        key = str(index)
        assert left.owners(key) == right.owners(key)
        assert len(set(left.owners(key))) == 3


def test_addition_only_moves_keys_to_new_node():
    before = HashRing(["a", "b", "c"])
    after = HashRing(["a", "b", "c", "d"])
    moved = 0
    for index in range(20000):
        key = str(index)
        old, new = before.owners(key, 1)[0], after.owners(key, 1)[0]
        if old != new:
            assert new == "d"
            moved += 1
    assert 0.17 < moved / 20000 < 0.33


def test_removal_only_moves_departing_nodes_keys():
    before = HashRing(["a", "b", "c", "d"])
    after = HashRing(["a", "b", "c"])
    moved = 0
    for index in range(20000):
        key = str(index)
        old, new = before.owners(key, 1)[0], after.owners(key, 1)[0]
        if old != new:
            assert old == "d"
            moved += 1
    assert 0.17 < moved / 20000 < 0.33