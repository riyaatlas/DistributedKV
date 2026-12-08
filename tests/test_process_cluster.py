import asyncio

from tools.failure_demo import run_demo


def test_real_process_kill_under_load():
    report = asyncio.run(run_demo(requests=36, concurrency=4))
    results = report["results"]
    assert results["acknowledged_writes"] == 36
    assert results["acknowledged_after_kill"] > 0
    assert results["lost_acknowledged_write_checks"] == 0
    assert results["restarted_node_local_records_verified"] == 36