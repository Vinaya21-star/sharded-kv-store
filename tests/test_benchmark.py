import httpx
from helpers import dump, key_in

from cluster import ProcessCluster


def test_the_benchmarks_other_node_really_does_not_replicate(tmp_path):
    cluster = ProcessCluster(tmp_path, "unreplicated_node.py")
    try:
        cluster.start()
        key = key_in(0)
        assert httpx.put(f"{cluster.router.url}/kv/{key}", json={"value": "x"}).status_code == 200
        assert key in dump(cluster.nodes[0], 0)
        assert key not in dump(cluster.nodes[1], 0)
    finally:
        cluster.close()
