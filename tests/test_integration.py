import time
import requests

BROKER1 = "http://localhost:8001"
BROKER2 = "http://localhost:8002"
BROKER3 = "http://localhost:8003"


def test_message_is_replicated_to_all_brokers():
    queue = f"test-{int(time.time())}"
    r = requests.post(
        f"{BROKER1}/queues/{queue}/messages", json={"body": "replicate me"}
    )
    assert r.status_code == 200

    for url in (BROKER2, BROKER3):
        stats = requests.get(f"{url}/stats").json()
        assert stats["queues"].get(queue) == 1


def test_all_brokers_are_alive():
    for url in (BROKER1, BROKER2, BROKER3):
        assert requests.get(f"{url}/stats").status_code == 200