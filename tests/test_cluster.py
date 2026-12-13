import json
import shutil
import subprocess
import time
import uuid

import pytest
import requests

import consistency_check
from helpers import BROKER, BROKERS, ROOT, drain_queue, recv_until

pytestmark = pytest.mark.usefixtures("stack")

needs_docker = pytest.mark.skipif(
    shutil.which("docker") is None, reason="docker CLI not available"
)


def compose(*args):
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180,
    )


def wait_for_broker(url=BROKER, timeout=60):
    deadline = time.time() + timeout

    while time.time() < deadline:
        try:
            if requests.get(f"{url}/stats", timeout=2).status_code == 200:
                return
        except requests.RequestException:
            pass

        time.sleep(1)

    raise AssertionError(f"{url} did not come back within {timeout} seconds")


def queue_size(url, queue):
    stats = requests.get(f"{url}/stats", timeout=5).json()
    return stats["queues"].get(queue, 0)


def new_queue(label):
    return f"autotest-{label}-{uuid.uuid4().hex[:8]}"


# ------------------------------------------------------------------
# Replication (no docker control needed)
# ------------------------------------------------------------------

def test_a_message_published_on_any_broker_reaches_all_brokers():
    queue = new_queue("replication")

    try:
        # One message through each broker: all of them must end up everywhere.
        for source in BROKERS:
            r = requests.post(
                f"{source}/queues/{queue}/messages",
                json={"body": "replicate me"},
                timeout=10,
            )
            assert r.status_code == 200

        for url in BROKERS:
            assert queue_size(url, queue) == 3

    finally:
        drain_queue(queue)


def test_an_acknowledgement_is_replicated_to_the_other_brokers():
    queue = new_queue("ack")

    try:
        requests.post(
            f"{BROKER}/queues/{queue}/messages",
            json={"body": "process me once"},
            timeout=10,
        )

        for url in BROKERS:
            assert queue_size(url, queue) == 1

        message = requests.get(f"{BROKER}/queues/{queue}/messages", timeout=10).json()
        requests.post(f"{BROKER}/messages/{message['id']}/ack", timeout=10)

        # The copies on the other brokers are gone too: no duplicate later.
        for url in BROKERS:
            assert queue_size(url, queue) == 0

    finally:
        drain_queue(queue)


# ------------------------------------------------------------------
# Failures (these tests stop and restart broker1 with docker compose)
# ------------------------------------------------------------------

@needs_docker
def test_chat_keeps_working_while_the_main_broker_is_down(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a, ws_b = open_ws(alice), open_ws(bob)

    try:
        assert compose("stop", "broker1").returncode == 0
        time.sleep(1)

        ws_a.send(json.dumps({"to": bob.name, "text": "sent during the failure"}))

        sent = recv_until(ws_a, lambda d: d.get("type") == "sent", timeout=20)
        assert sent["ok"] is True

        got = recv_until(ws_b, lambda d: d.get("type") == "message", timeout=20)
        assert got["text"] == "sent during the failure"

    finally:
        compose("start", "broker1")
        wait_for_broker()


@needs_docker
def test_messages_survive_a_broker_restart():
    queue = new_queue("durable")

    r = requests.post(
        f"{BROKER}/queues/{queue}/messages",
        json={"body": "persist me"},
        timeout=10,
    )
    assert r.status_code == 200

    try:
        assert compose("restart", "broker1").returncode == 0
        wait_for_broker()

        stats = requests.get(f"{BROKER}/stats", timeout=10).json()
        assert stats["persistent"] is True
        assert stats["queues"].get(queue) == 1

    finally:
        drain_queue(queue)


# ------------------------------------------------------------------
# Consistency verification
# ------------------------------------------------------------------

def test_brokers_hold_identical_messages_after_replication():
    queue = new_queue("consistency")

    try:
        for i in range(10):
            source = BROKERS[i % len(BROKERS)]
            r = requests.post(
                f"{source}/queues/{queue}/messages",
                json={"body": f"message {i}"},
                timeout=10,
            )
            assert r.status_code == 200

        report = consistency_check.verify(only_queues=[queue])

        assert report["consistent"] is True
        assert report["identical"] == 10

    finally:
        drain_queue(queue)


@needs_docker
def test_a_broker_that_missed_messages_is_detected():
    queue = new_queue("diverge")

    try:
        assert compose("stop", "broker3").returncode == 0

        for i in range(5):
            requests.post(
                f"{BROKERS[0]}/queues/{queue}/messages",
                json={"body": f"missed {i}"},
                timeout=10,
            )

        assert compose("start", "broker3").returncode == 0
        wait_for_broker(BROKERS[2])

        report = consistency_check.verify(only_queues=[queue], attempts=2, delay=1)

        assert report["consistent"] is False
        assert len(report["missing"]) == 5
        assert all(item["missing_on"] == ["broker3"] for item in report["missing"])

    finally:
        compose("start", "broker3")
        wait_for_broker(BROKERS[2])
        drain_queue(queue)