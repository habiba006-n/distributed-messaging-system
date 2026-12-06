import json
import subprocess
import time
from collections import namedtuple
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent

USERS = "http://localhost:9000"
GATEWAY = "http://localhost:9100"
GATEWAY_WS = "ws://localhost:9100/ws"
BROKERS = [
    "http://localhost:8001",
    "http://localhost:8002",
    "http://localhost:8003",
]
BROKER = BROKERS[0]

# Every account created by the tests starts with this prefix, so the
# clean-up can delete them without ever touching a real user.
TEST_PREFIX = "autotest"

User = namedtuple("User", ["name", "password", "token"])


def stack_is_up():
    """True when the users service, the gateway and broker1 all answer."""
    try:
        return (
            requests.get(f"{USERS}/users", timeout=3).status_code == 200
            and requests.get(f"{GATEWAY}/docs", timeout=3).status_code == 200
            and requests.get(f"{BROKER}/stats", timeout=3).status_code == 200
        )
    except requests.RequestException:
        return False


def recv_until(ws, predicate, timeout=8):
    """Read WebSocket events until one matches `predicate`.

    Other events (presence updates, block updates...) are ignored, because
    other users may be connected to the system while the tests run.
    Raises AssertionError if nothing matches in time.
    """
    deadline = time.time() + timeout

    while True:
        remaining = deadline - time.time()

        if remaining <= 0:
            raise AssertionError("the expected event did not arrive in time")

        try:
            raw = ws.recv(timeout=remaining)
        except TimeoutError:
            raise AssertionError("the expected event did not arrive in time")

        data = json.loads(raw)

        if predicate(data):
            return data


def drain_queue(queue, broker=BROKER):
    """Consume and acknowledge every message of a queue (also removes the
    copies on the other brokers, because acknowledgements are replicated)."""
    for _ in range(500):
        try:
            r = requests.get(f"{broker}/queues/{queue}/messages", timeout=3)

            if r.status_code != 200:
                return

            requests.post(f"{broker}/messages/{r.json()['id']}/ack", timeout=3)

        except requests.RequestException:
            return


def drain_inbox(username):
    drain_queue(f"inbox-{username}")


CLEANUP_SQL = f"""
DELETE FROM messages
 WHERE sender LIKE '{TEST_PREFIX}%' OR recipient LIKE '{TEST_PREFIX}%';
DELETE FROM attachments
 WHERE sender LIKE '{TEST_PREFIX}%' OR recipient LIKE '{TEST_PREFIX}%';
DELETE FROM user_blocks
 WHERE blocker LIKE '{TEST_PREFIX}%' OR blocked LIKE '{TEST_PREFIX}%';
DELETE FROM tokens WHERE username LIKE '{TEST_PREFIX}%';
DELETE FROM users WHERE username LIKE '{TEST_PREFIX}%';
"""


def cleanup_test_data():
    """Delete the accounts, messages and attachment records created by the
    tests. Does nothing (silently) if the docker CLI is not available."""
    try:
        subprocess.run(
            [
                "docker", "compose", "exec", "-T", "postgres",
                "psql", "-U", "chat", "-d", "chatdb", "-c", CLEANUP_SQL,
            ],
            cwd=ROOT,
            capture_output=True,
            timeout=60,
        )
    except (OSError, subprocess.SubprocessError):
        pass