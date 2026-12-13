import uuid

import pytest
import requests
from websockets.sync.client import connect

from helpers import (
    GATEWAY_WS,
    TEST_PREFIX,
    USERS,
    User,
    cleanup_test_data,
    drain_inbox,
    stack_is_up,
)


@pytest.fixture(scope="session")
def stack():
    """Used by the integration tests: they are skipped when the system is
    not running, and the test accounts are deleted when the session ends."""
    if not stack_is_up():
        pytest.skip("The system is not running: start it with 'docker compose up -d'")

    yield

    cleanup_test_data()


@pytest.fixture
def make_user(stack):
    """Factory that creates a brand new account and logs it in."""
    created = []

    def factory():
        name = f"{TEST_PREFIX}{uuid.uuid4().hex[:8]}"
        password = "pass1234"

        r = requests.post(
            f"{USERS}/register",
            json={"username": name, "password": password},
            timeout=10,
        )
        assert r.status_code == 200, r.text

        r = requests.post(
            f"{USERS}/login",
            json={"username": name, "password": password},
            timeout=10,
        )
        assert r.status_code == 200, r.text

        created.append(name)

        return User(name, password, r.json()["token"])

    yield factory

    for name in created:
        drain_inbox(name)


@pytest.fixture
def open_ws():
    """Factory that opens a WebSocket to the gateway for a user and
    closes every socket at the end of the test."""
    sockets = []

    def factory(user):
        ws = connect(f"{GATEWAY_WS}?token={user.token}", open_timeout=10)
        sockets.append(ws)
        return ws

    yield factory

    for ws in sockets:
        try:
            ws.close()
        except Exception:
            pass