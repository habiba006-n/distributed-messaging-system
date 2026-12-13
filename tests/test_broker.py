import time

from fastapi.testclient import TestClient

import main

client = TestClient(main.app)


def setup_function():
    """Runs before each test: empty the broker and disable replication."""
    main.queues.clear()
    main.in_flight.clear()
    main.PEERS.clear()


def test_publish_and_consume():
    client.post("/queues/q1/messages", json={"body": "hello"})
    r = client.get("/queues/q1/messages")
    assert r.status_code == 200
    assert r.json()["body"] == "hello"


def test_empty_queue_returns_404():
    r = client.get("/queues/empty/messages")
    assert r.status_code == 404


def test_fifo_order():
    client.post("/queues/q1/messages", json={"body": "first"})
    client.post("/queues/q1/messages", json={"body": "second"})
    assert client.get("/queues/q1/messages").json()["body"] == "first"
    assert client.get("/queues/q1/messages").json()["body"] == "second"


def test_ack_removes_message_from_in_flight():
    client.post("/queues/q1/messages", json={"body": "x"})
    msg = client.get("/queues/q1/messages").json()
    assert len(main.in_flight) == 1
    r = client.post(f"/messages/{msg['id']}/ack")
    assert r.status_code == 200
    assert len(main.in_flight) == 0


def test_ack_unknown_message_is_ignored():
    # An ack is idempotent: replicas may receive it for a message they
    # do not hold (any more), and this must not be an error.
    r = client.post("/messages/unknown-id/ack")
    assert r.status_code == 200


def test_ack_removes_a_message_that_is_still_queued():
    # A replica keeps its copy in the queue until the ack arrives from a peer.
    client.post("/queues/q1/messages", json={"body": "x", "id": "m1"})
    r = client.post("/messages/m1/ack", params={"replicate": "false"})
    assert r.status_code == 200
    assert client.get("/queues/q1/messages").status_code == 404


def test_duplicate_message_id_is_ignored():
    client.post("/queues/q1/messages", json={"body": "x", "id": "same"})
    r = client.post("/queues/q1/messages", json={"body": "x", "id": "same"})
    assert r.json()["status"] == "already_exists"
    assert len(main.queues["q1"]) == 1


def test_redelivery_after_timeout():
    client.post("/queues/q1/messages", json={"body": "x"})
    msg = client.get("/queues/q1/messages").json()
    # Pretend the delivery happened a long time ago.
    queue_name, message, _ = main.in_flight[msg["id"]]
    main.in_flight[msg["id"]] = (queue_name, message, 0)
    # Apply the redelivery logic by hand.
    now = time.time()
    for mid, (q, m, t) in list(main.in_flight.items()):
        if now - t > main.ACK_TIMEOUT:
            del main.in_flight[mid]
            main.queues[q].appendleft(m)
    r = client.get("/queues/q1/messages")
    assert r.status_code == 200
    assert r.json()["id"] == msg["id"]


# ----------------------------------------------------------------------
# Durable storage
# ----------------------------------------------------------------------

def restart_broker():
    """Simulate a crash: memory is lost, the SQLite file survives."""
    main.queues.clear()
    main.in_flight.clear()
    main.db_conn.close()
    main.init_storage()


def use_temp_db(tmp_path):
    main.DB_PATH = str(tmp_path / "broker.db")
    main.init_storage()


def release_db():
    if main.db_conn is not None:
        main.db_conn.close()
    main.db_conn = None
    main.DB_PATH = ""


def test_message_survives_restart(tmp_path):
    use_temp_db(tmp_path)
    try:
        client.post("/queues/q1/messages", json={"body": "persist me"})
        restart_broker()
        r = client.get("/queues/q1/messages")
        assert r.status_code == 200
        assert r.json()["body"] == "persist me"
    finally:
        release_db()


def test_acked_message_is_not_recovered(tmp_path):
    use_temp_db(tmp_path)
    try:
        client.post("/queues/q1/messages", json={"body": "done"})
        msg = client.get("/queues/q1/messages").json()
        client.post(f"/messages/{msg['id']}/ack")
        restart_broker()
        assert client.get("/queues/q1/messages").status_code == 404
    finally:
        release_db()


def test_unacked_message_comes_back_after_restart(tmp_path):
    use_temp_db(tmp_path)
    try:
        client.post("/queues/q1/messages", json={"body": "unfinished"})
        client.get("/queues/q1/messages")  # delivered, never acked
        restart_broker()
        r = client.get("/queues/q1/messages")
        assert r.status_code == 200
        assert r.json()["body"] == "unfinished"
    finally:
        release_db()


# ----------------------------------------------------------------------
# Snapshot (used to compare the brokers)
# ----------------------------------------------------------------------

def test_snapshot_lists_pending_messages_with_a_fingerprint():
    client.post("/queues/q1/messages", json={"body": "a", "id": "m1"})
    client.post("/queues/q1/messages", json={"body": "b", "id": "m2"})
    client.get("/queues/q1/messages")  # m1 is now in flight but still pending

    pending = client.get("/snapshot").json()["pending"]

    assert set(pending["q1"]) == {"m1", "m2"}
    assert pending["q1"]["m1"] != pending["q1"]["m2"]  # different bodies


def test_snapshot_forgets_acknowledged_messages():
    client.post("/queues/q1/messages", json={"body": "a", "id": "m1"})
    client.post("/messages/m1/ack", params={"replicate": "false"})

    assert client.get("/snapshot").json()["pending"] == {}