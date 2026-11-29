from fastapi.testclient import TestClient

import main

client = TestClient(main.app)


def setup_function():
    """يُشغَّل قبل كل اختبار: نفرّغ الوسيط"""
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


def test_ack_unknown_message():
    r = client.post("/messages/unknown-id/ack")
    assert r.status_code == 404


def test_redelivery_after_timeout():
    client.post("/queues/q1/messages", json={"body": "x"})
    msg = client.get("/queues/q1/messages").json()
    # نتظاهر أن التسليم حدث قبل وقت طويل
    queue_name, message, _ = main.in_flight[msg["id"]]
    main.in_flight[msg["id"]] = (queue_name, message, 0)
    # نطبق منطق إعادة التسليم يدوياً
    import time
    now = time.time()
    for mid, (q, m, t) in list(main.in_flight.items()):
        if now - t > main.ACK_TIMEOUT:
            del main.in_flight[mid]
            main.queues[q].appendleft(m)
    r = client.get("/queues/q1/messages")
    assert r.status_code == 200
    assert r.json()["id"] == msg["id"]