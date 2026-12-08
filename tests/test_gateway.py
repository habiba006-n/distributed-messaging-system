import json
import time

import pytest
import requests
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

from helpers import BROKER, GATEWAY, GATEWAY_WS, recv_until

pytestmark = pytest.mark.usefixtures("stack")


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------

def is_type(kind):
    return lambda data: data.get("type") == kind


def say(ws, to, text):
    ws.send(json.dumps({"to": to, "text": text}))


def send_and_confirm(ws, to, text):
    """Send a text message and return the 'sent' confirmation event."""
    say(ws, to, text)
    sent = recv_until(ws, is_type("sent"))
    assert sent["ok"] is True
    return sent


def history(user, other):
    r = requests.get(
        f"{GATEWAY}/history",
        params={"token": user.token, "with": other.name},
        timeout=10,
    )
    assert r.status_code == 200, r.text
    return r.json()["messages"]


def delete(user, message_id, scope):
    return requests.delete(
        f"{GATEWAY}/messages/{message_id}",
        params={"token": user.token, "scope": scope},
        timeout=10,
    )


def block(user, other_name):
    return requests.post(
        f"{GATEWAY}/blocks/{other_name}",
        params={"token": user.token},
        timeout=10,
    )


def unblock(user, other_name):
    return requests.delete(
        f"{GATEWAY}/blocks/{other_name}",
        params={"token": user.token},
        timeout=10,
    )


def block_status(user, other_name):
    r = requests.get(
        f"{GATEWAY}/blocks/status",
        params={"token": user.token, "with": other_name},
        timeout=10,
    )
    assert r.status_code == 200, r.text
    return r.json()


def upload(user, to_name, filename="note.txt", content=b"hello", caption=""):
    return requests.post(
        f"{GATEWAY}/files",
        data={"token": user.token, "to": to_name, "caption": caption},
        files={"file": (filename, content)},
        timeout=60,
    )


# ------------------------------------------------------------------
# Connection and presence
# ------------------------------------------------------------------

def test_websocket_rejects_an_invalid_token():
    ws = connect(f"{GATEWAY_WS}?token=not-a-real-token", open_timeout=10)

    with pytest.raises(ConnectionClosed) as info:
        ws.recv(timeout=5)

    assert info.value.rcvd is not None
    assert info.value.rcvd.code == 4401


def test_presence_snapshot_is_sent_on_connect(make_user, open_ws):
    alice = make_user()
    ws = open_ws(alice)
    snapshot = recv_until(ws, is_type("presence_snapshot"))
    assert alice.name in snapshot["users"]


def test_presence_updates_when_users_connect_and_leave(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a = open_ws(alice)
    recv_until(ws_a, is_type("presence_snapshot"))

    ws_b = open_ws(bob)
    joined = recv_until(
        ws_a,
        lambda d: d.get("type") == "presence_update"
        and d.get("username") == bob.name,
    )
    assert joined["online"] is True

    ws_b.close()
    left = recv_until(
        ws_a,
        lambda d: d.get("type") == "presence_update"
        and d.get("username") == bob.name
        and d.get("online") is False,
    )
    assert left["online"] is False


# ------------------------------------------------------------------
# Sending and receiving messages
# ------------------------------------------------------------------

def test_message_is_delivered_to_the_recipient(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a, ws_b = open_ws(alice), open_ws(bob)

    sent = send_and_confirm(ws_a, bob.name, "hello bob")
    assert sent["status"] == "SENT"
    assert sent["queued"] is True  # accepted by a broker

    got = recv_until(ws_b, is_type("message"))
    assert got["from"] == alice.name
    assert got["text"] == "hello bob"
    assert got["id"] == sent["id"]


def test_recipient_that_is_offline_gets_the_message_later(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a = open_ws(alice)
    send_and_confirm(ws_a, bob.name, "are you there?")

    # Bob connects only now: the message waited in his mailbox at the broker.
    ws_b = open_ws(bob)
    got = recv_until(ws_b, is_type("message"), timeout=10)
    assert got["text"] == "are you there?"


def test_delivery_and_read_receipts(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a, ws_b = open_ws(alice), open_ws(bob)

    sent = send_and_confirm(ws_a, bob.name, "receipt please")
    got = recv_until(ws_b, is_type("message"))

    # Bob's application confirms the reception: Alice sees DELIVERED.
    ws_b.send(json.dumps({"type": "delivery_ack", "id": got["id"]}))
    delivered = recv_until(
        ws_a,
        lambda d: d.get("type") == "message_status"
        and d.get("status") == "DELIVERED",
    )
    assert sent["id"] in delivered["ids"]

    # Bob reads the conversation: Alice sees READ.
    ws_b.send(json.dumps({"type": "read", "with": alice.name, "ids": [got["id"]]}))
    read = recv_until(
        ws_a,
        lambda d: d.get("type") == "message_status"
        and d.get("status") == "READ",
    )
    assert sent["id"] in read["ids"]
    assert history(alice, bob)[-1]["status"] == "READ"


def test_only_the_recipient_can_acknowledge_a_message(make_user, open_ws):
    alice, bob, carol = make_user(), make_user(), make_user()
    ws_a, ws_c = open_ws(alice), open_ws(carol)
    sent = send_and_confirm(ws_a, bob.name, "for bob only")

    # Carol tries to mark Alice's message to Bob as delivered and read.
    ws_c.send(json.dumps({"type": "delivery_ack", "id": sent["id"]}))
    ws_c.send(json.dumps({"type": "read", "with": alice.name, "ids": [sent["id"]]}))
    time.sleep(2)

    assert history(alice, bob)[-1]["status"] == "SENT"


def test_cannot_message_yourself(make_user, open_ws):
    alice = make_user()
    ws = open_ws(alice)
    say(ws, alice.name, "talking to myself")
    recv_until(ws, is_type("blocked"))


def test_special_characters_are_kept_as_plain_text(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a, ws_b = open_ws(alice), open_ws(bob)
    text = "'; DROP TABLE messages; -- <script>alert(1)</script>"

    send_and_confirm(ws_a, bob.name, text)
    got = recv_until(ws_b, is_type("message"))

    assert got["text"] == text
    assert history(alice, bob)[-1]["text"] == text


# ------------------------------------------------------------------
# History
# ------------------------------------------------------------------

def test_messages_are_stored_in_history_in_order(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a = open_ws(alice)
    send_and_confirm(ws_a, bob.name, "first")
    send_and_confirm(ws_a, bob.name, "second")

    messages = history(alice, bob)
    assert [m["text"] for m in messages] == ["first", "second"]
    assert messages[0]["from"] == alice.name
    # Bob sees the same conversation.
    assert [m["text"] for m in history(bob, alice)] == ["first", "second"]


def test_history_is_private(make_user, open_ws):
    alice, bob, carol = make_user(), make_user(), make_user()
    ws_a = open_ws(alice)
    send_and_confirm(ws_a, bob.name, "private")

    # Carol asks for her own conversation with Alice: nothing from Bob's.
    assert history(carol, alice) == []


def test_history_requires_a_valid_token():
    r = requests.get(
        f"{GATEWAY}/history",
        params={"token": "bad-token", "with": "someone"},
        timeout=10,
    )
    assert r.status_code == 401


# ------------------------------------------------------------------
# Blocking
# ------------------------------------------------------------------

def test_block_prevents_messages_in_both_directions(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a, ws_b = open_ws(alice), open_ws(bob)

    assert block(alice, bob.name).status_code == 200

    say(ws_b, alice.name, "can you read this?")
    blocked = recv_until(ws_b, is_type("blocked"))
    assert blocked["to"] == alice.name

    say(ws_a, bob.name, "and this?")
    recv_until(ws_a, is_type("blocked"))


def test_block_status_and_unblock(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_b = open_ws(bob)

    assert block_status(alice, bob.name) == {
        "blocked_by_me": False,
        "blocked_me": False,
    }

    assert block(alice, bob.name).status_code == 200
    assert block_status(alice, bob.name) == {
        "blocked_by_me": True,
        "blocked_me": False,
    }
    assert block_status(bob, alice.name) == {
        "blocked_by_me": False,
        "blocked_me": True,
    }

    assert unblock(alice, bob.name).status_code == 200
    assert block_status(alice, bob.name)["blocked_by_me"] is False

    # Messaging works again.
    send_and_confirm(ws_b, alice.name, "back to normal")


def test_cannot_block_yourself(make_user):
    alice = make_user()
    assert block(alice, alice.name).status_code == 400


def test_blocking_requires_a_valid_token():
    r = requests.post(
        f"{GATEWAY}/blocks/someone",
        params={"token": "bad-token"},
        timeout=10,
    )
    assert r.status_code == 401


# ------------------------------------------------------------------
# Deleting messages
# ------------------------------------------------------------------

def test_only_the_sender_can_delete_for_everyone(make_user, open_ws):
    alice, bob, carol = make_user(), make_user(), make_user()
    ws_a = open_ws(alice)
    sent = send_and_confirm(ws_a, bob.name, "secret")

    assert delete(bob, sent["id"], "everyone").status_code == 403    # recipient
    assert delete(carol, sent["id"], "everyone").status_code == 404  # stranger

    entry = [m for m in history(alice, bob) if m["id"] == sent["id"]][0]
    assert entry["text"] == "secret"
    assert entry["deleted"] is False

    assert delete(alice, sent["id"], "everyone").status_code == 200

    for viewer, other in ((alice, bob), (bob, alice)):
        entry = [m for m in history(viewer, other) if m["id"] == sent["id"]][0]
        assert entry["deleted"] is True
        assert entry["text"] == ""


def test_delete_for_me_hides_the_message_only_for_me(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a = open_ws(alice)
    sent = send_and_confirm(ws_a, bob.name, "just for now")

    assert delete(bob, sent["id"], "me").status_code == 200

    assert sent["id"] not in [m["id"] for m in history(bob, alice)]
    assert sent["id"] in [m["id"] for m in history(alice, bob)]


def test_delete_requests_are_validated(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a = open_ws(alice)
    sent = send_and_confirm(ws_a, bob.name, "validate me")

    assert delete(alice, sent["id"], "nobody").status_code == 400
    assert delete(alice, "unknown-message-id", "me").status_code == 404
    assert delete(alice, "unknown-message-id", "everyone").status_code == 404

    bad = requests.delete(
        f"{GATEWAY}/messages/{sent['id']}",
        params={"token": "bad-token", "scope": "me"},
        timeout=10,
    )
    assert bad.status_code == 401


def test_a_deleted_message_is_never_delivered(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a = open_ws(alice)
    sent = send_and_confirm(ws_a, bob.name, "oops, wrong chat")
    assert delete(alice, sent["id"], "everyone").status_code == 200

    # Bob connects after the deletion: nothing must arrive.
    ws_b = open_ws(bob)

    with pytest.raises(AssertionError):
        recv_until(ws_b, is_type("message"), timeout=3)


# ------------------------------------------------------------------
# File sharing
# ------------------------------------------------------------------

def test_file_upload_and_download(make_user):
    alice, bob, carol = make_user(), make_user(), make_user()

    r = upload(alice, bob.name, "note.txt", b"hello", caption="my notes")
    assert r.status_code == 200

    attachment = r.json()["attachment"]
    assert attachment["filename"] == "note.txt"
    assert attachment["size"] == 5

    url = f"{GATEWAY}/files/{attachment['id']}"

    ok = requests.get(url, params={"token": bob.token}, timeout=10)
    assert ok.status_code == 200
    assert ok.content == b"hello"

    # The sender can read it too, strangers and anonymous users cannot.
    assert requests.get(url, params={"token": alice.token}, timeout=10).status_code == 200
    assert requests.get(url, params={"token": carol.token}, timeout=10).status_code == 403
    assert requests.get(url, params={"token": "bad-token"}, timeout=10).status_code == 401

    # The message appears in the history with its attachment.
    last = history(bob, alice)[-1]
    assert last["text"] == "my notes"
    assert last["attachment"]["id"] == attachment["id"]


def test_recipient_receives_the_file_message_over_websocket(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_b = open_ws(bob)

    assert upload(alice, bob.name, caption="see attached").status_code == 200

    got = recv_until(ws_b, is_type("message"), timeout=10)
    assert got["text"] == "see attached"
    assert got["attachment"]["filename"] == "note.txt"


def test_unsupported_file_type_is_rejected(make_user):
    alice, bob = make_user(), make_user()
    assert upload(alice, bob.name, "virus.exe", b"MZ").status_code == 400


def test_empty_file_is_rejected(make_user):
    alice, bob = make_user(), make_user()
    assert upload(alice, bob.name, "empty.txt", b"").status_code == 400


def test_file_larger_than_10_mb_is_rejected(make_user):
    alice, bob = make_user(), make_user()
    too_big = b"a" * (10 * 1024 * 1024 + 1)
    assert upload(alice, bob.name, "big.txt", too_big).status_code == 413


def test_cannot_send_a_file_to_yourself(make_user):
    alice = make_user()
    assert upload(alice, alice.name).status_code == 400


def test_file_name_is_sanitised(make_user):
    alice, bob = make_user(), make_user()
    r = upload(alice, bob.name, "../../evil.txt", b"x")
    assert r.status_code == 200
    assert r.json()["attachment"]["filename"] == "evil.txt"


def test_blocked_users_cannot_send_files(make_user):
    alice, bob = make_user(), make_user()
    assert block(alice, bob.name).status_code == 200
    assert upload(bob, alice.name).status_code == 403


def test_upload_requires_a_valid_token():
    r = requests.post(
        f"{GATEWAY}/files",
        data={"token": "bad-token", "to": "someone"},
        files={"file": ("note.txt", b"hello")},
        timeout=10,
    )
    assert r.status_code == 401


def test_attachment_of_a_deleted_message_is_gone(make_user):
    alice, bob = make_user(), make_user()
    r = upload(alice, bob.name)
    assert r.status_code == 200

    message_id = r.json()["message"]["id"]
    file_id = r.json()["attachment"]["id"]

    assert delete(alice, message_id, "everyone").status_code == 200

    gone = requests.get(
        f"{GATEWAY}/files/{file_id}",
        params={"token": bob.token},
        timeout=10,
    )
    assert gone.status_code == 410


# ------------------------------------------------------------------
# Duplicate protection
# ------------------------------------------------------------------

def test_a_duplicate_of_a_delivered_message_is_not_delivered_again(make_user, open_ws):
    alice, bob = make_user(), make_user()
    ws_a, ws_b = open_ws(alice), open_ws(bob)

    sent = send_and_confirm(ws_a, bob.name, "only once please")
    got = recv_until(ws_b, is_type("message"))

    # Bob's application confirms the reception (status DELIVERED).
    ws_b.send(json.dumps({"type": "delivery_ack", "id": got["id"]}))
    recv_until(
        ws_a,
        lambda d: d.get("type") == "message_status"
        and d.get("status") == "DELIVERED",
    )

    # The same message shows up again in Bob's mailbox: a retry, or a stale
    # copy on a broker that missed the acknowledgement.
    duplicate = {
        "id": sent["id"],
        "from": alice.name,
        "to": bob.name,
        "text": "only once please",
        "ts": got["ts"],
        "status": "SENT",
    }
    r = requests.post(
        f"{BROKER}/queues/inbox-{bob.name}/messages",
        json={"body": json.dumps(duplicate)},
        timeout=10,
    )
    assert r.status_code == 200

    # It must be dropped, not pushed to Bob a second time...
    with pytest.raises(AssertionError):
        recv_until(ws_b, is_type("message"), timeout=3)

    # ...and it must be removed from the broker.
    stats = requests.get(f"{BROKER}/stats", timeout=10).json()
    assert stats["queues"].get(f"inbox-{bob.name}", 0) == 0