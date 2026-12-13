import asyncio
import hashlib
import os
import sqlite3
import threading
import time
from collections import deque
from uuid import uuid4

import requests
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="Mini Message Broker")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

queues = {}
in_flight = {}

ACK_TIMEOUT = 10

PEERS = [
    peer for peer in os.getenv("PEERS", "").split(",")
    if peer
]

# Durable storage: path of this broker's own SQLite file.
# Empty = memory only (this is what the unit tests use).
DB_PATH = os.getenv("DB_PATH", "")
db_conn = None

# One lock protects the in-memory state AND the SQLite file together.
# FastAPI runs "def" endpoints in a thread pool, so two requests can touch
# the queues at the same moment (for example a publish and an ack).
state_lock = threading.RLock()


class MessageIn(BaseModel):
    body: str
    id: str | None = None


# ------------------------------------------------------------------
# Durable storage (every function below is called with state_lock held,
# except init_storage which takes the lock itself)
# ------------------------------------------------------------------

def init_storage():
    """Open the SQLite file and reload every message that was not acknowledged."""
    global db_conn

    if not DB_PATH:
        return

    db_conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    db_conn.execute("PRAGMA journal_mode=WAL")
    db_conn.execute("PRAGMA synchronous=NORMAL")
    db_conn.execute(
        "CREATE TABLE IF NOT EXISTS messages ("
        " seq INTEGER PRIMARY KEY AUTOINCREMENT,"
        " id TEXT UNIQUE NOT NULL,"
        " queue TEXT NOT NULL,"
        " body TEXT NOT NULL)"
    )
    db_conn.commit()

    rows = db_conn.execute(
        "SELECT id, queue, body FROM messages ORDER BY seq"
    ).fetchall()

    with state_lock:
        for message_id, queue_name, body in rows:
            queues.setdefault(queue_name, deque()).append(
                {"id": message_id, "body": body}
            )

    print(f"Recovered {len(rows)} messages from {DB_PATH}")


def store_message(queue_name, message):
    if db_conn is None:
        return

    db_conn.execute(
        "INSERT OR IGNORE INTO messages (id, queue, body) VALUES (?, ?, ?)",
        (message["id"], queue_name, message["body"])
    )
    db_conn.commit()


def delete_message(message_id):
    if db_conn is None:
        return

    db_conn.execute("DELETE FROM messages WHERE id = ?", (message_id,))
    db_conn.commit()


# ------------------------------------------------------------------
# API
# ------------------------------------------------------------------

@app.get("/")
def hello():
    return {"message": "Hello, broker is alive!"}


def message_exists(message_id):
    """Caller must hold state_lock."""
    for queue in queues.values():
        if any(msg["id"] == message_id for msg in queue):
            return True

    return any(
        data[1]["id"] == message_id
        for data in in_flight.values()
    )


@app.post("/queues/{queue_name}/messages")
def publish(queue_name: str, msg: MessageIn):
    message = {
        "id": msg.id or str(uuid4()),
        "body": msg.body
    }

    with state_lock:
        if message_exists(message["id"]):
            return {
                "status": "already_exists",
                "id": message["id"]
            }

        if queue_name not in queues:
            queues[queue_name] = deque()

        queues[queue_name].append(message)

        # Written to disk before the broker answers "published".
        store_message(queue_name, message)

    # Replicate only original publications.
    # Replicated messages already have an ID.
    if msg.id is None:
        for peer in PEERS:
            try:
                requests.post(
                    f"{peer}/queues/{queue_name}/messages",
                    json=message,
                    timeout=2
                )
            except requests.RequestException:
                print(f"Could not replicate to {peer}")

    return {
        "status": "published",
        "id": message["id"]
    }


@app.get("/queues/{queue_name}/messages")
def consume(queue_name: str):
    with state_lock:
        if queue_name not in queues or not queues[queue_name]:
            raise HTTPException(
                status_code=404,
                detail="No messages"
            )

        message = queues[queue_name].popleft()

        in_flight[message["id"]] = (
            queue_name,
            message,
            time.time()
        )

    return message


def remove_message(message_id):
    """Caller must hold state_lock."""

    # Remove the message from the local queues (in place: no queue is
    # ever replaced, so a concurrent publish cannot be lost).
    for queue in queues.values():
        for msg in queue:
            if msg["id"] == message_id:
                queue.remove(msg)
                break

    # Remove it from local in-flight messages.
    in_flight.pop(message_id, None)

    # Remove it from disk.
    delete_message(message_id)


@app.post("/messages/{message_id}/ack")
def ack(message_id: str, replicate: bool = True):
    # Remove this message locally.
    with state_lock:
        remove_message(message_id)

    # Propagate ACK to the other brokers.
    if replicate:
        for peer in PEERS:
            try:
                requests.post(
                    f"{peer}/messages/{message_id}/ack",
                    params={"replicate": "false"},
                    timeout=2
                )
            except requests.RequestException:
                print(f"Could not replicate ACK to {peer}")

    return {
        "status": "acked",
        "id": message_id
    }


@app.get("/stats")
def stats():
    with state_lock:
        return {
            "queues": {
                name: len(queue)
                for name, queue in queues.items()
            },
            "in_flight": len(in_flight),
            "persistent": db_conn is not None
        }


def digest(body):
    """Short fingerprint of a message body, used to compare the brokers."""
    return hashlib.sha256(body.encode("utf-8")).hexdigest()[:16]


@app.get("/snapshot")
def snapshot():
    """Read-only view used to check that the brokers hold the same messages:
    for each queue, the id and a fingerprint of every message still pending
    (waiting in the queue, or delivered but not acknowledged yet)."""
    pending = {}

    with state_lock:
        for queue_name, queue in queues.items():
            for msg in queue:
                pending.setdefault(queue_name, {})[msg["id"]] = digest(msg["body"])

        for queue_name, message, _delivered_at in in_flight.values():
            pending.setdefault(queue_name, {})[message["id"]] = digest(message["body"])

    return {"pending": pending}


@app.get("/export")
def export():
    """Full content of the pending messages (waiting or in flight).
    Used by a restarting peer to resynchronise itself."""
    items = []

    with state_lock:
        for queue_name, queue in queues.items():
            for msg in queue:
                items.append({"queue": queue_name, "id": msg["id"], "body": msg["body"]})

        for queue_name, message, _delivered_at in in_flight.values():
            items.append({"queue": queue_name, "id": message["id"], "body": message["body"]})

    return {"messages": items}


# ------------------------------------------------------------------
# Resynchronisation after a restart
# ------------------------------------------------------------------

def resync_from_peers():
    """After a restart, align local state with the union of all reachable peers.

    - A message held by a peer but missing here was published while we were
      down: add it.
    - A message held here but by no peer was acknowledged while we were down:
      remove it. This is only done when EVERY peer answered, otherwise a
      message that only we hold (peers were down when it was published)
      could be lost."""
    if not PEERS:
        return  # no peers (broker-solo): nothing to sync with

    union = {}
    all_reachable = True

    for peer in PEERS:
        try:
            r = requests.get(f"{peer}/export", timeout=3)
            r.raise_for_status()

            for m in r.json()["messages"]:
                union[m["id"]] = m
        except (requests.RequestException, KeyError, ValueError):
            all_reachable = False
            print(f"Resync: could not read {peer}")

    with state_lock:
        # Missing here: published elsewhere while we were down -> add locally.
        for m in union.values():
            if not message_exists(m["id"]):
                message = {"id": m["id"], "body": m["body"]}
                queues.setdefault(m["queue"], deque()).append(message)
                store_message(m["queue"], message)

        # Ghosts: acknowledged elsewhere while we were down -> remove locally.
        if all_reachable:
            local_ids = {msg["id"] for q in queues.values() for msg in q}
            local_ids |= set(in_flight.keys())

            for message_id in local_ids - set(union):
                remove_message(message_id)

    print(f"Resync done: {len(union)} messages seen on peers")


async def redelivery_checker():
    while True:
        await asyncio.sleep(1)

        now = time.time()

        with state_lock:
            for msg_id, (
                queue_name,
                message,
                delivered_at
            ) in list(in_flight.items()):

                if now - delivered_at > ACK_TIMEOUT:
                    del in_flight[msg_id]

                    if not message_exists(msg_id):
                        queues[queue_name].appendleft(message)

                    print(f"Redelivering message {msg_id}")


@app.on_event("startup")
async def start_checker():
    init_storage()
    await asyncio.to_thread(resync_from_peers)
    asyncio.create_task(redelivery_checker())