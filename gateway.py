import asyncio
import json
import os
import time
import uuid

import httpx
import psycopg2
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

USERS_URL = os.getenv("USERS_URL", "http://localhost:9000")
DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://chat:chatpass@localhost:5432/chatdb"
)
BROKERS = os.getenv(
    "BROKER_URLS",
    "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003",
).split(",")

app = FastAPI(title="Chat Gateway")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
client = httpx.AsyncClient(timeout=2)
current = 0  # index of the last working broker
background = set()  # keeps references to background tasks

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    text TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS messages_pair_idx
    ON messages (sender, recipient, created_at);
"""
table_ready = False


# ---------------------------------------------------------------- database
def db_store(mid, sender, recipient, text, ts):
    """Blocking function: runs in a worker thread, never in the event loop."""
    global table_ready
    conn = psycopg2.connect(DATABASE_URL, connect_timeout=3)
    try:
        with conn:
            with conn.cursor() as cur:
                if not table_ready:
                    cur.execute(CREATE_SQL)
                cur.execute(
                    "INSERT INTO messages (id, sender, recipient, text, created_at) "
                    "VALUES (%s, %s, %s, %s, to_timestamp(%s)) "
                    "ON CONFLICT (id) DO NOTHING",
                    (mid, sender, recipient, text, ts),
                )
        table_ready = True
    finally:
        conn.close()


def db_history(user, other, limit):
    global table_ready
    conn = psycopg2.connect(DATABASE_URL, connect_timeout=3)
    try:
        with conn:
            with conn.cursor() as cur:
                if not table_ready:
                    cur.execute(CREATE_SQL)
                cur.execute(
                    "SELECT id, sender, text, EXTRACT(EPOCH FROM created_at) "
                    "FROM messages "
                    "WHERE (sender = %s AND recipient = %s) "
                    "   OR (sender = %s AND recipient = %s) "
                    "ORDER BY created_at DESC LIMIT %s",
                    (user, other, other, user, limit),
                )
                rows = cur.fetchall()
        table_ready = True
    finally:
        conn.close()
    rows.reverse()  # oldest first
    return [
        {"id": r[0], "from": r[1], "text": r[2], "ts": float(r[3])} for r in rows
    ]


async def store_history(mid, sender, recipient, text, ts):
    """Background task: a database failure must never break message delivery."""
    try:
        await asyncio.to_thread(db_store, mid, sender, recipient, text, ts)
    except psycopg2.Error as e:
        print(f"History store failed: {e}")


# ----------------------------------------------------------------- brokers
async def broker_publish(queue, body):
    """Put a message in a queue, trying brokers starting from the last good one."""
    global current
    for offset in range(len(BROKERS)):
        idx = (current + offset) % len(BROKERS)
        try:
            r = await client.post(
                f"{BROKERS[idx]}/queues/{queue}/messages", json={"body": body}
            )
            r.raise_for_status()
            current = idx
            return True
        except httpx.HTTPError:
            print(f"Broker {BROKERS[idx]} unavailable (publish)")
    return False


async def broker_fetch(queue):
    """Take one message. Returns (broker_index, message) or (None, None)."""
    global current
    for offset in range(len(BROKERS)):
        idx = (current + offset) % len(BROKERS)
        try:
            r = await client.get(f"{BROKERS[idx]}/queues/{queue}/messages")
        except httpx.HTTPError:
            print(f"Broker {BROKERS[idx]} unavailable (fetch)")
            continue
        current = idx
        if r.status_code == 200:
            return idx, r.json()
        return idx, None  # 404 means the queue is simply empty
    return None, None


# -------------------------------------------------------------------- auth
async def verify(token):
    """Returns the username, or None if the token is invalid.
    Raises httpx.HTTPError if the users service is unreachable."""
    r = await client.get(f"{USERS_URL}/verify", params={"token": token})
    if r.status_code == 200:
        return r.json()["username"]
    return None


# ----------------------------------------------------------------- history
@app.get("/history")
async def history(
    token: str, with_user: str = Query(..., alias="with"), limit: int = 100
):
    try:
        username = await verify(token)
    except httpx.HTTPError:
        raise HTTPException(503, "Users service unavailable")
    if not username:
        raise HTTPException(401, "Invalid token")
    other = with_user.strip().lower()
    limit = max(1, min(limit, 200))
    try:
        messages = await asyncio.to_thread(db_history, username, other, limit)
    except psycopg2.Error as e:
        print(f"History read failed: {e}")
        raise HTTPException(503, "History unavailable")
    return {"messages": messages}


# --------------------------------------------------------------- websocket
async def pusher(ws, username):
    """Runs while the user is connected: forwards inbox messages to the browser."""
    queue = f"inbox-{username}"
    while True:
        idx, msg = await broker_fetch(queue)
        if msg is None:
            await asyncio.sleep(0.5)
            continue
        payload = json.loads(msg["body"])
        payload["type"] = "message"
        payload["id"] = payload.get("id") or msg["id"]
        await ws.send_json(payload)  # if this fails, no ack, so redelivery later
        try:
            await client.post(f"{BROKERS[idx]}/messages/{msg['id']}/ack")
        except httpx.HTTPError:
            print("Ack failed, message will be redelivered")


@app.websocket("/ws")
async def chat(ws: WebSocket, token: str):
    await ws.accept()
    try:
        username = await verify(token)
    except httpx.HTTPError:
        await ws.close(code=1011)
        return
    if not username:
        await ws.close(code=4401)
        return
    print(f"{username} connected")

    task = asyncio.create_task(pusher(ws, username))
    try:
        while True:
            data = await ws.receive_json()
            to = str(data.get("to", "")).strip().lower()
            text = str(data.get("text", "")).strip()
            if not to or not text:
                continue
            mid = uuid.uuid4().hex
            ts = time.time()
            body = json.dumps(
                {"id": mid, "from": username, "to": to, "text": text, "ts": ts}
            )
            ok = await broker_publish(f"inbox-{to}", body)
            if ok:
                t = asyncio.create_task(store_history(mid, username, to, text, ts))
                background.add(t)
                t.add_done_callback(background.discard)
            await ws.send_json(
                {"type": "sent", "ok": ok, "to": to, "text": text, "id": mid, "ts": ts}
            )
    except WebSocketDisconnect:
        print(f"{username} disconnected")
    finally:
        task.cancel()