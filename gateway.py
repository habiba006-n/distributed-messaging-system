
import asyncio
import json
import mimetypes
import os
import re
import time
import uuid

from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import psycopg2

from fastapi import (
    FastAPI,
    HTTPException,
    Query,
    WebSocket,
    WebSocketDisconnect,
    UploadFile,
    File,
    Form,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse


# ============================================================
# CONFIGURATION
# ============================================================

USERS_URL = os.getenv("USERS_URL", "http://localhost:9000")

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://chat:chatpass@localhost:5432/chatdb"
)

BROKERS = [
    url.strip()
    for url in os.getenv(
        "BROKER_URLS",
        "http://127.0.0.1:8001,"
        "http://127.0.0.1:8002,"
        "http://127.0.0.1:8003"
    ).split(",")
    if url.strip()
]

UPLOAD_DIR = Path(os.getenv("UPLOAD_DIR", "uploads"))
MAX_FILE_SIZE = 10 * 1024 * 1024

ALLOWED_EXTENSIONS = {
    ".png", ".jpg", ".jpeg", ".gif", ".webp",
    ".pdf",
    ".doc", ".docx",
    ".xls", ".xlsx",
    ".ppt", ".pptx",
    ".txt", ".csv"
}

client = httpx.AsyncClient(timeout=5)

current = 0
background = set()

# Store all active WebSocket connections.
# One username can have multiple connections (different tabs/devices).
active_connections = {}


# ============================================================
# DATABASE
# ============================================================

def get_db():
    return psycopg2.connect(
        DATABASE_URL,
        connect_timeout=5
    )


def init_db():
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:

                # Attachments table
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS attachments (
                        id TEXT PRIMARY KEY,
                        sender TEXT NOT NULL,
                        recipient TEXT NOT NULL,
                        original_name TEXT NOT NULL,
                        stored_name TEXT NOT NULL,
                        content_type TEXT NOT NULL,
                        size BIGINT NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)

                # Messages table
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS messages (
                        id TEXT PRIMARY KEY,
                        sender TEXT NOT NULL,
                        recipient TEXT NOT NULL,
                        text TEXT NOT NULL DEFAULT '',
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    )
                """)

                # Migration for existing messages table
                cur.execute("""
                    ALTER TABLE messages
                    ADD COLUMN IF NOT EXISTS attachment_id TEXT
                    REFERENCES attachments(id)
                """)

                cur.execute("""
                    CREATE INDEX IF NOT EXISTS messages_pair_idx
                    ON messages (sender, recipient, created_at)
                """)

                # User block relationships
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS user_blocks (
                        blocker TEXT NOT NULL,
                        blocked TEXT NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        PRIMARY KEY (blocker, blocked),
                        CHECK (blocker <> blocked)
                    )
                """)

    finally:
        conn.close()


@asynccontextmanager
async def lifespan(app):
    await asyncio.to_thread(init_db)

    yield

    await client.aclose()


app = FastAPI(
    title="Chat Gateway",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ============================================================
# DATABASE MESSAGE OPERATIONS
# ============================================================

def db_store(mid, sender, recipient, text, ts):
    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO messages
                    (id, sender, recipient, text, created_at)
                    VALUES (%s, %s, %s, %s, to_timestamp(%s))
                    ON CONFLICT (id) DO NOTHING
                    """,
                    (mid, sender, recipient, text, ts)
                )

    finally:
        conn.close()


def db_history(user, other, limit):
    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:

                cur.execute(
                    """
                    SELECT
                        m.id,
                        m.sender,
                        m.text,
                        EXTRACT(EPOCH FROM m.created_at),
                        a.id,
                        a.original_name,
                        a.content_type,
                        a.size

                    FROM messages m

                    LEFT JOIN attachments a
                    ON m.attachment_id = a.id

                    WHERE
                        (m.sender = %s AND m.recipient = %s)
                        OR
                        (m.sender = %s AND m.recipient = %s)

                    ORDER BY m.created_at DESC

                    LIMIT %s
                    """,
                    (user, other, other, user, limit)
                )

                rows = cur.fetchall()

    finally:
        conn.close()

    rows.reverse()

    result = []

    for r in rows:

        attachment = None

        if r[4]:
            attachment = {
                "id": r[4],
                "filename": r[5],
                "content_type": r[6],
                "size": r[7],
                "url": f"/files/{r[4]}"
            }

        result.append({
            "id": r[0],
            "from": r[1],
            "text": r[2],
            "ts": float(r[3]),
            "attachment": attachment
        })

    return result


def db_store_attachment_message(
    mid,
    sender,
    recipient,
    ts,
    attachment,
    caption=""
):
    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:

                cur.execute(
                    """
                    INSERT INTO attachments
                    (
                        id,
                        sender,
                        recipient,
                        original_name,
                        stored_name,
                        content_type,
                        size
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        attachment["id"],
                        sender,
                        recipient,
                        attachment["filename"],
                        attachment["stored_name"],
                        attachment["content_type"],
                        attachment["size"]
                    )
                )

                cur.execute(
                    """
                    INSERT INTO messages
                    (
                        id,
                        sender,
                        recipient,
                        text,
                        created_at,
                        attachment_id
                    )
                    VALUES (%s, %s, %s, %s, to_timestamp(%s), %s)
                    """,
                    (
                        mid,
                        sender,
                        recipient,
                        caption,
                        ts,
                        attachment["id"]
                    )
                )

    finally:
        conn.close()


def db_get_attachment(file_id):
    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:

                cur.execute(
                    """
                    SELECT
                        sender,
                        recipient,
                        original_name,
                        stored_name,
                        content_type,
                        size
                    FROM attachments
                    WHERE id = %s
                    """,
                    (file_id,)
                )

                return cur.fetchone()

    finally:
        conn.close()


def db_block_user(blocker, blocked):
    conn = get_db()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO user_blocks (blocker, blocked)
                    VALUES (%s, %s)
                    ON CONFLICT (blocker, blocked) DO NOTHING
                """, (blocker, blocked))
    finally:
        conn.close()


def db_unblock_user(blocker, blocked):
    conn = get_db()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    DELETE FROM user_blocks
                    WHERE blocker = %s AND blocked = %s
                """, (blocker, blocked))
    finally:
        conn.close()


def db_is_blocked(user1, user2):
    conn = get_db()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT EXISTS (
                        SELECT 1 FROM user_blocks
                        WHERE (blocker = %s AND blocked = %s)
                           OR (blocker = %s AND blocked = %s)
                    )
                """, (user1, user2, user2, user1))
                return cur.fetchone()[0]
    finally:
        conn.close()


def db_get_block_status(user, other):
    conn = get_db()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT
                        EXISTS (SELECT 1 FROM user_blocks WHERE blocker = %s AND blocked = %s),
                        EXISTS (SELECT 1 FROM user_blocks WHERE blocker = %s AND blocked = %s)
                """, (user, other, other, user))
                row = cur.fetchone()
                return {"blocked_by_me": row[0], "blocked_me": row[1]}
    finally:
        conn.close()


async def is_blocked(user1, user2):
    return await asyncio.to_thread(
        db_is_blocked, user1.strip().lower(), user2.strip().lower()
    )


async def store_history(mid, sender, recipient, text, ts):
    try:
        await asyncio.to_thread(
            db_store,
            mid,
            sender,
            recipient,
            text,
            ts
        )

    except psycopg2.Error as e:
        print(f"History store failed: {e}")


# ============================================================
# BROKER OPERATIONS
# ============================================================

async def broker_publish(queue, body):
    global current

    if not BROKERS:
        return False

    for offset in range(len(BROKERS)):

        idx = (current + offset) % len(BROKERS)

        try:
            response = await client.post(
                f"{BROKERS[idx]}/queues/{queue}/messages",
                json={"body": body}
            )

            response.raise_for_status()

            current = idx

            return True

        except httpx.HTTPError:
            print(f"Broker {BROKERS[idx]} unavailable (publish)")

    return False


async def broker_fetch(queue):
    global current

    if not BROKERS:
        return None, None

    for offset in range(len(BROKERS)):
        idx = (current + offset) % len(BROKERS)

        try:
            response = await client.get(
                f"{BROKERS[idx]}/queues/{queue}/messages"
            )

            if response.status_code == 404:
                continue

            response.raise_for_status()

            current = idx
            return idx, response.json()

        except httpx.HTTPError:
            print(f"Broker {BROKERS[idx]} unavailable (fetch)")
            continue

    return None, None


# ============================================================
# AUTHENTICATION
# ============================================================

async def verify(token):

    response = await client.get(
        f"{USERS_URL}/verify",
        params={"token": token}
    )

    if response.status_code == 200:
        return response.json()["username"]

    return None


# ============================================================
# USER PRESENCE
# ============================================================

async def broadcast_presence(username, online):
    """
    Notify all connected clients when a user's status changes.
    """

    payload = {
        "type": "presence_update",
        "username": username,
        "online": online
    }

    for sockets in list(active_connections.values()):
        for connection in list(sockets):

            try:
                await connection.send_json(payload)

            except Exception as e:
                print(f"Presence notification failed: {e}")


async def register_connection(ws, username):
    """
    Register a new WebSocket connection for a user.
    """

    sockets = active_connections.setdefault(username, set())

    was_online = len(sockets) > 0

    sockets.add(ws)

    # Send the current online users to the newly connected client.
    await ws.send_json({
        "type": "presence_snapshot",
        "users": list(active_connections.keys())
    })

    # Notify other clients only when this is the user's first connection.
    if not was_online:
        await broadcast_presence(username, True)


async def unregister_connection(ws, username):
    """
    Remove a WebSocket connection.
    A user becomes Offline only when their last connection closes.
    """

    sockets = active_connections.get(username)

    if not sockets:
        return

    sockets.discard(ws)

    if not sockets:
        active_connections.pop(username, None)

        await broadcast_presence(username, False)


# ============================================================
# MESSAGE HISTORY
# ============================================================

@app.get("/history")
async def history(
    token: str,
    with_user: str = Query(..., alias="with"),
    limit: int = 100
):

    try:
        username = await verify(token)

    except httpx.HTTPError:
        raise HTTPException(
            503,
            "Users service unavailable"
        )

    if not username:
        raise HTTPException(401, "Invalid token")

    other = with_user.strip().lower()

    limit = max(1, min(limit, 200))

    try:
        messages = await asyncio.to_thread(
            db_history,
            username,
            other,
            limit
        )

    except psycopg2.Error as e:
        print(f"History read failed: {e}")

        raise HTTPException(
            503,
            "History unavailable"
        )

    return {"messages": messages}


# ============================================================
# BLOCK / UNBLOCK USERS
# ============================================================

@app.get("/blocks/status")
async def get_block_status(
    token: str,
    with_user: str = Query(..., alias="with")
):
    try:
        username = await verify(token)
    except httpx.HTTPError:
        raise HTTPException(503, "Users service unavailable")

    if not username:
        raise HTTPException(401, "Invalid token")

    username = username.strip().lower()
    other = with_user.strip().lower()
    if not other or other == username:
        raise HTTPException(400, "Invalid user")

    try:
        return await asyncio.to_thread(db_get_block_status, username, other)
    except psycopg2.Error as e:
        print(f"Block status read failed: {e}")
        raise HTTPException(503, "Block status unavailable")


@app.post("/blocks/{other_user}")
async def block_user(other_user: str, token: str):
    try:
        username = await verify(token)
    except httpx.HTTPError:
        raise HTTPException(503, "Users service unavailable")
    if not username:
        raise HTTPException(401, "Invalid token")

    username = username.strip().lower()
    other = other_user.strip().lower()
    if not other or other == username:
        raise HTTPException(400, "Invalid user")

    try:
        await asyncio.to_thread(db_block_user, username, other)
    except psycopg2.Error as e:
        print(f"Block operation failed: {e}")
        raise HTTPException(503, "Could not block user")
    return {"message": "User blocked successfully"}


@app.delete("/blocks/{other_user}")
async def unblock_user(other_user: str, token: str):
    try:
        username = await verify(token)
    except httpx.HTTPError:
        raise HTTPException(503, "Users service unavailable")
    if not username:
        raise HTTPException(401, "Invalid token")

    username = username.strip().lower()
    other = other_user.strip().lower()
    if not other or other == username:
        raise HTTPException(400, "Invalid user")

    try:
        await asyncio.to_thread(db_unblock_user, username, other)
    except psycopg2.Error as e:
        print(f"Unblock operation failed: {e}")
        raise HTTPException(503, "Could not unblock user")
    return {"message": "User unblocked successfully"}


# ============================================================
# FILE UPLOAD
# ============================================================

@app.post("/files")
async def upload_file(
    token: str = Form(...),
    to: str = Form(...),
    file: UploadFile = File(...),
    caption: str = Form("")
):

    # Authenticate sender
    try:
        username = await verify(token)

    except httpx.HTTPError:
        raise HTTPException(
            503,
            "Users service unavailable"
        )

    if not username:
        raise HTTPException(401, "Invalid token")

    recipient = to.strip().lower()

    if not recipient:
        raise HTTPException(400, "Recipient is required")

    if recipient == username:
        raise HTTPException(400, "Cannot send a file to yourself")

    if await is_blocked(username, recipient):
        raise HTTPException(
            403,
            "You cannot send files because one of you has blocked the other."
        )

    # Validate filename
    original_name = os.path.basename(
        (file.filename or "file").replace("\\", "/")
    )

    extension = Path(original_name).suffix.lower()

    if extension not in ALLOWED_EXTENSIONS:
        raise HTTPException(
            400,
            "File type not supported"
        )

    # Read file with a size limit
    content = bytearray()

    try:
        while True:

            chunk = await file.read(1024 * 1024)

            if not chunk:
                break

            content.extend(chunk)

            if len(content) > MAX_FILE_SIZE:
                raise HTTPException(
                    413,
                    "Maximum file size is 10 MB"
                )

    finally:
        await file.close()

    if not content:
        raise HTTPException(400, "Empty files are not allowed")

    file_id = uuid.uuid4().hex
    message_id = uuid.uuid4().hex

    stored_name = file_id + extension

    file_path = UPLOAD_DIR / stored_name

    content_type = (
        mimetypes.guess_type(original_name)[0]
        or "application/octet-stream"
    )

    attachment = {
        "id": file_id,
        "filename": original_name,
        "stored_name": stored_name,
        "content_type": content_type,
        "size": len(content),
        "url": f"/files/{file_id}"
    }

    # Save physical file
    try:
        await asyncio.to_thread(
            file_path.write_bytes,
            bytes(content)
        )

    except OSError as e:
        print(f"File storage failed: {e}")

        raise HTTPException(
            500,
            "Could not save file"
        )

    ts = time.time()

    # Save attachment metadata and message together
    try:
        await asyncio.to_thread(
            db_store_attachment_message,
            message_id,
            username,
            recipient,
            ts,
            attachment,
            caption.strip()
        )

    except psycopg2.Error as e:

        print(f"Attachment database error: {e}")

        try:
            await asyncio.to_thread(file_path.unlink)
        except OSError:
            pass

        raise HTTPException(
            503,
            "Could not save attachment information"
        )

    # Notify receiver through the broker
    payload = {
        "id": message_id,
        "from": username,
        "to": recipient,
        "text": caption.strip(),
        "ts": ts,
        "attachment": {
            "id": file_id,
            "filename": original_name,
            "content_type": content_type,
            "size": len(content),
            "url": f"/files/{file_id}"
        }
    }

    delivered = await broker_publish(
        f"inbox-{recipient}",
        json.dumps(payload)
    )

    return {
        "ok": True,
        "delivered": delivered,
        "message": {
            "id": message_id,
            "from": username,
            "to": recipient,
            "text": caption.strip(),
            "ts": ts,
            "attachment": payload["attachment"]
        },
        "attachment": payload["attachment"]
    }


# ============================================================
# FILE DOWNLOAD
# ============================================================

@app.get("/files/{file_id}")
async def download_file(
    file_id: str,
    token: str = Query(...)
):

    # Authenticate user
    try:
        username = await verify(token)

    except httpx.HTTPError:
        raise HTTPException(
            503,
            "Users service unavailable"
        )

    if not username:
        raise HTTPException(401, "Invalid token")

    # Get attachment metadata
    try:
        row = await asyncio.to_thread(
            db_get_attachment,
            file_id
        )

    except psycopg2.Error as e:
        print(f"Attachment database error: {e}")

        raise HTTPException(
            503,
            "Could not retrieve attachment"
        )

    if not row:
        raise HTTPException(404, "File not found")

    sender, recipient, original_name, stored_name, content_type, size = row

    # Only sender and receiver can access the file
    if username not in (sender, recipient):
        raise HTTPException(
            403,
            "You are not allowed to access this file"
        )

    file_path = UPLOAD_DIR / stored_name

    if not file_path.is_file():
        raise HTTPException(404, "File is missing from storage")

    extension = Path(original_name).suffix.lower()

    disposition = (
        "inline"
        if extension in {".png", ".jpg", ".jpeg", ".gif", ".webp"}
        else "attachment"
    )

    return FileResponse(
        path=str(file_path),
        media_type=content_type,
        filename=original_name,
        content_disposition_type=disposition
    )


# ============================================================
# WEBSOCKET PUSHER
# ============================================================

async def pusher(ws, username):

    queue = f"inbox-{username}"

    while True:

        idx, msg = await broker_fetch(queue)

        if msg is None:
            await asyncio.sleep(0.5)
            continue

        try:
            payload = json.loads(msg["body"])

            sender = str(payload.get("from", "")).strip().lower()
            if sender and await is_blocked(username, sender):
                await client.post(
                    f"{BROKERS[idx]}/messages/{msg['id']}/ack"
                )
                continue

            payload["type"] = "message"
            payload["id"] = payload.get("id") or msg["id"]

            await ws.send_json(payload)

            await client.post(
                f"{BROKERS[idx]}/messages/{msg['id']}/ack"
            )

        except WebSocketDisconnect:
            raise

        except (httpx.HTTPError, KeyError, ValueError, TypeError) as e:
            print(f"Message forwarding failed: {e}")


# ============================================================
# WEBSOCKET CHAT + PRESENCE
# ============================================================

@app.websocket("/ws")
async def chat(ws: WebSocket, token: str):

    await ws.accept()

    username = None
    registered = False
    task = None

    try:
        # Authenticate the connection.
        try:
            username = await verify(token)

        except httpx.HTTPError:
            await ws.close(code=1011)
            return

        if not username:
            await ws.close(code=4401)
            return

        # Register this connection and send the online users list.
        await register_connection(ws, username)
        registered = True

        print(f"{username} connected")

        # Start receiving messages from the broker.
        task = asyncio.create_task(
            pusher(ws, username)
        )

        # Receive messages sent by this user.
        while True:

            data = await ws.receive_json()

            to = str(data.get("to", "")).strip().lower()
            text = str(data.get("text", "")).strip()

            if not to or not text:
                continue

            if to == username:
                await ws.send_json({
                    "type": "blocked",
                    "to": to,
                    "message": "You cannot send a message to yourself."
                })
                continue

            if await is_blocked(username, to):
                await ws.send_json({
                    "type": "blocked",
                    "to": to,
                    "message": "Messaging is unavailable because you have been blocked by this person."
                })
                continue

            mid = uuid.uuid4().hex
            ts = time.time()

            body = json.dumps({
                "id": mid,
                "from": username,
                "to": to,
                "text": text,
                "ts": ts
            })

            ok = await broker_publish(
                f"inbox-{to}",
                body
            )

            if ok:

                t = asyncio.create_task(
                    store_history(
                        mid,
                        username,
                        to,
                        text,
                        ts
                    )
                )

                background.add(t)
                t.add_done_callback(background.discard)

            await ws.send_json({
                "type": "sent",
                "ok": ok,
                "to": to,
                "text": text,
                "id": mid,
                "ts": ts
            })

    except WebSocketDisconnect:
        print(f"{username} disconnected")

    except Exception as e:
        print(f"WebSocket error for {username}: {e}")

    finally:
        # Stop the broker pusher.
        if task:
            task.cancel()

            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass

        # Remove the connection and update the user's status.
        if registered:
            await unregister_connection(ws, username)
            print(f"{username} connection closed")
