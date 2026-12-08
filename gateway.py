import asyncio
import json
import mimetypes
import os
import time
import uuid

from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import psycopg2
from psycopg2 import pool as pg_pool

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

# Maximum number of message ids accepted in one "read" event.
MAX_READ_IDS = 500

# How often the outbox loop retries messages that were saved
# but could not be published to the broker (seconds).
OUTBOX_INTERVAL = 5

# Only retry messages older than this, so a message that is still
# being published by the normal path is never published twice (seconds).
OUTBOX_MIN_AGE = 10

client = httpx.AsyncClient(timeout=5)

current = 0

# Store all active WebSocket connections.
# One username can have multiple connections (different tabs/devices).
active_connections = {}

# Database connection pool (created in init_db).
db_pool = None


# ============================================================
# DATABASE
# ============================================================

class PooledConnection:
    """
    Thin wrapper so the existing code (`with conn:` / `conn.close()`)
    keeps working while connections are reused from a pool.
    close() returns the connection to the pool instead of closing it.
    """

    def __init__(self, connection_pool, conn):
        self._pool = connection_pool
        self._conn = conn

    def __enter__(self):
        return self._conn.__enter__()

    def __exit__(self, exc_type, exc, tb):
        return self._conn.__exit__(exc_type, exc, tb)

    def cursor(self, *args, **kwargs):
        return self._conn.cursor(*args, **kwargs)

    def close(self):
        if self._conn is None:
            return

        conn, self._conn = self._conn, None

        try:
            self._pool.putconn(conn, close=bool(conn.closed))
        except Exception as e:
            print(f"Could not return connection to the pool: {e}")


def get_db():
    if db_pool is None:
        return psycopg2.connect(
            DATABASE_URL,
            connect_timeout=5
        )

    return PooledConnection(db_pool, db_pool.getconn())


def init_db():
    global db_pool

    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

    if db_pool is None:
        db_pool = pg_pool.ThreadedConnectionPool(
            1,
            30,
            DATABASE_URL,
            connect_timeout=5
        )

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

                # Message delivery status.
                # The column may already exist with older / unexpected values,
                # so it is created nullable first and cleaned up before the
                # NOT NULL and CHECK rules are applied.
                cur.execute("""
                    ALTER TABLE messages
                    ADD COLUMN IF NOT EXISTS status TEXT
                """)

                # 1) Normalise known variants (case / spaces / synonyms).
                cur.execute("""
                    UPDATE messages
                    SET status = CASE UPPER(TRIM(status))
                        WHEN 'SENT'       THEN 'SENT'
                        WHEN 'DELIVERED'  THEN 'DELIVERED'
                        WHEN 'RECEIVED'   THEN 'DELIVERED'
                        WHEN 'READ'       THEN 'READ'
                        WHEN 'SEEN'       THEN 'READ'
                        ELSE 'SENT'
                    END
                    WHERE status IS NULL
                       OR status NOT IN ('SENT', 'DELIVERED', 'READ')
                """)

                # 2) Now it is safe to enforce the rules.
                cur.execute("""
                    ALTER TABLE messages
                    ALTER COLUMN status SET DEFAULT 'SENT'
                """)

                cur.execute("""
                    ALTER TABLE messages
                    ALTER COLUMN status SET NOT NULL
                """)

                # Only allow the three valid statuses.
                cur.execute("""
                    DO $$
                    BEGIN
                        IF NOT EXISTS (
                            SELECT 1 FROM pg_constraint
                            WHERE conname = 'messages_status_check'
                        ) THEN
                            ALTER TABLE messages
                            ADD CONSTRAINT messages_status_check
                            CHECK (status IN ('SENT', 'DELIVERED', 'READ'));
                        END IF;
                    END
                    $$;
                """)

                # Tracks whether the message was handed to the broker.
                # Existing rows default to TRUE so old history is never
                # re-published; new rows are inserted with FALSE and
                # switched to TRUE after a successful broker publish.
                cur.execute("""
                    ALTER TABLE messages
                    ADD COLUMN IF NOT EXISTS published BOOLEAN
                    NOT NULL DEFAULT TRUE
                """)

                cur.execute("""
                    CREATE INDEX IF NOT EXISTS messages_pair_idx
                    ON messages (sender, recipient, created_at)
                """)

                cur.execute("""
                    CREATE INDEX IF NOT EXISTS messages_unpublished_idx
                    ON messages (created_at)
                    WHERE published = FALSE
                """)

                # Delete for everyone: the row stays (so ordering, ticks and
                # permission checks keep working) but its content is erased.
                cur.execute("""
                    ALTER TABLE messages
                    ADD COLUMN IF NOT EXISTS deleted_for_everyone BOOLEAN
                    NOT NULL DEFAULT FALSE
                """)

                cur.execute("""
                    ALTER TABLE messages
                    ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ
                """)

                # Delete for me: one row per (message, user) who hid it.
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS message_deletions (
                        message_id TEXT NOT NULL
                            REFERENCES messages(id) ON DELETE CASCADE,
                        username TEXT NOT NULL,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        PRIMARY KEY (message_id, username)
                    )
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
    global db_pool

    await asyncio.to_thread(init_db)

    outbox_task = asyncio.create_task(outbox_loop())

    yield

    outbox_task.cancel()

    try:
        await outbox_task
    except (asyncio.CancelledError, Exception):
        pass

    await client.aclose()

    if db_pool is not None:
        try:
            db_pool.closeall()
        except Exception:
            pass

        db_pool = None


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
                    (
                        id,
                        sender,
                        recipient,
                        text,
                        created_at,
                        status,
                        published
                    )
                    VALUES (
                        %s,
                        %s,
                        %s,
                        %s,
                        to_timestamp(%s),
                        'SENT',
                        FALSE
                    )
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
                        a.size,
                        m.status,
                        m.deleted_for_everyone

                    FROM messages m

                    LEFT JOIN attachments a
                    ON m.attachment_id = a.id

                    WHERE
                        (
                            (m.sender = %s AND m.recipient = %s)
                            OR
                            (m.sender = %s AND m.recipient = %s)
                        )
                        AND NOT EXISTS (
                            SELECT 1
                            FROM message_deletions d
                            WHERE d.message_id = m.id
                              AND d.username = %s
                        )

                    ORDER BY m.created_at DESC

                    LIMIT %s
                    """,
                    (user, other, other, user, user, limit)
                )

                rows = cur.fetchall()

    finally:
        conn.close()

    rows.reverse()

    result = []

    for r in rows:

        deleted = bool(r[9])

        attachment = None

        # A message deleted for everyone never exposes its attachment.
        if r[4] and not deleted:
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
            "text": "" if deleted else r[2],
            "ts": float(r[3]),
            "attachment": attachment,
            "status": r[8] or "SENT",
            "deleted": deleted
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
                        attachment_id,
                        status,
                        published
                    )
                    VALUES (
                        %s,
                        %s,
                        %s,
                        %s,
                        to_timestamp(%s),
                        %s,
                        'SENT',
                        FALSE
                    )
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


# ------------------------------------------------------------
# Outbox helpers (messages saved but not yet given to a broker)
# ------------------------------------------------------------

def db_mark_published(mid):
    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE messages SET published = TRUE WHERE id = %s",
                    (mid,)
                )

    finally:
        conn.close()


def db_get_unpublished(min_age_seconds, limit):
    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        m.id,
                        m.sender,
                        m.recipient,
                        m.text,
                        EXTRACT(EPOCH FROM m.created_at),
                        a.id,
                        a.original_name,
                        a.content_type,
                        a.size

                    FROM messages m

                    LEFT JOIN attachments a
                    ON m.attachment_id = a.id

                    WHERE m.published = FALSE
                      AND m.deleted_for_everyone = FALSE
                      AND m.created_at < NOW() - (%s * INTERVAL '1 second')

                    ORDER BY m.created_at ASC

                    LIMIT %s
                    """,
                    (min_age_seconds, limit)
                )

                return cur.fetchall()

    finally:
        conn.close()


# ------------------------------------------------------------
# Message status helpers
# ------------------------------------------------------------

# Get the sender and recipient of a message.
# This is used to authenticate delivery acknowledgements.
def db_get_message_route(mid):
    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT sender, recipient, status
                    FROM messages
                    WHERE id = %s
                    """,
                    (mid,)
                )

                return cur.fetchone()

    finally:
        conn.close()


def db_mark_delivered(mid, recipient):
    """
    SENT -> DELIVERED, only if `recipient` is the real recipient.
    Returns the sender's name, or None if nothing changed
    (unknown message, wrong recipient, or already DELIVERED/READ).
    """

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE messages
                    SET status = 'DELIVERED'
                    WHERE id = %s
                      AND recipient = %s
                      AND status = 'SENT'
                    RETURNING sender
                    """,
                    (mid, recipient)
                )

                row = cur.fetchone()

                return row[0] if row else None

    finally:
        conn.close()


def db_mark_read(reader, other, ids):
    """
    Mark only the given message ids as READ.

    Only messages that:
      - were sent by `other`
      - were addressed to `reader` (the authenticated user)
      - are not READ yet
    are changed, so a client can never mark a message as read unless
    it names it explicitly, and never for somebody else's messages.

    Returns the list of ids that really changed.
    """

    if not ids:
        return []

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE messages
                    SET status = 'READ'
                    WHERE id = ANY(%s)
                      AND recipient = %s
                      AND sender = %s
                      AND status <> 'READ'
                    RETURNING id
                    """,
                    (list(ids), reader, other)
                )

                return [r[0] for r in cur.fetchall()]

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


# ============================================================
# DATABASE MESSAGE DELETION OPERATIONS
# ============================================================

def db_delete_for_me(mid, username):
    """
    Hide a message from `username` only.
    Returns the other participant's name, or None if the message does
    not exist or `username` is not part of that conversation.
    """

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT sender, recipient
                    FROM messages
                    WHERE id = %s
                    """,
                    (mid,)
                )

                row = cur.fetchone()

                if not row:
                    return None

                sender, recipient = row

                if username not in (sender, recipient):
                    return None

                cur.execute(
                    """
                    INSERT INTO message_deletions (message_id, username)
                    VALUES (%s, %s)
                    ON CONFLICT (message_id, username) DO NOTHING
                    """,
                    (mid, username)
                )

                return recipient if username == sender else sender

    finally:
        conn.close()


def db_delete_for_everyone(mid, username):
    """
    Erase a message for both participants. Only the sender may do this.

    Returns (state, info):
      ("not_found", None)  unknown message or not a participant
      ("forbidden", None)  participant, but not the sender
      ("ok", {...})        deleted (or already deleted)
    """

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT sender, recipient, attachment_id,
                           deleted_for_everyone
                    FROM messages
                    WHERE id = %s
                    FOR UPDATE
                    """,
                    (mid,)
                )

                row = cur.fetchone()

                if not row:
                    return "not_found", None

                sender, recipient, attachment_id, already = row

                if username not in (sender, recipient):
                    return "not_found", None

                # Permission is enforced here, on the server.
                if sender != username:
                    return "forbidden", None

                stored_name = None

                if not already:
                    # Content is erased. `published = TRUE` stops the
                    # outbox loop from ever sending it again.
                    cur.execute(
                        """
                        UPDATE messages
                        SET deleted_for_everyone = TRUE,
                            deleted_at = NOW(),
                            text = '',
                            published = TRUE
                        WHERE id = %s
                        """,
                        (mid,)
                    )

                    if attachment_id:
                        cur.execute(
                            """
                            SELECT stored_name
                            FROM attachments
                            WHERE id = %s
                            """,
                            (attachment_id,)
                        )

                        att = cur.fetchone()

                        stored_name = att[0] if att else None

                return "ok", {
                    "recipient": recipient,
                    "stored_name": stored_name,
                    "already": already
                }

    finally:
        conn.close()


def db_attachment_deletion_state(file_id, username):
    """
    Returns (deleted_for_everyone, deleted_for_this_user) for the
    message that owns the attachment, or None if there is no such message.
    """

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        m.deleted_for_everyone,
                        EXISTS (
                            SELECT 1
                            FROM message_deletions d
                            WHERE d.message_id = m.id
                              AND d.username = %s
                        )
                    FROM messages m
                    WHERE m.attachment_id = %s
                    LIMIT 1
                    """,
                    (username, file_id)
                )

                row = cur.fetchone()

                return (bool(row[0]), bool(row[1])) if row else None

    finally:
        conn.close()


def db_message_hidden_for(mid, username):
    """
    True if the message was deleted for everyone, or deleted by
    `username`. Used so a queued message is never delivered after
    it was deleted.
    """

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        m.deleted_for_everyone
                        OR EXISTS (
                            SELECT 1
                            FROM message_deletions d
                            WHERE d.message_id = m.id
                              AND d.username = %s
                        )
                    FROM messages m
                    WHERE m.id = %s
                    """,
                    (username, mid)
                )

                row = cur.fetchone()

                return bool(row[0]) if row else False

    finally:
        conn.close()


def db_message_already_delivered(mid, recipient):
    """
    True if the recipient's application already confirmed this message
    (status DELIVERED or READ). A copy of such a message found in a queue
    is only a duplicate (a retry, or a stale copy on a broker).
    """

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT status
                    FROM messages
                    WHERE id = %s
                      AND recipient = %s
                    """,
                    (mid, recipient)
                )

                row = cur.fetchone()

                return bool(row) and row[0] in ("DELIVERED", "READ")

    finally:
        conn.close()


def delete_stored_file(stored_name):
    """Remove an uploaded file from disk (name comes from the database)."""

    try:
        (UPLOAD_DIR / Path(stored_name).name).unlink(missing_ok=True)

    except OSError as e:
        print(f"Could not delete stored file {stored_name}: {e}")


# ============================================================
# DATABASE BLOCK OPERATIONS
# ============================================================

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
                        EXISTS (
                            SELECT 1
                            FROM user_blocks
                            WHERE blocker = %s AND blocked = %s
                        ),
                        EXISTS (
                            SELECT 1
                            FROM user_blocks
                            WHERE blocker = %s AND blocked = %s
                        )
                """, (user, other, other, user))

                row = cur.fetchone()

                return {
                    "blocked_by_me": row[0],
                    "blocked_me": row[1]
                }

    finally:
        conn.close()


async def is_blocked(user1, user2):
    return await asyncio.to_thread(
        db_is_blocked,
        user1.strip().lower(),
        user2.strip().lower()
    )


# ============================================================
# MESSAGE STATUS NOTIFICATIONS
# ============================================================

async def notify_user(username, payload):
    """
    Notify all active connections belonging to a user.
    """

    sockets = active_connections.get(username, set())

    for connection in list(sockets):
        try:
            await connection.send_json(payload)

        except Exception as e:
            print(f"Notification to {username} failed: {e}")


async def process_delivery_ack(username, message_id):
    """
    The receiver's application confirms that it received a message.
    Only the real recipient can do this, and never inside a
    blocked conversation.
    """

    if not message_id:
        return

    try:
        route = await asyncio.to_thread(
            db_get_message_route,
            message_id
        )

        if not route:
            return

        sender, recipient, _status = route

        # The connected user must be the actual recipient.
        if recipient != username:
            return

        if await is_blocked(username, sender):
            return

        changed_sender = await asyncio.to_thread(
            db_mark_delivered,
            message_id,
            username
        )

        # Nothing changed (duplicate ack, already DELIVERED/READ).
        if not changed_sender:
            return

        await notify_user(changed_sender, {
            "type": "message_status",
            "ids": [message_id],
            "status": "DELIVERED",
            "by": username
        })

    except psycopg2.Error as e:
        print(f"Delivery acknowledgement database error: {e}")


async def process_read(username, other, ids):
    """
    The receiver's application confirms that the user has seen the
    listed messages from `other` (conversation open and tab visible).
    """

    other = str(other or "").strip().lower()

    if not other or other == username:
        return

    if not isinstance(ids, list) or not ids:
        return

    clean_ids = []

    for value in ids[:MAX_READ_IDS]:
        value = str(value).strip()

        if value:
            clean_ids.append(value)

    if not clean_ids:
        return

    try:
        if await is_blocked(username, other):
            return

        changed = await asyncio.to_thread(
            db_mark_read,
            username,
            other,
            clean_ids
        )

        if not changed:
            return

        await notify_user(other, {
            "type": "message_status",
            "ids": changed,
            "status": "READ",
            "by": username
        })

    except psycopg2.Error as e:
        print(f"Read acknowledgement database error: {e}")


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


async def publish_and_mark(mid, recipient, body):
    """
    Publish an already-saved message to the broker and remember that
    it was published, so the outbox loop does not retry it.
    """

    ok = await broker_publish(f"inbox-{recipient}", body)

    if ok:
        try:
            await asyncio.to_thread(db_mark_published, mid)

        except psycopg2.Error as e:
            print(f"Could not mark message {mid} as published: {e}")

    return ok


async def outbox_loop():
    """
    Retries messages that were saved in the database but could not be
    handed to a broker (for example during a broker outage).
    """

    while True:
        await asyncio.sleep(OUTBOX_INTERVAL)

        try:
            rows = await asyncio.to_thread(
                db_get_unpublished,
                OUTBOX_MIN_AGE,
                50
            )

            for r in rows:
                (
                    mid, sender, recipient, text, ts,
                    att_id, att_name, att_type, att_size
                ) = r

                payload = {
                    "id": mid,
                    "from": sender,
                    "to": recipient,
                    "text": text,
                    "ts": float(ts),
                    "status": "SENT"
                }

                if att_id:
                    payload["attachment"] = {
                        "id": att_id,
                        "filename": att_name,
                        "content_type": att_type,
                        "size": att_size,
                        "url": f"/files/{att_id}"
                    }

                ok = await publish_and_mark(
                    mid,
                    recipient,
                    json.dumps(payload)
                )

                if not ok:
                    # Brokers are still down, try again later.
                    break

        except asyncio.CancelledError:
            raise

        except Exception as e:
            print(f"Outbox loop error: {e}")


# ============================================================
# AUTHENTICATION
# ============================================================

async def verify(token):

    response = await client.get(
        f"{USERS_URL}/verify",
        params={"token": token}
    )

    if response.status_code == 200:
        # Usernames are always handled in lowercase, everywhere.
        return response.json()["username"].strip().lower()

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

    other = with_user.strip().lower()

    if not other or other == username:
        raise HTTPException(400, "Invalid user")

    try:
        return await asyncio.to_thread(
            db_get_block_status,
            username,
            other
        )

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

    other = other_user.strip().lower()

    if not other or other == username:
        raise HTTPException(400, "Invalid user")

    try:
        await asyncio.to_thread(
            db_block_user,
            username,
            other
        )

    except psycopg2.Error as e:
        print(f"Block operation failed: {e}")
        raise HTTPException(503, "Could not block user")

    # Let the other user's open chat refresh its block state.
    await notify_user(other, {
        "type": "block_update",
        "by": username
    })

    return {"message": "User blocked successfully"}


@app.delete("/blocks/{other_user}")
async def unblock_user(other_user: str, token: str):
    try:
        username = await verify(token)

    except httpx.HTTPError:
        raise HTTPException(503, "Users service unavailable")

    if not username:
        raise HTTPException(401, "Invalid token")

    other = other_user.strip().lower()

    if not other or other == username:
        raise HTTPException(400, "Invalid user")

    try:
        await asyncio.to_thread(
            db_unblock_user,
            username,
            other
        )

    except psycopg2.Error as e:
        print(f"Unblock operation failed: {e}")
        raise HTTPException(503, "Could not unblock user")

    # Let the other user's open chat refresh its block state.
    await notify_user(other, {
        "type": "block_update",
        "by": username
    })

    return {"message": "User unblocked successfully"}


# ============================================================
# DELETE MESSAGES
# ============================================================

@app.delete("/messages/{message_id}")
async def delete_message(
    message_id: str,
    token: str,
    scope: str = Query("me")
):
    try:
        username = await verify(token)

    except httpx.HTTPError:
        raise HTTPException(503, "Users service unavailable")

    if not username:
        raise HTTPException(401, "Invalid token")

    scope = scope.strip().lower()
    message_id = message_id.strip()

    if scope not in ("me", "everyone"):
        raise HTTPException(400, "Invalid delete scope")

    if not message_id:
        raise HTTPException(400, "Invalid message")

    # ---------------- Delete for me ----------------

    if scope == "me":
        try:
            other = await asyncio.to_thread(
                db_delete_for_me,
                message_id,
                username
            )

        except psycopg2.Error as e:
            print(f"Delete for me failed: {e}")
            raise HTTPException(503, "Could not delete message")

        if other is None:
            raise HTTPException(404, "Message not found")

        # Keep the user's other tabs in sync.
        await notify_user(username, {
            "type": "message_deleted",
            "scope": "me",
            "id": message_id,
            "with": other
        })

        return {"ok": True, "scope": "me", "id": message_id}

    # ---------------- Delete for everyone ----------------

    try:
        state, info = await asyncio.to_thread(
            db_delete_for_everyone,
            message_id,
            username
        )

    except psycopg2.Error as e:
        print(f"Delete for everyone failed: {e}")
        raise HTTPException(503, "Could not delete message")

    if state == "not_found":
        raise HTTPException(404, "Message not found")

    if state == "forbidden":
        raise HTTPException(
            403,
            "Only the sender can delete a message for everyone."
        )

    # The attachment file is removed from disk, so it can no longer
    # be downloaded through this message.
    if info["stored_name"]:
        await asyncio.to_thread(delete_stored_file, info["stored_name"])

    recipient = info["recipient"]

    # Real-time notification for both participants (all their tabs).
    await notify_user(username, {
        "type": "message_deleted",
        "scope": "everyone",
        "id": message_id,
        "with": recipient
    })

    await notify_user(recipient, {
        "type": "message_deleted",
        "scope": "everyone",
        "id": message_id,
        "with": username
    })

    return {"ok": True, "scope": "everyone", "id": message_id}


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
        "status": "SENT",
        "attachment": {
            "id": file_id,
            "filename": original_name,
            "content_type": content_type,
            "size": len(content),
            "url": f"/files/{file_id}"
        }
    }

    broker_delivered = await publish_and_mark(
        message_id,
        recipient,
        json.dumps(payload)
    )

    if not broker_delivered:
        print(
            f"Attachment {message_id} was saved, "
            "but could not be published to the broker. "
            "The outbox loop will retry."
        )

    return {
        "ok": True,
        "delivered": broker_delivered,
        "message": {
            "id": message_id,
            "from": username,
            "to": recipient,
            "text": caption.strip(),
            "ts": ts,
            "status": "SENT",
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

    # Attachments of deleted messages are no longer accessible.
    try:
        deletion_state = await asyncio.to_thread(
            db_attachment_deletion_state,
            file_id,
            username
        )

    except psycopg2.Error as e:
        print(f"Attachment database error: {e}")

        raise HTTPException(
            503,
            "Could not retrieve attachment"
        )

    if deletion_state:
        deleted_everyone, deleted_for_me = deletion_state

        if deleted_everyone:
            raise HTTPException(410, "This file was deleted.")

        if deleted_for_me:
            raise HTTPException(404, "File not found")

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

        try:
            idx, msg = await broker_fetch(queue)

            if msg is None:
                await asyncio.sleep(0.5)
                continue

            ack_url = f"{BROKERS[idx]}/messages/{msg['id']}/ack"

            # A malformed queue item can never be processed.
            # Acknowledge it so the broker does not redeliver it forever.
            try:
                payload = json.loads(msg["body"])

            except (ValueError, TypeError, KeyError):
                print(f"Dropping malformed queue item {msg.get('id')}")
                await client.post(ack_url)
                continue

            if not isinstance(payload, dict):
                print(f"Dropping invalid queue item {msg.get('id')}")
                await client.post(ack_url)
                continue

            sender = str(payload.get("from", "")).strip().lower()

            # Messages from a blocked conversation are discarded.
            if sender and await is_blocked(username, sender):
                await client.post(ack_url)
                continue

            # Never deliver a message that was deleted (for everyone, or
            # by this recipient) while it was still waiting in the queue.
            queued_id = payload.get("id") or msg.get("id")

            if queued_id and await asyncio.to_thread(
                db_message_hidden_for,
                str(queued_id),
                username
            ):
                await client.post(ack_url)
                continue

            # Never deliver a message that the recipient already confirmed:
            # a second copy in the queue is only a duplicate (a retry of the
            # outbox, or a stale copy on a broker that missed an ack).
            if queued_id and await asyncio.to_thread(
                db_message_already_delivered,
                str(queued_id),
                username
            ):
                print(f"Dropping duplicate of message {queued_id}")
                await client.post(ack_url)
                continue

            payload["type"] = "message"
            payload["id"] = payload.get("id") or msg["id"]
            payload["status"] = "SENT"

            try:
                await ws.send_json(payload)

            except Exception as e:
                # The socket is gone. Leave the item in the broker
                # (not acknowledged) so it can be delivered later.
                print(f"WebSocket send failed for {username}: {e}")
                return

            # This acknowledges the broker queue item only.
            # It does NOT mean the receiver has received or read the
            # message: that is confirmed by the receiver's own app.
            await client.post(ack_url)

        except asyncio.CancelledError:
            raise

        except Exception as e:
            # Never let one bad item or a database hiccup kill the
            # pusher while the WebSocket is still open.
            print(f"Message forwarding failed for {username}: {e}")
            await asyncio.sleep(0.5)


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

            if not isinstance(data, dict):
                continue

            kind = data.get("type")

            # ------------------------------------------------
            # DELIVERY ACKNOWLEDGEMENT (one message)
            # ------------------------------------------------

            if kind == "delivery_ack":
                await process_delivery_ack(
                    username,
                    str(data.get("id", "")).strip()
                )

                continue

            # ------------------------------------------------
            # READ ACKNOWLEDGEMENT (batch for one conversation)
            # ------------------------------------------------

            if kind == "read":
                await process_read(
                    username,
                    data.get("with", ""),
                    data.get("ids", [])
                )

                continue

            # ------------------------------------------------
            # NORMAL TEXT MESSAGE
            # ------------------------------------------------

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
                    "message": "Messaging is unavailable because one of you has blocked the other."
                })
                continue

            mid = uuid.uuid4().hex
            ts = time.time()

            body = json.dumps({
                "id": mid,
                "from": username,
                "to": to,
                "text": text,
                "ts": ts,
                "status": "SENT"
            })

            # Save the message before confirming it to the sender.
            try:
                await asyncio.to_thread(
                    db_store,
                    mid,
                    username,
                    to,
                    text,
                    ts
                )

            except psycopg2.Error as e:
                print(f"Message database error: {e}")

                await ws.send_json({
                    "type": "sent",
                    "ok": False,
                    "to": to,
                    "text": text,
                    "id": mid,
                    "ts": ts
                })

                continue

            # Publish the already-persisted message.
            # If the brokers are down, the outbox loop retries later.
            broker_published = await publish_and_mark(
                mid,
                to,
                body
            )

            if not broker_published:
                print(
                    f"Message {mid} was saved, "
                    "but could not be published to the broker. "
                    "The outbox loop will retry."
                )

            # The message is saved in the database (status SENT).
            # The receiver's own acknowledgement will update its status.
            await ws.send_json({
                "type": "sent",
                "ok": True,
                "queued": broker_published,
                "to": to,
                "text": text,
                "id": mid,
                "ts": ts,
                "status": "SENT"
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