import hashlib
import hmac
import os
import secrets
from contextlib import asynccontextmanager, contextmanager

import psycopg2
import psycopg2.errors
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://chat:chatpass@localhost:5432/chatdb"
)


@contextmanager
def db():
    conn = psycopg2.connect(DATABASE_URL)
    try:
        with conn:
            with conn.cursor() as cur:
                yield cur
    finally:
        conn.close()


@asynccontextmanager
async def lifespan(app):
    with db() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                username TEXT PRIMARY KEY,
                salt TEXT NOT NULL,
                password_hash TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT NOW()
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS tokens (
                token TEXT PRIMARY KEY,
                username TEXT NOT NULL REFERENCES users(username),
                created_at TIMESTAMP DEFAULT NOW()
            )
            """
        )
    yield


app = FastAPI(title="Users Service", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class Credentials(BaseModel):
    username: str
    password: str


def hash_password(password: str, salt: str) -> str:
    return hashlib.pbkdf2_hmac(
        "sha256", password.encode(), bytes.fromhex(salt), 100_000
    ).hex()


@app.post("/register")
def register(c: Credentials):
    name = c.username.strip().lower()
    if not name or len(c.password) < 4:
        raise HTTPException(400, "Username required and password min 4 chars")
    salt = secrets.token_hex(16)
    try:
        with db() as cur:
            cur.execute(
                "INSERT INTO users (username, salt, password_hash) VALUES (%s, %s, %s)",
                (name, salt, hash_password(c.password, salt)),
            )
    except psycopg2.errors.UniqueViolation:
        raise HTTPException(409, "Username already taken")
    return {"status": "registered", "username": name}


@app.post("/login")
def login(c: Credentials):
    name = c.username.strip().lower()
    with db() as cur:
        cur.execute(
            "SELECT salt, password_hash FROM users WHERE username = %s", (name,)
        )
        row = cur.fetchone()
        if not row or not hmac.compare_digest(
            row[1], hash_password(c.password, row[0])
        ):
            raise HTTPException(401, "Wrong username or password")
        token = secrets.token_hex(16)
        cur.execute(
            "INSERT INTO tokens (token, username) VALUES (%s, %s)", (token, name)
        )
    return {"token": token, "username": name}


@app.get("/verify")
def verify(token: str):
    with db() as cur:
        cur.execute("SELECT username FROM tokens WHERE token = %s", (token,))
        row = cur.fetchone()
    if not row:
        raise HTTPException(401, "Invalid token")
    return {"username": row[0]}


@app.get("/users")
def list_users():
    with db() as cur:
        cur.execute("SELECT username FROM users ORDER BY username")
        return {"users": [r[0] for r in cur.fetchall()]}