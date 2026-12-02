
import asyncio
import time
import os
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


class MessageIn(BaseModel):
    body: str
    id: str | None = None


@app.get("/")
def hello():
    return {"message": "Hello, broker is alive!"}


def message_exists(message_id):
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

    if message_exists(message["id"]):
        return {
            "status": "already_exists",
            "id": message["id"]
        }

    if queue_name not in queues:
        queues[queue_name] = deque()

    queues[queue_name].append(message)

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
    # Remove the message from all local queues.
    for queue_name, queue in queues.items():
        queues[queue_name] = deque(
            msg for msg in queue
            if msg["id"] != message_id
        )

    # Remove it from local in-flight messages.
    in_flight.pop(message_id, None)


@app.post("/messages/{message_id}/ack")
def ack(message_id: str, replicate: bool = True):
    # Remove this message locally.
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
    return {
        "queues": {
            name: len(queue)
            for name, queue in queues.items()
        },
        "in_flight": len(in_flight)
    }


async def redelivery_checker():
    while True:
        await asyncio.sleep(1)

        now = time.time()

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
    asyncio.create_task(redelivery_checker())
