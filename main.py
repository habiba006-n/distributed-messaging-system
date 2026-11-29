import asyncio
import time
from collections import deque
from uuid import uuid4
import os
import requests
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel 
from fastapi.middleware.cors import CORSMiddleware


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
PEERS = [p for p in os.getenv("PEERS", "").split(",") if p]


class MessageIn(BaseModel):
    body: str
    id: str | None = None


@app.get("/")
def hello():
    return {"message": "Hello, broker is alive!"}


@app.post("/queues/{queue_name}/messages")
def publish(queue_name: str, msg: MessageIn):
    if queue_name not in queues:
        queues[queue_name] = deque()
    message = {"id": msg.id or str(uuid4()), "body": msg.body}
    queues[queue_name].append(message)

    if msg.id is None:
        for peer in PEERS:
            try:
                requests.post(
                    f"{peer}/queues/{queue_name}/messages",
                    json=message,
                    timeout=2,
                )
            except requests.RequestException:
                print(f"Could not replicate to {peer}")

    return {"status": "published", "id": message["id"]}


@app.get("/queues/{queue_name}/messages")
def consume(queue_name: str): 
    if queue_name not in queues or len(queues[queue_name]) == 0:
        raise HTTPException(status_code=404, detail="No messages")
    message = queues[queue_name].popleft()
    in_flight[message["id"]] = (queue_name, message, time.time())
    return message

@app.post("/messages/{message_id}/ack")
def ack(message_id: str):
    if message_id not in in_flight:
        raise HTTPException(status_code=404, detail="Unknown message")
    del in_flight[message_id]
    return {"status": "acked"}


@app.get("/stats")
def stats():
    return {
        "queues": {name: len(q) for name, q in queues.items()},
        "in_flight": len(in_flight),
    }
    
async def redelivery_checker(): 
    while True:
        await asyncio.sleep(1)
        now = time.time()
        for msg_id, (queue_name, message, delivered_at) in list(in_flight.items()):
            if now - delivered_at > ACK_TIMEOUT:
                del in_flight[msg_id]
                queues[queue_name].appendleft(message)
                print(f"Redelivering message {msg_id}")


@app.on_event("startup")
async def start_checker():
    asyncio.create_task(redelivery_checker())