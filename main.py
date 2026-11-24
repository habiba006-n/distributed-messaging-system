import asyncio
import time
from collections import deque
from uuid import uuid4

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI(title="Mini Message Broker")

queues = {}

in_flight = {}

ACK_TIMEOUT = 10  # ثوانٍ ننتظر فيها الـ ack قبل إعادة الرسالة


class MessageIn(BaseModel):
    body: str


@app.get("/")
def hello():
    return {"message": "Hello, broker is alive!"}


@app.post("/queues/{queue_name}/messages")
def publish(queue_name: str, msg: MessageIn):
    if queue_name not in queues:
        queues[queue_name] = deque()
    message = {"id": str(uuid4()), "body": msg.body}
    queues[queue_name].append(message)
    return {"status": "published", "id": message["id"]}


@app.get("/queues/{queue_name}/messages")
def consume(queue_name: str):
    """المستقبل يطلب أول رسالة في الطابور"""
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
    """يعمل في الخلفية: يعيد الرسائل التي لم تُؤكَّد في الوقت المحدد"""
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