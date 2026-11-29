import time
import requests
import os
BROKER_URL = os.getenv("BROKER_URL", "http://127.0.0.1:8000")
QUEUE = "orders"

print("Consumer started, waiting for messages...")

while True:
    response = requests.get(f"{BROKER_URL}/queues/{QUEUE}/messages")

    if response.status_code == 200:
        message = response.json()
        print("Received:", message["body"])

        time.sleep(2) 

        requests.post(f"{BROKER_URL}/messages/{message['id']}/ack")
        print("Acked:", message["id"])
    else:
        
        time.sleep(1)