import time
import requests
import os
BROKER_URL = os.getenv("BROKER_URL", "http://127.0.0.1:8000")
QUEUE = "orders"

for i in range(1, 501):
    response = requests.post(
        f"{BROKER_URL}/queues/{QUEUE}/messages",
        json={"body": f"Order number {i}"},
    )
    print("Sent:", f"Order number {i}", "->", response.json())
    time.sleep(1)