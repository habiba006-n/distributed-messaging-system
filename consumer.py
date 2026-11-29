import os
import time
import requests

BROKERS = os.getenv(
    "BROKER_URLS",
    "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003",
).split(",")
QUEUE = "orders"

print("Consumer started, waiting for messages...")

while True:
    got_message = False
    for url in BROKERS:
        try:
            response = requests.get(
                f"{url}/queues/{QUEUE}/messages", timeout=2
            )
        except requests.RequestException:
            print(f"Broker {url} unavailable, trying next...")
            continue

        if response.status_code == 200:
            message = response.json()
            print("Received:", message["body"], "from", url)
            time.sleep(2)  # نتظاهر بالمعالجة
            try:
                requests.post(f"{url}/messages/{message['id']}/ack", timeout=2)
                print("Acked:", message["id"])
            except requests.RequestException:
                print("Ack failed, message will be redelivered")
            got_message = True
            break

    if not got_message:
        time.sleep(1)