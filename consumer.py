import os
import time
import requests

BROKERS = os.getenv(
    "BROKER_URLS",
    "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003",
).split(",")
QUEUE = "orders"
RETRY_AFTER = 5  # seconds to skip a broker that just failed

down_until = {}

print("Consumer started, waiting for messages...")

while True:
    got_message = False
    for url in BROKERS:
        if time.time() < down_until.get(url, 0):
            continue
        try:
            response = requests.get(
                f"{url}/queues/{QUEUE}/messages", timeout=2
            )
        except requests.RequestException:
            down_until[url] = time.time() + RETRY_AFTER
            print(f"Broker {url} unavailable, skipping for {RETRY_AFTER}s")
            continue

        if response.status_code == 200:
            message = response.json()
            print("Received:", message["body"], "from", url)
            time.sleep(2)
            try:
                requests.post(f"{url}/messages/{message['id']}/ack", timeout=2)
                print("Acked:", message["id"])
            except requests.RequestException:
                print("Ack failed, message will be redelivered")
            got_message = True
            break

    if not got_message:
        time.sleep(1)