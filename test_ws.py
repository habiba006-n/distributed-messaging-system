import asyncio
import json

import requests
import websockets

USERS = "http://localhost:9000"
GATEWAY = "ws://localhost:9100/ws"


def login(name):
    r = requests.post(f"{USERS}/login", json={"username": name, "password": "1234"})
    r.raise_for_status()
    return r.json()["token"]


async def main():
    t_leila, t_sara = login("leila"), login("sara")
    async with websockets.connect(f"{GATEWAY}?token={t_leila}") as leila, \
               websockets.connect(f"{GATEWAY}?token={t_sara}") as sara:
        await leila.send(json.dumps({"to": "sara", "text": "Hello Sara!"}))
        print("leila gets:", await leila.recv())
        print("sara gets:", await asyncio.wait_for(sara.recv(), timeout=5))


asyncio.run(main())