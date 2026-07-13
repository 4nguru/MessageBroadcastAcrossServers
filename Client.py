import json
import httpx
from redis import asyncio as aioredis
import asyncio
from fastapi import FastAPI
import uvicorn
import sys
import os

from Datamodel import ClientRequest, ClientResponse, SECRET_KEY

app = FastAPI()

# Read Environment Variables safely (useful for Docker Compose)
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
COORDINATOR_URL = os.getenv("COORDINATOR_URL", "http://127.0.0.1:8000")

# Global tracking variables for this client instance
assigned_uplink = None
assigned_downlink = None
redis_client = None

# Configuration variables initialized from command-line arguments
CLIENT_ID = sys.argv[1] if len(sys.argv) > 1 else "client_alpha"
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 8001

@app.get("/")
def read_root():
    return f"This is Client Node: {CLIENT_ID}"

@app.on_event("startup")
async def startup_event():
    global redis_client, assigned_uplink, assigned_downlink

    # 1. Initialize Async Redis Connection using the environment-aware host
    redis_client = aioredis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)

    # 2. Register with the Coordinator via HTTP
    payload = {
        "client_id": CLIENT_ID,
        "port_number": PORT,
        "secret_key": SECRET_KEY
    }

    async with httpx.AsyncClient() as client:
        try:
            print(f"[{CLIENT_ID}] Registering with coordinator at {COORDINATOR_URL}...")
            response = await client.post(f"{COORDINATOR_URL}/register", json=payload)

            if response.status_code == 200:
                resp_data = response.json()
                if resp_data.get("success"):
                    # Map the channel perspective returned by the coordinator
                    assigned_uplink = resp_data["data"]["uplink_channel"]
                    assigned_downlink = resp_data["data"]["downlink_channel"]
                    print(f"[{CLIENT_ID}] Registration successful!")
                    print(f"[{CLIENT_ID}] Channels -> Uplink: {assigned_uplink} | Downlink: {assigned_downlink}")

                    # 3. Start listening to the assigned downlink channel in the background
                    asyncio.create_task(listen_to_coordinator())
                else:
                    print(f"[{CLIENT_ID}] Registration failed: {resp_data.get('reason_str')}")
            else:
                print(f"[{CLIENT_ID}] HTTP Error during registration: {response.status_code}")
        except Exception as e:
            print(f"[{CLIENT_ID}] Could not connect to coordinator: {str(e)}")

@app.on_event("shutdown")
async def shutdown_event():
    # Automatically unregister when the client server is killed safely
    payload = {
        "client_id": CLIENT_ID,
        "port_number": PORT,
        "secret_key": SECRET_KEY
    }
    async with httpx.AsyncClient() as client:
        try:
            print(f"[{CLIENT_ID}] Gracefully unregistering from coordinator...")
            await client.post(f"{COORDINATOR_URL}/unregister", json=payload)
        except Exception as e:
            print(f"[{CLIENT_ID}] Error during shutdown unregistration: {str(e)}")

    if redis_client:
        await redis_client.close()

# Background task to listen for messages sent from the coordinator
async def listen_to_coordinator():
    global redis_client, assigned_downlink
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(assigned_downlink)
    print(f"[{CLIENT_ID}] Background listener active on channel: {assigned_downlink}")

    try:
        async for message in pubsub.listen():
            if message["type"] == "message":
                try:
                    payload = json.loads(message["data"])
                    sender = payload.get("from")
                    content = payload.get("message")
                    print(f"\n📬 [{CLIENT_ID} NEW MESSAGE] From '{sender}': {content}\n")
                except (json.JSONDecodeError, AttributeError):
                    print(f"[{CLIENT_ID}] Received malformed message: {message['data']}")
    except asyncio.CancelledError:
        await pubsub.unsubscribe(assigned_downlink)

# HTTP Endpoint to trigger this client to send a message to another client
@app.post("/send")
async def send_message(target_client: str, msg: str):
    global redis_client, assigned_uplink

    if not assigned_uplink:
        return {"success": False, "error": "Client is not registered with coordinator yet."}

    # Construct the JSON payload matching what the coordinator expects to parse
    payload = {
        "destination_client": target_client,
        "message": msg
    }

    # Publish to the coordinator's pattern-matched uplink path
    await redis_client.publish(assigned_uplink, json.dumps(payload))
    print(f"[{CLIENT_ID}] Sent message to '{target_client}' via channel {assigned_uplink}")
    return {"success": True, "details": f"Message published to {assigned_uplink}"}

if __name__ == "__main__":
    # Bound to 0.0.0.0 so it is reachable when containerized
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="warning")