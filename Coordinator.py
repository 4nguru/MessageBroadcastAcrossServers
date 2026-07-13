import json
import asyncio
from redis import asyncio as aioredis
from fastapi import FastAPI
import uvicorn
import os

from Datamodel import ClientRequest, ClientResponse, SECRET_KEY

# API framework
coord_server = FastAPI()

# Track active clients of coordinator
active_clients = {}

# Read Environment Variables safely
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
redis_client = None

@coord_server.get("/")
def read_root():
    return "This is Coordinator Node"

@coord_server.on_event("startup")
async def startup_event():
    global redis_client
    # Connect to Redis instance asynchronously using the correct host variable
    redis_client = aioredis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
    # Start the background pipeline
    asyncio.create_task(client_subscribe())

@coord_server.on_event("shutdown")
async def shutdown_event():
    global redis_client
    if redis_client:
        await redis_client.close()

# client node must register first before communication
@coord_server.post("/register", response_model=ClientResponse)
def registration(client: ClientRequest):
    if client.secret_key != SECRET_KEY:
        return ClientResponse(
            success = False,
            reason_code = 401,
            reason_str = "Unauthorised: Incorrect secret key"
        )

    if client.client_id in active_clients:
        return ClientResponse (
            success=False,
            reason_code=409,
            reason_str=f"Conflict: Client {client.client_id} is already registered"
        )

    uplink_channel = f"channel:{client.client_id}:uplink_channel"
    downlink_channel = f"channel:{client.client_id}:downlink_channel"

    active_clients[client.client_id] = {
        "port_number": client.port_number,
        "downlink_channel": downlink_channel,
        "uplink_channel": uplink_channel
    }

    # Data block maps the channel perspective correctly back to the client
    return ClientResponse (
        success=True,
        reason_code=200,
        reason_str=f"Success: Client {client.client_id} registered successfully",
        data = {
            "downlink_channel": downlink_channel,
            "uplink_channel": uplink_channel
        }
    )

@coord_server.post("/unregister", response_model=ClientResponse)
def unregistration(client: ClientRequest):
    if client.secret_key != SECRET_KEY:
        return ClientResponse(
            success=False,
            reason_code=401,
            reason_str="Unauthorized: Invalid secret key"
        )

    if client.client_id not in active_clients:
        return ClientResponse(
            success=False,
            reason_code=409,
            reason_str=f"Conflict: Client {client.client_id} is not registered"
        )

    active_clients.pop(client.client_id)

    return ClientResponse(
        success=True,
        reason_code=200,
        reason_str=f"Success: Client {client.client_id} unregistered successfully"
    )

def extract_client_id(channel_name: str) -> str:
    parts = channel_name.split(":")
    if len(parts) >= 2:
        return parts[1]
    return ""

# Listen to the read channel of client node
async def client_subscribe():
    global redis_client
    pubsub = redis_client.pubsub()
    await pubsub.psubscribe("channel:*:uplink_channel")
    print("[COORDINATOR] Listening for incoming client messages...")

    try:
        async for message in pubsub.listen():
            if message["type"] == "pmessage":
                channel = message["channel"]
                raw_data = message["data"]

                # Extract and validate the sender's identity from the channel string
                sender_client_id = extract_client_id(channel)

                if sender_client_id not in active_clients:
                    print(f"[SECURITY ALERT] Dropped message on {channel}. Client '{sender_client_id}' is not registered!")
                    continue

                try:
                    payload = json.loads(raw_data)
                    message_content = payload.get("message", "")
                    destination_client_id = payload.get("destination_client", "")
                except (json.JSONDecodeError, AttributeError):
                    print(f"[ERROR] Received malformed message data format from {sender_client_id}")
                    continue

                # Forward execution concurrently to processing layer
                asyncio.create_task(process_client_message(sender_client_id, message_content, destination_client_id))

    except asyncio.CancelledError:
        await pubsub.punsubscribe("channel:*:uplink_channel")

# Helper function to handle a single client's message concurrently
async def process_client_message(sender_id: str, data: str, destination_client_id: str):
    print(f"[PROCESSOR] Starting processing for sender {sender_id}...")
    await asyncio.sleep(2)
    print(f"[PROCESSOR] Finished processing from {sender_id} -> Data: {data} -> Heading to: {destination_client_id}")

    # Forward the message to the target client over their downlink channel
    await client_publish(destination_client_id, {"from": sender_id, "message": data})

# Send message on downlink channel of targeted client node
async def client_publish(destination_client_id: str, payload: dict):
    global redis_client
    if destination_client_id in active_clients:
        channel = active_clients[destination_client_id]["downlink_channel"]
        # Convert dictionary to JSON string format before publishing
        await redis_client.publish(channel, json.dumps(payload))
        print(f"[COORDINATOR] Successfully routed message to {destination_client_id} via {channel}")
    else:
        print(f"[ROUTING ERROR] Cannot route message. Target Client '{destination_client_id}' is not active/registered.")

if __name__ == "__main__":
    # Bound to 0.0.0.0 so it can accept internal container requests
    uvicorn.run(coord_server, host="0.0.0.0", port=8000, log_level="info")