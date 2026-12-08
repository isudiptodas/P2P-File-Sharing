
import os
import secrets

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

load_dotenv()

app = FastAPI(title="P2P File Sharing")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

TURN_API_TOKEN = os.getenv("TURN_API_TOKEN")
TURN_TOKEN_ID = os.getenv("TURN_TOKEN_ID")

rooms = {}


@app.get("/")
async def root():
    return {"message": "P2P File Sharing Backend is running"}


@app.get("/api/turn-credentials")
async def get_turn_credentials():
    if not TURN_API_TOKEN or not TURN_TOKEN_ID:
        raise HTTPException(
            status_code=500,
            detail="TURN credentials are not configured"
        )

    url = (
        "https://rtc.live.cloudflare.com/v1/turn/keys/"
        f"{TURN_TOKEN_ID}/credentials/generate-ice-servers"
    )

    async with httpx.AsyncClient(timeout=15) as client:
        response = await client.post(
            url,
            headers={
                "Authorization": f"Bearer {TURN_API_TOKEN}",
                "Content-Type": "application/json",
            },
            json={"ttl": 86400},
        )

    if response.status_code != 201:
        raise HTTPException(
            status_code=502,
            detail="Unable to generate TURN credentials"
        )

    return response.json()


async def send_message(websocket, message):
    try:
        await websocket.send_json(message)
        return True
    except Exception:
        return False


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()

    room_id = None
    role = None
    room = None

    try:
        request = await websocket.receive_json()

        if request.get("type") == "create_room":
            room_id = secrets.token_urlsafe(16)

            room = {
                "sender": websocket,
                "receiver": None,
            }

            rooms[room_id] = room
            role = "sender"

            await send_message(websocket, {
                "type": "room_created",
                "room_id": room_id,
            })

        elif request.get("type") == "join_room":
            room_id = request.get("room_id")
            room = rooms.get(room_id)

            if not room:
                await send_message(websocket, {
                    "type": "error",
                    "message": "Room not found or expired",
                })
                await websocket.close(code=1008)
                return

            if room["receiver"] is not None:
                await send_message(websocket, {
                    "type": "error",
                    "message": "Room is already occupied",
                })
                await websocket.close(code=1008)
                return

            room["receiver"] = websocket
            role = "receiver"

            await send_message(websocket, {
                "type": "room_joined",
                "room_id": room_id,
            })

            await send_message(room["sender"], {
                "type": "peer_joined",
            })

        else:
            await websocket.close(code=1008)
            return

        while True:
            message = await websocket.receive_json()

            if message.get("type") not in {
                "offer",
                "answer",
                "ice_candidate",
            }:
                continue

            if rooms.get(room_id) is not room:
                break

            peer = (
                room["receiver"]
                if role == "sender"
                else room["sender"]
            )

            if peer is not None:
                await send_message(peer, message)

    except WebSocketDisconnect:
        pass

    finally:
        if room and rooms.get(room_id) is room:
            if role == "sender":
                rooms.pop(room_id, None)

                receiver = room["receiver"]

                if receiver:
                    await send_message(receiver, {
                        "type": "room_closed",
                    })

                    try:
                        await receiver.close()
                    except Exception:
                        pass

            elif role == "receiver":
                if room["receiver"] is websocket:
                    room["receiver"] = None

                    await send_message(room["sender"], {
                        "type": "peer_disconnected",
                    })
