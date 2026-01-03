from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import uvicorn
import json

app = FastAPI()

agents = {}     # agent_id -> websocket
clients = []    # list websocket

# ================= AGENT =================
@app.websocket("/ws/agent/{agent_id}")
async def agent_ws(ws: WebSocket, agent_id: str):
    await ws.accept()
    agents[agent_id] = ws
    print(f"[+] Agent {agent_id} connected")

    try:
        while True:
            msg = await ws.receive_text()
            data = json.loads(msg)

            # Forward cho client, gắn agent_id
            packet = {
                "from": "agent",
                "agent_id": agent_id,
                "type": data.get("type"),
                "payload": data
            }

            for c in clients:
                await c.send_json(packet)

    except WebSocketDisconnect:
        agents.pop(agent_id, None)
        print(f"[-] Agent {agent_id} disconnected")

# ================= CLIENT =================
@app.websocket("/ws/client")
async def client_ws(ws: WebSocket):
    await ws.accept()
    clients.append(ws)
    print("[+] Client connected")

    try:
        while True:
            data = await ws.receive_json()

            if data["type"] == "LIST_AGENTS":
                await ws.send_json({
                    "type": "AGENTS",
                    "agents": list(agents.keys())
                })

            elif data["type"] == "COMMAND":
                agent_id = data["agent_id"]
                if agent_id in agents:
                    await agents[agent_id].send_json(data["payload"])
                else:
                    await ws.send_json({
                        "type": "ERROR",
                        "msg": "Agent offline"
                    })

    except WebSocketDisconnect:
        clients.remove(ws)
        print("[-] Client disconnected")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
