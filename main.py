import asyncio
import random
import json
import os
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse

app = FastAPI()

# Enable CORS (Allows the browser to connect to the WebSocket)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# The Simulated "Market Data Cache"
# Initializing with the portfolio components from previous discussions
price_cache = {
    "BCE": 45.50,
    "TD": 78.20,
    "IBM": 185.10,
    "AAPL": 170.00,
    "MSFT": 410.50,
    "TSLA": 175.25
}

class ConnectionManager:
    """Manages active WebSocket connections."""
    def __init__(self):
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except Exception:
                # Handle dropped connections gracefully
                pass

manager = ConnectionManager()

# Background Worker: Simulates a Live Market Feed
async def mock_market_data_ingestion():
    while True:
        await asyncio.sleep(2.5) # Update frequency
        
        # Simulate price fluctuations (Volatility)
        for ticker in price_cache:
            change_percent = random.uniform(-0.007, 0.007) # +/- 0.7%
            price_cache[ticker] = round(max(1.0, price_cache[ticker] * (1 + change_percent)), 2)
        
        # Push the full cache update to all listeners
        payload = json.dumps({"type": "MARKET_UPDATE", "data": price_cache})
        await manager.broadcast(payload)

# Start the background task automatically on server startup
@app.on_event("startup")
async def startup_event():
    asyncio.create_task(mock_market_data_ingestion())

# Routes: Serving the Web Page
@app.get("/", response_class=HTMLResponse)
async def serve_homepage():
    # Looks for 'index.html' in the same folder
    file_path = os.path.join(os.path.dirname(__file__), "index.html")
    if not os.path.exists(file_path):
        return HTMLResponse(content="<h1>File index.html not found!</h1>", status_code=404)
    with open(file_path, "r", encoding="utf-8") as f:
        return f.read()

# WebSocket Endpoint: The Live Data Pipe
@app.websocket("/ws/market")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    
    # Send the absolute latest state immediately so the user doesn't wait for the next tick
    initial_payload = json.dumps({"type": "INITIAL_STATE", "data": price_cache})
    await websocket.send_text(initial_payload)
    
    try:
        while True:
            # Keep connection open. We ignore messages from the client in this one-way feed.
            data = await websocket.receive_text() 
    except WebSocketDisconnect:
        manager.disconnect(websocket)