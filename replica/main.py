import os
import json
import asyncio
import logging
import zmq
import zmq.asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI
from pydantic import BaseModel
from typing import Optional

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("ReplicaService")

# Configuration
CORE_HOST = os.getenv("CORE_HOST", "localhost")
ZMQ_PUB_PORT = os.getenv("ZMQ_PUB_PORT", "5555")
ZMQ_SNAPSHOT_PORT = os.getenv("ZMQ_SNAPSHOT_PORT", "5556")

class BitcoinState(BaseModel):
    price: float
    timestamp: str
    trend: str

class ReplicaState:
    def __init__(self):
        self.latest_state: Optional[BitcoinState] = None
        self.price_history: list[float] = []
        self.max_history = 100

    def update(self, state: BitcoinState):
        self.latest_state = state
        self.price_history.append(state.price)
        if len(self.price_history) > self.max_history:
            self.price_history.pop(0)

store = ReplicaState()

async def request_snapshot():
    """Request price history snapshot from Core"""
    ctx = zmq.asyncio.Context()
    sock = ctx.socket(zmq.REQ)
    connect_str = f"tcp://{CORE_HOST}:{ZMQ_SNAPSHOT_PORT}"
    logger.info(f"Connecting to Snapshot Server at {connect_str}")
    sock.connect(connect_str)
    
    try:
        # Set a timeout for the snapshot request
        sock.setsockopt(zmq.RCVTIMEO, 2000) # 2 seconds
        sock.setsockopt(zmq.LINGER, 0)
        
        await sock.send_string("SNAPSHOT")
        history_json = await sock.recv_json()
        
        if isinstance(history_json, list):
            logger.info(f"Received snapshot with {len(history_json)} items")
            for item in history_json:
                try:
                    state = BitcoinState(**item)
                    store.update(state)
                except Exception as e:
                    logger.error(f"Failed to parse snapshot item: {e}")
        else:
            logger.error(f"Invalid snapshot format: {history_json}")
            
    except zmq.Again:
        logger.warning("Snapshot request timed out. Starting with empty history.")
    except Exception as e:
        logger.error(f"Snapshot request failed: {e}")
    finally:
        sock.close()
        ctx.term()

async def zmq_subscriber():
    """Background task to subscribe to Core updates"""
    ctx = zmq.asyncio.Context()
    sock = ctx.socket(zmq.SUB)
    
    connect_str = f"tcp://{CORE_HOST}:{ZMQ_PUB_PORT}"
    logger.info(f"Connecting to Core at {connect_str}")
    sock.connect(connect_str)
    sock.subscribe(b"btc_price")

    try:
        while True:
            msg = await sock.recv_string()
            # Format: "btc_price {json}"
            _, json_str = msg.split(" ", 1)
            
            try:
                data = json.loads(json_str)
                state = BitcoinState(**data)
                store.update(state)
                logger.debug(f"Updated state: {state}")
            except Exception as e:
                logger.error(f"Failed to parse message: {e}")
                
    except asyncio.CancelledError:
        logger.info("Subscriber task cancelled")
    finally:
        sock.close()
        ctx.term()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    # Try to get snapshot first
    await request_snapshot()
    
    # Then start subscriber
    task = asyncio.create_task(zmq_subscriber())
    yield
    # Shutdown
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass

app = FastAPI(lifespan=lifespan)

@app.get("/price")
async def get_price():
    if not store.latest_state:
        return {"status": "waiting_for_data"}
    return store.latest_state

@app.get("/stats")
async def get_stats():
    if not store.price_history:
        return {"status": "no_data"}
    
    prices = store.price_history
    return {
        "current": prices[-1],
        "min": min(prices),
        "max": max(prices),
        "avg": round(sum(prices) / len(prices), 2),
        "count": len(prices)
    }

@app.get("/health")
async def health():
    return {"status": "ok"}
