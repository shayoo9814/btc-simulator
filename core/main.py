import os
import asyncio
import json
import random
import logging
import zmq
import zmq.asyncio
from datetime import datetime
from pydantic import BaseModel

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("CoreService")

# Configuration
ZMQ_PUB_PORT = os.getenv("ZMQ_PUB_PORT", "5555")
ZMQ_SNAPSHOT_PORT = os.getenv("ZMQ_SNAPSHOT_PORT", "5556")
UPDATE_INTERVAL = float(os.getenv("UPDATE_INTERVAL", "1.0"))

class BitcoinState(BaseModel):
    price: float
    timestamp: str
    trend: str  # "UP", "DOWN", "STABLE"

class PriceSimulator:
    def __init__(self):
        self.last_price = None
        self.history = []
        self.max_history = 100

    def next_price(self) -> BitcoinState:
        import requests

        current_price = 0.0
        try:
            # Fetch real-time price from Coinbase
            response = requests.get("https://api.coinbase.com/v2/prices/BTC-USD/spot")
            response.raise_for_status()  # Raise an exception for HTTP errors
            data = response.json()
            current_price = float(data["data"]["amount"])
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to fetch price: {e}")
            raise Exception(f"Failed to fetch price: {e}")

        trend = "STABLE"
        if self.last_price is not None:
            if current_price > self.last_price:
                trend = "UP"
            elif current_price < self.last_price:
                trend = "DOWN"

        self.last_price = current_price
        
        state = BitcoinState(
            price=current_price,
            timestamp=datetime.utcnow().isoformat(),
            trend=trend
        )
        
        self.history.append(state)
        if len(self.history) > self.max_history:
            self.history.pop(0)
            
        return state

    def get_history(self):
        return [s.model_dump() for s in self.history]

async def publish_prices(simulator: PriceSimulator, pub_socket):
    """Task to generate and publish prices"""
    logger.info(f"Starting Publisher on port {ZMQ_PUB_PORT}")
    try:
        while True:
            # We run next_price in a thread because it has blocking HTTP calls
            state = await asyncio.to_thread(simulator.next_price)
            message = state.model_dump_json()
            
            # Topic is "btc_price"
            await pub_socket.send_string(f"btc_price {message}")
            
            logger.info(f"Published: {message}")
            await asyncio.sleep(UPDATE_INTERVAL)
    except asyncio.CancelledError:
        logger.info("Publisher task cancelled")

async def handle_snapshots(simulator: PriceSimulator, rep_socket):
    """Task to handle snapshot requests"""
    logger.info(f"Starting Snapshot Server on port {ZMQ_SNAPSHOT_PORT}")
    try:
        while True:
            # Wait for request
            msg = await rep_socket.recv_string()
            if msg == "SNAPSHOT":
                history = simulator.get_history()
                await rep_socket.send_json(history)
                logger.info(f"Sent snapshot with {len(history)} items")
            else:
                await rep_socket.send_json({"error": "Unknown command"})
    except asyncio.CancelledError:
        logger.info("Snapshot task cancelled")

async def main():
    # Setup ZeroMQ Context
    context = zmq.asyncio.Context()
    
    # Setup Publisher
    pub_socket = context.socket(zmq.PUB)
    pub_socket.bind(f"tcp://*:{ZMQ_PUB_PORT}")
    
    # Setup Snapshot Server (REP)
    rep_socket = context.socket(zmq.REP)
    rep_socket.bind(f"tcp://*:{ZMQ_SNAPSHOT_PORT}")
    
    simulator = PriceSimulator()
    
    try:
        await asyncio.gather(
            publish_prices(simulator, pub_socket),
            handle_snapshots(simulator, rep_socket)
        )
    except KeyboardInterrupt:
        logger.info("Stopping Core Service...")
    finally:
        pub_socket.close()
        rep_socket.close()
        context.term()

if __name__ == "__main__":
    asyncio.run(main())
