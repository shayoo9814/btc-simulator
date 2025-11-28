# Bitcoin Price Tracker (Core-Replica Pattern)

A distributed system demonstrating the Core-Replica pattern using Python, ZeroMQ, and FastAPI.

## Quick Start

1.  **Run the system:**
    ```bash
    docker compose up --build
    ```

2.  **Query the Replicas:**
    ```bash
    # Replica 1
    curl http://localhost:8001/price
    curl http://localhost:8001/stats

    # Replica 2
    curl http://localhost:8002/price
    curl http://localhost:8002/stats
    ```

## Architecture

### 1. Core Service (`/core`)
- **Role**: The authoritative source of truth.
- **Behavior**: Fetches real-time Bitcoin prices from **Coinbase API**.
- **Communication**: 
    - Publishes updates via **ZeroMQ (PUB)** on port 5555.
    - Serves history snapshots via **ZeroMQ (REP)** on port 5556.
- **Why ZeroMQ?**:
    - Extremely low latency push-based updates.
    - Decouples the Core from the number of Replicas (Core doesn't know who is listening).
    - Simpler than setting up a full message broker like RabbitMQ/Kafka for this scale.

### 2. Replica Service (`/replica`)
- **Role**: Read-only follower serving client requests.
- **Behavior**:
    - **Startup**: Requests a "Snapshot" of price history from Core (via ZMQ REQ/REP) to populate initial state.
    - **Runtime**: Subscribes to Core updates via **ZeroMQ (SUB)**.
    - Maintains an in-memory history of the last 100 prices.
    - Exposes a REST API using **FastAPI**.
    - **Endpoints**:
        - `GET /price`: Latest price.
        - `GET /stats`: Min, max, avg of last 100 prices.
        - `GET /health`: Health check.
- **Consistency**: Eventual consistency. Replicas receive updates almost instantly but might briefly lag or miss a message if the network drops (ZMQ is fire-and-forget by default).

## Trade-offs & Decisions

- **Push vs Pull**: I chose **Push (Pub/Sub)**.
    - *Pros*: Real-time updates, lower load on Core.
    - *Cons*: If a Replica is down, it misses data.
    - *Mitigation*: Implemented a **Snapshot Pattern**. Replicas fetch recent history from Core on startup to fill the gap.

- **State Management**: In-memory.
    - *Why*: Fast and simple for this exercise. In production, I'd use Redis or a time-series DB to persist state so Replicas can recover history after a restart.

## AI & Tools

I used an AI assistant to help build this.
- **Role**: The AI scaffolded the project structure, generated the boilerplate for FastAPI and ZMQ, and wrote the Dockerfiles.
The AI also served as the bouncing board for brainstorming system design patterns that would address message loss for a given replica if it goes down.
- **Correction**: 
* I ensured the ZMQ connection logic handled the Docker network hostnames correctly (`CORE_HOST` env var) and added the `stats` endpoint to make the replica more interesting.
* I replaced usage of vanilla `pip` to `uv` for faster Python package installation in the Replica Dockerfile.
