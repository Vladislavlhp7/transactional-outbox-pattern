# Transactional Outbox Pattern & Saga Orchestrator

This repository is a fully functional demonstration of the **Transactional Outbox Pattern** combined with a robust **Event-Driven Saga Orchestrator**. It leverages Change Data Capture (CDC) to provide guaranteed, exactly-once message delivery in distributed systems.

## Architecture Overview

![Frontend Dashboard](assets/frontend.png)

### Interactive Graph Demo
![Interactive Drag and Trigger Demo](assets/demo.webp)

The system is designed to gracefully handle partial failures in distributed microservices by ensuring that database commits and message broker publishing are atomic.

### 1. The Transactional Outbox Pattern
Instead of directly publishing events to a message broker (which can lead to dual-write inconsistencies if the database commits but the broker fails, or vice versa), the application writes domain changes and a corresponding event to an `Outbox` table within the **same local database transaction**.

```mermaid
flowchart TD
    API["FastAPI / UI"]
    DB[("PostgreSQL DB")]
    Outbox["Outbox Table"]
    WAL["Write-Ahead Log (WAL)"]
    Debezium["Debezium (EventRouter)"]
    Kafka{"Apache Kafka"}
    Consumer["App Consumer"]
    Poller["Fallback Poller"]

    API --"1. Domain Logic"--> DB
    API --"2. Insert Event"--> Outbox
    DB --"3. Commit"--> WAL
    WAL --"4. Stream Changes"--> Debezium
    Debezium --"5. Route by Topic"--> Kafka
    Kafka --"6. Execute"--> Consumer
    
    Outbox -.->|"Sweep Stale Events"| Poller
    Poller -.->|"Direct Publish"| Kafka
```

- **Debezium (Kafka Connect)**: Monitors the Postgres Write-Ahead Log (WAL). When it detects a new row in the `Outbox` table, it instantly captures the event and routes it to the appropriate Apache Kafka topic.
- **Delivery Guarantee**: Because the message is pulled directly from the WAL, we achieve guaranteed delivery even if the application crashes immediately after the database commit.

### 2. Saga Orchestration & State Machine
The project simulates a distributed Saga with four specific functions (`f`, `y`, `z`, and `a`). 
- Functions `f`, `y`, and `z` execute asynchronously in parallel.
- Function `a` is a terminal aggregator that **must wait** for the completion of all three dependencies.

We demonstrate two different ways to orchestrate this saga:
1. **Internal Orchestrator (Lightweight)**: An isolated Python service that listens to an internal `monitor_events_raw` topic.
2. **Apache Airflow Orchestrator**: A DAG-based orchestration layer that leverages Airflow's `SqlSensor`s.

This is managed by an isolated `Orchestrator` service that listens to an internal `monitor_events_raw` topic. 

```mermaid
sequenceDiagram
    participant UI
    participant Outbox
    participant Kafka as Kafka (CDC)
    participant App as App Consumers (F, Y, Z)
    participant Monitor as MonitorEvents Table
    participant Orch as Orchestrator

    UI->>Outbox: Insert Triggers (f, y, z)
    Outbox->>Kafka: Stream Triggers
    Kafka->>App: Route to CH1, CH3, CH5
    
    App->>Monitor: Insert START
    App-->>App: Execute Logic
    App->>Monitor: Insert END
    
    Monitor->>Kafka: Stream monitor_events_raw
    Kafka->>Orch: Consume CDC Events
    
    Orch->>Orch: Evaluate Matrix (f+y+z)
    Orch->>Outbox: Insert Trigger for 'a'
    Outbox->>Kafka: Stream Trigger (CH7)
    Kafka->>App: Execute 'a' Logic
```

- When a function starts, a `START` event is emitted.
- When it completes, an `END` event is emitted.
- The Orchestrator aggregates these `END` events in real-time. Once the dependency matrix (`f` + `y` + `z`) is satisfied, the Orchestrator safely dispatches the trigger for function `a`.

### 3. Fault Tolerance & Fallback Poller
Debezium is highly reliable, but catastrophic infrastructure failures can occur. To provide a bulletproof guarantee:
- A **Fallback Poller** runs as an asynchronous background task.
- It sweeps the `Outbox` table for events older than 60 seconds that have not been marked as `processed = True`.
- If it detects orphaned events (e.g., Debezium cluster failure), it safely bypasses CDC, publishes the events directly to Kafka, and updates their state.

### 4. Compensating Transactions (Rollbacks)
Distributed systems cannot use standard ACID rollbacks. If a step in the Saga fails, we must execute *compensating transactions* to undo previous successful steps.
- If any function throws an exception, a `FAIL` event is logged to the `monitor_events_raw` topic.
- The Orchestrator intercepts the `FAIL` event, identifies which parallel functions have already succeeded in that specific Saga Session, and dynamically fires `COMPENSATION` events to their respective channels (e.g., `CH_COMPENSATE_Y`) to roll back the system state.

## Technology Stack
- **API & Core App**: Python, FastAPI, asyncio
- **Database**: PostgreSQL (with `wal_level=logical`) & SQLAlchemy / Alembic
- **Event Broker**: Apache Kafka & Zookeeper
- **CDC**: Debezium Kafka Connect (Postgres Connector with `EventRouter`)
- **Dashboard UI**: Vanilla HTML/JS with Glassmorphism aesthetic, featuring a **React Flow-style interactive draggable canvas** and **Dead Letter Queue (DLQ)** monitoring.
- **Testing**: `pytest` with `pytest-asyncio` for robust regression testing, mocked consumers, and in-memory SQLite

## How to Run

1. Make sure Docker and Docker Compose are installed.
2. Spin up the cluster:
   
   **Option A: Lightweight (Without Airflow)**
   ```bash
   docker compose up -d --build
   ```
   
   **Option B: Full Stack (With Airflow)**
   ```bash
   docker compose --profile airflow up -d --build
   ```
3. Open the interactive dashboard in your browser:
   ```
   http://localhost:8000/static/index.html
   ```
4. Click **Create New Saga Session** or **Create & Run Airflow Saga** (if Airflow is running).
5. Individually trigger the parallel functions (`F`, `Y`, `Z`) and watch the Orchestrator automatically trigger `A` once all dependencies are met!

## Managing Airflow
If running with the `airflow` profile, you can access the Airflow Web UI directly:
- **URL**: `http://localhost:8081`
- **Username**: `admin`
- **Password**: `admin`