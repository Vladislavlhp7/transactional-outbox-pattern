# Project Overview
This project demonstrates the **Transactional Outbox Pattern** combined with a robust **Event-Driven Saga Orchestrator**. It leverages Change Data Capture (CDC) via Debezium and Kafka to provide guaranteed, exactly-once message delivery in distributed systems. It also includes an optional **Apache Airflow** orchestration layer.

# Architecture
- **API & Core App**: Python, FastAPI, asyncio (`app/main.py`)
- **Database**: PostgreSQL (with `wal_level=logical`) & SQLAlchemy / Alembic (`app/database.py`)
- **Event Broker**: Apache Kafka & Zookeeper
- **CDC**: Debezium Kafka Connect (Postgres Connector with `EventRouter`)
- **Orchestration**: Internal Monitor/Fallback Poller (`app/orchestrator.py`, `app/poller.py`) AND Apache Airflow (`airflow/dags/saga_orchestrator.py`)
- **Dashboard UI**: Vanilla HTML/JS with Glassmorphism (`app/static/`)

# Key Concepts
1. **Outbox Pattern**: Domain logic and Outbox events are written in the same DB transaction. Debezium monitors the Postgres WAL and streams these events to Kafka topics, ensuring reliable messaging.
2. **Saga State Machine**: Functions F, Y, Z run in parallel. Function A runs only when F, Y, and Z emit an `END` event.
3. **Dual Orchestration Modes**:
   - **Manual/Internal Orchestrator**: The backend aggregates CDC events and manually triggers function A once dependencies are met.
   - **Airflow Orchestrator**: Airflow DAGs insert the triggers for F, Y, Z, and use `SqlSensor`s to wait for their `END` events before inserting a trigger for A.

# Useful Commands

## Docker / Infrastructure
Start without Airflow (Lightweight, Default):
```bash
docker compose up -d
```

Start WITH Airflow:
```bash
docker compose --profile airflow up -d
```

Wipe all data and restart clean (Useful if DB/Alembic state gets corrupted):
```bash
docker compose down -v && docker compose up -d
```

## Logs
View Backend App logs:
```bash
docker compose logs app -f
```

View Monitor / Orchestrator logs:
```bash
docker compose logs monitor -f
```

View Airflow logs:
```bash
docker compose logs airflow-scheduler -f
```

# Codebase Structure
- `app/main.py`: FastAPI server, endpoints, Debezium configuration hook.
- `app/database.py`: SQLAlchemy models (`Outbox`, `MonitorEventsRaw`, `DeadLetterQueue`).
- `app/kafka_consumer.py`: Kafka consumers for app logic and monitor events.
- `app/decorators.py`: Custom `@kafka`, `@monitor`, `@depend` decorators for declarative routing and monitoring.
- `app/functions.py`: Business logic functions (`f`, `y`, `z`, `a`).
- `app/orchestrator.py`: Aggregates monitor events and checks dependencies for the internal orchestrator.
- `app/poller.py`: Fallback sweep for stale outbox events.
- `airflow/dags/saga_orchestrator.py`: Airflow DAG implementation of the orchestrator.
