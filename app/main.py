"""
Main FastAPI application and lifespans for the Outbox Pattern demo.
"""

# pylint: disable=line-too-long
import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
import requests
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from app.database import Outbox, MonitorEventsRaw, DeadLetterQueue, SessionLocal
from app.decorators import sync_dependencies
from app.kafka_consumer import consume_app_messages
from app.poller import fallback_poller

# Import functions so they get registered in decorators
import app.functions

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# pylint: disable=invalid-name
consumer_task = None
poller_task = None


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Lifespan manager to startup background tasks."""
    sync_dependencies()
    configure_debezium()
    # pylint: disable=global-statement,redefined-outer-name
    global consumer_task
    global poller_task
    consumer_task = asyncio.create_task(consume_app_messages())
    poller_task = asyncio.create_task(fallback_poller())
    yield
    if consumer_task:
        consumer_task.cancel()
    if poller_task:
        poller_task.cancel()


app = FastAPI(title="Outbox Pattern Demo", lifespan=lifespan)
app.mount("/static", StaticFiles(directory="app/static"), name="static")


def configure_debezium():
    """Configures the Debezium outbox connector."""
    config = {
        "name": "outbox-connector",
        "config": {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "tasks.max": "1",
            "database.hostname": "postgres",
            "database.port": "5432",
            "database.user": "user",
            "database.password": "password",
            "database.dbname": "outbox_db",
            "database.server.name": "dbserver1",
            "topic.prefix": "dbserver1",
            "plugin.name": "pgoutput",
            "table.include.list": "public.outbox,public.monitor_events_raw",
            "tombstones.on.delete": "false",
            "transforms": "outbox",
            "transforms.outbox.predicate": "IsOutboxTable",
            "predicates": "IsOutboxTable",
            "predicates.IsOutboxTable.type": "org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
            "predicates.IsOutboxTable.pattern": "dbserver1\\.public\\.outbox",
            "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
            "transforms.outbox.route.topic.replacement": "${routedByValue}",
            "transforms.outbox.table.field.event.id": "id",
            "transforms.outbox.table.field.event.key": "aggregate_id",
            "transforms.outbox.table.field.event.type": "type",
            "transforms.outbox.table.field.event.payload": "payload",
            "transforms.outbox.route.by.field": "topic",
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": "false",
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": "false",
        },
    }
    try:
        response = requests.post(
            "http://kafka-connect:8083/connectors",
            json=config,
            headers={"Content-Type": "application/json"},
            timeout=10,
        )
        if response.status_code in (200, 201):
            logger.info("Successfully configured Debezium connector.")
        elif response.status_code == 409:
            logger.info("Debezium connector already exists.")
        else:
            logger.error("Failed to configure Debezium: %s", response.text)
    except Exception as e:  # pylint: disable=broad-except
        logger.warning("Could not reach Kafka Connect: %s", e)


class TriggerResponse(BaseModel):
    """Response model for saga trigger."""

    correlation_id: str


@app.get("/", response_class=HTMLResponse)
def read_root():
    """Redirects to the static dashboard."""
    return HTMLResponse(content='<meta http-equiv="refresh" content="0; url=/static/index.html" />')


@app.post("/api/sagas", response_model=TriggerResponse)
async def create_saga():
    """
    Creates a new saga session.
    """
    correlation_id = str(uuid.uuid4())
    db = SessionLocal()
    try:
        start_event = Outbox(
            topic="SAGA_START",
            aggregate_type="saga",
            aggregate_id=correlation_id,
            type="SAGA_START",
            payload={"source": "manual_api"},
        )
        db.add(start_event)
        db.commit()
        logger.info("Created Saga correlation_id: %s", correlation_id)
    finally:
        db.close()

    return TriggerResponse(correlation_id=correlation_id)


@app.post("/api/sagas/airflow", response_model=TriggerResponse)
async def create_airflow_saga():
    """
    Creates a new saga session and triggers Airflow DAG.
    """
    correlation_id = str(uuid.uuid4())
    db = SessionLocal()
    try:
        start_event = Outbox(
            topic="SAGA_START",
            aggregate_type="saga",
            aggregate_id=correlation_id,
            type="SAGA_START",
            payload={"source": "airflow_api"},
        )
        db.add(start_event)
        db.commit()
        logger.info("Created Airflow Saga correlation_id: %s", correlation_id)
    finally:
        db.close()

    # Trigger Airflow DAG
    try:
        airflow_url = "http://airflow-webserver:8080/api/v1/dags/saga_orchestrator/dagRuns"
        auth = ("admin", "admin")
        payload = {"conf": {"correlation_id": correlation_id}}
        response = requests.post(airflow_url, json=payload, auth=auth, timeout=5)
        if response.status_code in (200, 201):
            logger.info("Triggered Airflow DAG successfully")
        else:
            logger.error("Failed to trigger Airflow DAG: %s", response.text)
    except Exception as e:
        logger.error("Could not reach Airflow Webserver: %s", e)

    return TriggerResponse(correlation_id=correlation_id)


@app.post("/api/sagas/{correlation_id}/trigger/{function_name}")
async def trigger_function(correlation_id: str, function_name: str):
    """
    Triggers a specific function for a saga.
    """
    topic_map = {"f": "CH1", "y": "CH3", "z": "CH5", "a": "CH7"}
    if function_name not in topic_map:
        return {"error": "Invalid function name"}

    db = SessionLocal()
    try:
        trigger_event = Outbox(
            topic=topic_map[function_name],
            aggregate_type="manual_trigger",
            aggregate_id=correlation_id,
            type="TRIGGER",
            payload={"trigger_source": "manual_api"},
        )
        db.add(trigger_event)
        db.commit()
        logger.info("Triggering %s for Saga %s", function_name, correlation_id)
    finally:
        db.close()
    return {"status": "ok"}


@app.get("/api/dashboard-data")
def dashboard_data(correlation_id: str = None):
    """Aggregates dashboard data."""
    db = SessionLocal()
    try:
        triggers_query = db.query(Outbox).filter(Outbox.type.in_(["TRIGGER", "SAGA_START"]))
        events_query = db.query(MonitorEventsRaw)

        if correlation_id:
            triggers_query = triggers_query.filter(Outbox.aggregate_id == correlation_id)
            events_query = events_query.filter(MonitorEventsRaw.correlation_id == correlation_id)

        triggers = triggers_query.order_by(Outbox.created_at.desc()).limit(100).all()
        raw_events = events_query.order_by(MonitorEventsRaw.created_at.desc()).limit(300).all()

        return {
            "triggers": [
                {
                    "topic": t.topic,
                    "aggregate_id": t.aggregate_id,
                    "created_at": t.created_at.isoformat(),
                    "payload": t.payload,
                }
                for t in triggers
            ],
            "monitor_events": [
                {
                    "correlation_id": e.correlation_id,
                    "function_name": e.function_name,
                    "event_type": e.event_type,
                    "created_at": e.created_at.isoformat(),
                }
                for e in raw_events
            ],
        }
    finally:
        db.close()


@app.get("/api/dlq")
def get_dlq_messages():
    """Returns unresolved DLQ messages."""
    db = SessionLocal()
    try:
        dlq_items = (
            db.query(DeadLetterQueue)
            .filter_by(resolved=False)
            .order_by(DeadLetterQueue.created_at.desc())
            .all()
        )
        return [
            {
                "id": str(item.id),
                "topic": item.topic,
                "raw_payload": item.raw_payload,
                "error_reason": item.error_reason,
                "created_at": item.created_at.isoformat(),
            }
            for item in dlq_items
        ]
    finally:
        db.close()
