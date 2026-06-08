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

from app.database import Outbox, MonitorEventsRaw, SessionLocal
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
            "http://localhost:8083/connectors",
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


@app.post("/trigger-flow", response_model=TriggerResponse)
async def trigger_flow():
    """
    Triggers f, y, and z by inserting events into the outbox targeting their channels.
    """
    correlation_id = str(uuid.uuid4())
    db = SessionLocal()
    try:
        for channel in ["CH1", "CH3", "CH5"]:
            trigger_event = Outbox(
                topic=channel,
                aggregate_type="manual_trigger",
                aggregate_id=correlation_id,
                type="TRIGGER",
                payload={"trigger_source": "manual_api"},
            )
            db.add(trigger_event)
        db.commit()
        logger.info("Triggering Saga correlation_id: %s", correlation_id)
    finally:
        db.close()

    return TriggerResponse(correlation_id=correlation_id)


@app.get("/api/dashboard-data")
def dashboard_data():
    """Aggregates dashboard data."""
    db = SessionLocal()
    try:
        triggers = (
            db.query(Outbox)
            .filter(Outbox.type == "TRIGGER")
            .order_by(Outbox.created_at.desc())
            .limit(100)
            .all()
        )
        raw_events = db.query(MonitorEventsRaw).order_by(MonitorEventsRaw.created_at.desc()).limit(300).all()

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
