"""
Kafka consumers for the Outbox pattern.
"""

# pylint: disable=broad-except,too-many-branches,logging-fstring-interpolation,bare-except
import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaConsumer

from app.database import SessionLocal, Outbox
from app.decorators import KAFKA_HANDLERS
from app.orchestrator import process_monitor_event

logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")


async def consume_app_messages():
    """Consumes business logic messages (CH1, CH3, etc) for the main app."""
    topics = list(KAFKA_HANDLERS.keys())
    if not topics:
        logger.info("No business topics to consume.")
        return

    logger.info("Starting app consumer for topics: %s", topics)

    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="app-consumer-group",
        auto_offset_reset="earliest",
    )

    while True:
        try:
            await consumer.start()
            break
        except Exception as e:  # pylint: disable=broad-except
            logger.warning("Failed to start app consumer, retrying in 5s... (%s)", e)
            await asyncio.sleep(5)

    try:
        async for msg in consumer:
            topic = msg.topic
            payload_str = msg.value.decode("utf-8") if msg.value else "{}"

            try:
                data = json.loads(payload_str)
            except json.JSONDecodeError:
                continue

            after = data.get("payload", {}).get("after", data)
            if "aggregate_id" in data:
                after = data
            elif "payload" in data and isinstance(data["payload"], str):
                try:
                    after = json.loads(data["payload"])
                except json.JSONDecodeError:
                    after = data

            if not after or "aggregate_id" not in after:
                continue

            outbox_id = None
            if "payload" in data and isinstance(data["payload"], dict) and "after" in data["payload"]:
                outbox_id = data["payload"]["after"].get("id")

            correlation_id = after.get("aggregate_id")

            db = SessionLocal()
            try:
                if outbox_id:
                    db.query(Outbox).filter(Outbox.id == outbox_id).update({"processed": True})
                    db.commit()

                if topic in KAFKA_HANDLERS:
                    handlers = KAFKA_HANDLERS[topic]
                    for handler in handlers:
                        await handler(payload=after, correlation_id=correlation_id, db_session=db)
            except Exception as e:  # pylint: disable=broad-except
                logger.error("Error processing message on topic %s: %s", topic, e)
            finally:
                db.close()
    finally:
        await consumer.stop()


async def consume_monitor_events():
    """Consumes only monitor_events for the Orchestrator service."""
    topic = "dbserver1.public.monitor_events_raw"
    logger.info("Starting monitor consumer for topic: %s", topic)

    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="monitor-consumer-group",
        auto_offset_reset="earliest",
    )

    while True:
        try:
            await consumer.start()
            break
        except Exception as e:  # pylint: disable=broad-except
            logger.warning("Failed to start monitor consumer, retrying in 5s... (%s)", e)
            await asyncio.sleep(5)

    try:
        async for msg in consumer:
            payload_str = msg.value.decode("utf-8") if msg.value else "{}"
            db = SessionLocal()
            try:
                process_monitor_event(payload_str, db)
            except Exception as e:  # pylint: disable=broad-except
                logger.error("Error processing monitor event: %s", e)
            finally:
                db.close()
    finally:
        await consumer.stop()
