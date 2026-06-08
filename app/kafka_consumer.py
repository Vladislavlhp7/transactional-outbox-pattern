"""
Kafka consumers for the Outbox pattern.
"""

# pylint: disable=broad-except,too-many-branches,logging-fstring-interpolation,bare-except
import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaConsumer
import uuid

from app.database import SessionLocal, Outbox, DeadLetterQueue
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
            msg_key = getattr(msg, "key", None)
            logger.info("DEBUG: RECEIVED MESSAGE on %s, KEY: %s, VALUE: %s", topic, msg_key, payload_str)

            try:
                data = json.loads(payload_str)
                if isinstance(data, str):
                    data = json.loads(data)

                after = data
                if isinstance(data, dict):
                    after = data.get("payload", {}).get("after", data)
                    if "aggregate_id" in data:
                        after = data
                    elif "payload" in data and isinstance(data["payload"], str):
                        try:
                            after = json.loads(data["payload"])
                        except Exception:
                            after = data

                # Extract correlation ID from Key (Debezium EventRouter)
                correlation_id = None
                if msg_key:
                    try:
                        correlation_id = msg_key.decode("utf-8").strip('"')
                    except Exception:
                        pass

                if not correlation_id and isinstance(after, dict):
                    correlation_id = after.get("aggregate_id")

                if not correlation_id:
                    raise Exception("Missing correlation_id")

                outbox_id = None
                if (
                    isinstance(data, dict)
                    and "payload" in data
                    and isinstance(data["payload"], dict)
                    and "after" in data["payload"]
                ):
                    outbox_id = data["payload"]["after"].get("id")

            except Exception as e:
                logger.error("Error parsing message payload: %s. Routing to DLQ.", e)
                db = SessionLocal()
                try:
                    dlq_entry = DeadLetterQueue(
                        id=uuid.uuid4(),
                        topic=topic,
                        raw_payload=payload_str,
                        error_reason=str(e),
                        resolved=False,
                    )
                    db.add(dlq_entry)
                    db.commit()
                except Exception as dlq_err:
                    logger.error("Failed to write to DLQ: %s", dlq_err)
                finally:
                    db.close()
                continue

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
