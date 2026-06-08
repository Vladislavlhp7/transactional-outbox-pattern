"""
Fallback Poller for the Outbox Pattern.
"""

# pylint: disable=broad-exception-caught,singleton-comparison,logging-fstring-interpolation
import asyncio
import logging
import os
import json
from datetime import datetime, timedelta, timezone
from aiokafka import AIOKafkaProducer

from app.database import SessionLocal, Outbox

logger = logging.getLogger(__name__)
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")


async def sweep_stale_events(db, producer):
    """Sweeps the DB for unprocessed events."""
    threshold = datetime.now(timezone.utc) - timedelta(seconds=60)
    stale_events = (
        db.query(Outbox)
        .filter(Outbox.processed == False, Outbox.created_at < threshold)
        .order_by(Outbox.created_at.asc())
        .all()
    )

    for event in stale_events:
        logger.warning(
            f"Fallback Poller detected stale event {event.id} on topic {event.topic}. Manually dispatching!"
        )

        # Construct a simulated Debezium payload
        simulated_payload = {
            "payload": {
                "after": {
                    "id": str(event.id),
                    "topic": event.topic,
                    "aggregate_id": event.aggregate_id,
                    "aggregate_type": event.aggregate_type,
                    "type": event.type,
                    "payload": event.payload,
                    "created_at": event.created_at.isoformat(),
                }
            }
        }

        # Publish
        msg_bytes = json.dumps(simulated_payload).encode("utf-8")
        await producer.send_and_wait(event.topic, msg_bytes)

        # Mark as processed
        event.processed = True
        db.commit()


async def fallback_poller():
    """
    Periodically checks the Outbox table for unprocessed events older than 60 seconds.
    If Debezium failed to dispatch them, this poller will manually publish them.
    """
    logger.info("Starting Fallback Poller task...")

    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)

    while True:
        try:
            await producer.start()
            break
        except Exception as e:
            logger.warning(f"Poller failed to start producer, retrying... ({e})")
            await asyncio.sleep(5)

    try:
        while True:
            await asyncio.sleep(30)  # Check every 30 seconds

            db = SessionLocal()
            try:
                await sweep_stale_events(db, producer)
            except Exception as e:
                logger.error(f"Error in Fallback Poller: {e}")
                db.rollback()
            finally:
                db.close()
    finally:
        await producer.stop()
