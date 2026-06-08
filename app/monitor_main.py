"""
Main entry point for the orchestrator/monitor service.
"""

# pylint: disable=missing-function-docstring
import asyncio
import logging
from app.kafka_consumer import consume_monitor_events

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    logger.info("Starting isolated monitoring service...")
    await consume_monitor_events()


if __name__ == "__main__":
    asyncio.run(main())
