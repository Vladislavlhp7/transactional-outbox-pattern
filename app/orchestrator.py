"""
Orchestrator logic for managing the Outbox pattern.
"""

# pylint: disable=line-too-long,too-many-locals,broad-exception-caught
import json
import logging
from sqlalchemy.orm import Session

from app.database import Outbox, MonitorEventsRaw, DependencyRequirement

logger = logging.getLogger(__name__)


def process_monitor_event(payload_str: str, db: Session):
    """
    Called when a message arrives on 'dbserver1.public.monitor_events_raw' topic.
    """
    try:
        data = json.loads(payload_str)
        if isinstance(data, str):
            data = json.loads(data)

        after = data.get("payload", {}).get("after")
        if not after:
            after = data.get("after")

        if not after:
            return

        event_type = after.get("event_type")
        correlation_id = after.get("correlation_id")
        function_name = after.get("function_name")

        if not function_name or not correlation_id or not event_type:
            return

        logger.info(
            "Orchestrator processing CDC event: %s %s for %s", function_name, event_type, correlation_id
        )

        if event_type == "END":
            dependent_configs = (
                db.query(DependencyRequirement).filter_by(required_function=function_name).all()
            )

            for config in dependent_configs:
                dependent_fn = config.dependent_function
                trigger_topic = config.trigger_topic

                completed_subq = db.query(MonitorEventsRaw.function_name).filter(
                    MonitorEventsRaw.correlation_id == correlation_id, MonitorEventsRaw.event_type == "END"
                )

                missing_deps = (
                    db.query(DependencyRequirement.required_function)
                    .filter_by(dependent_function=dependent_fn)
                    .except_(completed_subq)
                    .all()
                )

                if not missing_deps:
                    already_triggered = (
                        db.query(Outbox)
                        .filter(
                            Outbox.topic == trigger_topic,
                            Outbox.aggregate_id == correlation_id,
                            Outbox.type == "TRIGGER",
                        )
                        .first()
                    )

                    if not already_triggered:
                        logger.info(
                            "All dependencies met for %s. Triggering %s.", dependent_fn, trigger_topic
                        )
                        trigger_event = Outbox(
                            topic=trigger_topic,
                            aggregate_type="trigger_event",
                            aggregate_id=correlation_id,
                            type="TRIGGER",
                            payload={"reason": f"Dependencies for {dependent_fn} met"},
                        )
                        db.add(trigger_event)

        elif event_type == "FAIL":
            # 1. Find all completed functions for this saga
            completed_functions = (
                db.query(MonitorEventsRaw.function_name)
                .filter(
                    MonitorEventsRaw.correlation_id == correlation_id, MonitorEventsRaw.event_type == "END"
                )
                .distinct()
                .all()
            )

            # 2. Dispatch a compensation event for each completed function
            for (comp_fn,) in completed_functions:
                comp_topic = f"CH_COMPENSATE_{comp_fn.upper()}"

                already_compensated = (
                    db.query(Outbox)
                    .filter(
                        Outbox.topic == comp_topic,
                        Outbox.aggregate_id == correlation_id,
                        Outbox.type == "COMPENSATION",
                    )
                    .first()
                )

                if not already_compensated:
                    logger.warning(
                        "Saga Failed (caused by %s). Triggering compensation for %s on %s.",
                        function_name,
                        comp_fn,
                        comp_topic,
                    )
                    comp_event = Outbox(
                        topic=comp_topic,
                        aggregate_type="compensation_event",
                        aggregate_id=correlation_id,
                        type="COMPENSATION",
                        payload={"reason": f"Saga failed due to {function_name}"},
                    )
                    db.add(comp_event)

        db.commit()
    except Exception as e:
        db.rollback()
        logger.error("Orchestrator error: %s", e)
