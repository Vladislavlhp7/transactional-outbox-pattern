"""
Decorators for Outbox pattern monitoring and dependencies.
"""

# pylint: disable=protected-access,unused-argument
import functools
from typing import List, Callable

from app.database import Outbox, MonitorEventsRaw, DependencyRequirement, SessionLocal

# Registry to hold functions mapped to topics
KAFKA_HANDLERS = {}
DEPENDENCY_REGISTRY = []


def kafka(in_channels: List[str], out_channels: List[str] = None):
    """
    Registers a function to consume from `in_channels`.
    Optionally specifies `out_channels` for the result.
    """

    def decorator(func: Callable):
        for channel in in_channels:
            if channel not in KAFKA_HANDLERS:
                KAFKA_HANDLERS[channel] = []
            KAFKA_HANDLERS[channel].append(func)

        func._in_channels = in_channels
        func._out_channels = out_channels or []
        return func

    return decorator


def monitor():
    """
    Wraps the function to insert START and END/FAIL events into monitor_events_raw.
    """

    def decorator(func: Callable):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            correlation_id = kwargs.get("correlation_id")
            db_session = kwargs.get("db_session")

            if not correlation_id or not db_session:
                return await func(*args, **kwargs)

            function_name = func.__name__

            start_event = MonitorEventsRaw(
                correlation_id=correlation_id, function_name=function_name, event_type="START"
            )
            db_session.add(start_event)

            try:
                result = await func(*args, **kwargs)

                end_event = MonitorEventsRaw(
                    correlation_id=correlation_id, function_name=function_name, event_type="END"
                )
                db_session.add(end_event)

                out_channels = getattr(func, "_out_channels", [])
                for out_topic in out_channels:
                    out_event = Outbox(
                        topic=out_topic,
                        aggregate_type="function_result",
                        aggregate_id=correlation_id,
                        type="RESULT",
                        payload={"function": function_name, "result": result},
                    )
                    db_session.add(out_event)

                db_session.commit()
                return result
            except Exception as e:
                db_session.rollback()
                fail_event = MonitorEventsRaw(
                    correlation_id=correlation_id, function_name=function_name, event_type="FAIL"
                )
                db_session.add(fail_event)
                db_session.commit()
                raise e

        return wrapper

    return decorator


def depend(required: List[str]):
    """
    Adds dependency metadata to the function.
    """

    def decorator(func: Callable):
        DEPENDENCY_REGISTRY.append(
            {"dependent_function": func.__name__, "required_functions": required, "func_ref": func}
        )
        return func

    return decorator


def sync_dependencies():
    """Called on startup to sync DEPENDENCY_REGISTRY to the database."""
    db = SessionLocal()
    try:
        for dep in DEPENDENCY_REGISTRY:
            dependent_fn = dep["dependent_function"]
            db.query(DependencyRequirement).filter_by(dependent_function=dependent_fn).delete()

            func = dep["func_ref"]
            in_channels = getattr(func, "_in_channels", [])
            trigger_topic = in_channels[0] if in_channels else "UNKNOWN"

            for req_fn in dep["required_functions"]:
                req = DependencyRequirement(
                    dependent_function=dependent_fn, required_function=req_fn, trigger_topic=trigger_topic
                )
                db.add(req)
        db.commit()
    finally:
        db.close()
