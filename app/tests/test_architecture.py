"""
Regression tests for the transactional outbox architecture.
"""

# pylint: disable=missing-module-docstring,missing-class-docstring,missing-function-docstring
# pylint: disable=redefined-outer-name,unused-argument,import-outside-toplevel
# pylint: disable=unused-import,invalid-name,too-few-public-methods,line-too-long
# pylint: disable=wrong-import-order,broad-exception-caught,protected-access

import pytest
import json
import uuid
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from fastapi.testclient import TestClient

from app.database import Base, Outbox, MonitorEventsRaw, DependencyRequirement
from app.decorators import KAFKA_HANDLERS, DEPENDENCY_REGISTRY, sync_dependencies
from app.orchestrator import process_monitor_event

# Use StaticPool to ensure all SessionLocal calls share the same in-memory DB across threads/connections
engine = create_engine("sqlite:///:memory:", connect_args={"check_same_thread": False}, poolclass=StaticPool)
TestingSessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


@pytest.fixture(scope="function")
def db_session():
    Base.metadata.create_all(bind=engine)
    db = TestingSessionLocal()
    yield db
    db.close()
    Base.metadata.drop_all(bind=engine)


@pytest.fixture(autouse=True)
def mock_session_local(monkeypatch):
    monkeypatch.setattr("app.decorators.SessionLocal", TestingSessionLocal)
    monkeypatch.setattr("app.main.SessionLocal", TestingSessionLocal)
    monkeypatch.setattr("app.kafka_consumer.SessionLocal", TestingSessionLocal)


@pytest.fixture(autouse=True)
def mock_main_services(monkeypatch):
    # Prevent the FastAPI app from starting real Debezium REST calls or the actual background Kafka consumer loop
    monkeypatch.setattr("app.main.configure_debezium", lambda: None)

    async def dummy_consumer():
        pass

    monkeypatch.setattr("app.main.consume_app_messages", dummy_consumer)
    monkeypatch.setattr("app.main.fallback_poller", dummy_consumer)


@pytest.fixture
def client(db_session):
    # db_session fixture guarantees the DB is initialized before the client starts
    from app.main import app

    with TestClient(app) as c:
        yield c


@pytest.mark.asyncio
async def test_decorators(db_session):
    import app.functions

    correlation_id = str(uuid.uuid4())

    func_f = KAFKA_HANDLERS["CH1"][0]
    result = await func_f(payload={}, correlation_id=correlation_id, db_session=db_session)
    assert result == {"result": "f_done"}

    raw_events = db_session.query(MonitorEventsRaw).filter_by(correlation_id=correlation_id).all()
    assert len(raw_events) == 2

    start_event = next(e for e in raw_events if e.event_type == "START")
    end_event = next(e for e in raw_events if e.event_type == "END")

    assert start_event.function_name == "f"
    assert end_event.function_name == "f"


def test_orchestrator(db_session):
    import app.functions

    sync_dependencies()

    correlation_id = str(uuid.uuid4())

    def send_monitor_event(function_name, event_type):
        db_session.add(
            MonitorEventsRaw(
                correlation_id=correlation_id, function_name=function_name, event_type=event_type
            )
        )
        db_session.commit()

        payload = {
            "payload": {
                "after": {
                    "correlation_id": correlation_id,
                    "event_type": event_type,
                    "function_name": function_name,
                }
            }
        }
        process_monitor_event(json.dumps(payload), db_session)

    send_monitor_event("f", "END")
    triggers = db_session.query(Outbox).filter_by(type="TRIGGER").all()
    assert len(triggers) == 0

    send_monitor_event("y", "END")
    assert len(db_session.query(Outbox).filter_by(type="TRIGGER").all()) == 0

    send_monitor_event("z", "END")

    triggers = db_session.query(Outbox).filter_by(type="TRIGGER").all()
    assert len(triggers) == 1
    assert triggers[0].topic == "CH7"
    assert "Dependencies" in triggers[0].payload["reason"]


def test_api_individual_triggers(client, db_session):
    response = client.post("/api/sagas")
    assert response.status_code == 200

    data = response.json()
    assert "correlation_id" in data
    correlation_id = data["correlation_id"]

    start_events = db_session.query(Outbox).filter_by(type="SAGA_START").all()
    assert len(start_events) == 1

    # Trigger individually
    client.post(f"/api/sagas/{correlation_id}/trigger/f")
    client.post(f"/api/sagas/{correlation_id}/trigger/y")
    client.post(f"/api/sagas/{correlation_id}/trigger/z")

    # Verify outbox trigger entries were generated for the starting functions
    triggers = db_session.query(Outbox).filter_by(type="TRIGGER").all()
    assert len(triggers) == 3
    topics = {t.topic for t in triggers}
    assert topics == {"CH1", "CH3", "CH5"}


# --- Mocking Kafka Consumers ---


class MockKafkaMessage:
    def __init__(self, topic, value_dict):
        self.topic = topic
        self.value = json.dumps(value_dict).encode("utf-8")
        self.key = None


def create_mock_consumer(messages):
    class MockConsumer:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs
            self.messages = messages

        async def start(self):
            pass

        async def stop(self):
            pass

        async def __aiter__(self):
            for msg in self.messages:
                yield msg

    return MockConsumer


@pytest.mark.asyncio
async def test_app_consumer(monkeypatch, db_session):
    import app.functions
    from app.kafka_consumer import consume_app_messages

    correlation_id = str(uuid.uuid4())
    msg = MockKafkaMessage("CH1", {"payload": {"after": {"aggregate_id": correlation_id, "payload": {}}}})

    mock_consumer_class = create_mock_consumer([msg])
    monkeypatch.setattr("app.kafka_consumer.AIOKafkaConsumer", mock_consumer_class)

    # Running consumer loops through mocked messages once, then exits successfully.
    await consume_app_messages()

    # Processing CH1 should have invoked function 'f', producing START and END monitor events.
    raw_events = db_session.query(MonitorEventsRaw).filter_by(correlation_id=correlation_id).all()
    assert len(raw_events) == 2
    assert any(e.event_type == "START" and e.function_name == "f" for e in raw_events)


@pytest.mark.asyncio
async def test_monitor_consumer(monkeypatch, db_session):
    import app.functions
    from app.kafka_consumer import consume_monitor_events

    sync_dependencies()

    correlation_id = str(uuid.uuid4())

    # Prepopulate the database with the completed dependencies
    db_session.add(MonitorEventsRaw(correlation_id=correlation_id, function_name="f", event_type="END"))
    db_session.add(MonitorEventsRaw(correlation_id=correlation_id, function_name="y", event_type="END"))
    db_session.add(MonitorEventsRaw(correlation_id=correlation_id, function_name="z", event_type="END"))
    db_session.commit()

    # Simulate the CDC arrival of the final END event for 'z'
    msg = MockKafkaMessage(
        "dbserver1.public.monitor_events_raw",
        {"payload": {"after": {"correlation_id": correlation_id, "event_type": "END", "function_name": "z"}}},
    )

    mock_consumer_class = create_mock_consumer([msg])
    monkeypatch.setattr("app.kafka_consumer.AIOKafkaConsumer", mock_consumer_class)

    await consume_monitor_events()

    # The monitor service should have written an Outbox trigger event for 'a' on topic CH7
    triggers = db_session.query(Outbox).filter_by(type="TRIGGER").all()
    assert len(triggers) == 1
    assert triggers[0].topic == "CH7"
    assert "Dependencies" in triggers[0].payload["reason"]


def test_orchestrator_compensation(db_session):
    correlation_id = str(uuid.uuid4())

    # Simulate 'y' and 'z' succeeding
    db_session.add(MonitorEventsRaw(correlation_id=correlation_id, function_name="y", event_type="END"))
    db_session.add(MonitorEventsRaw(correlation_id=correlation_id, function_name="z", event_type="END"))
    db_session.commit()

    # Simulate 'f' failing
    payload = {
        "payload": {"after": {"correlation_id": correlation_id, "event_type": "FAIL", "function_name": "f"}}
    }
    process_monitor_event(json.dumps(payload), db_session)

    # We should see compensation triggers for 'y' and 'z' but NOT 'f'
    compensations = db_session.query(Outbox).filter_by(type="COMPENSATION").all()
    assert len(compensations) == 2
    topics = {c.topic for c in compensations}
    assert topics == {"CH_COMPENSATE_Y", "CH_COMPENSATE_Z"}


@pytest.mark.asyncio
async def test_fallback_poller(db_session):
    from app.poller import sweep_stale_events
    from datetime import datetime, timedelta, timezone

    # Create an old event that wasn't processed
    old_event = Outbox(
        topic="CH_TEST",
        aggregate_type="test",
        aggregate_id="123",
        type="TRIGGER",
        payload={"data": "test"},
        processed=False,
        created_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )

    # Create a new event that wasn't processed (should be ignored by poller)
    new_event = Outbox(
        topic="CH_TEST_2",
        aggregate_type="test",
        aggregate_id="456",
        type="TRIGGER",
        payload={"data": "test2"},
        processed=False,
        created_at=datetime.now(timezone.utc),
    )

    db_session.add_all([old_event, new_event])
    db_session.commit()

    class MockProducer:
        def __init__(self):
            self.sent_messages = []

        async def send_and_wait(self, topic, msg):
            self.sent_messages.append((topic, msg))

    producer = MockProducer()
    await sweep_stale_events(db_session, producer)

    # Verify the old event was sent and marked processed
    assert len(producer.sent_messages) == 1
    assert producer.sent_messages[0][0] == "CH_TEST"

    db_session.refresh(old_event)
    db_session.refresh(new_event)

    assert old_event.processed is True
    assert new_event.processed is False


@pytest.mark.asyncio
async def test_dlq_consumer(monkeypatch, db_session):
    from app.kafka_consumer import consume_app_messages
    from app.database import DeadLetterQueue

    # Send a message with a malformed payload that will raise an exception during JSON decode of the inner payload
    msg = MockKafkaMessage("CH1", {"payload": {"after": {"id": "123", "payload": "this-is-not-json"}}})

    mock_consumer_class = create_mock_consumer([msg])
    monkeypatch.setattr("app.kafka_consumer.AIOKafkaConsumer", mock_consumer_class)

    await consume_app_messages()

    # Verify the message was written to the DLQ table
    dlq_entries = db_session.query(DeadLetterQueue).all()
    assert len(dlq_entries) == 1
    assert dlq_entries[0].topic == "CH1"
    assert "this-is-not-json" in dlq_entries[0].raw_payload
    assert dlq_entries[0].resolved is False
