import json
import uuid
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    "saga_orchestrator",
    default_args=default_args,
    description="Orchestrates the Saga Outbox pattern",
    schedule_interval=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["saga", "outbox"],
) as dag:

    # Airflow 2.x passes conf context via {{ dag_run.conf.get('correlation_id') }}

    trigger_f = SQLExecuteQueryOperator(
        task_id="trigger_f",
        conn_id="outbox_db",
        sql="""
            INSERT INTO outbox (id, topic, aggregate_type, aggregate_id, type, payload, processed, created_at)
            VALUES (
                '{{ macros.uuid.uuid4() }}',
                'CH1',
                'manual_trigger',
                '{{ dag_run.conf.get("correlation_id", "default") }}',
                'TRIGGER',
                '{"trigger_source": "airflow"}',
                false,
                NOW()
            );
        """,
    )

    trigger_y = SQLExecuteQueryOperator(
        task_id="trigger_y",
        conn_id="outbox_db",
        sql="""
            INSERT INTO outbox (id, topic, aggregate_type, aggregate_id, type, payload, processed, created_at)
            VALUES (
                '{{ macros.uuid.uuid4() }}',
                'CH3',
                'manual_trigger',
                '{{ dag_run.conf.get("correlation_id", "default") }}',
                'TRIGGER',
                '{"trigger_source": "airflow"}',
                false,
                NOW()
            );
        """,
    )

    trigger_z = SQLExecuteQueryOperator(
        task_id="trigger_z",
        conn_id="outbox_db",
        sql="""
            INSERT INTO outbox (id, topic, aggregate_type, aggregate_id, type, payload, processed, created_at)
            VALUES (
                '{{ macros.uuid.uuid4() }}',
                'CH5',
                'manual_trigger',
                '{{ dag_run.conf.get("correlation_id", "default") }}',
                'TRIGGER',
                '{"trigger_source": "airflow"}',
                false,
                NOW()
            );
        """,
    )

    wait_for_f = SqlSensor(
        task_id="wait_for_f",
        conn_id="outbox_db",
        sql="""
            SELECT 1 FROM monitor_events_raw
            WHERE correlation_id = '{{ dag_run.conf.get("correlation_id", "default") }}'
              AND function_name = 'f'
              AND event_type = 'END'
            LIMIT 1;
        """,
        mode="poke",
        poke_interval=2,
        timeout=60,
    )

    wait_for_y = SqlSensor(
        task_id="wait_for_y",
        conn_id="outbox_db",
        sql="""
            SELECT 1 FROM monitor_events_raw
            WHERE correlation_id = '{{ dag_run.conf.get("correlation_id", "default") }}'
              AND function_name = 'y'
              AND event_type = 'END'
            LIMIT 1;
        """,
        mode="poke",
        poke_interval=2,
        timeout=60,
    )

    wait_for_z = SqlSensor(
        task_id="wait_for_z",
        conn_id="outbox_db",
        sql="""
            SELECT 1 FROM monitor_events_raw
            WHERE correlation_id = '{{ dag_run.conf.get("correlation_id", "default") }}'
              AND function_name = 'z'
              AND event_type = 'END'
            LIMIT 1;
        """,
        mode="poke",
        poke_interval=2,
        timeout=60,
    )

    trigger_a = SQLExecuteQueryOperator(
        task_id="trigger_a",
        conn_id="outbox_db",
        sql="""
            INSERT INTO outbox (id, topic, aggregate_type, aggregate_id, type, payload, processed, created_at)
            VALUES (
                '{{ macros.uuid.uuid4() }}',
                'CH7',
                'manual_trigger',
                '{{ dag_run.conf.get("correlation_id", "default") }}',
                'TRIGGER',
                '{"trigger_source": "airflow"}',
                false,
                NOW()
            );
        """,
    )

    trigger_f >> wait_for_f
    trigger_y >> wait_for_y
    trigger_z >> wait_for_z
    [wait_for_f, wait_for_y, wait_for_z] >> trigger_a
