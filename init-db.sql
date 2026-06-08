CREATE TABLE outbox (
    id UUID PRIMARY KEY,
    topic VARCHAR(255) NOT NULL,
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id VARCHAR(255) NOT NULL,
    type VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE monitor_events_raw (
    id UUID PRIMARY KEY,
    correlation_id VARCHAR(255) NOT NULL,
    function_name VARCHAR(255) NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE dependency_requirements (
    dependent_function VARCHAR(255) NOT NULL,
    required_function VARCHAR(255) NOT NULL,
    trigger_topic VARCHAR(255) NOT NULL,
    PRIMARY KEY(dependent_function, required_function)
);

CREATE INDEX idx_monitor_events_correlation ON monitor_events_raw(correlation_id, event_type, function_name);
CREATE INDEX idx_dependency_req_function ON dependency_requirements(required_function);

CREATE TABLE dead_letter_queue (
    id UUID PRIMARY KEY,
    topic VARCHAR(255) NOT NULL,
    raw_payload TEXT NOT NULL,
    error_reason TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    resolved BOOLEAN DEFAULT FALSE
);
