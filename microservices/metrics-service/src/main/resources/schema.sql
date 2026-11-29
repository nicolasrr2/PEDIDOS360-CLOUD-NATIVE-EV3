CREATE TABLE IF NOT EXISTS processed_analytics_events (
    event_id VARCHAR(64) PRIMARY KEY,
    source_event_id VARCHAR(64) NOT NULL UNIQUE,
    solicitud_id BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL,
    request_type VARCHAR(128) NOT NULL,
    solicitud_duration_days BIGINT NOT NULL,
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);
