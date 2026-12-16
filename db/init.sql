CREATE TABLE IF NOT EXISTS request_events (
    id BIGSERIAL PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    request_id TEXT,
    method TEXT,
    url TEXT,
    status_code INTEGER,
    latency_ms DOUBLE PRECISION,
    client_ip TEXT,
    source TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_request_events_event_time ON request_events(event_time DESC);

CREATE TABLE IF NOT EXISTS window_metrics (
    id BIGSERIAL PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    requests BIGINT NOT NULL,
    errors_5xx BIGINT NOT NULL,
    errors_4xx BIGINT NOT NULL,
    error_rate_pct DOUBLE PRECISION NOT NULL,
    avg_latency_ms DOUBLE PRECISION,
    p95_latency_ms DOUBLE PRECISION,
    requests_per_sec DOUBLE PRECISION NOT NULL,
    UNIQUE(window_start, window_end)
);

CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    alert_type TEXT NOT NULL,
    severity TEXT NOT NULL,
    description TEXT NOT NULL,
    metric_value DOUBLE PRECISION,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(window_start, alert_type)
);
