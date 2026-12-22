-- This table will store cleaned events after Spark processes Kafka messages.
CREATE TABLE IF NOT EXISTS analytics_events (
    id BIGSERIAL PRIMARY KEY,
    source_event_id INTEGER NOT NULL,
    user_id INTEGER,
    total NUMERIC(12, 2) NOT NULL CHECK (total >= 0),
    discounted_total NUMERIC(12, 2) CHECK (discounted_total >= 0),
    total_products INTEGER CHECK (total_products >= 0),
    total_quantity INTEGER CHECK (total_quantity >= 0),
    processed_timestamp TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_analytics_events_processed_timestamp
    ON analytics_events (processed_timestamp DESC);