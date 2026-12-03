CREATE TABLE IF NOT EXISTS anomalies (
    id            SERIAL PRIMARY KEY,
    event_time    TIMESTAMP,
    device_id     VARCHAR(50),
    power_w       DOUBLE PRECISION,
    baseline_mean DOUBLE PRECISION,
    baseline_std  DOUBLE PRECISION,
    z_score       DOUBLE PRECISION,
    severity      VARCHAR(10),
    detected_at   TIMESTAMP DEFAULT NOW()
);
