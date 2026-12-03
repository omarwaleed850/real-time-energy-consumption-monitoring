-- Tables written by Spark B (Devices + Voltage). Run once on energy_db.
-- docker exec -i postgres psql -U energy -d energy_db < schema_spark_b.sql

CREATE TABLE IF NOT EXISTS device_consumption (
    window_start     TIMESTAMPTZ NOT NULL,
    window_end       TIMESTAMPTZ NOT NULL,
    device_id        TEXT        NOT NULL,
    device_type      TEXT,
    total_energy_wh  DOUBLE PRECISION,
    avg_power_w      DOUBLE PRECISION,
    max_power_w      DOUBLE PRECISION,
    event_count      INTEGER,
    updated_at       TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, device_id)
);

-- Share of each device in the total consumption of the same window (for the dashboard pie chart)
CREATE OR REPLACE VIEW device_share AS
SELECT window_start, window_end, device_id, device_type, total_energy_wh,
       ROUND((100.0 * total_energy_wh / NULLIF(SUM(total_energy_wh) OVER (PARTITION BY window_start), 0))::numeric, 2) AS share_pct
FROM device_consumption;

CREATE TABLE IF NOT EXISTS voltage_stats (
    window_start  TIMESTAMPTZ NOT NULL,
    window_end    TIMESTAMPTZ NOT NULL,
    device_id     TEXT        NOT NULL,
    avg_voltage_v DOUBLE PRECISION,
    min_voltage_v DOUBLE PRECISION,
    max_voltage_v DOUBLE PRECISION,
    readings      INTEGER,
    violations    INTEGER,
    updated_at    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, device_id)
);

CREATE TABLE IF NOT EXISTS voltage_alerts (
    event_id    TEXT PRIMARY KEY,
    event_time  TIMESTAMPTZ,
    device_id   TEXT,
    device_type TEXT,
    voltage_v   DOUBLE PRECISION,
    status      TEXT,            -- LOW | HIGH | INVALID
    min_allowed DOUBLE PRECISION,
    max_allowed DOUBLE PRECISION,
    row_number  INTEGER,
    created_at  TIMESTAMPTZ DEFAULT now()
);
