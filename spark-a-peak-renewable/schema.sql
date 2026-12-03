-- Tables written by Spark A (member 4). Safe to run more than once.

CREATE TABLE IF NOT EXISTS peak_usage (
    site_id              TEXT        NOT NULL,
    window_start         TIMESTAMP   NOT NULL,
    window_end           TIMESTAMP   NOT NULL,
    consumption_kwh      DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (site_id, window_start)
);

CREATE TABLE IF NOT EXISTS renewable_vs_consumption (
    site_id              TEXT        NOT NULL,
    window_start         TIMESTAMP   NOT NULL,
    window_end           TIMESTAMP   NOT NULL,
    consumption_kwh      DOUBLE PRECISION NOT NULL,
    renewable_kwh        DOUBLE PRECISION NOT NULL,
    renewable_pct        DOUBLE PRECISION,          -- renewable / consumption * 100
    net_grid_kwh         DOUBLE PRECISION NOT NULL, -- consumption - renewable (negative = surplus)
    PRIMARY KEY (site_id, window_start)
);

-- Busiest hours first (rank 1 = peak hour). Handy for the dashboard.
CREATE OR REPLACE VIEW peak_hours_ranked AS
SELECT site_id, window_start, window_end, consumption_kwh,
       RANK() OVER (PARTITION BY site_id ORDER BY consumption_kwh DESC) AS peak_rank
FROM peak_usage;
