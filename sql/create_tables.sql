CREATE TABLE IF NOT EXISTS marsh_measurements_raw (
    datetime_utc TEXT NOT NULL,
    site TEXT NOT NULL,
    lat TEXT NOT NULL,
    lon TEXT NOT NULL,
    depth TEXT,
    salinity TEXT,
    temperature TEXT,
    doconc TEXT,
    dosat TEXT,
    ph TEXT,
    chla TEXT,
    turbidity TEXT,
    tair TEXT,
    rhumid TEXT,
    patm TEXT,
    wspd TEXT,
    source_file TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (datetime_utc, site)
);

CREATE TABLE IF NOT EXISTS marsh_measurements (
    datetime_utc TIMESTAMPTZ NOT NULL,
    site TEXT NOT NULL,
    lat NUMERIC NOT NULL,
    lon NUMERIC NOT NULL,
    depth NUMERIC,
    salinity NUMERIC,
    temperature NUMERIC,
    doconc NUMERIC,
    dosat NUMERIC,
    ph NUMERIC,
    chla NUMERIC,
    turbidity NUMERIC,
    tair NUMERIC,
    rhumid NUMERIC,
    patm NUMERIC,
    wspd NUMERIC,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (datetime_utc, site)
);

CREATE TABLE IF NOT EXISTS marsh_daily_counts (
    day_utc DATE NOT NULL,
    site TEXT NOT NULL,
    observation_count BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (day_utc, site)
);

CREATE TABLE IF NOT EXISTS pipeline_state (
    pipeline_name TEXT PRIMARY KEY,
    watermark TIMESTAMPTZ NOT NULL,
    state JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY,
    dag_id TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    status TEXT NOT NULL,
    rows_processed BIGINT NOT NULL DEFAULT 0
);
