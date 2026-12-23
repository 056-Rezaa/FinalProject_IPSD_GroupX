-- ============================================================================
-- Final Project IPSD: Time-Windowed Cloud Data Platform (USGS Earthquakes)
-- File: sql/schema.sql
-- Role Attribution: Role 2 (Spark & Warehouse Engineer — L200240053 Ahmad Jordan Firdausi)
-- Target Database: Supabase PostgreSQL (connected via IPv4 Session Pooler)
-- ============================================================================

-- 1. CLEAN FACT TABLE (Event-Level, Idempotent Primary Key = id)
-- Menyimpan seluruh record gempa yang lolos PySpark Data Quality Gate
-- beserta kolom hasil feature engineering (severity, temporal UTC, geografis).
CREATE TABLE IF NOT EXISTS public.earthquakes_clean (
    id                  TEXT PRIMARY KEY,
    magnitude           DOUBLE PRECISION NOT NULL CHECK (magnitude >= 0),
    magnitude_category  VARCHAR(20) NOT NULL,
    place               TEXT NOT NULL,
    region_raw          TEXT,
    country_region      VARCHAR(120) NOT NULL,
    event_time          TIMESTAMPTZ NOT NULL,
    updated_time        TIMESTAMPTZ,
    event_date_utc      DATE NOT NULL,
    event_hour_utc      SMALLINT NOT NULL CHECK (event_hour_utc BETWEEN 0 AND 23),
    event_day_of_week   VARCHAR(15) NOT NULL,
    event_day_num       SMALLINT NOT NULL CHECK (event_day_num BETWEEN 1 AND 7),
    longitude           DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    latitude            DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    depth_km            DOUBLE PRECISION NOT NULL CHECK (depth_km >= 0),
    depth_category      VARCHAR(20) NOT NULL,
    magnitude_type      VARCHAR(20),
    alert               VARCHAR(20) NOT NULL DEFAULT 'none',
    tsunami             SMALLINT NOT NULL DEFAULT 0 CHECK (tsunami IN (0, 1)),
    significance        INTEGER NOT NULL DEFAULT 0,
    event_type          VARCHAR(50) NOT NULL DEFAULT 'earthquake',
    status              VARCHAR(30),
    felt                INTEGER,
    cdi                 DOUBLE PRECISION,
    mmi                 DOUBLE PRECISION,
    rms                 DOUBLE PRECISION,
    url                 TEXT,
    ingested_run_id     VARCHAR(64) NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes untuk mempercepat query analitik & multi-filter di Streamlit Cloud
CREATE INDEX IF NOT EXISTS idx_eq_clean_event_time      ON public.earthquakes_clean (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_eq_clean_event_date      ON public.earthquakes_clean (event_date_utc);
CREATE INDEX IF NOT EXISTS idx_eq_clean_country_region  ON public.earthquakes_clean (country_region);
CREATE INDEX IF NOT EXISTS idx_eq_clean_mag_cat         ON public.earthquakes_clean (magnitude_category);
CREATE INDEX IF NOT EXISTS idx_eq_clean_depth_cat       ON public.earthquakes_clean (depth_category);
CREATE INDEX IF NOT EXISTS idx_eq_clean_risk            ON public.earthquakes_clean (tsunami, alert, event_type);
CREATE INDEX IF NOT EXISTS idx_eq_clean_time_mag        ON public.earthquakes_clean (event_time DESC, magnitude);

-- 2. DATA QUALITY QUARANTINE TABLE
-- Menyimpan record yang ditolak oleh PySpark Quality Gate beserta alasan spesifik.
CREATE TABLE IF NOT EXISTS public.earthquakes_quarantine (
    quarantine_id       BIGSERIAL PRIMARY KEY,
    run_id              VARCHAR(64) NOT NULL,
    raw_id              TEXT,
    magnitude           DOUBLE PRECISION,
    place               TEXT,
    event_time          TIMESTAMPTZ,
    longitude           DOUBLE PRECISION,
    latitude            DOUBLE PRECISION,
    depth_km            DOUBLE PRECISION,
    event_type          VARCHAR(50),
    rejection_reason    TEXT NOT NULL,
    quarantined_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_eq_quarantine_run_id     ON public.earthquakes_quarantine (run_id);
CREATE INDEX IF NOT EXISTS idx_eq_quarantine_reason     ON public.earthquakes_quarantine (rejection_reason);

-- 3. SUMMARY TABLE: MAGNITUDE CATEGORY
CREATE TABLE IF NOT EXISTS public.earthquakes_summary_magnitude (
    magnitude_category  VARCHAR(20) PRIMARY KEY,
    total_events        INTEGER NOT NULL,
    average_magnitude   DOUBLE PRECISION,
    maximum_magnitude   DOUBLE PRECISION,
    average_depth_km    DOUBLE PRECISION,
    tsunami_events      INTEGER NOT NULL DEFAULT 0,
    average_significance DOUBLE PRECISION,
    generated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. SUMMARY TABLE: DEPTH CATEGORY
CREATE TABLE IF NOT EXISTS public.earthquakes_summary_depth (
    depth_category      VARCHAR(20) PRIMARY KEY,
    total_events        INTEGER NOT NULL,
    average_magnitude   DOUBLE PRECISION,
    maximum_magnitude   DOUBLE PRECISION,
    average_depth_km    DOUBLE PRECISION,
    tsunami_events      INTEGER NOT NULL DEFAULT 0,
    average_significance DOUBLE PRECISION,
    generated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. SUMMARY TABLE: DAILY UTC TREND
CREATE TABLE IF NOT EXISTS public.earthquakes_summary_daily (
    event_date_utc      DATE PRIMARY KEY,
    total_events        INTEGER NOT NULL,
    average_magnitude   DOUBLE PRECISION,
    maximum_magnitude   DOUBLE PRECISION,
    average_depth_km    DOUBLE PRECISION,
    shallow_events      INTEGER NOT NULL DEFAULT 0,
    tsunami_events      INTEGER NOT NULL DEFAULT 0,
    generated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 6. SUMMARY TABLE: HOURLY UTC PATTERN (00 - 23 UTC)
CREATE TABLE IF NOT EXISTS public.earthquakes_summary_hourly (
    event_hour_utc      SMALLINT PRIMARY KEY CHECK (event_hour_utc BETWEEN 0 AND 23),
    total_events        INTEGER NOT NULL,
    average_magnitude   DOUBLE PRECISION,
    maximum_magnitude   DOUBLE PRECISION,
    average_depth_km    DOUBLE PRECISION,
    generated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 7. SUMMARY TABLE: GEOGRAPHIC (COUNTRY / REGION)
CREATE TABLE IF NOT EXISTS public.earthquakes_summary_region (
    country_region      VARCHAR(120) PRIMARY KEY,
    total_events        INTEGER NOT NULL,
    average_magnitude   DOUBLE PRECISION,
    maximum_magnitude   DOUBLE PRECISION,
    average_depth_km    DOUBLE PRECISION,
    shallow_events      INTEGER NOT NULL DEFAULT 0,
    tsunami_events      INTEGER NOT NULL DEFAULT 0,
    average_significance DOUBLE PRECISION,
    generated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 8. PERSISTENT PIPELINE RUN-AUDIT TABLE
-- Mencatat metadata setiap eksekusi pipeline secara persisten (append-only).
CREATE TABLE IF NOT EXISTS public.pipeline_run_audit (
    run_id                  VARCHAR(64) PRIMARY KEY,
    window_start_utc        TIMESTAMPTZ NOT NULL,
    window_end_utc          TIMESTAMPTZ NOT NULL,
    raw_count               INTEGER NOT NULL DEFAULT 0,
    clean_count             INTEGER NOT NULL DEFAULT 0,
    rejected_count          INTEGER NOT NULL DEFAULT 0,
    duplicate_count         INTEGER NOT NULL DEFAULT 0,
    execution_duration_sec  DOUBLE PRECISION NOT NULL DEFAULT 0,
    status                  VARCHAR(20) NOT NULL CHECK (status IN ('SUCCESS', 'FAILED', 'PARTIAL')),
    rejection_breakdown     TEXT,
    notes                   TEXT,
    executed_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_audit_executed  ON public.pipeline_run_audit (executed_at DESC);
