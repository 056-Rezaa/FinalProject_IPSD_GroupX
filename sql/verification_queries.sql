-- ============================================================================
-- Final Project IPSD: Verification & QA SQL Queries
-- File: sql/verification_queries.sql
-- Role Attribution: Role 2 (L200240053 Ahmad Jordan Firdausi) & Role 4 (QA Kolaboratif)
-- Jalankan query berikut di Supabase SQL Editor untuk bukti screenshot laporan
-- (Bagian 5.1.5: Bukti Verifikasi Supabase).
-- ============================================================================

-- 1. VERIFIKASI JUMLAH BARIS SELURUH TABEL WAREHOUSE
SELECT 'earthquakes_clean'              AS table_name, COUNT(*) AS row_count FROM public.earthquakes_clean
UNION ALL
SELECT 'earthquakes_quarantine'         AS table_name, COUNT(*) AS row_count FROM public.earthquakes_quarantine
UNION ALL
SELECT 'earthquakes_summary_magnitude'  AS table_name, COUNT(*) AS row_count FROM public.earthquakes_summary_magnitude
UNION ALL
SELECT 'earthquakes_summary_depth'      AS table_name, COUNT(*) AS row_count FROM public.earthquakes_summary_depth
UNION ALL
SELECT 'earthquakes_summary_daily'      AS table_name, COUNT(*) AS row_count FROM public.earthquakes_summary_daily
UNION ALL
SELECT 'earthquakes_summary_hourly'     AS table_name, COUNT(*) AS row_count FROM public.earthquakes_summary_hourly
UNION ALL
SELECT 'earthquakes_summary_region'     AS table_name, COUNT(*) AS row_count FROM public.earthquakes_summary_region
UNION ALL
SELECT 'pipeline_run_audit'             AS table_name, COUNT(*) AS row_count FROM public.pipeline_run_audit;

-- 2. VERIFIKASI IDEMPOTENCY: NOL PRIMARY KEY DUPLIKAT SETELAH RE-RUN
SELECT
    COUNT(*)                        AS total_rows,
    COUNT(DISTINCT id)              AS unique_ids,
    COUNT(*) - COUNT(DISTINCT id)   AS duplicate_ids
FROM public.earthquakes_clean;

-- Cek explicit GROUP BY HAVING > 1 (harus mengembalikan 0 baris)
SELECT id, COUNT(*) AS occurrences
FROM public.earthquakes_clean
GROUP BY id
HAVING COUNT(*) > 1;

-- 3. VERIFIKASI INTEGRITAS BATAS TIME WINDOW UTC (Eksplorasi 3.1)
SELECT
    MIN(event_time AT TIME ZONE 'UTC') AS min_event_time_utc,
    MAX(event_time AT TIME ZONE 'UTC') AS max_event_time_utc,
    COUNT(*)                           AS total_clean_events
FROM public.earthquakes_clean;

-- 4. VERIFIKASI DATA QUALITY & BREAKDOWN QUARANTINE (Eksplorasi 3.2)
SELECT
    rejection_reason,
    COUNT(*) AS rejected_count
FROM public.earthquakes_quarantine
GROUP BY rejection_reason
ORDER BY rejected_count DESC;

-- 5. VERIFIKASI INSIGHT DOMAIN LINTAS DIMENSI: KEDALAMAN vs TSUNAMI & SIGNIFICANCE (Eksplorasi 3.3)
SELECT
    depth_category,
    COUNT(*)                                        AS total_events,
    ROUND(AVG(magnitude)::numeric, 2)               AS avg_magnitude,
    ROUND(MAX(magnitude)::numeric, 2)               AS max_magnitude,
    ROUND(AVG(significance)::numeric, 2)            AS avg_significance,
    MAX(significance)                               AS max_significance,
    SUM(tsunami)                                    AS tsunami_alerts,
    COUNT(*) FILTER (WHERE alert <> 'none')         AS pager_alert_events
FROM public.earthquakes_clean
GROUP BY depth_category
ORDER BY total_events DESC;

-- 6. TOP 10 NEGARA / WILAYAH PALING TERDAMPAK
SELECT
    country_region,
    total_events,
    average_magnitude,
    maximum_magnitude,
    shallow_events,
    tsunami_events,
    average_significance
FROM public.earthquakes_summary_region
ORDER BY total_events DESC
LIMIT 10;

-- 7. RIWAYAT EKSEKUSI PIPELINE (RUN-AUDIT TRAIL)
SELECT
    run_id,
    window_start_utc,
    window_end_utc,
    raw_count,
    clean_count,
    rejected_count,
    duplicate_count,
    ROUND(execution_duration_sec::numeric, 2) AS duration_sec,
    status,
    executed_at
FROM public.pipeline_run_audit
ORDER BY executed_at DESC;
