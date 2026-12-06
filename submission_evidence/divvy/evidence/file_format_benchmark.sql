-- source_data is bound to CSV or Parquet by the benchmark script.

WITH parsed AS (
    SELECT
        TRY_CAST(started_at AS TIMESTAMP) AS started,
        TRY_CAST(ended_at AS TIMESTAMP) AS ended
    FROM source_data
),
valid AS (
    SELECT
        CAST(started AS DATE) AS day,
        date_diff('microsecond', started, ended) AS duration_us
    FROM parsed
    WHERE started >= TIMESTAMP '2025-12-01'
      AND started < TIMESTAMP '2026-01-01'
      AND ended > started
)
SELECT
    day,
    COUNT(*) AS trip_count,
    SUM(duration_us) AS total_duration_us,
    SUM(CASE WHEN duration_us > 86400000000 THEN 1 ELSE 0 END)
        AS trips_over_24h
FROM valid
GROUP BY day
ORDER BY day
