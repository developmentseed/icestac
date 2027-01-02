LOAD spatial;
SET timezone = 'UTC';
SET threads = 1;
CREATE TEMP VIEW scenes AS SELECT * FROM read_parquet([
    getenv('HLS_INPUT') || '/jan.parquet', getenv('HLS_INPUT') || '/feb.parquet'
], hive_partitioning = false);
-- Append bypasses the live ID check, so validate the entire input first.
SELECT CASE WHEN count(*) = count(DISTINCT id) AND count(*) = count(datetime) AND count(*) = count(hilbert_key)
    AND count(DISTINCT datetime::DATE) = 59 AND min(datetime::DATE) = DATE '2026-01-01'
    AND max(datetime::DATE) = DATE '2026-02-28' THEN count(*)
    ELSE error('Expected unique Items for every UTC day in January and February 2026') END AS items
FROM scenes;
COPY (SELECT *, datetime::DATE AS utc_day FROM scenes) TO 'daily'
    (FORMAT PARQUET, PARTITION_BY (utc_day), GEOPARQUET_VERSION 'BOTH', COMPRESSION ZSTD);
