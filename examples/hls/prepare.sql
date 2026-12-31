LOAD httpfs;
LOAD spatial;

SET VARIABLE archive = coalesce(nullif(getenv('HLS_ARCHIVE'), ''),
    'https://nasa-maap-data-store.s3.us-west-2.amazonaws.com/file-staging/nasa-map/hls-stac-geoparquet-archive/v2/HLSS30_2.0/year=2026');

CREATE MACRO scenes(m) AS TABLE
    SELECT *, ST_Hilbert(geometry, ST_MakeBox2D(ST_Point(-180, -90), ST_Point(180, 90)))::BIGINT AS hilbert_key
    FROM read_parquet(getvariable('archive') || '/month=' || m || '/HLSS30_2.0-2026-' || m || '.parquet',
                      hive_partitioning = false)
    WHERE ST_IsValid(geometry);

-- Write both GeoParquet metadata and a native Parquet geometry annotation.
COPY (FROM scenes(1)) TO 'jan.parquet' (GEOPARQUET_VERSION 'BOTH', COMPRESSION ZSTD);
COPY (FROM scenes(2)) TO 'feb.parquet' (GEOPARQUET_VERSION 'BOTH', COMPRESSION ZSTD);
