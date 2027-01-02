LOAD spatial;
CREATE MACRO scene(x) AS TABLE SELECT
    'Feature' AS type, 'a' AS id, 'scenes' AS collection,
    ST_Point(x, 40) AS geometry, TIMESTAMPTZ '2026-01-01 00:00:00+00' AS datetime,
    [{'href': 'https://example.org/a', 'rel': 'self'}] AS links,
    {'data': {'href': 'https://example.org/a.tif'}} AS assets;
COPY (FROM scene(-105)) TO 'initial.parquet' (GEOPARQUET_VERSION 'BOTH');
COPY (FROM scene(-104)) TO 'corrected.parquet' (GEOPARQUET_VERSION 'BOTH');
