LOAD sqlite;
LOAD iceberg;
SET timezone = 'UTC';

-- The warehouse also contains the January file that replay replaced.
SET VARIABLE metadata = (
    SELECT metadata_location FROM sqlite_scan('catalog.db', 'iceberg_tables')
    WHERE catalog_name = 'local' AND table_namespace = 'icestac' AND table_name = 'hlss3020'
);
CREATE TEMP TABLE actual AS
    SELECT id, datetime, hilbert_key, "eo:cloud_cover" AS cloud
    FROM iceberg_scan(getvariable('metadata'));
CREATE TEMP VIEW expected AS
    SELECT id, datetime, hilbert_key FROM read_parquet(['jan.parquet', 'feb.parquet']);

SELECT month(datetime) AS utc_month, count(*) AS items, count(DISTINCT id) AS distinct_ids
FROM actual GROUP BY 1 ORDER BY 1;

SELECT CASE WHEN count(*) = count(DISTINCT id) AND count(*) > 0
    AND NOT EXISTS (FROM expected EXCEPT ALL SELECT id, datetime, hilbert_key FROM actual)
    AND NOT EXISTS (SELECT id, datetime, hilbert_key FROM actual EXCEPT ALL FROM expected)
    THEN 'IDs, timestamps and Hilbert keys match' ELSE error('Snapshot differs from prepared inputs') END AS verification
FROM actual;

SET VARIABLE files = (
    SELECT list(file_path) FROM iceberg_metadata(getvariable('metadata'))
    WHERE status <> 'DELETED' AND content = 'DATA'
);
SELECT regexp_extract(file_name, 'datetime_month=([0-9-]+)', 1) AS partition_month,
       row_group_id, row_group_num_rows,
       min(stats_min_value) FILTER (path_in_schema = 'hilbert_key') AS hilbert_min,
       max(stats_max_value) FILTER (path_in_schema = 'hilbert_key') AS hilbert_max,
       min(stats_min_value) FILTER (path_in_schema = 'bbox, xmin') || ',' ||
       min(stats_min_value) FILTER (path_in_schema = 'bbox, ymin') || ',' ||
       max(stats_max_value) FILTER (path_in_schema = 'bbox, xmax') || ',' ||
       max(stats_max_value) FILTER (path_in_schema = 'bbox, ymax') AS bbox
FROM parquet_metadata(getvariable('files'))
WHERE path_in_schema IN ('hilbert_key', 'bbox, xmin', 'bbox, ymin', 'bbox, xmax', 'bbox, ymax')
GROUP BY file_name, row_group_id, row_group_num_rows
ORDER BY file_name, row_group_id;

SELECT id, datetime, cloud FROM actual
WHERE id LIKE 'HLS.S30.T13TDE.%' AND cloud < 20
ORDER BY datetime, id LIMIT 5;
