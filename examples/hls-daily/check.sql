LOAD iceberg;
SET timezone = 'UTC';
CREATE TEMP VIEW prior AS FROM iceberg_scan(getenv('BEFORE'));
CREATE TEMP VIEW current_items AS FROM iceberg_scan(getenv('AFTER'));
CREATE TEMP VIEW expected AS
    SELECT id, datetime, hilbert_key FROM read_parquet('daily/*/*.parquet', hive_partitioning=false)
    WHERE datetime::DATE <= getenv('DAY')::DATE;
SELECT CASE WHEN NOT EXISTS (FROM prior EXCEPT ALL FROM current_items)
    AND NOT EXISTS (FROM current_items EXCEPT ALL FROM prior)
    AND NOT EXISTS (FROM expected EXCEPT ALL SELECT id, datetime, hilbert_key FROM current_items)
    AND NOT EXISTS (SELECT id, datetime, hilbert_key FROM current_items EXCEPT ALL FROM expected)
    THEN 'verified' ELSE error('Snapshot differs from prior Items or daily input') END AS items;

CREATE MACRO live(phase) AS TABLE
    SELECT sum(p.files) AS files, sum(p.bytes) AS bytes
    FROM (SELECT unnest(inventory.partitions) AS p
          FROM read_json_auto(getenv('DAY') || '.' || phase || '.json'));
SELECT getenv('DAY') AS through_utc, (SELECT count(*) FROM current_items) AS items,
       b.files AS files_before,
       CASE WHEN a.files < b.files THEN a.files ELSE error('Expected fewer live files') END AS files_after,
       b.bytes AS bytes_before, a.bytes AS bytes_after
FROM live('before') b, live('after') a;
