LOAD spatial;
LOAD httpfs;
LOAD iceberg;
CREATE SECRET demo (TYPE s3, KEY_ID 'exampleuser', SECRET 'examplepassword',
    REGION 'us-east-1', ENDPOINT '127.0.0.1:19900', URL_STYLE 'path', USE_SSL false);
SELECT CASE WHEN count(*) = 1 AND count(*) FILTER (
    WHERE id = 'a' AND collection = 'scenes' AND ST_Equals(geometry, ST_Point(-104, 40))
) = 1 THEN 'Verified corrected scene' ELSE error('Unexpected current snapshot') END AS result
FROM iceberg_scan(getenv('METADATA'));
