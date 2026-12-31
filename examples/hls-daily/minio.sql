-- Disposable credentials from the root development Compose stack only.
LOAD httpfs;
CREATE SECRET daily (TYPE s3, KEY_ID 'devuser', SECRET 'devpassword',
    REGION 'us-east-1', ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false);
