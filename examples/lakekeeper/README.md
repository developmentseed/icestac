# Write Iceberg v3 tables through Lakekeeper

This example uses a Lakekeeper `latest-main` image pinned by digest, PostgreSQL and MinIO. Each CLI command starts a fresh container on the Compose network. DuckDB reads the current Iceberg snapshot from the host using the metadata location returned by the REST catalog.

Run on Linux with a native Rust toolchain, the default `target/` directory, Docker Compose, curl, jq and DuckDB (tested with 2.0.1 and the spatial, httpfs and iceberg extensions installed). The client mounts the host's debug executable. The demo uses fixed test credentials, no catalog authentication and loopback ports 19181 and 19900. Don't use real credentials or expose these services.

From this directory, start a fresh stack:

```sh
docker compose up -d --wait lakekeeper
```

If you accept Lakekeeper's terms of use, bootstrap the server and create the warehouse once:

```sh
curl --fail-with-body http://127.0.0.1:19181/management/v1/bootstrap --json '{"accept-terms-of-use":true}'
curl --fail-with-body http://127.0.0.1:19181/management/v1/warehouse --json @warehouse.json
bash run.sh
```

The script initializes `lakekeeper_demo.catalog`, adds a Collection, creates and links `lakekeeper_demo.scenes`, then inserts and corrects the same Item. Expect `Verified corrected scene`: the v3 table has one live row at `POINT (-104 40)` instead of the original `POINT (-105 40)`.

`init` won't overwrite an existing catalog. To discard this demo's containers and data before starting over, run `docker compose down -v` from this directory.
