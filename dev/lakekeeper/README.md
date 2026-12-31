# Local Lakekeeper catalog

The root `docker-compose.yml` runs a Lakekeeper REST catalog, PostgreSQL and MinIO for trying the CLI against a REST catalog. It uses fixed development credentials and binds every port to `127.0.0.1`. Don't use real credentials or expose these services.

Use this stack when you want a catalog that keeps its tables between sessions, for example to follow the README quickstart or the daily HLS replay. The [Lakekeeper example](../../examples/lakekeeper/README.md) is a separate, disposable stack on ports 19181 and 19900. It runs one scripted insert-and-correct check, and you discard it with `docker compose down -v`. The two stacks use different Compose project names and ports, so they can run at the same time.

| Service | Address |
| --- | --- |
| Lakekeeper REST catalog | `http://127.0.0.1:8181/catalog` |
| MinIO S3 API | `http://127.0.0.1:9000` (`devuser` / `devpassword`) |
| MinIO console | `http://127.0.0.1:9001` |

## One-time setup

Lakekeeper tells clients to read and write data at the warehouse's storage endpoint, `http://minio:9000`, even if the client configured a different one. For a CLI on the host to reach MinIO, add this line to `/etc/hosts`:

```text
127.0.0.1 minio
```

From the repository root, start the stack:

```sh
docker compose up -d --wait lakekeeper
```

Bootstrapping accepts Lakekeeper's terms of use, which are its Apache 2.0 license. If you accept, bootstrap the server and create the `dev` warehouse:

```sh
curl --fail-with-body http://127.0.0.1:8181/management/v1/bootstrap --json '{"accept-terms-of-use":true}'
curl --fail-with-body http://127.0.0.1:8181/management/v1/warehouse --json @dev/lakekeeper/warehouse.json
```

The warehouse enables vended credentials (STS) as well as remote signing. The Lakekeeper UI's table preview runs DuckDB in the browser, and that only works with vended credentials. Your browser reaches MinIO at `http://minio:9000`, so it relies on the same hosts entry.

The catalog and data live in the `postgres-data` and `minio-data` volumes. They survive `docker compose down` and restarts, so you only bootstrap once.

## Use the CLI

Install the CLI as in the [README quickstart](../../README.md#quickstart-choose-an-iceberg-catalog). From the repository root, select [`icestac.toml`](icestac.toml), then pass it to every command:

```sh
config=dev/lakekeeper/icestac.toml
icestac --config "$config" catalog get archive | jq
```

Lakekeeper resolves `icestac_dev.catalog` in the `dev` warehouse. The CLI reads and writes the table files in MinIO.

The first time, the `catalog get` above fails because the records table doesn't exist yet. Run `init` and the rest of the STAC commands from [Create a STAC Catalog](../../README.md#create-a-stac-catalog). If you've already initialized the records table, skip `init`. After restarting the stack, set `config` again and rerun `catalog get` to check the existing root.

For [offline compaction](../../docs/maintenance.md), start with `compact --dry-run`. The [daily HLS replay](../../examples/hls-daily/README.md) exercises `--apply-all` in a fresh Lakekeeper namespace.

## Start over

`docker compose down -v` deletes the containers, the catalog database and all warehouse data. Bootstrap again afterwards.
