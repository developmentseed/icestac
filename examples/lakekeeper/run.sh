#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

cargo build --locked -j 8 -p icestac-cli
docker compose build client
duckdb -bail < prepare.sql
icestac() { docker compose run --rm -T client "$@"; }
icestac init --root-id archive --description 'Local archive'
icestac collection add scenes.json
icestac table create scenes --name scenes --schema-from initial.parquet
icestac load scenes initial.parquet | jq -e 'select(.inserted == 1 and .replaced == 0)'
icestac load scenes corrected.parquet | jq -e 'select(.inserted == 0 and .replaced == 1)'
icestac collection get scenes | jq -e '.links[] | select(.rel == "items" and .href == "./scenes")'

# Resolve the current snapshot through REST, not by listing warehouse files.
api=http://127.0.0.1:19181/catalog/v1
prefix=$(curl -fsS "$api/config?warehouse=demo" | jq -er '.overrides.prefix // .defaults.prefix')
METADATA=$(curl -fsS "$api/$prefix/namespaces/lakekeeper_demo/tables/scenes" |
    jq -er 'select(.metadata["format-version"] == 3) | .["metadata-location"]')
export METADATA
duckdb -bail < verify.sql
