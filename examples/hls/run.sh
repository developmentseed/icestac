#!/usr/bin/env bash
set -euo pipefail

timed() {
    local TIMEFORMAT="$1: %3R s"
    echo "$1..." >&2
    shift
    time "$@"
}

timed 'Release build' cargo build --release --locked -j 4 -p icestac-cli
work=$(mktemp -d "$PWD/target/hls.XXXXXXXX")
echo "Demo directory: $work"
cli="$PWD/target/release/icestac"
examples="$PWD/examples/hls"
cd "$work"

timed 'Prepare HLS' duckdb -bail < "$examples/prepare.sql"

mkdir warehouse
touch catalog.db
cat > icestac.toml <<EOF
storage = "local"
scratch_root = "$work"
[catalog]
type = "sql"
name = "local"
[catalog.properties]
uri = "sqlite://$work/catalog.db?mode=rw"
warehouse = "$work/warehouse"
"sql.bind-style" = "QMark"
EOF
icestac() { "$cli" --config icestac.toml "$@"; }
icestac init --root-id hls --description 'Harmonized Landsat Sentinel-2 demo'
icestac collection add "$examples/collection.json"
icestac table create HLSS30_2.0 --name hlss3020 --schema-from jan.parquet \
    --partition month:datetime --sort hilbert_key \
    --property write.parquet.row-group-size-bytes=44040192
timed 'Load January' icestac load HLSS30_2.0 jan.parquet
timed 'Load February' icestac load HLSS30_2.0 feb.parquet
timed 'Replay January' icestac load HLSS30_2.0 jan.parquet

timed 'Verify snapshot' duckdb -bail < "$examples/verify.sql"
