#!/usr/bin/env bash
set -euo pipefail

# Run from the repository root. Reuse the prepared GeoParquet, never the warehouse.
source_dir=$(realpath "${1:?pass the directory containing jan.parquet and feb.parquet}")
export HLS_INPUT="$source_dir"
cargo build --release --locked -j 8 -p icestac-cli
cli="$PWD/target/release/icestac"
examples="$PWD/examples"
work=$(mktemp -d "$PWD/target/hls-daily.XXXXXXXX")
echo "Replay directory: $work"
cd "$work"
checks=()
case ${2:-sqlite} in
lakekeeper)
    namespace="daily_${work##*.}"
    echo "Lakekeeper namespace: $namespace"
    # Use only the local development stack. Never reuse the quickstart namespace.
    printf 'namespace = "%s"\nscratch_root = "%s"\n' "$namespace" "$work" > icestac.toml
    grep -v '^namespace =' "$examples/../dev/lakekeeper/icestac.toml" >> icestac.toml
    checks=(-cmd ".read '$examples/hls-daily/minio.sql'")
    rest=http://127.0.0.1:8181/catalog/v1
    prefix=$(curl -fsS "$rest/config?warehouse=dev" | jq -er '.overrides.prefix // .defaults.prefix')
    metadata() {
        curl -fsS "$rest/$prefix/namespaces/$namespace/tables/hlss3020" | jq -er '."metadata-location"'
    }
    ;;
sqlite)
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
    metadata() {
        duckdb -no-agent -bail -list -noheader -c "LOAD sqlite; SELECT metadata_location FROM sqlite_scan('catalog.db','iceberg_tables') WHERE catalog_name='local' AND table_namespace='icestac' AND table_name='hlss3020';"
    }
    ;;
*) echo 'Expected sqlite or lakekeeper' >&2; exit 1 ;;
esac
icestac() { "$cli" --config icestac.toml "$@"; }
compact() { icestac compact HLSS30_2.0 --max-input-bytes 1073741824 --sort-memory-bytes 536870912 "$@"; }

duckdb -bail < "$examples/hls-daily/split.sql"
icestac init --root-id hls --description 'HLS daily replay'
icestac collection add "$examples/hls/collection.json"
icestac table create HLSS30_2.0 --name hlss3020 --schema-from "$source_dir/jan.parquet" \
    --partition month:datetime --sort hilbert_key --property write.parquet.row-group-size-bytes=44040192

# Each CLI process exits before the next starts. Flush the last partial week too.
days=(daily/utc_day=*)
count=0
for dir in "${days[@]}"; do
    day=${dir#daily/utc_day=}
    parts=("$dir"/*.parquet)
    [[ ${#parts[@]} == 1 && -f ${parts[0]} ]]
    icestac load HLSS30_2.0 "${parts[0]}" --append > "$day.load.json"
    ((count+=1))
    if ((count % 7 && count != ${#days[@]})); then continue; fi

    before=$(metadata)
    compact --dry-run > "$day.before.json"
    compact --apply-all > "$day.apply.json" || { echo "Check $work/$day.apply.json" >&2; exit 1; }
    compact --dry-run > "$day.after.json"
    after=$(metadata)
    BEFORE="$before" AFTER="$after" DAY="$day" duckdb -bail "${checks[@]}" < "$examples/hls-daily/check.sql"
done
