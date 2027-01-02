use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, Float64Array, ListArray, RecordBatch, StringArray, StructArray,
    new_empty_array, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_ipc::writer::{FileWriter, StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use iceberg::spec::{Operation, PrimitiveLiteral};
use iceberg::table::Table;
use icestac::{SearchRequest, search};
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet_geospatial::{WkbMetadata, WkbType};
use serde_json::{Value, json};
use sqlx::{Connection, Executor, SqliteConnection};
use stac::Bbox;
use tempfile::tempdir_in;

use super::{CREATE, add_collection, failure, reopen, schema, setup, success};
use crate::local_cli_with_scratch;

const LOAD: &[&str] = &["load", "scenes", "input"];

fn item(id: &str, title: &str, collection: &str) -> RecordBatch {
    let schema = schema();
    let text = |s: &str| Arc::new(StringArray::from(vec![s])) as ArrayRef;
    let DataType::List(link) = schema.field(6).data_type() else {
        unreachable!()
    };
    let links = ListArray::new(
        link.clone(),
        OffsetBuffer::new_zeroed(1),
        new_empty_array(link.data_type()),
        None,
    );
    let DataType::Struct(assets) = schema.field(7).data_type() else {
        unreachable!()
    };
    let DataType::Struct(data) = assets[0].data_type() else {
        unreachable!()
    };
    let asset = StructArray::new(data.clone(), vec![text("scene.tif")], None);
    let assets = StructArray::new(assets.clone(), vec![Arc::new(asset)], None);
    let columns = vec![
        text("Feature"),
        text(id),
        text(collection),
        text(title),
        new_null_array(schema.field(4).data_type(), 1),
        new_null_array(schema.field(5).data_type(), 1),
        Arc::new(links),
        Arc::new(assets),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

#[tokio::test]
async fn geoparquet_defaults_only_an_omitted_crs_on_a_declared_wkb_column() {
    let tmp = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let run = setup(dir);
    let write = |geometry: Option<Value>, native: Option<&str>| {
        let batch = item("A", "one", "scenes");
        let mut fields = batch.schema().fields().to_vec();
        let mut field = Field::new("geometry", DataType::Binary, true);
        if let Some(crs) = native {
            field =
                field.with_extension_type(WkbType::new(Some(WkbMetadata::new(Some(crs), None))));
        }
        fields[4] = Arc::new(field);
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec()).unwrap();
        let mut writer = ArrowWriter::try_new(
            File::create(dir.join("input")).unwrap(),
            batch.schema(),
            None,
        )
        .unwrap();
        if let Some(geometry) = geometry {
            let geo = json!({"version":"1.1.0", "primary_column":"geometry", "columns":{"geometry":geometry}});
            writer.append_key_value_metadata(KeyValue::new("geo".into(), geo.to_string()));
        }
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    };
    let omitted = json!({"encoding":"WKB", "geometry_types":[]});
    let mut unknown = omitted.clone();
    unknown["crs"] = Value::Null;
    write(None, None);
    failure(run(CREATE), "schema");
    write(Some(unknown.clone()), Some("OGC:CRS84"));
    failure(run(CREATE), "unknown");
    write(Some(omitted.clone()), Some("EPSG:3857"));
    failure(run(CREATE), "CRS84");
    write(Some(omitted.clone()), None);
    success(run(CREATE));
    let ack = success(run(LOAD));
    write(Some(unknown), None);
    failure(run(LOAD), "unknown");
    let mut spherical = omitted.clone();
    spherical["edges"] = json!("spherical");
    write(Some(spherical), None);
    failure(run(LOAD), "planar");
    let mut explicit = omitted;
    explicit["crs"] = json!({"id":{"authority":"EPSG","code":3857}});
    write(Some(explicit.clone()), Some("OGC:CRS84"));
    failure(run(LOAD), "CRS84");
    check(dir, &ack, 1, 0, &[("A", "one")]).await;
    explicit["crs"] = json!({"id":{"authority":"OGC","code":"CRS84"}});
    write(Some(explicit), None);
    let ack = success(run(LOAD));
    check(dir, &ack, 0, 1, &[("A", "one")]).await;
}

fn ipc(path: &Path, batches: &[RecordBatch]) {
    let mut writer = FileWriter::try_new(File::create(path).unwrap(), &schema()).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
    }
    writer.finish().unwrap();
}

#[tokio::test]
async fn warns_once_for_items_with_replaced_or_duplicate_collection_links() {
    let tmp = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let run = setup(dir);
    let linked = |id, hrefs: Vec<&str>| {
        let batch = item(id, "one", "scenes");
        let mut cols = batch.columns().to_vec();
        let DataType::List(link) = batch.column(6).data_type() else {
            unreachable!()
        };
        let DataType::Struct(fields) = link.data_type() else {
            unreachable!()
        };
        let n = hrefs.len();
        let values = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from(hrefs)),
                Arc::new(StringArray::from(vec!["collection"; n])),
            ],
            None,
        );
        cols[6] = Arc::new(ListArray::new(
            link.clone(),
            OffsetBuffer::from_lengths([n]),
            Arc::new(values),
            None,
        ));
        RecordBatch::try_new(batch.schema(), cols).unwrap()
    };
    let canonical = "./catalog#id=scenes";
    ipc(
        &dir.join("input"),
        &[
            linked("A", vec!["old", "older"]),
            linked("B", vec![canonical]),
            linked("C", vec!["elsewhere"]),
            item("D", "one", "scenes"),
        ],
    );
    success(run(CREATE));
    let output = run(&["load", "scenes", "input", "--append"]);
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).trim(),
        "warning: replaced collection links on 2 of 4 Items"
    );
    check(
        dir,
        &success(output),
        4,
        0,
        &[("A", "one"), ("B", "one"), ("C", "one"), ("D", "one")],
    )
    .await;
    ipc(&dir.join("input"), &[linked("A", vec![canonical])]);
    let output = run(LOAD);
    assert!(output.stderr.is_empty());
    success(output);
}

async fn check(dir: &Path, ack: &Value, inserted: u64, replaced: u64, expected: &[(&str, &str)]) {
    let table = reopen(dir).await.item_table("scenes").await.unwrap();
    let mut result = search(&table, SearchRequest::default()).await.unwrap();
    assert_eq!(
        *ack,
        json!({"inserted": inserted, "replaced": replaced, "snapshot_id": result.snapshot_id.unwrap()})
    );
    let mut rows = Vec::new();
    while let Some(batch) = result.batches.try_next().await.unwrap() {
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let titles = batch.column_by_name("title").unwrap().as_string::<i32>();
        let links = batch.column_by_name("links").unwrap().as_list::<i32>();
        for i in 0..batch.num_rows() {
            assert_eq!(links.value_length(i), 1);
            let value = links.value(i);
            let link = value.as_struct();
            assert_eq!(
                link.column_by_name("href")
                    .unwrap()
                    .as_string::<i32>()
                    .value(0),
                "./catalog#id=scenes"
            );
            assert_eq!(
                link.column_by_name("rel")
                    .unwrap()
                    .as_string::<i32>()
                    .value(0),
                "collection"
            );
            rows.push((ids.value(i).to_owned(), titles.value(i).to_owned()));
        }
    }
    rows.sort();
    assert_eq!(
        rows,
        expected
            .iter()
            .map(|(id, title)| (id.to_string(), title.to_string()))
            .collect::<Vec<_>>()
    );
}

#[test]
fn compact_cli_rejects_stale_plans_and_replans_batch() {
    let tmp = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let run = setup(dir);
    let path = dir.join("input");
    ipc(&path, &[item("A", "one", "scenes")]);
    success(run(&[CREATE, &["--partition", "identity:title"]].concat()));
    let append = |id: &str, title: &str| {
        ipc(&path, &[item(id, title, "scenes")]);
        success(run(&[LOAD, &["--append"]].concat()));
    };
    let args = &["compact", "scenes", "--max-input-bytes", "1048576"] as &[&str];
    let dry = || success(run(&[args, &["--dry-run"]].concat()));
    append("A", "one");
    append("B", "one");
    let initial = dry();
    let id = initial["inventory"]["partitions"][0]["plan_id"]
        .as_str()
        .unwrap();
    let apply = [args, &["--apply", id]].concat();
    assert_eq!(initial, dry());
    let low = run(&["compact", "scenes", "--max-input-bytes", "1", "--apply-all"]);
    assert_eq!(low.status.code(), Some(3));
    assert_eq!(success(run(&apply))["results"][0]["status"], "committed");
    failure(run(&apply), "stale");
    append("C", "one");
    append("D", "two");
    append("E", "two");
    let batch = success(run(&[args, &["--apply-all"]].concat()));
    let reports = batch["results"].as_array().unwrap();
    assert_eq!(reports.len(), 2);
    for result in reports {
        assert_eq!(result["status"], "committed");
        assert_eq!(result["output_files"], 1);
    }
    assert!(
        dry()["inventory"]["partitions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["reason"] == "skip")
    );
}

#[tokio::test]
async fn compact_batch_keeps_earlier_commits_and_reports_unvisited_keys() {
    let tmp = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let run = setup(dir);
    let path = dir.join("input");
    ipc(&path, &[item("first", "a", "scenes")]);
    success(run(&[CREATE, &["--partition", "identity:title"]].concat()));
    for i in 0..2 {
        for key in ["a", "b", "c"] {
            ipc(&path, &[item(&format!("{key}{i}"), key, "scenes")]);
            success(run(&[LOAD, &["--append"]].concat()));
        }
    }
    // Leave the manifests intact but make one input unavailable to the second rewrite.
    let t = reopen(dir).await.item_table("scenes").await.unwrap();
    let mut tasks = t.scan().build().unwrap().plan_files().await.unwrap();
    while let Some(task) = tasks.try_next().await.unwrap() {
        if task.data_file_path().contains("title=b/") {
            fs::rename(task.data_file_path(), dir.join("unavailable.parquet")).unwrap();
            break;
        }
    }
    assert!(dir.join("unavailable.parquet").is_file());
    let args = &["compact", "scenes", "--max-input-bytes", "1048576"] as &[&str];
    let out = run(&[args, &["--apply-all"]].concat());
    assert_eq!(out.status.code(), Some(1));
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    let reports = v["results"].as_array().unwrap();
    assert_eq!(
        reports
            .iter()
            .map(|v| v["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["committed", "rejected", "unvisited"]
    );
    assert!(!v.to_string().contains(dir.to_str().unwrap()));
    let dry = success(run(&[args, &["--dry-run"]].concat()));
    assert_eq!(dry["inventory"]["snapshot_id"], reports[0]["snapshot_id"]);
    assert_eq!(dry["inventory"]["partitions"][2]["files"], 2);
}

#[tokio::test]
async fn compact_three_files_and_redeliver() {
    use iceberg_maintenance::{Attempt, Control, Limits, Outcome, Policy, compact_partition, plan};
    let tmp = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let run = setup(dir);
    let path = dir.join("input");
    for id in ["C", "A", "B"] {
        ipc(&path, &[item(id, id, "scenes")]);
        if id == "C" {
            success(run(&[
                CREATE,
                &[
                    "--partition",
                    "identity:collection",
                    "--partition",
                    "month:datetime",
                    "--sort",
                    "datetime",
                    "--sort",
                    "id",
                ],
            ]
            .concat()));
        }
        success(run(&[LOAD, &["--append"]].concat()));
    }
    let catalog = super::backend(dir).await;
    let table = reopen(dir).await.item_table("scenes").await.unwrap();
    let mut policy = Policy {
        binding: "scenes".into(),
        limits: Limits {
            max_input_bytes: 1,
            max_files: 4,
            sort_memory_bytes: 64 << 20,
            spill_bytes: 32 << 20,
        },
    };
    let control = Control::default();
    let deferred = plan(&table, None, &policy, &control).await.unwrap();
    assert_eq!(deferred.partitions[0].reason, "deferred");
    policy.limits.max_input_bytes = 1 << 20;
    let inv = plan(&table, None, &policy, &control).await.unwrap();
    let d = &inv.partitions[0];
    assert_eq!(d.files, 3);
    let apply = || {
        compact_partition(
            catalog.as_ref(),
            &table,
            &policy,
            Attempt {
                work_id: "test-event",
                plan_id: d.plan_id.as_ref().unwrap(),
                key: &d.key,
                scratch_root: Some(dir),
                control: &control,
            },
        )
    };
    let first = apply().await;
    assert!(
        matches!(first.outcome, Outcome::Committed { .. }),
        "{first:?}"
    );
    assert_eq!(first.output_files, 1);
    let again = apply().await;
    assert!(matches!(again.outcome, Outcome::Committed { .. }));
    assert_eq!(again.output_files, 0);
    let after = catalog.load_table(table.identifier()).await.unwrap();
    let inv = plan(&after, None, &policy, &control).await.unwrap();
    assert_eq!(inv.partitions[0].reason, "skip");
    assert_eq!(inv.partitions[0].rows, 3);
    ipc(&path, &[item("C", "corrected", "scenes")]);
    let ack = success(run(LOAD));
    check(
        dir,
        &ack,
        0,
        1,
        &[("A", "A"), ("B", "B"), ("C", "corrected")],
    )
    .await;
}

fn point_items(ids: std::ops::Range<usize>, title: &str) -> RecordBatch {
    let mut fields = schema().fields().to_vec();
    let n = ids.len();
    let points = || {
        ids.clone()
            .map(|i| (i % 2 == 1).then_some(if i < 513 { 0.0_f64 } else { 10.0 }))
    };
    let wkb = points().map(|x| {
        x.map(|x| {
            let mut bytes = vec![1, 1, 0, 0, 0]; // little-endian Point
            bytes.extend(x.to_le_bytes());
            bytes.extend(0.0_f64.to_le_bytes());
            bytes
        })
    });
    let bbox = StructArray::from(
        [
            ("xmin", false),
            ("ymin", true),
            ("xmax", false),
            ("ymax", true),
        ]
        .into_iter()
        .map(|(name, y)| {
            (
                Arc::new(Field::new(name, DataType::Float64, false)),
                Arc::new(Float64Array::from_iter_values(
                    points().map(|x| if y { 0.0 } else { x.unwrap_or_default() }),
                )) as ArrayRef,
            )
        })
        .collect::<Vec<_>>(),
    );
    let bbox = StructArray::new(
        bbox.fields().clone(),
        bbox.columns().to_vec(),
        Some(NullBuffer::from_iter(points().map(|p| p.is_some()))),
    );
    fields.push(Arc::new(Field::new_struct(
        "bbox",
        bbox.fields().clone(),
        true,
    )));
    let DataType::List(link) = fields[6].data_type() else {
        unreachable!()
    };
    let DataType::Struct(assets) = fields[7].data_type() else {
        unreachable!()
    };
    let DataType::Struct(asset) = assets[0].data_type() else {
        unreachable!()
    };
    let strings = |s| Arc::new(StringArray::from(vec![s; n])) as ArrayRef;
    let columns: Vec<ArrayRef> = vec![
        strings("Feature"),
        Arc::new(StringArray::from_iter_values(
            ids.clone().map(|i| format!("{i:04}")),
        )),
        strings("scenes"),
        strings(title),
        Arc::new(BinaryArray::from_iter(wkb)),
        new_null_array(fields[5].data_type(), n),
        Arc::new(ListArray::new(
            link.clone(),
            OffsetBuffer::new_zeroed(n),
            new_empty_array(link.data_type()),
            None,
        )),
        Arc::new(StructArray::new(
            assets.clone(),
            vec![Arc::new(StructArray::new(
                asset.clone(),
                vec![Arc::new(StringArray::from_iter_values(
                    ids.map(|i| format!("{i}.tif")),
                ))],
                None,
            ))],
            None,
        )),
        Arc::new(bbox),
    ];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

async fn item_rows_at(table: &Table, snapshot: i64) -> BTreeMap<String, (RecordBatch, i64, i64)> {
    let schema = table.current_schema_ref();
    let fields = schema.as_struct().fields();
    let mut batches = table
        .scan()
        .snapshot_id(snapshot)
        .select(
            fields
                .iter()
                .map(|f| f.name.as_str())
                .chain(["_row_id", "_last_updated_sequence_number"]),
        )
        .build()
        .unwrap()
        .to_arrow(Default::default())
        .await
        .unwrap();
    let mut rows = BTreeMap::new();
    while let Some(batch) = batches.try_next().await.unwrap() {
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let lineage = |name, index| {
            let array = batch.column_by_name(name).unwrap();
            let (values, index) = if let Some(run) = array.as_run_opt::<Int32Type>() {
                (
                    run.values().as_primitive::<Int64Type>(),
                    run.get_physical_index(index),
                )
            } else {
                (array.as_primitive::<Int64Type>(), index)
            };
            assert!(!values.is_null(index));
            values.value(index)
        };
        let payload = batch
            .project(&(0..fields.len()).collect::<Vec<_>>())
            .unwrap();
        for (i, id) in ids.iter().enumerate() {
            let row = (
                payload.slice(i, 1),
                lineage("_row_id", i),
                lineage("_last_updated_sequence_number", i),
            );
            assert!(rows.insert(id.unwrap().to_owned(), row).is_none());
        }
    }
    rows
}

#[tokio::test]
async fn compact_preserves_item_values_spatial_search_and_lineage() {
    let tmp = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let run = setup(dir);
    let input = dir.join("input");
    // Each input file crosses the companion's 512-row read boundary.
    for start in [0, 513] {
        ipc(&input, &[point_items(start..start + 513, "original")]);
        if start == 0 {
            success(run(CREATE));
        }
        success(run(&[LOAD, &["--append"]].concat()));
    }
    let catalog = reopen(dir).await;
    let table = catalog.item_table("scenes").await.unwrap();
    let base = table.metadata().current_snapshot_id().unwrap();
    let expected = item_rows_at(&table, base).await;
    assert_eq!(expected.len(), 1026);
    let result = success(run(&[
        "compact",
        "scenes",
        "--apply-all",
        "--max-input-bytes",
        "1048576",
    ]));
    assert_eq!(result["results"][0]["status"], "committed");
    assert_eq!(result["results"][0]["input_files"], 2);
    assert_eq!(result["results"][0]["output_files"], 1);
    let compacted = catalog.item_table("scenes").await.unwrap();
    let head = compacted.metadata().current_snapshot().unwrap();
    let replace = head.snapshot_id();
    assert_eq!(head.parent_snapshot_id(), Some(base));
    assert_eq!(head.summary().operation, Operation::Replace);
    assert_eq!(item_rows_at(&compacted, replace).await, expected);

    let geometry = compacted
        .current_schema_ref()
        .field_by_name("geometry")
        .unwrap()
        .id;
    let mut tasks = compacted
        .scan()
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap();
    let task = tasks.try_next().await.unwrap().unwrap();
    let parquet = SerializedFileReader::new(File::open(task.data_file_path()).unwrap()).unwrap();
    let groups = parquet.metadata().row_groups();
    assert_eq!(groups.len(), 1);
    let geo = groups[0]
        .columns()
        .iter()
        .find(|c| c.column_path().string() == "geometry")
        .unwrap();
    let bounds = geo.geo_statistics().unwrap().bounding_box().unwrap();
    assert_eq!(
        (
            bounds.get_xmin(),
            bounds.get_ymin(),
            bounds.get_xmax(),
            bounds.get_ymax()
        ),
        (0.0, 0.0, 10.0, 0.0)
    );
    let reader = compacted.manifest_reader();
    for entry in compacted
        .manifest_list_reader(head)
        .load()
        .await
        .unwrap()
        .entries()
    {
        let manifest = reader.read(entry).await.unwrap();
        for live in manifest.entries().iter().filter(|e| e.is_alive()) {
            let file = live.data_file();
            for (map, x) in [
                (file.lower_bounds(), 0.0_f64),
                (file.upper_bounds(), 10.0_f64),
            ] {
                assert_eq!(
                    map[&geometry].literal(),
                    &PrimitiveLiteral::Binary([x.to_le_bytes(), 0.0_f64.to_le_bytes()].concat())
                );
            }
            assert_eq!(file.null_value_counts()[&geometry], 513);
        }
    }

    for (bbox, ids) in [
        (
            [-1.0, -1.0, 1.0, 1.0],
            (1..513).step_by(2).collect::<Vec<_>>(),
        ),
        ([4.0, -1.0, 6.0, 1.0], vec![]),
    ] {
        let mut spatial = search(
            &compacted,
            SearchRequest::new().bbox(Bbox::TwoDimensional(bbox)),
        )
        .await
        .unwrap();
        let mut actual = vec![];
        while let Some(batch) = spatial.batches.try_next().await.unwrap() {
            assert_eq!(batch.column_by_name("geometry").unwrap().null_count(), 0);
            actual.extend(
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_string::<i32>()
                    .iter()
                    .map(|id| id.unwrap().parse::<usize>().unwrap()),
            );
        }
        actual.sort_unstable();
        assert_eq!(actual, ids);
    }

    ipc(&input, &[point_items(1..2, "corrected")]);
    let ack = success(run(LOAD));
    assert_eq!(ack["replaced"], 1);
    assert_eq!(ack["inserted"], 0);
    let latest = catalog.item_table("scenes").await.unwrap();
    let current = latest.metadata().current_snapshot().unwrap();
    assert_eq!(current.parent_snapshot_id(), Some(replace));
    let mut rows = item_rows_at(&latest, current.snapshot_id()).await;
    let (corrected, id, sequence) = rows.remove("0001").unwrap();
    let (previous, old_id, old_sequence) = &expected["0001"];
    assert_eq!(id, *old_id);
    assert_eq!(sequence, current.sequence_number());
    assert!(sequence > *old_sequence);
    assert_eq!(
        corrected
            .column_by_name("title")
            .unwrap()
            .as_string::<i32>()
            .value(0),
        "corrected"
    );
    let other_columns: Vec<_> = (0..previous.num_columns())
        .filter(|&i| previous.schema().field(i).name() != "title")
        .collect();
    assert_eq!(
        corrected.project(&other_columns).unwrap(),
        previous.project(&other_columns).unwrap()
    );
    assert!(
        rows.iter()
            .eq(expected.iter().filter(|(id, _)| *id != "0001"))
    );
    for snapshot in [base, replace] {
        assert_eq!(item_rows_at(&latest, snapshot).await, expected);
    }
}

#[tokio::test]
async fn import_correct_and_append() {
    let tmp = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let run = setup(dir);
    let path = dir.join("input");
    ipc(
        &path,
        &[item("A", "one", "scenes"), item("B", "old", "scenes")],
    );
    success(run(CREATE));
    let first = success(run(LOAD));
    check(dir, &first, 2, 0, &[("A", "one"), ("B", "old")]).await;
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), Arc::new(schema()), None).unwrap();
    writer.write(&item("B", "fixed", "scenes")).unwrap();
    writer.write(&item("C", "three", "scenes")).unwrap();
    writer.close().unwrap();
    let corrected = success(run(LOAD));
    check(
        dir,
        &corrected,
        1,
        1,
        &[("A", "one"), ("B", "fixed"), ("C", "three")],
    )
    .await;
    let mut stream = StreamWriter::try_new(File::create(&path).unwrap(), &schema()).unwrap();
    stream.write(&item("D", "four", "scenes")).unwrap();
    stream.finish().unwrap();
    let appended = success(run(&["load", "scenes", "input", "--append"]));
    check(
        dir,
        &appended,
        1,
        0,
        &[("A", "one"), ("B", "fixed"), ("C", "three"), ("D", "four")],
    )
    .await;
    let table = reopen(dir).await.item_table("scenes").await.unwrap();
    assert_eq!(table.metadata().snapshots().count(), 3);
}

#[tokio::test]
async fn failed_files_leave_snapshot_and_scratch_intact() {
    let tmp = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let scratch = dir.join("scratch");
    let run = local_cli_with_scratch(dir, Some(scratch.clone()));
    add_collection(dir, &run);
    let path = dir.join("input");
    ipc(&path, &[item("A", "one", "scenes")]);
    failure(run(LOAD), "scratch_root");
    fs::create_dir(&scratch).unwrap();
    fs::write(scratch.join("keep"), "sentinel").unwrap();
    failure(run(&["load", "missing", "input"]), "Collection not found");
    failure(run(LOAD), "no linked Item table");
    success(run(CREATE));
    let ack = success(run(LOAD));
    let unchanged = async || {
        check(dir, &ack, 1, 0, &[("A", "one")]).await;
        assert_eq!(fs::read_dir(&scratch).unwrap().count(), 1);
        assert_eq!(
            fs::read_to_string(scratch.join("keep")).unwrap(),
            "sentinel"
        );
    };
    unchanged().await;
    ipc(&path, &[]);
    failure(run(LOAD), "empty Item");
    unchanged().await;
    ipc(
        &path,
        &[
            item("B", "two", "scenes"),
            item("C", "three", "private-marker"),
        ],
    );
    failure(
        run(LOAD),
        r#""collection", input row 1 (batch row 0), Item "C""#,
    );
    unchanged().await;
    ipc(
        &path,
        &[item("B", "two", "scenes"), item("B", "duplicate", "scenes")],
    );
    failure(run(LOAD), "duplicate Item ID");
    unchanged().await;
    let incompatible = schema().project(&[0, 1, 2, 4, 5, 6, 7]).unwrap();
    FileWriter::try_new(File::create(&path).unwrap(), &incompatible)
        .unwrap()
        .finish()
        .unwrap();
    failure(run(LOAD), "schema");
    unchanged().await;
    let mut bytes = Vec::new();
    let mut stream = StreamWriter::try_new(&mut bytes, &schema()).unwrap();
    stream.write(&item("B", "two", "scenes")).unwrap();
    stream.write(&item("C", "three", "scenes")).unwrap();
    stream.finish().unwrap();
    drop(stream);
    fs::write(&path, &bytes[..bytes.len() - 32]).unwrap();
    failure(run(LOAD), "input batch");
    unchanged().await;
    let mut db =
        SqliteConnection::connect(&format!("sqlite://{}/catalog.db?mode=rw", dir.display()))
            .await
            .unwrap();
    db.execute("UPDATE iceberg_tables SET table_name = 'moved' WHERE table_name = 's2'")
        .await
        .unwrap();
    failure(run(LOAD), "linked Item table not found");
}
