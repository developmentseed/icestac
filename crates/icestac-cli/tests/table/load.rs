use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    ArrayRef, ListArray, RecordBatch, StringArray, StructArray, new_empty_array, new_null_array,
};
use arrow_buffer::OffsetBuffer;
use arrow_ipc::writer::{FileWriter, StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use icestac::{SearchRequest, search};
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet_geospatial::{WkbMetadata, WkbType};
use serde_json::{Value, json};
use sqlx::{Connection, Executor, SqliteConnection};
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
