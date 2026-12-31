mod load;

use std::fs::{self, File};
use std::path::Path;
use std::process::Output;
use std::sync::Arc;

use arrow_ipc::writer::{FileWriter, StreamWriter};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use iceberg::io::LocalFsStorageFactory;
use iceberg::spec::Transform;
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_catalog_loader::CatalogLoader;
use icestac::{StacCatalog, item_schema};
use parquet::arrow::ArrowWriter;
use parquet_geospatial::{WkbMetadata, WkbType};
use serde_json::json;
use sqlx::{Connection, Executor, SqliteConnection};
use stac::Collection;
use tempfile::tempdir_in;

use super::{failure, local_cli, success};

fn setup(dir: &Path) -> impl Fn(&[&str]) -> Output + '_ {
    let run = local_cli(dir);
    add_collection(dir, &run);
    run
}

fn add_collection(dir: &Path, run: &impl Fn(&[&str]) -> Output) {
    fs::write(
        dir.join("scene.json"),
        serde_json::to_vec(&Collection::new("scenes", "Scenes")).unwrap(),
    )
    .unwrap();
    success(run(&["collection", "add", "scene.json"]));
}

fn schema() -> Schema {
    let text = |name: &str| Field::new(name, DataType::Utf8, false);
    let link = Field::new_struct("item", vec![text("href"), text("rel")], false);
    Schema::new(vec![
        text("type"),
        text("id"),
        text("collection"),
        text("title"),
        Field::new("geometry", DataType::Binary, true).with_extension_type(WkbType::new(Some(
            WkbMetadata::new(Some("OGC:CRS84"), None),
        ))),
        Field::new(
            "datetime",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        ),
        Field::new_list("links", link, false),
        Field::new_struct(
            "assets",
            vec![Field::new_struct("data", vec![text("href")], false)],
            false,
        ),
    ])
}

async fn backend(dir: &Path) -> Arc<dyn iceberg::Catalog> {
    CatalogLoader::from("sql")
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "local".into(),
            [
                (
                    "uri".into(),
                    format!("sqlite://{}/catalog.db?mode=rw", dir.display()),
                ),
                (
                    "warehouse".into(),
                    dir.join("warehouse").display().to_string(),
                ),
                ("sql.bind-style".into(), "QMark".into()),
            ]
            .into(),
        )
        .await
        .unwrap()
}

async fn reopen(dir: &Path) -> StacCatalog {
    StacCatalog::new(
        backend(dir).await,
        TableIdent::new(NamespaceIdent::new("icestac".into()), "catalog".into()),
    )
}

const CREATE: &[&str] = &[
    "table",
    "create",
    "scenes",
    "--name",
    "s2",
    "--schema-from",
    "input",
];

#[tokio::test]
async fn create_empty_table_from_each_encoding() {
    let schema = schema();
    for encoding in ["file", "stream", "parquet"] {
        let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
        let run = setup(dir.path());
        let file = File::create_new(dir.path().join("input")).unwrap();
        match encoding {
            "file" => FileWriter::try_new(file, &schema)
                .unwrap()
                .finish()
                .unwrap(),
            "stream" => {
                let mut stream = StreamWriter::try_new(file, &schema).unwrap();
                // A truncated next message must not be read during setup.
                std::io::Write::write_all(stream.get_mut(), &[255; 6]).unwrap();
            }
            _ => {
                ArrowWriter::try_new(file, Arc::new(schema.clone()), None)
                    .unwrap()
                    .close()
                    .unwrap();
            }
        }
        let mut args = CREATE.to_vec();
        if encoding == "file" {
            args.extend([
                "--partition",
                "identity:collection",
                "--partition",
                "month:datetime",
                "--sort",
                "datetime",
                "--sort",
                "id",
                "--property",
                "write.parquet.row-group-size-bytes=5767168",
            ]);
        }
        assert_eq!(
            success(run(&args)),
            json!({"collection":"scenes", "table":"s2"})
        );
        let table = reopen(dir.path()).await.item_table("scenes").await.unwrap();
        assert_eq!(table.identifier().name(), "s2");
        assert!(table.metadata().current_snapshot().is_none());
        let actual = table.current_schema_ref();
        assert_eq!(
            actual.as_struct(),
            item_schema(&schema).unwrap().as_struct()
        );
        assert_eq!(
            table
                .metadata()
                .properties()
                .get("write.parquet.row-group-size-bytes")
                .map(String::as_str),
            (encoding == "file").then_some("5767168")
        );
        let spec = table.metadata().default_partition_spec();
        let order = table.metadata().default_sort_order();
        if encoding == "file" {
            assert_eq!(
                spec.fields()
                    .iter()
                    .map(|f| f.transform)
                    .collect::<Vec<_>>(),
                [Transform::Identity, Transform::Month]
            );
            assert_eq!(
                order.fields.iter().map(|f| f.source_id).collect::<Vec<_>>(),
                ["datetime", "id"].map(|name| actual.field_by_name(name).unwrap().id)
            );
        } else {
            assert!(spec.is_unpartitioned());
            assert!(order.is_unsorted());
        }
    }
}

#[tokio::test]
async fn adopt_retained_table_after_link_commit_failure() {
    let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let run = setup(dir.path());
    let file = File::create_new(dir.path().join("input")).unwrap();
    FileWriter::try_new(file, &schema())
        .unwrap()
        .finish()
        .unwrap();
    let mut db = SqliteConnection::connect(&format!(
        "sqlite://{}/catalog.db?mode=rw",
        dir.path().display()
    ))
    .await
    .unwrap();
    db.execute("CREATE TRIGGER refuse_link BEFORE UPDATE ON iceberg_tables WHEN OLD.table_name = 'catalog' BEGIN SELECT RAISE(ABORT, 'private-marker'); END").await.unwrap();
    let failed = run(CREATE);
    let message = String::from_utf8_lossy(&failed.stderr);
    assert!(
        message.contains("scenes") && message.contains("s2"),
        "{failed:?}"
    );
    failure(failed, "link unconfirmed");
    db.execute("DROP TRIGGER refuse_link").await.unwrap();
    let get = || success(run(&["collection", "get", "scenes"]));
    assert!(
        !get()["links"]
            .as_array()
            .unwrap()
            .iter()
            .any(|l| l["rel"] == "items")
    );
    failure(run(CREATE), "table link");
    for _ in 0..2 {
        assert_eq!(
            success(run(&["table", "link", "scenes", "s2"])),
            json!({"collection":"scenes", "table":"s2"})
        );
    }
    let collection = get();
    let links: Vec<_> = collection["links"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|l| l["rel"] == "items")
        .collect();
    assert_eq!(links.len(), 1);
    assert_eq!(links[0]["href"], "./s2");
    assert_eq!(links[0]["type"], "application/x-apache-iceberg");
}

#[test]
fn reject_bad_schemas_and_keys_before_creating_a_table() {
    let dir = tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let run = setup(dir.path());
    let path = dir.path().join("input");
    for (bytes, expected) in [
        ("PAR1", "Parquet schema"),
        ("ARROW1", "IPC file schema"),
        ("", "IPC stream schema"),
    ] {
        fs::write(&path, bytes).unwrap();
        failure(run(CREATE), expected);
    }
    FileWriter::try_new(File::create(&path).unwrap(), &Schema::empty())
        .unwrap()
        .finish()
        .unwrap();
    failure(run(CREATE), "Item schema");
    FileWriter::try_new(File::create(&path).unwrap(), &schema())
        .unwrap()
        .finish()
        .unwrap();
    for (flag, key, expected) in [
        ("--property", "missing", "expected KEY=VALUE"),
        (
            "--property",
            "write.data.path=elsewhere",
            "only write.parquet",
        ),
        (
            "--property",
            "write.parquet.row-group-size-bytes=0",
            "positive byte count",
        ),
        (
            "--property",
            "write.parquet.row-group-size-bytes=2MB",
            "positive byte count",
        ),
        ("--sort", "missing", "unknown sort"),
        ("--partition", "bucket:id", "unsupported partition"),
        ("--partition", "year:id", "partition"),
    ] {
        let mut args = CREATE.to_vec();
        args.extend([flag, key]);
        failure(run(&args), expected);
    }
    failure(run(&["table", "link", "scenes", "s2"]), "table not found");
    success(run(CREATE));
}
