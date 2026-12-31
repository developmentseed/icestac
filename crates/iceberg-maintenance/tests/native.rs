//! Exercise native writes and lineage without an Item schema or a STAC dependency.
use arrow_array::{Int64Array, RecordBatch, cast::AsArray, types::Int64Type};
use arrow_cast::cast;
use arrow_schema::DataType;
use futures::TryStreamExt;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::LocalFsStorageFactory;
use iceberg_catalog_sql::{
    SQL_CATALOG_PROP_BIND_STYLE, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE, SqlBindStyle,
    SqlCatalog, SqlCatalogBuilder,
};
use std::path::Path;
mod recovery;
use iceberg::spec::*;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use iceberg_maintenance::{Attempt, Control, Limits, Outcome, Policy, compact_partition, plan};
use std::collections::HashMap;
use std::sync::Arc;

async fn rows(table: &Table) -> Vec<(i64, i64, i64)> {
    let mut batches = table
        .scan()
        .select(["n", "_row_id", "_last_updated_sequence_number"])
        .build()
        .unwrap()
        .to_arrow(Default::default())
        .await
        .unwrap();
    let mut rows = vec![];
    while let Some(b) = batches.try_next().await.unwrap() {
        let col = |name: &str| cast(b.column_by_name(name).unwrap(), &DataType::Int64).unwrap();
        let (a, b, c) = (
            col("n"),
            col("_row_id"),
            col("_last_updated_sequence_number"),
        );
        for ((x, y), z) in a
            .as_primitive::<Int64Type>()
            .iter()
            .zip(b.as_primitive::<Int64Type>().iter())
            .zip(c.as_primitive::<Int64Type>().iter())
        {
            rows.push((x.unwrap(), y.unwrap(), z.unwrap()));
        }
    }
    rows
}

async fn open(dir: &Path) -> SqlCatalog {
    SqlCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "native",
            HashMap::from([
                (SQL_CATALOG_PROP_WAREHOUSE.into(), dir.display().to_string()),
                (
                    SQL_CATALOG_PROP_URI.into(),
                    format!("sqlite://{}/catalog.db?mode=rwc", dir.display()),
                ),
                (
                    SQL_CATALOG_PROP_BIND_STYLE.into(),
                    SqlBindStyle::QMark.to_string(),
                ),
            ]),
        )
        .await
        .unwrap()
}

async fn seed(catalog: &dyn Catalog) -> Table {
    let mut table = create(catalog).await;
    for parity in 0..2 {
        table = append(catalog, &table, parity).await;
    }
    table
}

async fn create(catalog: &dyn Catalog) -> Table {
    let ns = NamespaceIdent::new(format!("maintenance_{}", uuid::Uuid::new_v4().simple()));
    catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
    let schema = Schema::builder()
        .with_fields([NestedField::required(1, "n", Type::Primitive(PrimitiveType::Long)).into()])
        .build()
        .unwrap();
    let sort = SortOrder {
        order_id: 1,
        fields: vec![SortField {
            source_id: 1,
            transform: Transform::Identity,
            direction: SortDirection::Descending,
            null_order: NullOrder::Last,
        }],
    };
    let creation = TableCreation::builder()
        .name("numbers".into())
        .schema(schema)
        .sort_order(sort)
        .format_version(FormatVersion::V3)
        .properties(HashMap::from([
            ("write.target-file-size-bytes".into(), "512".into()),
            ("write.parquet.row-group-size-bytes".into(), "8192".into()),
        ]))
        .build();
    catalog.create_table(&ns, creation).await.unwrap()
}

async fn append(catalog: &dyn Catalog, table: &Table, parity: i64) -> Table {
    append_values(
        catalog,
        table,
        parity,
        (0..4096).rev().map(|n| n * 2 + parity),
        true,
    )
    .await
}

async fn append_values(
    catalog: &dyn Catalog,
    table: &Table,
    parity: i64,
    values: impl Iterator<Item = i64>,
    bounds: bool,
) -> Table {
    let schema = table.current_schema_ref();
    let batch = RecordBatch::try_new(
        Arc::new(schema_to_arrow_schema(&schema).unwrap()),
        vec![Arc::new(Int64Array::from_iter_values(values))],
    )
    .unwrap();
    let builder =
        ParquetWriterBuilder::from_table_properties(&table.metadata().table_properties(), schema)
            .unwrap();
    let mut writer = builder
        .build(
            table
                .file_io()
                .new_output(format!(
                    "{}/data/input-{parity}.parquet",
                    table.metadata().location()
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    writer.write(&batch).await.unwrap();
    let mut builder = writer.close().await.unwrap().pop().unwrap();
    if !bounds {
        builder
            .lower_bounds(HashMap::new())
            .upper_bounds(HashMap::new());
    }
    let file = builder
        .content(DataContentType::Data)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .sort_order_id(1)
        .build()
        .unwrap();
    let tx = Transaction::new(table);
    tx.fast_append()
        .add_data_files([file])
        .apply(tx)
        .unwrap()
        .commit(catalog)
        .await
        .unwrap()
}

fn policy() -> Policy {
    Policy {
        binding: String::new(),
        limits: Limits {
            max_input_bytes: 1 << 24,
            max_files: 100,
            sort_memory_bytes: 8 << 20,
            spill_bytes: 16 << 20,
        },
    }
}

#[tokio::test]
async fn missing_bounds_and_touching_keys_need_no_sort_or_output() {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let sql = open(dir.path()).await;
    let mut table = create(&sql).await;
    for i in 0..2 {
        table = append_values(&sql, &table, i, (i * 4096..=i * 4096 + 4096).rev(), false).await;
    }
    let mut policy = policy();
    policy.limits.sort_memory_bytes = 1;
    let control = Control::default();
    let inv = plan(&table, None, &policy, &control).await.unwrap();
    let d = &inv.partitions[0];
    assert_eq!((d.order, d.small_files), ("needs_order_check", 0));
    let r = compact_partition(
        &sql,
        &table,
        &policy,
        Attempt {
            work_id: "touching",
            plan_id: d.plan_id.as_deref().unwrap(),
            key: &d.key,
            scratch_root: Some(dir.path()),
            control: &control,
        },
    )
    .await;
    assert!(matches!(r.outcome, Outcome::AlreadyOrdered), "{r:?}");
    assert_eq!(r.output_files, 0);
    assert_eq!(
        sql.load_table(table.identifier()).await.unwrap().metadata(),
        table.metadata()
    );
}

#[tokio::test]
async fn stop_before_scan_when_deadline_or_scratch_is_insufficient() {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let sql = open(dir.path()).await;
    let t = seed(&sql).await;
    let mut p = policy();
    p.limits.spill_bytes = u64::MAX;
    let inv = plan(&t, None, &p, &Control::default()).await.unwrap();
    let d = &inv.partitions[0];
    let deadline = Control {
        deadline: Some(std::time::Instant::now()),
        reserve: std::time::Duration::from_secs(1),
        ..Default::default()
    };
    assert!(plan(&t, None, &p, &deadline).await.is_err());
    for (control, expected) in [
        (deadline, "deadline reserve"),
        (Control::default(), "insufficient free scratch"),
    ] {
        let r = compact_partition(
            &sql,
            &t,
            &p,
            Attempt {
                work_id: "limited",
                plan_id: d.plan_id.as_deref().unwrap(),
                key: &d.key,
                scratch_root: Some(dir.path()),
                control: &control,
            },
        )
        .await;
        assert!(
            matches!(r.outcome,Outcome::Deferred{reason} if reason==expected),
            "{r:?}"
        );
        assert_eq!(r.output_files, 0);
    }
    assert_eq!(
        sql.load_table(t.identifier()).await.unwrap().metadata(),
        t.metadata()
    );
}

#[tokio::test]
async fn size_only_rewrite_with_no_reduction_discards_outputs() {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let catalog = open(dir.path()).await;
    let mut table = create(&catalog).await;
    for i in 0..2 {
        table = append_values(&catalog, &table, i, std::iter::repeat_n(i, 16384), true).await;
    }
    let data = Path::new(table.metadata().location()).join("data");
    let max_input = std::fs::read_dir(&data)
        .unwrap()
        .map(|e| e.unwrap().metadata().unwrap().len())
        .max()
        .unwrap();
    // The inputs are compact constant runs. Explicit row lineage and a less
    // compact output encoding force the rewrite to roll, without any overlap.
    let tx = Transaction::new(&table);
    let table = tx
        .update_table_properties()
        .set(
            "write.target-file-size-bytes".into(),
            (max_input * 2 + 1).to_string(),
        )
        .set(
            "write.parquet.compression-codec".into(),
            "uncompressed".into(),
        )
        .apply(tx)
        .unwrap()
        .commit(&catalog)
        .await
        .unwrap();
    std::fs::write(data.join("unrelated.orphan"), b"leave me").unwrap();
    let files = || {
        std::fs::read_dir(&data)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (e.file_name(), std::fs::read(e.path()).unwrap())
            })
            .collect::<HashMap<_, _>>()
    };
    let before = files();
    let mut p = policy();
    let control = Control::default();
    p.limits.max_files = 1;
    let capped = plan(&table, None, &p, &control).await.unwrap();
    let d = &capped.partitions[0];
    assert_eq!((d.files, d.small_files, d.reason), (2, 2, "deferred"));
    assert!(d.plan_id.is_none());
    p.limits.max_files = 2;
    let inv = plan(&table, None, &p, &control).await.unwrap();
    let d = &inv.partitions[0];
    assert_eq!((d.small_files, d.order), (2, "disjoint"));
    let r = compact_partition(
        &catalog,
        &table,
        &p,
        Attempt {
            work_id: "no-reduction",
            plan_id: d.plan_id.as_deref().unwrap(),
            key: &d.key,
            scratch_root: Some(dir.path()),
            control: &control,
        },
    )
    .await;
    assert!(matches!(r.outcome, Outcome::NoReduction), "{r:?}");
    assert!(r.output_files >= d.files);
    assert_eq!(r.cleanup_failures, 0);
    assert_eq!(files(), before);
    assert_eq!(
        catalog
            .load_table(table.identifier())
            .await
            .unwrap()
            .metadata(),
        table.metadata()
    );
}

#[tokio::test]
async fn late_input_failure_removes_partial_output_and_keeps_original_files() {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let catalog = open(dir.path()).await;
    let table = seed(&catalog).await;
    let data = Path::new(table.metadata().location()).join("data");
    let p = policy();
    let control = Control::default();
    let inv = plan(&table, None, &p, &control).await.unwrap();
    let d = &inv.partitions[0];
    // The companion processes input-0 first. Its rows can reach the output
    // writer before the read of input-1 fails and closes the stream.
    let missing = data.join("input-1.parquet");
    let saved = dir.path().join("saved-input.parquet");
    std::fs::rename(&missing, &saved).unwrap();
    std::fs::write(data.join("unrelated.orphan"), b"leave me").unwrap();
    let files = || {
        std::fs::read_dir(&data)
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (e.file_name(), std::fs::read(e.path()).unwrap())
            })
            .collect::<HashMap<_, _>>()
    };
    let before = files();
    let r = compact_partition(
        &catalog,
        &table,
        &p,
        Attempt {
            work_id: "late-read-failure",
            plan_id: d.plan_id.as_deref().unwrap(),
            key: &d.key,
            scratch_root: Some(dir.path()),
            control: &control,
        },
    )
    .await;
    assert!(
        matches!(&r.outcome, Outcome::Rejected { reason } if reason.contains("input-1.parquet")),
        "{r:?}"
    );
    assert_eq!(r.cleanup_failures, 0);
    assert_eq!(files(), before);
    assert_eq!(
        catalog
            .load_table(table.identifier())
            .await
            .unwrap()
            .metadata(),
        table.metadata()
    );
    std::fs::rename(saved, missing).unwrap();
    assert_eq!(rows(&table).await.len(), 8192);
}

#[tokio::test]
async fn repair_descending_intervals_without_a_size_trigger() {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let catalog = open(dir.path()).await;
    let table = seed(&catalog).await;
    let policy = policy();
    let control = Control::default();
    let inv = plan(&table, None, &policy, &control).await.unwrap();
    let d = &inv.partitions[0];
    assert_eq!((d.small_files, d.order), (0, "overlap"));
    let mut expected = rows(&table).await;
    expected.sort_unstable();
    let report = compact_partition(
        &catalog,
        &table,
        &policy,
        Attempt {
            work_id: "one",
            plan_id: d.plan_id.as_deref().unwrap(),
            control: &control,
            scratch_root: Some(dir.path()),
            key: &d.key,
        },
    )
    .await;
    assert!(
        matches!(report.outcome, Outcome::Committed { .. }),
        "{report:?}"
    );
    assert!(report.output_files >= 2, "expected rollover: {report:?}");
    let after = catalog.load_table(table.identifier()).await.unwrap();
    let head = after.metadata().current_snapshot().unwrap();
    let reader = after.manifest_reader();
    for entry in after
        .manifest_list_reader(head)
        .load()
        .await
        .unwrap()
        .entries()
    {
        let manifest = reader.read(entry).await.unwrap();
        for live in manifest.entries().iter().filter(|e| e.is_alive()) {
            assert_eq!(
                live.sequence_number(),
                Some(
                    table
                        .metadata()
                        .current_snapshot()
                        .unwrap()
                        .sequence_number()
                )
            );
            assert_eq!(live.file_sequence_number, Some(head.sequence_number()));
            assert_eq!(live.data_file().sort_order_id(), Some(1));
        }
    }
    let mut actual = rows(&after).await;
    actual.sort_unstable();
    assert_eq!(actual, expected);
    let mut historical = rows(&table).await;
    historical.sort_unstable();
    assert_eq!(historical, expected);
    let rerun = plan(&after, None, &policy, &control).await.unwrap();
    assert_eq!(rerun.partitions[0].reason, "skip");
}
