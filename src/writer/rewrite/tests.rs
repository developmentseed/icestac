use std::cell::Cell;
use std::collections::HashMap;
use std::fs::{self, File};
use std::path::PathBuf;

use arrow_array::{LargeBinaryArray, ListArray, StructArray, new_empty_array, new_null_array};
use arrow_buffer::OffsetBuffer;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{Field, Schema, TimeUnit};
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    DataFileBuilder, Literal, ManifestFile, ManifestListWriter, ManifestWriterBuilder, NullOrder,
    Operation, PartitionSpec, Snapshot, SortDirection, SortField, Summary, TableMetadata,
    Transform,
};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, Runtime, TableCreation};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet_geospatial::{WkbMetadata, WkbType};
use tempfile::TempDir;

use super::*;

async fn preflight<'a>(
    table: &'a Table,
    requested: &TableIdent,
    check: &dyn Fn() -> Result<()>,
) -> Result<RewriteBase<'a>> {
    inspect(table, requested, check, |_| {}).await
}

#[derive(Debug)]
struct Staging {
    outcome: Result<Staged>,
    paths: Vec<String>,
}

impl RewriteBase<'_> {
    async fn stage(
        &self,
        scratch: &mut Scratch,
        mode: WriteMode,
        limits: WriterLimits,
        check: &dyn Fn() -> Result<()>,
    ) -> Staging {
        let paths = Arc::default();
        let outcome = self.stage_files(scratch, mode, limits, check, &paths).await;
        let paths = Arc::try_unwrap(paths).unwrap().into_inner().unwrap();
        Staging { outcome, paths }
    }
}
use crate::item_schema;

const POINT: &[u8] = &[
    1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0, 0, 0, 0, 0, 64,
];

struct Fixture {
    _root: TempDir,
    scratch: PathBuf,
    catalog: MemoryCatalog,
    table: Table,
}

impl Fixture {
    async fn new(version: FormatVersion, properties: &[(&str, &str)]) -> Self {
        let root = TempDir::new_in(std::env::current_dir().unwrap()).unwrap();
        let scratch = root.path().join("scratch");
        fs::create_dir(&scratch).unwrap();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "rewrite-test",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.into(),
                    root.path().join("warehouse").display().to_string(),
                )]),
            )
            .await
            .unwrap();
        let namespace = NamespaceIdent::new("stac".into());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        let producer = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("type", DataType::Utf8, false),
            Field::new("collection", DataType::Utf8, false),
            Field::new("geometry", DataType::Binary, true).with_extension_type(WkbType::new(Some(
                WkbMetadata::new(Some("OGC:CRS84"), None),
            ))),
            Field::new(
                "datetime",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new_list(
                "links",
                Field::new_struct(
                    "item",
                    vec![
                        Field::new("href", DataType::Utf8, false),
                        Field::new("rel", DataType::Utf8, false),
                    ],
                    false,
                ),
                false,
            ),
            Field::new_struct(
                "assets",
                vec![Field::new("href", DataType::Utf8, false)],
                false,
            ),
            Field::new("title", DataType::Utf8, true),
        ]);
        let mut storage = item_schema(&producer).unwrap();
        if version == FormatVersion::V2 {
            // Native geometry was introduced in v3. A pre-v3 manifest fixture
            // only needs the other publisher columns to test missing lineage.
            storage = iceberg::spec::Schema::builder()
                .with_fields(
                    storage
                        .as_struct()
                        .fields()
                        .iter()
                        .filter(|f| f.name != "geometry")
                        .cloned(),
                )
                .with_identifier_field_ids(storage.identifier_field_ids())
                .build()
                .unwrap();
        }
        let table = catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("example.v1".into())
                    .schema(storage)
                    .format_version(version)
                    .properties(
                        properties
                            .iter()
                            .map(|(k, v)| (k.to_string(), v.to_string())),
                    )
                    .build(),
            )
            .await
            .unwrap();
        Self {
            _root: root,
            scratch,
            catalog,
            table,
        }
    }

    fn batch(&self, rows: &[(&str, &str)]) -> RecordBatch {
        let schema =
            Arc::new(schema_to_arrow_schema(self.table.metadata().current_schema()).unwrap());
        let n = rows.len();
        let columns = schema
            .fields()
            .iter()
            .map(|f| -> ArrayRef {
                match f.name().as_str() {
                    "id" => Arc::new(StringArray::from_iter_values(
                        rows.iter().map(|(id, _)| *id),
                    )),
                    "type" => Arc::new(StringArray::from(vec!["Feature"; n])),
                    "collection" => {
                        Arc::new(StringArray::from(vec![self.table.identifier().name(); n]))
                    }
                    "geometry" => Arc::new(LargeBinaryArray::from(vec![POINT; n])),
                    "datetime" => new_null_array(f.data_type(), n),
                    "links" => {
                        let DataType::List(element) = f.data_type() else {
                            unreachable!()
                        };
                        Arc::new(ListArray::new(
                            element.clone(),
                            OffsetBuffer::from_lengths(vec![0; n]),
                            new_empty_array(element.data_type()),
                            None,
                        ))
                    }
                    "assets" => {
                        let DataType::Struct(fields) = f.data_type() else {
                            unreachable!()
                        };
                        let assets = StringArray::from_iter_values(
                            rows.iter().map(|(id, title)| format!("{id}-{title}.tif")),
                        );
                        Arc::new(StructArray::new(
                            fields.clone(),
                            vec![Arc::new(assets)],
                            None,
                        ))
                    }
                    "title" => Arc::new(StringArray::from_iter_values(
                        rows.iter().map(|(_, title)| *title),
                    )),
                    other => panic!("unexpected field {other}"),
                }
            })
            .collect();
        RecordBatch::try_new(schema, columns).unwrap()
    }

    async fn data_file(&self, name: &str, rows: &[(&str, &str)]) -> DataFile {
        let table = &self.table;
        let parquet = ParquetWriterBuilder::from_table_properties(
            &table.metadata().table_properties(),
            table.current_schema_ref(),
        )
        .unwrap();
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            parquet,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata()).unwrap(),
            DefaultFileNameGenerator::new(name.into(), None, DataFileFormat::Parquet),
        );
        let mut writer = DataFileWriterBuilder::new(rolling)
            .build(None)
            .await
            .unwrap();
        writer.write(self.batch(rows)).await.unwrap();
        let mut files = writer.close().await.unwrap();
        assert_eq!(files.len(), 1);
        files.remove(0)
    }

    async fn append(&self, files: Vec<DataFile>) -> Table {
        let txn = Transaction::new(&self.table);
        txn.fast_append()
            .add_data_files(files)
            .apply(txn)
            .unwrap()
            .commit(&self.catalog)
            .await
            .unwrap()
    }

    fn spool(&self, batches: &[&[(&str, &str)]]) -> Scratch {
        let schema = self.batch(&[]).schema();
        let mut scratch = Scratch::new(&self.scratch, schema).unwrap();
        for rows in batches {
            scratch.push(&self.batch(rows)).unwrap();
        }
        scratch.finish().unwrap();
        scratch
    }

    fn with_metadata(&self, metadata: TableMetadata) -> Table {
        Table::builder()
            .identifier(self.table.identifier().clone())
            .metadata_location(self.table.metadata_location().unwrap())
            .file_io(self.table.file_io().clone())
            .runtime(Runtime::current())
            .metadata(metadata)
            .build()
            .unwrap()
    }

    async fn with_manifest(
        &self,
        manifest: ManifestFile,
        metadata: TableMetadata,
        row_count: u64,
    ) -> Table {
        let path = format!("{}/metadata/base-list.avro", metadata.location());
        let file = self
            .table
            .file_io()
            .new_output(&path)
            .unwrap()
            .writer()
            .await
            .unwrap();
        let mut list = ManifestListWriter::v3(file, 1, None, 1, Some(0));
        list.add_manifests([manifest].into_iter()).unwrap();
        list.close().await.unwrap();
        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(metadata.last_updated_ms())
            .with_manifest_list(path)
            .with_row_range(0, row_count)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();
        let result = metadata
            .into_builder(None)
            .set_branch_snapshot(snapshot, "main")
            .unwrap()
            .build()
            .unwrap();
        self.with_metadata(result.metadata)
    }
}

fn no_cancel() -> Result<()> {
    Ok(())
}

fn physical_output(files: &[DataFile]) -> HashMap<String, RecordBatch> {
    let mut rows = HashMap::new();
    for file in files {
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(file.file_path()).unwrap())
                .unwrap()
                .build()
                .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            for (i, id) in item_ids(&batch).unwrap().iter().enumerate() {
                assert!(
                    rows.insert(id.unwrap().to_owned(), batch.slice(i, 1))
                        .is_none()
                );
            }
        }
    }
    rows
}

fn lineage(batch: &RecordBatch) -> (Option<i64>, Option<i64>) {
    (
        longs(batch, RESERVED_COL_NAME_ROW_ID)
            .unwrap()
            .iter()
            .next()
            .unwrap(),
        longs(batch, RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER)
            .unwrap()
            .iter()
            .next()
            .unwrap(),
    )
}

#[tokio::test]
async fn snapshotless_stages_only_inherits_and_uses_new_names_each_attempt() {
    // The target below rolls every nonempty batch; this checks all exact paths, not just the last.
    let fx = Fixture::new(FormatVersion::V3, &[("write.target-file-size-bytes", "1")]).await;
    let base = preflight(&fx.table, fx.table.identifier(), &no_cancel)
        .await
        .unwrap();
    let mut previous = Vec::new();
    for _ in 0..2 {
        let mut spool = fx.spool(&[&[("a", "first")], &[("b", "second")]]);
        let staged = base
            .stage(
                &mut spool,
                WriteMode::Upsert,
                WriterLimits::default(),
                &no_cancel,
            )
            .await;
        let output = staged.outcome.unwrap();
        assert_eq!((output.inserted, output.replaced), (2, 0));
        assert!(output.removals.is_empty());
        assert_eq!(staged.paths.len(), 2);
        assert!(staged.paths.iter().all(|path| !previous.contains(path)));
        assert!(
            physical_output(&output.additions)
                .values()
                .all(|b| lineage(b) == (None, None))
        );
        spool.close().unwrap();
        previous = staged.paths;
    }
    assert!(
        fx.catalog
            .load_table(fx.table.identifier())
            .await
            .unwrap()
            .metadata()
            .current_snapshot_id()
            .is_none()
    );
}

#[tokio::test]
async fn mixed_rewrite_removes_exact_files_and_preserves_survivor_payload_and_lineage() {
    let fx = Fixture::new(FormatVersion::V3, &[]).await;
    let left = fx
        .data_file("left", &[("a", "old"), ("b", "neighbor")])
        .await;
    let middle = fx.data_file("middle", &[("d", "other replacement")]).await;
    let right = fx.data_file("right", &[("c", "untouched")]).await;
    let files = [left, middle, right];
    let original: Vec<_> = files
        .iter()
        .map(|file| fs::read(file.file_path()).unwrap())
        .collect();
    let table = fx.append(files.to_vec()).await;
    let mut original_batches = table
        .scan()
        .select([
            "id",
            RESERVED_COL_NAME_ROW_ID,
            RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
        ])
        .build()
        .unwrap()
        .to_arrow(scan_options())
        .await
        .unwrap();
    let mut old_lineage = HashMap::new();
    while let Some(batch) = original_batches.try_next().await.unwrap() {
        let sequences = cast(
            column(&batch, RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER).unwrap(),
            &DataType::Int64,
        )
        .unwrap();
        for (i, id) in item_ids(&batch).unwrap().iter().enumerate() {
            old_lineage.insert(
                id.unwrap().to_owned(),
                (
                    Some(longs(&batch, RESERVED_COL_NAME_ROW_ID).unwrap().value(i)),
                    Some(sequences.as_primitive::<Int64Type>().value(i)),
                ),
            );
        }
    }
    let base = preflight(&table, table.identifier(), &no_cancel)
        .await
        .unwrap();
    let mut spool = fx.spool(&[&[("a", "new"), ("d", "new too")], &[("e", "insert")]]);
    let staged = base
        .stage(
            &mut spool,
            WriteMode::Upsert,
            WriterLimits::default(),
            &no_cancel,
        )
        .await;
    let output = staged.outcome.unwrap();
    assert_eq!((output.inserted, output.replaced), (1, 2));
    assert_eq!(output.removals.len(), 2);
    let manifest_list = table
        .manifest_list_reader(table.metadata().current_snapshot().unwrap())
        .load()
        .await
        .unwrap();
    for manifest in manifest_list.entries() {
        let reader = table.manifest_reader().read(manifest).await.unwrap();
        for entry in reader.entries() {
            let file = entry.data_file();
            assert_eq!(
                output.removals.contains(file),
                file.file_path() != files[2].file_path()
            );
        }
    }
    let rows = physical_output(&output.additions);
    assert_eq!(rows.len(), 4);
    assert_eq!(lineage(&rows["b"]), old_lineage["b"]);
    assert_eq!(lineage(&rows["a"]), (old_lineage["a"].0, None));
    assert_eq!(lineage(&rows["d"]), (old_lineage["d"].0, None));
    assert_eq!(lineage(&rows["e"]), (None, None));
    for (id, title) in [
        ("a", "new"),
        ("b", "neighbor"),
        ("d", "new too"),
        ("e", "insert"),
    ] {
        let expected = fx.batch(&[(id, title)]);
        for (field, array) in expected.schema().fields().iter().zip(expected.columns()) {
            assert_eq!(
                column(&rows[id], field.name()).unwrap(),
                array,
                "{} for {id}",
                field.name()
            );
        }
    }
    for (file, old) in files.iter().zip(original) {
        assert_eq!(fs::read(file.file_path()).unwrap(), old);
    }
    spool.close().unwrap();
}

#[tokio::test]
async fn populated_insert_only_does_not_remove_and_all_replaced_emits_only_replay() {
    let fx = Fixture::new(FormatVersion::V3, &[]).await;
    let old = fx.data_file("old", &[("a", "old"), ("b", "old")]).await;
    let table = fx.append(vec![old.clone()]).await;
    let base = preflight(&table, table.identifier(), &no_cancel)
        .await
        .unwrap();
    for (input, counts) in [
        (&[("c", "new")][..], (1, 0)),
        (&[("a", "new"), ("b", "new")][..], (0, 2)),
    ] {
        let mut spool = fx.spool(&[input]);
        let output = base
            .stage(
                &mut spool,
                WriteMode::Upsert,
                WriterLimits::default(),
                &no_cancel,
            )
            .await
            .outcome
            .unwrap();
        assert_eq!((output.inserted, output.replaced), counts);
        assert_eq!(output.removals.len(), usize::from(counts.1 > 0));
        assert_eq!(physical_output(&output.additions).len(), input.len());
        spool.close().unwrap();
    }
}

#[tokio::test]
async fn identical_live_ids_in_different_files_fail_before_staging() {
    let fx = Fixture::new(FormatVersion::V3, &[]).await;
    let first = fx.data_file("one", &[("a", "first")]).await;
    let second = fx.data_file("two", &[("a", "second")]).await;
    let table = fx.append(vec![first, second]).await;
    let base = preflight(&table, table.identifier(), &no_cancel)
        .await
        .unwrap();
    let mut spool = fx.spool(&[&[("new", "not matched"), ("a", "replacement")]]);
    let staged = base
        .stage(
            &mut spool,
            WriteMode::Upsert,
            WriterLimits::default(),
            &no_cancel,
        )
        .await;
    assert!(matches!(
        staged.outcome,
        Err(Error::DuplicateLiveMatch { input_row: 1, .. })
    ));
    assert!(staged.paths.is_empty());
    spool.close().unwrap();
}

#[tokio::test]
async fn live_match_without_row_id_fails_closed() {
    let fx = Fixture::new(FormatVersion::V2, &[]).await;
    let file = fx.data_file("pre-v3", &[("a", "old")]).await;
    let table = fx.append(vec![file]).await;
    let upgraded = table
        .metadata()
        .clone()
        .into_builder(None)
        .upgrade_format_version(FormatVersion::V3)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let table = fx.with_metadata(upgraded);
    let base = preflight(&table, table.identifier(), &no_cancel)
        .await
        .unwrap();
    let mut spool = fx.spool(&[&[("a", "replacement")]]);
    let staged = base
        .stage(
            &mut spool,
            WriteMode::Upsert,
            WriterLimits::default(),
            &no_cancel,
        )
        .await;
    assert!(matches!(
        staged.outcome,
        Err(Error::RewriteCoverage {
            reason: "missing or invalid matched row ID",
            ..
        })
    ));
    assert!(staged.paths.is_empty());
    spool.close().unwrap();
}

#[tokio::test]
async fn cancellation_after_rollover_returns_all_paths_and_closes_the_writer() {
    let fx = Fixture::new(FormatVersion::V3, &[("write.target-file-size-bytes", "1")]).await;
    let base = preflight(&fx.table, fx.table.identifier(), &no_cancel)
        .await
        .unwrap();
    let data = PathBuf::from(fx.table.metadata().location()).join("data");
    let cancelled = Cell::new(false);
    let check = || {
        if cancelled.get() || fs::read_dir(&data).is_ok_and(|paths| paths.count() == 2) {
            cancelled.set(true);
            Err(Error::AttemptCancelled)
        } else {
            Ok(())
        }
    };
    let mut spool = fx.spool(&[&[("a", "first")], &[("b", "second")], &[("c", "third")]]);
    let staged = base
        .stage(
            &mut spool,
            WriteMode::Upsert,
            WriterLimits::default(),
            &check,
        )
        .await;
    assert!(cancelled.get());
    assert!(matches!(staged.outcome, Err(Error::AttemptCancelled)));
    assert_eq!(staged.paths.len(), 2);
    for path in staged.paths {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 1);
    }
    spool.close().unwrap();
}

#[tokio::test]
async fn late_replay_error_returns_the_partial_output_path_without_publication() {
    let fx = Fixture::new(FormatVersion::V3, &[]).await;
    let base = preflight(&fx.table, fx.table.identifier(), &no_cancel)
        .await
        .unwrap();
    let mut spool = fx.spool(&[&[("a", "first")], &[("b", "second")]]);
    let first = fx.batch(&[("a", "first")]);
    // Replace the finished IPC with a well-formed but shortened stream, so the
    // writer sees one real batch before replay detects the mismatched count.
    let mut ipc = StreamWriter::try_new(
        File::create(spool.path().join("rows.arrow")).unwrap(),
        first.schema_ref(),
    )
    .unwrap();
    ipc.write(&first).unwrap();
    ipc.finish().unwrap();
    drop(ipc);
    let staged = base
        .stage(
            &mut spool,
            WriteMode::Upsert,
            WriterLimits::default(),
            &no_cancel,
        )
        .await;
    assert!(matches!(
        staged.outcome,
        Err(Error::RewriteCoverage {
            reason: "IPC replay row count differs from index",
            ..
        })
    ));
    let [path]: [String; 1] = staged.paths.try_into().unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 1);
    assert!(
        fx.catalog
            .load_table(fx.table.identifier())
            .await
            .unwrap()
            .metadata()
            .current_snapshot_id()
            .is_none()
    );
    spool.close().unwrap();
}

#[tokio::test]
async fn staging_uses_the_nonzero_default_spec_with_void_fields() {
    let fx = Fixture::new(FormatVersion::V3, &[]).await;
    let spec = PartitionSpec::builder(fx.table.current_schema_ref())
        .with_spec_id(1)
        .add_partition_field("id", "old_id", Transform::Void)
        .unwrap()
        .build()
        .unwrap();
    let metadata = fx
        .table
        .metadata()
        .clone()
        .into_builder(None)
        .add_default_partition_spec(spec.into_unbound())
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    assert_eq!(metadata.default_partition_spec_id(), 1);
    let table = fx.with_metadata(metadata);
    let base = preflight(&table, table.identifier(), &no_cancel)
        .await
        .unwrap();
    let mut spool = fx.spool(&[&[("a", "first")]]);
    let staged = base
        .stage(
            &mut spool,
            WriteMode::Upsert,
            WriterLimits::default(),
            &no_cancel,
        )
        .await
        .outcome
        .unwrap();
    assert_eq!(staged.additions.len(), 1);
    assert_eq!(staged.additions[0].partition().fields(), &[None]);
    spool.close().unwrap();
}

#[tokio::test]
async fn split_tasks_cover_one_file_once_even_when_read_out_of_order() {
    let fx = Fixture::new(
        FormatVersion::V3,
        &[("write.parquet.row-group-size-bytes", "1")],
    )
    .await;
    let ids: Vec<_> = (0..1025).map(|i| format!("id-{i}")).collect();
    let rows: Vec<_> = ids.iter().map(|id| (id.as_str(), "old")).collect();
    let source = fx.data_file("split", &rows).await;
    let table = fx.append(vec![source.clone()]).await;
    let base = preflight(&table, table.identifier(), &no_cancel)
        .await
        .unwrap();
    let physical = table
        .current_schema_ref()
        .as_ref()
        .clone()
        .into_builder()
        .with_fields([
            row_id_field().clone(),
            last_updated_sequence_number_field().clone(),
        ])
        .build()
        .unwrap();
    let layout = Arc::new(schema_to_arrow_schema(&physical).unwrap());
    let scan = table
        .scan()
        .select(
            layout
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .chain([RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS]),
        )
        .build()
        .unwrap();
    let [whole]: [FileScanTask; 1] = scan
        .plan_files()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .try_into()
        .unwrap();
    let offsets = whole.split_offsets().unwrap();
    assert!(
        offsets.len() > 1,
        "expected a fixture with multiple Parquet row groups"
    );
    let boundary = offsets[1];
    let size = whole.file_size_in_bytes();
    let split = |start, length| {
        FileScanTask::builder()
            .with_start(start)
            .with_length(length)
            .with_file_size_in_bytes(size)
            .with_first_row_id(whole.first_row_id())
            .with_data_sequence_number(whole.data_sequence_number())
            .with_data_file_path(whole.data_file_path().to_owned())
            .with_data_file_format(whole.data_file_format())
            .with_schema(whole.schema_ref())
            .with_project_field_ids(whole.project_field_ids().to_vec())
            .with_case_sensitive(true)
            .build()
    };
    let mut scratch = fx.spool(&[&[("id-0", "new")]]);
    assert_eq!(
        scratch
            .record_matches(
                [(Some("id-0"), Some(source.file_path()), whole.first_row_id())].into_iter(),
                &no_cancel
            )
            .unwrap(),
        1
    );
    assert!(
        scratch
            .register_removal(source.file_path(), source.record_count())
            .unwrap()
    );
    let builder = ParquetWriterBuilder::from_table_properties(
        &table.metadata().table_properties(),
        Arc::new(physical),
    )
    .unwrap();
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        TrackedParquet {
            parquet: builder,
            paths: Arc::default(),
        },
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new("fixture-survivors".into(), None, DataFileFormat::Parquet),
    );
    let mut writer = PartitionWriter::new(&table, rolling);
    let tasks = Box::pin(stream::iter([
        split(boundary, size - boundary),
        split(0, boundary),
    ]));
    let count = base
        .rewrite_survivors(
            &mut Source::Post(&mut scratch),
            tasks,
            &layout,
            &mut BatchSink::Direct(&mut writer),
            &no_cancel,
        )
        .await
        .unwrap();
    let files = writer.close().await.unwrap();
    scratch.verify_removals(&no_cancel).unwrap();
    assert_eq!(count, 1024);
    let rows = physical_output(&files);
    for (i, id) in ids.iter().enumerate().skip(1) {
        assert_eq!(
            lineage(&rows[id]),
            (
                Some(whole.first_row_id().unwrap() + i64::try_from(i).unwrap()),
                whole.data_sequence_number()
            )
        );
    }
    assert!(!rows.contains_key("id-0"));
    scratch.close().unwrap();
}

#[tokio::test]
async fn preflight_retains_source_when_a_manifest_is_missing() {
    let fx = Fixture::new(FormatVersion::V3, &[]).await;
    let file = fx.data_file("old", &[("a", "old")]).await;
    let table = fx.append(vec![file]).await;
    let manifests = table
        .manifest_list_reader(table.metadata().current_snapshot().unwrap())
        .load()
        .await
        .unwrap();
    fs::remove_file(&manifests.entries()[0].manifest_path).unwrap();
    // Reload so preflight cannot read the metadata from the fixture's manifest cache.
    let table = fx.with_metadata(table.metadata().clone());
    let error = preflight(&table, table.identifier(), &no_cancel)
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::RewriteIceberg { operation: "read base manifest", source }
        if std::error::Error::source(source.as_ref()).is_some())
    );
}

#[tokio::test]
async fn preflight_rejects_live_partitioned_file_after_default_reverts() {
    let fx = Fixture::new(FormatVersion::V3, &[]).await;
    let schema = fx.table.current_schema_ref();
    let old_spec = PartitionSpec::builder(schema.clone())
        .with_spec_id(1)
        .add_partition_field("id", "by_id", Transform::Identity)
        .unwrap()
        .build()
        .unwrap();
    let metadata = fx
        .table
        .metadata()
        .clone()
        .into_builder(None)
        .add_partition_spec(old_spec.clone().into_unbound())
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    assert!(metadata.default_partition_spec().is_unpartitioned());
    let path = format!("{}/metadata/partitioned.avro", metadata.location());
    let mut writer = ManifestWriterBuilder::new(
        fx.table.file_io().new_output(path).unwrap(),
        Some(1),
        schema,
        old_spec,
    )
    .build_v3_data();
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path("not-opened.parquet".into())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::from_iter([Some(Literal::string("a"))]))
        .partition_spec_id(1)
        .record_count(1)
        .file_size_in_bytes(4096)
        .build()
        .unwrap();
    writer.add_file(file, 1).unwrap();
    let table = fx
        .with_manifest(writer.write_manifest_file().await.unwrap(), metadata, 1)
        .await;
    let error = preflight(&table, table.identifier(), &no_cancel)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::UnsupportedLayout {
            reason: "live file uses a different or unknown partition spec",
            ..
        }
    ));
}

#[tokio::test]
async fn preflight_rejects_nonzero_sort_id_even_when_no_longer_default_or_defined() {
    for known in [false, true] {
        let fx = Fixture::new(FormatVersion::V3, &[]).await;
        let schema = fx.table.current_schema_ref();
        let mut metadata = fx.table.metadata().clone().into_builder(None);
        let sort_id = 1;
        if known {
            let field = SortField::builder()
                .source_id(schema.field_by_name("id").unwrap().id)
                .transform(Transform::Identity)
                .direction(SortDirection::Ascending)
                .null_order(NullOrder::First)
                .build();
            let old_order = SortOrder::builder()
                .with_order_id(sort_id.into())
                .with_sort_field(field)
                .build(&schema)
                .unwrap();
            metadata = metadata.add_sort_order(old_order).unwrap();
        }
        let metadata = metadata.build().unwrap().metadata;
        assert!(metadata.default_sort_order().is_unsorted());
        let path = format!("{}/metadata/sorted.avro", metadata.location());
        let mut writer = ManifestWriterBuilder::new(
            fx.table.file_io().new_output(path).unwrap(),
            Some(1),
            schema,
            metadata.default_partition_spec().as_ref().clone(),
        )
        .build_v3_data();
        let file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("not-opened.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .record_count(1)
            .file_size_in_bytes(4096)
            .sort_order_id(sort_id)
            .build()
            .unwrap();
        writer.add_file(file, 1).unwrap();
        let table = fx
            .with_manifest(writer.write_manifest_file().await.unwrap(), metadata, 1)
            .await;
        let error = preflight(&table, table.identifier(), &no_cancel)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::UnsupportedLayout {
                reason: "live file uses a different or unknown sort order",
                ..
            }
        ));
    }
}

#[tokio::test]
async fn preflight_checks_delete_entries_not_only_the_manifest_summary() {
    for live in [false, true] {
        let fx = Fixture::new(FormatVersion::V3, &[]).await;
        let metadata = fx.table.metadata().clone();
        let path = format!("{}/metadata/deletes.avro", metadata.location());
        let schema = fx.table.current_schema_ref();
        let file = DataFileBuilder::default()
            .content(DataContentType::EqualityDeletes)
            .file_path("not-opened.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .record_count(1)
            .file_size_in_bytes(4096)
            .equality_ids(Some(vec![schema.field_by_name("id").unwrap().id]))
            .build()
            .unwrap();
        let mut writer = ManifestWriterBuilder::new(
            fx.table.file_io().new_output(path).unwrap(),
            Some(1),
            schema,
            metadata.default_partition_spec().as_ref().clone(),
        )
        .build_v3_deletes();
        if live {
            writer.add_file(file, 1).unwrap();
        } else {
            writer.add_delete_file(file, 1, Some(1)).unwrap();
        }
        let mut manifest = writer.write_manifest_file().await.unwrap();
        // Native scan planning would skip a delete manifest with these counts.
        manifest.added_files_count = Some(0);
        manifest.existing_files_count = Some(0);
        let table = fx.with_manifest(manifest, metadata, 0).await;
        let admission = preflight(&table, table.identifier(), &no_cancel).await;
        if live {
            assert!(matches!(
                admission,
                Err(Error::UnsupportedLayout {
                    reason: "snapshot has live delete files",
                    ..
                })
            ));
        } else {
            assert!(admission.is_ok(), "{admission:?}");
        }
    }
}
