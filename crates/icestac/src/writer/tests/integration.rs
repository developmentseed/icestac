//! Full attempt tests through a native transaction and a real local catalog.

use std::collections::BTreeMap;
use std::str::FromStr;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_cast::cast;
use futures::TryStreamExt;
use iceberg::MetadataLocation;
use iceberg::arrow::ArrowReaderOptions;
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
    RESERVED_COL_NAME_ROW_ID,
};
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Literal, ManifestListWriter,
    ManifestWriterBuilder, Operation, Snapshot, Struct, Summary, TableMetadata,
};

use super::*;
use crate::writer::guard::tests::RecordingCatalog;
use crate::writer::rewrite::faults;

mod outcomes;
mod rewrite_faults;

type Tree = BTreeMap<PathBuf, Vec<u8>>;

const SEED: [(&str, &str); 3] = [
    ("a", "a-original.tif"),
    ("b", "b-original.tif"),
    ("c", "c-original.tif"),
];

/// Every file below `root` with its bytes.
fn tree(root: &Path) -> Tree {
    let mut files = Tree::new();
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let bytes = fs::read(&path).unwrap();
                files.insert(path, bytes);
            }
        }
    }
    files
}

/// A populated table where `a` and `b` share one file and `c` has another.
struct Populated {
    table: Table,
    snapshot: i64,
    rows: HashMap<String, Row>,
    /// The warehouse table directory at rest, including an unrelated orphan.
    baseline: Tree,
    hooks: faults::Installed,
}

impl Populated {
    async fn new(fixture: &Fixture, tiny_files: bool) -> Self {
        let mut creation = fixture.creation();
        if tiny_files {
            creation
                .properties
                .insert("write.target-file-size-bytes".into(), "1".into());
        }
        fixture.create(creation).await;
        let seeder = fixture.writer();
        upsert(&seeder, &SEED[..2]).await;
        let last = upsert(&seeder, &SEED[2..]).await;
        drop(seeder);
        let table = reload(fixture).await;
        let rows = scan_snapshot(&table, last.snapshot_id).await;
        assert_values(&table, &rows, &SEED);
        assert_eq!(rows["a"].path, rows["b"].path);
        assert_ne!(rows["a"].path, rows["c"].path);
        let location = table.metadata().location().to_owned();
        fs::write(
            Path::new(&location).join("data/unrelated.orphan"),
            b"not an attempt path",
        )
        .unwrap();
        Self {
            baseline: tree(Path::new(&location)),
            hooks: faults::install(&location),
            snapshot: last.snapshot_id,
            table,
            rows,
        }
    }

    fn location(&self) -> &Path {
        Path::new(self.table.metadata().location())
    }

    /// Files that appeared since the baseline: exactly the offered output paths.
    fn staged(&self) -> Vec<PathBuf> {
        let mut staged: Vec<_> = tree(self.location())
            .into_keys()
            .filter(|path| !self.baseline.contains_key(path))
            .collect();
        staged.sort();
        staged
    }

    /// The warehouse equals the baseline plus exactly `extra`.
    fn assert_warehouse(&self, extra: &[(&str, &[u8])]) {
        let mut expected = self.baseline.clone();
        for (path, bytes) in extra {
            expected.insert(PathBuf::from(path), bytes.to_vec());
        }
        assert_eq!(tree(self.location()), expected);
    }

    /// No update was forwarded, and the catalog still serves the seed snapshot.
    async fn assert_unpublished(&self, fixture: &Fixture, recorded: &RecordingCatalog) {
        assert!(recorded.calls().1.is_empty());
        let current = reload(fixture).await;
        assert_eq!(current.metadata(), self.table.metadata());
        assert_eq!(
            current.metadata().current_snapshot_id(),
            Some(self.snapshot)
        );
        assert_eq!(current.metadata().snapshots().len(), 2);
    }

    /// A follower replacing `a` commits on the seed snapshot and leaves history intact.
    fn assert_follower(&self, current: &Table, result: &WriteResult) {
        assert_commit(current, result, Some(self.snapshot), (0, 1));
        assert_eq!(current.metadata().snapshots().len(), 3);
        for (path, bytes) in &self.baseline {
            assert_eq!(&fs::read(path).unwrap(), bytes, "{}", path.display());
        }
    }

    async fn assert_follower_values(&self, current: &Table, result: &WriteResult) {
        let rows = scan_snapshot(current, result.snapshot_id).await;
        assert_values(current, &rows, &[("a", "follower-a.tif"), SEED[1], SEED[2]]);
        assert_eq!(rows["a"].id, self.rows["a"].id);
        assert_eq!(rows["c"].path, self.rows["c"].path);
        let history = scan_snapshot(current, self.snapshot).await;
        assert_values(current, &history, &SEED);
    }
}

fn assert_closed_scratch(dir: &Path) {
    assert!(!dir.exists(), "follower admitted before cleanup");
    #[cfg(target_os = "linux")]
    for fd in fs::read_dir("/proc/self/fd").unwrap() {
        if let Ok(target) = fs::read_link(fd.unwrap().path()) {
            assert!(!target.starts_with(dir), "descriptor left open: {target:?}");
        }
    }
}

async fn upsert(writer: &ItemWriter, items: &[(&str, &str)]) -> WriteResult {
    timeout(
        WATCHDOG,
        writer.write(
            reader(std::iter::once(Ok(payload(items)))),
            WriteMode::Upsert,
        ),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn reload(fixture: &Fixture) -> Table {
    fixture.catalog.load_table(&fixture.ident).await.unwrap()
}

async fn install_metadata(fixture: &Fixture, table: &Table, metadata: TableMetadata) -> Table {
    // Only fixture setup: emulate a different writer's layout evolution using
    // a native metadata file and register it in the same real local catalog.
    let path = MetadataLocation::from_str(table.metadata_location().unwrap())
        .unwrap()
        .with_next_version()
        .try_with_new_metadata(&metadata)
        .unwrap();
    metadata.write_to(table.file_io(), &path).await.unwrap();
    fixture
        .catalog
        .unregister_table(&fixture.ident)
        .await
        .unwrap();
    fixture
        .catalog
        .register_table(&fixture.ident, path.to_string())
        .await
        .unwrap()
}

struct Row {
    payload: RecordBatch,
    path: String,
    id: i64,
    sequence: i64,
}

async fn scan_snapshot(table: &Table, snapshot: i64) -> HashMap<String, Row> {
    let schema = table.metadata().current_schema();
    let names = schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| field.name.as_str())
        .chain([
            RESERVED_COL_NAME_FILE,
            RESERVED_COL_NAME_ROW_ID,
            RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
        ]);
    let scan = table
        .scan()
        .snapshot_id(snapshot)
        .select(names)
        .build()
        .unwrap();
    let mut stream = scan
        .to_arrow(
            ArrowReaderOptions::builder()
                .with_batch_size(2)
                .with_data_file_concurrency_limit(1)
                .build(),
        )
        .await
        .unwrap();
    let mut rows = HashMap::new();
    let columns = (0..schema.as_struct().fields().len()).collect::<Vec<_>>();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let published = batch.project(&columns).unwrap();
        let paths = batch
            .column_by_name(RESERVED_COL_NAME_FILE)
            .unwrap()
            .as_run::<Int32Type>();
        let file_names = paths.values().as_string::<i32>();
        let ids = batch
            .column_by_name(RESERVED_COL_NAME_ROW_ID)
            .unwrap()
            .as_primitive::<Int64Type>();
        let sequences = cast(
            batch
                .column_by_name(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER)
                .unwrap(),
            &DataType::Int64,
        )
        .unwrap();
        let sequences = sequences.as_primitive::<Int64Type>();
        for (i, item) in batch
            .column_by_name("id")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .enumerate()
        {
            let row = Row {
                payload: published.slice(i, 1),
                path: file_names.value(paths.get_physical_index(i)).to_owned(),
                id: ids.iter().nth(i).unwrap().expect("published row ID"),
                sequence: sequences
                    .iter()
                    .nth(i)
                    .unwrap()
                    .expect("published sequence"),
            };
            assert!(rows.insert(item.unwrap().to_owned(), row).is_none());
        }
    }
    rows
}

fn assert_values(table: &Table, rows: &HashMap<String, Row>, items: &[(&str, &str)]) {
    assert_eq!(rows.len(), items.len());
    let expected = payload(items);
    let binding = Binding::new(
        table.metadata().current_schema(),
        expected.schema(),
        COLLECTION,
    )
    .unwrap();
    let expected = binding.normalize(&expected).unwrap();
    for (i, (id, _)) in items.iter().enumerate() {
        assert_eq!(
            expected.slice(i, 1).columns(),
            rows[*id].payload.columns(),
            "columns of {id}"
        );
    }
}

fn assert_commit(
    table: &Table,
    result: &WriteResult,
    parent: Option<i64>,
    counts: (u64, u64),
) -> i64 {
    let snapshot = table.metadata().current_snapshot().unwrap();
    assert_eq!(result.snapshot_id, snapshot.snapshot_id());
    assert_eq!(snapshot.parent_snapshot_id(), parent);
    assert_eq!((result.inserted, result.replaced), counts);
    snapshot.sequence_number()
}

#[tokio::test]
async fn append_skips_live_keys_and_leaves_collisions_visible_to_upsert() {
    let fixture = Fixture::new().await;
    let table = fixture.create(fixture.creation()).await;
    let writer = fixture.writer();
    let first = upsert(&writer, &[("a", "original.tif")]).await;
    let hooks = faults::install(table.metadata().location());
    let (mut scanned, release) = hooks.pause_key_scan();
    // Let a scan finish even on regression; check which write triggered it below.
    release.send(()).unwrap();
    let input = payload(&[("a", "collision.tif"), ("b", "new.tif")]);
    let appended = writer
        .write(reader(std::iter::once(Ok(input))), WriteMode::Append)
        .await
        .unwrap();
    let table = reload(&fixture).await;
    assert_commit(&table, &appended, Some(first.snapshot_id), (2, 0));
    assert!(matches!(
        scanned.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));

    let input = payload(&[("a", "replacement.tif")]);
    let error = writer
        .write(reader(std::iter::once(Ok(input))), WriteMode::default())
        .await
        .unwrap_err();
    assert!(matches!(error, Error::DuplicateLiveMatch { .. }));
    scanned.try_recv().unwrap();
    assert_eq!(
        reload(&fixture).await.metadata().current_snapshot_id(),
        Some(appended.snapshot_id)
    );
}

#[tokio::test]
async fn writes_reopen_with_exact_values_lineage_and_historical_data() {
    let fixture = Fixture::new().await;
    let base = fixture.create(fixture.creation()).await;
    assert!(base.metadata().current_snapshot_id().is_none());
    let writer = fixture.writer();
    let original = [("a", "a-original.tif"), ("b", "b-original.tif")];
    let first = upsert(&writer, &original).await;
    let table = reload(&fixture).await;
    let sequence = assert_commit(&table, &first, None, (2, 0));
    let first_rows = scan_snapshot(&table, first.snapshot_id).await;
    assert_values(&table, &first_rows, &original);
    assert_eq!(first_rows["a"].path, first_rows["b"].path);
    assert_ne!(first_rows["a"].id, first_rows["b"].id);
    assert!(first_rows.values().all(|row| row.sequence == sequence));

    let input = payload(&[("c", "untouched.tif")]);
    let second = writer
        .write(reader(std::iter::once(Ok(input))), WriteMode::Append)
        .await
        .unwrap();
    drop(writer);
    let table = reload(&fixture).await;
    let sequence = assert_commit(&table, &second, Some(first.snapshot_id), (1, 0));
    let second_rows = scan_snapshot(&table, second.snapshot_id).await;
    assert_values(
        &table,
        &second_rows,
        &[original[0], original[1], ("c", "untouched.tif")],
    );
    let shared = &second_rows["a"].path;
    let untouched = &second_rows["c"].path;
    assert_eq!(shared, &first_rows["a"].path);
    assert_ne!(shared, untouched);
    assert_eq!(second_rows["c"].sequence, sequence);
    let old_bytes = fs::read(shared).unwrap();
    let untouched_bytes = fs::read(untouched).unwrap();

    let writer = fixture.writer();
    let mixed = upsert(&writer, &[("a", "a-mixed.tif"), ("d", "d-inserted.tif")]).await;
    let table = reload(&fixture).await;
    let sequence = assert_commit(&table, &mixed, Some(second.snapshot_id), (1, 1));
    let mixed_rows = scan_snapshot(&table, mixed.snapshot_id).await;
    assert_values(
        &table,
        &mixed_rows,
        &[
            ("a", "a-mixed.tif"),
            original[1],
            ("c", "untouched.tif"),
            ("d", "d-inserted.tif"),
        ],
    );
    for id in ["a", "b", "c"] {
        assert_eq!(mixed_rows[id].id, second_rows[id].id);
    }
    assert_ne!(mixed_rows["a"].path, *shared);
    assert_eq!(mixed_rows["c"].path, *untouched);
    assert_eq!(mixed_rows["a"].sequence, sequence);
    assert_eq!(mixed_rows["d"].sequence, sequence);
    assert_eq!(mixed_rows["b"].sequence, first_rows["b"].sequence);
    assert_eq!(mixed_rows["c"].sequence, second_rows["c"].sequence);
    assert!(second_rows.values().all(|row| row.id != mixed_rows["d"].id));
    let mixed_path = &mixed_rows["a"].path;
    let mixed_bytes = fs::read(mixed_path).unwrap();

    let final_values = [
        ("a", "aa.tif"),
        ("b", "bb.tif"),
        ("c", "cc.tif"),
        ("d", "dd.tif"),
    ];
    let replaced = upsert(&writer, &final_values).await;
    let table = reload(&fixture).await;
    let sequence = assert_commit(&table, &replaced, Some(mixed.snapshot_id), (0, 4));
    assert_eq!(table.metadata().snapshots().len(), 4);
    let current = scan_snapshot(&table, replaced.snapshot_id).await;
    assert_values(&table, &current, &final_values);
    for (id, _) in final_values {
        assert_eq!(current[id].id, mixed_rows[id].id);
        assert_eq!(current[id].sequence, sequence);
        assert!(![shared, untouched, mixed_path].contains(&&current[id].path));
    }
    assert_eq!(fs::read(shared).unwrap(), old_bytes);
    assert_eq!(fs::read(untouched).unwrap(), untouched_bytes);
    assert_eq!(fs::read(mixed_path).unwrap(), mixed_bytes);
    let parent = scan_snapshot(&table, second.snapshot_id).await;
    assert_values(
        &table,
        &parent,
        &[original[0], original[1], ("c", "untouched.tif")],
    );
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn overwrite_can_remove_a_file_under_a_historical_unpartitioned_spec() {
    let fixture = Fixture::new().await;
    let mut creation = fixture.creation();
    creation
        .properties
        .insert("write.target-file-size-bytes".into(), "1".into());
    fixture.create(creation).await;
    let writer = fixture.writer();
    // Two files under the old default in one manifest. A partial rewrite of
    // that manifest has to retain the other file under the old spec.
    let before = writer
        .write(
            reader(
                [
                    Ok(payload(&[("a", "old.tif")])),
                    Ok(payload(&[("b", "kept.tif")])),
                ]
                .into_iter(),
            ),
            WriteMode::Upsert,
        )
        .await
        .unwrap();
    let table = reload(&fixture).await;
    assert_eq!(table.metadata().default_partition_spec_id(), 0);
    let original = scan_snapshot(&table, before.snapshot_id).await;
    assert_ne!(original["a"].path, original["b"].path);
    let spec = PartitionSpec::builder(table.current_schema_ref())
        .with_spec_id(1)
        .add_partition_field("id", "void_id", Transform::Void)
        .unwrap()
        .build()
        .unwrap();
    let metadata = table
        .metadata()
        .clone()
        .into_builder(None)
        .add_default_partition_spec(spec.into_unbound())
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let evolved = install_metadata(&fixture, &table, metadata).await;
    assert_eq!(evolved.metadata().default_partition_spec_id(), 1);
    assert!(
        evolved
            .metadata()
            .default_partition_spec()
            .is_unpartitioned()
    );
    let change = upsert(&writer, &[("a", "new.tif")]).await;
    let table = reload(&fixture).await;
    let sequence = assert_commit(&table, &change, Some(before.snapshot_id), (0, 1));
    let current = scan_snapshot(&table, change.snapshot_id).await;
    assert_values(&table, &current, &[("a", "new.tif"), ("b", "kept.tif")]);
    assert_eq!(current["a"].id, original["a"].id);
    assert_eq!(current["a"].sequence, sequence);
    assert_eq!(current["b"].path, original["b"].path);
    assert_eq!(
        (current["b"].id, current["b"].sequence),
        (original["b"].id, original["b"].sequence)
    );
    let snapshot = table.metadata().current_snapshot().unwrap();
    let manifests = table.manifest_list_reader(snapshot).load().await.unwrap();
    let mut live = HashMap::new();
    for entry in manifests.entries() {
        let manifest = table.manifest_reader().read(entry).await.unwrap();
        for file in manifest.entries().iter().filter(|file| file.is_alive()) {
            live.insert(file.file_path().to_owned(), entry.partition_spec_id);
        }
    }
    assert_eq!(
        live,
        HashMap::from([
            (current["a"].path.clone(), 1),
            (current["b"].path.clone(), 0)
        ])
    );
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn active_partition_sort_and_delete_rejection_precede_any_reader_access() {
    for (partitioned, sorted, deletes, reason) in [
        (
            true,
            false,
            false,
            "live file uses a different or unknown partition spec",
        ),
        (
            false,
            true,
            false,
            "live file uses a different or unknown sort order",
        ),
        (false, false, true, "snapshot has live delete files"),
    ] {
        let fixture = Fixture::new().await;
        let table = fixture.create(fixture.creation()).await;
        let schema = table.current_schema_ref();
        let mut metadata = table.metadata().clone().into_builder(None);
        let spec = if partitioned {
            let spec = PartitionSpec::builder(schema.clone())
                .with_spec_id(1)
                .add_partition_field("id", "part_id", Transform::Identity)
                .unwrap()
                .build()
                .unwrap();
            metadata = metadata
                .add_partition_spec(spec.clone().into_unbound())
                .unwrap();
            spec
        } else {
            PartitionSpec::unpartition_spec()
        };
        let data = if partitioned {
            Struct::from_iter([Some(Literal::string("a"))])
        } else {
            Struct::empty()
        };
        let output = table
            .file_io()
            .new_output(format!(
                "{}/metadata/base.avro",
                table.metadata().location()
            ))
            .unwrap();
        let builder = ManifestWriterBuilder::new(output, Some(1), schema.clone(), spec.clone());
        let (mut manifest, content) = if deletes {
            (builder.build_v3_deletes(), DataContentType::EqualityDeletes)
        } else {
            (builder.build_v3_data(), DataContentType::Data)
        };
        let mut file = DataFileBuilder::default();
        file.content(content)
            .file_path("must-not-be-opened.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .partition(data)
            .partition_spec_id(spec.spec_id())
            .record_count(1)
            .file_size_in_bytes(4096);
        if sorted {
            file.sort_order_id(1);
        }
        if deletes {
            file.equality_ids(Some(vec![schema.field_by_name("id").unwrap().id]));
        }
        manifest.add_file(file.build().unwrap(), 1).unwrap();
        let path = format!("{}/metadata/base-list.avro", table.metadata().location());
        let list_output = table
            .file_io()
            .new_output(&path)
            .unwrap()
            .writer()
            .await
            .unwrap();
        let mut list = ManifestListWriter::v3(list_output, 1, None, 1, Some(0));
        list.add_manifests([manifest.write_manifest_file().await.unwrap()].into_iter())
            .unwrap();
        list.close().await.unwrap();
        let snapshot = Snapshot::builder()
            .with_snapshot_id(1)
            .with_sequence_number(1)
            .with_timestamp_ms(table.metadata().last_updated_ms())
            .with_manifest_list(path)
            .with_row_range(0, u64::from(!deletes))
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .build();
        let metadata = metadata
            .set_branch_snapshot(snapshot, "main")
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = install_metadata(&fixture, &table, metadata).await;
        assert!(table.metadata().default_partition_spec().is_unpartitioned());
        assert!(table.metadata().default_sort_order().is_unsorted());
        let error = fixture
            .writer()
            .write(untouched_reader(), WriteMode::Upsert)
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::UnsupportedLayout { reason: actual, .. } if actual == reason),
            "{error}"
        );
        assert_eq!(reload(&fixture).await.metadata(), table.metadata());
        assert_directory_entries(fixture.scratch.path(), &[]);
    }
}
