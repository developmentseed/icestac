use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::task::{Context, Waker};
use std::thread::ThreadId;
use std::time::Duration;

use arrow_array::{ListArray, RecordBatch, StringArray, StructArray, new_null_array};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit};
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::spec::{
    FormatVersion, NullOrder, PartitionSpec, Schema as IcebergSchema, SortDirection, SortField,
    SortOrder, Transform,
};
use iceberg::table::Table;
use iceberg::{CatalogBuilder, NamespaceIdent, TableCreation};
use parquet_geospatial::{WkbMetadata, WkbType};
use tempfile::{TempDir, tempdir};
use tokio::time::timeout;

use super::*;
use crate::item_schema;

const COLLECTION: &str = "test.v1";
const WATCHDOG: Duration = Duration::from_secs(10);

type Batch = std::result::Result<RecordBatch, ArrowError>;

fn batch(ids: &[&str]) -> RecordBatch {
    payload(&ids.iter().map(|id| (*id, "test.tif")).collect::<Vec<_>>())
}

fn payload(items: &[(&str, &str)]) -> RecordBatch {
    let rows = items.len();
    let datetime = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
    let link = Arc::new(Field::new_struct(
        "item",
        vec![
            Field::new("href", DataType::Utf8, false),
            Field::new("rel", DataType::Utf8, false),
        ],
        false,
    ));
    let DataType::Struct(fields) = link.data_type() else {
        unreachable!()
    };
    let links = ListArray::new(
        Arc::clone(&link),
        OffsetBuffer::from_lengths(vec![1; rows]),
        Arc::new(StructArray::new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["./catalog#id=test.v1"; rows])),
                Arc::new(StringArray::from(vec!["collection"; rows])),
            ],
            None,
        )),
        None,
    );
    let assets = StructArray::from(vec![(
        Arc::new(Field::new("href", DataType::Utf8, false)),
        Arc::new(StringArray::from_iter_values(
            items.iter().map(|(_, href)| *href),
        )) as _,
    )]);
    let schema = Schema::new(vec![
        Field::new("type", DataType::Utf8, false),
        Field::new("id", DataType::Utf8, false),
        Field::new("collection", DataType::Utf8, false),
        Field::new("geometry", DataType::Binary, true).with_extension_type(WkbType::new(Some(
            WkbMetadata::new(Some("OGC:CRS84"), None),
        ))),
        Field::new("datetime", datetime.clone(), true),
        Field::new_list("links", link, false),
        Field::new_struct("assets", assets.fields().clone(), false),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from(vec!["Feature"; rows])),
            Arc::new(StringArray::from_iter_values(
                items.iter().map(|(id, _)| *id),
            )),
            Arc::new(StringArray::from(vec![COLLECTION; rows])),
            new_null_array(&DataType::Binary, rows),
            new_null_array(&datetime, rows),
            Arc::new(links),
            Arc::new(assets),
        ],
    )
    .unwrap()
}

struct Reader<I> {
    batches: I,
    on_schema: Box<dyn Fn() + Send>,
}

impl<I: Iterator<Item = Batch>> Iterator for Reader<I> {
    type Item = Batch;

    fn next(&mut self) -> Option<Self::Item> {
        self.batches.next()
    }
}

impl<I: Iterator<Item = Batch>> RecordBatchReader for Reader<I> {
    fn schema(&self) -> SchemaRef {
        (self.on_schema)();
        batch(&[]).schema()
    }
}

fn reader<I: Iterator<Item = Batch>>(batches: I) -> Reader<I> {
    Reader {
        batches,
        on_schema: Box::new(|| {}),
    }
}

fn untouched_reader() -> impl RecordBatchReader + Send {
    Reader {
        batches: std::iter::from_fn(|| panic!("reader pulled before admission")),
        on_schema: Box::new(|| panic!("reader schema touched before admission")),
    }
}

struct Fixture {
    _warehouse: TempDir,
    scratch: TempDir,
    catalog: Arc<MemoryCatalog>,
    ident: TableIdent,
    table_uuid: StdMutex<uuid::Uuid>,
}

impl Fixture {
    async fn new() -> Self {
        let warehouse = tempdir().unwrap();
        let scratch = tempdir().unwrap();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "attempt-test",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.into(),
                    warehouse.path().to_str().unwrap().into(),
                )]),
            )
            .await
            .unwrap();
        let namespace = NamespaceIdent::new("stac".into());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        Self {
            _warehouse: warehouse,
            scratch,
            catalog: Arc::new(catalog),
            ident: TableIdent::new(namespace, "test_items".into()),
            table_uuid: StdMutex::new(uuid::Uuid::nil()),
        }
    }

    fn creation(&self) -> TableCreation {
        TableCreation::builder()
            .name(self.ident.name().into())
            .schema(item_schema(batch(&[]).schema_ref()).unwrap())
            .format_version(FormatVersion::V3)
            .build()
    }

    async fn create(&self, creation: TableCreation) -> Table {
        let table = self
            .catalog
            .create_table(self.ident.namespace(), creation)
            .await
            .unwrap();
        *self.table_uuid.lock().unwrap() = table.metadata().uuid();
        table
    }

    fn writer(&self) -> ItemWriter {
        self.writer_with(self.catalog.clone())
    }

    fn writer_with(&self, catalog: Arc<dyn Catalog>) -> ItemWriter {
        ItemWriter::new(
            catalog,
            self.ident.clone(),
            *self.table_uuid.lock().unwrap(),
            COLLECTION,
            format!("./catalog#id={COLLECTION}"),
            self.scratch.path().into(),
        )
    }
}

// Channels establish ordering. Timeouts are watchdogs only, including when a
// regression blocks the current-thread runtime inside the reader.
struct Gate {
    entered: oneshot::Sender<ThreadId>,
    release: Receiver<()>,
}

impl Gate {
    fn new() -> (Self, oneshot::Receiver<ThreadId>, Sender<()>) {
        let (entered, reached) = oneshot::channel();
        let (unblock, release) = mpsc::channel();
        (Self { entered, release }, reached, unblock)
    }

    fn wait(self) {
        self.entered.send(thread::current().id()).unwrap();
        self.release
            .recv_timeout(WATCHDOG)
            .expect("test did not release gate");
    }
}

type ScratchHook = Box<dyn FnOnce(&mut Scratch) + Send>;

#[derive(Default)]
pub(super) struct AttemptEvents {
    loads: AtomicUsize,
    // Runs on the attempt thread right after scratch setup, so a test can arm
    // its spool or index before the first batch.
    scratch: StdMutex<Option<ScratchHook>>,
    before_commit: StdMutex<Option<Gate>>,
    before_close: StdMutex<Option<Gate>>,
}

impl AttemptEvents {
    pub(super) fn loading(&self) {
        self.loads.fetch_add(1, Ordering::SeqCst);
    }

    pub(super) fn scratch_created(&self, scratch: &mut Scratch) {
        let hook = self.scratch.lock().unwrap().take();
        if let Some(hook) = hook {
            hook(scratch);
        }
    }

    pub(super) fn committing(&self) {
        let gate = self.before_commit.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait();
        }
    }

    pub(super) fn closing(&self) {
        let gate = self.before_close.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.wait();
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn ownership_with_current_thread_driver() {
    ownership_and_cleanup().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ownership_with_multi_thread_driver() {
    ownership_and_cleanup().await;
}

async fn ownership_and_cleanup() {
    let fixture = Fixture::new().await;
    let table = fixture.create(fixture.creation()).await;
    let writer = fixture.writer();
    let metadata_path = Path::new(table.metadata_location().unwrap());
    let metadata_bytes = fs::read(metadata_path).unwrap();
    let sentinel = fixture.scratch.path().join("keep");
    fs::write(&sentinel, "unrelated").unwrap();
    let (pull_gate, pull_reached, release_pull) = Gate::new();
    let (close_gate, close_reached, release_close) = Gate::new();
    *writer.config.events.before_close.lock().unwrap() = Some(close_gate);

    let batches = std::iter::once(Ok(batch(&["started"])))
        .chain(std::iter::once_with(move || {
            pull_gate.wait();
            Ok(batch(&["cancelled"]))
        }))
        .chain(std::iter::from_fn(|| {
            panic!("pulled again after cancellation")
        }));
    let mut active = Box::pin(writer.write(reader(batches), WriteMode::Upsert));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut cx).is_pending());
    let pulling_thread = timeout(WATCHDOG, pull_reached).await.unwrap().unwrap();
    let unrelated = tokio::spawn(async {
        tokio::task::yield_now().await;
        thread::current().id()
    });
    assert_ne!(
        timeout(WATCHDOG, unrelated).await.unwrap().unwrap(),
        pulling_thread
    );
    let active_dir = fs::read_dir(fixture.scratch.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .expect("first batch already spooled");
    assert!(fs::read_dir(&active_dir).unwrap().next().is_some());

    let mut queued = Box::pin(writer.write(untouched_reader(), WriteMode::Upsert));
    assert!(queued.as_mut().poll(&mut cx).is_pending());
    drop(queued);
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);

    let mut next = reader([Ok(batch(&[])), Ok(batch(&["follows", "drains"]))].into_iter());
    let prior_dir = active_dir.clone();
    next.on_schema = Box::new(move || {
        assert!(!prior_dir.exists(), "follower admitted before cleanup");
        #[cfg(target_os = "linux")]
        for fd in fs::read_dir("/proc/self/fd").unwrap() {
            if let Ok(target) = fs::read_link(fd.unwrap().path()) {
                assert!(
                    !target.starts_with(&prior_dir),
                    "scratch descriptor left open: {target:?}"
                );
            }
        }
    });
    let mut follower = Box::pin(writer.write(next, WriteMode::Upsert));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    drop(active);
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert!(active_dir.exists());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);

    release_pull.send(()).unwrap();
    timeout(WATCHDOG, close_reached).await.unwrap().unwrap();
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert!(active_dir.exists());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    let metadata_dir = metadata_path.parent().unwrap();
    assert_directory_entries(metadata_dir, &[metadata_path.into()]);
    assert_directory_entries(metadata_dir.parent().unwrap(), &[metadata_dir.into()]);
    assert_eq!(fs::read(metadata_path).unwrap(), metadata_bytes);
    let reloaded = fixture.catalog.load_table(&fixture.ident).await.unwrap();
    assert_eq!(reloaded.metadata(), table.metadata());
    release_close.send(()).unwrap();

    let committed = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    assert_eq!((committed.inserted, committed.replaced), (2, 0));
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 2);
    assert_directory_entries(fixture.scratch.path(), &[sentinel]);
    let reloaded = fixture.catalog.load_table(&fixture.ident).await.unwrap();
    let snapshot = reloaded.metadata().current_snapshot().unwrap();
    assert_eq!(snapshot.snapshot_id(), committed.snapshot_id);
    assert_eq!(snapshot.parent_snapshot_id(), None);
    assert_eq!(reloaded.metadata().snapshots().len(), 1);
    assert_eq!(fs::read(metadata_path).unwrap(), metadata_bytes);
}

fn assert_directory_entries(root: &Path, expected: &[PathBuf]) {
    let mut paths: Vec<_> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    paths.sort();
    assert_eq!(paths, expected);
}

/// Every file below `root` with its bytes, for exact before/after comparisons.
fn files_under(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return files,
        Err(error) => panic!("cannot list {}: {error}", root.display()),
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(files_under(&path));
        } else {
            files.insert(path.clone(), fs::read(path).unwrap());
        }
    }
    files
}

/// On Linux, no descriptor (including one to an unlinked file) points into `dir`.
fn assert_no_descriptors(dir: &Path) {
    #[cfg(target_os = "linux")]
    {
        let dir = dir
            .parent()
            .unwrap()
            .canonicalize()
            .unwrap()
            .join(dir.file_name().unwrap());
        for fd in fs::read_dir("/proc/self/fd").unwrap() {
            if let Ok(target) = fs::read_link(fd.unwrap().path()) {
                assert!(
                    !target.starts_with(&dir),
                    "scratch descriptor left open: {target:?}"
                );
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = dir;
}

/// The attempt directory is gone and nothing still holds one of its files.
fn assert_scratch_closed(dir: &Path) {
    assert!(!dir.exists(), "scratch directory remains: {dir:?}");
    assert_no_descriptors(dir);
}

#[tokio::test]
async fn late_reader_error_preserves_source_and_allows_a_follower() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let writer = fixture.writer();
    let late_error = ArrowError::ExternalError(Box::new(io::Error::new(
        io::ErrorKind::BrokenPipe,
        "test producer disconnected",
    )));
    let input = [Ok(batch(&["valid"])), Err(late_error)]
        .into_iter()
        .chain(std::iter::from_fn(|| panic!("pulled again after error")));
    let error = writer
        .write(reader(input), WriteMode::Upsert)
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Reader(ArrowError::ExternalError(source))
        if source.downcast_ref::<io::Error>().unwrap().kind() == io::ErrorKind::BrokenPipe)
    );
    assert_directory_entries(fixture.scratch.path(), &[]);
    let result = writer
        .write(
            reader(std::iter::once(Ok(batch(&["valid"])))),
            WriteMode::Upsert,
        )
        .await
        .unwrap();
    assert_eq!((result.inserted, result.replaced), (1, 0));
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn late_admission_error_cleans_the_spool_and_stops_pulling() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let writer = fixture.writer();
    let input = [Ok(batch(&["valid"])), Ok(batch(&[""]))]
        .into_iter()
        .chain(std::iter::from_fn(|| {
            panic!("pulled again after invalid Item")
        }));
    let error = writer
        .write(reader(input), WriteMode::Upsert)
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::InvalidValue { field, row: 0, item_id: None, .. } if field == "id")
    );
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn duplicate_in_a_later_batch_rejects_the_entire_spool() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let writer = fixture.writer();
    for mode in [WriteMode::Upsert, WriteMode::Append] {
        let mut pulls = 0;
        let input = std::iter::from_fn(move || {
            pulls += 1;
            match pulls {
                1 => Some(Ok(batch(&["first", "duplicate"]))),
                2 => Some(Ok(batch(&["duplicate"]))),
                _ => panic!("pulled again after a duplicate"),
            }
        });
        let error = writer.write(reader(input), mode).await.unwrap_err();
        assert!(matches!(
            error,
            Error::DuplicateId {
                row: 2,
                first_row: 1
            }
        ));
    }
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn missing_table_rejects_before_reader_access() {
    let fixture = Fixture::new().await;
    let error = fixture
        .writer()
        .write(untouched_reader(), WriteMode::Upsert)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::TableNotFound { table, source }
        if table == fixture.ident && source.kind() == ErrorKind::TableNotFound));
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn rejects_unsupported_metadata_before_reader_access() {
    let fixture = Fixture::new().await;
    for (version, partitioned, sorted, expected) in [
        (FormatVersion::V2, false, false, "table is not Iceberg v3"),
        (
            FormatVersion::V3,
            true,
            false,
            "unsupported partition transform or source",
        ),
        (
            FormatVersion::V3,
            false,
            true,
            "unsupported sort transform or source",
        ),
    ] {
        let mut creation = fixture.creation();
        creation.format_version = version;
        if version == FormatVersion::V2 {
            // A simple schema keeps the case about version, not v3 geometry serialization.
            creation.schema = IcebergSchema::builder().build().unwrap();
        }
        if partitioned {
            creation.partition_spec = Some(
                PartitionSpec::builder(creation.schema.clone())
                    .add_partition_field("id", "partition_id", Transform::Bucket(8))
                    .unwrap()
                    .build()
                    .unwrap()
                    .into(),
            );
        }
        if sorted {
            let id = creation.schema.field_by_name("id").unwrap().id;
            creation.sort_order = Some(
                SortOrder::builder()
                    .with_sort_field(SortField {
                        source_id: id,
                        transform: Transform::Truncate(3),
                        direction: SortDirection::Ascending,
                        null_order: NullOrder::First,
                    })
                    .build_unbound()
                    .unwrap(),
            );
        }
        fixture.create(creation).await;
        let error = fixture
            .writer()
            .write(untouched_reader(), WriteMode::Upsert)
            .await
            .unwrap_err();
        assert!(matches!(error, Error::UnsupportedLayout { reason, .. } if reason == expected));
        assert_directory_entries(fixture.scratch.path(), &[]);
        fixture.catalog.drop_table(&fixture.ident).await.unwrap();
    }
}

#[tokio::test]
async fn unwinding_blocks_followers_without_catalog_or_reader_access() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let writer = fixture.writer();
    let input = std::iter::from_fn(|| panic!("test reader panic"));
    let error = writer
        .write(reader(input), WriteMode::Upsert)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::AttemptWorkerLost(_)));
    let error = writer
        .write(untouched_reader(), WriteMode::Upsert)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::AttemptBlocked(table) if table == fixture.ident));
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    assert_directory_entries(fixture.scratch.path(), &[]);
}

mod integration;
mod lifecycle;
mod limits;

#[test]
fn no_runtime_fails_before_starting_work() {
    let fixture = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(Fixture::new());
    let writer = fixture.writer();
    let mut future = Box::pin(writer.write(untouched_reader(), WriteMode::Upsert));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        future.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Err(Error::AttemptRuntime(_)))
    ));
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 0);
    assert_directory_entries(fixture.scratch.path(), &[]);
}
