use std::error::Error as _;
use std::fs;
use std::io::{Error as IoError, ErrorKind as IoErrorKind};
use std::path::{Path, PathBuf};
use std::time::Duration;

use arrow_array::{RecordBatch, StringArray};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::spec::{
    DataFileFormat, FormatVersion, NestedField, Operation, PrimitiveType, Schema, Snapshot,
    TableMetadataRef, TableProperties, Type,
};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{CatalogBuilder, Runtime};
use tempfile::{TempDir, tempdir};
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::*;

async fn commit(
    catalog: Arc<dyn Catalog>,
    base: &Table,
    additions: Vec<DataFile>,
    removals: Vec<DataFile>,
) -> Result<i64> {
    publish(Action::Overwrite, catalog, base, additions, removals).await
}

#[derive(Debug)]
pub(in crate::writer) enum UpdateFault {
    BeforeApply(IcebergError),
    AfterApply(IcebergError),
    ReplaceAcknowledgedMetadata(TableMetadataRef),
    AckNeedsKms,
}

#[derive(Debug)]
struct UpdateGate {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

/// Observe only calls forwarded to the supplied catalog. The real local
/// catalog still performs all requested mutations other than injected faults.
#[derive(Debug)]
pub(in crate::writer) struct RecordingCatalog {
    inner: Arc<MemoryCatalog>,
    loads: Mutex<Vec<TableIdent>>,
    updates: Mutex<Vec<TableIdent>>,
    fault: Mutex<Option<UpdateFault>>,
    gate: Mutex<Option<UpdateGate>>,
}

impl RecordingCatalog {
    /// Wrap an existing test catalog without changing its state.
    pub(in crate::writer) fn new(inner: Arc<MemoryCatalog>) -> Self {
        Self {
            inner,
            loads: Mutex::new(Vec::new()),
            updates: Mutex::new(Vec::new()),
            fault: Mutex::new(None),
            gate: Mutex::new(None),
        }
    }

    /// Return forwarded loads and updates, including their target identifiers.
    pub(in crate::writer) fn calls(&self) -> (Vec<TableIdent>, Vec<TableIdent>) {
        (
            self.loads.lock().unwrap().clone(),
            self.updates.lock().unwrap().clone(),
        )
    }

    /// Alter only the next forwarded update.
    pub(in crate::writer) fn fault_next_update(&self, fault: UpdateFault) {
        assert!(self.fault.lock().unwrap().replace(fault).is_none());
    }

    /// Gate the next update before applying it. Returns (reached, release).
    pub(in crate::writer) fn pause_next_update(
        &self,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, reached) = oneshot::channel();
        let (unblock, release) = oneshot::channel();
        assert!(
            self.gate
                .lock()
                .unwrap()
                .replace(UpdateGate { entered, release })
                .is_none()
        );
        (reached, unblock)
    }
}

#[async_trait]
impl Catalog for RecordingCatalog {
    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        self.loads.lock().unwrap().push(ident.clone());
        self.inner.load_table(ident).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<UpdateTableResult> {
        self.updates
            .lock()
            .unwrap()
            .push(commit.identifier().clone());
        let gate = self.gate.lock().unwrap().take();
        let fault = self.fault.lock().unwrap().take();
        if let Some(UpdateGate { entered, release }) = gate {
            entered.send(()).unwrap();
            release.await.unwrap();
        }
        if let Some(UpdateFault::BeforeApply(error)) = fault {
            return Err(error);
        }
        let ack = self.inner.update_table(commit).await?;
        let metadata = match fault {
            Some(UpdateFault::AfterApply(error)) => return Err(error),
            Some(UpdateFault::ReplaceAcknowledgedMetadata(metadata)) => metadata,
            Some(UpdateFault::AckNeedsKms) => ack
                .metadata()
                .clone()
                .into_builder(None)
                .set_properties(HashMap::from([(
                    TableProperties::PROPERTY_ENCRYPTION_KEY_ID.into(),
                    "test-key".into(),
                )]))?
                .build()?
                .metadata
                .into(),
            None => return Ok(ack),
            Some(UpdateFault::BeforeApply(_)) => unreachable!(),
        };
        Ok(UpdateTableResult::builder()
            .metadata_location(ack.metadata_location())
            .metadata(metadata)
            .build())
    }

    async fn list_namespaces(
        &self,
        _: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        panic!("unexpected list_namespaces")
    }

    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        panic!("unexpected create_namespace")
    }

    async fn get_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<Namespace> {
        panic!("unexpected get_namespace")
    }

    async fn namespace_exists(&self, _: &NamespaceIdent) -> iceberg::Result<bool> {
        panic!("unexpected namespace_exists")
    }

    async fn update_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        panic!("unexpected update_namespace")
    }

    async fn drop_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<()> {
        panic!("unexpected drop_namespace")
    }

    async fn list_tables(&self, _: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        panic!("unexpected list_tables")
    }

    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> iceberg::Result<Table> {
        panic!("unexpected create_table")
    }

    async fn drop_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        panic!("unexpected drop_table")
    }

    async fn purge_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        panic!("unexpected purge_table")
    }

    async fn table_exists(&self, _: &TableIdent) -> iceberg::Result<bool> {
        panic!("unexpected table_exists")
    }

    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> iceberg::Result<()> {
        panic!("unexpected rename_table")
    }

    async fn register_table(&self, _: &TableIdent, _: String) -> iceberg::Result<Table> {
        panic!("unexpected register_table")
    }

    async fn unregister_table(&self, _: &TableIdent) -> iceberg::Result<Table> {
        panic!("unexpected unregister_table")
    }
}

struct Fixture {
    _warehouse: TempDir,
    inner: Arc<MemoryCatalog>,
    catalog: Arc<RecordingCatalog>,
    base: Table,
}

impl Fixture {
    async fn new() -> Self {
        let warehouse = tempdir().unwrap();
        let inner = Arc::new(
            MemoryCatalogBuilder::default()
                .with_storage_factory(Arc::new(LocalFsStorageFactory))
                .load(
                    "guard-test",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.into(),
                        warehouse.path().to_str().unwrap().into(),
                    )]),
                )
                .await
                .unwrap(),
        );
        let namespace = NamespaceIdent::new("tests".into());
        inner
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .with_fields([Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::String),
            ))])
            .build()
            .unwrap();
        let base = inner
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("guard.v3".into())
                    .schema(schema)
                    .format_version(FormatVersion::V3)
                    .build(),
            )
            .await
            .unwrap();
        let catalog = Arc::new(RecordingCatalog::new(inner.clone()));
        Self {
            _warehouse: warehouse,
            inner,
            catalog,
            base,
        }
    }

    async fn reload(&self) -> Table {
        self.inner.load_table(self.base.identifier()).await.unwrap()
    }

    fn assert_calls(&self, forwarded_updates: usize) {
        let ident = self.base.identifier().clone();
        assert_eq!(
            self.catalog.calls(),
            (vec![ident.clone()], vec![ident; forwarded_updates])
        );
    }
}

async fn staged_file(table: &Table, id: &str) -> DataFile {
    let schema = table.current_schema_ref();
    let arrow = Arc::new(schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(arrow, vec![Arc::new(StringArray::from(vec![id]))]).unwrap();
    let parquet =
        ParquetWriterBuilder::from_table_properties(&table.metadata().table_properties(), schema)
            .unwrap();
    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        parquet,
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata()).unwrap(),
        DefaultFileNameGenerator::new(id.into(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .unwrap();
    writer.write(batch).await.unwrap();
    let mut files = writer.close().await.unwrap();
    assert_eq!(files.len(), 1);
    files.pop().unwrap()
}

async fn live_paths(table: &Table, snapshot: Option<i64>) -> Vec<String> {
    let Some(snapshot) = snapshot else {
        return Vec::new();
    };
    let snapshot = table.metadata().snapshot_by_id(snapshot).unwrap();
    let manifests = table.manifest_list_reader(snapshot).load().await.unwrap();
    let reader = table.manifest_reader();
    let mut paths = Vec::new();
    for entry in manifests.entries() {
        let manifest = reader.read(entry).await.unwrap();
        paths.extend(
            manifest
                .entries()
                .iter()
                .filter(|entry| entry.is_alive())
                .map(|entry| entry.file_path().to_owned()),
        );
    }
    paths.sort();
    paths
}

fn metadata_paths(table: &Table) -> Vec<PathBuf> {
    let mut paths: Vec<_> = fs::read_dir(
        Path::new(table.metadata_location().unwrap())
            .parent()
            .unwrap(),
    )
    .unwrap()
    .map(|entry| entry.unwrap().path())
    .collect();
    paths.sort();
    paths
}

#[tokio::test]
async fn first_native_overwrite_acknowledges_one_parentless_snapshot() {
    let fixture = Fixture::new().await;
    assert!(fixture.base.metadata().current_snapshot_id().is_none());
    let file = staged_file(&fixture.base, "first").await;
    let path = file.file_path().to_owned();
    let bytes = fs::read(&path).unwrap();
    let (reached, release) = fixture.catalog.pause_next_update();
    let (result, ()) = tokio::join!(
        commit(fixture.catalog.clone(), &fixture.base, vec![file], vec![]),
        async {
            timeout(Duration::from_secs(10), reached)
                .await
                .unwrap()
                .unwrap();
            assert!(
                fixture
                    .reload()
                    .await
                    .metadata()
                    .current_snapshot_id()
                    .is_none()
            );
            assert_eq!(fs::read(&path).unwrap(), bytes);
            release.send(()).unwrap();
        }
    );
    let id = result.unwrap();
    let actual = fixture.reload().await;
    assert_eq!(actual.identifier(), fixture.base.identifier());
    let snapshot = actual.metadata().current_snapshot().unwrap();
    assert_eq!(snapshot.snapshot_id(), id);
    assert_eq!(snapshot.parent_snapshot_id(), None);
    assert_eq!(snapshot.summary().operation, Operation::Append);
    assert_eq!(actual.metadata().snapshots().len(), 1);
    assert_eq!(
        live_paths(&actual, Some(id)).await,
        std::slice::from_ref(&path)
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
    fixture.assert_calls(1);
}

#[tokio::test]
async fn overwrite_removes_only_the_target_path_and_keeps_historical_bytes() {
    let fixture = Fixture::new().await;
    let old = staged_file(&fixture.base, "old").await;
    let kept = staged_file(&fixture.base, "kept").await;
    let old_path = old.file_path().to_owned();
    let kept_path = kept.file_path().to_owned();
    let old_bytes = fs::read(&old_path).unwrap();
    let kept_bytes = fs::read(&kept_path).unwrap();
    let parent = commit(
        fixture.inner.clone(),
        &fixture.base,
        vec![old.clone(), kept],
        vec![],
    )
    .await
    .unwrap();
    let base = fixture.reload().await;
    let replacement = staged_file(&base, "replacement").await;
    let new_path = replacement.file_path().to_owned();
    let new_bytes = fs::read(&new_path).unwrap();
    let child = commit(fixture.catalog.clone(), &base, vec![replacement], vec![old])
        .await
        .unwrap();
    let actual = fixture.reload().await;
    let snapshot = actual.metadata().current_snapshot().unwrap();
    assert_eq!(snapshot.snapshot_id(), child);
    assert_eq!(snapshot.parent_snapshot_id(), Some(parent));
    assert_eq!(snapshot.summary().operation, Operation::Overwrite);
    assert_eq!(
        live_paths(&actual, Some(parent)).await,
        [kept_path.clone(), old_path.clone()]
    );
    assert_eq!(
        live_paths(&actual, Some(child)).await,
        [kept_path.clone(), new_path.clone()]
    );
    assert_eq!(fs::read(old_path).unwrap(), old_bytes);
    assert_eq!(fs::read(kept_path).unwrap(), kept_bytes);
    assert_eq!(fs::read(new_path).unwrap(), new_bytes);
    fixture.assert_calls(1);
}

#[tokio::test]
async fn changed_base_is_rejected_before_any_replay() {
    let fixture = Fixture::new().await;
    let winning = staged_file(&fixture.base, "winner").await;
    let winning_path = winning.file_path().to_owned();
    let stale = staged_file(&fixture.base, "stale").await;
    let stale_path = stale.file_path().to_owned();
    let winner = commit(fixture.inner.clone(), &fixture.base, vec![winning], vec![])
        .await
        .unwrap();
    let current = fixture.reload().await;
    let before = metadata_paths(&current);
    let bytes = fs::read(&stale_path).unwrap();
    let err = commit(fixture.catalog.clone(), &fixture.base, vec![stale], vec![])
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::CommitConflict { table, source } if &table == fixture.base.identifier() && source.kind() == ErrorKind::Commit(iceberg::CommitErrorKind::Conflict))
    );
    let actual = fixture.reload().await;
    assert_eq!(actual.metadata(), current.metadata());
    assert_eq!(actual.metadata_location(), current.metadata_location());
    assert_eq!(live_paths(&actual, Some(winner)).await, [winning_path]);
    assert_eq!(metadata_paths(&actual), before);
    assert_eq!(fs::read(stale_path).unwrap(), bytes);
    fixture.assert_calls(0);
}

#[tokio::test]
async fn metadata_and_location_are_compared_independently() {
    let fixture = Fixture::new().await;
    let base = &fixture.base;
    let changed_metadata = base
        .metadata()
        .clone()
        .into_builder(None)
        .set_properties(HashMap::from([("test-changed".into(), "true".into())]))
        .unwrap()
        .build()
        .unwrap()
        .metadata
        .into();
    for (metadata, location, change) in [
        (
            base.metadata_ref(),
            "file:///stale.json",
            "metadata_location_changed",
        ),
        (
            changed_metadata,
            base.metadata_location().unwrap(),
            "metadata_changed",
        ),
    ] {
        let stale = Table::builder()
            .identifier(base.identifier().clone())
            .file_io(base.file_io().clone())
            .metadata(metadata)
            .metadata_location(location)
            .runtime(Runtime::current())
            .build()
            .unwrap();
        let catalog = Arc::new(RecordingCatalog::new(fixture.inner.clone()));
        let err = commit(catalog.clone(), &stale, vec![], vec![])
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::CommitConflict { source, .. } if source.to_string().contains(&format!("{change}: true")))
        );
        assert_eq!(catalog.calls(), (vec![base.identifier().clone()], vec![]));
    }
    assert_eq!(fixture.reload().await.metadata(), base.metadata());
}

#[tokio::test]
async fn guard_rejects_wrong_target_repeat_refresh_and_other_methods() {
    let fixture = Fixture::new().await;
    let guard = CommitCatalog {
        catalog: fixture.catalog.clone(),
        base: &fixture.base,
        evidence: Mutex::new(Evidence::NotLoaded),
    };
    let ident = fixture.base.identifier();
    let other = TableIdent::new(ident.namespace().clone(), "other".into());
    let err = guard.load_table(&other).await.unwrap_err();
    assert!(!err.retryable());
    assert_eq!(guard.load_table(ident).await.unwrap().identifier(), ident);
    let err = guard.load_table(ident).await.unwrap_err();
    assert!(!err.retryable());
    assert!(err.to_string().contains("repeat refresh"));
    assert!(guard.drop_table(ident).await.is_err());
    assert_eq!(fixture.reload().await.metadata(), fixture.base.metadata());
    fixture.assert_calls(0);
}

#[tokio::test]
async fn native_action_rejection_is_prepublication() {
    let fixture = Fixture::new().await;
    let err = commit(fixture.catalog.clone(), &fixture.base, vec![], vec![])
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::CommitFailed { source, .. } if source.message().contains("No added or deleted data files"))
    );
    assert_eq!(fixture.reload().await.metadata(), fixture.base.metadata());
    fixture.assert_calls(0);
}

#[tokio::test]
async fn retryable_error_before_apply_is_unknown_without_replay() {
    check_forwarded_error(false, ErrorKind::Unexpected, true).await;
}

#[tokio::test]
async fn retryable_error_after_apply_is_unknown_without_replay() {
    check_forwarded_error(true, ErrorKind::Unexpected, true).await;
}

#[tokio::test]
async fn nonretryable_conflict_from_catalog_is_also_unknown() {
    check_forwarded_error(
        false,
        ErrorKind::Commit(iceberg::CommitErrorKind::Conflict),
        false,
    )
    .await;
}

async fn check_forwarded_error(applied: bool, kind: ErrorKind, retryable: bool) {
    let fixture = Fixture::new().await;
    assert!(
        fixture
            .base
            .metadata()
            .table_properties()
            .commit_num_retries()
            .unwrap()
            > 0
    );
    let file = staged_file(&fixture.base, "uncertain").await;
    let path = file.file_path().to_owned();
    let bytes = fs::read(&path).unwrap();
    let source = IcebergError::new(kind, "fault at the update boundary")
        .with_source(IoError::new(IoErrorKind::ConnectionReset, "lost response"))
        .with_retryable(retryable);
    fixture.catalog.fault_next_update(if applied {
        UpdateFault::AfterApply(source)
    } else {
        UpdateFault::BeforeApply(source)
    });
    let err = commit(fixture.catalog.clone(), &fixture.base, vec![file], vec![])
        .await
        .unwrap_err();
    let Error::CommitUnknown { table, source } = err else {
        panic!("{err}")
    };
    assert_eq!(&table, fixture.base.identifier());
    assert_eq!(source.kind(), kind);
    assert_eq!(source.retryable(), retryable);
    assert_eq!(
        source
            .source()
            .unwrap()
            .downcast_ref::<IoError>()
            .unwrap()
            .kind(),
        IoErrorKind::ConnectionReset
    );
    let actual = fixture.reload().await;
    let id = actual.metadata().current_snapshot_id();
    assert_eq!(id.is_some(), applied);
    if applied {
        assert_eq!(actual.metadata().snapshots().len(), 1);
        assert_eq!(
            actual
                .metadata()
                .current_snapshot()
                .unwrap()
                .parent_snapshot_id(),
            None
        );
        assert_eq!(live_paths(&actual, id).await, std::slice::from_ref(&path));
    } else {
        assert_eq!(actual.metadata(), fixture.base.metadata());
        assert_eq!(actual.metadata_location(), fixture.base.metadata_location());
    }
    assert_eq!(fs::read(path).unwrap(), bytes);
    fixture.assert_calls(1);
}

#[tokio::test]
async fn acknowledgement_cannot_reuse_base_snapshot_id_or_claim_the_wrong_parent() {
    let fixture = Fixture::new().await;
    let seed = staged_file(&fixture.base, "seed").await;
    let parent = commit(fixture.inner.clone(), &fixture.base, vec![seed], vec![])
        .await
        .unwrap();
    let mut base = fixture.reload().await;
    for (name, detail) in [
        ("reused", "reuses a base snapshot ID"),
        ("wrong-parent", "different snapshot parent"),
    ] {
        let metadata = if name == "reused" {
            base.metadata_ref()
        } else {
            let parent = base.metadata().current_snapshot().unwrap();
            let wrong = Snapshot::builder()
                .with_snapshot_id(-1234)
                .with_parent_snapshot_id(None)
                .with_sequence_number(parent.sequence_number() + 1)
                .with_timestamp_ms(parent.timestamp_ms())
                .with_manifest_list(parent.manifest_list())
                .with_summary(parent.summary().clone())
                .with_row_range(base.metadata().next_row_id(), 0)
                .build();
            base.metadata()
                .clone()
                .into_builder(None)
                .set_branch_snapshot(wrong, "main")
                .unwrap()
                .build()
                .unwrap()
                .metadata
                .into()
        };
        let file = staged_file(&base, name).await;
        let path = file.file_path().to_owned();
        let bytes = fs::read(&path).unwrap();
        let catalog = Arc::new(RecordingCatalog::new(fixture.inner.clone()));
        catalog.fault_next_update(UpdateFault::ReplaceAcknowledgedMetadata(metadata));
        let err = commit(catalog.clone(), &base, vec![file], vec![])
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::CommitUnknown { source, .. } if source.message().contains(detail))
        );
        let actual = fixture.reload().await;
        let snapshot = actual.metadata().current_snapshot().unwrap();
        assert_eq!(
            snapshot.parent_snapshot_id(),
            base.metadata().current_snapshot_id()
        );
        assert!(actual.metadata().snapshot_by_id(parent).is_some());
        assert!(
            live_paths(&actual, Some(snapshot.snapshot_id()))
                .await
                .contains(&path)
        );
        assert_eq!(fs::read(path).unwrap(), bytes);
        let ident = base.identifier();
        assert_eq!(catalog.calls(), (vec![ident.clone()], vec![ident.clone()]));
        base = actual;
    }
}

#[tokio::test]
async fn verified_ack_survives_native_local_reconstruction_error() {
    let fixture = Fixture::new().await;
    // Control: bare native commit publishes, then fails rebuilding its Table
    // from the same kind of acknowledgement (no KMS client on the base).
    let control = RecordingCatalog::new(fixture.inner.clone());
    control.fault_next_update(UpdateFault::AckNeedsKms);
    let first = staged_file(&fixture.base, "control").await;
    let first_path = first.file_path().to_owned();
    let tx = Transaction::new(&fixture.base);
    let error = tx
        .overwrite()
        .add_data_files([first])
        .apply(tx)
        .unwrap()
        .commit(&control)
        .await
        .unwrap_err();
    assert!(
        error.message().contains("no KeyManagementClient"),
        "{error}"
    );
    let base = fixture.reload().await;
    let parent = base.metadata().current_snapshot_id().unwrap();
    assert_eq!(
        live_paths(&base, Some(parent)).await,
        std::slice::from_ref(&first_path)
    );

    let second = staged_file(&base, "guarded").await;
    let second_path = second.file_path().to_owned();
    let bytes = fs::read(&second_path).unwrap();
    fixture.catalog.fault_next_update(UpdateFault::AckNeedsKms);
    let id = commit(fixture.catalog.clone(), &base, vec![second], vec![])
        .await
        .unwrap();
    let actual = fixture.reload().await;
    let snapshot = actual.metadata().current_snapshot().unwrap();
    assert_eq!(snapshot.snapshot_id(), id);
    assert_eq!(snapshot.parent_snapshot_id(), Some(parent));
    assert_eq!(actual.metadata().snapshots().len(), 2);
    assert_eq!(
        live_paths(&actual, Some(id)).await,
        [first_path, second_path.clone()]
    );
    assert_eq!(fs::read(second_path).unwrap(), bytes);
    fixture.assert_calls(1);
}
