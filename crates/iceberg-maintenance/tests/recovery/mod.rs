//! Faults at the catalog boundary, not inside the maintenance implementation.
use super::*;
use async_trait::async_trait;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, FileNameGenerator,
};
use iceberg::{
    CommitErrorKind, Error, ErrorKind, Namespace, Result, TableCommit, TableIdent,
    UpdateTableResult,
};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_maintenance::{Decision, Report};
use iceberg_storage_opendal::OpenDalStorageFactory;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use uuid::Uuid;

#[derive(Debug, Clone, Copy)]
enum Backend {
    Local,
    SqlMinio,
    Lakekeeper,
}

impl Backend {
    async fn connect(self, dir: &Path) -> Box<dyn Catalog> {
        if matches!(self, Self::Local) {
            return Box::new(open(dir).await);
        }
        // Fixed local development stack, not ambient cloud credentials.
        let storage = Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        });
        let mut props = HashMap::from([
            ("s3.endpoint".into(), "http://minio:9000".into()),
            ("s3.path-style-access".into(), "true".into()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.access-key-id".into(), "devuser".into()),
            ("s3.secret-access-key".into(), "devpassword".into()),
        ]);
        if matches!(self, Self::Lakekeeper) {
            props.insert("uri".into(), "http://127.0.0.1:8181/catalog".into());
            props.insert("warehouse".into(), "dev".into());
            Box::new(
                RestCatalogBuilder::default()
                    .with_storage_factory(storage)
                    .load("native", props)
                    .await
                    .unwrap(),
            )
        } else {
            props.insert(
                SQL_CATALOG_PROP_URI.into(),
                format!("sqlite://{}/catalog.db?mode=rwc", dir.display()),
            );
            props.insert(
                SQL_CATALOG_PROP_WAREHOUSE.into(),
                "s3://warehouse/sql-maintenance".into(),
            );
            props.insert(
                SQL_CATALOG_PROP_BIND_STYLE.into(),
                SqlBindStyle::QMark.to_string(),
            );
            Box::new(
                SqlCatalogBuilder::default()
                    .with_storage_factory(storage)
                    .load("native", props)
                    .await
                    .unwrap(),
            )
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    StaleMetadata,
    Cancel,
    CancelAfterForward,
    NeverApplied,
    LostReply,
    LostReload,
    InvalidAck,
    WrongPlanMarker,
    PanicAfterApply,
    ChangedUuid,
    Gap,
    CompetingAttempt,
}

#[derive(Debug)]
struct Boundary<'a> {
    backend: Backend,
    catalog: &'a dyn Catalog,
    dir: &'a Path,
    fault: Fault,
    control: Control,
    loads: AtomicUsize,
    forwards: AtomicUsize,
    conflict: AtomicBool,
}

fn lost() -> Error {
    Error::new(ErrorKind::Unexpected, "lost reply").with_retryable(true)
}

#[async_trait]
impl Catalog for Boundary<'_> {
    async fn load_table(&self, id: &TableIdent) -> Result<Table> {
        let n = self.loads.fetch_add(1, SeqCst);
        let t = self.catalog.load_table(id).await?;
        let builder = t.metadata().clone().into_builder(None);
        let metadata = match (n, self.fault) {
            (1, Fault::StaleMetadata) => {
                builder
                    .set_properties(HashMap::from([("changed".into(), "yes".into())]))?
                    .build()?
                    .metadata
            }
            (1, Fault::Cancel) => {
                self.control.cancel.cancel();
                return Ok(t);
            }
            (2, Fault::LostReload | Fault::InvalidAck) => return Err(lost()),
            (2, Fault::ChangedUuid) => builder.assign_uuid(Uuid::new_v4()).build()?.metadata,
            (2, Fault::WrongPlanMarker) => {
                let mut metadata = serde_json::to_value(t.metadata()).unwrap();
                let id = t.metadata().current_snapshot_id().unwrap();
                let head = metadata["snapshots"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|s| s["snapshot-id"] == id)
                    .unwrap();
                head["summary"]["icestac.compaction.plan-id"] = "wrong-plan".into();
                serde_json::from_value(metadata).unwrap()
            }
            (2, Fault::Gap) => {
                let parent = t
                    .metadata()
                    .current_snapshot()
                    .unwrap()
                    .parent_snapshot_id()
                    .unwrap();
                builder.remove_snapshots(&[parent]).build()?.metadata
            }
            _ => return Ok(t),
        };
        t.into_builder().metadata(metadata).build()
    }
    async fn update_table(&self, c: TableCommit) -> Result<UpdateTableResult> {
        self.forwards.fetch_add(1, SeqCst);
        if matches!(self.fault, Fault::NeverApplied) {
            return Err(lost());
        }
        let id = c.identifier().clone();
        if matches!(self.fault, Fault::CompetingAttempt) {
            // Race after local verification, before the stale request reaches the server.
            let other = self.backend.connect(self.dir).await;
            let base = other.load_table(&id).await?;
            let decision = selection(&base).await;
            let winner = deliver(
                other.as_ref(),
                &base,
                &decision,
                self.dir,
                &Control::default(),
            )
            .await;
            assert!(matches!(winner.outcome, Outcome::Committed { .. }));
            let result = self.catalog.update_table(c).await;
            // The publisher catches panics, so assert this outside the boundary.
            self.conflict.store(matches!(&result, Err(e) if e.kind() == ErrorKind::Commit(CommitErrorKind::Conflict)), SeqCst);
            return result;
        }
        if matches!(self.fault, Fault::CancelAfterForward) {
            self.control.cancel.cancel();
            return self.catalog.update_table(c).await;
        }
        let ack = self.catalog.update_table(c).await?;
        if matches!(self.fault, Fault::InvalidAck) {
            return Ok(UpdateTableResult::builder()
                .metadata(ack.metadata_ref())
                .metadata_location("")
                .build());
        }
        if matches!(self.fault, Fault::PanicAfterApply) {
            panic!("client panicked after the catalog committed");
        }
        if matches!(self.fault, Fault::Gap | Fault::LostReply) {
            let t = self.catalog.load_table(&id).await?;
            append(self.catalog, &t, 2).await;
        }
        Err(lost())
    }
    async fn list_namespaces(&self, _: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        unreachable!()
    }
    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> Result<Namespace> {
        unreachable!()
    }
    async fn get_namespace(&self, _: &NamespaceIdent) -> Result<Namespace> {
        unreachable!()
    }
    async fn namespace_exists(&self, _: &NamespaceIdent) -> Result<bool> {
        unreachable!()
    }
    async fn update_namespace(&self, _: &NamespaceIdent, _: HashMap<String, String>) -> Result<()> {
        unreachable!()
    }
    async fn drop_namespace(&self, _: &NamespaceIdent) -> Result<()> {
        unreachable!()
    }
    async fn list_tables(&self, _: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        unreachable!()
    }
    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> Result<Table> {
        unreachable!()
    }
    async fn drop_table(&self, _: &TableIdent) -> Result<()> {
        unreachable!()
    }
    async fn purge_table(&self, _: &TableIdent) -> Result<()> {
        unreachable!()
    }
    async fn table_exists(&self, _: &TableIdent) -> Result<bool> {
        unreachable!()
    }
    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> Result<()> {
        unreachable!()
    }
    async fn register_table(&self, _: &TableIdent, _: String) -> Result<Table> {
        unreachable!()
    }
    async fn unregister_table(&self, _: &TableIdent) -> Result<Table> {
        unreachable!()
    }
}

async fn selection(t: &Table) -> Decision {
    plan(t, None, &policy(), &Control::default())
        .await
        .unwrap()
        .partitions
        .remove(0)
}
async fn deliver(
    c: &dyn Catalog,
    t: &Table,
    d: &Decision,
    dir: &Path,
    control: &Control,
) -> Report {
    compact_partition(
        c,
        t,
        &policy(),
        Attempt {
            work_id: "event",
            plan_id: d.plan_id.as_deref().unwrap(),
            key: &d.key,
            scratch_root: Some(dir),
            control,
        },
    )
    .await
}

async fn exercise(backend: Backend, fault: Fault) {
    let tmp = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let dir = tmp.path();
    let catalog = backend.connect(dir).await;
    let base = seed(catalog.as_ref()).await;
    let mut expected = rows(&base).await;
    expected.sort_unstable();
    let d = selection(&base).await;
    let boundary = Boundary {
        backend,
        catalog: catalog.as_ref(),
        dir,
        fault,
        control: Control::default(),
        loads: 0.into(),
        forwards: 0.into(),
        conflict: false.into(),
    };
    let r = deliver(&boundary, &base, &d, dir, &boundary.control).await;
    let pre = matches!(fault, Fault::StaleMetadata | Fault::Cancel);
    assert_eq!(
        boundary.forwards.load(SeqCst),
        usize::from(!pre),
        "{fault:?}: {r:?}"
    );
    assert_eq!(
        boundary.loads.load(SeqCst),
        if pre || matches!(fault, Fault::CancelAfterForward) {
            2
        } else {
            3
        }
    );
    assert!(r.output_files > 0);
    assert_eq!(r.cleanup_failures, 0);
    let check_outputs = async || {
        let names =
            DefaultFileNameGenerator::new(r.attempt_id.to_string(), None, DataFileFormat::Parquet);
        for _ in 0..r.output_files {
            let path = format!(
                "{}/data/{}",
                base.metadata().location(),
                names.generate_file_name()
            );
            assert_eq!(base.file_io().exists(path).await.unwrap(), !pre);
        }
    };
    check_outputs().await;
    let restarted = backend.connect(dir).await;
    let t = restarted.load_table(base.identifier()).await.unwrap();
    let before_retry = t
        .metadata()
        .snapshots()
        .filter(|s| s.summary().operation == Operation::Replace)
        .count();
    let applied = !matches!(
        fault,
        Fault::StaleMetadata | Fault::Cancel | Fault::NeverApplied
    );
    assert_eq!(before_retry, usize::from(applied));
    match fault {
        Fault::StaleMetadata | Fault::Cancel => {
            assert!(matches!(r.outcome, Outcome::Rejected { .. }))
        }
        Fault::LostReply | Fault::PanicAfterApply | Fault::CancelAfterForward => {
            assert!(matches!(r.outcome, Outcome::Committed { .. }))
        }
        Fault::CompetingAttempt => {
            assert!(
                boundary.conflict.load(SeqCst),
                "{backend:?}: no stale commit conflict"
            );
            assert!(matches!(r.outcome, Outcome::NotCommitted));
        }
        _ => assert!(matches!(r.outcome, Outcome::Unresolved), "{fault:?}: {r:?}"),
    }
    let retry = deliver(restarted.as_ref(), &base, &d, dir, &Control::default()).await;
    assert_ne!(r.attempt_id, retry.attempt_id);
    assert_eq!(retry.output_files == 0, applied);
    let after = restarted.load_table(base.identifier()).await.unwrap();
    let replacements = after
        .metadata()
        .snapshots()
        .filter(|s| s.summary().operation == Operation::Replace)
        .collect::<Vec<_>>();
    let [s] = replacements.as_slice() else {
        panic!("expected one Replace")
    };
    let markers = &s.summary().additional_properties;
    assert_eq!(markers["icestac.compaction.plan-id"], r.plan_id);
    assert_eq!(markers["icestac.compaction.work-id"], "event");
    let winner = &markers["icestac.compaction.attempt-id"];
    assert_eq!(
        winner == &r.attempt_id.to_string(),
        applied && !matches!(fault, Fault::CompetingAttempt)
    );
    assert!(s.manifest_list().contains(winner));
    assert!(
        matches!(retry.outcome,Outcome::Committed{snapshot_id,..} if snapshot_id==s.snapshot_id().to_string())
    );
    if let Outcome::Committed { snapshot_id, .. } = r.outcome {
        assert_eq!(snapshot_id, s.snapshot_id().to_string())
    }
    check_outputs().await;
    let mut historical = rows(&base).await;
    historical.sort_unstable();
    assert_eq!(historical, expected);
    let mut actual = rows(&after).await;
    let count = actual.len();
    actual.sort_unstable();
    // A later append gets fresh row IDs; compare all original rows and their lineage.
    actual.retain(|(_, id, _)| *id < 8192);
    assert_eq!(actual, expected);
    assert_eq!(
        count,
        if matches!(fault, Fault::Gap | Fault::LostReply) {
            12288
        } else {
            8192
        }
    );
}

#[tokio::test]
async fn stale_metadata_and_cancellation_clean_only_before_forward() {
    exercise(Backend::Local, Fault::StaleMetadata).await;
    exercise(Backend::Local, Fault::Cancel).await;
}
#[tokio::test]
async fn cancellation_after_forward_preserves_the_committed_output() {
    exercise(Backend::Local, Fault::CancelAfterForward).await;
}

#[tokio::test]
async fn lost_reply_recovers_below_a_later_append() {
    exercise(Backend::Local, Fault::LostReply).await;
}
#[tokio::test]
async fn panic_after_apply_recovers_from_sqlite() {
    exercise(Backend::Local, Fault::PanicAfterApply).await;
}
#[tokio::test]
async fn insufficient_evidence_preserves_every_output() {
    for fault in [
        Fault::NeverApplied,
        Fault::LostReload,
        Fault::InvalidAck,
        Fault::WrongPlanMarker,
        Fault::Gap,
        Fault::ChangedUuid,
    ] {
        exercise(Backend::Local, fault).await;
    }
}
#[tokio::test]
async fn same_work_and_plan_do_not_identify_the_winning_attempt() {
    exercise(Backend::Local, Fault::CompetingAttempt).await;
}

async fn remote_recovery(backend: Backend) {
    for fault in [
        Fault::CompetingAttempt,
        Fault::LostReply,
        Fault::NeverApplied,
        Fault::StaleMetadata,
        Fault::Cancel,
        Fault::LostReload,
        Fault::InvalidAck,
        Fault::Gap,
        Fault::ChangedUuid,
        Fault::PanicAfterApply,
    ] {
        exercise(backend, fault).await;
    }
}

#[tokio::test]
#[ignore = "requires root Compose MinIO; retains test objects"]
async fn sqlite_minio_recovery() {
    remote_recovery(Backend::SqlMinio).await;
}

#[tokio::test]
#[ignore = "requires local Lakekeeper dev warehouse; retains test tables"]
async fn lakekeeper_recovery() {
    remote_recovery(Backend::Lakekeeper).await;
}
