//! A single-use catalog fence. Only pre-forward errors permit cleanup.
use super::{Control, Outcome};
use async_trait::async_trait;
use futures::FutureExt;
use iceberg::spec::{DataFile, Operation, Snapshot, TableMetadata};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent, UpdateTableResult,
};
use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Mutex;

const WORK: &str = "icestac.compaction.work-id";
const ATTEMPT: &str = "icestac.compaction.attempt-id";
const PLAN: &str = "icestac.compaction.plan-id";

pub(super) fn prior(m: &TableMetadata, work: &str) -> Option<i64> {
    let mut cur = m.current_snapshot_id();
    let mut seen = HashSet::new();
    while let Some(id) = cur {
        if !seen.insert(id) {
            return None;
        }
        let s = m.snapshot_by_id(id)?;
        if s.summary().operation == Operation::Replace
            && s.summary()
                .additional_properties
                .get(WORK)
                .is_some_and(|v| v == work)
        {
            return Some(id);
        }
        cur = s.parent_snapshot_id();
    }
    None
}
#[derive(Debug, Clone, Copy)]
enum State {
    Fresh,
    Loading,
    Verified,
    Forwarded,
    Ack(i64),
}
#[derive(Debug)]
struct Fence<'a> {
    catalog: &'a dyn Catalog,
    base: &'a Table,
    markers: HashMap<String, String>,
    state: Mutex<State>,
    location: Mutex<Option<String>>,
    control: &'a Control,
}
impl Fence<'_> {
    fn matches(&self, s: &Snapshot) -> bool {
        s.summary().operation == Operation::Replace
            && s.parent_snapshot_id() == self.base.metadata().current_snapshot_id()
            && self
                .base
                .metadata()
                .snapshot_by_id(s.snapshot_id())
                .is_none()
            && self
                .markers
                .iter()
                .all(|(k, v)| s.summary().additional_properties.get(k) == Some(v))
    }
    async fn resolve(&self) -> Option<Outcome> {
        let table = self.catalog.load_table(self.base.identifier()).await.ok()?;
        let m = table.metadata();
        if table.identifier() != self.base.identifier()
            || m.uuid() != self.base.metadata().uuid()
            || table.metadata_location().is_none_or(str::is_empty)
            || table.metadata_location() == self.base.metadata_location()
        {
            return None;
        }
        let mut id = m.current_snapshot_id()?;
        let mut seen = HashSet::new();
        while seen.insert(id) {
            let s = m.snapshot_by_id(id)?;
            if s.snapshot_id() != id {
                return None;
            }
            if Some(id) == self.base.metadata().current_snapshot_id() {
                return (seen.len() > 1).then_some(Outcome::NotCommitted);
            }
            if s.summary().additional_properties.get(ATTEMPT) == self.markers.get(ATTEMPT) {
                return self.matches(s).then(|| Outcome::Committed {
                    snapshot_id: id.to_string(),
                    metadata_location: table.metadata_location().map(str::to_owned),
                });
            }
            id = s.parent_snapshot_id()?;
        }
        None
    }
}

pub(super) async fn replace(
    catalog: &dyn Catalog,
    base: &Table,
    control: &Control,
    report: &super::Report,
    removed: Vec<DataFile>,
    added: Vec<DataFile>,
) -> anyhow::Result<Outcome> {
    control.check()?;
    let markers = HashMap::from([
        (WORK.into(), report.work_id.clone()),
        (PLAN.into(), report.plan_id.clone()),
        (ATTEMPT.into(), report.attempt_id.to_string()),
    ]);
    let tx = Transaction::new(base);
    let tx = tx
        .rewrite_files()
        .delete_data_files(removed)
        .add_data_files(added)
        .set_commit_uuid(report.attempt_id)
        .set_snapshot_properties(markers.clone())
        .apply(tx)?;
    let fence = Fence {
        catalog,
        base,
        markers,
        state: Mutex::new(State::Fresh),
        location: Mutex::new(None),
        control,
    };
    // The reserve is for publication and reporting. A hard deadline can stop
    // waiting for a reply, but cannot establish that an update failed.
    let native = AssertUnwindSafe(async {
        match control.deadline {
            Some(end) => tokio::time::timeout_at(end.into(), tx.commit(&fence))
                .await
                .ok(),
            None => Some(tx.commit(&fence).await),
        }
    })
    .catch_unwind()
    .await;
    let state = *fence.state.lock().unwrap_or_else(|e| e.into_inner());
    match state {
        State::Ack(id) => Ok(Outcome::Committed {
            snapshot_id: id.to_string(),
            metadata_location: fence.location.into_inner().unwrap_or_default(),
        }),
        State::Forwarded => Ok(AssertUnwindSafe(async {
            match control.deadline {
                Some(end) if end <= std::time::Instant::now() => None,
                Some(end) => tokio::time::timeout_at(end.into(), fence.resolve())
                    .await
                    .ok()
                    .flatten(),
                None => fence.resolve().await,
            }
        })
        .catch_unwind()
        .await
        .ok()
        .flatten()
        .unwrap_or(Outcome::Unresolved)),
        _ => {
            control.check()?;
            native
                .map_err(|_| anyhow::anyhow!("panic before forwarding"))?
                .ok_or(super::Deadline)??;
            anyhow::bail!("no update forwarded")
        }
    }
}
fn reject() -> Error {
    Error::new(
        ErrorKind::PreconditionFailed,
        "stale base, invalid acknowledgement or unexpected transaction call",
    )
    .with_retryable(false)
}
#[async_trait]
impl Catalog for Fence<'_> {
    async fn load_table(&self, id: &TableIdent) -> Result<Table> {
        {
            let mut state = self.state.lock().unwrap();
            if id != self.base.identifier() || !matches!(*state, State::Fresh) {
                return Err(reject());
            }
            *state = State::Loading;
        }
        let t = self
            .catalog
            .load_table(id)
            .await
            .map_err(|e| e.with_retryable(false))?;
        if t.identifier() != id
            || t.metadata() != self.base.metadata()
            || t.metadata_location() != self.base.metadata_location()
        {
            return Err(reject());
        }
        *self.state.lock().unwrap() = State::Verified;
        Ok(t)
    }
    async fn update_table(&self, c: TableCommit) -> Result<UpdateTableResult> {
        {
            let mut state = self.state.lock().unwrap();
            if c.identifier() != self.base.identifier()
                || !matches!(*state, State::Verified)
                || self.control.check().is_err()
            {
                return Err(reject());
            }
            *state = State::Forwarded;
        }
        let ack = self
            .catalog
            .update_table(c)
            .await
            .map_err(|e| e.with_retryable(false))?;
        let m = ack.metadata_ref();
        let s = m.current_snapshot().ok_or_else(reject)?;
        if m.uuid() != self.base.metadata().uuid()
            || ack.metadata_location().is_empty()
            || Some(ack.metadata_location()) == self.base.metadata_location()
            || Some(s.snapshot_id()) != m.current_snapshot_id()
            || !self.matches(s)
        {
            return Err(reject());
        }
        *self.location.lock().unwrap() = Some(ack.metadata_location().to_owned());
        *self.state.lock().unwrap() = State::Ack(s.snapshot_id());
        Ok(ack)
    }
    async fn list_namespaces(&self, _: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        Err(reject())
    }
    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> Result<Namespace> {
        Err(reject())
    }
    async fn get_namespace(&self, _: &NamespaceIdent) -> Result<Namespace> {
        Err(reject())
    }
    async fn namespace_exists(&self, _: &NamespaceIdent) -> Result<bool> {
        Err(reject())
    }
    async fn update_namespace(&self, _: &NamespaceIdent, _: HashMap<String, String>) -> Result<()> {
        Err(reject())
    }
    async fn drop_namespace(&self, _: &NamespaceIdent) -> Result<()> {
        Err(reject())
    }
    async fn list_tables(&self, _: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        Err(reject())
    }
    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> Result<Table> {
        Err(reject())
    }
    async fn drop_table(&self, _: &TableIdent) -> Result<()> {
        Err(reject())
    }
    async fn purge_table(&self, _: &TableIdent) -> Result<()> {
        Err(reject())
    }
    async fn table_exists(&self, _: &TableIdent) -> Result<bool> {
        Err(reject())
    }
    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> Result<()> {
        Err(reject())
    }
    async fn register_table(&self, _: &TableIdent, _: String) -> Result<Table> {
        Err(reject())
    }
    async fn unregister_table(&self, _: &TableIdent) -> Result<Table> {
        Err(reject())
    }
}
