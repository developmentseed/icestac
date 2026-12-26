//! Attempt-local fence around the pinned native transaction's catalog calls.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::spec::DataFile;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{
    Catalog, Error as IcebergError, ErrorKind, Namespace, NamespaceIdent, TableCommit,
    TableCreation, TableIdent, UpdateTableResult,
};

use crate::{Error, Result};

#[derive(Clone, Copy)]
pub(super) enum Action {
    Overwrite,
    Replace,
}

/// Drive one native transaction. Only `CommitUnknown` requires preserving staged
/// files and blocking the owner; all other errors occurred before forwarding.
pub(super) async fn publish(
    action: Action,
    catalog: Arc<dyn Catalog>,
    base: &Table,
    additions: Vec<DataFile>,
    removals: Vec<DataFile>,
) -> Result<i64> {
    let table = base.identifier();
    let failed = |source| Error::CommitFailed {
        table: table.clone(),
        source: Box::new(source),
    };
    let tx = Transaction::new(base);
    let tx = match action {
        Action::Overwrite => tx
            .overwrite()
            .add_data_files(additions)
            .delete_data_files(removals)
            .apply(tx),
        Action::Replace => tx
            .rewrite_files()
            .add_data_files(additions)
            .delete_data_files(removals)
            .apply(tx),
    }
    .map_err(failed)?;
    let guard = CommitCatalog {
        catalog,
        base,
        evidence: Mutex::new(Evidence::NotLoaded),
    };
    let native = tx.commit(&guard).await;
    match guard.evidence.into_inner().unwrap() {
        Evidence::Acknowledged(Ok(snapshot_id)) => {
            if let Err(source) = native {
                tracing::warn!(
                    %table,
                    snapshot_id,
                    phase = "commit_reconstruction",
                    %source,
                    "native transaction failed locally after a verified commit acknowledgement"
                );
            }
            Ok(snapshot_id)
        }
        Evidence::ForwardFailed(source) | Evidence::Acknowledged(Err(source)) => {
            Err(Error::CommitUnknown {
                table: table.clone(),
                source,
            })
        }
        Evidence::InFlight => Err(Error::CommitUnknown {
            table: table.clone(),
            source: Arc::new(native_error(
                native,
                "forwarded update has no acknowledgement",
            )),
        }),
        Evidence::StaleBase => Err(Error::CommitConflict {
            table: table.clone(),
            source: Box::new(native_error(
                native,
                "table changed since Item write planning",
            )),
        }),
        Evidence::NotLoaded | Evidence::Loading | Evidence::Verified => Err(failed(native_error(
            native,
            "native transaction did not forward an update",
        ))),
    }
}

fn native_error(native: iceberg::Result<Table>, fallback: &'static str) -> IcebergError {
    native
        .err()
        .unwrap_or_else(|| IcebergError::new(ErrorKind::Unexpected, fallback))
}

#[derive(Debug)]
enum Evidence {
    NotLoaded,
    Loading,
    StaleBase,
    Verified,
    InFlight,
    ForwardFailed(Arc<IcebergError>),
    Acknowledged(std::result::Result<i64, Arc<IcebergError>>),
}

#[derive(Debug)]
struct CommitCatalog<'a> {
    catalog: Arc<dyn Catalog>,
    base: &'a Table,
    evidence: Mutex<Evidence>,
}

impl CommitCatalog<'_> {
    fn verify_ack(&self, result: &UpdateTableResult) -> iceberg::Result<i64> {
        let metadata = result.metadata_ref();
        let base = self.base.metadata();
        let invalid = |reason| IcebergError::new(ErrorKind::DataInvalid, reason);
        if metadata.uuid() != base.uuid() {
            return Err(invalid("commit acknowledgement has a different table UUID"));
        }
        if result.metadata_location().is_empty() {
            return Err(invalid("commit acknowledgement has no metadata location"));
        }
        let snapshot_id = metadata
            .current_snapshot_id()
            .ok_or_else(|| invalid("commit acknowledgement has no current snapshot"))?;
        let snapshot = metadata
            .snapshot_by_id(snapshot_id)
            .filter(|snapshot| snapshot.snapshot_id() == snapshot_id)
            .ok_or_else(|| invalid("commit acknowledgement has an invalid current snapshot ID"))?;
        if base.snapshot_by_id(snapshot_id).is_some() {
            return Err(invalid("commit acknowledgement reuses a base snapshot ID")
                .with_context("snapshot_id", snapshot_id.to_string()));
        }
        let parent = snapshot.parent_snapshot_id();
        let expected_parent = base.current_snapshot_id();
        if parent != expected_parent {
            return Err(
                invalid("commit acknowledgement has a different snapshot parent")
                    .with_context("snapshot_id", snapshot_id.to_string())
                    .with_context("parent", format!("{parent:?}"))
                    .with_context("expected_parent", format!("{expected_parent:?}")),
            );
        }
        Ok(snapshot_id)
    }
}

fn unexpected(method: &'static str) -> IcebergError {
    IcebergError::new(
        ErrorKind::PreconditionFailed,
        "unexpected call to the guarded commit catalog",
    )
    .with_context("method", method)
}

fn fenced_error(message: &'static str, source: &Arc<IcebergError>) -> IcebergError {
    IcebergError::new(source.kind(), message)
        .with_source(Arc::clone(source))
        .with_retryable(false)
}

#[async_trait]
impl Catalog for CommitCatalog<'_> {
    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        if ident != self.base.identifier() {
            return Err(unexpected("load_table").with_context("table", ident.to_string()));
        }
        {
            let mut evidence = self.evidence.lock().unwrap();
            if !matches!(*evidence, Evidence::NotLoaded) {
                return Err(unexpected("load_table").with_context("reason", "repeat refresh"));
            }
            *evidence = Evidence::Loading;
        }
        let table = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|source| source.with_retryable(false))?;
        let different_ident = table.identifier() != ident;
        let different_metadata = table.metadata() != self.base.metadata();
        let different_location = table.metadata_location() != self.base.metadata_location();
        if different_ident || different_metadata || different_location {
            *self.evidence.lock().unwrap() = Evidence::StaleBase;
            return Err(IcebergError::new(
                ErrorKind::Commit(iceberg::CommitErrorKind::Conflict),
                "table changed since Item write planning",
            )
            .with_context("identifier_changed", different_ident.to_string())
            .with_context("metadata_changed", different_metadata.to_string())
            .with_context("metadata_location_changed", different_location.to_string())
            .with_context(
                "planned_snapshot_id",
                format!("{:?}", self.base.metadata().current_snapshot_id()),
            )
            .with_context(
                "refreshed_snapshot_id",
                format!("{:?}", table.metadata().current_snapshot_id()),
            ));
        }
        *self.evidence.lock().unwrap() = Evidence::Verified;
        Ok(table)
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<UpdateTableResult> {
        if commit.identifier() != self.base.identifier() {
            return Err(
                unexpected("update_table").with_context("table", commit.identifier().to_string())
            );
        }
        {
            let mut evidence = self.evidence.lock().unwrap();
            if !matches!(*evidence, Evidence::Verified) {
                return Err(unexpected("update_table")
                    .with_context("reason", "unverified base or repeat update"));
            }
            *evidence = Evidence::InFlight;
        }
        // No forwarded catalog error proves rejection, even if its kind is a conflict.
        let result = match self.catalog.update_table(commit).await {
            Ok(result) => result,
            Err(source) => {
                let source = Arc::new(source);
                let error = fenced_error("guarded catalog update failed", &source);
                *self.evidence.lock().unwrap() = Evidence::ForwardFailed(source);
                return Err(error);
            }
        };
        let ack = self.verify_ack(&result).map_err(Arc::new);
        let native_result = match &ack {
            Ok(_) => Ok(result),
            Err(source) => Err(fenced_error("invalid catalog acknowledgement", source)),
        };
        *self.evidence.lock().unwrap() = Evidence::Acknowledged(ack);
        native_result
    }

    async fn list_namespaces(
        &self,
        _: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        Err(unexpected("list_namespaces"))
    }

    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        Err(unexpected("create_namespace"))
    }

    async fn get_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<Namespace> {
        Err(unexpected("get_namespace"))
    }

    async fn namespace_exists(&self, _: &NamespaceIdent) -> iceberg::Result<bool> {
        Err(unexpected("namespace_exists"))
    }

    async fn update_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        Err(unexpected("update_namespace"))
    }

    async fn drop_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<()> {
        Err(unexpected("drop_namespace"))
    }

    async fn list_tables(&self, _: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        Err(unexpected("list_tables"))
    }

    async fn create_table(&self, _: &NamespaceIdent, _: TableCreation) -> iceberg::Result<Table> {
        Err(unexpected("create_table"))
    }

    async fn drop_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        Err(unexpected("drop_table"))
    }

    async fn purge_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        Err(unexpected("purge_table"))
    }

    async fn table_exists(&self, _: &TableIdent) -> iceberg::Result<bool> {
        Err(unexpected("table_exists"))
    }

    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> iceberg::Result<()> {
        Err(unexpected("rename_table"))
    }

    async fn register_table(&self, _: &TableIdent, _: String) -> iceberg::Result<Table> {
        Err(unexpected("register_table"))
    }

    async fn unregister_table(&self, _: &TableIdent) -> iceberg::Result<Table> {
        Err(unexpected("unregister_table"))
    }
}

#[cfg(test)]
pub(super) mod tests;
