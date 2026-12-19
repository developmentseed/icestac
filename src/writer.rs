//! Owned Item attempts, from metadata admission through guarded native publication.

// Temporary until the complete writer gains its public entry point in 6e.
#![cfg_attr(not(test), allow(dead_code))]

use std::panic::{AssertUnwindSafe, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use arrow_array::RecordBatchReader;
use futures::FutureExt;
use iceberg::{Catalog, Error as IcebergError, ErrorKind, TableIdent};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, oneshot};

use crate::binding::Binding;
use crate::scratch::Scratch;
use crate::{Error, Result};

mod guard;
mod rewrite;

#[derive(Debug, PartialEq, Eq)]
struct AttemptResult {
    inserted: u64,
    replaced: u64,
    snapshot_id: i64,
}

struct ItemWriter {
    config: Arc<AttemptConfig>,
    owner: Arc<Mutex<OwnerState>>,
}

struct AttemptConfig {
    catalog: Arc<dyn Catalog>,
    table: TableIdent,
    scratch_root: PathBuf,
    #[cfg(test)]
    events: tests::AttemptEvents,
}

enum OwnerState {
    Ready,
    Blocked,
    CommitUnknown(Arc<IcebergError>),
}

impl ItemWriter {
    fn new(catalog: Arc<dyn Catalog>, table: TableIdent, scratch_root: PathBuf) -> Self {
        Self {
            config: Arc::new(AttemptConfig {
                catalog,
                table,
                scratch_root,
                #[cfg(test)]
                events: tests::AttemptEvents::default(),
            }),
            owner: Arc::new(Mutex::new(OwnerState::Ready)),
        }
    }

    // The caller must keep driving its runtime until the worker drains, even
    // after dropping this future. On current-thread Tokio, a Handle is not a driver.
    async fn attempt(
        &self,
        input: impl RecordBatchReader + Send + 'static,
    ) -> Result<AttemptResult> {
        let owner = Arc::clone(&self.owner).lock_owned().await;
        match &*owner {
            OwnerState::Ready => {}
            OwnerState::Blocked => return Err(Error::AttemptBlocked(self.config.table.clone())),
            OwnerState::CommitUnknown(source) => {
                tracing::debug!(table = %self.config.table, %source, "Item owner awaits reconciliation");
                return Err(Error::AttemptBlocked(self.config.table.clone()));
            }
        }
        let runtime =
            Handle::try_current().map_err(|source| Error::AttemptRuntime(Box::new(source)))?;
        let config = Arc::clone(&self.config);
        let (reply, result) = oneshot::channel();
        thread::Builder::new()
            .name("icestac-attempt".into())
            .spawn(move || {
                let mut owner = owner;
                // A Tokio mutex doesn't poison on unwind. Never mark the
                // owner ready until the attempt and its teardown have stopped.
                *owner = OwnerState::Blocked;
                let result = runtime.block_on(config.run(input, &reply));
                *owner = match &result {
                    Err(Error::CommitUnknown { source, .. }) => {
                        OwnerState::CommitUnknown(Arc::clone(source))
                    }
                    _ => OwnerState::Ready,
                };
                drop(owner);
                let _ = reply.send(result);
            })
            .map_err(Error::AttemptSpawn)?;
        result
            .await
            .map_err(|source| Error::AttemptWorkerLost(Box::new(source)))?
    }
}

impl AttemptConfig {
    async fn run(
        &self,
        mut input: impl RecordBatchReader,
        reply: &oneshot::Sender<Result<AttemptResult>>,
    ) -> Result<AttemptResult> {
        let check_cancelled = || {
            if reply.is_closed() {
                Err(Error::AttemptCancelled)
            } else {
                Ok(())
            }
        };
        check_cancelled()?;
        #[cfg(test)]
        self.events.loading();
        let table = self.catalog.load_table(&self.table).await;
        check_cancelled()?;
        let table = table.map_err(|source| {
            let table = self.table.clone();
            let kind = source.kind();
            let source = Box::new(source);
            match kind {
                ErrorKind::NamespaceNotFound | ErrorKind::TableNotFound => {
                    Error::TableNotFound { table, source }
                }
                _ => Error::TableLoad { table, source },
            }
        })?;
        // Keep the native Table as the planning base: its identifier, metadata,
        // metadata location and (possibly absent) snapshot belong together.
        let base = rewrite::preflight(&table, &self.table, &check_cancelled).await?;
        check_cancelled()?;
        let declared = input.schema();
        check_cancelled()?;
        let binding = Binding::new(
            table.metadata().current_schema(),
            declared,
            table.identifier(),
        );
        check_cancelled()?;
        let binding = binding?;
        let mut scratch = match Scratch::new(&self.scratch_root, binding.storage_schema()) {
            Ok(scratch) => scratch,
            Err(error) => {
                // Report a failed teardown even when cancellation makes the
                // initialization error unobservable by the caller.
                if let Error::ScratchSetupCleanup { cleanup, .. } = &error {
                    let attempt_dir = match cleanup.as_ref() {
                        Error::ScratchIo { path, .. } => Some(path.as_path()),
                        _ => None,
                    };
                    self.warn_scratch_cleanup("scratch_setup_cleanup", attempt_dir, cleanup);
                }
                check_cancelled()?;
                return Err(error);
            }
        };

        // On unwind, release the scratch resources explicitly and resume the
        // panic. Neither the scratch contents nor the owner will be reused.
        let work = AssertUnwindSafe(async {
            loop {
                check_cancelled()?;
                let batch = input.next();
                check_cancelled()?;
                let Some(batch) = batch else { break };
                let batch = batch.map_err(Error::Reader)?;
                let normalized = binding.normalize(&batch);
                check_cancelled()?;
                let written = scratch.push(&normalized?);
                check_cancelled()?;
                written?;
            }
            check_cancelled()?;
            scratch.finish()?;
            let rewrite::Staging { outcome, paths } =
                base.stage(&mut scratch, &check_cancelled).await;
            let result = match outcome {
                Err(error) => Err(error),
                Ok(rewrite::Staged {
                    inserted,
                    replaced,
                    additions,
                    removals,
                }) => {
                    #[cfg(test)]
                    self.events.committing();
                    match check_cancelled() {
                        Err(cancelled) => Err(cancelled),
                        // This checkpoint is the boundary. Once admitted, drive
                        // native commit and classify the result without checking
                        // the waiter again, even if it stopped waiting.
                        Ok(()) => {
                            guard::commit(Arc::clone(&self.catalog), &table, additions, removals)
                                .await
                                .map(|snapshot_id| AttemptResult {
                                    inserted,
                                    replaced,
                                    snapshot_id,
                                })
                        }
                    }
                }
            };
            match &result {
                Ok(_) => {}
                Err(Error::CommitUnknown { source, .. }) => tracing::error!(
                    table = %self.table, attempt = ?scratch.path().file_name(),
                    phase = "commit_unknown", paths = ?paths, %source,
                    "Item commit outcome is unknown; preserving staged data and blocking owner"
                ),
                // Staging cannot publish, and guard guarantees all other
                // commit errors occurred before forwarding an update.
                Err(_) => {
                    for path in paths {
                        if let Err(source) = table.file_io().delete(&path).await {
                            tracing::warn!(
                                table = %self.table, attempt = ?scratch.path().file_name(),
                                phase = "data_cleanup", %path, %source,
                                "could not remove unpublished Item data file"
                            );
                        }
                    }
                }
            }
            result
        })
        .catch_unwind()
        .await;

        // Teardown is secondary and runs under the owner guard on every exit.
        #[cfg(test)]
        self.events.closing();
        let path = scratch.path().to_owned();
        if let Err(error) = scratch.close() {
            self.warn_scratch_cleanup("scratch_cleanup", Some(&path), &error);
        }
        match work {
            Ok(result) => result,
            Err(panic) => resume_unwind(panic),
        }
    }

    fn warn_scratch_cleanup(&self, phase: &'static str, attempt_dir: Option<&Path>, error: &Error) {
        let path = match error {
            Error::ScratchIo { path, .. } | Error::ScratchIndex { path, .. } => path,
            _ => attempt_dir.unwrap_or(&self.scratch_root),
        };
        tracing::warn!(
            table = %self.table,
            attempt = ?attempt_dir.and_then(Path::file_name),
            phase,
            path = %path.display(),
            source = %error,
            "could not clean up Item attempt scratch"
        );
    }
}

#[cfg(test)]
mod tests;
