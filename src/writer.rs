//! Owned Item attempts. This slice admits and spools input but never publishes.

// Temporary until the complete writer gains its public entry point in 6e.
#![cfg_attr(not(test), allow(dead_code))]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use arrow_array::RecordBatchReader;
use iceberg::spec::FormatVersion;
use iceberg::{Catalog, ErrorKind, TableIdent};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, oneshot};

use crate::binding::Binding;
use crate::scratch::Scratch;
use crate::{Error, Result};

mod guard;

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

#[derive(PartialEq, Eq)]
enum OwnerState {
    Ready,
    Blocked,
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
    async fn attempt(&self, input: impl RecordBatchReader + Send + 'static) -> Result<u64> {
        let owner = Arc::clone(&self.owner).lock_owned().await;
        if *owner == OwnerState::Blocked {
            return Err(Error::AttemptBlocked(self.config.table.clone()));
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
                // In this pre-publication slice every normal exit is safe.
                *owner = OwnerState::Ready;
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
        reply: &oneshot::Sender<Result<u64>>,
    ) -> Result<u64> {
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
        let metadata = table.metadata();
        let reason = if table.identifier() != &self.table {
            Some("catalog returned a different table identifier")
        } else if table.readonly() {
            Some("table is read-only")
        } else if table.metadata_location().is_none_or(str::is_empty) {
            Some("table has no metadata location")
        } else if metadata.format_version() != FormatVersion::V3 {
            Some("table is not Iceberg v3")
        } else if !metadata.default_partition_spec().is_unpartitioned() {
            Some("default partition spec is not unpartitioned")
        } else if !metadata.default_sort_order().is_unsorted() {
            Some("default sort order is not unsorted")
        } else {
            None
        };
        if let Some(reason) = reason {
            return Err(Error::UnsupportedLayout {
                table: self.table.clone(),
                reason,
            });
        }
        // Phase 6d must also check active specs and delete files before input access.
        check_cancelled()?;
        let declared = input.schema();
        check_cancelled()?;
        let binding = Binding::new(metadata.current_schema(), declared, table.identifier());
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

        let result = (|| {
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
            let submitted = scratch.finish();
            check_cancelled()?;
            submitted
        })();

        // Attempt cleanup on every normal spool exit, including cancellation.
        // A cleanup error is secondary; it must not change the attempt outcome.
        #[cfg(test)]
        self.events.closing();
        let path = scratch.path().to_owned();
        if let Err(error) = scratch.close() {
            self.warn_scratch_cleanup("scratch_cleanup", Some(&path), &error);
        }
        check_cancelled()?;
        result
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

mod rewrite;

#[cfg(test)]
mod tests;
