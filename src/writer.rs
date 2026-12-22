//! Owned Item attempts, from metadata admission through guarded native publication.

use std::panic::{AssertUnwindSafe, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use arrow_array::{RecordBatch, RecordBatchReader};
use futures::FutureExt;
use iceberg::{Catalog, Error as IcebergError, ErrorKind, TableIdent};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, oneshot};

use crate::binding::Binding;
use crate::scratch::Scratch;
use crate::{Error, Limit, Result};

mod guard;
mod rewrite;

/// How [`ItemWriter::post`] handles IDs already in the table.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WriteMode {
    /// Scan all live IDs and fully replace matching Items, preserving row IDs.
    #[default]
    Upsert,
    /// Insert every submitted Item without checking live IDs. The caller must
    /// guarantee they are new. A collision leaves duplicate Items in the table
    /// and a later upsert of that ID fails.
    Append,
}

/// Counts and snapshot ID for a successfully committed post.
///
/// This type is `#[non_exhaustive]`: callers read its fields but cannot
/// construct it, so later releases can add fields without a breaking change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PostResult {
    /// Number of newly inserted Items.
    pub inserted: u64,
    /// Number of existing Items replaced by ID.
    pub replaced: u64,
    /// ID of the committed snapshot.
    pub snapshot_id: i64,
}

/// Opt-in limits that make an attempt fail early with [`Error::LimitExceeded`].
///
/// The default is unlimited. Limits are guard rails for measurable inputs, not
/// hard guarantees: they are not an RSS cap or a disk quota, and they do not
/// bound memory used by the reader, Iceberg, Parquet or the allocator. Use a
/// quota-controlled scratch volume and process-level limits for enforcement.
///
/// This type is `#[non_exhaustive]`, so build it from [`WriterLimits::default`]
/// with the `with_*` methods. Apply it with [`ItemWriter::with_limits`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct WriterLimits {
    /// Maximum bytes of attempt scratch: the Arrow IPC stream plus the SQLite
    /// index file and any journal or WAL file, read from file metadata.
    ///
    /// Checked after each spooled batch, after the spool is finished, and once
    /// more after live rows are matched and before rewrite output begins. It
    /// is approximate between those checkpoints: one batch (and its index
    /// growth) can overshoot the limit before it is detected. A failure
    /// removes the attempt scratch like any other pre-publication error.
    pub max_scratch_bytes: Option<u64>,
    /// Maximum [`RecordBatch::get_array_memory_size`] of one nonempty input
    /// batch, checked right after the reader returns it and before it is
    /// normalized or spooled.
    ///
    /// This measures Arrow buffer capacity, so buffers shared with other
    /// batches or sliced from a larger allocation can be over-counted. It is
    /// not an RSS cap: normalization makes an additional copy of the batch.
    pub max_batch_bytes: Option<usize>,
}

impl WriterLimits {
    /// Limit attempt scratch bytes; see [`WriterLimits::max_scratch_bytes`].
    #[must_use]
    pub fn with_max_scratch_bytes(mut self, bytes: u64) -> Self {
        self.max_scratch_bytes = Some(bytes);
        self
    }

    /// Limit the Arrow memory of one input batch; see [`WriterLimits::max_batch_bytes`].
    #[must_use]
    pub fn with_max_batch_bytes(mut self, bytes: usize) -> Self {
        self.max_batch_bytes = Some(bytes);
        self
    }

    pub(crate) fn check_batch(&self, batch: &RecordBatch) -> Result<()> {
        let observed = batch.get_array_memory_size();
        match self.max_batch_bytes {
            Some(configured) if batch.num_rows() > 0 && observed > configured => {
                Err(Error::LimitExceeded {
                    limit: Limit::BatchBytes,
                    configured: u64::try_from(configured).unwrap_or(u64::MAX),
                    observed: u64::try_from(observed).unwrap_or(u64::MAX),
                })
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn check_scratch(&self, scratch: &Scratch) -> Result<()> {
        let Some(configured) = self.max_scratch_bytes else {
            return Ok(());
        };
        let observed = scratch.bytes()?;
        if observed > configured {
            return Err(Error::LimitExceeded {
                limit: Limit::ScratchBytes,
                configured,
                observed,
            });
        }
        Ok(())
    }
}

/// The exclusive in-process owner of writes to one physical Item table.
///
/// Construct one owner per physical table and share it between callers, for
/// example with `Arc<ItemWriter>`. Exclude independent owners (including table
/// aliases), external writes and maintenance for the lifetime of the owner.
/// This process-local guard is not a distributed lock.
///
/// The table must already exist and be a supported unpartitioned, unsorted
/// Iceberg v3 Item table without live delete files. The caller supplies a
/// private local scratch root, preferably on a quota-controlled volume.
/// Scratch is temporary, not a recovery log. Table creation and schema
/// evolution are not provided.
///
/// Keep the Tokio runtime running and driving I/O until every admitted attempt
/// drains, even after its caller cancels or drops the last public handle. A
/// current-thread runtime must itself be polled; its handle alone is not a
/// driver. Cancellation does not imply rollback. If a commit outcome is
/// unknown, the owner blocks further posts: there is no automatic retry or
/// owner reset. Reconcile externally before replacing an uncertain owner.
pub struct ItemWriter {
    config: Arc<AttemptConfig>,
    owner: Arc<Mutex<OwnerState>>,
    limits: WriterLimits,
}

impl std::fmt::Debug for ItemWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ItemWriter")
            .field("table", &self.config.table)
            .field("scratch_root", &self.config.scratch_root)
            .finish_non_exhaustive()
    }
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
    /// Bind an existing table identifier and private local scratch root.
    ///
    /// This does not access the catalog or create the table or scratch root.
    /// The caller must uphold the ownership and runtime requirements described
    /// on [`ItemWriter`].
    pub fn new(catalog: Arc<dyn Catalog>, table: TableIdent, scratch_root: PathBuf) -> Self {
        Self {
            config: Arc::new(AttemptConfig {
                catalog,
                table,
                scratch_root,
                #[cfg(test)]
                events: tests::AttemptEvents::default(),
            }),
            owner: Arc::new(Mutex::new(OwnerState::Ready)),
            limits: WriterLimits::default(),
        }
    }

    /// Apply opt-in [`WriterLimits`] to every later post of this owner.
    ///
    /// A post that exceeds a limit fails with [`Error::LimitExceeded`] before
    /// publication: no snapshot is added, unpublished data files and attempt
    /// scratch are removed, and the owner stays ready. Limits are off by
    /// default and are not hard memory or disk guarantees; see
    /// [`WriterLimits`] for what is measured and when.
    #[must_use]
    pub fn with_limits(mut self, limits: WriterLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Publish Items in one snapshot. Pass [`WriteMode::Upsert`] unless you
    /// know all IDs are new. [`WriteMode::Append`] counts every row as inserted.
    ///
    /// The reader must own its input and declare a schema compatible with the
    /// existing table. The whole table name is the expected Collection ID.
    /// Empty submissions, duplicate IDs within the submission and invalid rows are rejected,
    /// including geometry that is malformed WKB or fails OGC validity. A
    /// repeated post can create another snapshot; there is no automatic retry.
    ///
    /// Call this from within a Tokio runtime; otherwise it fails with
    /// [`Error::AttemptRuntime`] before any work.
    ///
    /// Dropping a queued future removes the waiter. An admitted attempt checks
    /// cancellation before commit, but a blocking reader must first return.
    /// Once commit starts it continues after cancellation, so a caller that
    /// drops the future at that point cannot tell whether the commit happened:
    /// cancellation does not imply rollback. Keep driving the runtime until the
    /// attempt drains; see [`ItemWriter`] for ownership requirements.
    ///
    /// A rejected base is reported as [`Error::CommitConflict`]; start over
    /// with a new reader. [`Error::CommitUnknown`] or a lost worker
    /// ([`Error::AttemptWorkerLost`]) leaves the owner blocked, so later posts
    /// fail with [`Error::AttemptBlocked`] without touching the catalog or the
    /// reader. A scratch cleanup failure alone does not change the outcome of
    /// a published post.
    pub async fn post(
        &self,
        input: impl RecordBatchReader + Send + 'static,
        mode: WriteMode,
    ) -> Result<PostResult> {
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
        let limits = self.limits;
        let (reply, result) = oneshot::channel();
        thread::Builder::new()
            .name("icestac-attempt".into())
            .spawn(move || {
                let mut owner = owner;
                // A Tokio mutex doesn't poison on unwind. Never mark the
                // owner ready until the attempt and its teardown have stopped.
                *owner = OwnerState::Blocked;
                let result = runtime.block_on(config.run(input, mode, limits, &reply));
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
        mode: WriteMode,
        limits: WriterLimits,
        reply: &oneshot::Sender<Result<PostResult>>,
    ) -> Result<PostResult> {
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
        #[cfg(test)]
        self.events.scratch_created(&mut scratch);

        // On unwind, release the scratch resources explicitly and resume the
        // panic. Neither the scratch contents nor the owner will be reused.
        // Staged paths live outside the attempt future so a panic after
        // staging can still report them. `None` means staging never returned.
        let mut staged = None;
        let work = AssertUnwindSafe(async {
            loop {
                check_cancelled()?;
                let batch = input.next();
                check_cancelled()?;
                let Some(batch) = batch else { break };
                let batch = batch.map_err(Error::Reader)?;
                limits.check_batch(&batch)?;
                let normalized = binding.normalize(&batch);
                check_cancelled()?;
                let written = scratch.push(&normalized?);
                check_cancelled()?;
                written?;
                limits.check_scratch(&scratch)?;
            }
            check_cancelled()?;
            scratch.finish()?;
            limits.check_scratch(&scratch)?;
            // The key scan grows the index, so staging checks the limit once
            // more after matching and before any rewrite output.
            let rewrite::Staging { outcome, paths } = base
                .stage(&mut scratch, mode, limits, &check_cancelled)
                .await;
            let paths = staged.insert(paths);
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
                                .map(|snapshot_id| PostResult {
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
                    for path in paths.iter() {
                        if let Err(source) = table.file_io().delete(path).await {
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
            Err(panic) => {
                tracing::error!(
                    table = %self.table, attempt = ?path.file_name(),
                    phase = "worker_panic", paths = ?staged,
                    "Item attempt panicked; preserving staged data and blocking owner"
                );
                resume_unwind(panic)
            }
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
