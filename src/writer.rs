//! Owned Item attempts, from metadata admission through guarded native publication.

use std::panic::{AssertUnwindSafe, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as PathLock};
use std::thread;

use arrow_array::{RecordBatch, RecordBatchReader};
use futures::FutureExt;
use iceberg::table::Table;
use iceberg::{Catalog, Error as IcebergError, ErrorKind, TableIdent};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, oneshot};

use crate::binding::Binding;
use crate::scratch::Scratch;
use crate::{Error, Limit, Result};

pub(crate) mod guard;
mod rewrite;
pub(crate) use rewrite::validate_layout;

enum Attempt {
    Post(Box<dyn RecordBatchReader + Send>, WriteMode, WriterLimits),
    Compact { remaining: u64 },
}

#[derive(Debug, PartialEq, Eq)]
enum Compaction {
    NoPair,
    NoReduction,
    Replaced(i64),
}

enum Outcome {
    Posted(PostResult),
    Compacted(Compaction),
}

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
    /// Partitioned or sorted writes give the remaining budget to the sort's
    /// spill manager. Spill failures return [`Error::RewriteOrder`].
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
/// The table must already exist and be an Iceberg v3 Item table without live
/// delete files. The writer honors identity and temporal partitions and
/// identity sort keys on supported top-level columns. It sorts new files,
/// not the entire partition across posts. The caller supplies a
/// private local scratch root, preferably on a quota-controlled volume.
/// Scratch is temporary, not a recovery log. Schema evolution is not provided.
/// [`StacCatalog::create_item_table`](crate::StacCatalog::create_item_table)
/// creates a supported table.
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
            .field("collection_id", &self.config.collection_id)
            .field("scratch_root", &self.config.scratch_root)
            .finish_non_exhaustive()
    }
}

struct AttemptConfig {
    catalog: Arc<dyn Catalog>,
    table: TableIdent,
    collection_id: String,
    scratch_root: PathBuf,
    #[cfg(test)]
    events: tests::AttemptEvents,
}

/// Check that [`ItemWriter`] could post to `table`, from metadata and manifests only.
pub(crate) async fn check_item_table(table: &Table) -> Result<()> {
    Binding::validate_committed(table.metadata().current_schema())?;
    rewrite::inspect(table, table.identifier(), &|| Ok(()), |_| {}).await?;
    Ok(())
}

enum OwnerState {
    Ready,
    Blocked,
    CommitUnknown(Arc<IcebergError>),
}

impl ItemWriter {
    /// Bind an existing table identifier, the ID of the Collection whose Items
    /// it holds, and a private local scratch root.
    ///
    /// The Collection ID need not match the table name. For a Collection kept in
    /// a [`StacCatalog`](crate::StacCatalog), take the identifier from
    /// [`StacCatalog::item_table`](crate::StacCatalog::item_table) and pass the
    /// same ID here.
    ///
    /// This does not access the catalog or create the table or scratch root.
    /// The caller must uphold the ownership and runtime requirements described
    /// on [`ItemWriter`].
    pub fn new(
        catalog: Arc<dyn Catalog>,
        table: TableIdent,
        collection_id: impl Into<String>,
        scratch_root: PathBuf,
    ) -> Self {
        Self {
            config: Arc::new(AttemptConfig {
                catalog,
                table,
                collection_id: collection_id.into(),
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
    /// existing table. Every row's `collection` must equal the owner's Collection ID.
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
        match self
            .attempt(Attempt::Post(Box::new(input), mode, self.limits))
            .await?
        {
            Outcome::Posted(result) => Ok(result),
            Outcome::Compacted(_) => unreachable!("post cannot compact"),
        }
    }

    // Private until scheduling and cross-invocation ownership are defined.
    #[cfg_attr(not(test), allow(dead_code))]
    async fn compact(&self, bytes: u64) -> Result<Compaction> {
        match self.attempt(Attempt::Compact { remaining: bytes }).await? {
            Outcome::Compacted(result) => Ok(result),
            Outcome::Posted(_) => unreachable!("compaction cannot post"),
        }
    }

    async fn attempt(&self, request: Attempt) -> Result<Outcome> {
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
                let result = runtime.block_on(config.run(request, &reply));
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
        mut request: Attempt,
        reply: &oneshot::Sender<Result<Outcome>>,
    ) -> Result<Outcome> {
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
        let mut group = Vec::new();
        let base = rewrite::inspect(&table, &self.table, &check_cancelled, |file| {
            if let Attempt::Compact { remaining } = &mut request {
                let size = file.file_size_in_bytes();
                if group.len() < 2 && size > 0 && size <= *remaining && file.record_count() > 0 {
                    *remaining -= size;
                    group.push(file.clone());
                }
            }
        })
        .await?;
        check_cancelled()?;
        // Keep the tracker outside the unwind boundary, including during stage.
        let mut paths = Arc::new(PathLock::new(Vec::new()));
        let mut scratch = None;
        let work = AssertUnwindSafe(async {
            let result = async {
                let (action, staged) = match &mut request {
                    Attempt::Compact { .. } => {
                        Binding::validate_committed(table.metadata().current_schema())?;
                        let Ok(pair) = group.try_into() else {
                            return Ok(Outcome::Compacted(Compaction::NoPair));
                        };
                        (
                            guard::Action::Replace,
                            base.compact(pair, &check_cancelled, &paths).await?,
                        )
                    }
                    Attempt::Post(input, mode, limits) => {
                        let spool = self.spool(
                            &table,
                            input.as_mut(),
                            *limits,
                            &check_cancelled,
                            &mut scratch,
                        )?;
                        (
                            guard::Action::Overwrite,
                            base.stage_files(spool, *mode, *limits, &check_cancelled, &paths)
                                .await?,
                        )
                    }
                };
                let rewrite::Staged {
                    inserted,
                    replaced,
                    additions,
                    removals,
                } = staged;
                if matches!(action, guard::Action::Replace) && additions.len() != 1 {
                    return Ok(Outcome::Compacted(Compaction::NoReduction));
                }
                #[cfg(test)]
                self.events.committing();
                // Once admitted, finish publication even if the waiter disappears.
                check_cancelled()?;
                let snapshot_id = guard::publish(
                    action,
                    Arc::clone(&self.catalog),
                    &table,
                    additions,
                    removals,
                )
                .await?;
                Ok(match action {
                    guard::Action::Overwrite => Outcome::Posted(PostResult {
                        inserted,
                        replaced,
                        snapshot_id,
                    }),
                    guard::Action::Replace => Outcome::Compacted(Compaction::Replaced(snapshot_id)),
                })
            }
            .await;
            // The writer is closed. Borrow paths without a lock across I/O.
            let paths = Arc::get_mut(&mut paths)
                .expect("staging writer released path tracker")
                .get_mut()
                .expect("staging path tracker lock");
            self.finish_data(&table, scratch.as_ref(), paths, &result)
                .await;
            result
        })
        .catch_unwind()
        .await;
        if work.is_err() {
            let paths = paths
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tracing::error!(
                table = %self.table, attempt = ?scratch.as_ref().and_then(|s| s.path().file_name()),
                phase = "worker_panic", paths = ?*paths,
                "Item attempt panicked; preserving staged data and blocking owner"
            );
        }
        if let Some(scratch) = scratch {
            let dir = scratch.path().to_owned();
            #[cfg(test)]
            self.events.closing();
            if let Err(error) = scratch.close() {
                self.warn_scratch_cleanup("scratch_cleanup", Some(&dir), &error);
            }
        }
        match work {
            Ok(result) => result,
            Err(panic) => resume_unwind(panic),
        }
    }

    /// Delete only paths known to be unpublished. A forwarded update without
    /// a verified acknowledgement can still make every staged file live.
    async fn finish_data(
        &self,
        table: &Table,
        scratch: Option<&Scratch>,
        paths: &[String],
        result: &Result<Outcome>,
    ) {
        let attempt = scratch.and_then(|s| s.path().file_name());
        match result {
            Ok(Outcome::Posted(_) | Outcome::Compacted(Compaction::Replaced(_))) => return,
            Err(Error::CommitUnknown { source, .. }) => {
                tracing::error!(
                    table = %self.table, ?attempt, phase = "commit_unknown", ?paths, %source,
                    "Item commit outcome is unknown; preserving staged data and blocking owner"
                );
                return;
            }
            Ok(Outcome::Compacted(Compaction::NoReduction | Compaction::NoPair)) => {}
            Err(source) => {
                if !paths.is_empty() {
                    tracing::warn!(
                        table = %self.table, ?attempt, phase = "unpublished_rewrite",
                        path = ?paths.last(), staged_paths = paths.len(), %source,
                        "Item rewrite stopped; unpublished files may remain until cleanup"
                    );
                }
            }
        }
        for path in paths {
            if let Err(source) = table.file_io().delete(path).await {
                tracing::warn!(
                    table = %self.table, ?attempt, phase = "data_cleanup", %path, %source,
                    "could not remove unpublished Item data file"
                );
            }
        }
    }

    fn spool<'a>(
        &self,
        table: &Table,
        input: &mut dyn RecordBatchReader,
        limits: WriterLimits,
        check_cancelled: &dyn Fn() -> Result<()>,
        slot: &'a mut Option<Scratch>,
    ) -> Result<&'a mut Scratch> {
        let declared = input.schema();
        check_cancelled()?;
        let binding = Binding::new(
            table.metadata().current_schema(),
            declared,
            &self.collection_id,
        );
        check_cancelled()?;
        let binding = binding?;
        let scratch = match Scratch::new(&self.scratch_root, binding.storage_schema()) {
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
        let scratch = slot.insert(scratch);
        #[cfg(test)]
        self.events.scratch_created(scratch);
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
            limits.check_scratch(scratch)?;
        }
        check_cancelled()?;
        scratch.finish()?;
        limits.check_scratch(scratch)?;
        Ok(scratch)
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
