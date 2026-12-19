//! Preflight and stage native data-file changes against one immutable base.

use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_cast::cast;
use arrow_schema::{DataType, SchemaRef};
use arrow_select::filter::filter_record_batch;
use futures::{TryStreamExt, stream};
use iceberg::arrow::{ArrowReaderOptions, schema_to_arrow_schema};
use iceberg::io::OutputFile;
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_COL_NAME_POS,
    RESERVED_COL_NAME_ROW_ID, last_updated_sequence_number_field, row_id_field,
};
use iceberg::scan::FileScanTaskStream;
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType, PartitionKey,
    SortOrder, Struct,
};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::{DataFileWriter, DataFileWriterBuilder};
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::{FileWriterBuilder, ParquetWriter, ParquetWriterBuilder};
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{ErrorKind, TableIdent};
use uuid::Uuid;

use crate::scratch::Scratch;
use crate::{Error, Result};

/// The same native table must be used for admission, matching, and rewrite.
#[derive(Debug)]
pub(super) struct RewriteBase<'a> {
    table: &'a Table,
    live_rows: u64,
}

/// Data staged for, but not yet handed to, the native transaction.
#[derive(Debug)]
pub(super) struct Staged {
    pub(super) inserted: u64,
    pub(super) replaced: u64,
    pub(super) additions: Vec<DataFile>,
    pub(super) removals: Vec<DataFile>,
}

/// Always return exact paths handed to the writer, even if no descriptors could be closed.
/// A path may not exist if its file initialization failed. Only the attempt owner decides cleanup.
#[derive(Debug)]
pub(super) struct Staging {
    pub(super) outcome: Result<Staged>,
    pub(super) paths: Vec<String>,
}

/// Admit the target from metadata alone, before obtaining even the reader's schema.
pub(super) async fn preflight<'a>(
    table: &'a Table,
    requested: &TableIdent,
    check: &dyn Fn() -> Result<()>,
) -> Result<RewriteBase<'a>> {
    check()?;
    let metadata = table.metadata();
    let layout = |reason| Error::UnsupportedLayout {
        table: requested.clone(),
        reason,
    };
    if table.identifier() != requested {
        return Err(layout("catalog returned a different table identifier"));
    }
    if table.readonly() {
        return Err(layout("table is read-only"));
    }
    if table.metadata_location().is_none_or(str::is_empty) {
        return Err(layout("table has no metadata location"));
    }
    if metadata.format_version() != FormatVersion::V3 {
        return Err(layout("table is not Iceberg v3"));
    }
    if !metadata.default_partition_spec().is_unpartitioned() {
        return Err(layout("default partition spec is not unpartitioned"));
    }
    let unsorted = SortOrder::unsorted_order().order_id;
    if metadata.default_sort_order_id() != unsorted
        || !metadata
            .sort_order_by_id(unsorted)
            .is_some_and(|order| order.is_unsorted())
    {
        return Err(layout("default sort order is not unsorted"));
    }
    let properties = metadata.table_properties();
    if properties
        .encryption_key_id()
        .map_err(native("resolve table encryption"))?
        .is_some()
    {
        return Err(layout("encrypted output is not supported"));
    }
    let Some(snapshot_id) = metadata.current_snapshot_id() else {
        return Ok(RewriteBase {
            table,
            live_rows: 0,
        });
    };
    let snapshot = metadata
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| layout("current snapshot is missing"))?;
    let manifests = table
        .manifest_list_reader(snapshot)
        .load()
        .await
        .map_err(native("load base manifest list"))?;
    check()?;
    let reader = table.manifest_reader();
    let mut live_rows = 0_u64;
    for entry in manifests.entries() {
        check()?;
        // Inspect entries even if the summary says there are no live files.
        // The native scan can skip such a manifest, which is not proof of no live deletes.
        let manifest = reader
            .read(entry)
            .await
            .map_err(native("read base manifest"))?;
        check()?;
        if *manifest.metadata().content() != entry.content {
            return Err(layout(
                "manifest list and manifest disagree on content type",
            ));
        }
        let spec = manifest.metadata().partition_spec();
        for live in manifest.entries().iter().filter(|file| file.is_alive()) {
            check()?;
            let file = live.data_file();
            if entry.content != ManifestContentType::Data
                || file.content_type() != DataContentType::Data
            {
                return Err(layout("snapshot has live delete files"));
            }
            if !entry.has_added_files() && !entry.has_existing_files() {
                return Err(layout(
                    "manifest summary hides live files from scan planning",
                ));
            }
            if !spec.is_unpartitioned()
                || spec.spec_id() != entry.partition_spec_id
                || metadata
                    .partition_spec_by_id(entry.partition_spec_id)
                    .is_none_or(|known| known.as_ref() != spec)
                || file.partition().fields().len() != spec.fields().len()
                || file.partition().iter().any(|value| value.is_some())
            {
                return Err(layout("live file uses a partitioned or unknown spec"));
            }
            // Iceberg treats an absent file sort ID as unsorted. A nonzero ID
            // must not be treated as unsorted merely because its definition is gone.
            if file
                .sort_order_id()
                .is_some_and(|id| i64::from(id) != unsorted)
            {
                return Err(layout("live file uses a sorted or unknown sort order"));
            }
            if file.file_format() != DataFileFormat::Parquet || file.file_path().is_empty() {
                return Err(layout(
                    "live file is not readable Parquet with a known path",
                ));
            }
            if file.key_metadata().is_some() {
                return Err(layout("encrypted data files are not supported"));
            }
            live_rows = live_rows.checked_add(file.record_count()).ok_or_else(|| {
                Error::rewrite_coverage(Some(file.file_path()), "base record count overflow")
            })?;
        }
    }
    Ok(RewriteBase { table, live_rows })
}

impl RewriteBase<'_> {
    /// Match and stage one finished spool, closing the writer on every normal exit.
    /// Whether it succeeds or fails, the caller must discard this scratch, not retry it.
    pub(super) async fn stage(
        &self,
        scratch: &mut Scratch,
        check: &dyn Fn() -> Result<()>,
    ) -> Staging {
        let paths = Arc::new(Mutex::new(Vec::new()));
        let outcome = self.stage_files(scratch, check, &paths).await;
        let paths = Arc::try_unwrap(paths)
            .expect("staging writer released path tracker")
            .into_inner()
            .expect("staging path tracker lock");
        if let Err(source) = &outcome
            && !paths.is_empty()
        {
            tracing::warn!(
                table = %self.table.identifier(), attempt = ?scratch.path().file_name(),
                phase = "stage_rewrite", path = ?paths.last(), staged_paths = paths.len(),
                source = %source, "staging stopped; unpublished files may remain until cleanup"
            );
        }
        Staging { outcome, paths }
    }

    async fn stage_files(
        &self,
        scratch: &mut Scratch,
        check: &dyn Fn() -> Result<()>,
        paths: &Arc<Mutex<Vec<String>>>,
    ) -> Result<Staged> {
        let table = self.table;
        #[cfg(test)]
        let hooks = faults::lookup(table.metadata().location());
        check()?;
        let submitted = scratch.submitted()?;
        let mut replaced = 0_u64;
        let mut removals = Vec::new();
        if let Some(snapshot) = table.metadata().current_snapshot() {
            // A scan without explicit time travel uses the current schema of
            // this immutable Table, not the historical snapshot's write schema.
            let scan = table
                .scan()
                .with_concurrency_limit(1)
                .select(["id", RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_ROW_ID])
                .build()
                .map_err(native("build live Item key scan"))?;
            let mut keys = scan
                .to_arrow(scan_options())
                .await
                .map_err(native("plan live Item key scan"))?;
            let mut seen = 0_u64;
            loop {
                check()?;
                let next = keys
                    .try_next()
                    .await
                    .map_err(native("read live Item keys"))?;
                #[cfg(test)]
                if let (Some(hooks), Some(_)) = (&hooks, &next) {
                    hooks.key_scan_batch();
                }
                check()?;
                let Some(batch) = next else { break };
                seen = add_rows(seen, batch.num_rows())?;
                let ids = item_ids(&batch)?;
                let paths = file_paths(&batch)?;
                let row_ids = longs(&batch, RESERVED_COL_NAME_ROW_ID)?;
                replaced = replaced
                    .checked_add(
                        scratch.record_matches(
                            ids.iter()
                                .zip(paths)
                                .zip(row_ids.iter())
                                .map(|((id, path), row_id)| (id, path, row_id)),
                            check,
                        )?,
                    )
                    .ok_or(Error::ScratchRowOverflow)?;
            }
            if seen != self.live_rows {
                return Err(Error::rewrite_coverage(
                    None,
                    "key scan row count differs from base manifests",
                ));
            }
            if replaced != 0 {
                check()?;
                let manifests = table
                    .manifest_list_reader(snapshot)
                    .load()
                    .await
                    .map_err(native("load removal manifest list"))?;
                check()?;
                let reader = table.manifest_reader();
                for entry in manifests.entries() {
                    check()?;
                    let manifest = reader
                        .read(entry)
                        .await
                        .map_err(native("read removal manifest"))?;
                    check()?;
                    for live in manifest.entries().iter().filter(|file| file.is_alive()) {
                        check()?;
                        let file = live.data_file();
                        if scratch.register_removal(file.file_path(), file.record_count())? {
                            removals.push(file.clone());
                        }
                    }
                }
            }
        }
        let inserted = submitted.checked_sub(replaced).ok_or_else(|| {
            Error::rewrite_coverage(None, "more matched rows than submitted rows")
        })?;

        let physical = table
            .current_schema_ref()
            .as_ref()
            .clone()
            .into_builder()
            .with_fields([
                row_id_field().clone(),
                last_updated_sequence_number_field().clone(),
            ])
            .build()
            .map_err(native("build physical lineage schema"))?;
        let layout = Arc::new(
            schema_to_arrow_schema(&physical).map_err(native("resolve Arrow lineage schema"))?,
        );
        let mut tasks = None;
        if replaced != 0 {
            let names = layout
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .chain([RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS]);
            let scan = table
                .scan()
                .with_concurrency_limit(1)
                .select(names)
                .build()
                .map_err(native("build affected file scan"))?;
            check()?;
            tasks = Some(
                scan.plan_files()
                    .await
                    .map_err(native("plan affected file scan"))?,
            );
            check()?;
        }
        let properties = table.metadata().table_properties();
        let parquet = ParquetWriterBuilder::from_table_properties(&properties, Arc::new(physical))
            .map_err(native("configure Parquet writer"))?;
        let rolling = RollingFileWriterBuilder::new(
            TrackedParquet {
                parquet,
                paths: Arc::clone(paths),
            },
            properties
                .write_target_file_size_bytes()
                .map_err(native("resolve target file size"))?,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata())
                .map_err(native("resolve data file location"))?,
            DefaultFileNameGenerator::new(
                Uuid::new_v4().to_string(),
                None,
                DataFileFormat::Parquet,
            ),
        );
        let spec = table.metadata().default_partition_spec();
        let partition = PartitionKey::new(
            spec.as_ref().clone(),
            table.current_schema_ref(),
            // The pin also considers a spec of only void transforms
            // unpartitioned. Those fields still need explicit null slots.
            Struct::from_iter(std::iter::repeat_n(None, spec.fields().len())),
        );
        check()?;
        let mut writer = DataFileWriterBuilder::new(rolling)
            .build(Some(partition))
            .await
            .map_err(native("open rolling data writer"))?;
        let written = async {
            check()?;
            let survivors = match tasks {
                Some(tasks) => {
                    self.rewrite_survivors(scratch, tasks, &layout, &mut writer, check)
                        .await?
                }
                None => 0,
            };
            scratch.verify_removals(check)?;
            let mut replay = scratch.replay(check)?;
            while let Some((batch, row_ids)) = replay.next_batch(check)? {
                let mut columns = batch.columns().to_vec();
                columns.push(Arc::new(row_ids));
                columns.push(Arc::new(Int64Array::new_null(batch.num_rows())));
                let output = RecordBatch::try_new(layout.clone(), columns).map_err(|source| {
                    Error::RewriteArrow {
                        operation: "assemble replay batch",
                        source,
                    }
                })?;
                check()?;
                writer
                    .write(output)
                    .await
                    .map_err(native("write replay batch"))?;
                check()?;
            }
            survivors
                .checked_add(submitted)
                .ok_or(Error::ScratchRowOverflow)
        }
        .await;

        // Do not short-circuit on a scan, write or cancellation error; close the
        // native writer and retain paths even if close returns no descriptors.
        let closed = writer
            .close()
            .await
            .map_err(native("close rolling data writer"));
        let expected = match written {
            Ok(expected) => expected,
            Err(primary) => {
                if let Err(source) = closed {
                    tracing::warn!(
                        table = %table.identifier(), attempt = ?scratch.path().file_name(),
                        phase = "close_rewrite", path = ?paths.lock().expect("staging path tracker lock").last(),
                        source = %source, "could not close Item rewrite writer after staging stopped"
                    );
                }
                return Err(primary);
            }
        };
        let additions = closed?;
        check()?;
        let staged_rows = additions.iter().try_fold(0_u64, |total, file| {
            total
                .checked_add(file.record_count())
                .ok_or(Error::ScratchRowOverflow)
        })?;
        if staged_rows != expected
            || !additions.iter().map(DataFile::file_path).eq(paths
                .lock()
                .expect("staging path tracker lock")
                .iter()
                .map(String::as_str))
        {
            return Err(Error::rewrite_coverage(
                None,
                "staged file paths or row count differ from writer output",
            ));
        }
        Ok(Staged {
            inserted,
            replaced,
            additions,
            removals,
        })
    }

    async fn rewrite_survivors(
        &self,
        scratch: &mut Scratch,
        mut tasks: FileScanTaskStream,
        layout: &SchemaRef,
        writer: &mut StagingWriter,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<u64> {
        let reader = self
            .table
            .reader_builder()
            .with_options(scan_options())
            .build();
        let mut survivors = 0_u64;
        loop {
            check()?;
            let next = tasks
                .try_next()
                .await
                .map_err(native("read affected file scan task"))?;
            check()?;
            let Some(task) = next else { break };
            let Some(expected) = scratch.affected_records(task.data_file_path())? else {
                continue;
            };
            let path = task.data_file_path().to_owned();
            if !task.deletes().is_empty() || task.predicate().is_some() {
                return Err(Error::rewrite_coverage(
                    Some(&path),
                    "affected file task has deletes or a predicate",
                ));
            }
            let mut batches = reader
                .clone()
                .read(Box::pin(stream::iter([Ok(task)])))
                .map_err(native("open affected file task"))?
                .stream();
            let mut positions: Option<std::ops::Range<i64>> = None;
            loop {
                check()?;
                let next = batches
                    .try_next()
                    .await
                    .map_err(native("read affected file rows"))?;
                check()?;
                let Some(batch) = next else { break };
                let ids = item_ids(&batch)?;
                let row_ids = longs(&batch, RESERVED_COL_NAME_ROW_ID)?;
                let ordinals = longs(&batch, RESERVED_COL_NAME_POS)?;
                for (file, ordinal) in file_paths(&batch)?.zip(ordinals.iter()) {
                    let ordinal = ordinal.filter(|position| (0..expected).contains(position));
                    let Some(ordinal) = ordinal.filter(|_| file == Some(path.as_str())) else {
                        return Err(Error::rewrite_coverage(
                            Some(&path),
                            "affected scan returned a different path or invalid position",
                        ));
                    };
                    let range = positions.get_or_insert(ordinal..ordinal);
                    if ordinal != range.end {
                        return Err(Error::rewrite_coverage(
                            Some(&path),
                            "noncontiguous positions in affected file task",
                        ));
                    }
                    range.end += 1;
                }
                let keep = scratch.consume_matches(&path, ids.iter().zip(row_ids.iter()), check)?;
                if !keep.contains(&true) {
                    continue;
                }
                let mut columns = Vec::with_capacity(layout.fields().len());
                for field in layout.fields() {
                    let array = column(&batch, field.name())?;
                    if field.name() == RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER {
                        // The pin synthesizes inherited sequences as a run-end
                        // encoded constant. Decode only this metadata column.
                        let sequence = cast(array, &DataType::Int64).map_err(|source| {
                            Error::RewriteArrow {
                                operation: "decode survivor sequence",
                                source,
                            }
                        })?;
                        if sequence
                            .as_primitive::<Int64Type>()
                            .iter()
                            .zip(&keep)
                            .any(|(value, keep)| *keep && value.is_none_or(|v| v < 0))
                        {
                            return Err(Error::rewrite_coverage(
                                Some(&path),
                                "missing or invalid survivor sequence",
                            ));
                        }
                        columns.push(sequence);
                    } else {
                        columns.push(array.clone());
                    }
                }
                let kept = RecordBatch::try_new(layout.clone(), columns)
                    .and_then(|physical| filter_record_batch(&physical, &BooleanArray::from(keep)))
                    .map_err(|source| Error::RewriteArrow {
                        operation: "assemble survivor batch",
                        source,
                    })?;
                survivors = add_rows(survivors, kept.num_rows())?;
                check()?;
                writer
                    .write(kept)
                    .await
                    .map_err(native("write survivor batch"))?;
                check()?;
            }
            if let Some(positions) = positions {
                scratch.record_scan_range(&path, expected, positions)?;
                check()?;
            }
        }
        Ok(survivors)
    }
}

fn scan_options() -> ArrowReaderOptions {
    ArrowReaderOptions::builder()
        .with_batch_size(512)
        .with_data_file_concurrency_limit(1)
        .build()
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    batch
        .column_by_name(name)
        .ok_or_else(|| Error::rewrite_coverage(None, "scan omitted a projected column"))
}

fn item_ids(batch: &RecordBatch) -> Result<&StringArray> {
    column(batch, "id")?
        .as_string_opt::<i32>()
        .ok_or_else(|| Error::rewrite_coverage(None, "unexpected Item ID array type"))
}

fn longs<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    column(batch, name)?
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(|| Error::rewrite_coverage(None, "unexpected lineage or position array type"))
}

fn file_paths(batch: &RecordBatch) -> Result<impl Iterator<Item = Option<&str>>> {
    let paths = column(batch, RESERVED_COL_NAME_FILE)?
        .as_run_opt::<Int32Type>()
        .ok_or_else(|| Error::rewrite_coverage(None, "unexpected file path array type"))?;
    let values = paths
        .values()
        .as_string_opt::<i32>()
        .ok_or_else(|| Error::rewrite_coverage(None, "unexpected file path value type"))?;
    Ok((0..paths.len()).map(move |row| {
        let i = paths.get_physical_index(row);
        values.is_valid(i).then(|| values.value(i))
    }))
}

fn add_rows(total: u64, batch: usize) -> Result<u64> {
    total
        .checked_add(u64::try_from(batch).map_err(|_| Error::ScratchRowOverflow)?)
        .ok_or(Error::ScratchRowOverflow)
}

fn native(operation: &'static str) -> impl FnOnce(iceberg::Error) -> Error {
    move |source| Error::RewriteIceberg {
        operation,
        source: Box::new(source),
    }
}

type StagingWriter =
    DataFileWriter<TrackedParquet, DefaultLocationGenerator, DefaultFileNameGenerator>;

/// Capture each actual `OutputFile` before the first Parquet write; native close
/// can otherwise lose descriptors for all rolled files when just the last fails.
#[derive(Clone, Debug)]
struct TrackedParquet {
    parquet: ParquetWriterBuilder,
    paths: Arc<Mutex<Vec<String>>>,
}

#[cfg(not(test))]
type TrackedWriter = ParquetWriter;
#[cfg(test)]
type TrackedWriter = faults::FaultyParquet;

impl FileWriterBuilder for TrackedParquet {
    type R = TrackedWriter;

    async fn build(&self, output: OutputFile) -> iceberg::Result<Self::R> {
        #[cfg(test)]
        let hooks = faults::lookup_output(output.location());
        #[cfg(test)]
        if let Some(hooks) = &hooks {
            hooks.building(output.location());
        }
        // A fresh UUID makes reuse unlikely; never claim or overwrite an
        // existing path if a collision is visible. This is not a conditional put.
        if output.exists().await? {
            return Err(iceberg::Error::new(
                ErrorKind::DataInvalid,
                "Item rewrite output already exists",
            )
            .with_context("path", output.location()));
        }
        self.paths
            .lock()
            .expect("staging path tracker lock")
            .push(output.location().to_owned());
        let writer = self.parquet.build(output).await?;
        #[cfg(test)]
        let writer = faults::FaultyParquet::new(writer, hooks);
        Ok(writer)
    }
}

/// Test-only seams keyed by table location. They never exist in a normal build.
#[cfg(test)]
pub(in crate::writer) mod faults {
    use std::collections::HashMap;
    use std::fs;
    use std::ops::Deref;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{LazyLock, mpsc};
    use std::time::Duration;

    use iceberg::spec::DataFileBuilder;
    use iceberg::writer::CurrentFileStatus;
    use iceberg::writer::file_writer::FileWriter;
    use tokio::sync::oneshot;

    use super::*;

    const WATCHDOG: Duration = Duration::from_secs(10);

    static REGISTRY: LazyLock<Mutex<HashMap<String, Arc<Hooks>>>> = LazyLock::new(Mutex::default);

    /// A channel gate. The attempt thread blocks (the watchdog only bounds a
    /// regression) until the test releases it.
    #[derive(Debug)]
    struct Pause {
        entered: oneshot::Sender<()>,
        release: mpsc::Receiver<()>,
    }

    impl Pause {
        fn wait(self) {
            let _ = self.entered.send(());
            self.release
                .recv_timeout(WATCHDOG)
                .expect("test did not release rewrite pause");
        }
    }

    type Reached = (oneshot::Receiver<()>, mpsc::Sender<()>);

    fn pause() -> (Pause, Reached) {
        let (entered, reached) = oneshot::channel();
        let (unblock, release) = mpsc::channel();
        (Pause { entered, release }, (reached, unblock))
    }

    /// Faults and gates for the staging of one table. Indexes count calls
    /// since installation, zero-based, and each fault fires once.
    #[derive(Debug, Default)]
    pub(in crate::writer) struct Hooks {
        key_scan: Mutex<Option<Pause>>,
        collisions: Mutex<HashMap<usize, Vec<u8>>>,
        write_faults: Mutex<HashMap<usize, iceberg::Error>>,
        write_pauses: Mutex<HashMap<usize, Pause>>,
        close_faults: Mutex<HashMap<usize, iceberg::Error>>,
        built: Mutex<Vec<String>>,
        writes: AtomicUsize,
        closes: AtomicUsize,
    }

    impl Hooks {
        /// Pause after the first live key batch is read, before it is matched.
        pub(in crate::writer) fn pause_key_scan(&self) -> Reached {
            let (pause, reached) = pause();
            assert!(self.key_scan.lock().unwrap().replace(pause).is_none());
            reached
        }

        /// Pause after the real write with this index returned successfully.
        pub(in crate::writer) fn pause_after_write(&self, index: usize) -> Reached {
            let (pause, reached) = pause();
            assert!(
                self.write_pauses
                    .lock()
                    .unwrap()
                    .insert(index, pause)
                    .is_none()
            );
            reached
        }

        /// Return this error instead of performing the write with this index.
        pub(in crate::writer) fn fail_write(&self, index: usize, error: iceberg::Error) {
            assert!(
                self.write_faults
                    .lock()
                    .unwrap()
                    .insert(index, error)
                    .is_none()
            );
        }

        /// Finish the real close of this writer, then report an error and
        /// drop the returned file descriptors.
        pub(in crate::writer) fn fail_close(&self, index: usize, error: iceberg::Error) {
            assert!(
                self.close_faults
                    .lock()
                    .unwrap()
                    .insert(index, error)
                    .is_none()
            );
        }

        /// Create a file with these bytes at the output path just before the
        /// writer with this index checks whether it already exists.
        pub(in crate::writer) fn collide_build(&self, index: usize, bytes: &[u8]) {
            assert!(
                self.collisions
                    .lock()
                    .unwrap()
                    .insert(index, bytes.to_vec())
                    .is_none()
            );
        }

        /// Every output path offered to the Parquet builder, in order.
        pub(in crate::writer) fn built(&self) -> Vec<String> {
            self.built.lock().unwrap().clone()
        }

        /// Number of writers closed so far, successfully or not.
        pub(in crate::writer) fn closes(&self) -> usize {
            self.closes.load(Ordering::SeqCst)
        }

        pub(super) fn key_scan_batch(&self) {
            let pause = self.key_scan.lock().unwrap().take();
            if let Some(pause) = pause {
                pause.wait();
            }
        }

        pub(super) fn building(&self, location: &str) {
            let index = {
                let mut built = self.built.lock().unwrap();
                built.push(location.to_owned());
                built.len() - 1
            };
            let existing = self.collisions.lock().unwrap().remove(&index);
            if let Some(bytes) = existing {
                fs::write(Path::new(location), bytes).expect("create colliding fixture file");
            }
        }
    }

    /// Removes the hooks from the registry when the test finishes.
    pub(in crate::writer) struct Installed {
        location: String,
        hooks: Arc<Hooks>,
    }

    impl Deref for Installed {
        type Target = Hooks;

        fn deref(&self) -> &Hooks {
            &self.hooks
        }
    }

    impl Drop for Installed {
        fn drop(&mut self) {
            REGISTRY.lock().unwrap().remove(&self.location);
        }
    }

    /// Hook every later rewrite of the table at this metadata location.
    pub(in crate::writer) fn install(location: &str) -> Installed {
        let hooks = Arc::new(Hooks::default());
        let previous = REGISTRY
            .lock()
            .unwrap()
            .insert(location.to_owned(), Arc::clone(&hooks));
        assert!(previous.is_none(), "hooks already installed for {location}");
        Installed {
            location: location.to_owned(),
            hooks,
        }
    }

    pub(super) fn lookup(location: &str) -> Option<Arc<Hooks>> {
        REGISTRY.lock().unwrap().get(location).cloned()
    }

    /// Find the hooks of the table that owns this output path.
    pub(super) fn lookup_output(path: &str) -> Option<Arc<Hooks>> {
        let registry = REGISTRY.lock().unwrap();
        registry
            .iter()
            .find(|(location, _)| path.starts_with(location.as_str()))
            .map(|(_, hooks)| Arc::clone(hooks))
    }

    /// A real Parquet writer that can fail or pause at scripted calls.
    pub(super) struct FaultyParquet {
        inner: ParquetWriter,
        hooks: Option<Arc<Hooks>>,
    }

    impl FaultyParquet {
        pub(super) fn new(inner: ParquetWriter, hooks: Option<Arc<Hooks>>) -> Self {
            Self { inner, hooks }
        }
    }

    impl CurrentFileStatus for FaultyParquet {
        fn current_file_path(&self) -> String {
            self.inner.current_file_path()
        }

        fn current_row_num(&self) -> usize {
            self.inner.current_row_num()
        }

        fn current_written_size(&self) -> usize {
            self.inner.current_written_size()
        }
    }

    impl FileWriter for FaultyParquet {
        async fn write(&mut self, batch: &RecordBatch) -> iceberg::Result<()> {
            let index = self.hooks.as_ref().map(|hooks| {
                let index = hooks.writes.fetch_add(1, Ordering::SeqCst);
                (index, hooks.write_faults.lock().unwrap().remove(&index))
            });
            if let Some((_, Some(error))) = index {
                return Err(error);
            }
            self.inner.write(batch).await?;
            if let (Some(hooks), Some((index, _))) = (&self.hooks, index) {
                let pause = hooks.write_pauses.lock().unwrap().remove(&index);
                if let Some(pause) = pause {
                    pause.wait();
                }
            }
            Ok(())
        }

        async fn close(self) -> iceberg::Result<Vec<DataFileBuilder>> {
            let fault = self.hooks.as_ref().and_then(|hooks| {
                let index = hooks.closes.fetch_add(1, Ordering::SeqCst);
                hooks.close_faults.lock().unwrap().remove(&index)
            });
            let closed = self.inner.close().await?;
            match fault {
                Some(error) => Err(error),
                None => Ok(closed),
            }
        }
    }
}

#[cfg(test)]
mod tests;
