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
    DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType,
};
use iceberg::table::Table;
mod layout;
use futures::channel::mpsc;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::{FileWriterBuilder, ParquetWriter, ParquetWriterBuilder};
use iceberg::{ErrorKind, TableIdent};
pub(crate) use layout::validate_layout;
use layout::{BatchSink, PartitionWriter};
use uuid::Uuid;

use super::{WriteMode, WriterLimits};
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

enum Source<'a> {
    Post(&'a mut Scratch),
    Compact(&'a [DataFile; 2]),
}

/// Visit live descriptors during admission. Finish checking all manifests even
/// when the caller has already selected a compaction pair.
// Generic over `check` so a caller whose check is `Sync` gets a `Send` future.
pub(super) async fn inspect<'a>(
    table: &'a Table,
    requested: &TableIdent,
    check: &(impl Fn() -> Result<()> + ?Sized),
    mut visit: impl FnMut(&DataFile),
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
    let order = metadata
        .sort_order_by_id(metadata.default_sort_order_id())
        .ok_or_else(|| layout("unknown default sort order"))?;
    validate_layout(
        requested,
        &table.current_schema_ref(),
        metadata.default_partition_spec(),
        order,
    )?;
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
            if (spec != metadata.default_partition_spec().as_ref()
                && !(spec.is_unpartitioned()
                    && metadata.default_partition_spec().is_unpartitioned()))
                || spec.spec_id() != entry.partition_spec_id
                || metadata
                    .partition_spec_by_id(entry.partition_spec_id)
                    .is_none_or(|known| known.as_ref() != spec)
                || file.partition().fields().len() != spec.fields().len()
                || (spec.is_unpartitioned() && file.partition().iter().any(|value| value.is_some()))
            {
                return Err(layout(
                    "live file uses a different or unknown partition spec",
                ));
            }
            if i64::from(file.sort_order_id().unwrap_or_default())
                != metadata.default_sort_order_id()
            {
                return Err(layout("live file uses a different or unknown sort order"));
            }
            if file.file_format() != DataFileFormat::Parquet || file.file_path().is_empty() {
                return Err(layout(
                    "live file is not readable Parquet with a known path",
                ));
            }
            if file.key_metadata().is_some() {
                return Err(layout("encrypted data files are not supported"));
            }
            visit(file);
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
    pub(super) async fn stage_files(
        &self,
        scratch: &mut Scratch,
        mode: WriteMode,
        limits: WriterLimits,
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
        if mode == WriteMode::Upsert
            && let Some(snapshot) = table.metadata().current_snapshot()
        {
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
        // Matching wrote to the index. Check before any rewrite output begins.
        limits.check_scratch(scratch)?;
        let inserted = submitted.checked_sub(replaced).ok_or_else(|| {
            Error::rewrite_coverage(None, "more matched rows than submitted rows")
        })?;

        let additions = self
            .output(
                Source::Post(scratch),
                !removals.is_empty(),
                submitted,
                limits,
                check,
                paths,
            )
            .await?;
        Ok(Staged {
            inserted,
            replaced,
            additions,
            removals,
        })
    }

    pub(super) async fn compact(
        &self,
        pair: [DataFile; 2],
        check: &dyn Fn() -> Result<()>,
        paths: &Arc<Mutex<Vec<String>>>,
    ) -> Result<Staged> {
        let additions = self
            .output(
                Source::Compact(&pair),
                true,
                0,
                WriterLimits::default(),
                check,
                paths,
            )
            .await?;
        Ok(Staged {
            inserted: 0,
            replaced: 0,
            additions,
            removals: Vec::from(pair),
        })
    }

    async fn output(
        &self,
        mut source: Source<'_>,
        scan_files: bool,
        submitted: u64,
        limits: WriterLimits,
        check: &dyn Fn() -> Result<()>,
        paths: &Arc<Mutex<Vec<String>>>,
    ) -> Result<Vec<DataFile>> {
        let table = self.table;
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
        if scan_files {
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
        let mut writer = PartitionWriter::new(table, rolling);
        let ordered = !table.metadata().default_partition_spec().is_unpartitioned()
            || !table.metadata().default_sort_order().is_unsorted();
        let options = match &source {
            Source::Post(scratch) if ordered => {
                let remaining = match limits.max_scratch_bytes {
                    Some(limit) => limit.saturating_sub(scratch.bytes()?),
                    None => u64::MAX,
                };
                let options = crate::SearchOptions::default().with_scratch_root(scratch.path());
                Some(if remaining == 0 {
                    options.with_spill_enabled(false)
                } else {
                    options.with_spill_bytes(remaining)?
                })
            }
            Source::Compact(_) if ordered => {
                return Err(Error::UnsupportedLayout {
                    table: table.identifier().clone(),
                    reason: "compaction requires an unpartitioned, unsorted table",
                });
            }
            _ => None,
        };
        let sort_schema = layout.clone();
        let produce = async |mut sink: BatchSink<'_>| {
            check()?;
            let survivors = match tasks {
                Some(tasks) => {
                    self.rewrite_survivors(&mut source, tasks, &layout, &mut sink, check)
                        .await?
                }
                None => 0,
            };
            let Source::Post(scratch) = &mut source else {
                return Ok(survivors);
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
                sink.write(output, "write replay batch").await?;
                check()?;
            }
            survivors
                .checked_add(submitted)
                .ok_or(Error::ScratchRowOverflow)
        };
        let written = if let Some(options) = options {
            // Backpressure keeps only a bounded number of input batches queued.
            let (tx, rx) = mpsc::channel(1);
            futures::try_join!(
                produce(BatchSink::Sort(tx)),
                writer.sort(rx, sort_schema, options, check)
            )
            .map(|(rows, ())| rows)
        } else {
            produce(BatchSink::Direct(&mut writer)).await
        };

        // Do not short-circuit on a scan, write or cancellation error; close the
        // native writer and retain paths even if close returns no descriptors.
        let closed = writer.close().await;
        let expected = match written {
            Ok(expected) => expected,
            Err(primary) => {
                if let Err(source) = closed {
                    tracing::warn!(
                        table = %table.identifier(),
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
        Ok(additions)
    }

    async fn rewrite_survivors(
        &self,
        source: &mut Source<'_>,
        mut tasks: FileScanTaskStream,
        layout: &SchemaRef,
        writer: &mut BatchSink<'_>,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<u64> {
        let reader = self
            .table
            .reader_builder()
            .with_options(scan_options())
            .build();
        // Compaction has no SQLite range index. Require contiguous tasks per input.
        let mut covered = [0_i64; 2];
        let mut survivors = 0_u64;
        loop {
            check()?;
            let next = tasks
                .try_next()
                .await
                .map_err(native("read affected file scan task"))?;
            check()?;
            let Some(task) = next else { break };
            let (expected, cursor) = match source {
                Source::Post(scratch) => {
                    let Some(rows) = scratch.affected_records(task.data_file_path())? else {
                        continue;
                    };
                    (rows, None)
                }
                Source::Compact(pair) => {
                    let Some((file, cursor)) = pair
                        .iter()
                        .zip(&mut covered)
                        .find(|(file, _)| file.file_path() == task.data_file_path())
                    else {
                        continue;
                    };
                    let rows = i64::try_from(file.record_count()).map_err(|_| {
                        Error::rewrite_coverage(
                            Some(file.file_path()),
                            "record count exceeds position range",
                        )
                    })?;
                    (rows, Some(cursor))
                }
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
                let keep = match source {
                    Source::Post(scratch) => {
                        let mask = scratch.consume_matches(
                            &path,
                            item_ids(&batch)?.iter().zip(row_ids.iter()),
                            check,
                        )?;
                        if !mask.contains(&true) {
                            continue;
                        }
                        Some(mask)
                    }
                    Source::Compact(_) => {
                        if row_ids.iter().any(|id| id.is_none_or(|n| n < 0)) {
                            return Err(Error::rewrite_coverage(
                                Some(&path),
                                "invalid compaction row ID",
                            ));
                        }
                        None
                    }
                };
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
                        if sequence.as_primitive::<Int64Type>().iter().enumerate().any(
                            |(i, value)| {
                                keep.as_ref().is_none_or(|mask| mask[i])
                                    && value.is_none_or(|v| v < 0)
                            },
                        ) {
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
                    .and_then(|physical| match keep {
                        Some(mask) => filter_record_batch(&physical, &BooleanArray::from(mask)),
                        None => Ok(physical),
                    })
                    .map_err(|source| Error::RewriteArrow {
                        operation: "assemble survivor batch",
                        source,
                    })?;
                survivors = add_rows(survivors, kept.num_rows())?;
                check()?;
                writer.write(kept, "write survivor batch").await?;
                check()?;
            }
            if let Some(positions) = positions {
                if let Some(cursor) = cursor {
                    if positions.start != *cursor {
                        return Err(Error::rewrite_coverage(
                            Some(&path),
                            "out-of-order compaction task",
                        ));
                    }
                    *cursor = positions.end;
                } else if let Source::Post(scratch) = source {
                    scratch.record_scan_range(&path, expected, positions)?;
                }
                check()?;
            }
        }
        if let Source::Compact(pair) = source
            && !covered
                .into_iter()
                .map(|n| n as u64)
                .eq(pair.iter().map(DataFile::record_count))
        {
            return Err(Error::rewrite_coverage(None, "incomplete compaction group"));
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

#[cfg(test)]
use iceberg::spec::{SortOrder, Struct};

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

#[cfg(test)]
pub(in crate::writer) mod faults;

#[cfg(test)]
mod tests;
