//! Validate physical coverage before handing rows to a single external sort.
use super::{Control, Limits};
use anyhow::{Context, Result, ensure};
use arrow_array::{RecordBatch, cast::AsArray, types::Int64Type};
use arrow_cast::cast;
use arrow_row::{OwnedRow, RowConverter, SortField};
use arrow_schema::{DataType, SchemaRef, SortOptions};
use datafusion::catalog::streaming::StreamingTable;
use datafusion::execution::{
    TaskContext,
    disk_manager::{DiskManagerBuilder, DiskManagerMode},
    memory_pool::FairSpillPool,
    runtime_env::RuntimeEnvBuilder,
};
use datafusion::logical_expr::ident;
use datafusion::physical_plan::{
    SendableRecordBatchStream, stream::RecordBatchStreamAdapter, streaming::PartitionStream,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{SinkExt, StreamExt, TryStreamExt, channel::mpsc, stream};
use iceberg::arrow::{
    ArrowReaderOptions, PartitionValueCalculator, arrow_struct_to_literal, schema_to_arrow_schema,
};
use iceberg::io::OutputFile;
use iceberg::metadata_columns::*;
use iceberg::spec::*;
use iceberg::table::Table;
use iceberg::writer::file_writer::{
    FileWriterBuilder, ParquetWriter, ParquetWriterBuilder,
    location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
    rolling_writer::RollingFileWriterBuilder,
};
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Debug, Clone)]
struct Tracked(ParquetWriterBuilder, Arc<Mutex<Vec<String>>>);
impl FileWriterBuilder for Tracked {
    type R = ParquetWriter;
    async fn build(&self, out: OutputFile) -> iceberg::Result<ParquetWriter> {
        if out.exists().await? {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                "output collision",
            ));
        }
        self.1.lock().unwrap().push(out.location().into());
        self.0.build(out).await
    }
}

#[derive(Debug)]
struct Input(SchemaRef, Mutex<Option<mpsc::Receiver<RecordBatch>>>);
impl PartitionStream for Input {
    fn schema(&self) -> &SchemaRef {
        &self.0
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let rx = self.1.lock().unwrap().take().expect("single scan");
        Box::pin(RecordBatchStreamAdapter::new(self.0.clone(), rx.map(Ok)))
    }
}

struct Runs {
    converter: RowConverter,
    indices: Vec<usize>,
    last: Option<OwnedRow>,
}
impl Runs {
    fn observe(&mut self, batch: &RecordBatch) -> Result<Option<OwnedRow>> {
        if self.indices.is_empty() || batch.num_rows() == 0 {
            return Ok(None);
        }
        let columns = self
            .indices
            .iter()
            .map(|&i| batch.column(i).clone())
            .collect::<Vec<_>>();
        let rows = self.converter.convert_columns(&columns)?;
        let first = rows.row(0).owned();
        ensure!(
            self.last.as_ref().is_none_or(|r| r <= &first)
                && rows.iter().zip(rows.iter().skip(1)).all(|(a, b)| a <= b),
            "nonmonotone declared sort keys"
        );
        self.last = Some(rows.row(batch.num_rows() - 1).owned());
        Ok(Some(first))
    }
}

pub(super) struct Stage<'a> {
    pub table: &'a Table,
    pub limits: &'a Limits,
    pub control: &'a Control,
    pub scratch: &'a Path,
    pub attempt: Uuid,
    pub paths: Arc<Mutex<Vec<String>>>,
}
impl Stage<'_> {
    pub async fn rewrite(
        &self,
        files: &[DataFile],
        check_only_if_ordered: bool,
    ) -> Result<(bool, Vec<DataFile>)> {
        let table = self.table;
        let schema = table.current_schema_ref();
        let physical = schema
            .as_ref()
            .clone()
            .into_builder()
            .with_fields([
                row_id_field().clone(),
                last_updated_sequence_number_field().clone(),
            ])
            .build()?;
        let layout = Arc::new(schema_to_arrow_schema(&physical)?);
        let names = layout
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .chain([RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_POS]);
        let scan = table
            .scan()
            .with_concurrency_limit(1)
            .select(names)
            .build()?;
        let mut tasks = self.control.interruptible(scan.plan_files()).await??;
        let mut selected = vec![vec![]; files.len()];
        while let Some(t) = self.control.interruptible(tasks.try_next()).await?? {
            self.control.check()?;
            if let Ok(i) = files.binary_search_by_key(&t.data_file_path(), |f| f.file_path()) {
                ensure!(
                    t.deletes().is_empty()
                        && t.predicate().is_none()
                        && t.file_size_in_bytes() == files[i].file_size_in_bytes()
                        && t.data_file_format() == DataFileFormat::Parquet
                        && t.name_mapping().is_none(),
                    "filtered or inconsistent file task"
                );
                selected[i].push(t);
            }
        }
        let spec = table.metadata().default_partition_spec();
        let tuple = files[0].partition();
        let calc = (!spec.is_unpartitioned())
            .then(|| PartitionValueCalculator::try_new(spec, &schema))
            .transpose()?;
        let order = table.metadata().default_sort_order();
        let mut indices = vec![];
        let mut fields = vec![];
        let mut sort = vec![];
        for k in &order.fields {
            let name = &schema
                .field_by_id(k.source_id)
                .context("missing source")?
                .name;
            let i = layout.index_of(name)?;
            indices.push(i);
            let opt = SortOptions {
                descending: k.direction == SortDirection::Descending,
                nulls_first: k.null_order == NullOrder::First,
            };
            fields.push(SortField::new_with_options(
                layout.field(i).data_type().clone(),
                opt,
            ));
            sort.push(ident(name).sort(!opt.descending, opt.nulls_first));
        }
        let runs = || -> Result<Runs> {
            Ok(Runs {
                converter: RowConverter::new(fields.clone())?,
                indices: indices.clone(),
                last: None,
            })
        };
        for tasks in &mut selected {
            tasks.sort_by_key(|t| t.start());
        }
        let read = async |mut sender: Option<mpsc::Sender<RecordBatch>>| {
            let reader = table
                .reader_builder()
                .with_options(
                    ArrowReaderOptions::builder()
                        .with_batch_size(512)
                        .with_data_file_concurrency_limit(1)
                        .build(),
                )
                .build();
            let mut ranges = vec![];
            let mut keys = runs()?;
            for (file, tasks) in files.iter().zip(&selected) {
                let mut pos = 0i64;
                let mut first = None;
                for task in tasks {
                    let mut batches = reader
                        .clone()
                        .read(Box::pin(stream::iter([Ok(task.clone())])))?
                        .stream();
                    while let Some(b) = self.control.interruptible(batches.try_next()).await?? {
                        self.control.check()?;
                        let col =
                            |name: &str| b.column_by_name(name).context("missing projected column");
                        let paths = cast(col(RESERVED_COL_NAME_FILE)?, &DataType::Utf8)?;
                        let positions = col(RESERVED_COL_NAME_POS)?.as_primitive::<Int64Type>();
                        for (path, p) in paths.as_string::<i32>().iter().zip(positions.iter()) {
                            ensure!(
                                path == Some(file.file_path()) && p == Some(pos),
                                "wrong file or missing/duplicate row position"
                            );
                            pos = pos.checked_add(1).context("position overflow")?;
                        }
                        let mut columns = vec![];
                        for f in layout.fields() {
                            let a = col(f.name())?;
                            if matches!(
                                f.name().as_str(),
                                RESERVED_COL_NAME_ROW_ID
                                    | RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER
                            ) {
                                let a = cast(a, &DataType::Int64)?;
                                ensure!(
                                    a.as_primitive::<Int64Type>()
                                        .iter()
                                        .all(|v| v.is_some_and(|x| x >= 0)),
                                    "unresolved lineage"
                                );
                                columns.push(a);
                            } else {
                                columns.push(a.clone())
                            }
                        }
                        let batch = RecordBatch::try_new(layout.clone(), columns)?;
                        if let Some(c) = &calc {
                            let values = c.calculate(&batch)?;
                            let tuples = arrow_struct_to_literal(&values, c.partition_type())?;
                            ensure!(
                                tuples
                                    .iter()
                                    .all(|v| matches!(v,Some(Literal::Struct(s)) if s==tuple)),
                                "row outside partition"
                            );
                        }
                        let start = keys.observe(&batch)?;
                        if first.is_none() {
                            first = start
                        }
                        if let Some(tx) = &mut sender {
                            tx.send(batch).await?;
                        }
                    }
                }
                ensure!(
                    pos as u64 == file.record_count(),
                    "incomplete file coverage"
                );
                if let Some(start) = first {
                    ranges.push((start, keys.last.take().context("missing last key")?))
                }
            }
            ranges.sort();
            Ok::<_, anyhow::Error>(ranges.windows(2).any(|pair| pair[0].1 > pair[1].0))
        };
        // Ambiguous bounds alone must not incur a sort or open output files.
        // Re-read the immutable tasks only when the exact pass proves overlap.
        if check_only_if_ordered && !read(None).await? {
            return Ok((false, vec![]));
        }
        let (tx, rx) = mpsc::channel(1);
        let write = async {
            let mut stream: SendableRecordBatchStream = if sort.is_empty() {
                Box::pin(RecordBatchStreamAdapter::new(layout.clone(), rx.map(Ok)))
            } else {
                sort.push(ident(RESERVED_COL_NAME_ROW_ID).sort(true, true));
                let disk = DiskManagerBuilder::default()
                    .with_mode(DiskManagerMode::Directories(vec![self.scratch.to_owned()]))
                    .with_max_temp_directory_size(self.limits.spill_bytes);
                let memory = self.limits.sort_memory_bytes;
                let runtime = RuntimeEnvBuilder::new()
                    .with_disk_manager_builder(disk)
                    .with_memory_pool(Arc::new(FairSpillPool::new(memory)))
                    .build()?;
                let config = SessionConfig::new()
                    .with_target_partitions(1)
                    .with_batch_size(1024)
                    .with_sort_spill_reservation_bytes((memory / 4).min(10 * 1024 * 1024));
                let ctx = SessionContext::new_with_config_rt(config, Arc::new(runtime));
                let source = Input(layout.clone(), Mutex::new(Some(rx)));
                let input = StreamingTable::try_new(layout.clone(), vec![Arc::new(source)])?;
                ctx.read_table(Arc::new(input))?
                    .sort(sort)?
                    .execute_stream()
                    .await?
            };
            ensure!(stream.schema() == layout, "sort changed physical schema");
            let props = table.metadata().table_properties();
            let builder = ParquetWriterBuilder::from_table_properties(&props, Arc::new(physical))?;
            let mut rolling = RollingFileWriterBuilder::new(
                Tracked(builder, self.paths.clone()),
                props.write_target_file_size_bytes()?,
                table.file_io().clone(),
                DefaultLocationGenerator::new(table.metadata())?,
                DefaultFileNameGenerator::new(
                    self.attempt.to_string(),
                    None,
                    DataFileFormat::Parquet,
                ),
            )
            .build();
            let partition = Some(PartitionKey::new(
                spec.as_ref().clone(),
                schema.clone(),
                tuple.clone(),
            ));
            let mut keys = runs()?;
            while let Some(b) = self.control.interruptible(stream.try_next()).await?? {
                self.control.check()?;
                keys.observe(&b)?;
                rolling.write(&partition, &b).await?;
            }
            let mut output = vec![];
            for mut f in rolling.close().await? {
                f.content(DataContentType::Data)
                    .partition(tuple.clone())
                    .partition_spec_id(spec.spec_id());
                if order.order_id != 0 {
                    f.sort_order_id(order.order_id as i32);
                }
                output.push(f.build()?);
            }
            Ok::<_, anyhow::Error>(output)
        };
        // Let an in-flight writer finish before the caller cleans tracked paths.
        let (coverage, output) = futures::join!(read(Some(tx)), write);
        let output = output?;
        Ok((coverage?, output))
    }
}
