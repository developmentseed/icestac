use std::fmt::{self, Debug};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{Expr, SortExpr, ident};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use tempfile::{tempdir, tempdir_in};

use super::{SearchOptions, execution_error};
use crate::Result;

/// DataFusion takes a shared partition, but the native scan is single-use.
struct NativeScan {
    schema: SchemaRef,
    batches: Mutex<Option<BoxStream<'static, Result<RecordBatch>>>>,
}

impl Debug for NativeScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Iceberg Item scan")
    }
}

impl PartitionStream for NativeScan {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let batches = self.batches.lock().expect("scan lock poisoned").take();
        let Some(batches) = batches else {
            let error = DataFusionError::Internal("Iceberg scan cannot be replayed".into());
            return Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream::iter([Err(error)]),
            ));
        };
        let input = batches.map_err(|e| DataFusionError::External(Box::new(e)));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), input))
    }
}

pub(super) async fn execute(
    input: BoxStream<'static, Result<RecordBatch>>,
    schema: SchemaRef,
    output: &SchemaRef,
    predicates: Vec<Expr>,
    order: Vec<SortExpr>,
    limit: Option<usize>,
    options: SearchOptions,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let scratch = if options.spill_enabled() && !order.is_empty() {
        Some(
            options
                .scratch_root()
                .map_or_else(tempdir, tempdir_in)
                .map_err(execution_error)?,
        )
    } else {
        None
    };
    let mode = match &scratch {
        Some(dir) => DiskManagerMode::Directories(vec![dir.path().to_owned()]),
        None => DiskManagerMode::Disabled,
    };
    let disk = DiskManagerBuilder::default()
        .with_mode(mode)
        .with_max_temp_directory_size(options.spill_bytes());
    let runtime = RuntimeEnvBuilder::new()
        .with_disk_manager_builder(disk)
        .with_memory_pool(Arc::new(FairSpillPool::new(options.memory_bytes())))
        .build()
        .map_err(execution_error)?;
    // Leave space for input batches even with a pool smaller than the
    // engine's default 10 MiB sort-merge reservation.
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(1024)
        .with_sort_spill_reservation_bytes((options.memory_bytes() / 4).min(10 * 1024 * 1024));
    let ctx = SessionContext::new_with_config_rt(config, Arc::new(runtime));
    let source = NativeScan {
        schema: schema.clone(),
        batches: Mutex::new(Some(input)),
    };
    let table = StreamingTable::try_new(schema, vec![Arc::new(source)]).map_err(execution_error)?;
    let mut frame = ctx.read_table(Arc::new(table)).map_err(execution_error)?;
    for predicate in predicates {
        frame = frame.filter(predicate).map_err(execution_error)?;
    }
    if !order.is_empty() {
        frame = frame.sort(order).map_err(execution_error)?;
    }
    if limit.is_some() {
        frame = frame.limit(0, limit).map_err(execution_error)?;
    }
    let columns = output.fields.iter().map(|f| ident(f.name()));
    let batches = frame
        .select(columns)
        .map_err(execution_error)?
        .execute_stream()
        .await
        .map_err(execution_error)?;
    if batches.schema() != *output {
        return Err(execution_error(DataFusionError::Internal(
            "search output schema differs from table projection".into(),
        )));
    }

    // try_unfold drops the execution state on EOF or error, even if the
    // caller keeps the terminal stream alive. Early drop owns the same state.
    Ok(
        stream::try_unfold((batches, scratch), |(mut batches, scratch)| async move {
            let next = batches.try_next().await.map_err(execution_error)?;
            Ok(next.map(|batch| (batch, (batches, scratch))))
        })
        .boxed(),
    )
}
