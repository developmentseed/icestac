use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::RecordBatchReader;
use icestac::StacCatalog;
use icestac::{Error, ItemWriter, Limit, Result, WriteMode, WriteResult, WriterLimits};

async fn write_from_another_crate(
    catalog: &StacCatalog,
    scratch_root: PathBuf,
    reader: Box<dyn RecordBatchReader + Send>,
) -> Result<WriteResult> {
    catalog
        .item_writer("collection", scratch_root)
        .await?
        .write(reader, WriteMode::Upsert)
        .await
}

fn result_fields(result: &WriteResult) -> (u64, u64, i64) {
    (result.inserted, result.replaced, result.snapshot_id)
}

/// `WriterLimits` is `#[non_exhaustive]`: build it with methods, read its fields.
async fn limited_writer(
    catalog: &StacCatalog,
    scratch_root: PathBuf,
) -> (ItemWriter, Option<u64>, Option<usize>) {
    let limits = WriterLimits::default()
        .with_max_scratch_bytes(1 << 30)
        .with_max_batch_bytes(64 << 20);
    let writer = catalog
        .item_writer("collection", scratch_root)
        .await
        .unwrap()
        .with_limits(limits);
    (writer, limits.max_scratch_bytes, limits.max_batch_bytes)
}

fn limit_details(error: &Error) -> Option<(Limit, u64, u64)> {
    match error {
        Error::LimitExceeded {
            limit,
            configured,
            observed,
        } => Some((*limit, *configured, *observed)),
        _ => None,
    }
}

fn assert_send<T: Send>(_: &T) {}

fn assert_send_sync<T: Send + Sync>() {}

fn assert_copy_debug<T: Copy + std::fmt::Debug>() {}

/// Sharing `Arc<ItemWriter>` between spawned tasks needs a `Send` future.
fn assert_write_future_is_send<R: RecordBatchReader + Send + 'static>(
    writer: &ItemWriter,
    reader: R,
) {
    assert_send(&writer.write(reader, WriteMode::Upsert));
}

#[test]
fn public_signatures_type_check_from_another_crate() {
    // Compile-time checks only; no catalog fixture is needed.
    let _ = write_from_another_crate;
    let _ = result_fields;
    let _ = assert_write_future_is_send::<Box<dyn RecordBatchReader + Send>>;
    assert_send_sync::<ItemWriter>();
    assert_send_sync::<Arc<ItemWriter>>();
    assert_copy_debug::<WriteResult>();
    let _ = limited_writer;
    let _ = limit_details;
    assert_copy_debug::<WriterLimits>();
    assert_copy_debug::<Limit>();
    assert_eq!(WriterLimits::default().max_scratch_bytes, None);
    assert_eq!(WriterLimits::default().max_batch_bytes, None);
    assert_eq!(Limit::ScratchBytes.to_string(), "scratch");
    assert_eq!(Limit::BatchBytes.to_string(), "input batch");
}
