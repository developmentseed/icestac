use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::RecordBatchReader;
use iceberg::{Catalog, TableIdent};
use icestac::{ItemWriter, PostResult, Result};

async fn post_from_another_crate(
    catalog: Arc<dyn Catalog>,
    table: TableIdent,
    scratch_root: PathBuf,
    reader: Box<dyn RecordBatchReader + Send>,
) -> Result<PostResult> {
    ItemWriter::new(catalog, table, scratch_root)
        .post(reader)
        .await
}

fn result_fields(result: &PostResult) -> (u64, u64, i64) {
    (result.inserted, result.replaced, result.snapshot_id)
}

fn assert_send<T: Send>(_: &T) {}

fn assert_send_sync<T: Send + Sync>() {}

fn assert_copy_debug<T: Copy + std::fmt::Debug>() {}

/// Sharing `Arc<ItemWriter>` between spawned tasks needs a `Send` future.
fn assert_post_future_is_send<R: RecordBatchReader + Send + 'static>(
    writer: &ItemWriter,
    reader: R,
) {
    assert_send(&writer.post(reader));
}

#[test]
fn public_signatures_type_check_from_another_crate() {
    // Compile-time checks only; no catalog fixture is needed.
    let _ = post_from_another_crate;
    let _ = result_fields;
    let _ = assert_post_future_is_send::<Box<dyn RecordBatchReader + Send>>;
    assert_send_sync::<ItemWriter>();
    assert_send_sync::<Arc<ItemWriter>>();
    assert_copy_debug::<PostResult>();
}
