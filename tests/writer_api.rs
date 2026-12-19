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

#[test]
fn result_fields_are_public() {
    let result = PostResult {
        inserted: 1,
        replaced: 2,
        snapshot_id: 3,
    };
    assert_eq!(
        (result.inserted, result.replaced, result.snapshot_id),
        (1, 2, 3)
    );
    // Type-check the external caller without needing a catalog fixture.
    let _ = post_from_another_crate;
}
