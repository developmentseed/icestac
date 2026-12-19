use std::collections::HashMap;
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use rusqlite::Error as SqliteError;
use tempfile::tempdir;

use super::{INDEX_NAME, IPC_NAME, Scratch};
use crate::Error;

fn storage() -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("payload", DataType::Int32, false),
            Field::new("id", DataType::Utf8, false)
                .with_metadata(HashMap::from([("PARQUET:field_id".into(), "23".into())])),
        ],
        HashMap::from([("test.schema".into(), "storage".into())]),
    ))
}

fn batch(storage: &SchemaRef, ids: &[&str]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::clone(storage),
        vec![
            Arc::new(Int32Array::from_iter_values(
                0..i32::try_from(ids.len()).unwrap(),
            )),
            Arc::new(StringArray::from_iter_values(ids.iter().copied())),
        ],
    )
    .unwrap()
}

fn index_rows(scratch: &Scratch) -> Vec<(String, i64)> {
    scratch
        .db
        .prepare("SELECT id, input_row FROM ids ORDER BY input_row")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn assert_removed(dir: &Path) {
    assert!(!dir.exists(), "scratch directory still exists: {dir:?}");
    #[cfg(target_os = "linux")]
    assert!(
        open_descriptors(dir).is_empty(),
        "descriptors still open for {dir:?}"
    );
}

#[cfg(target_os = "linux")]
fn open_descriptors(dir: &Path) -> Vec<std::path::PathBuf> {
    let dir = dir
        .parent()
        .unwrap()
        .canonicalize()
        .unwrap()
        .join(dir.file_name().unwrap());
    fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| fs::read_link(entry.unwrap().path()).ok())
        .filter(|target| target.starts_with(&dir))
        .collect()
}

#[test]
fn finished_spool_replays_committed_order_and_indexes_exact_ids() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    let first = ["a", "A", "é", "a\0", "quote'", " a "];
    let second = ["e\u{301}", "a\0suffix", "a\0SUFFIX", "a "];
    let batches = [batch(&storage, &first), batch(&storage, &second)];
    scratch.push(&batch(&storage, &[])).unwrap();
    scratch.push(&batches[0]).unwrap();
    scratch.push(&batch(&storage, &[])).unwrap();
    scratch.push(&batches[1]).unwrap();
    assert_eq!(scratch.finish().unwrap(), 10);

    let dir = scratch.path().to_path_buf();
    let mut reader = StreamReader::try_new(File::open(dir.join(IPC_NAME)).unwrap(), None).unwrap();
    assert_eq!(reader.schema(), storage);
    for expected in batches {
        assert_eq!(reader.next().unwrap().unwrap(), expected);
    }
    assert!(reader.next().is_none());
    drop(reader);

    let expected = (0_i64..)
        .zip(first.into_iter().chain(second))
        .map(|(row, id)| (id.to_owned(), row))
        .collect::<Vec<_>>();
    assert_eq!(index_rows(&scratch), expected);
    let unmatched: i64 = scratch
        .db
        .query_row(
            "SELECT count(*) FROM ids WHERE row_id IS NULL AND matched_path IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let affected: i64 = scratch
        .db
        .query_row("SELECT count(*) FROM affected", [], |row| row.get(0))
        .unwrap();
    assert_eq!((unmatched, affected), (10, 0));
    assert!(matches!(
        scratch.push(&batch(&storage, &["late"])),
        Err(Error::ScratchNotSpooling)
    ));
    assert!(matches!(scratch.finish(), Err(Error::ScratchNotSpooling)));
    scratch.close().unwrap();
    assert_removed(&dir);
}

#[test]
fn reports_both_offsets_for_cross_batch_duplicates_and_discards_partial_batch() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    scratch.push(&batch(&storage, &["x", "a\0tail"])).unwrap();
    scratch.push(&batch(&storage, &[])).unwrap();
    let dir = scratch.path().to_path_buf();
    let partial = fs::metadata(dir.join(IPC_NAME)).unwrap().len();
    assert!(matches!(
        scratch.push(&batch(&storage, &["new", "a\0tail"])),
        Err(Error::DuplicateId {
            first_row: 1,
            row: 3
        })
    ));
    assert_eq!(
        index_rows(&scratch),
        vec![("x".into(), 0), ("a\0tail".into(), 1)]
    );
    assert_eq!(fs::metadata(dir.join(IPC_NAME)).unwrap().len(), partial);
    assert!(matches!(
        scratch.push(&batch(&storage, &["new"])),
        Err(Error::ScratchNotSpooling)
    ));
    assert!(matches!(scratch.finish(), Err(Error::ScratchNotSpooling)));
    scratch.close().unwrap();
    assert_removed(&dir);
}

#[test]
fn duplicate_within_first_batch_reports_first_occurrence_and_rolls_back() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    let dir = scratch.path().to_path_buf();
    assert!(matches!(
        scratch.push(&batch(&storage, &["item", "item"])),
        Err(Error::DuplicateId {
            first_row: 0,
            row: 1
        })
    ));
    assert!(index_rows(&scratch).is_empty());
    scratch.close().unwrap();
    assert_removed(&dir);
}

#[test]
fn rejects_empty_submissions_with_or_without_empty_batches() {
    let root = tempdir().unwrap();
    let storage = storage();
    for empty_batches in [false, true] {
        let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
        if empty_batches {
            scratch.push(&batch(&storage, &[])).unwrap();
        }
        let dir = scratch.path().to_path_buf();
        assert!(matches!(scratch.finish(), Err(Error::EmptySubmission)));
        assert!(matches!(scratch.finish(), Err(Error::ScratchNotSpooling)));
        scratch.close().unwrap();
        assert_removed(&dir);
    }
}

#[test]
fn rejects_row_offset_overflow_before_index_or_ipc_write() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    let dir = scratch.path().to_path_buf();
    let header_len = fs::metadata(dir.join(IPC_NAME)).unwrap().len();
    scratch.submitted = i64::MAX;
    assert!(matches!(
        scratch.push(&batch(&storage, &["would overflow"])),
        Err(Error::ScratchRowOverflow)
    ));
    assert!(index_rows(&scratch).is_empty());
    assert_eq!(fs::metadata(dir.join(IPC_NAME)).unwrap().len(), header_len);
    scratch.close().unwrap();
    assert_removed(&dir);
}

#[test]
fn sqlite_full_keeps_its_source_and_never_becomes_a_duplicate() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    scratch.push(&batch(&storage, &["first"])).unwrap();
    let dir = scratch.path().to_path_buf();
    let pages: i64 = scratch
        .db
        .pragma_query_value(None, "page_count", |row| row.get(0))
        .unwrap();
    scratch
        .db
        .pragma_update(None, "max_page_count", pages)
        .unwrap();
    let partial = fs::metadata(dir.join(IPC_NAME)).unwrap().len();
    let error = scratch
        .push(&batch(&storage, &["new", &"x".repeat(128 * 1024)]))
        .unwrap_err();
    let Error::ScratchIndex { source, path, .. } = error else {
        panic!("expected a scratch index error, got {error:?}");
    };
    assert_eq!(path, dir.join(INDEX_NAME));
    assert!(matches!(
        source.downcast_ref::<SqliteError>(),
        Some(SqliteError::SqliteFailure(error, _)) if error.extended_code == rusqlite::ffi::SQLITE_FULL
    ));
    assert_eq!(index_rows(&scratch), vec![("first".into(), 0)]);
    assert_eq!(fs::metadata(dir.join(IPC_NAME)).unwrap().len(), partial);
    assert!(matches!(scratch.finish(), Err(Error::ScratchNotSpooling)));
    scratch.close().unwrap();
    assert_removed(&dir);
}

#[test]
fn ipc_batch_io_failure_rolls_back_pending_index_rows() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    scratch.push(&batch(&storage, &["first"])).unwrap();
    let dir = scratch.path().to_path_buf();
    let path = dir.join(IPC_NAME);
    // Fail a real Arrow write without filling the host disk or changing permissions.
    scratch.spool_mut().file = File::open(&path).unwrap();
    assert!(matches!(
        scratch.push(&batch(&storage, &["second"])),
        Err(Error::ScratchIpc { operation: "write IPC batch", path: failed, source: ArrowError::IoError(..) }) if failed == path
    ));
    assert_eq!(index_rows(&scratch), vec![("first".into(), 0)]);
    assert!(matches!(scratch.finish(), Err(Error::ScratchNotSpooling)));
    scratch.close().unwrap();
    assert_removed(&dir);
}

#[test]
fn ipc_finish_io_failure_leaves_only_cleanup() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    scratch.push(&batch(&storage, &["first"])).unwrap();
    let dir = scratch.path().to_path_buf();
    let path = dir.join(IPC_NAME);
    scratch.spool_mut().file = File::open(&path).unwrap();
    assert!(matches!(
        scratch.finish(),
        Err(Error::ScratchIpc { operation: "finish IPC stream", path: failed, source: ArrowError::IoError(..) }) if failed == path
    ));
    assert!(matches!(scratch.finish(), Err(Error::ScratchNotSpooling)));
    scratch.close().unwrap();
    assert_removed(&dir);
}

#[test]
fn removal_coverage_checks_descriptors_ranges_and_consumed_matches() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), storage.clone()).unwrap();
    let path = "file:///base.parquet";
    let check = || Ok(());
    scratch.push(&batch(&storage, &["a"])).unwrap();
    scratch.finish().unwrap();
    assert_eq!(
        scratch
            .record_matches([(Some("a"), Some(path), Some(7))].into_iter(), &check)
            .unwrap(),
        1
    );
    assert!(matches!(
        scratch.verify_removals(&check),
        Err(Error::RewriteCoverage {
            reason: "incomplete affected file scan or missing descriptor",
            ..
        })
    ));
    assert!(scratch.register_removal(path, 5).unwrap());
    assert!(matches!(
        scratch.register_removal(path, 5),
        Err(Error::RewriteCoverage {
            reason: "duplicate live file descriptor",
            ..
        })
    ));
    scratch.record_scan_range(path, 5, 2..5).unwrap();
    assert!(matches!(
        scratch.record_scan_range(path, 5, 0..3),
        Err(Error::RewriteCoverage {
            reason: "overlapping affected file scan tasks",
            ..
        })
    ));
    assert!(matches!(
        scratch.verify_removals(&check),
        Err(Error::RewriteCoverage {
            reason: "incomplete affected file scan or missing descriptor",
            ..
        })
    ));
    scratch.record_scan_range(path, 5, 0..2).unwrap();
    assert!(matches!(
        scratch.verify_removals(&check),
        Err(Error::RewriteCoverage {
            reason: "expected match was not removed",
            ..
        })
    ));
    assert_eq!(
        scratch
            .consume_matches(path, [(Some("a"), Some(7))].into_iter(), &check)
            .unwrap(),
        vec![false]
    );
    scratch.verify_removals(&check).unwrap();
    scratch.close().unwrap();
}

#[test]
fn match_consumption_checks_path_lineage_and_rollback() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), storage.clone()).unwrap();
    let path = "file:///base.parquet";
    let check = || Ok(());
    scratch.push(&batch(&storage, &["a", "b"])).unwrap();
    scratch.finish().unwrap();
    assert_eq!(
        scratch
            .record_matches(
                [
                    (Some("a"), Some(path), Some(7)),
                    (Some("b"), Some(path), Some(8))
                ]
                .into_iter(),
                &check
            )
            .unwrap(),
        2
    );
    assert!(matches!(
        scratch.consume_matches(
            "file:///wrong.parquet",
            [(Some("a"), Some(7))].into_iter(),
            &check
        ),
        Err(Error::RewriteCoverage {
            reason: "live match disagrees on file path or row ID",
            ..
        })
    ));
    assert!(matches!(
        scratch.consume_matches(
            path,
            [(Some("a"), Some(7)), (Some("b"), Some(9))].into_iter(),
            &check
        ),
        Err(Error::RewriteCoverage {
            reason: "live match disagrees on file path or row ID",
            ..
        })
    ));
    assert_eq!(
        scratch
            .consume_matches(
                path,
                [
                    (Some("a"), Some(7)),
                    (Some("unsubmitted"), Some(9)),
                    (Some("b"), Some(8))
                ]
                .into_iter(),
                &check
            )
            .unwrap(),
        vec![false, true, false]
    );
    assert!(matches!(
        scratch.consume_matches(path, [(Some("a"), Some(7))].into_iter(), &check),
        Err(Error::RewriteCoverage {
            reason: "live match consumed more than once",
            ..
        })
    ));
    scratch.close().unwrap();
}

#[test]
fn replay_does_not_accept_a_short_but_well_formed_ipc_stream() {
    let root = tempdir().unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), storage.clone()).unwrap();
    let first = batch(&storage, &["a"]);
    scratch.push(&first).unwrap();
    scratch.push(&batch(&storage, &["b"])).unwrap();
    scratch.finish().unwrap();
    let mut truncated = StreamWriter::try_new(
        File::create(scratch.path().join(IPC_NAME)).unwrap(),
        &storage,
    )
    .unwrap();
    truncated.write(&first).unwrap();
    truncated.finish().unwrap();
    drop(truncated);
    let check = || Ok(());
    let mut replay = scratch.replay(&check).unwrap();
    assert_eq!(replay.next_batch(&check).unwrap().unwrap().0, first);
    assert!(matches!(
        replay.next_batch(&check),
        Err(Error::RewriteCoverage {
            reason: "IPC replay row count differs from index",
            ..
        })
    ));
    drop(replay);
    assert!(scratch.replay(&check).is_err());
    scratch.close().unwrap();
}

#[test]
fn setup_error_removes_the_partial_directory() {
    let root = tempdir().unwrap();
    let sentinel = root.path().join("unrelated");
    fs::write(&sentinel, b"keep").unwrap();
    let unsupported = DataType::Dictionary(
        Box::new(DataType::Int32),
        Box::new(DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Utf8),
        )),
    );
    let storage = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("unsupported", unsupported, true),
    ]));
    let result = Scratch::new(root.path(), storage);
    let Err(Error::ScratchIpc {
        path,
        source: ArrowError::InvalidArgumentError(_),
        ..
    }) = result
    else {
        panic!("expected Arrow to reject the IPC schema");
    };
    assert_removed(path.parent().unwrap());
    assert_eq!(fs::read(sentinel).unwrap(), b"keep");
}

#[test]
fn close_releases_unfinished_handles_and_only_removes_its_own_directory() {
    let root = tempdir().unwrap();
    let sentinel = root.path().join("unrelated");
    fs::write(&sentinel, b"keep").unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    let sibling = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    assert_ne!(scratch.path(), sibling.path());
    scratch.push(&batch(&storage, &["first"])).unwrap();
    let dir = scratch.path().to_path_buf();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        assert_eq!(fs::metadata(&dir).unwrap().permissions().mode() & 0o077, 0);
    }
    #[cfg(target_os = "linux")]
    {
        let names: Vec<_> = open_descriptors(&dir)
            .into_iter()
            .map(|p| p.file_name().unwrap().to_owned())
            .collect();
        assert!(names.contains(&IPC_NAME.into()));
        assert!(names.contains(&INDEX_NAME.into()));
    }
    scratch.close().unwrap();
    assert_removed(&dir);
    assert!(sibling.path().join(IPC_NAME).is_file());
    assert!(sibling.path().join(INDEX_NAME).is_file());
    assert_eq!(fs::read(sentinel).unwrap(), b"keep");
    sibling.close().unwrap();
}

#[test]
fn bytes_sum_the_spool_and_index_files_of_this_attempt_only() {
    let root = tempdir().unwrap();
    let unrelated = root.path().join("unrelated");
    fs::write(&unrelated, vec![0_u8; 100_000]).unwrap();
    let storage = storage();
    let mut scratch = Scratch::new(root.path(), Arc::clone(&storage)).unwrap();
    let dir = scratch.path().to_path_buf();
    let file_len = |name| fs::metadata(dir.join(name)).unwrap().len();

    let fresh = scratch.bytes().unwrap();
    assert_eq!(fresh, file_len(IPC_NAME) + file_len(INDEX_NAME));
    assert!(fresh < 100_000);

    scratch.push(&batch(&storage, &["a", "b", "c"])).unwrap();
    let pushed = scratch.bytes().unwrap();
    assert!(pushed > fresh, "{pushed} <= {fresh}");
    assert_eq!(pushed, file_len(IPC_NAME) + file_len(INDEX_NAME));

    scratch.finish().unwrap();
    assert!(scratch.bytes().unwrap() > pushed);

    // A hot journal counts, and a vanished one does not break measurement.
    let journal = scratch.path().join("ids.sqlite-journal");
    fs::write(&journal, [0_u8; 7]).unwrap();
    let with_journal = scratch.bytes().unwrap();
    fs::remove_file(&journal).unwrap();
    assert_eq!(scratch.bytes().unwrap() + 7, with_journal);
    scratch.close().unwrap();
}
