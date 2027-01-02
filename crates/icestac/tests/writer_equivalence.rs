//! The same logical submissions must publish the same table however the
//! reader slices them into Arrow batches.

mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use arrow_array::RecordBatch;
use common::{
    Fixture, Row, item_id, item_title, items, reader, reader_with_empty_batches, scan_snapshot,
    snapshot_chain,
};
use icestac::{ItemWriter, WriteMode, WriteResult};
use tokio::time::timeout;

// Three seed submissions, each written as one data file (the default target
// file size is far above this data). A and B each span two 512-row scan
// batches, so rewriting them reads several scan batches.
const A: std::ops::Range<usize> = 0..700;
const B: std::ops::Range<usize> = 700..1400;
const C: std::ops::Range<usize> = 1400..1500;

// Replacements straddle the 512-row scan batch boundary in A and sit at the
// start, middle and end of B. C is left untouched. Inserts are interleaved.
const REPLACED_IN_A: [usize; 5] = [0, 1, 511, 512, 699];
const REPLACED_IN_B: [usize; 3] = [700, 1100, 1399];
const INSERTED: [usize; 6] = [5000, 5001, 5002, 5003, 5004, 5005];
const MIXED: [usize; 14] = [
    5000, 699, 700, 0, 5001, 1100, 511, 5002, 1399, 512, 1, 5003, 5004, 5005,
];

/// One row after dropping run-specific identity (file paths and snapshot IDs).
#[derive(PartialEq)]
struct Normalized {
    values: RecordBatch,
    row_id: i64,
    sequence: i64,
    /// Ordinal of the row's file, numbered by first appearance in ID order.
    file: usize,
}

struct Outcome {
    counts: Vec<(u64, u64)>,
    snapshots: Vec<BTreeMap<String, Normalized>>,
}

async fn write(
    writer: &ItemWriter,
    batch: &RecordBatch,
    size: usize,
    empties: bool,
) -> WriteResult {
    let result = if empties {
        timeout(
            Duration::from_secs(60),
            writer.write(reader_with_empty_batches(batch, size), WriteMode::Upsert),
        )
        .await
    } else {
        timeout(
            Duration::from_secs(60),
            writer.write(reader(batch, size), WriteMode::Upsert),
        )
        .await
    };
    result.expect("write timed out").expect("write failed")
}

fn normalize(rows: &BTreeMap<String, Row>) -> BTreeMap<String, Normalized> {
    let mut files = HashMap::new();
    rows.iter()
        .map(|(id, row)| {
            let next = files.len();
            let file = *files.entry(row.file.clone()).or_insert(next);
            let row = Normalized {
                values: row.values.clone(),
                row_id: row.row_id,
                sequence: row.sequence,
                file,
            };
            (id.clone(), row)
        })
        .collect()
}

fn assert_same_row(context: &str, id: &str, left: &Row, right: &Row) {
    assert!(left.values == right.values, "{context}: values of {id}");
    assert_eq!(left.file, right.file, "{context}: file of {id}");
    assert_eq!(left.row_id, right.row_id, "{context}: _row_id of {id}");
    assert_eq!(left.sequence, right.sequence, "{context}: sequence of {id}");
}

/// Write the seeds and the mixed submission with `size`-row batches, check
/// every invariant of one run, and return what was observed for comparison.
async fn run(size: usize, empties: bool) -> Outcome {
    let fixture = Fixture::new().await;
    let writer = fixture.writer().await;
    let mut counts = Vec::new();

    // Seed: three appends. Keep the snapshot IDs and scans for later.
    let mut seeds = Vec::new();
    for range in [A, B, C] {
        let result = write(&writer, &items(range.clone(), 0), size, empties).await;
        counts.push((result.inserted, result.replaced));
        assert_eq!((result.inserted, result.replaced), (range.len() as u64, 0));
        seeds.push(result.snapshot_id);
    }
    let table = fixture.table().await;
    let before = scan_snapshot(&table, seeds[2]).await;
    assert_eq!(before.len(), 1500);

    // Mixed: replace in A and B, insert new IDs, leave C alone.
    let mixed = write(&writer, &items(MIXED, 1), size, empties).await;
    counts.push((mixed.inserted, mixed.replaced));
    assert_eq!((mixed.inserted, mixed.replaced), (6, 8));
    drop(writer);

    // One snapshot per write, each parented on the previous one.
    let table = fixture.table().await;
    let mut chain = seeds.clone();
    chain.push(mixed.snapshot_id);
    chain.reverse();
    assert_eq!(table.metadata().snapshots().len(), 4);
    assert_eq!(
        table.metadata().current_snapshot_id(),
        Some(mixed.snapshot_id)
    );
    assert_eq!(snapshot_chain(&table, mixed.snapshot_id), chain);
    let sequence = |snapshot| {
        table
            .metadata()
            .snapshot_by_id(snapshot)
            .unwrap()
            .sequence_number()
    };
    let seed_sequences: Vec<i64> = seeds.iter().map(|id| sequence(*id)).collect();
    let mixed_sequence = sequence(mixed.snapshot_id);
    assert!(seed_sequences.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(seed_sequences[2] < mixed_sequence);

    // Seed snapshots: each appends one file and leaves earlier files alone.
    let first = scan_snapshot(&table, seeds[0]).await;
    let second = scan_snapshot(&table, seeds[1]).await;
    assert_eq!((first.len(), second.len()), (700, 1400));
    for (id, row) in &first {
        assert_eq!(
            (row.revision(), row.sequence),
            (0, seed_sequences[0]),
            "{id}"
        );
        assert_eq!(row.title(), item_title(number(id), 0));
        assert_same_row("seed 2", id, row, &second[id]);
        assert_same_row("seed 3", id, row, &before[id]);
    }
    for (id, row) in &second {
        let expected = if B.contains(&number(id)) {
            seed_sequences[1]
        } else {
            seed_sequences[0]
        };
        assert_eq!(row.sequence, expected, "{id}");
        assert_same_row("seed 3", id, row, &before[id]);
    }
    let seed_row_ids: BTreeSet<i64> = before.values().map(|row| row.row_id).collect();
    assert_eq!(seed_row_ids.len(), 1500, "seed _row_id values are unique");
    let file_of = |range: std::ops::Range<usize>| -> BTreeSet<&String> {
        range.map(|n| &before[&item_id(n)].file).collect()
    };
    let seed_files = [file_of(A), file_of(B), file_of(C)];
    assert!(seed_files.iter().all(|files| files.len() == 1));
    assert_eq!(
        seed_files.iter().flatten().collect::<BTreeSet<_>>().len(),
        3
    );

    // Parent still reads the old values, lineage and files, after the commit.
    let parent = scan_snapshot(&table, seeds[2]).await;
    assert_eq!(parent.len(), before.len());
    for (id, row) in &before {
        assert_same_row("parent after mixed write", id, row, &parent[id]);
    }

    // Mixed snapshot values and lineage.
    let current = scan_snapshot(&table, mixed.snapshot_id).await;
    assert_eq!(current.len(), 1506);
    let replaced: BTreeSet<usize> = REPLACED_IN_A.into_iter().chain(REPLACED_IN_B).collect();
    let inserted: BTreeSet<usize> = INSERTED.into_iter().collect();
    let max_seed_row_id = *seed_row_ids.last().unwrap();
    let mut all_row_ids = BTreeSet::new();
    for (id, row) in &current {
        let n = number(id);
        assert!(all_row_ids.insert(row.row_id), "duplicate _row_id for {id}");
        if inserted.contains(&n) {
            assert!(!before.contains_key(id));
            assert!(
                row.row_id > max_seed_row_id,
                "insert {id} reuses a seed _row_id"
            );
            assert_eq!((row.revision(), row.sequence), (1, mixed_sequence), "{id}");
            assert_eq!(row.title(), item_title(n, 1));
        } else if replaced.contains(&n) {
            let old = &before[id];
            assert_eq!(row.row_id, old.row_id, "replacement keeps _row_id of {id}");
            assert_eq!((row.revision(), row.sequence), (1, mixed_sequence), "{id}");
            assert_eq!(row.title(), item_title(n, 1));
            assert_ne!(row.file, old.file, "replacement of {id} is in a new file");
        } else {
            // Survivors, rewritten with A and B or untouched in C.
            let old = &before[id];
            assert!(row.values == old.values, "survivor values of {id}");
            assert_eq!(row.row_id, old.row_id, "survivor keeps _row_id of {id}");
            assert_eq!(
                row.sequence, old.sequence,
                "survivor keeps sequence of {id}"
            );
            assert_eq!(row.revision(), 0);
            if C.contains(&n) {
                assert_eq!(row.file, old.file, "untouched file of {id} stays");
            } else {
                assert_ne!(row.file, old.file, "survivor {id} is in a rewritten file");
            }
        }
    }
    Outcome {
        counts,
        snapshots: [&first, &second, &before, &current].map(normalize).into(),
    }
}

fn number(id: &str) -> usize {
    id["item-".len()..].parse().unwrap()
}

/// `right` publishes exactly what `left` publishes, row for row.
fn assert_equivalent(context: &str, left: &Outcome, right: &Outcome) {
    assert_eq!(left.counts, right.counts, "{context}: WriteResult counts");
    assert_eq!(left.snapshots.len(), right.snapshots.len());
    for (i, (left, right)) in left.snapshots.iter().zip(&right.snapshots).enumerate() {
        let ids = |rows: &BTreeMap<String, Normalized>| rows.keys().cloned().collect::<Vec<_>>();
        assert_eq!(ids(left), ids(right), "{context}: snapshot {i} IDs");
        for (id, row) in left {
            let other = &right[id];
            let context = format!("{context}: snapshot {i} {id}");
            assert!(row.values == other.values, "{context}: published values");
            assert_eq!(row.row_id, other.row_id, "{context}: _row_id");
            assert_eq!(row.sequence, other.sequence, "{context}: sequence");
            assert_eq!(row.file, other.file, "{context}: file grouping");
        }
    }
}

#[tokio::test]
async fn batch_size_does_not_change_the_published_table() {
    let reference = run(usize::MAX, false).await;
    for size in [1, 7, 512] {
        let outcome = run(size, false).await;
        assert_equivalent(
            &format!("batch size {size} vs one batch"),
            &reference,
            &outcome,
        );
    }
}

#[tokio::test]
async fn empty_batches_between_data_do_not_change_the_published_table() {
    let reference = run(usize::MAX, false).await;
    let outcome = run(7, true).await;
    assert_equivalent("batch size 7 with empty batches", &reference, &outcome);
}
