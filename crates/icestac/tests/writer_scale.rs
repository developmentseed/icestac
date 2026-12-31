//! Scale workloads through the public `ItemWriter::write`.
//!
//! These tests are `#[ignore]`d because their sizes are meant to be raised.
//! Without environment variables they use small defaults and finish quickly:
//!
//! ```sh
//! cargo test --locked -j 2 --test writer_scale -- --ignored
//! ```
//!
//! For measurements, use a release build and one case per process:
//!
//! ```sh
//! SCALE_ROWS=300000 SCALE_BATCH=128 cargo test --release --locked \
//!     --test writer_scale larger_than_memory -- --exact --ignored --nocapture
//! ```
//!
//! Variables (all optional):
//!
//! - `larger_than_memory`: `SCALE_ROWS` (inserted rows), `SCALE_BATCH` (rows per input batch).
//! - `many_file_rewrite`: `SCALE_FILES`, `SCALE_ROWS_PER_FILE`,
//!   `SCALE_DENSITY=sparse|dense`.
//! - `scratch_limit_at_scale`: `SCALE_ROWS`, `SCALE_BATCH`.
//! - All: `SCALE_PARQUET=tuned|default` (1 MiB row groups and a 16 MiB rolling
//!   target, or the table defaults; `tuned` is the default), `SCALE_VERIFY=0`
//!   to skip the verification scans (for a clean process RSS), `SCALE_TMP`
//!   (directory for the warehouse and scratch roots, `target/scale-tmp` by
//!   default).
//!
//! Every write prints one `scale_case=... step=...` line of `key=value` pairs.
//! `peak_scratch_bytes` is sampled by a thread that polls file lengths about
//! every 10 ms, so it is approximate and can miss a short-lived peak.
//! `vmhwm_kib` is the resident-set high-water mark of this process since it
//! started (Linux only), like the maximum RSS that `/usr/bin/time -v` reports.
//! It includes seeding and the verification scans of earlier writes. Use
//! `SCALE_VERIFY=0` for a clean figure, or `SCALE_RESET_HWM=1` to reset it to
//! the current RSS (`vmrss_before_kib`) before each write. A reset also changes what
//! `/usr/bin/time -v` reports, because the kernel keeps one high-water mark.

#[allow(dead_code)]
mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, SchemaRef};
use common::{Fixture, item_id, item_title, items_with, snapshot_chain};
use futures::TryStreamExt;
use iceberg::arrow::ArrowReaderOptions;
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
    RESERVED_COL_NAME_ROW_ID,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use icestac::{Error, ItemWriter, Limit, WriteMode, WriteResult, WriterLimits};

const TARGET_FILE_SIZE: &str = "write.target-file-size-bytes";
const ROW_GROUP_SIZE: &str = "write.parquet.row-group-size-bytes";
const MIB: usize = 1 << 20;
const ABSENT: i64 = i64::MIN;

// ---------------------------------------------------------------------------
// Configuration

fn env_usize(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(value) => value
            .replace('_', "")
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be an unsigned integer, got {value:?}")),
        Err(_) => default,
    }
}

fn env_string(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// Where warehouses and scratch roots live: under the worktree, not `/tmp`.
fn scale_root() -> PathBuf {
    let root = std::env::var_os("SCALE_TMP")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/scale-tmp"));
    fs::create_dir_all(&root).unwrap();
    root
}

/// Table properties for a run. `seed_target` is the rolling file size used
/// while seeding (a tiny value makes the rolling writer start a file per input
/// batch), and `parquet` is `tuned` or `default`.
fn table_properties(parquet: &str, seed_target: Option<&str>) -> HashMap<String, String> {
    let mut properties = HashMap::new();
    if parquet == "tuned" {
        properties.insert(ROW_GROUP_SIZE.to_owned(), MIB.to_string());
    }
    if let Some(target) = seed_target {
        properties.insert(TARGET_FILE_SIZE.to_owned(), target.to_owned());
    }
    properties
}

/// Set the 16 MiB rolling target of the `tuned` configuration, or drop the
/// seeding target so the table default applies. This commits a properties change, which does not add a
/// snapshot.
async fn finish_seeding(fixture: &Fixture, parquet: &str) {
    let table = fixture.table().await;
    let tx = Transaction::new(&table);
    let action = tx.update_table_properties();
    let action = if parquet == "tuned" {
        action.set(TARGET_FILE_SIZE.to_owned(), (16 * MIB).to_string())
    } else {
        action.remove(TARGET_FILE_SIZE.to_owned())
    };
    action
        .apply(tx)
        .unwrap()
        .commit(&*fixture.catalog)
        .await
        .unwrap();
}

// ---------------------------------------------------------------------------
// Deterministic data

/// How Item `n` is named and titled.
#[derive(Clone, Copy)]
struct Shape {
    id: fn(usize) -> String,
    title: fn(usize, i32) -> String,
}

/// A sorted 256-byte ID. It also appears in the link and asset URLs.
fn wide_id(n: usize) -> String {
    format!("item-{n:0>251}")
}

const WIDE: Shape = Shape {
    id: wide_id,
    title: item_title,
};

fn splitmix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A 512-character pseudorandom title that depends only on `n` and `revision`.
fn random_title(n: usize, revision: i32) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state = ((n as u64) << 20) ^ (revision as u64) ^ 0xA5A5_5A5A;
    let mut title = String::with_capacity(512);
    while title.len() < 512 {
        let mut bits = splitmix(&mut state);
        for _ in 0..10 {
            if title.len() < 512 {
                title.push(ALPHABET[(bits & 63) as usize] as char);
            }
            bits >>= 6;
        }
    }
    title
}

const RANDOM: Shape = Shape {
    id: item_id,
    title: random_title,
};

fn key_of(id: &str) -> usize {
    let digits = id.rsplit('-').next().unwrap().trim_start_matches('0');
    if digits.is_empty() {
        0
    } else {
        digits.parse().unwrap()
    }
}

/// A seeded Fisher-Yates permutation of `0..n`.
fn shuffled(n: usize, seed: u64) -> Vec<usize> {
    let mut state = seed;
    let mut keys: Vec<usize> = (0..n).collect();
    for i in (1..n).rev() {
        let j = (splitmix(&mut state) % (i as u64 + 1)) as usize;
        keys.swap(i, j);
    }
    keys
}

/// One submission that builds each batch only when the writer asks for it.
struct Generated {
    schema: SchemaRef,
    shape: Shape,
    revision: i32,
    total: usize,
    batch: usize,
    next: usize,
    key_at: Arc<dyn Fn(usize) -> usize + Send + Sync>,
}

impl Iterator for Generated {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.next >= self.total {
            return None;
        }
        let end = (self.next + self.batch).min(self.total);
        let keys: Vec<usize> = (self.next..end).map(|row| (self.key_at)(row)).collect();
        self.next = end;
        Some(Ok(items_with(
            keys,
            self.revision,
            self.shape.id,
            self.shape.title,
        )))
    }
}

impl RecordBatchReader for Generated {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// A submission of `total` rows, where row `i` is Item `key_at(i)`.
fn submission(
    shape: Shape,
    revision: i32,
    total: usize,
    batch: usize,
    key_at: impl Fn(usize) -> usize + Send + Sync + 'static,
) -> Generated {
    Generated {
        schema: items_with([], 0, shape.id, shape.title).schema(),
        shape,
        revision,
        total,
        batch,
        next: 0,
        key_at: Arc::new(key_at),
    }
}

// ---------------------------------------------------------------------------
// Measurement

/// Largest scratch sizes seen by the sampler, in bytes.
#[derive(Clone, Copy, Default)]
struct ScratchPeaks {
    /// The largest sum of all file lengths under the root.
    total: u64,
    /// The largest length of the Arrow IPC stream.
    ipc: u64,
    /// The largest sum of the SQLite index file and its journal or WAL.
    index: u64,
}

/// Add up file lengths under `dir`: (IPC stream, SQLite files, everything else).
fn tree_bytes(dir: &Path) -> (u64, u64, u64) {
    let mut sums = (0, 0, 0);
    let Ok(entries) = fs::read_dir(dir) else {
        return sums;
    };
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if metadata.is_dir() {
            let inner = tree_bytes(&entry.path());
            sums = (sums.0 + inner.0, sums.1 + inner.1, sums.2 + inner.2);
        } else {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("rows.arrow") {
                sums.0 += metadata.len();
            } else if name.starts_with("ids.sqlite") {
                sums.1 += metadata.len();
            } else {
                sums.2 += metadata.len();
            }
        }
    }
    sums
}

/// Polls the length of every file under `root` and keeps the largest sizes.
struct Sampler {
    stop: Arc<AtomicBool>,
    handle: JoinHandle<ScratchPeaks>,
}

impl Sampler {
    fn start(root: PathBuf) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let handle = thread::spawn(move || {
            let mut peaks = ScratchPeaks::default();
            let sample = |peaks: &mut ScratchPeaks| {
                let (ipc, index, other) = tree_bytes(&root);
                peaks.total = peaks.total.max(ipc + index + other);
                peaks.ipc = peaks.ipc.max(ipc);
                peaks.index = peaks.index.max(index);
            };
            while !flag.load(Ordering::Relaxed) {
                sample(&mut peaks);
                thread::sleep(Duration::from_millis(10));
            }
            sample(&mut peaks);
            peaks
        });
        Self { stop, handle }
    }

    fn finish(self) -> ScratchPeaks {
        self.stop.store(true, Ordering::Relaxed);
        self.handle.join().unwrap()
    }
}

/// Reset the resident-set high-water mark to the current RSS. Returns whether
/// the kernel accepted the request.
fn reset_peak_rss() -> bool {
    cfg!(target_os = "linux") && fs::write("/proc/self/clear_refs", "5").is_ok()
}

/// A `kB` field of `/proc/self/status`, or `None` off Linux.
fn status_kib(field: &str) -> Option<u64> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|line| line.starts_with(field))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

fn kib(value: Option<u64>) -> String {
    value.map_or_else(|| "NA".into(), |value| value.to_string())
}

/// Live data files of a snapshot (none for no snapshot), with their sizes.
async fn live_files(table: &Table, snapshot: Option<i64>) -> BTreeMap<String, u64> {
    let mut files = BTreeMap::new();
    let Some(snapshot) = snapshot.and_then(|id| table.metadata().snapshot_by_id(id)) else {
        return files;
    };
    let manifests = table.manifest_list_reader(snapshot).load().await.unwrap();
    let reader = table.manifest_reader();
    for entry in manifests.entries() {
        let manifest = reader.read(entry).await.unwrap();
        for live in manifest.entries().iter().filter(|file| file.is_alive()) {
            let file = live.data_file();
            files.insert(file.file_path().to_owned(), file.file_size_in_bytes());
        }
    }
    files
}

fn entries_in(dir: &Path) -> usize {
    fs::read_dir(dir).unwrap().count()
}

// ---------------------------------------------------------------------------
// Verification

/// What a streaming scan of one snapshot keeps for each Item number: lineage,
/// revision and file, but not the ID or the title (those are checked and dropped).
struct View {
    row_id: Vec<i64>,
    sequence: Vec<i64>,
    revision: Vec<i32>,
    file: Vec<u32>,
    paths: Vec<String>,
    rows: u64,
}

impl View {
    fn empty(universe: usize) -> Self {
        Self {
            row_id: vec![ABSENT; universe],
            sequence: vec![ABSENT; universe],
            revision: vec![-1; universe],
            file: vec![u32::MAX; universe],
            paths: Vec::new(),
            rows: 0,
        }
    }

    fn has(&self, n: usize) -> bool {
        self.row_id[n] != ABSENT
    }

    fn path(&self, n: usize) -> &str {
        &self.paths[self.file[n] as usize]
    }

    fn rows_per_file(&self) -> Vec<u64> {
        let mut counts = vec![0; self.paths.len()];
        for file in self.file.iter().filter(|file| **file != u32::MAX) {
            counts[*file as usize] += 1;
        }
        counts
    }
}

/// Scan `snapshot` in 512-row batches. Every row must carry exactly the ID and
/// title that its number and revision produce, and no number may repeat.
async fn view(table: &Table, snapshot: i64, universe: usize, shape: Shape) -> View {
    let scan = table
        .scan()
        .snapshot_id(snapshot)
        .select([
            "id",
            "title",
            "revision",
            RESERVED_COL_NAME_FILE,
            RESERVED_COL_NAME_ROW_ID,
            RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
        ])
        .build()
        .unwrap();
    let mut stream = scan
        .to_arrow(
            ArrowReaderOptions::builder()
                .with_batch_size(512)
                .with_data_file_concurrency_limit(1)
                .build(),
        )
        .await
        .unwrap();
    let mut view = View::empty(universe);
    let mut interned: HashMap<String, u32> = HashMap::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let titles = batch.column_by_name("title").unwrap().as_string::<i32>();
        let revisions = batch
            .column_by_name("revision")
            .unwrap()
            .as_primitive::<Int32Type>();
        let files = batch
            .column_by_name(RESERVED_COL_NAME_FILE)
            .unwrap()
            .as_run::<Int32Type>();
        let file_names = files.values().as_string::<i32>();
        let mut file_ids = vec![None; file_names.len()];
        let row_ids = batch
            .column_by_name(RESERVED_COL_NAME_ROW_ID)
            .unwrap()
            .as_primitive::<Int64Type>();
        let sequences = cast(
            batch
                .column_by_name(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER)
                .unwrap(),
            &DataType::Int64,
        )
        .unwrap();
        let sequences = sequences.as_primitive::<Int64Type>();
        for i in 0..batch.num_rows() {
            let n = key_of(ids.value(i));
            assert_eq!(ids.value(i), (shape.id)(n), "ID of row {n}");
            assert!(n < universe, "Item {n} is outside the generated universe");
            assert!(
                !view.has(n),
                "Item {n} appears twice in snapshot {snapshot}"
            );
            assert!(
                row_ids.is_valid(i) && sequences.is_valid(i) && revisions.is_valid(i),
                "null lineage or revision for Item {n}"
            );
            assert_eq!(
                titles.value(i),
                (shape.title)(n, revisions.value(i)),
                "title of Item {n}"
            );
            let physical = files.get_physical_index(i);
            let file = *file_ids[physical].get_or_insert_with(|| {
                let path = file_names.value(physical);
                *interned.entry(path.to_owned()).or_insert_with(|| {
                    view.paths.push(path.to_owned());
                    u32::try_from(view.paths.len() - 1).unwrap()
                })
            });
            view.row_id[n] = row_ids.value(i);
            view.sequence[n] = sequences.value(i);
            view.revision[n] = revisions.value(i);
            view.file[n] = file;
            view.rows += 1;
        }
    }
    view
}

fn assert_same_view(context: &str, left: &View, right: &View) {
    assert_eq!(left.rows, right.rows, "{context}: row count");
    for n in 0..left.row_id.len() {
        assert_eq!(left.has(n), right.has(n), "{context}: presence of {n}");
        if left.has(n) {
            assert_eq!(left.row_id[n], right.row_id[n], "{context}: _row_id of {n}");
            assert_eq!(
                left.sequence[n], right.sequence[n],
                "{context}: sequence of {n}"
            );
            assert_eq!(
                left.revision[n], right.revision[n],
                "{context}: revision of {n}"
            );
            assert_eq!(left.path(n), right.path(n), "{context}: file of {n}");
        }
    }
}

/// What one write must have done, by Item number.
struct Expect<'a> {
    /// Existing Items that the write replaces.
    replaced: &'a dyn Fn(usize) -> bool,
    /// Items that the write inserts.
    inserted: &'a dyn Fn(usize) -> bool,
    revision: i32,
}

/// Compare the snapshot after a write with the one before it, Item by Item.
fn check_delta(
    context: &str,
    before: &View,
    after: &View,
    expect: &Expect,
    sequence: i64,
    removed: &BTreeSet<String>,
    staged: &BTreeSet<String>,
) {
    let max_before = before
        .row_id
        .iter()
        .copied()
        .filter(|id| *id != ABSENT)
        .max()
        .unwrap_or(-1);
    let mut inserted = 0_u64;
    for n in 0..before.row_id.len() {
        if (expect.inserted)(n) {
            assert!(!before.has(n), "{context}: insert {n} already existed");
            assert!(after.has(n), "{context}: insert {n} is missing");
            assert!(
                after.row_id[n] > max_before,
                "{context}: insert {n} reuses a _row_id"
            );
            assert_eq!(
                after.revision[n], expect.revision,
                "{context}: revision of insert {n}"
            );
            assert_eq!(
                after.sequence[n], sequence,
                "{context}: sequence of insert {n}"
            );
            assert!(
                staged.contains(after.path(n)),
                "{context}: insert {n} is not staged"
            );
            inserted += 1;
        } else if (expect.replaced)(n) {
            assert!(
                before.has(n) && after.has(n),
                "{context}: replaced {n} missing"
            );
            assert_eq!(
                after.row_id[n], before.row_id[n],
                "{context}: replacement {n} _row_id"
            );
            assert_eq!(
                after.revision[n], expect.revision,
                "{context}: revision of {n}"
            );
            assert_eq!(
                after.sequence[n], sequence,
                "{context}: sequence of replacement {n}"
            );
            assert!(
                removed.contains(before.path(n)),
                "{context}: old file of {n} not removed"
            );
            assert!(
                staged.contains(after.path(n)),
                "{context}: replacement {n} not staged"
            );
        } else if before.has(n) {
            assert!(after.has(n), "{context}: survivor {n} is missing");
            assert_eq!(
                after.row_id[n], before.row_id[n],
                "{context}: survivor {n} _row_id"
            );
            assert_eq!(
                after.sequence[n], before.sequence[n],
                "{context}: survivor {n} sequence"
            );
            assert_eq!(
                after.revision[n], before.revision[n],
                "{context}: survivor {n} revision"
            );
            if removed.contains(before.path(n)) {
                assert!(
                    staged.contains(after.path(n)),
                    "{context}: survivor {n} not rewritten"
                );
            } else {
                assert_eq!(
                    after.path(n),
                    before.path(n),
                    "{context}: untouched file of {n}"
                );
            }
        } else {
            assert!(!after.has(n), "{context}: unexpected Item {n}");
        }
    }
    assert_eq!(after.rows, before.rows + inserted, "{context}: row count");
    let mut ids: Vec<i64> = after
        .row_id
        .iter()
        .copied()
        .filter(|id| *id != ABSENT)
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(
        ids.len() as u64,
        after.rows,
        "{context}: _row_id values are unique"
    );
}

// ---------------------------------------------------------------------------
// Harness

/// A table, its owner, and the last verified view. Each write runs under the
/// sampler, prints one measurement line, and (unless `SCALE_VERIFY=0`) is
/// verified against the previous snapshot and against the parent after commit.
struct Harness {
    fixture: Fixture,
    writer: ItemWriter,
    case: &'static str,
    params: String,
    shape: Shape,
    universe: usize,
    snapshots: usize,
    current: Option<i64>,
    view: Option<View>,
}

struct Written {
    result: WriteResult,
    peak_scratch: ScratchPeaks,
    removed: BTreeSet<String>,
    staged: BTreeSet<String>,
}

impl Harness {
    async fn new(
        case: &'static str,
        params: String,
        shape: Shape,
        universe: usize,
        properties: HashMap<String, String>,
        limits: Option<WriterLimits>,
    ) -> Self {
        let fixture = Fixture::with_options(Some(&scale_root()), properties).await;
        let mut writer = fixture.writer().await;
        if let Some(limits) = limits {
            writer = writer.with_limits(limits);
        }
        let verify = env_usize("SCALE_VERIFY", 1) != 0;
        Self {
            fixture,
            writer,
            case,
            params,
            shape,
            universe,
            snapshots: 0,
            current: None,
            view: verify.then(|| View::empty(universe)),
        }
    }

    fn scratch_root(&self) -> &Path {
        self.fixture.scratch.path()
    }

    /// Write `input`, print the measurement line, and verify the outcome.
    async fn write(
        &mut self,
        step: &str,
        input: impl RecordBatchReader + Send + 'static,
        expect: Expect<'_>,
    ) -> Written {
        let table = self.fixture.table().await;
        assert_eq!(table.metadata().current_snapshot_id(), self.current);
        let before = live_files(&table, self.current).await;

        let sampler = Sampler::start(self.scratch_root().to_owned());
        let hwm_reset = env_usize("SCALE_RESET_HWM", 0) != 0 && reset_peak_rss();
        let rss_before = status_kib("VmRSS:");
        let started = Instant::now();
        let result = self
            .writer
            .write(input, WriteMode::Upsert)
            .await
            .expect("write failed");
        let elapsed = started.elapsed();
        let hwm = status_kib("VmHWM:");
        let rss = status_kib("VmRSS:");
        let peak_scratch = sampler.finish();

        let table = self.fixture.table().await;
        let after = live_files(&table, Some(result.snapshot_id)).await;
        let removed: BTreeSet<String> = before
            .keys()
            .filter(|path| !after.contains_key(*path))
            .cloned()
            .collect();
        let staged: BTreeSet<String> = after
            .keys()
            .filter(|path| !before.contains_key(*path))
            .cloned()
            .collect();
        let bytes = |paths: &BTreeSet<String>, files: &BTreeMap<String, u64>| -> u64 {
            paths.iter().map(|path| files[path]).sum()
        };
        println!(
            "scale_case={} step={step} {} inserted={} replaced={} elapsed_ms={} \
             peak_scratch_bytes={} peak_ipc_bytes={} peak_index_bytes={} files_before={} files_removed={} files_staged={} \
             removed_parquet_bytes={} staged_parquet_bytes={} vmrss_before_kib={} vmhwm_kib={} vmrss_kib={} \
             hwm_reset={hwm_reset}",
            self.case,
            self.params,
            result.inserted,
            result.replaced,
            elapsed.as_millis(),
            peak_scratch.total,
            peak_scratch.ipc,
            peak_scratch.index,
            before.len(),
            removed.len(),
            staged.len(),
            bytes(&removed, &before),
            bytes(&staged, &after),
            kib(rss_before),
            kib(hwm),
            kib(rss),
        );

        // Counts, one snapshot per write, and nothing left in scratch.
        let count =
            |wanted: &dyn Fn(usize) -> bool| (0..self.universe).filter(|n| wanted(*n)).count();
        assert_eq!(result.inserted, count(expect.inserted) as u64, "inserted");
        assert_eq!(result.replaced, count(expect.replaced) as u64, "replaced");
        self.snapshots += 1;
        assert_eq!(table.metadata().snapshots().len(), self.snapshots);
        assert_eq!(
            table.metadata().current_snapshot_id(),
            Some(result.snapshot_id)
        );
        let chain = snapshot_chain(&table, result.snapshot_id);
        assert_eq!(chain.len(), self.snapshots, "one snapshot per write");
        assert_eq!(chain.get(1).copied(), self.current, "parent snapshot");
        assert_eq!(entries_in(self.scratch_root()), 0, "scratch root is empty");
        assert_eq!(
            staged.len() as u64 + before.len() as u64 - removed.len() as u64,
            after.len() as u64
        );

        if let Some(previous) = self.view.take() {
            let snapshot = table.metadata().snapshot_by_id(result.snapshot_id).unwrap();
            let current = view(&table, result.snapshot_id, self.universe, self.shape).await;
            check_delta(
                step,
                &previous,
                &current,
                &expect,
                snapshot.sequence_number(),
                &removed,
                &staged,
            );
            // The parent must still read its old values after the commit.
            if let Some(parent) = self.current {
                let parent = view(&table, parent, self.universe, self.shape).await;
                assert_same_view(&format!("{step}: parent"), &previous, &parent);
            }
            self.view = Some(current);
        }
        self.current = Some(result.snapshot_id);
        Written {
            result,
            peak_scratch,
            removed,
            staged,
        }
    }
}

// ---------------------------------------------------------------------------
// Tests

/// Item numbers for the 011 shape. The first file holds 0..=1025 with `A`
/// last, beyond the first 512-row scan batch. The second file holds `C`.
const A: usize = 1025;
const C: usize = 1026;
const FIRST_NEW: usize = 1027;

/// Seed the two files of the 011 shape: A and its neighbors, then C alone.
async fn seed_a_and_c(run: &mut Harness) -> Written {
    run.write(
        "seed_a",
        submission(WIDE, 0, A + 1, 512, |row| row),
        Expect {
            replaced: &|_| false,
            inserted: &|n| n <= A,
            revision: 0,
        },
    )
    .await;
    run.write(
        "seed_c",
        submission(WIDE, 0, 1, 1, |_| C),
        Expect {
            replaced: &|_| false,
            inserted: &|n| n == C,
            revision: 0,
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "scale workload; see the module documentation"]
async fn larger_than_memory() {
    let rows = env_usize("SCALE_ROWS", 20_000);
    let batch = env_usize("SCALE_BATCH", 128);
    let parquet = env_string("SCALE_PARQUET", "tuned");
    let universe = FIRST_NEW + rows;
    // The Arrow memory of one full input batch, as `max_batch_bytes` measures it.
    let batch_arrow_bytes = items_with(
        FIRST_NEW..FIRST_NEW + batch.min(rows),
        1,
        WIDE.id,
        WIDE.title,
    )
    .get_array_memory_size();
    let params = format!(
        "rows={rows} batch={batch} batch_arrow_bytes={batch_arrow_bytes} parquet={parquet}"
    );
    let mut run = Harness::new(
        "larger_than_memory",
        params,
        WIDE,
        universe,
        table_properties(&parquet, None),
        None,
    )
    .await;

    let seeded = seed_a_and_c(&mut run).await;
    assert_eq!(seeded.staged.len(), 1);
    finish_seeding(&run.fixture, &parquet).await;

    // Write 1 replaces A and inserts `rows` Items, sorted by ID.
    let first = run
        .write(
            "post1",
            submission(WIDE, 1, rows + 1, batch, |row| {
                if row == 0 { A } else { FIRST_NEW + row - 1 }
            }),
            Expect {
                replaced: &|n| n == A,
                inserted: &|n| n >= FIRST_NEW,
                revision: 1,
            },
        )
        .await;
    assert_eq!(
        (first.result.inserted, first.result.replaced),
        (rows as u64, 1)
    );
    assert_eq!(
        first.removed.len(),
        1,
        "only the file holding A is rewritten"
    );

    // Write 2 replaces only A, which now sits in the large output of write 1.
    let second = run
        .write(
            "post2",
            submission(WIDE, 2, 1, 1, |_| A),
            Expect {
                replaced: &|n| n == A,
                inserted: &|_| false,
                revision: 2,
            },
        )
        .await;
    assert_eq!((second.result.inserted, second.result.replaced), (0, 1));
    assert_eq!(second.removed.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "scale workload; see the module documentation"]
async fn many_file_rewrite() {
    let files = env_usize("SCALE_FILES", 8);
    let per_file = env_usize("SCALE_ROWS_PER_FILE", 256);
    let density = env_string("SCALE_DENSITY", "sparse");
    let parquet = env_string("SCALE_PARQUET", "tuned");
    assert!(
        matches!(density.as_str(), "sparse" | "dense"),
        "SCALE_DENSITY"
    );
    assert!(files >= 1 && per_file >= 2);
    let total = files * per_file;
    let universe = total + 1;
    let params =
        format!("files={files} rows_per_file={per_file} density={density} parquet={parquet}");
    let mut run = Harness::new(
        "many_file_rewrite",
        params,
        RANDOM,
        universe,
        table_properties(&parquet, Some("1")),
        None,
    )
    .await;

    // Seed: one write whose input batches are exactly one file each. The 1-byte
    // rolling target starts a new file before every batch after the first.
    let placement = Arc::new(shuffled(total, 0x01CE_57AC));
    let keys = placement.clone();
    let seeded = run
        .write(
            "seed",
            submission(RANDOM, 0, total, per_file, move |row| keys[row]),
            Expect {
                replaced: &|_| false,
                inserted: &|n| n < total,
                revision: 0,
            },
        )
        .await;
    assert_eq!(
        seeded.staged.len(),
        files,
        "one staged file per input batch"
    );
    if let Some(view) = &run.view {
        assert_eq!(view.rows_per_file(), vec![per_file as u64; files]);
    }
    finish_seeding(&run.fixture, &parquet).await;

    // Touch every other file: its last row (sparse) or its odd rows (dense).
    // One new key is mixed into the middle of the submission.
    let touched_files = files.div_ceil(2);
    let mut replaced_keys = Vec::new();
    for file in (0..files).step_by(2) {
        for offset in 0..per_file {
            let hit = if density == "sparse" {
                offset == per_file - 1
            } else {
                offset % 2 == 1
            };
            if hit {
                replaced_keys.push(placement[file * per_file + offset]);
            }
        }
    }
    let mut hits = vec![false; universe];
    for key in &replaced_keys {
        hits[*key] = true;
    }
    let first_replaced = replaced_keys[0];
    let mut mixed = replaced_keys.clone();
    mixed.insert(mixed.len() / 2, total);
    let rows = mixed.len();
    let write = run
        .write(
            "rewrite",
            submission(RANDOM, 1, rows, 512, move |row| mixed[row]),
            Expect {
                replaced: &|n| hits[n],
                inserted: &|n| n == total,
                revision: 1,
            },
        )
        .await;
    assert_eq!(
        (write.result.inserted, write.result.replaced),
        (1, replaced_keys.len() as u64)
    );
    assert_eq!(
        write.removed.len(),
        touched_files,
        "every touched file is rewritten"
    );

    // Replace one earlier match again.
    let again = run
        .write(
            "followup",
            submission(RANDOM, 2, 1, 1, move |_| first_replaced),
            Expect {
                replaced: &|n| n == first_replaced,
                inserted: &|_| false,
                revision: 2,
            },
        )
        .await;
    assert_eq!(again.removed.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "scale workload; see the module documentation"]
async fn scratch_limit_at_scale() {
    let rows = env_usize("SCALE_ROWS", 20_000);
    let batch = env_usize("SCALE_BATCH", 512);
    let parquet = env_string("SCALE_PARQUET", "tuned");
    let universe = FIRST_NEW + rows + 1;
    let extra = universe - 1;
    let params = format!("rows={rows} batch={batch} parquet={parquet}");
    let big = move || {
        submission(WIDE, 1, rows + 1, batch, |row| {
            if row == 0 { A } else { FIRST_NEW + row - 1 }
        })
    };
    // Measure the unlimited write.
    let mut measured = Harness::new(
        "scratch_limit_at_scale",
        format!("{params} role=measure"),
        WIDE,
        universe,
        table_properties(&parquet, None),
        None,
    )
    .await;
    seed_a_and_c(&mut measured).await;
    finish_seeding(&measured.fixture, &parquet).await;
    let unlimited = measured
        .write(
            "unlimited",
            big(),
            Expect {
                replaced: &|n| n == A,
                inserted: &|n| (FIRST_NEW..extra).contains(&n),
                revision: 1,
            },
        )
        .await;
    let peak = unlimited.peak_scratch.total;
    assert_eq!(
        (unlimited.result.inserted, unlimited.result.replaced),
        (rows as u64, 1)
    );
    assert!(peak > 0, "the sampler saw scratch bytes");
    drop(measured);

    // A limit just below that peak must stop the same write before publication.
    let configured = peak - peak / 20;
    let mut limited = Harness::new(
        "scratch_limit_at_scale",
        format!("{params} role=limited"),
        WIDE,
        universe,
        table_properties(&parquet, None),
        Some(WriterLimits::default().with_max_scratch_bytes(configured)),
    )
    .await;
    seed_a_and_c(&mut limited).await;
    finish_seeding(&limited.fixture, &parquet).await;
    let table = limited.fixture.table().await;
    let current = table.metadata().current_snapshot_id();
    let files = live_files(&table, current).await;
    let started = Instant::now();
    let error = limited
        .writer
        .write(big(), WriteMode::Upsert)
        .await
        .expect_err("the limit must apply");
    let (observed, reported) = match &error {
        Error::LimitExceeded {
            limit: Limit::ScratchBytes,
            configured: reported,
            observed,
        } => (*observed, *reported),
        other => panic!("expected a scratch limit error, got {other:?}"),
    };
    assert_eq!(reported, configured);
    assert!(observed > configured);
    println!(
        "scale_case=scratch_limit_at_scale step=limited {params} peak_unlimited_bytes={peak} \
         configured_bytes={configured} observed_bytes={observed} elapsed_ms={}",
        started.elapsed().as_millis()
    );
    let table = limited.fixture.table().await;
    assert_eq!(
        table.metadata().current_snapshot_id(),
        current,
        "no new snapshot"
    );
    assert_eq!(table.metadata().snapshots().len(), 2);
    assert_eq!(
        live_files(&table, current).await,
        files,
        "live files are unchanged"
    );
    assert_eq!(
        entries_in(limited.scratch_root()),
        0,
        "scratch root is empty"
    );

    // The owner is ready: a small write that fits under the same limit succeeds.
    limited
        .write(
            "small_after_limit",
            submission(WIDE, 0, 1, 1, move |_| extra),
            Expect {
                replaced: &|_| false,
                inserted: &|n| n == extra,
                revision: 0,
            },
        )
        .await;

    // Without the limit, the same large submission succeeds. No write is in
    // flight, so replacing the owner is safe.
    limited.writer = limited.fixture.writer().await;
    let retried = limited
        .write(
            "retry_unlimited",
            big(),
            Expect {
                replaced: &|n| n == A,
                inserted: &|n| (FIRST_NEW..extra).contains(&n),
                revision: 1,
            },
        )
        .await;
    assert_eq!(
        (retried.result.inserted, retried.result.replaced),
        (rows as u64, 1)
    );
}

/// The rolling writer starts a file before a batch only when the current file
/// has passed the target, so seeding on an empty table lays files out by input
/// batch. One input batch always makes one file.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "scale workload; see the module documentation"]
async fn file_layout_follows_input_batches() {
    // (rows, batch, target file size, expected files, expected rows per file)
    let cases: [(usize, usize, &str, usize, usize); 5] = [
        (1024, 128, "1", 8, 128),
        (1024, 1024, "1", 1, 1024),
        (1024, 512, "1", 2, 512),
        (64, 1, "1", 64, 1),
        (1024, 128, "536870912", 1, 1024),
    ];
    for (rows, batch, target, files, per_file) in cases {
        let mut run = Harness::new(
            "file_layout",
            format!("rows={rows} batch={batch} target={target}"),
            RANDOM,
            rows,
            table_properties("tuned", Some(target)),
            None,
        )
        .await;
        let seeded = run
            .write(
                "seed",
                submission(RANDOM, 0, rows, batch, |row| row),
                Expect {
                    replaced: &|_| false,
                    inserted: &|_| true,
                    revision: 0,
                },
            )
            .await;
        assert_eq!(
            seeded.staged.len(),
            files,
            "{rows} rows, batch {batch}, target {target}"
        );
        if let Some(view) = &run.view {
            assert_eq!(view.rows_per_file(), vec![per_file as u64; files]);
        }
    }
}
