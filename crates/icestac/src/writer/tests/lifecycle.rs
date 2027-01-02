//! Spool-phase and worker-loss lifecycle through `write`.
//!
//! Every case runs against a populated table and inspects real scratch files,
//! warehouse bytes and catalog state at a gate where the attempt thread is
//! parked. Channels order the steps. Timeouts are watchdogs only.

use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::Write as _;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::TryStreamExt;
use futures::future::BoxFuture;
use iceberg::arrow::ArrowReaderOptions;
use iceberg::metadata_columns::RESERVED_COL_NAME_FILE;
use rusqlite::{Connection, OpenFlags};

use super::*;
use crate::writer::guard::tests::RecordingCatalog;

const SPOOL: &str = "rows.arrow";
const INDEX: &str = "ids.sqlite";
const JOURNAL: &str = "ids.sqlite-journal";

/// A table with `a` and `b` in one data file and `c` in another, plus the
/// exact bytes of everything the seeding writes wrote.
struct Seeded {
    fixture: Fixture,
    base: Table,
    root: PathBuf,
    seed: BTreeMap<PathBuf, Vec<u8>>,
    keep: PathBuf,
}

impl Seeded {
    async fn new() -> Self {
        let fixture = Fixture::new().await;
        fixture.create(fixture.creation()).await;
        let keep = fixture.scratch.path().join("keep");
        fs::write(&keep, "unrelated").unwrap();
        let seeder = fixture.writer();
        for items in [&[("a", "a.tif"), ("b", "b.tif")][..], &[("c", "c.tif")][..]] {
            let input = reader(std::iter::once(Ok(payload(items))));
            timeout(WATCHDOG, seeder.write(input, WriteMode::Upsert))
                .await
                .unwrap()
                .unwrap();
        }
        let base = reload(&fixture).await;
        assert_eq!(base.metadata().snapshots().len(), 2);
        let root = PathBuf::from(base.metadata().location());
        let seed = files_under(&root);
        Self {
            fixture,
            base,
            root,
            seed,
            keep,
        }
    }

    fn scratch_root(&self) -> &Path {
        self.fixture.scratch.path()
    }

    fn base_snapshot(&self) -> i64 {
        self.base.metadata().current_snapshot_id().unwrap()
    }

    /// The one live attempt directory beside the unrelated sentinel.
    fn attempt_dir(&self) -> PathBuf {
        let dirs: Vec<_> = fs::read_dir(self.scratch_root())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.is_dir())
            .collect();
        let [dir]: [PathBuf; 1] = dirs.try_into().unwrap();
        dir
    }

    fn assert_only_sentinel(&self) {
        assert_directory_entries(self.scratch_root(), std::slice::from_ref(&self.keep));
        assert_eq!(fs::read(&self.keep).unwrap(), b"unrelated");
    }

    /// The attempt that never published left the catalog and warehouse as seeded.
    async fn assert_unpublished(&self) {
        assert_eq!(reload(&self.fixture).await.metadata(), self.base.metadata());
        assert_eq!(files_under(&self.root), self.seed);
    }

    /// Replaces `a`. Its admission runs only after `prior` is closed and the
    /// warehouse equals the seed, which is how it proves cleanup ordering.
    fn follower(&self, prior: PathBuf) -> impl RecordBatchReader + Send + use<> {
        let (root, seed) = (self.root.clone(), self.seed.clone());
        let mut input = reader(std::iter::once(Ok(payload(&[("a", "follower.tif")]))));
        input.on_schema = Box::new(move || {
            assert_scratch_closed(&prior);
            assert_eq!(
                files_under(&root),
                seed,
                "follower admitted before cleanup finished"
            );
        });
        input
    }

    /// The follower is the only publication after the seed.
    async fn assert_follower_committed(&self, result: WriteResult) {
        let table = reload(&self.fixture).await;
        let current = table.metadata().current_snapshot().unwrap();
        assert_eq!(current.snapshot_id(), result.snapshot_id);
        assert_eq!(current.parent_snapshot_id(), Some(self.base_snapshot()));
        assert_eq!(table.metadata().snapshots().len(), 3);
        assert_eq!((result.inserted, result.replaced), (0, 1));
        let now = scan(&table, result.snapshot_id).await;
        let before = scan(&table, self.base_snapshot()).await;
        assert_eq!(
            hrefs(&now),
            hrefs_of(&[("a", "follower.tif"), ("b", "b.tif"), ("c", "c.tif")])
        );
        assert_eq!(
            hrefs(&before),
            hrefs_of(&[("a", "a.tif"), ("b", "b.tif"), ("c", "c.tif")])
        );
        assert_eq!(now["c"].1, before["c"].1, "untouched file was rewritten");
        for (path, bytes) in &self.seed {
            assert_eq!(&fs::read(path).unwrap(), bytes, "{}", path.display());
        }
        // Nothing the cancelled or failed attempt wrote is left behind.
        let live: BTreeSet<_> = now.values().map(|(_, path)| path.clone()).collect();
        let seeded: BTreeSet<_> = self
            .seed
            .keys()
            .filter(|path| path.starts_with(self.root.join("data")))
            .cloned()
            .collect();
        let on_disk: BTreeSet<_> = files_under(&self.root.join("data")).into_keys().collect();
        assert_eq!(on_disk, live.union(&seeded).cloned().collect());
        self.assert_only_sentinel();
    }
}

async fn reload(fixture: &Fixture) -> Table {
    fixture.catalog.load_table(&fixture.ident).await.unwrap()
}

/// Item ID to (asset href, data file) at one snapshot.
async fn scan(table: &Table, snapshot: i64) -> BTreeMap<String, (String, PathBuf)> {
    let scan = table
        .scan()
        .snapshot_id(snapshot)
        .select(["id", "assets", RESERVED_COL_NAME_FILE])
        .build()
        .unwrap();
    let mut stream = scan
        .to_arrow(
            ArrowReaderOptions::builder()
                .with_batch_size(2)
                .with_data_file_concurrency_limit(1)
                .build(),
        )
        .await
        .unwrap();
    let mut rows = BTreeMap::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let files = batch
            .column_by_name(RESERVED_COL_NAME_FILE)
            .unwrap()
            .as_run::<Int32Type>();
        let names = files.values().as_string::<i32>();
        let assets = batch.column_by_name("assets").unwrap().as_struct();
        let hrefs = assets.column_by_name("href").unwrap().as_string::<i32>();
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        for row in 0..batch.num_rows() {
            let file = PathBuf::from(names.value(files.get_physical_index(row)));
            let value = (hrefs.value(row).to_owned(), file);
            assert!(rows.insert(ids.value(row).to_owned(), value).is_none());
        }
    }
    rows
}

fn hrefs(rows: &BTreeMap<String, (String, PathBuf)>) -> BTreeMap<String, String> {
    rows.iter()
        .map(|(id, (href, _))| (id.clone(), href.clone()))
        .collect()
}

fn hrefs_of(items: &[(&str, &str)]) -> BTreeMap<String, String> {
    items
        .iter()
        .map(|(id, href)| ((*id).into(), (*href).into()))
        .collect()
}

/// Arm a hook that runs on the attempt thread after scratch setup.
fn arm(writer: &ItemWriter, hook: impl FnOnce(&mut Scratch) + Send + 'static) {
    *writer.config.events.scratch.lock().unwrap() = Some(Box::new(hook));
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// IDs durably indexed by the attempt, read by an independent connection.
fn indexed_ids(dir: &Path) -> Vec<String> {
    let db =
        Connection::open_with_flags(dir.join(INDEX), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.prepare("SELECT id FROM ids ORDER BY input_row")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn never_pulled<const N: usize>(
    batches: [Batch; N],
) -> impl Iterator<Item = Batch> + Send + 'static + use<N> {
    batches.into_iter().chain(std::iter::from_fn(|| {
        panic!("pulled again after cancellation or fault")
    }))
}

#[tokio::test]
async fn caller_drop_inside_an_ipc_write_keeps_scratch_until_the_write_returns() {
    let seeded = Seeded::new().await;
    let recorded = Arc::new(RecordingCatalog::new(seeded.fixture.catalog.clone()));
    let writer = seeded.fixture.writer_with(recorded.clone());
    let (gate, writing, release) = Gate::new();
    arm(&writer, move |scratch| {
        let mut gate = Some(gate);
        scratch.spool_mut().after_write = Some(Box::new(move |file| {
            // Real bytes are on disk before the attempt parks inside the call.
            if let Some(gate) = gate.take() {
                file.flush()?;
                gate.wait();
            }
            Ok(())
        }));
    });
    let input = never_pulled([Ok(payload(&[
        ("a", "cancelled.tif"),
        ("d", "cancelled.tif"),
    ]))]);
    let mut active = Box::pin(writer.write(reader(input), WriteMode::Upsert));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, writing).await.unwrap().unwrap();

    // The first batch's SQLite transaction is open (journal present) and the
    // spool holds real bytes beyond its header, but nothing was staged.
    let dir = seeded.attempt_dir();
    assert_eq!(names(&dir), [INDEX, JOURNAL, SPOOL]);
    let held = files_under(&dir);
    assert!(held[&dir.join(SPOOL)].len() > 4);
    assert!(!held[&dir.join(JOURNAL)].is_empty());
    seeded.assert_unpublished().await;

    let mut follower = Box::pin(writer.write(seeded.follower(dir.clone()), WriteMode::Upsert));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    drop(active);
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    assert_eq!(files_under(&dir), held);
    assert!(writer.owner.try_lock().is_err());
    seeded.assert_unpublished().await;

    release.send(()).unwrap();
    let result = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    seeded.assert_follower_committed(result).await;
    // Only the follower reached the catalog's commit path.
    assert_eq!(recorded.calls().1.len(), 1);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn full_ipc_sink_reports_the_os_error_and_cleans_before_the_follower() {
    let seeded = Seeded::new().await;
    let recorded = Arc::new(RecordingCatalog::new(seeded.fixture.catalog.clone()));
    let writer = seeded.fixture.writer_with(recorded.clone());
    let (close_gate, closing, release_close) = Gate::new();
    *writer.config.events.before_close.lock().unwrap() = Some(close_gate);
    arm(&writer, |scratch| {
        // After the first bytes land, route the next write to a real full device.
        scratch.spool_mut().after_write = Some(Box::new(|file| {
            *file = OpenOptions::new().write(true).open("/dev/full")?;
            Ok(())
        }));
    });
    let input = never_pulled([Ok(payload(&[("a", "full.tif"), ("d", "full.tif")]))]);
    let mut active = Box::pin(writer.write(reader(input), WriteMode::Upsert));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, closing).await.unwrap().unwrap();

    // The failed batch left a partial spool but its index rows rolled back.
    let dir = seeded.attempt_dir();
    assert_eq!(names(&dir), [INDEX, SPOOL]);
    assert!(indexed_ids(&dir).is_empty());
    assert!(!files_under(&dir)[&dir.join(SPOOL)].is_empty());
    seeded.assert_unpublished().await;
    let mut follower = Box::pin(writer.write(seeded.follower(dir.clone()), WriteMode::Upsert));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    assert!(dir.exists());

    release_close.send(()).unwrap();
    let error = timeout(WATCHDOG, active).await.unwrap().unwrap_err();
    assert!(
        matches!(&error, Error::ScratchIpc { operation: "write IPC batch", path, source: ArrowError::IoError(_, source) }
            if path.starts_with(&dir) && source.kind() == io::ErrorKind::StorageFull),
        "{error:?}"
    );
    let result = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    seeded.assert_follower_committed(result).await;
    assert_eq!(recorded.calls().1.len(), 1);
}

#[tokio::test]
async fn sqlite_page_cap_fails_after_a_partial_spool_and_releases_the_owner() {
    let seeded = Seeded::new().await;
    let recorded = Arc::new(RecordingCatalog::new(seeded.fixture.catalog.clone()));
    let writer = seeded.fixture.writer_with(recorded.clone());
    let (close_gate, closing, release_close) = Gate::new();
    *writer.config.events.before_close.lock().unwrap() = Some(close_gate);
    arm(&writer, |scratch| {
        // Leave room for a small first batch, not a 128 KiB key.
        let pages: i64 = scratch
            .index()
            .pragma_query_value(None, "page_count", |row| row.get(0))
            .unwrap();
        scratch
            .index()
            .pragma_update(None, "max_page_count", pages + 16)
            .unwrap();
    });
    let pulls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&pulls);
    let huge = "x".repeat(128 * 1024);
    let input = never_pulled([
        Ok(payload(&[("first", "first.tif")])),
        Ok(payload(&[("second", "second.tif"), (&huge, "huge.tif")])),
    ]);
    let input = input.inspect(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    let mut active = Box::pin(writer.write(reader(input), WriteMode::Upsert));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, closing).await.unwrap().unwrap();

    // The first batch is durable in both spool and index. The second left
    // neither a partial index row nor a duplicate diagnosis.
    let dir = seeded.attempt_dir();
    assert_eq!(indexed_ids(&dir), ["first"]);
    assert!(!files_under(&dir)[&dir.join(SPOOL)].is_empty());
    assert_eq!(pulls.load(Ordering::SeqCst), 2);
    seeded.assert_unpublished().await;
    let mut follower = Box::pin(writer.write(seeded.follower(dir.clone()), WriteMode::Upsert));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    assert!(dir.exists());

    release_close.send(()).unwrap();
    let error = timeout(WATCHDOG, active).await.unwrap().unwrap_err();
    let Error::ScratchIndex { path, source, .. } = &error else {
        panic!("expected a scratch index error, got {error:?}");
    };
    assert_eq!(path, &dir.join(INDEX));
    assert!(matches!(
        source.downcast_ref::<rusqlite::Error>(),
        Some(rusqlite::Error::SqliteFailure(failure, _))
            if failure.extended_code == rusqlite::ffi::SQLITE_FULL
    ));
    let result = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    seeded.assert_follower_committed(result).await;
    assert_eq!(pulls.load(Ordering::SeqCst), 2);
    assert_eq!(recorded.calls().1.len(), 1);
}

#[tokio::test]
async fn worker_panic_before_or_during_commit_keeps_staged_data_and_blocks_followers() {
    for (during_commit, drop_waiter) in [(false, false), (false, true), (true, false), (true, true)]
    {
        let seeded = Seeded::new().await;
        let recorded = Arc::new(RecordingCatalog::new(seeded.fixture.catalog.clone()));
        let writer = seeded.fixture.writer_with(recorded.clone());
        // Dropping the release side panics the parked attempt thread: in the
        // pre-commit event after staging, or inside the forwarded update.
        let (reached, lose_worker): (BoxFuture<'static, ()>, Box<dyn FnOnce()>) = if during_commit {
            let (entered, release) = recorded.pause_next_update();
            (
                Box::pin(async move { entered.await.unwrap() }),
                Box::new(move || drop(release)),
            )
        } else {
            let (gate, entered, release) = Gate::new();
            *writer.config.events.before_commit.lock().unwrap() = Some(gate);
            (
                Box::pin(async move {
                    entered.await.unwrap();
                }),
                Box::new(move || drop(release)),
            )
        };
        let input = reader(std::iter::once(Ok(payload(&[
            ("a", "lost.tif"),
            ("d", "lost.tif"),
        ]))));
        let mut active = Box::pin(writer.write(input, WriteMode::Upsert));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(active.as_mut().poll(&mut cx).is_pending());
        timeout(WATCHDOG, reached).await.unwrap();

        let dir = seeded.attempt_dir();
        let at_gate = files_under(&seeded.root);
        let staged: Vec<_> = at_gate
            .keys()
            .filter(|path| !seeded.seed.contains_key(*path))
            .collect();
        assert!(
            staged
                .iter()
                .any(|path| path.extension().unwrap() == "parquet")
        );
        let mut follower = Box::pin(writer.write(untouched_reader(), WriteMode::Upsert));
        assert!(follower.as_mut().poll(&mut cx).is_pending());
        if drop_waiter {
            drop(active);
            assert!(follower.as_mut().poll(&mut cx).is_pending());
            lose_worker();
        } else {
            lose_worker();
            let error = timeout(WATCHDOG, active).await.unwrap().unwrap_err();
            assert!(matches!(error, Error::AttemptWorkerLost(_)), "{error:?}");
        }
        assert!(
            matches!(timeout(WATCHDOG, follower).await.unwrap(), Err(Error::AttemptBlocked(table)) if table == seeded.fixture.ident)
        );
        assert!(matches!(
            writer.write(untouched_reader(), WriteMode::Upsert).await,
            Err(Error::AttemptBlocked(_))
        ));
        assert!(matches!(
            *writer.owner.try_lock().unwrap(),
            OwnerState::Blocked
        ));
        // Neither follower reached the catalog. The update was forwarded (and
        // never applied) only in the commit case.
        assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
        let (loads, updates) = recorded.calls();
        assert_eq!(
            (loads.len(), updates.len()),
            if during_commit { (2, 1) } else { (1, 0) }
        );
        // Unwinding closed scratch but never touched published or staged data.
        assert_scratch_closed(&dir);
        seeded.assert_only_sentinel();
        assert_eq!(files_under(&seeded.root), at_gate);
        let current = reload(&seeded.fixture).await;
        assert_eq!(current.metadata(), seeded.base.metadata());
        let rows = scan(&current, seeded.base_snapshot()).await;
        assert_eq!(
            hrefs(&rows),
            hrefs_of(&[("a", "a.tif"), ("b", "b.tif"), ("c", "c.tif")])
        );
    }
}
