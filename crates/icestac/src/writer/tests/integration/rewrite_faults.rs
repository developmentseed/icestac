//! Cancellation and faults while staging a rewrite of a populated base.
//!
//! The base has `a` and `b` in one file and `c` in another. Every attempt
//! writes `a` (a replacement) and `d` (an insert), so the survivor `b` is the
//! first Parquet write (index 0) and the replay batch is the second (index 1).

use super::*;

fn paths(root: &Path) -> Vec<PathBuf> {
    let mut entries: Vec<_> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    entries
}

const POST: [(&str, &str); 2] = [("a", "attempt-a.tif"), ("d", "attempt-d.tif")];

#[derive(Clone, Copy, Debug)]
enum Stage {
    KeyScan,
    AfterSurvivorWrite,
    AfterReplayWrite,
}

async fn cancelled_at(stage: Stage) {
    let fixture = Fixture::new().await;
    let seed = Populated::new(&fixture, false).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (reached, release) = match stage {
        Stage::KeyScan => seed.hooks.pause_key_scan(),
        Stage::AfterSurvivorWrite => seed.hooks.pause_after_write(0),
        Stage::AfterReplayWrite => seed.hooks.pause_after_write(1),
    };
    let (close_gate, closing, release_close) = Gate::new();
    *writer.config.events.before_close.lock().unwrap() = Some(close_gate);
    let mut cancelled = Box::pin(writer.write(
        reader(std::iter::once(Ok(payload(&POST)))),
        WriteMode::Upsert,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, reached).await.unwrap().unwrap();

    // The attempt is blocked inside staging, holding scratch and any output.
    let offered = seed.hooks.built();
    let staged = seed.staged();
    match stage {
        Stage::KeyScan => assert!(offered.is_empty() && staged.is_empty()),
        Stage::AfterSurvivorWrite | Stage::AfterReplayWrite => {
            assert_eq!(
                staged,
                offered.iter().map(PathBuf::from).collect::<Vec<_>>()
            );
            assert_eq!(staged.len(), 1);
        }
    }
    let [spool]: [PathBuf; 1] = paths(fixture.scratch.path()).try_into().unwrap();
    assert!(fs::read_dir(&spool).unwrap().next().is_some());
    let mut follower_reader = reader(std::iter::once(Ok(payload(&[("a", "follower-a.tif")]))));
    let prior = spool.clone();
    let prior_staged = staged.clone();
    follower_reader.on_schema = Box::new(move || {
        assert_closed_scratch(&prior);
        assert!(prior_staged.iter().all(|path| !path.exists()));
    });
    let mut follower = Box::pin(writer.write(follower_reader, WriteMode::Upsert));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    drop(cancelled);
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    release.send(()).unwrap();

    // Cleanup has removed the attempt's staged files, but the owner still
    // holds the scratch directory and has not admitted the follower.
    timeout(WATCHDOG, closing).await.unwrap().unwrap();
    seed.assert_warehouse(&[]);
    assert!(staged.iter().all(|path| !path.exists()));
    assert!(spool.exists());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    assert_eq!(recorded.calls(), (vec![fixture.ident.clone()], vec![]));
    seed.assert_unpublished(&fixture, &recorded).await;
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    release_close.send(()).unwrap();

    let result = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    let current = reload(&fixture).await;
    seed.assert_follower(&current, &result);
    seed.assert_follower_values(&current, &result).await;
    assert_eq!(
        recorded.calls(),
        (vec![fixture.ident.clone(); 3], vec![fixture.ident.clone()])
    );
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn cancel_during_live_key_scan_leaves_no_output() {
    cancelled_at(Stage::KeyScan).await;
}

#[tokio::test]
async fn cancel_after_survivor_write_removes_the_staged_path() {
    cancelled_at(Stage::AfterSurvivorWrite).await;
}

#[tokio::test]
async fn cancel_after_replay_write_removes_the_staged_path() {
    cancelled_at(Stage::AfterReplayWrite).await;
}

#[tokio::test]
async fn panic_during_rollover_preserves_staged_files_and_blocks_followers() {
    let fixture = Fixture::new().await;
    let seed = Populated::new(&fixture, true).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (reached, release) = seed.hooks.pause_after_write(1);
    let mut write = Box::pin(writer.write(
        reader(std::iter::once(Ok(payload(&POST)))),
        WriteMode::Upsert,
    ));
    assert!(futures::poll!(&mut write).is_pending());
    timeout(WATCHDOG, reached).await.unwrap().unwrap();
    let built = seed.hooks.built();
    assert_eq!(built.len(), 2);
    assert_eq!(seed.hooks.closes(), 1);
    assert!(!fs::read(&built[0]).unwrap().is_empty());
    let at_panic = tree(seed.location());
    let mut follower = Box::pin(writer.write(untouched_reader(), WriteMode::Upsert));
    assert!(futures::poll!(&mut follower).is_pending());
    drop(release);
    assert!(matches!(
        timeout(WATCHDOG, write).await.unwrap(),
        Err(Error::AttemptWorkerLost(_))
    ));
    assert!(matches!(
        timeout(WATCHDOG, follower).await.unwrap(),
        Err(Error::AttemptBlocked(_))
    ));
    assert_eq!(recorded.calls(), (vec![fixture.ident.clone()], vec![]));
    seed.assert_unpublished(&fixture, &recorded).await;
    assert_eq!(tree(seed.location()), at_panic);
    assert_directory_entries(fixture.scratch.path(), &[]);
}

struct Failed {
    fixture: Fixture,
    seed: Populated,
    recorded: Arc<RecordingCatalog>,
    writer: ItemWriter,
    error: Error,
}

async fn failed_write(tiny_files: bool, arm: impl FnOnce(&faults::Hooks)) -> Failed {
    let fixture = Fixture::new().await;
    let seed = Populated::new(&fixture, tiny_files).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    arm(&seed.hooks);
    let error = timeout(
        WATCHDOG,
        writer.write(
            reader(std::iter::once(Ok(payload(&POST)))),
            WriteMode::Upsert,
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    Failed {
        fixture,
        seed,
        recorded,
        writer,
        error,
    }
}

impl Failed {
    /// A definite pre-publication failure: no update, exact warehouse bytes
    /// (plus any file the fixture planted), no scratch, and a ready owner.
    async fn assert_clean(&self, planted: &[(&str, &[u8])]) {
        self.seed.assert_warehouse(planted);
        assert_eq!(
            self.recorded.calls(),
            (vec![self.fixture.ident.clone()], vec![])
        );
        self.seed
            .assert_unpublished(&self.fixture, &self.recorded)
            .await;
        assert_directory_entries(self.fixture.scratch.path(), &[]);
        assert!(matches!(
            *self.writer.owner.try_lock().unwrap(),
            OwnerState::Ready
        ));
    }

    async fn assert_follower(&self) {
        let result = upsert(&self.writer, &[("a", "follower-a.tif")]).await;
        let current = reload(&self.fixture).await;
        self.seed.assert_follower(&current, &result);
        self.seed.assert_follower_values(&current, &result).await;
        assert_directory_entries(self.fixture.scratch.path(), &[]);
    }

    fn rewrite_error(&self, operation: &str) -> &iceberg::Error {
        let Error::RewriteIceberg {
            operation: actual,
            source,
        } = &self.error
        else {
            panic!("unexpected error: {:?}", self.error)
        };
        assert_eq!(*actual, operation);
        source
    }
}

fn injected(message: &'static str) -> iceberg::Error {
    iceberg::Error::new(ErrorKind::Unexpected, message).with_source(io::Error::new(
        io::ErrorKind::StorageFull,
        "fixture device is full",
    ))
}

fn assert_injected(source: &iceberg::Error, message: &str) {
    assert_eq!(source.message(), message);
    let cause = std::error::Error::source(source).unwrap();
    assert_eq!(
        cause.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::StorageFull
    );
}

#[tokio::test]
async fn write_failure_while_rewriting_survivors() {
    let run = failed_write(false, |hooks| {
        hooks.fail_write(0, injected("fixture survivor write failed"));
    })
    .await;
    assert_injected(
        run.rewrite_error("write survivor batch"),
        "fixture survivor write failed",
    );
    // The path was offered to the builder before the first write failed.
    assert_eq!(run.seed.hooks.built().len(), 1);
    run.assert_clean(&[]).await;
    run.assert_follower().await;
}

#[tokio::test]
async fn write_failure_while_replaying() {
    let run = failed_write(false, |hooks| {
        hooks.fail_write(1, injected("fixture replay write failed"));
    })
    .await;
    assert_injected(
        run.rewrite_error("write replay batch"),
        "fixture replay write failed",
    );
    assert_eq!(run.seed.hooks.built().len(), 1);
    // The survivor write already reached the staged file's buffer.
    assert_eq!(run.seed.hooks.closes(), 1);
    run.assert_clean(&[]).await;
    run.assert_follower().await;
}

#[tokio::test]
async fn write_failure_in_a_rolled_second_file_removes_both_files() {
    let run = failed_write(true, |hooks| {
        hooks.fail_write(1, injected("fixture rolled write failed"));
    })
    .await;
    assert_injected(
        run.rewrite_error("write replay batch"),
        "fixture rolled write failed",
    );
    // The replay batch rolled over: the first file was closed, the second failed.
    assert_eq!(run.seed.hooks.built().len(), 2);
    run.assert_clean(&[]).await;
    run.assert_follower().await;
}

#[tokio::test]
async fn close_failure_still_removes_the_tracked_file() {
    let run = failed_write(false, |hooks| {
        hooks.fail_close(0, injected("fixture close failed"));
    })
    .await;
    assert_injected(
        run.rewrite_error("close rolling data writer"),
        "fixture close failed",
    );
    assert_eq!(run.seed.hooks.built().len(), 1);
    run.assert_clean(&[]).await;
    run.assert_follower().await;
}

#[tokio::test]
async fn close_failure_after_rollover_removes_every_tracked_file() {
    // Closing the first file at rollover succeeds; the final close fails.
    // Native close then returns no descriptor for either file.
    let run = failed_write(true, |hooks| {
        hooks.fail_close(1, injected("fixture final close failed"));
    })
    .await;
    assert_injected(
        run.rewrite_error("close rolling data writer"),
        "fixture final close failed",
    );
    assert_eq!(run.seed.hooks.built().len(), 2);
    assert_eq!(run.seed.hooks.closes(), 2);
    run.assert_clean(&[]).await;
    run.assert_follower().await;
}

#[tokio::test]
async fn close_failure_during_rollover_removes_the_first_file() {
    let run = failed_write(true, |hooks| {
        hooks.fail_close(0, injected("fixture rollover close failed"));
    })
    .await;
    assert_injected(
        run.rewrite_error("write replay batch"),
        "fixture rollover close failed",
    );
    // The second file was never offered to the builder.
    assert_eq!(run.seed.hooks.built().len(), 1);
    run.assert_clean(&[]).await;
    run.assert_follower().await;
}

#[tokio::test]
async fn write_failure_wins_over_a_secondary_close_failure() {
    let run = failed_write(false, |hooks| {
        hooks.fail_write(1, injected("fixture replay write failed"));
        hooks.fail_close(0, injected("fixture close failed"));
    })
    .await;
    assert_injected(
        run.rewrite_error("write replay batch"),
        "fixture replay write failed",
    );
    assert_eq!(run.seed.hooks.closes(), 1);
    assert_eq!(run.seed.hooks.built().len(), 1);
    run.assert_clean(&[]).await;
    run.assert_follower().await;
}

async fn collision_at(tiny_files: bool, index: usize, operation: &str) {
    let existing = b"someone else's bytes";
    let run = failed_write(tiny_files, |hooks| hooks.collide_build(index, existing)).await;
    let source = run.rewrite_error(operation);
    assert_eq!(source.kind(), ErrorKind::DataInvalid);
    assert_eq!(source.message(), "Item rewrite output already exists");
    let built = run.seed.hooks.built();
    assert_eq!(built.len(), index + 1);
    let colliding = &built[index];
    assert!(source.to_string().contains(colliding.as_str()));
    // Only the planted file remains: the earlier tracked file was removed,
    // and the existing path was never claimed or deleted.
    run.assert_clean(&[(colliding, existing)]).await;
    run.assert_follower().await;
}

#[tokio::test]
async fn output_collision_on_the_first_file_keeps_the_existing_bytes() {
    collision_at(false, 0, "write survivor batch").await;
}

#[tokio::test]
async fn output_collision_after_rollover_keeps_the_existing_bytes() {
    collision_at(true, 1, "write replay batch").await;
}
