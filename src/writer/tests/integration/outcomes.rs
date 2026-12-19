use std::task::Poll;

use super::*;
use crate::writer::guard::tests::{RecordingCatalog, UpdateFault};

fn paths(root: &Path) -> Vec<PathBuf> {
    let mut entries = match fs::read_dir(root) {
        Ok(dir) => dir.map(|entry| entry.unwrap().path()).collect::<Vec<_>>(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("cannot list {}: {error}", root.display()),
    };
    entries.sort();
    entries
}

fn data_paths(table: &Table) -> Vec<PathBuf> {
    paths(&Path::new(table.metadata().location()).join("data"))
}

#[tokio::test]
async fn conflict_at_refresh_never_replays_and_deletes_only_known_unpublished_data() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let seed_owner = fixture.writer();
    let seed = post(&seed_owner, &[("a", "initial.tif")]).await;
    let table = reload(&fixture).await;
    let base_paths = data_paths(&table);
    let bytes = fs::read(&base_paths[0]).unwrap();
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (gate, staged, release) = Gate::new();
    *writer.config.events.before_commit.lock().unwrap() = Some(gate);
    let mut stale =
        Box::pin(writer.attempt(reader(std::iter::once(Ok(payload(&[("a", "stale.tif")]))))));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(stale.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, staged).await.unwrap().unwrap();
    let staged_paths: Vec<_> = data_paths(&table)
        .into_iter()
        .filter(|path| !base_paths.contains(path))
        .collect();
    assert_eq!(staged_paths.len(), 1);
    let winner = post(&seed_owner, &[("a", "winner.tif")]).await;
    let current = reload(&fixture).await;
    let metadata_dir = Path::new(current.metadata_location().unwrap())
        .parent()
        .unwrap();
    let winner_metadata_paths = paths(metadata_dir);
    let winner_data: Vec<_> = data_paths(&current)
        .into_iter()
        .filter(|path| !staged_paths.contains(path))
        .collect();
    assert_eq!(winner_data.len(), 2);
    release.send(()).unwrap();

    let error = timeout(WATCHDOG, stale).await.unwrap().unwrap_err();
    assert!(matches!(error, Error::CommitConflict { table, .. } if table == fixture.ident));
    assert_eq!(recorded.calls(), (vec![fixture.ident.clone(); 2], vec![]));
    let unchanged = reload(&fixture).await;
    assert_eq!(unchanged.metadata(), current.metadata());
    assert_eq!(paths(metadata_dir), winner_metadata_paths);
    assert_eq!(data_paths(&unchanged), winner_data);
    assert_eq!(fs::read(&base_paths[0]).unwrap(), bytes);
    let rows = scan_snapshot(&unchanged, winner.snapshot_id).await;
    assert_values(&unchanged, &rows, &[("a", "winner.tif")]);
    assert_directory_entries(fixture.scratch.path(), &[]);

    let next = post(&writer, &[("b", "new.tif")]).await;
    let table = reload(&fixture).await;
    assert_commit(&table, &next, Some(winner.snapshot_id), (1, 0));
    assert!(table.metadata().snapshot_by_id(seed.snapshot_id).is_some());
}

#[tokio::test]
async fn cancellation_at_final_checkpoint_cleans_staged_paths_before_follower_admission() {
    let fixture = Fixture::new().await;
    let table = fixture.create(fixture.creation()).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (gate, staged, release) = Gate::new();
    *writer.config.events.before_commit.lock().unwrap() = Some(gate);
    let (close_gate, closing, release_close) = Gate::new();
    *writer.config.events.before_close.lock().unwrap() = Some(close_gate);
    let mut cancelled =
        Box::pin(writer.attempt(reader(std::iter::once(Ok(batch(&["cancelled"]))))));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(cancelled.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, staged).await.unwrap().unwrap();
    let files = data_paths(&table);
    assert_eq!(files.len(), 1);
    let [spool]: [PathBuf; 1] = paths(fixture.scratch.path()).try_into().unwrap();
    let mut reader = reader(std::iter::once(Ok(batch(&["follower"]))));
    reader.on_schema = Box::new(move || {
        assert!(files.iter().all(|file| !file.exists()));
        assert!(!spool.exists());
    });
    let mut follower = Box::pin(writer.attempt(reader));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    drop(cancelled);
    release.send(()).unwrap();
    timeout(WATCHDOG, closing).await.unwrap().unwrap();
    assert!(data_paths(&table).is_empty());
    assert_eq!(paths(fixture.scratch.path()).len(), 1);
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert_eq!(recorded.calls(), (vec![fixture.ident.clone()], vec![]));
    assert!(
        reload(&fixture)
            .await
            .metadata()
            .current_snapshot_id()
            .is_none()
    );
    release_close.send(()).unwrap();

    let commit = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    let committed = reload(&fixture).await;
    assert_commit(&committed, &commit, None, (1, 0));
    assert_values(
        &committed,
        &scan_snapshot(&committed, commit.snapshot_id).await,
        &[("follower", "test.tif")],
    );
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn dropping_waiter_during_successful_commit_does_not_release_owner_or_delete_data() {
    let fixture = Fixture::new().await;
    let table = fixture.create(fixture.creation()).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (entered, release) = recorded.pause_next_update();
    let mut active = Box::pin(writer.attempt(reader(std::iter::once(Ok(batch(&["first"]))))));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, entered).await.unwrap().unwrap();
    let [file]: [PathBuf; 1] = data_paths(&table).try_into().unwrap();
    let bytes = fs::read(&file).unwrap();
    let [spool]: [PathBuf; 1] = paths(fixture.scratch.path()).try_into().unwrap();
    let mut reader = reader(std::iter::once(Ok(batch(&["second"]))));
    reader.on_schema = Box::new(move || assert!(!spool.exists()));
    drop(active);
    let mut queued = Box::pin(writer.attempt(untouched_reader()));
    assert!(queued.as_mut().poll(&mut cx).is_pending());
    drop(queued);
    let mut follower = Box::pin(writer.attempt(reader));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert_eq!(
        recorded.calls(),
        (vec![fixture.ident.clone(); 2], vec![fixture.ident.clone()])
    );
    assert!(
        reload(&fixture)
            .await
            .metadata()
            .current_snapshot_id()
            .is_none()
    );
    assert_eq!(fs::read(&file).unwrap(), bytes);
    release.send(()).unwrap();

    let commit = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    let committed = reload(&fixture).await;
    let parent = committed
        .metadata()
        .current_snapshot()
        .unwrap()
        .parent_snapshot_id()
        .unwrap();
    assert_commit(&committed, &commit, Some(parent), (1, 0));
    assert_eq!(committed.metadata().snapshots().len(), 2);
    assert_eq!(
        recorded.calls(),
        (
            vec![fixture.ident.clone(); 4],
            vec![fixture.ident.clone(); 2]
        )
    );
    assert_eq!(fs::read(file).unwrap(), bytes);
    assert_values(
        &committed,
        &scan_snapshot(&committed, parent).await,
        &[("first", "test.tif")],
    );
    assert_values(
        &committed,
        &scan_snapshot(&committed, commit.snapshot_id).await,
        &[("first", "test.tif"), ("second", "test.tif")],
    );
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn unknown_pre_and_post_apply_preserve_files_and_block_followers_even_without_waiter() {
    for (applied, drop_waiter) in [(false, false), (true, false), (false, true), (true, true)] {
        let fixture = Fixture::new().await;
        let table = fixture.create(fixture.creation()).await;
        let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
        let writer = fixture.writer_with(recorded.clone());
        let source = IcebergError::new(ErrorKind::Unexpected, "fixture lost reply")
            .with_source(io::Error::new(io::ErrorKind::ConnectionReset, "reply lost"))
            .with_retryable(true);
        recorded.fault_next_update(if applied {
            UpdateFault::AfterApply(source)
        } else {
            UpdateFault::BeforeApply(source)
        });
        let (entered, release) = recorded.pause_next_update();
        let mut active = Box::pin(writer.attempt(reader(std::iter::once(Ok(batch(&["unknown"]))))));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(active.as_mut().poll(&mut cx).is_pending());
        timeout(WATCHDOG, entered).await.unwrap().unwrap();
        let [file]: [PathBuf; 1] = data_paths(&table).try_into().unwrap();
        let bytes = fs::read(&file).unwrap();
        let mut follower = Box::pin(writer.attempt(untouched_reader()));
        assert!(follower.as_mut().poll(&mut cx).is_pending());
        if drop_waiter {
            drop(active);
            assert!(follower.as_mut().poll(&mut cx).is_pending());
            release.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            let error = timeout(WATCHDOG, active).await.unwrap().unwrap_err();
            assert!(matches!(error, Error::CommitUnknown { table, source }
                if table == fixture.ident && source.message() == "fixture lost reply" && source.retryable()));
        }
        assert!(
            matches!(timeout(WATCHDOG, follower).await.unwrap(), Err(Error::AttemptBlocked(table)) if table == fixture.ident)
        );
        assert!(matches!(
            writer.attempt(untouched_reader()).await,
            Err(Error::AttemptBlocked(_))
        ));
        {
            let state = writer.owner.try_lock().unwrap();
            let OwnerState::CommitUnknown(source) = &*state else {
                panic!("owner lost the unknown outcome")
            };
            assert_eq!(source.message(), "fixture lost reply");
            assert!(source.retryable());
            assert_eq!(
                std::error::Error::source(source.as_ref())
                    .unwrap()
                    .downcast_ref::<io::Error>()
                    .unwrap()
                    .kind(),
                io::ErrorKind::ConnectionReset
            );
        }
        assert_eq!(
            recorded.calls(),
            (vec![fixture.ident.clone(); 2], vec![fixture.ident.clone()])
        );
        assert_eq!(fs::read(&file).unwrap(), bytes);
        let current = reload(&fixture).await;
        assert_eq!(current.metadata().snapshots().len(), usize::from(applied));
        if let Some(snapshot) = current.metadata().current_snapshot_id() {
            let rows = scan_snapshot(&current, snapshot).await;
            assert_eq!(Path::new(&rows["unknown"].path), file);
        } else {
            assert_eq!(current.metadata(), table.metadata());
        }
        assert_directory_entries(fixture.scratch.path(), &[]);
    }
}

#[tokio::test]
async fn scratch_cleanup_failure_does_not_turn_publication_into_failure() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let writer = fixture.writer();
    let (gate, closing, release) = Gate::new();
    *writer.config.events.before_close.lock().unwrap() = Some(gate);
    let mut active = Box::pin(writer.attempt(reader(std::iter::once(Ok(batch(&["published"]))))));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, closing).await.unwrap().unwrap();
    let [path]: [PathBuf; 1] = paths(fixture.scratch.path()).try_into().unwrap();
    let metadata_at_close = reload(&fixture).await;
    let snapshot = metadata_at_close.metadata().current_snapshot_id().unwrap();
    let moved = fixture.scratch.path().join("fixture-moved-scratch");
    fs::rename(&path, &moved).unwrap();
    // TempDir's removal now fails because its exact directory path is a file.
    fs::write(&path, b"fixture sentinel").unwrap();
    release.send(()).unwrap();

    let result = timeout(WATCHDOG, active).await.unwrap().unwrap();
    assert_eq!(result.snapshot_id, snapshot);
    assert_eq!(fs::read(&path).unwrap(), b"fixture sentinel");
    assert!(moved.is_dir());
    assert_eq!(
        reload(&fixture).await.metadata(),
        metadata_at_close.metadata()
    );
    let follower = post(&writer, &[("next", "next.tif")]).await;
    assert_commit(&reload(&fixture).await, &follower, Some(snapshot), (1, 0));
}

#[tokio::test]
async fn unwind_during_forwarded_update_preserves_data_and_closes_scratch() {
    let fixture = Fixture::new().await;
    let table = fixture.create(fixture.creation()).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (entered, release) = recorded.pause_next_update();
    let mut active = Box::pin(writer.attempt(reader(std::iter::once(Ok(batch(&["panic"]))))));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(active.as_mut().poll(&mut cx), Poll::Pending));
    timeout(WATCHDOG, entered).await.unwrap().unwrap();
    let [file]: [PathBuf; 1] = data_paths(&table).try_into().unwrap();
    let bytes = fs::read(&file).unwrap();
    drop(release); // The real catalog shim panics while awaiting this gate.
    assert!(matches!(
        timeout(WATCHDOG, active).await.unwrap(),
        Err(Error::AttemptWorkerLost(_))
    ));
    assert!(matches!(
        writer.attempt(untouched_reader()).await,
        Err(Error::AttemptBlocked(_))
    ));
    assert_eq!(fs::read(file).unwrap(), bytes);
    assert_directory_entries(fixture.scratch.path(), &[]);
    assert!(
        reload(&fixture)
            .await
            .metadata()
            .current_snapshot_id()
            .is_none()
    );
}
