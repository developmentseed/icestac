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
    let seed = upsert(&seed_owner, &[("a", "initial.tif")]).await;
    let table = reload(&fixture).await;
    let base_paths = data_paths(&table);
    let bytes = fs::read(&base_paths[0]).unwrap();
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (gate, staged, release) = Gate::new();
    *writer.config.events.before_commit.lock().unwrap() = Some(gate);
    let mut stale = Box::pin(writer.write(
        reader(std::iter::once(Ok(payload(&[("a", "stale.tif")])))),
        WriteMode::Upsert,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(stale.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, staged).await.unwrap().unwrap();
    let staged_paths: Vec<_> = data_paths(&table)
        .into_iter()
        .filter(|path| !base_paths.contains(path))
        .collect();
    assert_eq!(staged_paths.len(), 1);
    let winner = upsert(&seed_owner, &[("a", "winner.tif")]).await;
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

    let next = upsert(&writer, &[("b", "new.tif")]).await;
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
    let mut cancelled = Box::pin(writer.write(
        reader(std::iter::once(Ok(batch(&["cancelled"])))),
        WriteMode::Upsert,
    ));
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
    let mut follower = Box::pin(writer.write(reader, WriteMode::Upsert));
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
    let mut active = Box::pin(writer.write(
        reader(std::iter::once(Ok(batch(&["first"])))),
        WriteMode::Upsert,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, entered).await.unwrap().unwrap();
    let [file]: [PathBuf; 1] = data_paths(&table).try_into().unwrap();
    let bytes = fs::read(&file).unwrap();
    let [spool]: [PathBuf; 1] = paths(fixture.scratch.path()).try_into().unwrap();
    let mut reader = reader(std::iter::once(Ok(batch(&["second"]))));
    reader.on_schema = Box::new(move || assert!(!spool.exists()));
    drop(active);
    let mut queued = Box::pin(writer.write(untouched_reader(), WriteMode::Upsert));
    assert!(queued.as_mut().poll(&mut cx).is_pending());
    drop(queued);
    let mut follower = Box::pin(writer.write(reader, WriteMode::Upsert));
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
        let mut active = Box::pin(writer.write(
            reader(std::iter::once(Ok(batch(&["unknown"])))),
            WriteMode::Upsert,
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(active.as_mut().poll(&mut cx).is_pending());
        timeout(WATCHDOG, entered).await.unwrap().unwrap();
        let [file]: [PathBuf; 1] = data_paths(&table).try_into().unwrap();
        let bytes = fs::read(&file).unwrap();
        let mut follower = Box::pin(writer.write(untouched_reader(), WriteMode::Upsert));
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
            writer.write(untouched_reader(), WriteMode::Upsert).await,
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
    let mut active = Box::pin(writer.write(
        reader(std::iter::once(Ok(batch(&["published"])))),
        WriteMode::Upsert,
    ));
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
    let follower = upsert(&writer, &[("next", "next.tif")]).await;
    assert_commit(&reload(&fixture).await, &follower, Some(snapshot), (1, 0));
}

#[tokio::test]
async fn unwind_during_forwarded_update_preserves_data_and_closes_scratch() {
    let fixture = Fixture::new().await;
    let table = fixture.create(fixture.creation()).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (entered, release) = recorded.pause_next_update();
    let mut active = Box::pin(writer.write(
        reader(std::iter::once(Ok(batch(&["panic"])))),
        WriteMode::Upsert,
    ));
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
        writer.write(untouched_reader(), WriteMode::Upsert).await,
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

fn attempt_dirs(fixture: &Fixture) -> Vec<PathBuf> {
    paths(fixture.scratch.path())
        .into_iter()
        .filter(|path| path.is_dir())
        .collect()
}

fn staged_files(root: &Path, seeded: &BTreeMap<PathBuf, Vec<u8>>) -> Vec<PathBuf> {
    files_under(root)
        .into_keys()
        .filter(|path| !seeded.contains_key(path) && path.extension().unwrap() == "parquet")
        .collect()
}

/// `a` and `b` share one data file and `c` has another. Returns the owner,
/// the table at that point and the exact files written so far.
async fn populated(fixture: &Fixture) -> (ItemWriter, Table, PathBuf, BTreeMap<PathBuf, Vec<u8>>) {
    fixture.create(fixture.creation()).await;
    let owner = fixture.writer();
    upsert(&owner, &[("a", "a0.tif"), ("b", "b0.tif")]).await;
    upsert(&owner, &[("c", "c0.tif")]).await;
    let table = reload(fixture).await;
    let root = PathBuf::from(table.metadata().location());
    let files = files_under(&root);
    (owner, table, root, files)
}

#[tokio::test]
async fn definite_conflict_deletes_staged_data_and_scratch_before_the_follower_is_admitted() {
    let fixture = Fixture::new().await;
    let (seed_owner, base, root, seeded) = populated(&fixture).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (gate, staged, release) = Gate::new();
    *writer.config.events.before_commit.lock().unwrap() = Some(gate);
    let (close_gate, closing, release_close) = Gate::new();
    *writer.config.events.before_close.lock().unwrap() = Some(close_gate);
    let mut stale = Box::pin(writer.write(
        reader(std::iter::once(Ok(payload(&[
            ("a", "stale.tif"),
            ("d", "stale.tif"),
        ])))),
        WriteMode::Upsert,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(stale.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, staged).await.unwrap().unwrap();
    let [dir]: [PathBuf; 1] = attempt_dirs(&fixture).try_into().unwrap();
    let staged_paths = staged_files(&root, &seeded);
    assert!(!staged_paths.is_empty());

    // Another owner wins the base while the stale attempt is staged.
    let winner = upsert(&seed_owner, &[("a", "winner.tif")]).await;
    let mut expected = files_under(&root);
    for path in &staged_paths {
        assert!(expected.remove(path).is_some());
    }
    let (closed, kept, files) = (dir.clone(), staged_paths.clone(), expected.clone());
    let root_at_admission = root.clone();
    let mut input = reader(std::iter::once(Ok(payload(&[
        ("a", "follower.tif"),
        ("e", "follower.tif"),
    ]))));
    input.on_schema = Box::new(move || {
        assert_scratch_closed(&closed);
        assert!(kept.iter().all(|path| !path.exists()));
        assert_eq!(files_under(&root_at_admission), files);
    });
    let mut follower = Box::pin(writer.write(input, WriteMode::Upsert));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    release.send(()).unwrap();
    timeout(WATCHDOG, closing).await.unwrap().unwrap();

    // Cleanup removed exactly the staged files and nothing else, but the
    // scratch directory and the owner guard are still held.
    assert_eq!(files_under(&root), expected);
    assert!(dir.is_dir());
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert!(writer.owner.try_lock().is_err());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    assert_eq!(recorded.calls().1, vec![]);
    let at_gate = reload(&fixture).await;
    assert_eq!(
        at_gate.metadata().current_snapshot_id(),
        Some(winner.snapshot_id)
    );
    release_close.send(()).unwrap();

    let error = timeout(WATCHDOG, stale).await.unwrap().unwrap_err();
    assert!(matches!(error, Error::CommitConflict { table, .. } if table == fixture.ident));
    let commit = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    let table = reload(&fixture).await;
    assert_commit(&table, &commit, Some(winner.snapshot_id), (1, 1));
    assert_eq!(table.metadata().snapshots().len(), 4);
    assert_values(
        &table,
        &scan_snapshot(&table, commit.snapshot_id).await,
        &[
            ("a", "follower.tif"),
            ("b", "b0.tif"),
            ("c", "c0.tif"),
            ("e", "follower.tif"),
        ],
    );
    assert_values(
        &table,
        &scan_snapshot(&table, winner.snapshot_id).await,
        &[("a", "winner.tif"), ("b", "b0.tif"), ("c", "c0.tif")],
    );
    let base_snapshot = base.metadata().current_snapshot_id().unwrap();
    assert_values(
        &table,
        &scan_snapshot(&table, base_snapshot).await,
        &[("a", "a0.tif"), ("b", "b0.tif"), ("c", "c0.tif")],
    );
    for (path, bytes) in &expected {
        assert_eq!(&fs::read(path).unwrap(), bytes, "{}", path.display());
    }
    // Only the follower forwarded an update; the stale one stopped at refresh.
    assert_eq!(recorded.calls().1.len(), 1);
    assert_directory_entries(fixture.scratch.path(), &[]);
}

#[tokio::test]
async fn data_deletion_failure_keeps_the_outcome_and_removes_only_known_unpublished_files() {
    for conflict in [true, false] {
        let fixture = Fixture::new().await;
        let mut creation = fixture.creation();
        // One output file per batch, so one attempt stages several files.
        creation
            .properties
            .insert("write.target-file-size-bytes".into(), "1".into());
        fixture.create(creation).await;
        let seed_owner = fixture.writer();
        seed_owner
            .write(
                reader(
                    [
                        Ok(payload(&[("a", "a0.tif")])),
                        Ok(payload(&[("b", "b0.tif")])),
                    ]
                    .into_iter(),
                ),
                WriteMode::Upsert,
            )
            .await
            .unwrap();
        let base = reload(&fixture).await;
        let root = PathBuf::from(base.metadata().location());
        let seeded = files_under(&root);
        let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
        let writer = fixture.writer_with(recorded.clone());
        let (gate, staged, release) = Gate::new();
        *writer.config.events.before_commit.lock().unwrap() = Some(gate);
        let (close_gate, closing, release_close) = Gate::new();
        *writer.config.events.before_close.lock().unwrap() = Some(close_gate);
        let batches = [
            Ok(payload(&[("a", "stale-a.tif")])),
            Ok(payload(&[("b", "stale-b.tif")])),
            Ok(payload(&[("d", "stale-d.tif")])),
        ];
        let mut stale = Box::pin(writer.write(reader(batches.into_iter()), WriteMode::Upsert));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(stale.as_mut().poll(&mut cx).is_pending());
        timeout(WATCHDOG, staged).await.unwrap().unwrap();
        let [dir]: [PathBuf; 1] = attempt_dirs(&fixture).try_into().unwrap();
        let staged_paths = staged_files(&root, &seeded);
        assert!(staged_paths.len() >= 2, "{staged_paths:?}");

        // Make the first unpublished file undeletable: a non-empty directory
        // now occupies its path.
        let stuck = &staged_paths[0];
        fs::remove_file(stuck).unwrap();
        fs::create_dir(stuck).unwrap();
        fs::write(stuck.join("occupant"), b"occupant").unwrap();
        let winner = conflict.then(|| upsert(&seed_owner, &[("z", "winner.tif")]));
        let winner = match winner {
            Some(write) => Some(write.await),
            None => None,
        };
        let mut expected = files_under(&root);
        for path in &staged_paths[1..] {
            assert!(expected.remove(path).is_some());
        }
        let mut stale = Some(stale);
        if !conflict {
            // Cancel at the last checkpoint instead of losing a race.
            drop(stale.take());
        }
        release.send(()).unwrap();
        timeout(WATCHDOG, closing).await.unwrap().unwrap();

        // Removal of the stuck path failed, every other staged file is gone,
        // and neither published data, manifests nor the stuck path's occupant moved.
        assert_eq!(files_under(&root), expected);
        assert_eq!(fs::read(stuck.join("occupant")).unwrap(), b"occupant");
        assert!(dir.is_dir());
        assert_eq!(recorded.calls().1, vec![]);
        release_close.send(()).unwrap();
        if let Some(stale) = stale {
            let error = timeout(WATCHDOG, stale).await.unwrap().unwrap_err();
            assert!(matches!(error, Error::CommitConflict { table, .. } if table == fixture.ident));
        }

        // Definite failure and cancellation both leave the owner ready.
        let commit = upsert(&writer, &[("a", "after.tif")]).await;
        let table = reload(&fixture).await;
        let parent = winner.map_or(base.metadata().current_snapshot_id().unwrap(), |w| {
            w.snapshot_id
        });
        assert_commit(&table, &commit, Some(parent), (0, 1));
        assert_eq!(
            table.metadata().snapshots().len(),
            2 + usize::from(conflict)
        );
        let mut values = vec![("a", "after.tif"), ("b", "b0.tif")];
        if conflict {
            values.push(("z", "winner.tif"));
        }
        assert_values(
            &table,
            &scan_snapshot(&table, commit.snapshot_id).await,
            &values,
        );
        for (path, bytes) in &seeded {
            assert_eq!(&fs::read(path).unwrap(), bytes, "{}", path.display());
        }
        assert_eq!(fs::read(stuck.join("occupant")).unwrap(), b"occupant");
        assert_directory_entries(fixture.scratch.path(), &[]);
    }
}

#[tokio::test]
async fn scratch_cleanup_failure_keeps_the_original_outcome_and_owner_state() {
    #[derive(Clone, Copy, Debug)]
    enum Case {
        ReaderError,
        Unknown { applied: bool },
    }
    for case in [
        Case::ReaderError,
        Case::Unknown { applied: false },
        Case::Unknown { applied: true },
    ] {
        let fixture = Fixture::new().await;
        let keep = fixture.scratch.path().join("keep");
        fs::write(&keep, "unrelated").unwrap();
        let (seed_owner, base, root, seeded) = populated(&fixture).await;
        drop(seed_owner);
        let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
        let writer = fixture.writer_with(recorded.clone());
        let (gate, closing, release) = Gate::new();
        *writer.config.events.before_close.lock().unwrap() = Some(gate);
        let late = ArrowError::ExternalError(Box::new(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "test producer disconnected",
        )));
        let batches: Vec<Batch> = match case {
            Case::ReaderError => vec![Ok(payload(&[("a", "a1.tif")])), Err(late)],
            Case::Unknown { applied } => {
                let source = IcebergError::new(ErrorKind::Unexpected, "fixture lost reply")
                    .with_retryable(true);
                recorded.fault_next_update(if applied {
                    UpdateFault::AfterApply(source)
                } else {
                    UpdateFault::BeforeApply(source)
                });
                vec![Ok(payload(&[("a", "a1.tif"), ("d", "d1.tif")]))]
            }
        };
        let mut active = Box::pin(writer.write(reader(batches.into_iter()), WriteMode::Upsert));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(active.as_mut().poll(&mut cx).is_pending());
        timeout(WATCHDOG, closing).await.unwrap().unwrap();
        let [dir]: [PathBuf; 1] = attempt_dirs(&fixture).try_into().unwrap();
        let at_gate = files_under(&root);

        // Teardown now fails: its exact path is a file, and the real
        // directory has moved aside under another name.
        let moved = fixture.scratch.path().join("fixture-moved-scratch");
        fs::rename(&dir, &moved).unwrap();
        fs::write(&dir, b"fixture sentinel").unwrap();
        release.send(()).unwrap();
        let result = timeout(WATCHDOG, active).await.unwrap();

        match case {
            Case::ReaderError => assert!(
                matches!(&result, Err(Error::Reader(ArrowError::ExternalError(source)))
                    if source.downcast_ref::<io::Error>().unwrap().kind() == io::ErrorKind::BrokenPipe),
                "{result:?}"
            ),
            Case::Unknown { .. } => assert!(
                matches!(&result, Err(Error::CommitUnknown { source, .. })
                    if source.message() == "fixture lost reply"),
                "{result:?}"
            ),
        }
        // The failed removal touched nothing: handles are closed, the moved
        // files and the sentinel survive, and no sibling entry was deleted.
        assert_eq!(fs::read(&dir).unwrap(), b"fixture sentinel");
        assert_eq!(files_under(&moved).len(), 2);
        assert_no_descriptors(&moved);
        assert_eq!(paths(fixture.scratch.path()), {
            let mut entries = vec![dir.clone(), keep.clone(), moved.clone()];
            entries.sort();
            entries
        });
        assert_eq!(fs::read(&keep).unwrap(), b"unrelated");
        let after = files_under(&root);
        let added: Vec<_> = after
            .keys()
            .filter(|path| !at_gate.contains_key(*path))
            .collect();
        for (path, bytes) in &at_gate {
            assert_eq!(&after[path], bytes, "{}", path.display());
        }
        let current = reload(&fixture).await;
        match case {
            Case::ReaderError => {
                assert!(added.is_empty());
                assert_eq!(current.metadata(), base.metadata());
                // Cleanup trouble does not block the owner.
                assert!(matches!(
                    *writer.owner.try_lock().unwrap(),
                    OwnerState::Ready
                ));
                let commit = upsert(&writer, &[("c", "c1.tif")]).await;
                let table = reload(&fixture).await;
                let parent = base.metadata().current_snapshot_id();
                assert_commit(&table, &commit, parent, (0, 1));
            }
            Case::Unknown { applied } => {
                assert!(matches!(
                    *writer.owner.try_lock().unwrap(),
                    OwnerState::CommitUnknown(_)
                ));
                assert!(matches!(
                    writer.write(untouched_reader(), WriteMode::Upsert).await,
                    Err(Error::AttemptBlocked(_))
                ));
                // The commit already ran when teardown started, so a published
                // update's metadata file is part of `at_gate`.
                assert!(added.is_empty());
                let published: Vec<_> = at_gate
                    .keys()
                    .filter(|path| {
                        !seeded.contains_key(*path)
                            && path.to_string_lossy().ends_with(".metadata.json")
                    })
                    .collect();
                assert_eq!(published.len(), usize::from(applied));
                if applied {
                    assert_eq!(current.metadata().snapshots().len(), 3);
                } else {
                    assert_eq!(current.metadata(), base.metadata());
                }
                // Staged data stays whatever the cleanup state is.
                assert!(!staged_files(&root, &seeded).is_empty());
            }
        }
    }
}

#[tokio::test]
async fn unknown_outcome_on_a_populated_table_preserves_every_file_and_the_evidence() {
    for (applied, drop_waiter) in [(false, false), (true, false), (false, true), (true, true)] {
        let fixture = Fixture::new().await;
        let (seed_owner, base, root, seeded) = populated(&fixture).await;
        drop(seed_owner);
        let base_snapshot = base.metadata().current_snapshot_id().unwrap();
        let base_rows = scan_snapshot(&base, base_snapshot).await;
        let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
        let writer = fixture.writer_with(recorded.clone());
        let source =
            IcebergError::new(ErrorKind::Unexpected, "fixture lost reply").with_retryable(true);
        recorded.fault_next_update(if applied {
            UpdateFault::AfterApply(source)
        } else {
            UpdateFault::BeforeApply(source)
        });
        let (entered, release) = recorded.pause_next_update();
        let mut active = Box::pin(writer.write(
            reader(std::iter::once(Ok(payload(&[
                ("a", "a1.tif"),
                ("d", "d1.tif"),
            ])))),
            WriteMode::Upsert,
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(active.as_mut().poll(&mut cx).is_pending());
        timeout(WATCHDOG, entered).await.unwrap().unwrap();
        let [dir]: [PathBuf; 1] = attempt_dirs(&fixture).try_into().unwrap();
        let pending = files_under(&root);
        let staged = staged_files(&root, &seeded);
        // Rewrite output: one file with the replacement, the survivor and the insert.
        assert!(!staged.is_empty());
        let mut follower = Box::pin(writer.write(untouched_reader(), WriteMode::Upsert));
        assert!(follower.as_mut().poll(&mut cx).is_pending());
        if drop_waiter {
            drop(active);
            assert!(follower.as_mut().poll(&mut cx).is_pending());
            release.send(()).unwrap();
        } else {
            release.send(()).unwrap();
            let error = timeout(WATCHDOG, active).await.unwrap().unwrap_err();
            assert!(matches!(error, Error::CommitUnknown { table, source }
                if table == fixture.ident && source.message() == "fixture lost reply"));
        }
        assert!(matches!(
            timeout(WATCHDOG, follower).await.unwrap(),
            Err(Error::AttemptBlocked(_))
        ));
        assert!(matches!(
            *writer.owner.try_lock().unwrap(),
            OwnerState::CommitUnknown(_)
        ));
        assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
        assert_eq!(
            recorded.calls(),
            (vec![fixture.ident.clone(); 2], vec![fixture.ident.clone()])
        );

        // Every byte present at the outcome is still there. An applied
        // update contributes only its metadata file.
        assert_scratch_closed(&dir);
        assert_directory_entries(fixture.scratch.path(), &[]);
        let after = files_under(&root);
        for (path, bytes) in &pending {
            assert_eq!(&after[path], bytes, "{}", path.display());
        }
        let added: Vec<_> = after
            .keys()
            .filter(|path| !pending.contains_key(*path))
            .collect();
        assert_eq!(added.len(), usize::from(applied), "{added:?}");

        let current = reload(&fixture).await;
        // History reads the same before and after, whatever the outcome.
        let history = scan_snapshot(&current, base_snapshot).await;
        assert_values(
            &current,
            &history,
            &[("a", "a0.tif"), ("b", "b0.tif"), ("c", "c0.tif")],
        );
        for id in ["a", "b", "c"] {
            assert_eq!(
                (&history[id].path, history[id].id, history[id].sequence),
                (
                    &base_rows[id].path,
                    base_rows[id].id,
                    base_rows[id].sequence
                )
            );
        }
        if applied {
            let snapshot = current.metadata().current_snapshot().unwrap();
            assert_eq!(current.metadata().snapshots().len(), 3);
            assert_eq!(snapshot.parent_snapshot_id(), Some(base_snapshot));
            let rows = scan_snapshot(&current, snapshot.snapshot_id()).await;
            assert_values(
                &current,
                &rows,
                &[
                    ("a", "a1.tif"),
                    ("b", "b0.tif"),
                    ("c", "c0.tif"),
                    ("d", "d1.tif"),
                ],
            );
            let sequence = snapshot.sequence_number();
            assert_eq!(rows["a"].id, base_rows["a"].id);
            assert_eq!(rows["a"].sequence, sequence);
            assert_eq!(rows["d"].sequence, sequence);
            assert!(base_rows.values().all(|row| row.id != rows["d"].id));
            assert_eq!(rows["c"].path, base_rows["c"].path);
            for id in ["b", "c"] {
                assert_eq!(
                    (rows[id].id, rows[id].sequence),
                    (base_rows[id].id, base_rows[id].sequence)
                );
            }
            for row in ["a", "b", "d"] {
                assert!(staged.contains(&PathBuf::from(&rows[row].path)));
            }
        } else {
            assert_eq!(current.metadata(), base.metadata());
            assert_eq!(files_under(&root).len(), pending.len());
            assert!(staged.iter().all(|path| path.is_file()));
        }
    }
}

#[tokio::test]
async fn dropped_waiter_in_a_successful_commit_leaves_exact_history_for_a_replacing_follower() {
    let fixture = Fixture::new().await;
    let (seed_owner, base, root, seeded) = populated(&fixture).await;
    drop(seed_owner);
    let base_snapshot = base.metadata().current_snapshot_id().unwrap();
    let base_rows = scan_snapshot(&base, base_snapshot).await;
    let recorded = Arc::new(RecordingCatalog::new(fixture.catalog.clone()));
    let writer = fixture.writer_with(recorded.clone());
    let (entered, release) = recorded.pause_next_update();
    let mut first = Box::pin(writer.write(
        reader(std::iter::once(Ok(payload(&[
            ("a", "a1.tif"),
            ("d", "d1.tif"),
        ])))),
        WriteMode::Upsert,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    timeout(WATCHDOG, entered).await.unwrap().unwrap();
    let [dir]: [PathBuf; 1] = attempt_dirs(&fixture).try_into().unwrap();
    let pending = files_under(&root);
    assert!(!staged_files(&root, &seeded).is_empty());
    let mut input = reader(std::iter::once(Ok(payload(&[("a", "a2.tif")]))));
    let (closed, root_at_admission, at_admission) = (dir.clone(), root.clone(), pending.clone());
    input.on_schema = Box::new(move || {
        assert_scratch_closed(&closed);
        // The in-flight commit finished (and published its metadata) first.
        let now = files_under(&root_at_admission);
        for (path, bytes) in &at_admission {
            assert_eq!(&now[path], bytes, "{}", path.display());
        }
        assert_eq!(now.len(), at_admission.len() + 1);
    });
    let mut follower = Box::pin(writer.write(input, WriteMode::Upsert));
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    drop(first);
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert!(dir.is_dir());
    assert_eq!(writer.config.events.loads.load(Ordering::SeqCst), 1);
    assert_eq!(
        reload(&fixture).await.metadata().current_snapshot_id(),
        Some(base_snapshot)
    );
    release.send(()).unwrap();

    let commit = timeout(WATCHDOG, follower).await.unwrap().unwrap();
    let table = reload(&fixture).await;
    let latest = table.metadata().current_snapshot().unwrap();
    let middle = table
        .metadata()
        .snapshot_by_id(latest.parent_snapshot_id().unwrap())
        .unwrap();
    assert_eq!(middle.parent_snapshot_id(), Some(base_snapshot));
    assert_commit(&table, &commit, Some(middle.snapshot_id()), (0, 1));
    assert_eq!(table.metadata().snapshots().len(), 4);

    let first_rows = scan_snapshot(&table, middle.snapshot_id()).await;
    assert_values(
        &table,
        &first_rows,
        &[
            ("a", "a1.tif"),
            ("b", "b0.tif"),
            ("c", "c0.tif"),
            ("d", "d1.tif"),
        ],
    );
    let rows = scan_snapshot(&table, commit.snapshot_id).await;
    assert_values(
        &table,
        &rows,
        &[
            ("a", "a2.tif"),
            ("b", "b0.tif"),
            ("c", "c0.tif"),
            ("d", "d1.tif"),
        ],
    );
    // `a` keeps its row ID through both replacements and takes each commit's
    // sequence number; everything else keeps its lineage.
    assert_eq!(first_rows["a"].id, base_rows["a"].id);
    assert_eq!(rows["a"].id, base_rows["a"].id);
    assert_eq!(first_rows["a"].sequence, middle.sequence_number());
    assert_eq!(rows["a"].sequence, latest.sequence_number());
    for id in ["b", "c"] {
        assert_eq!(
            (rows[id].id, rows[id].sequence),
            (base_rows[id].id, base_rows[id].sequence)
        );
    }
    assert_eq!(
        (rows["d"].id, rows["d"].sequence),
        (first_rows["d"].id, first_rows["d"].sequence)
    );
    let history = scan_snapshot(&table, base_snapshot).await;
    assert_values(
        &table,
        &history,
        &[("a", "a0.tif"), ("b", "b0.tif"), ("c", "c0.tif")],
    );
    // Seed data and the first commit's staged data keep their exact bytes.
    let after = files_under(&root);
    for (path, bytes) in seeded.iter().chain(&pending) {
        assert_eq!(&after[path], bytes, "{}", path.display());
    }
    assert_eq!(recorded.calls().1.len(), 2);
    assert_directory_entries(fixture.scratch.path(), &[]);
}
