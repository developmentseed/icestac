//! Opt-in writer limits through `write`.
//!
//! Every rejected attempt must leave the owner ready, add no snapshot, and
//! remove its scratch directory. A compliant follower proves the owner state.

use super::*;
use crate::{Error, Limit, WriterLimits};

fn ids(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|n| format!("{prefix}-{n:05}")).collect()
}

fn items(ids: &[String]) -> RecordBatch {
    payload(
        &ids.iter()
            .map(|id| (id.as_str(), "item.tif"))
            .collect::<Vec<_>>(),
    )
}

async fn snapshot_count(fixture: &Fixture) -> usize {
    let table = fixture.catalog.load_table(&fixture.ident).await.unwrap();
    table.metadata().snapshots().len()
}

/// The attempt left no snapshot or scratch behind, and a compliant write works.
async fn assert_rejected_cleanly(fixture: &Fixture, writer: &ItemWriter, snapshots: usize) {
    assert_eq!(snapshot_count(fixture).await, snapshots);
    assert_directory_entries(fixture.scratch.path(), &[]);
    assert!(writer.owner.try_lock().is_ok(), "owner is not ready");
    let follower = reader(std::iter::once(Ok(batch(&["follower"]))));
    let result = timeout(WATCHDOG, writer.write(follower, WriteMode::Upsert))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((result.inserted, result.replaced), (1, 0));
    assert_eq!(snapshot_count(fixture).await, snapshots + 1);
}

/// Total scratch bytes while the attempt is parked at teardown.
async fn bytes_at_close(fixture: &Fixture, writer: &ItemWriter, batch: RecordBatch) -> u64 {
    let (gate, closing, release) = Gate::new();
    *writer.config.events.before_close.lock().unwrap() = Some(gate);
    let mut active = Box::pin(writer.write(reader(std::iter::once(Ok(batch))), WriteMode::Upsert));
    assert!(
        active
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    timeout(WATCHDOG, closing).await.unwrap().unwrap();
    let bytes = files_under(fixture.scratch.path())
        .values()
        .map(|bytes| u64::try_from(bytes.len()).unwrap())
        .sum();
    release.send(()).unwrap();
    timeout(WATCHDOG, active).await.unwrap().unwrap();
    bytes
}

#[tokio::test]
async fn oversized_batch_is_rejected_before_it_is_spooled() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let small = batch(&["small"]);
    let big = items(&ids("big", 200));
    let limit = small.get_array_memory_size();
    assert!(big.get_array_memory_size() > limit);
    let writer = fixture
        .writer()
        .with_limits(WriterLimits::default().with_max_batch_bytes(limit));

    // An empty batch is never measured, and the reader stops at the violation.
    let input = never_pulled_after([Ok(batch(&[])), Ok(small), Ok(big.clone())]);
    let error = timeout(WATCHDOG, writer.write(reader(input), WriteMode::Upsert))
        .await
        .unwrap()
        .unwrap_err();
    let Error::LimitExceeded {
        limit: Limit::BatchBytes,
        configured,
        observed,
    } = error
    else {
        panic!("unexpected error: {error:?}");
    };
    assert_eq!(configured, u64::try_from(limit).unwrap());
    assert_eq!(
        observed,
        u64::try_from(big.get_array_memory_size()).unwrap()
    );
    assert_rejected_cleanly(&fixture, &writer, 0).await;
}

#[tokio::test]
async fn batch_exactly_at_the_limit_passes() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let input = items(&ids("exact", 20));
    let size = input.get_array_memory_size();
    let writer = fixture
        .writer()
        .with_limits(WriterLimits::default().with_max_batch_bytes(size));
    let result = timeout(
        WATCHDOG,
        writer.write(reader(std::iter::once(Ok(input))), WriteMode::Upsert),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!((result.inserted, result.replaced), (20, 0));

    let input = items(&ids("over", 20));
    let writer = fixture
        .writer()
        .with_limits(WriterLimits::default().with_max_batch_bytes(size - 1));
    let error = timeout(
        WATCHDOG,
        writer.write(reader(std::iter::once(Ok(input))), WriteMode::Upsert),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(
        error,
        Error::LimitExceeded {
            limit: Limit::BatchBytes,
            ..
        }
    ));
    assert_rejected_cleanly(&fixture, &writer, 1).await;
}

#[tokio::test]
async fn scratch_limit_stops_spooling_and_cleans_up() {
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    // A fresh spool and index already hold a few KiB. Only the third batch
    // pushes past the limit, so the earlier ones prove the per-batch check
    // admits compliant spools.
    let limit = 64 * 1024;
    let writer = fixture
        .writer()
        .with_limits(WriterLimits::default().with_max_scratch_bytes(limit));
    let input = never_pulled_after([
        Ok(items(&ids("a", 2))),
        Ok(items(&ids("b", 2))),
        Ok(items(&ids("c", 5000))),
    ]);
    let error = timeout(WATCHDOG, writer.write(reader(input), WriteMode::Upsert))
        .await
        .unwrap()
        .unwrap_err();
    let Error::LimitExceeded {
        limit: Limit::ScratchBytes,
        configured,
        observed,
    } = error
    else {
        panic!("unexpected error: {error:?}");
    };
    assert_eq!(configured, limit);
    assert!(observed > limit);
    assert_rejected_cleanly(&fixture, &writer, 0).await;
}

#[tokio::test]
async fn scratch_limit_is_checked_after_matching_before_rewrite() {
    // The same IDs are inserted into an empty table and replaced in a seeded
    // one. The spool and index are identical when spooling ends, but matching
    // records row IDs and paths in the index of the replacing attempt.
    let ids = ids("item", 400);
    let control = Fixture::new().await;
    control.create(control.creation()).await;
    let spooled = bytes_at_close(&control, &control.writer(), items(&ids)).await;

    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let seeder = fixture.writer();
    timeout(
        WATCHDOG,
        seeder.write(reader(std::iter::once(Ok(items(&ids)))), WriteMode::Upsert),
    )
    .await
    .unwrap()
    .unwrap();

    // Exactly the spooled size passes the spool and finish checkpoints.
    let writer = fixture
        .writer()
        .with_limits(WriterLimits::default().with_max_scratch_bytes(spooled));
    let error = timeout(
        WATCHDOG,
        writer.write(reader(std::iter::once(Ok(items(&ids)))), WriteMode::Upsert),
    )
    .await
    .unwrap()
    .unwrap_err();
    let Error::LimitExceeded {
        limit: Limit::ScratchBytes,
        configured,
        observed,
    } = error
    else {
        panic!("unexpected error: {error:?}");
    };
    assert_eq!(configured, spooled);
    assert!(observed > spooled);
    assert_rejected_cleanly(&fixture, &writer, 1).await;
}

#[tokio::test]
async fn default_limits_are_unlimited() {
    assert_eq!(WriterLimits::default().max_scratch_bytes, None);
    assert_eq!(WriterLimits::default().max_batch_bytes, None);
    let fixture = Fixture::new().await;
    fixture.create(fixture.creation()).await;
    let writer = fixture.writer().with_limits(WriterLimits::default());
    let input = reader(std::iter::once(Ok(items(&ids("free", 5000)))));
    let result = timeout(WATCHDOG, writer.write(input, WriteMode::Upsert))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.inserted, 5000);
}

fn never_pulled_after<const N: usize>(
    batches: [Batch; N],
) -> impl Iterator<Item = Batch> + Send + 'static + use<N> {
    batches.into_iter().chain(std::iter::from_fn(|| {
        panic!("pulled again after the limit was exceeded")
    }))
}
