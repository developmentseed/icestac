//! Global ordering, limits and private spill through the public search API.

pub mod common;

use std::path::Path;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use common::{Fixture, item_id, items, reader};
use futures::TryStreamExt;
use icestac::{Error, SearchOptions, SearchRequest, SearchResult, WriteMode, search_with_options};
use stac::api::{Fields, Sortby};

async fn ids(result: &mut SearchResult) -> Vec<String> {
    let mut ids = Vec::new();
    while let Some(batch) = result.batches.try_next().await.unwrap() {
        assert_eq!(batch.schema(), result.schema);
        let column = batch.column_by_name("id").unwrap().as_string::<i32>();
        ids.extend(column.iter().map(|id| id.unwrap().to_owned()));
    }
    ids
}

fn entries(root: &Path) -> usize {
    root.read_dir().unwrap().count()
}

#[tokio::test]
async fn order_spans_files_and_batches_with_ties_broken_by_id() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer().await;
    // Interleave numbers across two files so no single file is already in order.
    writer
        .write(reader(&items((0..20).step_by(2), 1), 3), WriteMode::Upsert)
        .await
        .unwrap();
    writer
        .write(reader(&items((1..20).step_by(2), 2), 3), WriteMode::Upsert)
        .await
        .unwrap();
    let table = fixture.table().await;
    let options = SearchOptions::default().with_scratch_root(fixture.scratch.path());
    let only_id = Fields {
        include: vec!["id".into()],
        exclude: vec![],
    };
    let expect = |numbers: &[usize]| numbers.iter().map(|n| item_id(*n)).collect::<Vec<_>>();
    // Every seventh Item has a null datetime, which sorts last in both directions.
    let ascending: Vec<usize> = (1..20).filter(|n| n % 7 != 0).chain([0, 7, 14]).collect();
    let descending: Vec<usize> = (1..20)
        .rev()
        .filter(|n| n % 7 != 0)
        .chain([0, 7, 14])
        .collect();
    for (sortby, limit, expected) in [
        // Hidden key, both directions, no limit.
        (vec![Sortby::asc("datetime")], None, expect(&ascending)),
        (vec![Sortby::desc("datetime")], None, expect(&descending)),
        // Ties at the limit fall back to ascending ID.
        (vec![Sortby::desc("revision")], Some(3), expect(&[1, 3, 5])),
        (vec![Sortby::asc("revision")], Some(3), expect(&[0, 2, 4])),
        // An explicit ID order replaces the implicit tie-breaker.
        (
            vec![Sortby::desc("revision"), Sortby::desc("id")],
            Some(3),
            expect(&[19, 17, 15]),
        ),
        (vec![Sortby::desc("id")], Some(2), expect(&[19, 18])),
    ] {
        let mut request = SearchRequest::new()
            .sortby(sortby.clone())
            .fields(only_id.clone());
        if let Some(limit) = limit {
            request = request.limit(limit);
        }
        let mut result = search_with_options(&table, request, options.clone())
            .await
            .unwrap();
        assert_eq!(result.schema.fields.len(), 1);
        assert_eq!(ids(&mut result).await, expected, "{sortby:?} {limit:?}");
        // The retained terminal stream no longer holds its spill directory.
        assert_eq!(entries(fixture.scratch.path()), 0);
    }
}

#[tokio::test]
async fn small_pools_spill_to_identical_results_and_respect_the_quota() {
    let fixture = Fixture::new().await;
    fixture
        .writer()
        .await
        .write(reader(&items(0..4000, 1), 512), WriteMode::Upsert)
        .await
        .unwrap();
    let table = fixture.table().await;
    let root = tempfile::tempdir().unwrap();
    std::fs::write(root.path().join("marker"), b"caller").unwrap();
    let request = || SearchRequest::new().sortby(vec![Sortby::desc("title")]);
    let collect = |options: SearchOptions| {
        let table = &table;
        async move {
            let mut result = search_with_options(table, request(), options).await?;
            let mut batches = Vec::new();
            while let Some(batch) = result.batches.try_next().await? {
                batches.push(batch);
            }
            Ok::<_, Error>((result.schema, batches))
        }
    };
    let base = SearchOptions::default().with_scratch_root(root.path());
    let small = base.clone().with_memory_bytes(1024 * 1024).unwrap();

    let (schema, expected) = collect(base).await.unwrap();
    let (spilled_schema, spilled) = collect(small.clone()).await.unwrap();
    assert_eq!(spilled_schema, schema);
    let concat = |batches: &[RecordBatch]| arrow_select::concat::concat_batches(&schema, batches);
    assert_eq!(concat(&spilled).unwrap(), concat(&expected).unwrap());
    assert_eq!(concat(&expected).unwrap().num_rows(), 4000);

    // The same pool cannot sort without spilling, or within a one-byte quota.
    for options in [
        small.clone().with_spill_enabled(false),
        small.with_spill_bytes(1).unwrap(),
    ] {
        assert!(matches!(
            collect(options).await,
            Err(Error::SearchExecution(_))
        ));
    }
    let names: Vec<_> = root
        .path()
        .read_dir()
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names, ["marker"]);
}

#[tokio::test]
async fn dropping_one_search_leaves_a_concurrent_search_intact() {
    let fixture = Fixture::new().await;
    fixture
        .writer()
        .await
        .write(reader(&items(0..3000, 1), 512), WriteMode::Upsert)
        .await
        .unwrap();
    let table = fixture.table().await;
    let root = fixture.scratch.path();
    let options = SearchOptions::default()
        .with_scratch_root(root)
        .with_memory_bytes(256 * 1024)
        .unwrap();
    let request = SearchRequest::new()
        .sortby(vec![Sortby::asc("title")])
        .fields(Fields {
            include: vec!["id".into()],
            exclude: vec![],
        });
    let mut kept = search_with_options(&table, request.clone(), options.clone())
        .await
        .unwrap();
    let mut dropped = search_with_options(&table, request, options).await.unwrap();
    assert_eq!(entries(root), 2);
    assert!(dropped.batches.try_next().await.unwrap().is_some());
    drop(dropped);
    assert_eq!(entries(root), 1);

    let mut expected: Vec<_> = (0..3000).map(item_id).collect();
    // Titles sort as strings, so "Item 10 ..." precedes "Item 2 ...".
    expected.sort_by_key(|id| format!("Item {} revision 1", id[5..].parse::<usize>().unwrap()));
    assert_eq!(ids(&mut kept).await, expected);
    assert_eq!(entries(root), 0);
}
