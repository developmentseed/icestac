//! Spatial file skipping and exact XY intersection through the public search API.
//!
//! A file the search should skip is deleted from disk after the full scan. If
//! the reader opened it anyway, the stream would fail with an I/O error.

pub mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{BinaryArray, RecordBatch};
use common::{Fixture, Row, item_id, items, reader, scan_snapshot};
use futures::TryStreamExt;
use geo::{Geometry, Point, line_string, polygon};
use icestac::{Error, ItemWriter, SearchRequest, SearchResult, WriteMode, search};
use stac::Bbox;
use stac::api::{Fields, Sortby};
use wkb::writer::{WriteOptions, write_geometry};

fn wkb(shape: impl Into<Geometry>) -> Vec<u8> {
    let mut bytes = Vec::new();
    write_geometry(&mut bytes, &shape.into(), &WriteOptions::default()).unwrap();
    bytes
}

/// Post one file holding Items `n` with the given WKB, and return its path.
async fn post(fixture: &Fixture, writer: &ItemWriter, rows: &[(usize, Option<Vec<u8>>)]) -> String {
    let before = files(fixture).await;
    let base = items(rows.iter().map(|(n, _)| *n), 1);
    let mut columns = base.columns().to_vec();
    columns[base.schema().index_of("geometry").unwrap()] = Arc::new(BinaryArray::from_iter(
        rows.iter().map(|(_, g)| g.as_deref()),
    ));
    let batch = RecordBatch::try_new(base.schema(), columns).unwrap();
    writer
        .post(reader(&batch, rows.len()), WriteMode::Upsert)
        .await
        .unwrap();
    let mut added: Vec<_> = files(fixture)
        .await
        .into_iter()
        .filter(|path| !before.contains(path))
        .collect();
    assert_eq!(added.len(), 1);
    added.pop().unwrap()
}

async fn files(fixture: &Fixture) -> Vec<String> {
    let table = fixture.table().await;
    if table.metadata().current_snapshot_id().is_none() {
        return Vec::new();
    }
    let tasks: Vec<_> = table
        .scan()
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    tasks
        .iter()
        .map(|task| task.data_file_path().to_owned())
        .collect()
}

fn remove(path: &str) {
    std::fs::remove_file(path.strip_prefix("file://").unwrap_or(path)).unwrap();
}

/// Collect result rows by ID, checking each against the full scan.
async fn matches(result: &mut SearchResult, full: &BTreeMap<String, Row>) -> Vec<String> {
    let mut ids = Vec::new();
    while let Some(batch) = result.batches.try_next().await.unwrap() {
        assert_eq!(batch.schema(), result.schema);
        let column = batch.column_by_name("id").unwrap().as_string::<i32>();
        for (i, id) in column.iter().enumerate() {
            let id = id.unwrap();
            if result.schema.fields.len() == full[id].values.num_columns() {
                assert_eq!(batch.slice(i, 1), full[id].values);
            }
            ids.push(id.to_owned());
        }
    }
    ids.sort();
    ids
}

fn geometry(json: &str) -> stac::Geometry {
    serde_json::from_str(json).unwrap()
}

fn expect(numbers: &[usize]) -> Vec<String> {
    let mut ids: Vec<_> = numbers.iter().map(|n| item_id(*n)).collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn disjoint_files_are_skipped_and_spread_files_are_filtered_exactly() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer();
    let point = |x, y| Some(wkb(Point::new(x, y)));
    // Sorted placement: nearby Items share a file.
    post(
        &fixture,
        &writer,
        &[(0, point(1., 1.)), (1, point(5., 5.)), (2, point(5.1, 2.))],
    )
    .await;
    let far = post(
        &fixture,
        &writer,
        &[(3, point(100., 10.)), (4, point(101., 11.))],
    )
    .await;
    // Unsorted placement: one file spans the query without many hits. The
    // diagonal line's envelope covers the query but the line misses it.
    post(
        &fixture,
        &writer,
        &[
            (5, point(2., 2.)),
            (6, point(120., -40.)),
            (7, Some(wkb(line_string![(x: 6., y: 6.), (x: 20., y: 20.)]))),
            (8, None),
        ],
    )
    .await;
    let table = fixture.table().await;
    let full = scan_snapshot(&table, table.metadata().current_snapshot_id().unwrap()).await;
    remove(&far);

    // The northeast corner touches Item 1. The line starts just outside.
    let bbox = Bbox::TwoDimensional([0., 0., 6., 5.]);
    let mut result = search(&table, SearchRequest::new().bbox(bbox))
        .await
        .unwrap();
    assert_eq!(matches(&mut result, &full).await, expect(&[0, 1, 2, 5]));
    let line = geometry(r#"{"type":"LineString","coordinates":[[0,6],[6,6]]}"#);
    let mut result = search(&table, SearchRequest::new().intersects(line))
        .await
        .unwrap();
    assert_eq!(matches(&mut result, &full).await, expect(&[7]));

    // Limit and projection apply after exact intersection drops false positives.
    let request = SearchRequest::new()
        .bbox(Bbox::TwoDimensional([1.5, 1.5, 10., 4.]))
        .sortby(vec![Sortby::desc("id")])
        .fields(Fields {
            include: vec![],
            exclude: vec!["geometry".into()],
        })
        .limit(1);
    let mut result = search(&table, request).await.unwrap();
    assert!(result.schema.field_with_name("geometry").is_err());
    assert_eq!(matches(&mut result, &full).await, expect(&[5]));
}

#[tokio::test]
async fn antimeridian_poles_and_whole_world() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer();
    let point = |x, y| Some(wkb(Point::new(x, y)));
    post(&fixture, &writer, &[(0, point(175., 0.))]).await;
    post(&fixture, &writer, &[(1, point(-175., 0.))]).await;
    // A planar line from west to east lies in both halves of a wrapped bbox.
    post(
        &fixture,
        &writer,
        &[(
            2,
            Some(wkb(line_string![(x: -175., y: 5.), (x: 175., y: 5.)])),
        )],
    )
    .await;
    let origin = post(&fixture, &writer, &[(3, point(0., 0.))]).await;
    let north = post(&fixture, &writer, &[(4, point(0., 90.))]).await;
    let south = post(&fixture, &writer, &[(5, point(-180., -90.))]).await;
    let table = fixture.table().await;
    let full = scan_snapshot(&table, table.metadata().current_snapshot_id().unwrap()).await;

    let world = Bbox::TwoDimensional([-180., -90., 180., 90.]);
    let mut result = search(&table, SearchRequest::new().bbox(world))
        .await
        .unwrap();
    assert_eq!(
        matches(&mut result, &full).await,
        expect(&[0, 1, 2, 3, 4, 5])
    );

    remove(&origin);
    let north_pole = Bbox::TwoDimensional([-180., 85., 180., 90.]);
    remove(&south);
    let mut result = search(&table, SearchRequest::new().bbox(north_pole))
        .await
        .unwrap();
    assert_eq!(matches(&mut result, &full).await, expect(&[4]));

    remove(&north);
    for (bbox, expected) in [
        ([170., -10., -170., 10.], vec![0, 1, 2]),
        ([170., -10., 180., 10.], vec![0, 2]),
        ([-180., -10., -170., 10.], vec![1, 2]),
        // Touch the line's east end only.
        ([175., 5., -179., 5.], vec![2]),
    ] {
        let mut result = search(
            &table,
            SearchRequest::new().bbox(Bbox::TwoDimensional(bbox)),
        )
        .await
        .unwrap();
        assert_eq!(
            matches(&mut result, &full).await,
            expect(&expected),
            "{bbox:?}"
        );
    }
}

#[tokio::test]
async fn stored_z_uses_xy_and_query_z_is_rejected() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer();
    // ISO WKB PointZ: little-endian, type 1001, then x, y and z.
    let mut point_z = vec![1_u8, 0xe9, 0x03, 0, 0];
    for value in [3_f64, 3., 100.] {
        point_z.extend(value.to_le_bytes());
    }
    post(&fixture, &writer, &[(0, Some(point_z))]).await;
    let table = fixture.table().await;
    let full = scan_snapshot(&table, table.metadata().current_snapshot_id().unwrap()).await;

    let bbox = Bbox::TwoDimensional([2., 2., 4., 4.]);
    let mut result = search(&table, SearchRequest::new().bbox(bbox))
        .await
        .unwrap();
    assert_eq!(matches(&mut result, &full).await, expect(&[0]));
    for request in [
        SearchRequest::new().bbox(Bbox::ThreeDimensional([2., 2., 0., 4., 4., 200.])),
        SearchRequest::new().intersects(geometry(r#"{"type":"Point","coordinates":[3,3,100]}"#)),
    ] {
        assert!(matches!(
            search(&table, request).await,
            Err(Error::InvalidSearchInput {
                field: "spatial",
                ..
            })
        ));
    }
}

#[tokio::test]
async fn files_without_geometry_bounds_are_still_read() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer();
    let unknown = post(&fixture, &writer, &[(0, None), (1, None)]).await;
    let table = fixture.table().await;
    let full = scan_snapshot(&table, table.metadata().current_snapshot_id().unwrap()).await;
    let request = || SearchRequest::new().bbox(Bbox::TwoDimensional([0., 0., 1., 1.]));

    let mut result = search(&table, request()).await.unwrap();
    assert!(matches(&mut result, &full).await.is_empty());
    // Without bounds the file must remain a candidate, so removing it fails the read.
    remove(&unknown);
    let mut result = search(&table, request()).await.unwrap();
    assert!(result.batches.try_next().await.is_err());
}

/// A geometry that search could not evaluate never reaches the table, so it
/// cannot fail later searches of the valid Items around it.
#[tokio::test]
async fn post_rejects_a_self_intersecting_polygon_and_leaves_the_table_unchanged() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer();
    let point = |x, y| Some(wkb(Point::new(x, y)));
    post(&fixture, &writer, &[(0, point(1., 1.))]).await;
    let before = fixture.table().await;

    let bowtie = polygon![
        (x: 0., y: 0.),
        (x: 2., y: 2.),
        (x: 2., y: 0.),
        (x: 0., y: 2.),
        (x: 0., y: 0.),
    ];
    let base = items([1, 2], 1);
    let mut columns = base.columns().to_vec();
    columns[base.schema().index_of("geometry").unwrap()] = Arc::new(BinaryArray::from_iter(
        [point(5., 5.), Some(wkb(bowtie))]
            .iter()
            .map(Option::as_deref),
    ));
    let batch = RecordBatch::try_new(base.schema(), columns).unwrap();
    let error = writer
        .post(reader(&batch, 2), WriteMode::Upsert)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::InvalidValue { field, row: 1, .. } if field == "geometry"),
        "{error:?}"
    );

    let table = fixture.table().await;
    assert_eq!(table.metadata(), before.metadata());
    let full = scan_snapshot(&table, table.metadata().current_snapshot_id().unwrap()).await;
    let request = SearchRequest::new().bbox(Bbox::TwoDimensional([0., 0., 6., 6.]));
    let mut result = search(&table, request).await.unwrap();
    assert_eq!(matches(&mut result, &full).await, expect(&[0]));
}
