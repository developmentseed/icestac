//! Public reader behavior on local v3 tables.

pub mod common;
#[path = "search/snapshot.rs"]
mod snapshot;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::{Array, BinaryArray, Int32Array, RecordBatch, TimestampMillisecondArray};
use arrow_schema::{Field, Schema};
use common::{Fixture, item_id, items, reader, scan_snapshot};
use futures::TryStreamExt;
use geo::{Geometry, polygon};
use iceberg::io::{FileIOBuilder, LocalFsStorageFactory, Storage, StorageConfig, StorageFactory};
use iceberg::spec::{PrimitiveType, Type};
use iceberg::table::Table;
use iceberg::transaction::{AddColumn, ApplyTransactionAction, Transaction};
use icestac::{Error, SearchFilter, SearchOptions, SearchRequest, search, search_with_options};
use serde::{Deserialize, Serialize};
use stac::Bbox;
use stac::api::{Fields, Sortby};
use wkb::writer::{WriteOptions, write_geometry};

#[tokio::test]
async fn owned_stream_matches_native_snapshot_after_another_post() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer();
    let empty = fixture.table().await;
    writer.post(reader(&items(0..9, 1), 3)).await.unwrap();
    let stale = fixture.table().await;
    writer.post(reader(&items(5..12, 2), 3)).await.unwrap();

    let mut before = search(&empty, SearchRequest::new()).await.unwrap();
    assert_eq!(before.snapshot_id, None);
    assert!(before.batches.try_next().await.unwrap().is_none());
    let mut result = search(&stale, SearchRequest::new()).await.unwrap();
    assert_eq!(result.snapshot_id, stale.metadata().current_snapshot_id());
    assert_eq!(result.schema, before.schema);
    let mut expected = scan_snapshot(&stale, result.snapshot_id.unwrap()).await;
    drop(stale);
    while let Some(batch) = result.batches.try_next().await.unwrap() {
        assert_eq!(batch.schema(), result.schema);
        for (i, id) in batch
            .column_by_name("id")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .enumerate()
        {
            let row = expected.remove(id.unwrap()).unwrap();
            assert_eq!(batch.slice(i, 1), row.values);
        }
    }
    assert!(expected.is_empty());
}

#[tokio::test]
async fn combined_search_orders_before_limit_and_hides_inputs() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer();
    for numbers in [[6, 4, 2, 0], [7, 5, 3, 1]] {
        writer.post(reader(&items(numbers, 1), 2)).await.unwrap();
    }
    for filter in [
        SearchFilter::text("revision IN (1, 2) AND title LIKE 'Item %'"),
        SearchFilter::json(r#"{"op":"between","args":[{"property":"revision"},0,2]}"#).unwrap(),
    ] {
        let request = SearchRequest::new()
            .ids([1, 2, 3, 4, 6, 7].map(item_id).to_vec())
            .datetime("2023-11-14T23:15:20+01:00/..")
            .bbox(Bbox::TwoDimensional([1., 1., 5., 5.]))
            .filter(filter)
            .sortby(vec![Sortby::desc("datetime")])
            .fields(Fields {
                include: vec!["title".into(), "id".into(), "geometry".into()],
                exclude: vec!["geometry".into()],
            })
            .limit(2);
        let options = SearchOptions::default().with_scratch_root(fixture.scratch.path());
        let mut result = search_with_options(&fixture.table().await, request, options)
            .await
            .unwrap();
        assert_eq!(
            result
                .schema
                .fields
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            ["id", "title"]
        );
        let mut ids = Vec::new();
        while let Some(batch) = result.batches.try_next().await.unwrap() {
            assert_eq!(batch.schema(), result.schema);
            ids.extend(
                batch
                    .column(0)
                    .as_string::<i32>()
                    .iter()
                    .map(|id| id.unwrap().to_owned()),
            );
        }
        assert_eq!(ids, [item_id(4), item_id(3)]);
    }
}

#[tokio::test]
async fn hidden_native_predicates_and_cql_timestamps_agree_at_boundaries() {
    let fixture = Fixture::new().await;
    fixture
        .writer()
        .post(reader(&items(0..5, 1), 3))
        .await
        .unwrap();
    let table = fixture.table().await;
    for request in [
        SearchRequest::new().datetime("2023-11-14T22:15:20Z/2023-11-14T22:16:20Z"),
        SearchRequest::new().filter(SearchFilter::text("datetime >= TIMESTAMP('2023-11-14T22:15:20Z')")),
        SearchRequest::new().filter(SearchFilter::json(r#"{"op":"not","args":[{"op":"<","args":[{"property":"datetime"},{"timestamp":"2023-11-14T22:15:20Z"}]}]}"#).unwrap()),
    ] {
        let request = request.ids([0, 1, 2, 3].map(item_id).to_vec())
            .sortby(vec![Sortby::desc("revision")])
            .fields(Fields { include: vec!["title".into()], exclude: vec![] });
        let mut result = search(&table, request).await.unwrap();
        let mut titles = Vec::new();
        while let Some(batch) = result.batches.try_next().await.unwrap() {
            titles.extend(batch.column(0).as_string::<i32>().iter().map(|v| v.unwrap().to_owned()));
        }
        assert_eq!(titles, ["Item 2 revision 1", "Item 3 revision 1"]);
    }
}

#[tokio::test]
async fn exact_intersection_rejects_holes_and_reports_invalid_candidates_through_the_stream() {
    let fixture = Fixture::new().await;
    let writer = fixture.writer();
    let valid = polygon!(
        exterior: [(x:0., y:0.), (x:6., y:0.), (x:6., y:6.), (x:0., y:6.), (x:0., y:0.)],
        interiors: [[(x:1., y:1.), (x:1., y:5.), (x:5., y:5.), (x:5., y:1.), (x:1., y:1.)]],
    );
    let crossed = polygon![(x:0., y:0.), (x:6., y:6.), (x:6., y:0.), (x:0., y:6.), (x:0., y:0.)];
    for (n, shape) in [valid, crossed].into_iter().enumerate() {
        let mut bytes = Vec::new();
        write_geometry(
            &mut bytes,
            &Geometry::Polygon(shape),
            &WriteOptions::default(),
        )
        .unwrap();
        let base = items([n], 1);
        let mut columns = base.columns().to_vec();
        columns[base.schema().index_of("geometry").unwrap()] =
            Arc::new(BinaryArray::from_iter_values([bytes]));
        let batch = RecordBatch::try_new(base.schema(), columns).unwrap();
        writer.post(reader(&batch, 1)).await.unwrap();
        let request = SearchRequest::new()
            .intersects(stac::Geometry::new_point([3., 3.]))
            .sortby(vec![Sortby::asc("id")]);
        let root = tempfile::tempdir().unwrap();
        let options = SearchOptions::default().with_scratch_root(root.path());
        let mut result = search_with_options(&fixture.table().await, request, options)
            .await
            .unwrap();
        if n == 0 {
            assert!(result.batches.try_next().await.unwrap().is_none());
        } else {
            assert!(matches!(
                result.batches.try_next().await,
                Err(Error::SearchExecution(_))
            ));
        }
        assert_eq!(root.path().read_dir().unwrap().count(), 0);
    }
}

#[tokio::test]
async fn schema_change_without_a_snapshot_uses_current_columns() {
    let fixture = Fixture::new().await;
    fixture
        .writer()
        .post(reader(&items([1], 1), 1))
        .await
        .unwrap();
    let original = fixture.table().await;
    let tx = Transaction::new(&original);
    let updated = tx
        .update_schema()
        .add_column(AddColumn::optional(
            "added",
            Type::Primitive(PrimitiveType::String),
        ))
        .apply(tx)
        .unwrap()
        .commit(fixture.catalog.as_ref())
        .await
        .unwrap();
    assert_eq!(
        updated.metadata().current_snapshot_id(),
        original.metadata().current_snapshot_id()
    );
    let mut result = search(
        &updated,
        SearchRequest::new().filter(SearchFilter::text("added IS NULL")),
    )
    .await
    .unwrap();
    let batch = result.batches.try_next().await.unwrap().unwrap();
    assert_eq!(batch.schema(), result.schema);
    assert_eq!(batch.column_by_name("added").unwrap().null_count(), 1);
}

#[tokio::test]
async fn temporal_endpoints_override_instants_independently_and_dots_are_literal() {
    // Item 0 has only an end. Item 1 starts before its instant; Item 2 falls back to it.
    let base = items([0, 1, 2], 1);
    let mut columns = base.columns().to_vec();
    let mut fields = base.schema().fields.to_vec();
    for (name, times) in [
        ("start_datetime", [None, Some(1_699_999_900_000), None]),
        ("end_datetime", [Some(1_700_000_000_000), None, None]),
    ] {
        let values = TimestampMillisecondArray::from_iter(times).with_timezone("UTC");
        fields.push(Arc::new(Field::new(name, values.data_type().clone(), true)));
        columns.push(Arc::new(values));
    }
    let scores = Int32Array::from(vec![3, 2, 1]);
    fields.push(Arc::new(Field::new(
        "test.score",
        scores.data_type().clone(),
        true,
    )));
    columns.push(Arc::new(scores));
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let fixture = Fixture::with_schema(batch.schema_ref(), None, Default::default()).await;
    fixture.writer().post(reader(&batch, 3)).await.unwrap();
    for (time, expected) in [
        ("2023-11-14T22:13:20Z", vec![2]),
        ("2023-11-14T22:13:20Z/..", vec![1, 2, 3]),
        ("../2023-11-14T22:13:20Z", vec![2]),
        ("2023-11-14T22:15:20Z", vec![1]),
        ("2023-11-14T22:15:20.0000001Z/..", vec![]),
    ] {
        let request = SearchRequest::new()
            .datetime(time)
            .filter(
                SearchFilter::json(r#"{"op":">","args":[{"property":"test.score"},0]}"#).unwrap(),
            )
            .sortby(vec![Sortby::asc("test.score")])
            .fields(Fields {
                include: vec!["test.score".into()],
                exclude: vec![],
            });
        let mut result = search(&fixture.table().await, request).await.unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = result.batches.try_next().await.unwrap() {
            assert_eq!(batch.schema(), result.schema);
            actual.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values(),
            );
        }
        assert_eq!(actual, expected, "{time}");
    }
}

// A fresh FileIO initializes its storage lazily at the first access. Forward
// to real local storage so the valid control exercises the same manifest.
#[derive(Debug, Serialize, Deserialize)]
struct ObservedStorage(#[serde(skip)] Arc<AtomicBool>);

#[typetag::serde]
impl StorageFactory for ObservedStorage {
    fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        self.0.store(true, Ordering::SeqCst);
        LocalFsStorageFactory.build(config)
    }
}

#[tokio::test]
async fn validation_and_empty_shortcuts_do_not_access_storage() {
    let fixture = Fixture::new().await;
    fixture
        .writer()
        .post(reader(&items([1], 1), 1))
        .await
        .unwrap();
    let accessed = Arc::new(AtomicBool::new(false));
    let table = Table::builder()
        .runtime(iceberg::Runtime::current())
        .identifier(fixture.ident.clone())
        .metadata(fixture.table().await.metadata_ref())
        .disable_cache()
        .file_io(FileIOBuilder::new(Arc::new(ObservedStorage(accessed.clone()))).build())
        .build()
        .unwrap();
    let invalid = SearchRequest::new().filter(SearchFilter::text("true OR missing = 2"));
    assert!(matches!(
        search(&table, invalid).await,
        Err(Error::UnknownSearchField(_))
    ));
    for request in [
        SearchRequest::new().limit(0),
        SearchRequest::new().filter(SearchFilter::text("false")),
        SearchRequest::new().filter(SearchFilter::json("false").unwrap()),
    ] {
        let mut result = search(&table, request).await.unwrap();
        assert!(result.snapshot_id.is_some());
        assert!(result.batches.try_next().await.unwrap().is_none());
    }
    assert!(!accessed.load(Ordering::SeqCst));
    let mut result = search(
        &table,
        SearchRequest::new().filter(SearchFilter::json("true").unwrap()),
    )
    .await
    .unwrap();
    assert!(result.batches.try_next().await.unwrap().is_some());
    assert!(accessed.load(Ordering::SeqCst));
}

#[tokio::test]
async fn empty_results_still_validate_every_clause() {
    let fixture = Fixture::new().await;
    let table = fixture.table().await;
    for request in [
        SearchRequest::new()
            .limit(0)
            .sortby(vec![Sortby::asc("missing")]),
        SearchRequest::new().filter(SearchFilter::text("true OR missing = 2")),
        SearchRequest::new()
            .filter(SearchFilter::json("false").unwrap())
            .fields(Fields {
                include: vec![],
                exclude: vec!["assets.data".into()],
            }),
    ] {
        assert!(matches!(
            search(&table, request).await,
            Err(Error::UnknownSearchField(_))
        ));
    }
    for request in [
        SearchRequest::new().filter(SearchFilter::text("false AND revision = '1'")),
        SearchRequest::new()
            .filter(SearchFilter::json(r#"{"op":"=","property":"id","args":[1,2]}"#).unwrap()),
        SearchRequest::new().datetime("../.."),
        SearchRequest::new().bbox(Bbox::ThreeDimensional([0.; 6])),
        SearchRequest::new().sortby(vec![Sortby::asc("assets")]),
    ] {
        assert!(search(&table, request).await.is_err());
    }
}
