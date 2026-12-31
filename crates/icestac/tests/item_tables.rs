//! Item tables linked to Collections through the public `StacCatalog` API.

pub mod common;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use async_trait::async_trait;
use common::{COLLECTION, Fixture, items, reader};
use futures::TryStreamExt;
use iceberg::memory::MemoryCatalog;
use iceberg::spec::Schema;
use iceberg::table::Table;
use iceberg::{
    Catalog as IcebergCatalog, Error as IcebergError, ErrorKind, Namespace, NamespaceIdent,
    TableCommit, TableCreation, TableIdent, UpdateTableResult,
};
use icestac::{Error, SearchRequest, StacCatalog, WriteMode, item_schema, search};
use stac::{Catalog, Collection, Link, Value};
use tempfile::tempdir;

const ICEBERG: &str = "application/x-apache-iceberg";

/// The Catalog and Collection table, in the same namespace as the fixture's Item table.
fn catalog_table(fixture: &Fixture) -> TableIdent {
    TableIdent::new(fixture.ident.namespace().clone(), "catalog".into())
}

fn open(fixture: &Fixture, catalog: Arc<dyn IcebergCatalog>) -> StacCatalog {
    StacCatalog::new(catalog, catalog_table(fixture))
}

/// A catalog holding the root, [`COLLECTION`] and a second Collection `other`.
async fn setup() -> (Fixture, StacCatalog) {
    let fixture = Fixture::new().await;
    let stac = open(&fixture, fixture.catalog.clone());
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    for id in [COLLECTION, "other"] {
        stac.create_collection(Collection::new(id, "Items"), &[])
            .await
            .unwrap();
    }
    (fixture, stac)
}

fn schema() -> Schema {
    item_schema(items([], 0).schema_ref()).unwrap()
}

/// The `(href, type)` of every `items` link on the Collection `id`.
async fn item_links(stac: &StacCatalog, id: &str) -> Vec<(String, Option<String>)> {
    let Some(Value::Collection(collection)) = stac.get(id).await.unwrap() else {
        panic!("no Collection `{id}`");
    };
    let links = collection.links.into_iter();
    links
        .filter(|link| link.rel == "items")
        .map(|link| (link.href, link.r#type))
        .collect()
}

fn iceberg_link(table: &str) -> (String, Option<String>) {
    (format!("./{table}"), Some(ICEBERG.into()))
}

/// The rule reported by an `InvalidItemTable` error.
fn refused<T: std::fmt::Debug>(result: icestac::Result<T>) -> String {
    match result {
        Err(Error::InvalidItemTable { reason, .. }) => reason,
        other => panic!("expected InvalidItemTable, got {other:?}"),
    }
}

fn snapshots(table: &Table) -> usize {
    table.metadata().snapshots().count()
}

fn physical_ids(file: &iceberg::spec::DataFile) -> Vec<String> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let input = std::fs::File::open(file.file_path().trim_start_matches("file://")).unwrap();
    let mut ids = Vec::new();
    for batch in ParquetRecordBatchReaderBuilder::try_new(input)
        .unwrap()
        .build()
        .unwrap()
    {
        let batch = batch.unwrap();
        ids.extend(
            batch
                .column_by_name("id")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .map(|s| s.unwrap().to_owned()),
        );
    }
    ids
}

#[tokio::test]
async fn writer_rejects_replaced_table_and_fresh_writer_follows_name() {
    use iceberg::spec::FormatVersion;

    let (fixture, stac) = setup().await;
    stac.create_item_table(COLLECTION, "replaceable", schema())
        .await
        .unwrap();
    let original = stac.item_table(COLLECTION).await.unwrap();
    let ident = original.identifier().clone();
    let writer = stac
        .item_writer(COLLECTION, fixture.scratch.path().into())
        .await
        .unwrap();

    fixture.catalog.drop_table(&ident).await.unwrap();
    let replacement = fixture
        .catalog
        .create_table(
            ident.namespace(),
            TableCreation::builder()
                .name(ident.name().into())
                .schema(schema())
                .format_version(FormatVersion::V3)
                .build(),
        )
        .await
        .unwrap();
    let old_uuid = original.metadata().uuid();
    let new_uuid = replacement.metadata().uuid();
    assert_ne!(old_uuid, new_uuid);
    let before = replacement.metadata().clone();

    for _ in 0..2 {
        let error = writer
            .write(reader(&items([1], 1), 1), WriteMode::Append)
            .await
            .unwrap_err();
        assert!(
            matches!(error, Error::ItemTableReplaced { table, expected, actual }
            if table == ident && expected == old_uuid && actual == new_uuid)
        );
        assert_eq!(
            fixture.catalog.load_table(&ident).await.unwrap().metadata(),
            &before
        );
        assert_eq!(
            std::fs::read_dir(fixture.scratch.path()).unwrap().count(),
            0
        );
    }

    let fresh = stac
        .item_writer(COLLECTION, fixture.scratch.path().into())
        .await
        .unwrap();
    fresh
        .write(reader(&items([1], 1), 1), WriteMode::Append)
        .await
        .unwrap();
    let current = fixture.catalog.load_table(&ident).await.unwrap();
    assert_eq!(current.metadata().uuid(), new_uuid);
    assert_eq!(snapshots(&current), 1);
}

#[tokio::test]
async fn sort_only_keeps_nulls_first_across_output_batches() {
    use iceberg::spec::{NullOrder, SortDirection, SortField, SortOrder, Transform};

    let (_fixture, stac) = setup().await;
    let schema = schema();
    let order = SortOrder::builder()
        .with_sort_field(SortField {
            source_id: schema.field_by_name("datetime").unwrap().id,
            transform: Transform::Identity,
            direction: SortDirection::Descending,
            null_order: NullOrder::First,
        })
        .build(&schema)
        .unwrap();
    stac.create_item_table_with_layout(COLLECTION, "ordered", schema, None, Some(order))
        .await
        .unwrap();
    let scratch = tempdir().unwrap();
    let writer = stac
        .item_writer(COLLECTION, scratch.path().into())
        .await
        .unwrap();
    writer
        .write(reader(&items(0..2050, 1), 113), WriteMode::Append)
        .await
        .unwrap();
    let table = stac.item_table(COLLECTION).await.unwrap();
    let manifests = table
        .manifest_list_reader(table.metadata().current_snapshot().unwrap())
        .load()
        .await
        .unwrap();
    let manifest = table
        .manifest_reader()
        .read(&manifests.entries()[0])
        .await
        .unwrap();
    let file = manifest.entries()[0].data_file();
    assert_eq!(file.record_count(), 2050);
    let mut ids = physical_ids(file);
    // Every seventh fixture timestamp is null. Ties have no specified order.
    let mut expected = (0..2050)
        .step_by(7)
        .map(common::item_id)
        .collect::<Vec<_>>();
    ids[..expected.len()].sort();
    expected.extend((0..2050).rev().filter(|n| n % 7 != 0).map(common::item_id));
    assert_eq!(ids, expected);
}

#[tokio::test]
async fn partition_only_writes_use_iceberg_transform_values() {
    use iceberg::spec::{Literal, PartitionSpec, Struct, Transform};
    // The fixture starts at 2023-11-14 22:13:20 UTC; one minute per ID.
    for (transform, value) in [
        (Transform::Year, Literal::int(53)),
        (Transform::Day, Literal::date(19675)),
        (Transform::Hour, Literal::int(472222)),
    ] {
        let (_fixture, stac) = setup().await;
        let spec = PartitionSpec::builder(schema())
            .add_partition_field("collection", "source", Transform::Identity)
            .unwrap()
            .add_partition_field("datetime", "period", transform)
            .unwrap()
            .build()
            .unwrap();
        stac.create_item_table_with_layout(
            COLLECTION,
            "periods",
            schema(),
            Some(spec.into()),
            None,
        )
        .await
        .unwrap();
        let scratch = tempdir().unwrap();
        let writer = stac
            .item_writer(COLLECTION, scratch.path().into())
            .await
            .unwrap();
        writer
            .write(reader(&items([1, 2], 1), 1), WriteMode::Append)
            .await
            .unwrap();
        let table = stac.item_table(COLLECTION).await.unwrap();
        let manifests = table
            .manifest_list_reader(table.metadata().current_snapshot().unwrap())
            .load()
            .await
            .unwrap();
        assert_eq!(manifests.entries().len(), 1);
        let manifest = table
            .manifest_reader()
            .read(&manifests.entries()[0])
            .await
            .unwrap();
        assert_eq!(manifest.entries().len(), 1);
        let file = manifest.entries()[0].data_file();
        assert_eq!(file.record_count(), 2);
        assert_eq!(
            file.partition(),
            &Struct::from_iter([Some(Literal::string(COLLECTION)), Some(value)])
        );
        assert_eq!(file.sort_order_id().unwrap_or_default(), 0);
    }
}

#[tokio::test]
async fn writer_sorts_across_batches_and_moves_corrections_between_months() {
    use arrow_array::{Int64Array, RecordBatch, TimestampMillisecondArray};
    use arrow_schema::{DataType, Field};
    use iceberg::spec::{
        Literal, NullOrder, PartitionSpec, SortDirection, SortField, SortOrder, Struct, Transform,
    };

    fn batch(rows: &[(usize, Option<i64>, Option<i64>)]) -> RecordBatch {
        let base = items(rows.iter().map(|r| r.0), 1);
        let mut columns = base.columns().to_vec();
        let dates = TimestampMillisecondArray::from_iter(
            rows.iter().map(|r| r.1.map(|day| day * 86_400_000)),
        )
        .with_timezone("UTC");
        columns[base.schema().index_of("datetime").unwrap()] = Arc::new(dates);
        let mut fields = base.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("hilbert_key", DataType::Int64, true)));
        columns.push(Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.2))));
        RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap()
    }

    async fn files(table: &Table) -> Vec<(Struct, Vec<String>)> {
        let snapshot = table.metadata().current_snapshot().unwrap();
        let manifests = table.manifest_list_reader(snapshot).load().await.unwrap();
        let mut files = vec![];
        for entry in manifests.entries() {
            let manifest = table.manifest_reader().read(entry).await.unwrap();
            for live in manifest.entries().iter().filter(|f| f.is_alive()) {
                let file = live.data_file();
                assert_eq!(
                    entry.partition_spec_id,
                    table.metadata().default_partition_spec_id()
                );
                assert_eq!(
                    i64::from(file.sort_order_id().unwrap()),
                    table.metadata().default_sort_order_id()
                );
                files.push((file.partition().clone(), physical_ids(file)));
            }
        }
        files.sort_by(|a, b| a.1.cmp(&b.1));
        files
    }

    let (_fixture, stac) = setup().await;
    let first = batch(&[
        (1, Some(0), Some(5)),
        (2, Some(35), Some(4)),
        (3, Some(1), None),
        (4, Some(2), Some(5)),
        (5, None, Some(8)),
        (6, Some(3), Some(1)),
    ]);
    let schema = item_schema(first.schema_ref()).unwrap();
    let spec = PartitionSpec::builder(schema.clone())
        .add_partition_field("datetime", "month", Transform::Month)
        .unwrap()
        .build()
        .unwrap();
    let key = |name, direction, null_order| SortField {
        source_id: schema.field_by_name(name).unwrap().id,
        transform: Transform::Identity,
        direction,
        null_order,
    };
    let order = SortOrder::builder()
        .with_sort_field(key(
            "hilbert_key",
            SortDirection::Ascending,
            NullOrder::Last,
        ))
        .with_sort_field(key("id", SortDirection::Descending, NullOrder::First))
        .build(&schema)
        .unwrap();
    stac.create_item_table_with_layout(
        COLLECTION,
        "monthly",
        schema,
        Some(spec.into()),
        Some(order),
    )
    .await
    .unwrap();
    let scratch = tempdir().unwrap();
    let writer = stac
        .item_writer(COLLECTION, scratch.path().into())
        .await
        .unwrap();
    writer
        .write(reader(&first, 2), WriteMode::Append)
        .await
        .unwrap();
    let expected = |month: Option<i32>, ids: &[usize]| {
        (
            Struct::from_iter([month.map(Literal::int)]),
            ids.iter().copied().map(common::item_id).collect::<Vec<_>>(),
        )
    };
    assert_eq!(
        files(&stac.item_table(COLLECTION).await.unwrap()).await,
        vec![
            expected(Some(1), &[2]),
            expected(None, &[5]),
            expected(Some(0), &[6, 4, 1, 3])
        ]
    );
    let changes = batch(&[
        (4, Some(32), Some(0)),
        (2, Some(34), Some(7)),
        (7, Some(2), Some(2)),
    ]);
    let write = writer
        .write(reader(&changes, 1), WriteMode::Upsert)
        .await
        .unwrap();
    assert_eq!((write.inserted, write.replaced), (1, 2));
    let table = stac.item_table(COLLECTION).await.unwrap();
    assert_eq!(
        files(&table).await,
        vec![
            expected(Some(1), &[4, 2]),
            expected(None, &[5]),
            expected(Some(0), &[6, 7, 1, 3])
        ]
    );
    assert_eq!(scratch.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn a_collection_finds_its_items_in_a_table_with_another_name() {
    let (fixture, stac) = setup().await;
    let mut api = Collection::new("with-api", "Also served by an API");
    api.links.push(
        Link::new("https://example.org/items", "items").r#type(Some("application/geo+json".into())),
    );
    stac.create_collection(api, &[]).await.unwrap();

    let created = stac
        .create_item_table(COLLECTION, "s2_l2a", schema())
        .await
        .unwrap();
    assert_eq!(created.identifier().name(), "s2_l2a");
    stac.create_item_table("with-api", "api.items-v1", schema())
        .await
        .unwrap();

    // A fresh handle resolves the link, then writes and searches by Collection ID.
    let stac = open(&fixture, fixture.catalog.clone());
    let table = stac.item_table(COLLECTION).await.unwrap();
    assert_eq!(table.identifier(), created.identifier());
    let scratch = tempdir().unwrap();
    let writer = |collection| stac.item_writer(collection, scratch.path().into());
    let batch = items(0..5, 1);
    // The table name is not accepted in place of the Collection ID.
    assert!(matches!(
        writer("s2_l2a").await,
        Err(Error::CollectionNotFound(_))
    ));
    assert!(matches!(writer("other").await, Err(Error::NoItemTable(_))));
    let written = writer(COLLECTION)
        .await
        .unwrap()
        .write(reader(&batch, 5), WriteMode::Upsert)
        .await
        .unwrap();
    assert_eq!(written.inserted, 5);
    assert_eq!(written.collection_links_replaced, 5);

    let table = stac.item_table(COLLECTION).await.unwrap();
    let found: Vec<_> = search(&table, SearchRequest::new())
        .await
        .unwrap()
        .batches
        .try_collect()
        .await
        .unwrap();
    assert_eq!(found.iter().map(|batch| batch.num_rows()).sum::<usize>(), 5);
    let collections = found[0].column_by_name("collection").unwrap();
    assert_eq!(collections.as_string::<i32>().value(0), COLLECTION);

    assert_eq!(
        item_links(&stac, COLLECTION).await,
        [iceberg_link("s2_l2a")]
    );
    // The managed link leaves the producer's own `items` link alone.
    assert_eq!(
        item_links(&stac, "with-api").await,
        [
            iceberg_link("api.items-v1"),
            (
                "https://example.org/items".into(),
                Some("application/geo+json".into())
            )
        ]
    );
}

#[tokio::test]
async fn managed_links_use_the_catalog_name_and_encoded_collection_id() {
    use arrow_array::{Array, ListArray, RecordBatch, StringArray, StructArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, Fields};

    let fixture = Fixture::new().await;
    let ident = TableIdent::new(fixture.ident.namespace().clone(), "records".into());
    let stac = StacCatalog::new(fixture.catalog.clone(), ident);
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    let id = "a/b #%";
    stac.create_collection(Collection::new(id, "Scenes"), &[])
        .await
        .unwrap();
    let fields = Fields::from(vec![
        Field::new("rel", DataType::Utf8, false),
        Field::new("href", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, true),
        Field::new("title", DataType::Utf8, true),
    ]);
    let values = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(StringArray::from(vec!["self", "collection", "related"])),
            Arc::new(StringArray::from(vec!["here", "old", "there"])),
            Arc::new(StringArray::from(vec![
                Some("application/json"),
                None,
                None,
            ])),
            Arc::new(StringArray::from(vec!["first", "obsolete", "last"])),
        ],
        None,
    );
    let links = ListArray::new(
        Arc::new(Field::new_struct("item", fields, false)),
        OffsetBuffer::from_lengths([3]),
        Arc::new(values),
        None,
    );
    let base = items([1], 1);
    let mut columns = base.columns().to_vec();
    let mut fields = base.schema().fields().to_vec();
    let index = base.schema().index_of("links").unwrap();
    fields[index] = Arc::new(Field::new("links", links.data_type().clone(), false));
    columns[index] = Arc::new(links);
    columns[base.schema().index_of("collection").unwrap()] = Arc::new(StringArray::from(vec![id]));
    let batch = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap();
    stac.create_item_table(id, "scenes", item_schema(batch.schema_ref()).unwrap())
        .await
        .unwrap();
    let writer = stac
        .item_writer(id, fixture.scratch.path().into())
        .await
        .unwrap();
    let result = writer
        .write(reader(&batch, 1), WriteMode::Upsert)
        .await
        .unwrap();
    assert_eq!(result.collection_links_replaced, 1);
    let table = stac.item_table(id).await.unwrap();
    let stored = search(&table, SearchRequest::new())
        .await
        .unwrap()
        .batches
        .try_next()
        .await
        .unwrap()
        .unwrap();
    let value = stored
        .column_by_name("links")
        .unwrap()
        .as_list::<i32>()
        .value(0);
    let strings = |name| {
        value
            .as_struct()
            .column_by_name(name)
            .unwrap()
            .as_string::<i32>()
            .iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        strings("rel"),
        [Some("self"), Some("collection"), Some("related")]
    );
    assert_eq!(
        strings("href"),
        [
            Some("here"),
            Some("./records#id=a%2Fb%20%23%25"),
            Some("there")
        ]
    );
    assert_eq!(
        strings("type"),
        [Some("application/json"), Some(ICEBERG), None]
    );
    assert_eq!(strings("title"), [Some("first"), None, Some("last")]);
}

#[tokio::test]
async fn links_an_existing_table_only_if_its_items_match() {
    let (fixture, stac) = setup().await;
    let name = fixture.ident.name();
    stac.link_item_table(COLLECTION, name).await.unwrap();
    stac.item_writer(COLLECTION, fixture.scratch.path().into())
        .await
        .unwrap()
        .write(reader(&items(0..5, 1), 5), WriteMode::Upsert)
        .await
        .unwrap();

    stac.unlink_item_table(COLLECTION).await.unwrap();
    let reason = refused(stac.link_item_table("other", name).await);
    assert!(reason.contains(COLLECTION), "{reason}");
    assert!(item_links(&stac, "other").await.is_empty());

    stac.link_item_table(COLLECTION, name).await.unwrap();
    assert_eq!(item_links(&stac, COLLECTION).await, [iceberg_link(name)]);

    // Repeating the link adds no commit.
    let records = || async {
        let table = fixture.catalog.load_table(&catalog_table(&fixture)).await;
        snapshots(&table.unwrap())
    };
    let before = records().await;
    stac.link_item_table(COLLECTION, name).await.unwrap();
    assert_eq!(records().await, before);
}

#[tokio::test]
async fn invalid_links_leave_no_table_or_link_behind() {
    let (fixture, stac) = setup().await;
    assert!(matches!(
        stac.item_table(COLLECTION).await,
        Err(Error::NoItemTable(id)) if id == COLLECTION
    ));
    // Neither a missing record nor a Catalog can have an Item table.
    for id in ["missing", "root"] {
        assert!(matches!(
            stac.create_item_table(id, "unused", schema()).await,
            Err(Error::CollectionNotFound(_))
        ));
        assert!(matches!(
            stac.item_table(id).await,
            Err(Error::CollectionNotFound(_))
        ));
    }
    for name in ["", ".", "..", "a/b", "../a", "a b", "a%2Fb", "ü"] {
        let reason = refused(stac.create_item_table(COLLECTION, name, schema()).await);
        assert!(reason.contains("may only use"), "{name}: {reason}");
        refused(stac.link_item_table(COLLECTION, name).await);
    }
    assert!(matches!(
        stac.link_item_table(COLLECTION, "missing").await,
        Err(Error::TableNotFound { table, .. }) if table.name() == "missing"
    ));
    // The catalog table is not an Item table.
    assert!(stac.link_item_table(COLLECTION, "catalog").await.is_err());
    let not_items = Schema::builder().build().unwrap();
    assert!(
        stac.create_item_table(COLLECTION, "unused", not_items)
            .await
            .is_err()
    );
    let existing = stac.create_item_table(COLLECTION, fixture.ident.name(), schema());
    assert!(refused(existing.await).contains("already exists"));

    stac.create_item_table(COLLECTION, "mine", schema())
        .await
        .unwrap();
    // One table per Collection, one Collection per table.
    for (id, name, expected) in [
        (COLLECTION, "second", "already links `mine`"),
        ("other", "mine", "`items.v1` already links it"),
    ] {
        let created = refused(stac.create_item_table(id, name, schema()).await);
        assert!(created.contains(expected), "{created}");
        let linked = refused(stac.link_item_table(id, name).await);
        assert!(linked.contains(expected), "{linked}");
    }
    assert!(item_links(&stac, "other").await.is_empty());
    let namespace = fixture.ident.namespace();
    let mut tables: Vec<_> = fixture
        .catalog
        .list_tables(namespace)
        .await
        .unwrap()
        .into_iter()
        .map(|table| table.name().to_owned())
        .collect();
    tables.sort();
    assert_eq!(tables, ["catalog", "items_table", "mine"]);

    // A link whose table is gone is broken, not empty, and is not refilled.
    let mine = TableIdent::new(namespace.clone(), "mine".into());
    fixture.catalog.drop_table(&mine).await.unwrap();
    assert!(matches!(
        stac.item_table(COLLECTION).await,
        Err(Error::TableNotFound { table, .. }) if table == mine
    ));
    let refill = stac.create_item_table(COLLECTION, "mine", schema());
    assert!(refused(refill.await).contains("already links this table"));
}

#[tokio::test]
async fn a_stale_base_conflicts_and_keeps_the_concurrent_change() {
    let (fixture, stac) = setup().await;
    // The write starts from the first load, which is stale once it returns.
    let faulty = FaultyCatalog::new(&fixture, Fault::ChangeAfterLoad(1));
    let result = open(&fixture, faulty)
        .create_catalog(Catalog::new("late", "Loses the race"), &[])
        .await;
    assert!(
        matches!(result, Err(Error::CommitConflict { .. })),
        "{result:?}"
    );
    assert!(stac.get("concurrent").await.unwrap().is_some());
    assert!(stac.get("late").await.unwrap().is_none());
}

#[tokio::test]
async fn a_failed_link_keeps_the_new_table_for_a_later_link() {
    let (fixture, stac) = setup().await;
    // Load 1 checks the request. Load 2 is the base of the link commit.
    let faulty = FaultyCatalog::new(&fixture, Fault::ChangeAfterLoad(2));
    let result = open(&fixture, faulty)
        .create_item_table(COLLECTION, "s2_l2a", schema())
        .await;
    let Err(Error::ItemTableNotLinked { table, source, .. }) = result else {
        panic!("expected ItemTableNotLinked, got {result:?}");
    };
    assert_eq!(table.name(), "s2_l2a");
    assert!(
        matches!(*source, Error::CommitConflict { .. }),
        "{source:?}"
    );
    assert!(matches!(
        stac.item_table(COLLECTION).await,
        Err(Error::NoItemTable(_))
    ));

    stac.link_item_table(COLLECTION, "s2_l2a").await.unwrap();
    assert_eq!(
        stac.item_table(COLLECTION).await.unwrap().identifier(),
        &table
    );
    assert!(stac.get("concurrent").await.unwrap().is_some());
}

#[tokio::test]
async fn linking_again_settles_an_unknown_commit() {
    let (fixture, stac) = setup().await;
    let faulty = FaultyCatalog::new(&fixture, Fault::LoseAcknowledgement);
    let result = open(&fixture, faulty)
        .create_item_table(COLLECTION, "s2_l2a", schema())
        .await;
    let Err(Error::ItemTableNotLinked { source, .. }) = result else {
        panic!("expected ItemTableNotLinked, got {result:?}");
    };
    assert!(matches!(*source, Error::CommitUnknown { .. }), "{source:?}");

    // The commit did land, so this finds the link instead of adding another.
    stac.link_item_table(COLLECTION, "s2_l2a").await.unwrap();
    assert_eq!(
        item_links(&stac, COLLECTION).await,
        [iceberg_link("s2_l2a")]
    );
}

#[tokio::test]
async fn unlinking_keeps_the_table_and_allows_deletion() {
    let (fixture, stac) = setup().await;
    assert!(matches!(
        stac.unlink_item_table(COLLECTION).await,
        Err(Error::NoItemTable(id)) if id == COLLECTION
    ));
    for id in ["missing", "root"] {
        assert!(matches!(
            stac.unlink_item_table(id).await,
            Err(Error::CollectionNotFound(_))
        ));
    }

    let name = fixture.ident.name();
    stac.link_item_table(COLLECTION, name).await.unwrap();
    stac.item_writer(COLLECTION, fixture.scratch.path().into())
        .await
        .unwrap()
        .write(reader(&items(0..5, 1), 5), WriteMode::Upsert)
        .await
        .unwrap();

    // Metadata changes keep the link. Deletion refuses to orphan the table.
    let mut edited = Collection::new(COLLECTION, "Edited");
    let api = Link::new("https://example.org/items", "items");
    edited.links.push(api);
    stac.replace_collection(edited).await.unwrap();
    let api = ("https://example.org/items".to_owned(), None);
    assert_eq!(
        item_links(&stac, COLLECTION).await,
        [iceberg_link(name), api.clone()]
    );
    assert!(matches!(
        stac.delete(COLLECTION).await,
        Err(Error::InvalidChange { reason, .. }) if reason.contains("Item table")
    ));

    // Unlinking leaves the producer's link and the table's Items.
    let before = fixture.catalog.load_table(&fixture.ident).await.unwrap();
    stac.unlink_item_table(COLLECTION).await.unwrap();
    assert_eq!(item_links(&stac, COLLECTION).await, [api]);
    let relinked = stac.link_item_table(COLLECTION, name).await.unwrap();
    assert_eq!(relinked.metadata_location(), before.metadata_location());

    stac.unlink_item_table(COLLECTION).await.unwrap();
    stac.delete(COLLECTION).await.unwrap();
    assert!(stac.get(COLLECTION).await.unwrap().is_none());
    let after = fixture.catalog.load_table(&fixture.ident).await.unwrap();
    assert_eq!(after.metadata_location(), before.metadata_location());

    // A link whose table is already gone can be cleared too.
    stac.create_item_table("other", "gone", schema())
        .await
        .unwrap();
    let gone = TableIdent::new(fixture.ident.namespace().clone(), "gone".into());
    fixture.catalog.drop_table(&gone).await.unwrap();
    stac.unlink_item_table("other").await.unwrap();
    assert!(item_links(&stac, "other").await.is_empty());
}

#[tokio::test]
async fn stale_mutations_conflict_and_change_nothing() {
    for operation in ["replace", "set_parents", "delete", "unlink"] {
        let (fixture, stac) = setup().await;
        stac.create_catalog(Catalog::new("group", "Another parent"), &[])
            .await
            .unwrap();
        stac.create_item_table(COLLECTION, "s2_l2a", schema())
            .await
            .unwrap();
        let before = stac.list().await.unwrap();

        let faulty = FaultyCatalog::new(&fixture, Fault::ChangeAfterLoad(1));
        let stale = open(&fixture, faulty);
        let result = match operation {
            "replace" => {
                let edited = Collection::new("other", "Edited");
                stale.replace_collection(edited).await
            }
            "set_parents" => stale.set_parents("other", &["group"]).await,
            "delete" => stale.delete("other").await,
            _ => stale.unlink_item_table(COLLECTION).await,
        };
        assert!(
            matches!(result, Err(Error::CommitConflict { .. })),
            "{operation}: {result:?}"
        );
        // Undo the concurrent change; everything else is as it was.
        stac.delete("concurrent").await.unwrap();
        assert_eq!(stac.list().await.unwrap(), before, "{operation}");
    }
}

#[tokio::test]
async fn repeating_a_removal_settles_an_unknown_commit() {
    let (fixture, stac) = setup().await;
    stac.create_item_table(COLLECTION, "s2_l2a", schema())
        .await
        .unwrap();
    let flaky = || {
        open(
            &fixture,
            FaultyCatalog::new(&fixture, Fault::LoseAcknowledgement),
        )
    };

    let unlinked = flaky().unlink_item_table(COLLECTION).await;
    assert!(matches!(unlinked, Err(Error::CommitUnknown { .. })));
    assert!(matches!(
        stac.unlink_item_table(COLLECTION).await,
        Err(Error::NoItemTable(_))
    ));
    let deleted = flaky().delete(COLLECTION).await;
    assert!(matches!(deleted, Err(Error::CommitUnknown { .. })));
    assert!(matches!(
        stac.delete(COLLECTION).await,
        Err(Error::RecordNotFound(id)) if id == COLLECTION
    ));
}

#[test]
fn futures_can_move_between_threads() {
    fn assert_send<T: Send>(_: T) {}
    // Type checks only; nothing here is polled.
    let _ = |stac: &StacCatalog, schema: Schema| {
        assert_send(stac.create_item_table("a", "b", schema));
        assert_send(stac.link_item_table("a", "b"));
        assert_send(stac.item_table("a"));
        assert_send(stac.unlink_item_table("a"));
        assert_send(stac.set_parents("a", &["b"]));
        assert_send(stac.delete("a"));
        assert_send(stac.replace_catalog(Catalog::new("a", "b")));
        assert_send(stac.replace_collection(Collection::new("a", "b")));
    };
}

#[derive(Debug)]
enum Fault {
    /// Return the nth load of the catalog table as it was before another
    /// writer adds the Catalog `concurrent`.
    ChangeAfterLoad(usize),
    /// Apply the first update, then report a failure.
    LoseAcknowledgement,
}

/// The fixture's real catalog with one fault, and only the calls these tests need.
#[derive(Debug)]
struct FaultyCatalog {
    inner: Arc<MemoryCatalog>,
    catalog_table: TableIdent,
    fault: Mutex<Option<Fault>>,
}

impl FaultyCatalog {
    fn new(fixture: &Fixture, fault: Fault) -> Arc<Self> {
        Arc::new(Self {
            inner: fixture.catalog.clone(),
            catalog_table: catalog_table(fixture),
            fault: Mutex::new(Some(fault)),
        })
    }
}

#[async_trait]
impl IcebergCatalog for FaultyCatalog {
    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        let table = self.inner.load_table(ident).await?;
        let change = {
            // Drop the lock before awaiting below.
            let mut fault = self.fault.lock().unwrap();
            match &mut *fault {
                Some(Fault::ChangeAfterLoad(remaining)) if *ident == self.catalog_table => {
                    *remaining -= 1;
                    let now = *remaining == 0;
                    if now {
                        *fault = None;
                    }
                    now
                }
                _ => false,
            }
        };
        if change {
            StacCatalog::new(self.inner.clone(), self.catalog_table.clone())
                .create_catalog(Catalog::new("concurrent", "Wins the race"), &[])
                .await
                .unwrap();
        }
        Ok(table)
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<UpdateTableResult> {
        let result = self.inner.update_table(commit).await?;
        match self.fault.lock().unwrap().take() {
            Some(Fault::LoseAcknowledgement) => Err(IcebergError::new(
                ErrorKind::Unexpected,
                "lost acknowledgement",
            )),
            _ => Ok(result),
        }
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn list_namespaces(
        &self,
        _: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        unimplemented!()
    }

    async fn create_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        unimplemented!()
    }

    async fn get_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<Namespace> {
        unimplemented!()
    }

    async fn namespace_exists(&self, _: &NamespaceIdent) -> iceberg::Result<bool> {
        unimplemented!()
    }

    async fn update_namespace(
        &self,
        _: &NamespaceIdent,
        _: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn drop_namespace(&self, _: &NamespaceIdent) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn list_tables(&self, _: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        unimplemented!()
    }

    async fn drop_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn purge_table(&self, _: &TableIdent) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn rename_table(&self, _: &TableIdent, _: &TableIdent) -> iceberg::Result<()> {
        unimplemented!()
    }

    async fn register_table(&self, _: &TableIdent, _: String) -> iceberg::Result<Table> {
        unimplemented!()
    }

    async fn unregister_table(&self, _: &TableIdent) -> iceberg::Result<Table> {
        unimplemented!()
    }
}
