//! Catalog and Collection records through the public `StacCatalog` API.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch};
use futures::TryStreamExt;
use iceberg::arrow::ArrowReaderOptions;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::{Catalog as _, CatalogBuilder, NamespaceIdent, TableIdent};
use icestac::{Error, StacCatalog};
use serde_json::json;
use stac::{Bbox, Catalog, Collection, Link, Value};
use tempfile::{TempDir, tempdir};

/// A local warehouse that lives as long as the returned directory.
struct Fixture {
    _warehouse: TempDir,
    catalog: Arc<MemoryCatalog>,
    table: TableIdent,
}

impl Fixture {
    async fn new() -> Self {
        let warehouse = tempdir().unwrap();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "catalog-test",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.into(),
                    warehouse.path().to_str().unwrap().into(),
                )]),
            )
            .await
            .unwrap();
        Self {
            _warehouse: warehouse,
            catalog: Arc::new(catalog),
            table: TableIdent::new(NamespaceIdent::new("icestac".into()), "catalog".into()),
        }
    }

    /// A new handle, as a later process would open one.
    fn stac(&self) -> StacCatalog {
        StacCatalog::new(self.catalog.clone(), self.table.clone())
    }

    /// Scan the stored columns directly, bypassing icestac.
    async fn scan(&self, columns: &[&str]) -> Vec<RecordBatch> {
        let table = self.catalog.load_table(&self.table).await.unwrap();
        table
            .scan()
            .select(columns.iter().copied())
            .build()
            .unwrap()
            .to_arrow(ArrowReaderOptions::builder().build())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn typed_lists_resolve_direct_parents_across_record_types() -> icestac::Result<()> {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();
    stac.init(Catalog::new("root", "Archive")).await?;
    let parent = "optical/a#%";
    stac.create_catalog(Catalog::new(parent, "Optical"), &[])
        .await?;
    stac.create_collection(Collection::new("scenes", "Scenes"), &[parent])
        .await?;
    stac.create_catalog(Catalog::new("browse", "Browse"), &["scenes"])
        .await?;
    stac.create_collection(Collection::new("shared", "Shared"), &["scenes", "root"])
        .await?;

    let reader = fixture.stac();
    assert_eq!(reader.list_catalogs(None).await?.len(), 3);
    assert_eq!(reader.list_collections(None).await?.len(), 2);
    for (id, expected) in [(parent, "scenes"), ("scenes", "shared"), ("root", "shared")] {
        let children = reader.list_collections(Some(id)).await?;
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].id, expected);
    }
    let catalogs = reader.list_catalogs(Some("scenes")).await?;
    assert_eq!(catalogs.len(), 1);
    assert_eq!(catalogs[0].id, "browse");
    assert!(reader.list_catalogs(Some(parent)).await?.is_empty());
    assert!(matches!(reader.list_collections(Some("missing")).await,
        Err(Error::RecordNotFound(id)) if id == "missing"));
    Ok(())
}

fn link(id: &str, rel: &str) -> Link {
    Link::new(format!("#id={id}"), rel)
}

fn rels(value: &Value) -> Vec<(String, String)> {
    let links = match value {
        Value::Catalog(catalog) => &catalog.links,
        Value::Collection(collection) => &collection.links,
        other => panic!("unexpected record {other:?}"),
    };
    links
        .iter()
        .map(|link| (link.rel.clone(), link.href.clone()))
        .collect()
}

fn pair(rel: &str, href: &str) -> (String, String) {
    (rel.to_owned(), href.to_owned())
}

/// A Collection that exercises every column and each kind of extra member.
fn sentinel() -> Collection {
    serde_json::from_value(json!({
        "type": "Collection",
        "stac_version": "1.1.0",
        "stac_extensions": ["https://stac-extensions.github.io/eo/v2.0.0/schema.json"],
        "id": "sentinel-2-l2a",
        "title": "Sentinel-2 L2A",
        "description": "Surface reflectance",
        "keywords": ["optical", "esa"],
        "license": "other",
        "providers": [
            {"name": "ESA", "roles": ["producer"], "custom": {"flag": true}},
            {"name": "Host", "description": "Distribution", "url": "https://example.org"}
        ],
        "extent": {
            "spatial": {"bbox": [[-10.5, 35.0, 30.0, 60.25], [0.0, 40.0, 5.0, 45.0]]},
            "temporal": {"interval": [["2020-01-01T00:00:00Z", null]]}
        },
        "summaries": {
            "eo:cloud_cover": {"minimum": 0, "maximum": 99.5},
            "platform": ["sentinel-2a", "sentinel-2b"]
        },
        "links": [
            {
                "rel": "search",
                "href": "https://example.org/search",
                "title": "Search",
                "method": "POST",
                "headers": {"X-Test": "ok"},
                "body": {"limit": 5}
            },
            {"rel": "items", "href": "https://example.org/items", "type": "application/geo+json"},
            {"rel": "related", "href": "https://example.org/other", "content": "link extra"}
        ],
        "assets": {
            "a.b:x": {"href": "scene.tif", "n": 9007199254740993_u64},
            "thumb nail": {"href": "t.png", "roles": []}
        },
        "item_assets": {"B01": {"roles": ["data"], "title": "Coastal"}},
        "version": "v1",
        "content": {"producer": "field named content"},
        "empty_list": [],
        "empty_object": {},
        "explicit_null": null
    }))
    .unwrap()
}

#[tokio::test]
async fn edits_and_arrow_passthrough_preserve_nested_metadata() {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    stac.create_catalog(Catalog::new("group", "Group"), &[])
        .await
        .unwrap();
    let collection = sentinel();
    let id = &collection.id;
    stac.create_collection(collection.clone(), &[])
        .await
        .unwrap();
    let before = serde_json::to_value(stac.get(id).await.unwrap().unwrap()).unwrap();
    // The Collection is untouched, then edited as a parent at a nonzero offset.
    stac.create_collection(Collection::new("other", "Other"), &["group"])
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(stac.get(id).await.unwrap().unwrap()).unwrap(),
        before
    );
    stac.set_parents("other", &[id]).await.unwrap();
    stac.delete("other").await.unwrap();
    assert_eq!(
        serde_json::to_value(stac.get(id).await.unwrap().unwrap()).unwrap(),
        before
    );
}

#[tokio::test]
async fn records_round_trip_with_managed_links() {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();

    let mut archive = Catalog::new("archive", "Everything");
    archive.title = Some("Archive".into());
    archive
        .additional_fields
        .insert("license".into(), json!({"not": "a string"}));
    archive
        .links
        .push(Link::new("https://example.org", "related"));
    stac.init(archive.clone()).await.unwrap();
    stac.create_catalog(Catalog::new("optical", "Optical sensors"), &[])
        .await
        .unwrap();
    stac.create_collection(sentinel(), &["optical"])
        .await
        .unwrap();

    // A fresh handle sees what the first one committed.
    let stac = fixture.stac();
    let mut expected = sentinel();
    expected.links.splice(
        0..0,
        [
            link("sentinel-2-l2a", "self"),
            link("archive", "root"),
            link("optical", "parent"),
        ],
    );
    assert_eq!(
        stac.get("sentinel-2-l2a").await.unwrap(),
        Some(Value::Collection(expected))
    );

    // Managed links stay ahead of the producer's own link on the root.
    archive.links.splice(
        0..0,
        [
            link("archive", "self"),
            link("archive", "root"),
            link("optical", "child"),
        ],
    );
    assert_eq!(
        stac.get("archive").await.unwrap(),
        Some(Value::Catalog(archive))
    );
    assert_eq!(stac.get("missing").await.unwrap(), None);

    let listed = stac.list().await.unwrap();
    let ids: Vec<_> = listed
        .iter()
        .map(|value| rels(value)[0].1.clone())
        .collect();
    assert_eq!(ids, ["#id=archive", "#id=optical", "#id=sentinel-2-l2a"]);
}

#[tokio::test]
async fn extent_columns_derive_from_the_first_box_and_interval() {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    stac.create_collection(sentinel(), &[]).await.unwrap();

    let mut wrapped = Collection::new("pacific", "Crosses the antimeridian");
    wrapped.extent.spatial.bbox = vec![Bbox::TwoDimensional([170.0, -10.0, -170.0, 10.0])];
    stac.create_collection(wrapped, &[]).await.unwrap();

    let mut tall = Collection::new("tall", "Has heights");
    tall.extent.spatial.bbox = vec![Bbox::ThreeDimensional([1.0, 2.0, -5.0, 3.0, 4.0, 50.0])];
    stac.create_collection(tall, &[]).await.unwrap();

    // Three mutations after init still leave one data file with four rows.
    let batches = fixture
        .scan(&["id", "geometry", "bbox", "start_datetime", "end_datetime"])
        .await;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    let ids = batch.column(0).as_string::<i32>();
    assert_eq!(
        ids.iter().flatten().collect::<Vec<_>>(),
        ["root", "sentinel-2-l2a", "pacific", "tall"]
    );
    let geometry = batch.column(1);
    let bbox = batch.column(2).as_struct();
    let side = |name: &str, row: usize| {
        let values = bbox
            .column_by_name(name)
            .unwrap()
            .as_primitive::<Float64Type>();
        values.is_valid(row).then(|| values.value(row))
    };
    let sides = |row: usize| ["xmin", "ymin", "xmax", "ymax", "zmin", "zmax"].map(|n| side(n, row));

    // The root Catalog has no extent columns.
    assert!(geometry.is_null(0) && bbox.is_null(0));
    // The overall box, not the detailed second one.
    assert_eq!(
        sides(1),
        [Some(-10.5), Some(35.0), Some(30.0), Some(60.25), None, None]
    );
    assert!(geometry.is_valid(1));
    // A wrapped box keeps its bounds but gets no polygon.
    assert_eq!(side("xmin", 2), Some(170.0));
    assert_eq!(side("xmax", 2), Some(-170.0));
    assert!(geometry.is_null(2));
    // STAC orders a 3D box as xmin, ymin, zmin, xmax, ymax, zmax.
    assert_eq!(
        sides(3),
        [
            Some(1.0),
            Some(2.0),
            Some(3.0),
            Some(4.0),
            Some(-5.0),
            Some(50.0)
        ]
    );
    assert!(geometry.is_valid(3));

    let start = batch.column(3).as_primitive::<TimestampMicrosecondType>();
    let end = batch.column(4).as_primitive::<TimestampMicrosecondType>();
    assert!(start.is_null(0) && end.is_null(0));
    assert_eq!(start.value(1), 1_577_836_800_000_000);
    assert!(end.is_null(1));
}

#[tokio::test]
async fn placements_are_reciprocal_and_default_to_the_root() {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    stac.create_catalog(Catalog::new("by sensor/ü", "Needs escaping"), &[])
        .await
        .unwrap();
    stac.create_catalog(Catalog::new("by-region", "Regions"), &["root"])
        .await
        .unwrap();
    stac.create_collection(
        Collection::new("shared", "In two places"),
        &["by sensor/ü", "by-region"],
    )
    .await
    .unwrap();

    let escaped = "#id=by%20sensor%2F%C3%BC";
    assert_eq!(
        rels(&stac.get("root").await.unwrap().unwrap()),
        [
            pair("self", "#id=root"),
            pair("root", "#id=root"),
            pair("child", escaped),
            pair("child", "#id=by-region"),
        ]
    );
    assert_eq!(
        rels(&stac.get("by sensor/ü").await.unwrap().unwrap()),
        [
            pair("self", escaped),
            pair("root", "#id=root"),
            pair("parent", "#id=root"),
            pair("child", "#id=shared"),
        ]
    );
    assert_eq!(
        rels(&stac.get("shared").await.unwrap().unwrap()),
        [
            pair("self", "#id=shared"),
            pair("root", "#id=root"),
            pair("parent", escaped),
            pair("parent", "#id=by-region"),
        ]
    );
    // One row despite two placements.
    assert_eq!(stac.list().await.unwrap().len(), 4);
}

#[tokio::test]
async fn invalid_requests_leave_the_table_unchanged() {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();

    let before_init = stac.create_catalog(Catalog::new("early", "Too early"), &[]);
    assert!(matches!(
        before_init.await,
        Err(Error::TableNotFound { .. })
    ));

    stac.init(Catalog::new("root", "Root")).await.unwrap();
    assert!(matches!(
        stac.init(Catalog::new("other", "Second root")).await,
        Err(Error::CatalogInitialized(_))
    ));
    stac.create_catalog(Catalog::new("taken", "A Catalog"), &[])
        .await
        .unwrap();

    // One ID space across both record types.
    let duplicate = stac.create_collection(Collection::new("taken", "A Collection"), &[]);
    assert!(matches!(
        duplicate.await,
        Err(Error::DuplicateRecordId(id)) if id == "taken"
    ));
    let orphan = stac.create_catalog(Catalog::new("orphan", "No such parent"), &["nowhere"]);
    assert!(matches!(
        orphan.await,
        Err(Error::ParentNotFound { parent, .. }) if parent == "nowhere"
    ));
    let twice = stac.create_catalog(Catalog::new("twice", "Same parent"), &["root", "root"]);
    assert!(matches!(twice.await, Err(Error::InvalidRecord { .. })));

    let mut linked = Catalog::new("linked", "Brings its own hierarchy");
    linked
        .links
        .push(Link::new("https://example.org/catalog.json", "parent"));
    let mut unlicensed = Collection::new("unlicensed", "No license");
    unlicensed.license = String::new();
    let mut claims_table = Collection::new("claims", "Claims an Item table");
    claims_table
        .links
        .push(Link::new("./items", "items").r#type(Some("application/x-apache-iceberg".into())));
    assert!(matches!(
        stac.create_catalog(linked, &[]).await,
        Err(Error::InvalidRecord { .. })
    ));
    for collection in [unlicensed, claims_table] {
        assert!(matches!(
            stac.create_collection(collection, &[]).await,
            Err(Error::InvalidRecord { .. })
        ));
    }
    assert!(matches!(
        stac.create_catalog(Catalog::new("", "No ID"), &[]).await,
        Err(Error::InvalidRecord { .. })
    ));

    // None of the rejected requests reached the table or its parent links.
    let listed = stac.list().await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(
        rels(&listed[0]),
        [
            pair("self", "#id=root"),
            pair("root", "#id=root"),
            pair("child", "#id=taken"),
        ]
    );
}

/// The rule reported by an `InvalidChange` error.
fn refused(result: icestac::Result<()>) -> &'static str {
    match result {
        Err(Error::InvalidChange { reason, .. }) => reason,
        other => panic!("expected InvalidChange, got {other:?}"),
    }
}

#[tokio::test]
async fn replacing_metadata_keeps_managed_links() {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    stac.create_catalog(Catalog::new("optical", "Optical"), &[])
        .await
        .unwrap();
    stac.create_collection(sentinel(), &["optical"])
        .await
        .unwrap();

    // Edit what `get` returned and pass it back, managed links included.
    let Some(Value::Collection(mut edited)) = stac.get("sentinel-2-l2a").await.unwrap() else {
        panic!("expected the Collection");
    };
    edited.title = None;
    edited.extent.spatial.bbox = vec![Bbox::TwoDimensional([1.0, 2.0, 3.0, 4.0])];
    edited.links.retain(|link| link.rel != "search");
    edited
        .links
        .push(Link::new("https://example.org/license", "license"));
    stac.replace_collection(edited.clone()).await.unwrap();
    assert_eq!(
        stac.get("sentinel-2-l2a").await.unwrap(),
        Some(Value::Collection(edited.clone()))
    );
    let batches = fixture.scan(&["id", "bbox"]).await;
    let xmin = batches[0].column(1).as_struct().column_by_name("xmin");
    assert_eq!(xmin.unwrap().as_primitive::<Float64Type>().value(2), 1.0);

    // Leaving the managed links out gives the same result, on the root too.
    let mut bare = edited.clone();
    bare.links.retain(|link| !link.href.starts_with("#id="));
    stac.replace_collection(bare).await.unwrap();
    assert_eq!(
        stac.get("sentinel-2-l2a").await.unwrap(),
        Some(Value::Collection(edited.clone()))
    );
    stac.replace_catalog(Catalog::new("root", "New description"))
        .await
        .unwrap();
    let Some(Value::Catalog(root)) = stac.get("root").await.unwrap() else {
        panic!("expected the root");
    };
    assert_eq!(root.description, "New description");
    assert_eq!(
        rels(&Value::Catalog(root)),
        [
            pair("self", "#id=root"),
            pair("root", "#id=root"),
            pair("child", "#id=optical"),
        ]
    );

    let before = stac.list().await.unwrap();
    let mut moved = edited.clone();
    moved.links.push(link("root", "parent"));
    assert!(refused(stac.replace_collection(moved).await).contains("differs"));
    let mut claims = edited.clone();
    claims
        .links
        .push(Link::new("./items", "items").r#type(Some("application/x-apache-iceberg".into())));
    assert!(refused(stac.replace_collection(claims).await).contains("differs"));
    let retyped = Catalog::new("sentinel-2-l2a", "Now a Catalog");
    assert!(refused(stac.replace_catalog(retyped).await).contains("cannot become"));
    edited.license = String::new();
    assert!(matches!(
        stac.replace_collection(edited).await,
        Err(Error::InvalidRecord { .. })
    ));
    assert!(matches!(
        stac.replace_catalog(Catalog::new("missing", "Nowhere")).await,
        Err(Error::RecordNotFound(id)) if id == "missing"
    ));
    assert_eq!(stac.list().await.unwrap(), before);
}

#[tokio::test]
async fn moving_a_record_updates_both_sides() {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    for (id, parent) in [("a", "root"), ("b", "root"), ("c", "root"), ("leaf", "a")] {
        stac.create_catalog(Catalog::new(id, "Catalog"), &[parent])
            .await
            .unwrap();
    }
    let links = |id: &'static str, rel: &'static str| {
        let stac = stac.clone();
        async move {
            let record = stac.get(id).await.unwrap().unwrap();
            let links = rels(&record).into_iter();
            links
                .filter(|link| link.0 == rel)
                .map(|link| link.1)
                .collect::<Vec<_>>()
        }
    };

    // Keep one parent and add another, then drop the first.
    stac.set_parents("leaf", &["b", "a"]).await.unwrap();
    assert_eq!(links("leaf", "parent").await, ["#id=b", "#id=a"]);
    assert_eq!(links("a", "child").await, ["#id=leaf"]);
    assert_eq!(links("b", "child").await, ["#id=leaf"]);
    stac.set_parents("leaf", &["b"]).await.unwrap();
    assert_eq!(links("leaf", "parent").await, ["#id=b"]);
    assert!(links("a", "child").await.is_empty());

    // A record brings its children along and its own links stay in order.
    stac.set_parents("b", &["a"]).await.unwrap();
    assert_eq!(links("root", "child").await, ["#id=a", "#id=c"]);
    assert_eq!(
        rels(&stac.get("b").await.unwrap().unwrap()),
        [
            pair("self", "#id=b"),
            pair("root", "#id=root"),
            pair("parent", "#id=a"),
            pair("child", "#id=leaf"),
        ]
    );

    let snapshots = || async {
        let table = fixture.catalog.load_table(&fixture.table).await.unwrap();
        table.metadata().snapshots().count()
    };
    let before = (snapshots().await, stac.list().await.unwrap());
    stac.set_parents("b", &["a"]).await.unwrap();
    assert!(refused(stac.set_parents("root", &["a"]).await).contains("root Catalog"));
    assert!(refused(stac.set_parents("b", &[]).await).contains("needs a parent"));
    // Under itself, under a descendant, and under a descendant plus the root.
    for parents in [&["a"][..], &["leaf"], &["root", "leaf"]] {
        let result = stac.set_parents("a", parents).await;
        assert!(
            matches!(result, Err(Error::CatalogGraph { .. })),
            "{parents:?}: {result:?}"
        );
    }
    assert!(matches!(
        stac.set_parents("b", &["c", "c"]).await,
        Err(Error::InvalidRecord { .. })
    ));
    assert!(matches!(
        stac.set_parents("b", &["missing"]).await,
        Err(Error::ParentNotFound { .. })
    ));
    assert!(matches!(
        stac.set_parents("missing", &["a"]).await,
        Err(Error::RecordNotFound(_))
    ));
    assert_eq!((snapshots().await, stac.list().await.unwrap()), before);
}

#[tokio::test]
async fn deleting_a_leaf_removes_every_link_to_it() {
    let fixture = Fixture::new().await;
    let stac = fixture.stac();
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    for id in ["a", "b"] {
        stac.create_catalog(Catalog::new(id, "Catalog"), &[])
            .await
            .unwrap();
    }
    let without_shared = stac.list().await.unwrap();
    stac.create_collection(Collection::new("shared", "Two places"), &["a", "b"])
        .await
        .unwrap();

    assert!(refused(stac.delete("root").await).contains("root Catalog"));
    assert!(refused(stac.delete("a").await).contains("children"));
    assert!(matches!(
        stac.delete("missing").await,
        Err(Error::RecordNotFound(id)) if id == "missing"
    ));
    assert_eq!(stac.list().await.unwrap().len(), 4);

    stac.delete("shared").await.unwrap();
    assert_eq!(stac.list().await.unwrap(), without_shared);
    // The ID is free again and the emptied parents can go too.
    stac.create_catalog(Catalog::new("shared", "Reused"), &["a"])
        .await
        .unwrap();
    for id in ["shared", "a", "b"] {
        stac.delete(id).await.unwrap();
    }
    assert_eq!(stac.list().await.unwrap().len(), 1);
}
