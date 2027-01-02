//! Hierarchies as another writer could have left them, including states the
//! public API cannot produce.

use iceberg::{NamespaceIdent, TableIdent};
use stac::{Catalog, Collection, Link};

use super::{ICEBERG_ITEMS, Record, fragment, validate};
use crate::Error;

fn table() -> TableIdent {
    TableIdent::new(NamespaceIdent::new("icestac".into()), "catalog".into())
}

fn links(id: &str, parents: &[&str], children: &[&str]) -> Vec<Link> {
    let mut links = vec![
        Link::new(fragment(id), "self"),
        Link::new("#id=root", "root"),
    ];
    for (rel, targets) in [("parent", parents), ("child", children)] {
        links.extend(
            targets
                .iter()
                .map(|target| Link::new(fragment(target), rel)),
        );
    }
    links
}

fn catalog(id: &str, parents: &[&str], children: &[&str]) -> Record {
    let mut catalog = Catalog::new(id, "description");
    catalog.links = links(id, parents, children);
    Record::Catalog(catalog)
}

fn collection(id: &str, parents: &[&str]) -> Record {
    let mut collection = Collection::new(id, "description");
    collection.links = links(id, parents, &[]);
    Record::Collection(collection)
}

fn root(children: &[&str]) -> Record {
    catalog("root", &[], children)
}

fn reason(records: &[Record]) -> String {
    match validate(&table(), records) {
        Err(Error::CatalogGraph { reason, .. }) => reason,
        other => panic!("expected a hierarchy error, got {other:?}"),
    }
}

#[tokio::test]
async fn lookups_are_local_but_mutations_reject_a_broken_graph() {
    use iceberg::CatalogBuilder;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::io::LocalFsStorageFactory;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use std::sync::Arc;

    let warehouse = tempfile::tempdir().unwrap();
    let backend = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "test",
            [(
                MEMORY_CATALOG_WAREHOUSE.into(),
                warehouse.path().to_str().unwrap().to_owned(),
            )]
            .into(),
        )
        .await
        .unwrap();
    let stac = super::StacCatalog::new(Arc::new(backend), table());
    stac.init(Catalog::new("root", "Root")).await.unwrap();
    let base = stac.load().await.unwrap();
    let schema = Arc::new(schema_to_arrow_schema(base.current_schema_ref().as_ref()).unwrap());
    // Simulate an external writer. The missing child is unrelated to a's lookup.
    let mut a = collection("a", &["root"]);
    a.links_mut()
        .unwrap()
        .push(Link::new("./missing_items", "items").r#type(Some(ICEBERG_ITEMS.into())));
    let mut bad = collection("bad", &["root"]);
    bad.links_mut()
        .unwrap()
        .push(Link::new("../unsafe", "items").r#type(Some(ICEBERG_ITEMS.into())));
    let mut no_self = catalog("no-self", &["root"], &[]);
    no_self
        .links_mut()
        .unwrap()
        .retain(|link| link.rel != "self");
    let mut two_self = collection("two-self", &["root"]);
    two_self
        .links_mut()
        .unwrap()
        .push(Link::new("#id=other", "self"));
    let records = [
        root(&["a", "bad", "gone"]),
        a,
        bad,
        no_self,
        two_self,
        catalog("duplicate", &["root"], &[]),
        collection("duplicate", &["root"]),
    ];
    stac.overwrite(&base, super::stored::rewrite(&schema, &records).unwrap())
        .await
        .unwrap();
    assert!(
        matches!(stac.get("a").await.unwrap(), Some(stac::Value::Collection(c)) if c.id == "a")
    );
    assert!(
        matches!(stac.item_table("a").await, Err(Error::TableNotFound {table,..}) if table.name() == "missing_items")
    );
    assert!(
        matches!(stac.item_table("bad").await, Err(Error::CatalogGraph {reason,..}) if reason.contains("../unsafe"))
    );
    assert!(stac.list_catalogs(Some("a")).await.unwrap().is_empty());
    assert!(matches!(
        stac.list_collections(Some("duplicate")).await,
        Err(Error::DuplicateRecordId(id)) if id == "duplicate"
    ));
    for parent in ["no-self", "two-self"] {
        assert!(matches!(
            stac.list_catalogs(Some(parent)).await,
            Err(Error::InvalidRecord { id, reason: "expected exactly one parent self link" }) if id == parent
        ));
    }
    assert!(matches!(
        stac.unlink_item_table("a").await,
        Err(Error::CatalogGraph { .. })
    ));
}

#[test]
fn accepts_a_shared_descendant() {
    let records = [
        root(&["a", "b"]),
        catalog("a", &["root"], &["c"]),
        catalog("b", &["root"], &["c"]),
        collection("c", &["a", "b"]),
    ];
    assert_eq!(validate(&table(), &records).unwrap(), "root");
}

#[test]
fn rejects_missing_or_ambiguous_roots() {
    for records in [
        vec![],
        vec![root(&[]), catalog("other", &[], &[])],
        vec![collection("root", &[])],
    ] {
        assert!(reason(&records).contains("exactly one record without a parent"));
    }
}

#[test]
fn rejects_broken_managed_links() {
    assert!(reason(&[root(&[]), root(&[])]).contains("more than once"));
    assert!(reason(&[root(&["gone"])]).contains("missing `gone`"));
    assert!(reason(&[root(&[]), catalog("a", &["root"], &[])]).contains("reciprocal"));

    let mut no_self = root(&[]);
    no_self
        .links_mut()
        .unwrap()
        .retain(|link| link.rel != "self");
    assert!(reason(&[no_self]).contains("exactly one `self`"));

    let mut external = root(&[]);
    external.links_mut().unwrap()[0] = Link::new("https://example.org/catalog.json", "self");
    assert!(reason(&[external]).contains("not an `#id=` fragment"));

    let mut wrong_root = catalog("a", &["root"], &[]);
    wrong_root.links_mut().unwrap()[1] = Link::new("#id=a", "root");
    assert!(reason(&[root(&["a"]), wrong_root]).contains("`root` link to `a`"));
}

#[test]
fn rejects_duplicate_edges_in_either_direction() {
    let children = [root(&["a", "a"]), collection("a", &["root"])];
    let parents = [root(&["a"]), collection("a", &["root", "root"])];
    assert!(reason(&children).contains("duplicate `child`"));
    assert!(reason(&parents).contains("duplicate `parent`"));
}

#[test]
fn rejects_cycles_and_unreachable_records() {
    let cycle = [
        root(&["a"]),
        catalog("a", &["root", "b"], &["b"]),
        catalog("b", &["a"], &["a"]),
    ];
    assert!(reason(&cycle).contains("cycle through `a`"));

    let island = [
        root(&[]),
        catalog("a", &["b"], &["b"]),
        catalog("b", &["a"], &["a"]),
    ];
    assert!(reason(&island).contains("not reachable from `root`"));
}

#[test]
fn rejects_invalid_item_table_links() {
    let claims = |mut record: Record, hrefs: &[&str]| {
        for href in hrefs {
            let link = Link::new(href, "items").r#type(Some(ICEBERG_ITEMS.into()));
            record.links_mut().unwrap().push(link);
        }
        record
    };
    let on_catalog = [root(&["a"]), claims(catalog("a", &["root"], &[]), &["./t"])];
    assert!(reason(&on_catalog).contains("only a Collection may"));
    let a = || collection("a", &["root"]);
    let two_tables = [root(&["a"]), claims(a(), &["./t", "./u"])];
    assert!(reason(&two_tables).contains("only one"));
    for href in ["t", "./", "./..", "../t", "./other/t", "s3://bucket/t"] {
        let elsewhere = [root(&["a"]), claims(a(), &[href])];
        assert!(reason(&elsewhere).contains("not `./<table>`"), "{href}");
    }
    let shared = [
        root(&["a", "b"]),
        claims(a(), &["./t"]),
        claims(collection("b", &["root"]), &["./t"]),
    ];
    assert!(reason(&shared).contains("`a` and `b` both link Item table `t`"));
}
