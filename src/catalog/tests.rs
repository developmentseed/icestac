//! Hierarchy rules that the public API cannot violate on its own, checked
//! against records as another writer could have left them.

use iceberg::{NamespaceIdent, TableIdent};
use stac::{Catalog, Collection, Link};

use super::{ICEBERG_ITEMS, Record, fragment, validate};
use crate::Error;

/// A record whose managed links are exactly `links`, as `(rel, target ID)`.
fn record(id: &str, collection: bool, links: &[(&str, &str)]) -> Record {
    let links = links
        .iter()
        .map(|(rel, target)| Link::new(fragment(target), rel))
        .collect();
    if collection {
        let mut collection = Collection::new(id, "description");
        collection.links = links;
        Record::Collection(collection)
    } else {
        let mut catalog = Catalog::new(id, "description");
        catalog.links = links;
        Record::Catalog(catalog)
    }
}

fn root(children: &[&str]) -> Record {
    let mut links = vec![("self", "root"), ("root", "root")];
    links.extend(children.iter().map(|child| ("child", *child)));
    record("root", false, &links)
}

fn reason(records: &[Record]) -> String {
    let table = TableIdent::new(NamespaceIdent::new("icestac".into()), "collections".into());
    match validate(&table, records) {
        Err(Error::CatalogGraph { reason, .. }) => reason,
        other => panic!("expected a hierarchy error, got {other:?}"),
    }
}

#[test]
fn accepts_a_shared_descendant() {
    let records = [
        root(&["a", "b"]),
        record(
            "a",
            false,
            &[
                ("self", "a"),
                ("root", "root"),
                ("parent", "root"),
                ("child", "c"),
            ],
        ),
        record(
            "b",
            false,
            &[
                ("self", "b"),
                ("root", "root"),
                ("parent", "root"),
                ("child", "c"),
            ],
        ),
        record(
            "c",
            true,
            &[
                ("self", "c"),
                ("root", "root"),
                ("parent", "a"),
                ("parent", "b"),
            ],
        ),
    ];
    let table = TableIdent::new(NamespaceIdent::new("icestac".into()), "collections".into());
    assert_eq!(validate(&table, &records).unwrap(), "root");
}

#[test]
fn rejects_missing_or_ambiguous_roots() {
    assert!(reason(&[]).contains("exactly one record without a parent"));
    let two = [
        root(&[]),
        record("other", false, &[("self", "other"), ("root", "root")]),
    ];
    assert!(reason(&two).contains("exactly one record without a parent"));
    // A parentless Collection cannot be the root.
    let collection = [record("root", true, &[("self", "root"), ("root", "root")])];
    assert!(reason(&collection).contains("exactly one record without a parent"));
}

#[test]
fn rejects_broken_managed_links() {
    let duplicate = [root(&[]), root(&[])];
    assert!(reason(&duplicate).contains("more than once"));

    let no_self = [record("root", false, &[("root", "root")])];
    assert!(reason(&no_self).contains("exactly one `self`"));

    let mut external = Catalog::new("root", "description");
    external.links = vec![Link::new("https://example.org/catalog.json", "self")];
    assert!(reason(&[Record::Catalog(external)]).contains("not an `#id=` fragment"));

    let one_sided = [
        root(&[]),
        record(
            "a",
            false,
            &[("self", "a"), ("root", "root"), ("parent", "root")],
        ),
    ];
    assert!(reason(&one_sided).contains("reciprocal"));

    let dangling = [root(&["gone"])];
    assert!(reason(&dangling).contains("missing `gone`"));

    let wrong_root = [
        root(&["a"]),
        record(
            "a",
            false,
            &[("self", "a"), ("root", "a"), ("parent", "root")],
        ),
    ];
    assert!(reason(&wrong_root).contains("`root` link to `a`"));
}

#[test]
fn rejects_cycles_and_unreachable_records() {
    let cycle = [
        root(&["a"]),
        record(
            "a",
            false,
            &[
                ("self", "a"),
                ("root", "root"),
                ("parent", "root"),
                ("parent", "b"),
                ("child", "b"),
            ],
        ),
        record(
            "b",
            false,
            &[
                ("self", "b"),
                ("root", "root"),
                ("parent", "a"),
                ("child", "a"),
            ],
        ),
    ];
    assert!(reason(&cycle).contains("cycle through `a`"));

    // Two records that are each other's parent never touch the root.
    let island = [
        root(&[]),
        record(
            "a",
            false,
            &[
                ("self", "a"),
                ("root", "root"),
                ("parent", "b"),
                ("child", "b"),
            ],
        ),
        record(
            "b",
            false,
            &[
                ("self", "b"),
                ("root", "root"),
                ("parent", "a"),
                ("child", "a"),
            ],
        ),
    ];
    assert!(reason(&island).contains("not reachable from `root`"));
}

#[test]
fn rejects_invalid_item_table_links() {
    let claims = |id: &'static str, collection: bool, hrefs: &[&str]| {
        let mut record = record(
            id,
            collection,
            &[("self", id), ("root", "root"), ("parent", "root")],
        );
        for href in hrefs {
            let link = Link::new(href, "items").r#type(Some(ICEBERG_ITEMS.into()));
            record.links_mut().push(link);
        }
        record
    };
    let on_catalog = [root(&["a"]), claims("a", false, &["./t"])];
    assert!(reason(&on_catalog).contains("only a Collection may"));
    let two_tables = [root(&["a"]), claims("a", true, &["./t", "./u"])];
    assert!(reason(&two_tables).contains("only one"));
    for href in ["t", "./", "./..", "../t", "./other/t", "s3://bucket/t"] {
        let elsewhere = [root(&["a"]), claims("a", true, &[href])];
        assert!(reason(&elsewhere).contains("not `./<table>`"), "{href}");
    }
    let shared = [
        root(&["a", "b"]),
        claims("a", true, &["./t"]),
        claims("b", true, &["./t"]),
    ];
    assert!(reason(&shared).contains("`a` and `b` both link Item table `t`"));
}
