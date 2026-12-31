//! Cross-record checks for a single snapshot of the catalog table.

use std::collections::{HashMap, HashSet};

use iceberg::TableIdent;

use super::{Record, is_item_link, item_table_name, target};
use crate::{Error, Result};

/// Validate the local claim without inspecting other owners.
pub(super) fn checked_item_table<'a>(
    table: &TableIdent,
    record: &'a Record,
) -> Result<Option<&'a str>> {
    let id = record.id();
    let mut claims = record.links().iter().filter(|link| is_item_link(link));
    let Some(link) = claims.next() else {
        return Ok(None);
    };
    if !record.is_collection() || claims.next().is_some() {
        return Err(Error::CatalogGraph {
            table: table.clone(),
            reason: format!(
                "`{id}` has an Iceberg `items` link; only a Collection may, and only one"
            ),
        });
    }
    item_table_name(link)
        .map(Some)
        .ok_or_else(|| Error::CatalogGraph {
            table: table.clone(),
            reason: format!(
                "`{id}` has an Iceberg `items` link to `{}`, not `./<table>`",
                link.href
            ),
        })
}

/// Check table ownership and the reciprocal, acyclic hierarchy. Return the root ID.
pub(super) fn validate<'a>(table: &TableIdent, records: &'a [Record]) -> Result<&'a str> {
    struct Node {
        root: String,
        parents: HashSet<String>,
        children: HashSet<String>,
    }
    let graph = |reason: String| Error::CatalogGraph {
        table: table.clone(),
        reason,
    };
    let mut nodes = HashMap::new();
    let mut owners = HashMap::new();
    for record in records {
        let id = record.id();
        if let Some(name) = checked_item_table(table, record)?
            && let Some(other) = owners.insert(name, id)
        {
            return Err(graph(format!(
                "`{other}` and `{id}` both link Item table `{name}`"
            )));
        }

        let (mut selves, mut roots) = (0, Vec::new());
        let (mut parents, mut children) = (HashSet::new(), HashSet::new());
        for link in record.links() {
            let rel = link.rel.as_str();
            if !matches!(rel, "self" | "root" | "parent" | "child") {
                continue;
            }
            let target = target(link).ok_or_else(|| {
                graph(format!(
                    "`{id}` has a `{rel}` link that is not an `#id=` fragment"
                ))
            })?;
            match rel {
                "self" if target == id => selves += 1,
                "self" => return Err(graph(format!("`{id}` has a `self` link to `{target}`"))),
                "root" => roots.push(target),
                _ => {
                    let edges = if rel == "parent" {
                        &mut parents
                    } else {
                        &mut children
                    };
                    if !edges.insert(target) {
                        return Err(graph(format!("`{id}` has a duplicate `{rel}` link")));
                    }
                }
            }
        }
        if selves != 1 || roots.len() != 1 {
            return Err(graph(format!(
                "`{id}` needs exactly one `self` and one `root` link"
            )));
        }
        let node = Node {
            root: roots.remove(0),
            parents,
            children,
        };
        if nodes.insert(id, node).is_some() {
            return Err(graph(format!("ID `{id}` occurs more than once")));
        }
    }

    let mut parentless = records.iter().filter(|r| nodes[r.id()].parents.is_empty());
    let root = match (parentless.next(), parentless.next()) {
        (Some(record), None) if !record.is_collection() => record.id(),
        _ => {
            return Err(graph(
                "expected exactly one record without a parent, the root Catalog".into(),
            ));
        }
    };
    for (&id, node) in &nodes {
        if node.root != root {
            return Err(graph(format!(
                "`{id}` has a `root` link to `{}`, not `{root}`",
                node.root
            )));
        }
        for (targets, rel) in [(&node.parents, "parent"), (&node.children, "child")] {
            for target in targets {
                let other = nodes.get(target.as_str()).ok_or_else(|| {
                    graph(format!("`{id}` has a `{rel}` link to missing `{target}`"))
                })?;
                let back = if rel == "parent" {
                    &other.children
                } else {
                    &other.parents
                };
                if target == id || !back.contains(id) {
                    return Err(graph(format!(
                        "`{id}` and `{target}` need one reciprocal pair of `parent` and `child` links"
                    )));
                }
            }
        }
    }

    // A second visit is legal only after the first path has finished.
    let mut finished = HashMap::from([(root, false)]);
    let mut path = vec![(root, nodes[root].children.iter())];
    while let Some((id, children)) = path.last_mut() {
        let Some(child) = children.next() else {
            finished.insert(*id, true);
            path.pop();
            continue;
        };
        match finished.get(child.as_str()) {
            Some(true) => {}
            Some(false) => return Err(graph(format!("cycle through `{child}`"))),
            None => {
                finished.insert(child, false);
                path.push((child, nodes[child.as_str()].children.iter()));
            }
        }
    }
    if let Some(id) = nodes.keys().find(|id| !finished.contains_key(*id)) {
        return Err(graph(format!("`{id}` is not reachable from `{root}`")));
    }
    Ok(root)
}
