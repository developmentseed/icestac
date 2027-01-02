//! Reads over one resolved, schema-checked Catalog and Collection table.
use super::{Record, graph, rows, stored};
use crate::{Error, Result};
use arrow_array::RecordBatch;
use futures::TryStreamExt;
use iceberg::{
    arrow::{ArrowReaderOptions, schema_to_arrow_schema},
    expr::Reference,
    spec::Datum,
    table::Table,
};
use stac::Value;
use std::sync::Arc;

pub(super) async fn get(table: &Table, id: &str) -> Result<Option<Value>> {
    let Some(batch) = lookup(table, id, false).await? else {
        return Ok(None);
    };
    Ok(Some(stored::decode_one(&batch)?.into_value()))
}

/// Return the logical name. Only the caller knows how to load that table.
pub(super) async fn item_table_name(table: &Table, collection_id: &str) -> Result<String> {
    let batch = lookup(table, collection_id, true)
        .await?
        .ok_or_else(|| Error::CollectionNotFound(collection_id.to_owned()))?;
    let record = Record::stored(Arc::new(batch), 0)?;
    if !record.is_collection() {
        return Err(Error::CollectionNotFound(collection_id.to_owned()));
    }
    graph::checked_item_table(table.identifier(), &record)?
        .map(str::to_owned)
        .ok_or_else(|| Error::NoItemTable(collection_id.to_owned()))
}

async fn lookup(table: &Table, id: &str, links_only: bool) -> Result<Option<RecordBatch>> {
    if table.metadata().current_snapshot().is_none() {
        return Ok(None);
    }
    let mut scan = table
        .scan()
        .with_filter(Reference::new("id").equal_to(Datum::string(id)));
    if links_only {
        scan = scan.select(["id", "type", "links"]);
    }
    let mut batches = scan
        .build()?
        .to_arrow(ArrowReaderOptions::builder().build())
        .await?;
    let mut found = None;
    while let Some(batch) = batches.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        if batch.num_rows() != 1 || found.is_some() {
            return Err(Error::CatalogGraph {
                table: table.identifier().clone(),
                reason: format!("ID `{id}` occurs more than once"),
            });
        }
        found = Some(batch);
    }
    Ok(found)
}

/// Resolve the parent across both types in the same scan as its children.
pub(super) async fn list(table: &Table, parent: Option<&str>) -> Result<Vec<Record>> {
    let mut records = Vec::new();
    if table.metadata().current_snapshot().is_some() {
        let arrow = Arc::new(schema_to_arrow_schema(table.current_schema_ref().as_ref())?);
        let mut batches = table
            .scan()
            .build()?
            .to_arrow(ArrowReaderOptions::builder().build())
            .await?;
        while let Some(batch) = batches.try_next().await? {
            for row in rows::decode(&arrow, &batch)? {
                records.push(Record::from_row(row)?);
            }
        }
    }
    if let Some(id) = parent {
        let mut parents = records.iter().filter(|record| record.id() == id);
        let parent = parents
            .next()
            .ok_or_else(|| Error::RecordNotFound(id.into()))?;
        if parents.next().is_some() {
            return Err(Error::DuplicateRecordId(id.into()));
        }
        let mut links = parent.links().iter().filter(|link| link.rel == "self");
        let href = match (links.next(), links.next()) {
            (Some(link), None) => link.href.clone(),
            _ => {
                return Err(Error::InvalidRecord {
                    id: id.into(),
                    reason: "expected exactly one parent self link",
                });
            }
        };
        records.retain(|record| {
            record
                .links()
                .iter()
                .any(|link| link.rel == "parent" && link.href == href)
        });
    }
    Ok(records)
}
