//! Read graph fields directly, retaining the original Arrow rows for publication.
use super::{Record, StacCatalog, rows};
use crate::{Error, Result};
use arrow_array::{Array, RecordBatch, cast::AsArray};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use futures::TryStreamExt;
use iceberg::{arrow::ArrowReaderOptions, expr::Reference, spec::Datum};
use stac::Link;
use std::sync::Arc;

impl StacCatalog {
    pub(super) async fn lookup(&self, id: &str, links_only: bool) -> Result<Option<RecordBatch>> {
        let table = self.load().await?;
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
                    table: self.table.clone(),
                    reason: format!("ID `{id}` occurs more than once"),
                });
            }
            found = Some(batch);
        }
        Ok(found)
    }
}

impl Record {
    /// Only href, rel and media type participate in graph checks. Before editing,
    /// restore the full links (including extension fields) from the original row.
    pub(super) fn stored(batch: Arc<RecordBatch>, index: usize) -> Result<Self> {
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .ok_or_else(|| Error::MissingField(name.into()))
        };
        let id = column("id")?.as_string::<i32>().value(index).to_owned();
        let collection = match column("type")?.as_string::<i32>().value(index) {
            "Collection" => true,
            "Catalog" => false,
            _ => {
                return Err(Error::InvalidRecord {
                    id,
                    reason: "expected a Catalog or Collection",
                });
            }
        };
        let list = column("links")?.as_list::<i32>();
        let fields = list.values().as_struct();
        let strings = |name: &str| {
            fields
                .column_by_name(name)
                .map(|c| c.as_string::<i32>())
                .ok_or_else(|| Error::MissingField(name.into()))
        };
        let href = strings("href")?;
        let rel = strings("rel")?;
        let media = strings("type")?;
        let offsets = list.value_offsets();
        let links = (offsets[index] as usize..offsets[index + 1] as usize)
            .map(|i| {
                Link::new(href.value(i), rel.value(i))
                    .r#type(media.is_valid(i).then(|| media.value(i).to_owned()))
            })
            .collect();
        Ok(Self::Stored {
            batch,
            index,
            id,
            collection,
            links,
        })
    }

    pub(super) fn is_collection(&self) -> bool {
        matches!(
            self,
            Self::Collection(_)
                | Self::Stored {
                    collection: true,
                    ..
                }
        )
    }

    pub(super) fn materialize(&mut self) -> Result<()> {
        if let Self::Stored { batch, index, .. } = self {
            *self = decode_one(&batch.slice(*index, 1))?;
        }
        Ok(())
    }
}

pub(super) fn decode_one(batch: &RecordBatch) -> Result<Record> {
    let mut decoded = rows::decode(&batch.schema(), batch)?;
    Record::from_row(decoded.pop().expect("one selected row"))
}

/// Concatenate runs of unchanged rows with freshly encoded edits in record order.
pub(super) fn rewrite(schema: &SchemaRef, mut records: &[Record]) -> Result<RecordBatch> {
    let mut parts = Vec::new();
    while let Some(first) = records.first() {
        let count = match first {
            Record::Stored { batch, index, .. } => {
                let mut n = 1;
                for record in &records[1..] {
                    let Record::Stored {
                        batch: next,
                        index: row,
                        ..
                    } = record
                    else {
                        break;
                    };
                    if !Arc::ptr_eq(batch, next) || *row != index + n {
                        break;
                    }
                    n += 1;
                }
                parts.push(batch.slice(*index, n));
                n
            }
            _ => {
                let edits = records
                    .iter()
                    .take_while(|r| !matches!(r, Record::Stored { .. }))
                    .map(Record::to_row)
                    .collect::<Result<Vec<_>>>()?;
                let n = edits.len();
                parts.push(rows::encode(schema, edits)?);
                n
            }
        };
        records = &records[count..];
    }
    concat_batches(schema, &parts).map_err(|source| Error::BatchArrow {
        field: "records".into(),
        source,
    })
}
