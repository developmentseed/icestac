pub(crate) mod execution;
mod filter;
mod request;
mod scan;
mod spatial;

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::logical_expr::ident;
use datafusion::prelude::lit;
use futures::stream::{self, BoxStream};
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::expr::Reference;
use iceberg::spec::Datum;
use iceberg::table::Table;
use stac::api::{Direction, Sortby};

pub use request::{SearchFilter, SearchOptions, SearchRequest, SearchSpatial};
use spatial::SpatialQuery;

use crate::{Error, Result};

/// A search of the supplied table state. The schema is available even for no matches.
pub struct SearchResult {
    /// Current snapshot of the supplied handle, or `None` for a never-written table.
    pub snapshot_id: Option<i64>,
    /// Output fields in table order, excluding hidden execution columns.
    pub schema: SchemaRef,
    /// Owned batches. Read and execution errors terminate the stream.
    pub batches: BoxStream<'static, Result<RecordBatch>>,
}

/// Search the current table state using the default per-search resource budgets.
pub async fn search(table: &Table, query: SearchRequest) -> Result<SearchResult> {
    search_with_options(table, query, SearchOptions::default()).await
}

/// Validate an Item search against the supplied table without reloading it.
///
/// The search uses the current schema and snapshot of `table`. Reload the
/// table yourself to see later commits. Request validation happens before
/// file planning. Read and execution errors arrive in the stream, so check
/// each batch as you consume it.
///
/// # Fields and sorting
///
/// Field names are exact, case-sensitive top-level names, and dots are
/// literal. Sort keys can be booleans, strings, signed 32- or 64-bit integers,
/// 32- or 64-bit floats, `Date32` or UTC microsecond timestamps. Sorting is
/// global. Sorted results place nulls last and break ties by ascending ID
/// unless the caller explicitly orders by ID. Unsorted results have no
/// guaranteed order.
///
/// # Spatial queries
///
/// Spatial searches use planar XY intersection. Supply a 2D CRS84 geometry
/// or bbox. A bbox with west greater than east crosses the antimeridian.
/// Native geometry bounds skip disjoint Iceberg files and Parquet row groups,
/// and a candidate without bounds is kept. Search then checks each row's
/// actual geometry, never the Item `bbox` column, so stale or missing Item
/// bboxes don't affect results. [`ItemWriter::write`](crate::ItemWriter::write)
/// rejects geometry that search can't evaluate. A table written by other
/// means can still hold some, and a search that reads such a row fails the
/// stream.
///
/// # Datetime queries
///
/// Iceberg can skip files using the query's lower bound if the table has no
/// `end_datetime` column, and its upper bound if it has no `start_datetime`.
/// With both columns present, a datetime filter alone can't rule out files
/// before the scan. Files are read one at a time.
///
/// # Resources
///
/// [`SearchOptions`] sets per-search budgets for tracked execution memory and
/// spill. Budgets add up across concurrent searches and don't cap process
/// RSS. Sorting may write Item data to a private directory under the
/// configured scratch root or the system temporary directory. Exhaust or drop
/// the stream to stop reading and release that directory.
///
/// Search has been tested only against local tables. Remote object storage
/// is untested.
pub async fn search_with_options(
    table: &Table,
    mut query: SearchRequest,
    options: SearchOptions,
) -> Result<SearchResult> {
    let metadata = table.metadata();
    let snapshot_id = metadata.current_snapshot_id();
    let full = schema_to_arrow_schema(metadata.current_schema())?;
    let fields = query.fields.unwrap_or_default();
    for name in fields.include.iter().chain(&fields.exclude) {
        field(&full, name)?;
    }
    let schema = select(&full, |name| {
        (fields.include.is_empty() || fields.include.contains(name))
            && !fields.exclude.contains(name)
    });
    if schema.fields.is_empty() {
        return Err(Error::InvalidSearchInput {
            field: "fields",
            reason: "projection must include at least one field",
        });
    }

    let mut required: HashSet<_> = schema.fields.iter().map(|f| f.name().clone()).collect();
    if !query.sortby.is_empty() && !query.sortby.iter().any(|key| key.field == "id") {
        query.sortby.push(Sortby::asc("id"));
    }
    let mut order = Vec::new();
    for key in query.sortby {
        filter::scalar_type(field(&full, &key.field)?)?;
        required.insert(key.field.clone());
        order.push(ident(key.field).sort(key.direction == Direction::Ascending, false));
    }
    // DataFusion's logical limit stores fetch as i64, even on 64-bit hosts.
    let limit = query
        .limit
        .map(|n| usize::try_from(i64::try_from(n)?))
        .transpose()
        .map_err(|source| Error::SearchOptionSize {
            field: "limit",
            source,
        })?;
    let spatial = query
        .spatial
        .map(|s| SpatialQuery::new(s, metadata.current_schema()))
        .transpose()?;
    if spatial.is_some() {
        required.insert("geometry".into());
    }

    let mut native = Vec::new();
    if !query.ids.is_empty() {
        field(&full, "id")?;
        native.push(Reference::new("id").is_in(query.ids.into_iter().map(Datum::string)));
    }
    let mut residual = Vec::new();
    if let Some(datetime) = query.datetime {
        scan::overlap(&full, &datetime, &mut native, &mut residual)?;
    }
    if let Some(input) = query.filter {
        residual.push(filter::predicate(&full, input)?);
    }

    // Even an empty result must reject bad names, operators and spatial inputs.
    if snapshot_id.is_none() || limit == Some(0) || residual.contains(&lit(false)) {
        return Ok(SearchResult {
            snapshot_id,
            schema,
            batches: Box::pin(stream::empty()),
        });
    }

    // Iceberg reads its own predicate columns. Only downstream expressions
    // need their inputs retained in the batches passed to DataFusion.
    for expr in &residual {
        required.extend(expr.column_refs().into_iter().map(|c| c.name.clone()));
    }
    let read = select(&full, |name| required.contains(name));
    let input = scan::batches(table, &read, native, spatial)?;
    let batches = execution::execute(input, read, &schema, residual, order, limit, options).await?;
    Ok(SearchResult {
        snapshot_id,
        schema,
        batches,
    })
}

fn field<'a>(schema: &'a Schema, name: &str) -> Result<&'a Field> {
    schema
        .field_with_name(name)
        .map_err(|_| Error::UnknownSearchField(name.into()))
}

fn select(schema: &Schema, keep: impl Fn(&String) -> bool) -> SchemaRef {
    let fields = schema
        .fields
        .iter()
        .filter(|f| keep(f.name()))
        .cloned()
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata.clone()))
}

fn execution_error(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::SearchExecution(Box::new(error))
}
