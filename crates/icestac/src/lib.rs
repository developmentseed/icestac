//! STAC Catalogs, Collections and Items for Apache Iceberg v3.
//!
//! Use [`StacCatalog`] to keep Catalogs and Collections as rows of one table
//! and to link each Collection to the table that holds its Items.
//!
//! Use [`item_schema`] to prepare a table definition from a flattened Arrow
//! schema, [`ItemWriter`] to write Items to an existing supported table, and
//! [`search`] or [`search_with_options`] to search a table snapshot.
//!
//! # Bring your own Iceberg catalog
//!
//! Your application configures the Iceberg catalog, storage and credentials,
//! then passes an `Arc<dyn iceberg::Catalog>` and the identifier of the
//! records table to [`StacCatalog::new`]. icestac runs no service of its own.
//! The catalog and its client must create, load and update Iceberg v3 tables
//! without losing `geometry` or `variant` fields: the records table uses
//! geometry for Collection footprints and VARIANT for JSON content such as
//! assets and summaries. Those two types alone don't guarantee that a backend
//! is compatible.
//!
//! # Catalogs and Collections
//!
//! A STAC Catalog is a row of the records table, not an Iceberg namespace. The
//! table follows the 18 columns of the [STAC GeoParquet collections and
//! catalogs draft](https://github.com/radiantearth/stac-geoparquet-spec/blob/75a87cdece1d38a8d946900d47ce986ec3680f50/stac-geoparquet-spec.md#collections-and-catalogs).
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use iceberg::{Catalog as IcebergCatalog, NamespaceIdent, TableIdent};
//! use icestac::StacCatalog;
//! use stac::{Catalog, Collection};
//!
//! async fn setup(iceberg: Arc<dyn IcebergCatalog>) -> icestac::Result<()> {
//!     let table = TableIdent::new(NamespaceIdent::new("icestac".into()), "catalog".into());
//!     let stac = StacCatalog::new(iceberg, table);
//!     // Creates the namespace and table, then writes the root Catalog.
//!     stac.init(Catalog::new("root", "Everything we host")).await?;
//!     stac.create_catalog(Catalog::new("optical", "Optical sensors"), &[]).await?;
//!     stac.create_collection(Collection::new("sentinel-2-l2a", "Surface reflectance"), &["optical"])
//!         .await?;
//!     assert_eq!(stac.list().await?.len(), 3);
//!     let children = stac.list_collections(Some("optical")).await?;
//!     assert_eq!(children[0].id, "sentinel-2-l2a");
//!     Ok(())
//! }
//! ```
//!
//! Catalogs and Collections share one ID space. icestac manages the `self`,
//! `root`, `parent` and `child` links and stores other links as submitted.
//! Several parents give one row with several placements. See [`StacCatalog`]
//! for the read, mutation and failure rules.
//!
//! To edit a record, read it, change it and pass it back. Moving a record is a
//! separate operation:
//!
//! ```no_run
//! use icestac::StacCatalog;
//! use stac::Value;
//!
//! async fn reorganize(stac: &StacCatalog) -> icestac::Result<()> {
//!     if let Some(Value::Collection(mut collection)) = stac.get("sentinel-2-l2a").await? {
//!         collection.title = Some("Sentinel-2 L2A".into());
//!         stac.replace_collection(collection).await?;
//!     }
//!     // The full list of parents, not an addition.
//!     stac.set_parents("sentinel-2-l2a", &["root"]).await?;
//!     stac.delete("optical").await
//! }
//! ```
//!
//! # Item tables
//!
//! A Collection can link one Iceberg table that holds its Items. The table
//! lives in the same namespace as the records table and can have any simple
//! name. Look it up by Collection ID, never by deriving a name:
//!
//! ```no_run
//! use std::path::PathBuf;
//!
//! use arrow_array::RecordBatchReader;
//! use icestac::{SearchRequest, StacCatalog, WriteMode, item_schema, search};
//!
//! async fn load_items(
//!     stac: &StacCatalog,
//!     items: impl RecordBatchReader + Send + 'static,
//!     scratch: PathBuf,
//! ) -> icestac::Result<()> {
//!     let id = "sentinel-2-l2a";
//!     let schema = item_schema(&items.schema())?;
//!     stac.create_item_table(id, "s2_l2a", schema).await?;
//!     let writer = stac.item_writer(id, scratch).await?;
//!     writer.write(items, WriteMode::Upsert).await?;
//!
//!     // Later, find the table from the Collection ID alone.
//!     let table = stac.item_table(id).await?;
//!     let _results = search(&table, SearchRequest::new()).await?;
//!     Ok(())
//! }
//! ```
//!
//! The link is `{"rel": "items", "type": "application/x-apache-iceberg",
//! "href": "./s2_l2a"}`. The media type is an icestac convention. Each
//! written Item gets one `collection` link back to the records table, such as
//! `./catalog#id=sentinel-2-l2a`. Creating and linking a table are two
//! commits; see [`StacCatalog::create_item_table`] for recovery.
//!
//! ## Partitioning and sorting
//!
//! [`StacCatalog::create_item_table`] creates an unpartitioned, unsorted table.
//! To partition by month and sort by a producer-supplied `hilbert_key` column:
//!
//! ```no_run
//! use iceberg::spec::{
//!     NullOrder, PartitionSpec, Schema, SortDirection, SortField, SortOrder, Transform,
//! };
//! use iceberg::table::Table;
//! use icestac::{ItemTableOptions, StacCatalog};
//!
//! async fn create(stac: &StacCatalog, schema: Schema) -> icestac::Result<Table> {
//!     let spec = PartitionSpec::builder(schema.clone())
//!         .add_partition_field("datetime", "month", Transform::Month)?
//!         .build()?;
//!     let key = schema.field_by_name("hilbert_key").expect("producer schema includes hilbert_key");
//!     let order = SortOrder::builder()
//!         .with_sort_field(SortField {
//!             source_id: key.id,
//!             transform: Transform::Identity,
//!             direction: SortDirection::Ascending,
//!             null_order: NullOrder::Last,
//!         })
//!         .build(&schema)?;
//!     let options = ItemTableOptions {
//!         partition_spec: Some(spec.into()),
//!         sort_order: Some(order),
//!         ..Default::default()
//!     };
//!     stac.create_item_table_with_options("sentinel-2-l2a", "s2_l2a", schema, options).await
//! }
//! ```
//!
//! The producer supplies sort keys, including on corrections. icestac doesn't
//! compute them from geometry. See [`ItemTableOptions`] for supported layouts.
//!
//! # Writes
//!
//! [`StacCatalog::item_writer`] resolves the linked table once and binds an
//! [`ItemWriter`] to it. Use [`WriteMode::Upsert`] if IDs might recur and
//! [`WriteMode::Append`] only when every ID is new. The writer is an
//! in-process owner, not a distributed lock: exclude other writers and
//! maintenance for its lifetime. [`ItemWriter`] and [`ItemWriter::write`]
//! describe ownership, cancellation and unknown commit outcomes.
//!
//! Resource use is measured, not guaranteed. The repository's
//! `docs/resource-limits.md` records scratch, memory and rewrite costs for
//! specific local runs, and [`WriterLimits`] adds opt-in guard rails.
//!
//! # Search
//!
//! [`search`] reads the current snapshot of the [`Table`](iceberg::table::Table)
//! you pass in. Reload the table yourself to see later commits.
//!
//! ```no_run
//! use futures::TryStreamExt;
//! use iceberg::table::Table;
//! use icestac::{SearchRequest, search};
//! use stac::api::Sortby;
//!
//! async fn latest(table: &Table) -> icestac::Result<usize> {
//!     let request = SearchRequest::new()
//!         .datetime("2024-01-01T00:00:00Z/..")
//!         .sortby(vec![Sortby::desc("datetime")])
//!         .limit(100);
//!     let mut result = search(table, request).await?;
//!     let mut rows = 0;
//!     while let Some(batch) = result.batches.try_next().await? {
//!         rows += batch.num_rows();
//!     }
//!     Ok(rows)
//! }
//! ```
//!
//! See [`search_with_options`] for spatial, datetime, sorting and budget
//! semantics and [`SearchFilter`] for CQL2 support and known caveats.

#![deny(missing_docs)]

mod binding;
mod catalog;
mod error;
mod geometry;
mod schema;
mod scratch;
mod search;
mod writer;

pub use catalog::{ItemTableOptions, StacCatalog};
pub use error::{Error, Limit};
pub use schema::item_schema;
pub use search::{
    SearchFilter, SearchOptions, SearchRequest, SearchResult, SearchSpatial, search,
    search_with_options,
};
pub use writer::{ItemWriter, WriteMode, WriteResult, WriterLimits};

/// A result from an icestac operation.
pub type Result<T> = std::result::Result<T, Error>;
