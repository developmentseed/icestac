//! Manage STAC Catalogs, Collections and Arrow Item writes in Iceberg v3.
//!
//! Use [`StacCatalog`] to create or link a table and open its [`ItemWriter`].
//! Share one writer per physical table and exclude other writers and maintenance.
//! Use [`WriteMode::Upsert`] for corrections and [`WriteMode::Append`] only for new IDs.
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
pub use search::{SearchFilter, SearchOptions, SearchRequest, SearchSpatial};
pub use writer::{ItemWriter, WriteMode, WriteResult, WriterLimits};

/// Result of an icestac operation.
pub type Result<T> = std::result::Result<T, Error>;
