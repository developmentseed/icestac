//! STAC Catalogs, Collections and Items for Apache Iceberg v3.
//!
//! Use [`StacCatalog`] to keep Catalogs and Collections as rows of one table
//! and to link each Collection to the table that holds its Items.
//!
//! Use [`item_schema`] to prepare a table definition from a flattened Arrow
//! schema, [`ItemWriter`] to post Items to an existing supported table, and
//! [`search`] or [`search_with_options`] to search a table snapshot.

#![deny(missing_docs)]

mod binding;
mod catalog;
mod error;
mod geometry;
mod schema;
mod scratch;
mod search;
mod writer;

pub use catalog::StacCatalog;
pub use error::{Error, Limit};
pub use schema::item_schema;
pub use search::{
    SearchFilter, SearchOptions, SearchRequest, SearchResult, SearchSpatial, search,
    search_with_options,
};
pub use writer::{ItemWriter, PostResult, WriteMode, WriterLimits};

/// A result from an icestac operation.
pub type Result<T> = std::result::Result<T, Error>;
