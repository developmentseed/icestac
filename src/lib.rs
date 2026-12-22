//! STAC Item schemas, writes, and searches for Apache Iceberg v3.
//!
//! Use [`item_schema`] to prepare a table definition from a flattened Arrow
//! schema, [`ItemWriter`] to post Items to an existing supported table, and
//! [`search`] or [`search_with_options`] to search a table snapshot.

#![deny(missing_docs)]

mod binding;
mod error;
mod geometry;
mod schema;
mod scratch;
mod search;
mod writer;

pub use error::{Error, Limit};
pub use schema::item_schema;
pub use search::{
    SearchFilter, SearchOptions, SearchRequest, SearchResult, SearchSpatial, search,
    search_with_options,
};
pub use writer::{ItemWriter, PostResult, WriteMode, WriterLimits};

/// A result from an icestac operation.
pub type Result<T> = std::result::Result<T, Error>;
