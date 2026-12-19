//! STAC Item schemas and writes for Apache Iceberg v3.
//!
//! Use [`item_schema`] to prepare a table definition from a flattened Arrow
//! schema, and [`ItemWriter`] to post Items to an existing supported table.

#![deny(missing_docs)]

mod binding;
mod error;
mod schema;
mod scratch;
mod writer;

pub use error::{Error, Limit};
pub use schema::item_schema;
pub use writer::{ItemWriter, PostResult, WriterLimits};

/// A result from an icestac operation.
pub type Result<T> = std::result::Result<T, Error>;
