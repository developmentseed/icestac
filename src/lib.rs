//! STAC Item schemas for Apache Iceberg v3.
//!
//! Use [`item_schema`] to prepare a table definition from a flattened Arrow
//! schema. No sample rows, file decoder or running catalog are required.

#![deny(missing_docs)]

// The production caller lands with the next writer slice.
#[cfg(test)]
mod binding;
mod error;
mod schema;

pub use error::Error;
pub use schema::item_schema;

/// A result from an icestac operation.
pub type Result<T> = std::result::Result<T, Error>;
