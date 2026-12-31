//! Convert flattened Arrow Item schemas to Iceberg v3.
#![deny(missing_docs)]

mod error;
mod schema;

pub use error::Error;
pub use schema::item_schema;

/// Result of an icestac operation.
pub type Result<T> = std::result::Result<T, Error>;
