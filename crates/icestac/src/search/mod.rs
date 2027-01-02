pub(crate) mod execution;
mod request;

use crate::Error;
pub use request::{SearchFilter, SearchOptions, SearchRequest, SearchSpatial};

fn execution_error(error: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::SearchExecution(Box::new(error))
}
