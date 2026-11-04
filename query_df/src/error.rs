// Error boundary for query_df.
//
// Two layers on purpose (see design §5):
//   * `PortError` — the storage-facing error that crosses the (future)
//     spawn_blocking seam. It must be Send + Sync and must never panic; the
//     downcast "unknown concrete iterator" case lands here as `SchemaMismatch`.
//   * `Error` — the crate-level error, converted to `DataFusionError::External`
//     only at the boundary where we implement DataFusion traits.

use snafu::Snafu;

/// Storage-facing error produced by a [`crate::scan::ScanPort`] implementation.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum PortError {
    /// An error surfaced by the underlying storage engine (tsdb).
    #[snafu(display("storage error: {message}"))]
    Storage { message: String },

    /// The data did not match the expected schema/shape (e.g. a non-UTF-8
    /// measurement name, or an unknown concrete iterator type during downcast).
    /// This replaces the panics in the old bridge.
    #[snafu(display("schema mismatch: {detail}"))]
    SchemaMismatch { detail: String },
}

impl PortError {
    /// Wraps any displayable storage error.
    pub fn storage(e: impl std::fmt::Display) -> Self {
        PortError::Storage {
            message: e.to_string(),
        }
    }

    /// Builds a `SchemaMismatch` from a message.
    pub fn schema_mismatch(detail: impl Into<String>) -> Self {
        PortError::SchemaMismatch {
            detail: detail.into(),
        }
    }
}

/// Crate-level error.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// A storage-port error.
    #[snafu(display("{source}"))]
    Port { source: PortError },
}

impl From<PortError> for Error {
    fn from(source: PortError) -> Self {
        Error::Port { source }
    }
}

impl From<Error> for datafusion::error::DataFusionError {
    fn from(e: Error) -> Self {
        datafusion::error::DataFusionError::External(Box::new(e))
    }
}

impl From<PortError> for datafusion::error::DataFusionError {
    fn from(e: PortError) -> Self {
        datafusion::error::DataFusionError::External(Box::new(Error::from(e)))
    }
}
