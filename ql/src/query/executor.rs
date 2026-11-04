use snafu::Snafu;

/// Error type for Shard.
#[derive(Debug, Snafu)]
pub enum Error {
    // InvalidQuery is returned when executing an unknown query type.
    #[snafu(display("invalid query"))]
    InvalidQuery,

    // NotExecuted is returned when a statement is not executed in a query.
    // This can occur when a previous statement in the same query has errored.
    #[snafu(display("not executed"))]
    NotExecuted,

    // QueryInterrupted is an error returned when the query is interrupted.
    #[snafu(display("query interrupted"))]
    QueryInterrupted,
}

/// Result type for Shard.
pub type Result<T, E = Error> = std::result::Result<T, E>;
