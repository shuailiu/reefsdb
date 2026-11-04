use std::sync::Arc;

use datafusion::execution::session_state::SessionStateBuilder;

/// Register  specific [`AnalyzerRule`]s with the SessionContext
///
/// [`AnalyzerRule`]: datafusion::optimizer::AnalyzerRule
pub fn register_analyzers(state: SessionStateBuilder) -> SessionStateBuilder {
    state
}
