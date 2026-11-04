use std::sync::Arc;

use datafusion::execution::session_state::SessionStateBuilder;

/// Register  specific logical [`OptimizerRule`]s with the SessionContext
///
/// [`OptimizerRule`]: datafusion::optimizer::OptimizerRule
pub fn register_logical_optimizers(state: SessionStateBuilder) -> SessionStateBuilder {
    state
}
