use std::sync::Arc;

use datafusion::{
    execution::session_state::SessionStateBuilder, physical_optimizer::PhysicalOptimizerRule,
};

/// Register   specific [`PhysicalOptimizerRule`]s with the SessionContext
pub fn register_physical_optimizers(mut state: SessionStateBuilder) -> SessionStateBuilder {
    state
}
