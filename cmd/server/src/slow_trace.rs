#[cfg(feature = "slow-trace")]
pub(crate) type TraceInstant = std::time::Instant;

#[cfg(not(feature = "slow-trace"))]
pub(crate) type TraceInstant = ();

#[cfg(feature = "slow-trace")]
const QUERY_STAGE_THRESHOLD_MS: u64 = 20;

#[cfg(feature = "slow-trace")]
#[inline]
pub(crate) fn now() -> TraceInstant {
    std::time::Instant::now()
}

#[cfg(not(feature = "slow-trace"))]
#[inline]
pub(crate) fn now() -> TraceInstant {}

#[cfg(feature = "slow-trace")]
#[inline]
pub(crate) fn log_query_stage(stage: &str, start: TraceInstant, context: &str) {
    let elapsed = start.elapsed();
    if elapsed > std::time::Duration::from_millis(QUERY_STAGE_THRESHOLD_MS) {
        let context = if context.is_empty() {
            String::new()
        } else {
            format!(" {}", context)
        };
        eprintln!(
            "reefsdb_slow_query_stage stage={} elapsed_ms={}{}",
            stage,
            elapsed.as_millis(),
            context
        );
    }
}

#[cfg(not(feature = "slow-trace"))]
#[inline]
pub(crate) fn log_query_stage(_stage: &str, _start: TraceInstant, _context: &str) {}
