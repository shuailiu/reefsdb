// Thin binary entrypoint: all logic lives in the `server` library (src/lib.rs)
// so it can be driven by integration tests.

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    server::run()
}
