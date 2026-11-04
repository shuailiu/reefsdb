//! Server library half. Split out from the binary so integration tests can
//! construct a [`http::HttpInstance`] over a temp shard and drive the real HTTP
//! handlers (and the full server) from the outside in.

use common_util::runtime::global::RuntimeOptions;
use config::load_config;
use snafu::{ResultExt, Snafu};
use tracing::Level;
use tracing_subscriber::FmtSubscriber;

use crate::engine::init_shard;
use crate::http::{HttpInstance, run_http_server};

pub mod engine;
pub mod http;
mod slow_trace;

/// Error type for the server run path.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// IO error.
    #[snafu(display("{source}"))]
    IO { source: std::io::Error },

    /// Point error.
    #[snafu(display("point error: {}", source))]
    Point { source: models::points::Error },

    /// Engine error.
    #[snafu(display("engine error: {}", source))]
    Engine {
        source: tsdb::engine::tsm1::engine::Error,
    },

    /// Shard error.
    #[snafu(display("shard error: {}", source))]
    Shard { source: tsdb::shard::Error },

    /// Hyper error.
    #[snafu(display("hyper error: {}", source))]
    Hyper { source: hyper::Error },
}

/// Result type for the server run path.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Loads config, initializes the global runtimes and the shard, and runs the
/// HTTP server until shutdown.
pub fn run() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let subscriber = FmtSubscriber::builder()
        .with_max_level(Level::TRACE)
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    let config = load_config(
        std::env::current_dir()
            .unwrap()
            .join("config/example/config.toml"),
    )
    .expect("Load form config file failed");

    let rt_options = RuntimeOptions::new(
        config.global.rt_global_workers as usize,
        config.global.rt_global_blocking_workers as usize,
        config.global.rt_compact_workers as usize,
        config.global.rt_compact_blocking_workers as usize,
    );
    common_util::runtime::global::init_global_runtimes(&rt_options);

    let http_bind_address = if config.http.http_bind_address.starts_with(':') {
        format!("0.0.0.0{}", config.http.http_bind_address)
    } else {
        config.http.http_bind_address.clone()
    };

    let instance = HttpInstance::new(init_shard("tsi1", config))?;
    instance
        .schema_provider
        .shard()
        .open()
        .expect("Open shard failed");
    tracing::info!("engine path: {:?}", instance.schema_provider.shard().path());

    std::thread::Builder::new()
        .name("main_spawn".to_string())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()
                .expect("Failed building the Runtime")
                .block_on(async move {
                    let listener = match tokio::net::TcpListener::bind(&http_bind_address).await {
                        Ok(l) => l,
                        Err(e) => {
                            eprintln!("bind error on {http_bind_address}: {e}");
                            return;
                        }
                    };
                    run_http_server(listener, instance).await
                })
        })
        .context(IOSnafu)?
        .join()
        .expect("Couldn't join on the associated thread");

    Ok(())
}
