use std::{path::Path, time::Duration};

use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
pub struct Config {
    pub http: HttpConfig,
    pub global: GlobalConfig,
    pub storage: StorageConfig,
    pub vlog: VLogConfig,
    pub query: QueryConfig,
}

#[derive(Debug, Deserialize, PartialEq)]
pub struct HttpConfig {
    pub http_bind_address: String,

    #[serde(deserialize_with = "deserialize_duration")]
    pub http_idle_timeout: Duration,

    pub http_body_limit: String,
}

#[derive(Debug, Deserialize, PartialEq)]
pub struct GlobalConfig {
    // pub rt_global_size: i64,
    pub rt_global_workers: i64,
    pub rt_global_blocking_workers: i64,
    // pub rt_compact_size: i64,
    pub rt_compact_workers: i64,
    pub rt_compact_blocking_workers: i64,
}

#[derive(Debug, Deserialize, PartialEq)]
pub struct StorageConfig {
    pub engine_path: String,

    pub storage_cache_max_memory_size: i64,
    pub storage_cache_snapshot_memory_size: i64,

    #[serde(deserialize_with = "deserialize_duration")]
    pub storage_cache_snapshot_write_cold_duration: Duration,

    #[serde(deserialize_with = "deserialize_duration")]
    pub storage_compact_full_write_cold_duration: Duration,

    pub storage_compact_throughput_burst: i64,
    pub storage_max_concurrent_compactions: i64,
    pub storage_max_index_log_file_size: i64,
    // pub storage_no_validate_field_size: bool,

    // #[serde(deserialize_with = "deserialize_duration")]
    // pub storage_retention_check_interval: Duration,

    // storage_series_file_max_concurrent_snapshot_compactions: i64,
    pub storage_series_id_set_cache_size: i64,

    // #[serde(deserialize_with = "deserialize_duration")]
    // pub storage_shard_precreator_advance_period: Duration,

    // #[serde(deserialize_with = "deserialize_duration")]
    // pub storage_shard_precreator_check_interval: Duration,

    // pub storage_tsm_use_madv_willneed: bool,
    // pub storage_validate_keys: bool,
    pub storage_wal_enabled: bool,

    #[serde(deserialize_with = "deserialize_duration")]
    pub storage_wal_fsync_delay: Duration,
}

#[derive(Debug, Deserialize, PartialEq)]
pub struct VLogConfig {
    pub vlog_enabled: bool,

    pub vlog_min_vlog_size: i64,

    pub vlog_max_vlog_writers: i64,
    pub vlog_max_wal_writers: i64,

    pub vlog_index_cache_max_memory_size: i64,
    pub vlog_index_cache_snapshot_memory_size: i64,
    #[serde(deserialize_with = "deserialize_duration")]
    pub vlog_index_cache_snapshot_write_cold_duration: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub vlog_index_compact_full_write_cold_duration: Duration,

    pub vlog_max_concurrent_compactions: i64,

    pub vlog_compact_level_1_min_files: i64,
    pub vlog_compact_level_2_min_files: i64,
    pub vlog_compact_level_3_min_files: i64,
    pub vlog_compact_full_min_files: i64,

    pub vlog_level_1_max_size_per_compact: i64,
    pub vlog_level_2_max_size_per_compact: i64,
    pub vlog_level_3_max_size_per_compact: i64,
    pub vlog_level_4_max_size_per_compact: i64,

    #[serde(deserialize_with = "deserialize_duration")]
    pub vlog_compact_full_write_cold_duration: Duration,
    pub vlog_compact_throughput_burst: i64,
    #[serde(deserialize_with = "deserialize_duration")]
    pub vlog_wal_fsync_delay: Duration,

    pub vlog_trace_logging_enabled: bool,

    pub vlog_compact_plan: String,
    pub vlog_compact_prioritize_lru_keys: bool,
    pub vlog_compact_uncached_keys: bool,
}

#[derive(Debug, Deserialize, PartialEq)]
pub struct QueryConfig {
    pub query_concurrency: i64,
}

// Custom duration deserializer: parse "30m0s" to Duration
fn deserialize_duration<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s: String = Deserialize::deserialize(deserializer)?;
    duration_str::parse(&s).map_err(serde::de::Error::custom)
}

pub fn load_config(path: impl AsRef<Path>) -> Result<Config, Box<dyn std::error::Error>> {
    let toml_content = std::fs::read_to_string(path)?;
    let config: Config = toml::from_str(&toml_content)?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::load_config;
    use crate::config::{Config, GlobalConfig, HttpConfig, QueryConfig, StorageConfig, VLogConfig};

    #[test]
    fn test_load_config() {
        let config_path = std::env::current_dir().unwrap().join("example/config.toml");
        let config = load_config(&config_path).unwrap();
        let exp = Config {
            http: HttpConfig {
                http_bind_address: ":3000".to_string(),
                http_idle_timeout: duration_str::parse("0s").unwrap(),
                http_body_limit: "64MB".to_string(),
            },
            global: GlobalConfig {
                rt_global_workers: 0,
                rt_global_blocking_workers: 512,
                rt_compact_workers: 0,
                rt_compact_blocking_workers: 512,
            },
            storage: StorageConfig {
                engine_path: String::from(""),
                storage_cache_max_memory_size: 1073741824,
                storage_cache_snapshot_memory_size: 26214400,
                storage_cache_snapshot_write_cold_duration: duration_str::parse("10m0s").unwrap(),
                storage_compact_full_write_cold_duration: duration_str::parse("4h0m0s").unwrap(),
                storage_compact_throughput_burst: 50331648,
                storage_max_concurrent_compactions: 0,
                storage_max_index_log_file_size: 1048576,
                storage_series_id_set_cache_size: 100,
                storage_wal_enabled: true,
                storage_wal_fsync_delay: duration_str::parse("0s").unwrap(),
            },
            vlog: VLogConfig {
                vlog_enabled: false,
                vlog_min_vlog_size: 0,
                vlog_max_vlog_writers: 1,
                vlog_max_wal_writers: 0,
                vlog_wal_fsync_delay: duration_str::parse("0s").unwrap(),

                vlog_index_cache_max_memory_size: 10737418240,
                vlog_index_cache_snapshot_memory_size: 2147483648,
                vlog_index_cache_snapshot_write_cold_duration: duration_str::parse("12h0m0s")
                    .unwrap(),
                vlog_index_compact_full_write_cold_duration: duration_str::parse("24h0m0s")
                    .unwrap(),

                vlog_max_concurrent_compactions: 0,
                vlog_compact_full_write_cold_duration: duration_str::parse("4h0m0s").unwrap(),
                vlog_compact_throughput_burst: 50331648,

                vlog_trace_logging_enabled: false,

                vlog_compact_plan: String::from("default"),
                vlog_compact_uncached_keys: true,
            },
            query: QueryConfig {
                query_concurrency: 0,
            },
        };

        assert_eq!(exp, config, "exp: {:?}, got: {:?}", exp, config,)
    }
}
