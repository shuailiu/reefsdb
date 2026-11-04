//! TSM engine.
use std::sync::Arc;

use config::{StorageConfig, VLogConfig};
use limiter::rate::{self, Limit};
use tsm1::engine::SeriesIDSets;

use crate::config::{
    Config, DEFAULT_COMPACT_THROUGHPUT, DEFAULT_COMPACT_THROUGHPUT_BURST, DEFAULT_ENGINE,
    DEFAULT_INDEX, DEFAULT_MAX_CONCURRENT_COMPACTIONS, DEFAULT_VLOG_COMPACT_THROUGHPUT,
    DEFAULT_VLOG_COMPACT_THROUGHPUT_BURST, DEFAULT_VLOG_MAX_CONCURRENT_COMPACTIONS,
    VLogConfig as EngineVLogConfig,
};

pub mod data_encoding;
pub mod limiter;
pub mod tsm1;
pub mod vlog;

/// EngineOptions represents the options used to initialize the engine.
pub struct EngineOptions {
    pub engine_version: String,
    pub index_version: String,
    pub shard_id: u64,

    // Limits the concurrent number of TSM files that can be loaded at once.
    pub open_limiter: limiter::Fixed,

    // compaction_disabled specifies shards should not schedule compactions.
    // This option is intended for offline tooling.
    pub compaction_disabled: bool,
    // compaction_planner_creator    CompactionPlannerCreator  // nil
    // compaction_limiter limits the number of level compaction tasks can be run at once.
    pub compaction_limiter: Option<Arc<limiter::Fixed>>,
    // compaction_throughput_limiter limits the bytes of writes to disk for snapshot and level compaction.
    pub compaction_throughput_limiter: Option<rate::Limiter>,
    pub wal_enabled: bool,
    pub monitor_disabled: bool, // false

    // vlog_enabled controls whether the vlog is enabled, if true, the encoded values which size if greater
    // than min_vlog_size will be written to the vlog when write snapshot.
    pub vlog_enabled: bool,
    // vlog_compaction_limiter limits the number of vlog compaction tasks can be run at once.
    pub vlog_compaction_limiter: Option<Arc<limiter::Fixed>>,
    // vlog_compaction_throughput_limiter limits the bytes of writes to disk for snapshot and vlog compaction.
    pub vlog_compaction_throughput_limiter: Option<rate::Limiter>,
    pub vlog_compact_plan: String,

    // // DatabaseFilter is a predicate controlling which databases may be opened.
    // // If no function is set, all databases will be opened.
    // DatabaseFilter func(database string) bool  // nil

    // // RetentionPolicyFilter is a predicate controlling which combination of database and retention policy may be opened.
    // // nil will allow all combinations to pass.
    // RetentionPolicyFilter func(database, rp string) bool  // nil

    // // ShardFilter is a predicate controlling which combination of database, retention policy and shard group may be opened.
    // // nil will allow all combinations to pass.
    // ShardFilter func(database, rp string, id uint64) bool  // nil
    pub config: Config,
    pub vlog_config: EngineVLogConfig,

    pub series_id_sets: Option<Box<dyn SeriesIDSets + Sync + Send>>,
    // TODO:
    // FieldValidator FieldValidator  // defaultFieldValidator

    // FileStoreObserver FileStoreObserver    // nil
}

impl EngineOptions {
    /// The default compaction_limiter is num cpus, and default compaction_throughput_limiter is None
    /// indicates there is no compact limit.
    pub fn new(storage_config: StorageConfig, vlog_config: VLogConfig) -> Self {
        let config = Config {
            // Compaction options for tsm1
            cache_max_memory_size: storage_config.storage_cache_max_memory_size,
            cache_snapshot_memory_size: storage_config.storage_cache_snapshot_memory_size,
            cache_snapshot_write_cold_duration: storage_config
                .storage_cache_snapshot_write_cold_duration,
            compact_full_write_cold_duration: storage_config
                .storage_compact_full_write_cold_duration,
            compact_throughput_burst: storage_config.storage_compact_throughput_burst,
            max_concurrent_compactions: storage_config.storage_max_concurrent_compactions,

            wal_enabled: storage_config.storage_wal_enabled,
            wal_fsync_delay: storage_config.storage_wal_fsync_delay,
            ..Default::default()
        };

        let cpus = num_cpus::get();
        let mut max_wal_writers = vlog_config.vlog_max_wal_writers as i32;
        if max_wal_writers == 0 {
            max_wal_writers = i32::max(cpus as i32 / 2, 1);
        }
        let mut max_vlog_writers = vlog_config.vlog_max_vlog_writers as i32;
        if max_vlog_writers == 0 {
            max_vlog_writers = 1;
        }

        let mut vlog_compact_level_1_min_files = vlog_config.vlog_compact_level_1_min_files;
        if vlog_compact_level_1_min_files == 0 {
            vlog_compact_level_1_min_files = ((cpus as i64) / 2).clamp(8, 64);
        }

        let mut vlog_compact_level_2_min_files = vlog_config.vlog_compact_level_2_min_files;
        if vlog_compact_level_2_min_files == 0 {
            vlog_compact_level_2_min_files = ((cpus as i64) / 4).clamp(4, 32);
        }

        let mut vlog_compact_level_3_min_files = vlog_config.vlog_compact_level_3_min_files;
        if vlog_compact_level_3_min_files == 0 {
            vlog_compact_level_3_min_files = ((cpus as i64) / 8).clamp(4, 16);
        }

        let mut vlog_compact_full_min_files = vlog_config.vlog_compact_full_min_files;
        if vlog_compact_full_min_files == 0 {
            vlog_compact_full_min_files = ((cpus as i64) * 4).clamp(64, 256);
        }

        let engine_vlog_config = EngineVLogConfig {
            min_vlog_size: vlog_config.vlog_min_vlog_size,

            max_wal_writers,
            max_vlog_writers,
            wal_fsync_delay: vlog_config.vlog_wal_fsync_delay,

            index_cache_max_memory_size: vlog_config.vlog_index_cache_max_memory_size,
            index_cache_snapshot_memory_size: vlog_config.vlog_index_cache_snapshot_memory_size,
            index_cache_snapshot_write_cold_duration: vlog_config
                .vlog_index_cache_snapshot_write_cold_duration,
            index_compact_full_write_cold_duration: vlog_config
                .vlog_index_compact_full_write_cold_duration,

            max_concurrent_compactions: vlog_config.vlog_max_concurrent_compactions,
            vlog_compact_level_1_min_files,
            vlog_compact_level_2_min_files,
            vlog_compact_level_3_min_files,
            vlog_compact_full_min_files,

            vlog_level_1_max_size_per_compact: vlog_config.vlog_level_1_max_size_per_compact,
            vlog_level_2_max_size_per_compact: vlog_config.vlog_level_2_max_size_per_compact,
            vlog_level_3_max_size_per_compact: vlog_config.vlog_level_3_max_size_per_compact,
            vlog_level_4_max_size_per_compact: vlog_config.vlog_level_4_max_size_per_compact,

            vlog_compact_full_write_cold_duration: vlog_config
                .vlog_compact_full_write_cold_duration,
            vlog_compact_throughput_burst: vlog_config.vlog_compact_throughput_burst,
            vlog_compact_prioritize_lru_keys: vlog_config.vlog_compact_prioritize_lru_keys,
            vlog_compact_uncached_keys: vlog_config.vlog_compact_uncached_keys,

            trace_logging_enabled: vlog_config.vlog_trace_logging_enabled,
            ..Default::default()
        };

        let mut lim = config.max_concurrent_compactions;
        if lim == 0 {
            lim = num_cpus::get() as i64 / 2;
            if lim < 1 {
                lim = 1;
            }
        }
        // Don't allow more compactions to run than cores.
        if lim > num_cpus::get() as i64 {
            lim = num_cpus::get() as i64;
        }
        let compaction_limiter = Some(Arc::new(limiter::Fixed::new(lim as i32)));

        let mut compaction_throughput_limiter = None;
        let throughput = config.compact_throughput;
        let mut throughput_burst = config.compact_throughput_burst;
        if throughput_burst > 0 {
            if throughput_burst < throughput {
                throughput_burst = throughput;
            }
            compaction_throughput_limiter = Some(rate::Limiter::new(
                Limit(throughput as f64),
                throughput_burst,
            ));
        }

        let mut lim = engine_vlog_config.max_concurrent_compactions;
        if lim == 0 {
            lim = num_cpus::get() as i64 / 2;
            if lim < 1 {
                lim = 1;
            }
        }
        // Don't allow more compactions to run than cores.
        if lim > num_cpus::get() as i64 {
            lim = num_cpus::get() as i64;
        }
        let vlog_compaction_limiter = Some(Arc::new(limiter::Fixed::new(lim as i32)));

        let mut vlog_compaction_throughput_limiter = None;
        let throughput = engine_vlog_config.vlog_compact_throughput;
        let mut throughput_burst = engine_vlog_config.vlog_compact_throughput_burst;
        if throughput_burst > 0 {
            if throughput_burst < throughput {
                throughput_burst = throughput;
            }
            vlog_compaction_throughput_limiter = Some(rate::Limiter::new(
                Limit(throughput as f64),
                throughput_burst,
            ));
        }
        Self {
            engine_version: DEFAULT_ENGINE.to_string(),
            index_version: DEFAULT_INDEX.to_string(),
            shard_id: 0,

            open_limiter: limiter::Fixed::new(num_cpus::get() as i32),
            compaction_disabled: false,
            compaction_limiter,
            compaction_throughput_limiter,

            wal_enabled: config.wal_enabled,
            monitor_disabled: false,
            vlog_enabled: vlog_config.vlog_enabled,
            vlog_compaction_limiter,
            vlog_compaction_throughput_limiter,
            vlog_compact_plan: vlog_config.vlog_compact_plan.clone(),

            config,
            vlog_config: engine_vlog_config,

            series_id_sets: None,
        }
    }
}

impl Default for EngineOptions {
    fn default() -> Self {
        let config = Config::default();
        let engine_vlog_config = EngineVLogConfig::default();
        let mut lim = DEFAULT_MAX_CONCURRENT_COMPACTIONS;
        if lim == 0 {
            lim = num_cpus::get() as i64 / 2;
            if lim < 1 {
                lim = 1;
            }
        }
        // Don't allow more compactions to run than cores.
        if lim > num_cpus::get() as i64 {
            lim = num_cpus::get() as i64;
        }
        let compaction_limiter = Some(Arc::new(limiter::Fixed::new(lim as i32)));

        let mut compaction_throughput_limiter = None;
        let throughput = DEFAULT_COMPACT_THROUGHPUT;
        let mut throughput_burst = DEFAULT_COMPACT_THROUGHPUT_BURST;
        if throughput_burst > 0 {
            if throughput_burst < throughput {
                throughput_burst = throughput;
            }
            compaction_throughput_limiter = Some(rate::Limiter::new(
                Limit(throughput as f64),
                throughput_burst,
            ));
        }

        let mut lim = DEFAULT_VLOG_MAX_CONCURRENT_COMPACTIONS;
        if lim == 0 {
            lim = num_cpus::get() as i64 / 2;
            if lim < 1 {
                lim = 1;
            }
        }
        // Don't allow more compactions to run than cores.
        if lim > num_cpus::get() as i64 {
            lim = num_cpus::get() as i64;
        }
        let vlog_compaction_limiter = Some(Arc::new(limiter::Fixed::new(lim as i32)));

        let mut vlog_compaction_throughput_limiter = None;
        let throughput = DEFAULT_VLOG_COMPACT_THROUGHPUT;
        let mut throughput_burst = DEFAULT_VLOG_COMPACT_THROUGHPUT_BURST;
        if throughput_burst > 0 {
            if throughput_burst < throughput {
                throughput_burst = throughput;
            }
            vlog_compaction_throughput_limiter = Some(rate::Limiter::new(
                Limit(throughput as f64),
                throughput_burst,
            ));
        }
        Self {
            engine_version: DEFAULT_ENGINE.to_string(),
            index_version: DEFAULT_INDEX.to_string(),
            shard_id: 0,

            open_limiter: limiter::Fixed::new(num_cpus::get() as i32),
            compaction_disabled: false,
            compaction_limiter,
            compaction_throughput_limiter,

            wal_enabled: true,
            monitor_disabled: false,
            vlog_enabled: false,
            vlog_compaction_limiter,
            vlog_compaction_throughput_limiter,
            vlog_compact_plan: "default".to_string(),

            config,
            vlog_config: engine_vlog_config,

            series_id_sets: None,
        }
    }
}

impl Clone for EngineOptions {
    fn clone(&self) -> Self {
        let series_id_sets = self.series_id_sets.as_ref().map(|ids| ids.clone_self());

        Self {
            engine_version: self.engine_version.clone(),
            index_version: self.index_version.clone(),
            shard_id: self.shard_id,

            open_limiter: self.open_limiter.clone(),

            compaction_disabled: self.compaction_disabled,
            compaction_limiter: self.compaction_limiter.clone(),
            compaction_throughput_limiter: self.compaction_throughput_limiter.clone(),

            wal_enabled: self.wal_enabled,

            vlog_enabled: self.vlog_enabled,
            vlog_compaction_limiter: self.vlog_compaction_limiter.clone(),
            vlog_compaction_throughput_limiter: self.vlog_compaction_throughput_limiter.clone(),
            vlog_compact_plan: self.vlog_compact_plan.clone(),

            monitor_disabled: self.monitor_disabled,

            config: self.config.clone(),
            vlog_config: self.vlog_config.clone(),

            series_id_sets,
        }
    }
}

/// VLogOptions represents the options used to initialize the vlog.
pub struct VLogOptions {
    pub engine_version: String,
    pub shard_id: u64,

    // Limits the concurrent number of TSM files that can be loaded at once.
    pub open_limiter: limiter::Fixed,

    // compaction_disabled specifies shards should not schedule compactions.
    // This option is intended for offline tooling.
    pub compaction_disabled: bool,
    // compaction_planner_creator    CompactionPlannerCreator  // nil
    // compaction_limiter limits the number of level compaction tasks can be run at once.
    pub compaction_limiter: Option<Arc<limiter::Fixed>>,
    // compaction_throughput_limiter limits the bytes of writes to disk for snapshot and level compaction.
    pub compaction_throughput_limiter: Option<rate::Limiter>,
    pub monitor_disabled: bool, // false

    // // DatabaseFilter is a predicate controlling which databases may be opened.
    // // If no function is set, all databases will be opened.
    // DatabaseFilter func(database string) bool  // nil

    // // RetentionPolicyFilter is a predicate controlling which combination of database and retention policy may be opened.
    // // nil will allow all combinations to pass.
    // RetentionPolicyFilter func(database, rp string) bool  // nil

    // // ShardFilter is a predicate controlling which combination of database, retention policy and shard group may be opened.
    // // nil will allow all combinations to pass.
    // ShardFilter func(database, rp string, id uint64) bool  // nil
    pub config: EngineVLogConfig,
    // series_id_sets: Option<Box<dyn SeriesIDSets + Sync + Send>>,
    // TODO:
    // FieldValidator FieldValidator  // defaultFieldValidator

    // OnNewEngine func(Engine)  // nil

    // FileStoreObserver FileStoreObserver    // nil
}

impl VLogOptions {
    /// The default compaction_limiter is num cpus, and default compaction_throughput_limiter is None
    /// indicates there is no compact lmit.
    pub fn new(
        max_concurrent_compactions: i64,
        compact_throughput: i64,
        compact_throughput_burst: i64,
    ) -> Self {
        let mut lim = max_concurrent_compactions;
        if lim == 0 {
            lim = num_cpus::get() as i64 / 2;
            if lim < 1 {
                lim = 1;
            }
        }
        // Don't allow more compactions to run than cores.
        if lim > num_cpus::get() as i64 {
            lim = num_cpus::get() as i64;
        }

        let compaction_limiter = Some(Arc::new(limiter::Fixed::new(lim as i32)));

        let mut compaction_throughput_limiter = None;
        let throughput = compact_throughput;
        let mut throughput_burst = compact_throughput_burst;
        if throughput_burst > 0 {
            if throughput_burst < throughput {
                throughput_burst = throughput;
            }
            compaction_throughput_limiter = Some(rate::Limiter::new(
                Limit(throughput as f64),
                throughput_burst,
            ));
        }

        Self {
            engine_version: DEFAULT_ENGINE.to_string(),
            shard_id: 0,

            open_limiter: limiter::Fixed::new(num_cpus::get() as i32),
            compaction_disabled: false,
            compaction_limiter,
            compaction_throughput_limiter,

            monitor_disabled: false,

            config: EngineVLogConfig::default(),
        }
    }
}

impl Default for VLogOptions {
    fn default() -> Self {
        Self::new(
            DEFAULT_VLOG_MAX_CONCURRENT_COMPACTIONS,
            DEFAULT_VLOG_COMPACT_THROUGHPUT,
            DEFAULT_VLOG_COMPACT_THROUGHPUT_BURST,
        )
    }
}

impl Clone for VLogOptions {
    fn clone(&self) -> Self {
        Self {
            engine_version: self.engine_version.clone(),
            shard_id: self.shard_id,

            open_limiter: self.open_limiter.clone(),

            compaction_disabled: self.compaction_disabled,
            compaction_limiter: self.compaction_limiter.clone(),
            compaction_throughput_limiter: self.compaction_throughput_limiter.clone(),
            monitor_disabled: self.monitor_disabled,

            config: self.config.clone(),
        }
    }
}
