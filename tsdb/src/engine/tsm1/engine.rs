//! Engine is a Time Structured Merge tree.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs, i64,
    io::Read,
    os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use common_util::{
    bytesutil,
    hll::HLL,
    runtime::global::{
        block_on_global, spawn_blocking_compact, spawn_blocking_global, spawn_compact,
    },
    time::{self, Time},
    to_str, to_string,
    wait_group::WaitGroup,
};
use models::{
    Tags,
    points::{
        BoolValue, FieldType, FloatValue, IntegerValue, StringValue, UnsignedValue, Val, Value,
    },
    statistic::Statistic,
};
use parking_lot::{Mutex, RwLock};
use ql::{
    DataType,
    ats::{BOOL, FLOAT, INTEGER, QL_MIN_TIME, STRING, UNKNOWN, UNSIGNED},
    ir::{ConditionalExpression, Expr, VarRef, VarRefDataType},
    query::iterator::IteratorOptions,
};
use scopeguard::defer;
use snafu::{ResultExt, Snafu, ensure};
use tokio_util::sync::CancellationToken;

use super::{
    cache::{self, Cache, CacheLoader},
    compact::{self, COMPACTION_TEMP_EXTENSION, Compactor, DefaultPlanner},
    file_store::{self, BAD_TSM_FILE_EXTENSION, FileStore, TMP_TSM_FILE_EXTENSION},
    iterator::{
        self, BoolAscendingCursor, BoolCursor, BoolDescendingCursor, BoolIter, BufCursor, Cursor,
        CursorAt, FloatAscendingCursor, FloatCursor, FloatDescendingCursor, FloatIter,
        IntegerCursor, IntegerDescendingCursor, IntegerIter, LiteralValueCursor,
        NoneBoolLiteralValueCursor, NoneFloatLiteralValueCursor, NoneIntegerLiteralValueCursor,
        NoneStringLiteralValueCursor, NoneUnsignedLiteralValueCursor, StringAscendingCursor,
        StringCursor, StringDescendingCursor, StringIter, UnsignedAscendingCursor, UnsignedCursor,
        UnsignedDescendingCursor, UnsignedIter,
    },
    query_iterator::QueryIterator,
    query_point,
    reader::TSMReader,
    scheduler::{Scheduler, VLogScheduler},
    wal::{DEFAULT_SEGMENT_SIZE, WAL, segment_file_names, vlog_segment_file_names},
    wal_impl,
};
use crate::{
    engine::{
        EngineOptions,
        data_encoding::{
            encoding::{BLOCK_BOOL, BLOCK_FLOAT64, BLOCK_INTEGER, BLOCK_STRING, BLOCK_UNSIGNED},
            encoding_pools::init_encoding_pools,
        },
        limiter::fixed::Fixed,
        tsm1::{
            compact::CompactionGroup,
            iterator::IntegerAscendingCursor,
            key_cursor::KeyCursor,
            measurement_fields::{MeasurementFieldSet, MeasurementFields},
            query_iterator,
        },
        vlog::{
            self,
            compact::{
                CompactionGroup as VLogCompactionGroup, Compactor as VLogCompactor,
                VLogCompactInfo, VLogCompactPlanner,
            },
            default_compact_plan::VLogDefaultPlanner,
            file_store::{self as vlog_file_store, FileStore as VLogFileStore},
            key_cursor::VLogKeyCursor,
            lazy_compact_plan::{VLogLazyCompactConfig, VLogLazyPlanner},
            reader::VLogReader,
            vlog_index_cache::{self, Cache as IndexCache, CacheLoader as IndexCacheLoader},
            vlog_index_wal::WAL as IndexWAL,
        },
    },
    index::{
        self, SeriesIterator, new_filter_undeleted_series_iterator_adapter,
        tsi1::{file_set::FileSet, index::Index},
    },
    series_file::SeriesFile,
    series_set::SeriesIDSet,
    slow_trace,
};

pub const TIME_BYTES: &str = "time";
pub const KEY_FIELD_SEPARATOR_BYTES: &str = KEY_FIELD_SEPARATOR;
pub const EMPTY_BYTES: &str = "";

// KEY_FIELD_SEPARATOR separates the series key from the field name in the composite key
// that identifies a specific field in series
pub const KEY_FIELD_SEPARATOR: &str = "#!~#";

// DELETE_FLUSH_THRESHOLD is the size in bytes of a batch of series keys to delete.
pub const DELETE_FLUSH_THRESHOLD: usize = 50 * 1024 * 1024;

// Statistics gathered by the engine.
const STAT_CACHE_COMPACTIONS: &str = "CacheCompactions";
const STAT_CACHE_COMPACTIONS_ACTIVE: &str = "CacheCompactionsActive";
const STAT_CACHE_COMPACTION_ERROR: &str = "CacheCompactionErr";
const STAT_CACHE_COMPACTION_DURATION: &str = "CacheCompactionDuration";

const STAT_TSM_LEVEL1_COMPACTIONS: &str = "TsmLevel1Compactions";
const STAT_TSM_LEVEL1_COMPACTIONS_ACTIVE: &str = "TsmLevel1CompactionsActive";
const STAT_TSM_LEVEL1_COMPACTION_ERROR: &str = "TsmLevel1CompactionErr";
const STAT_TSM_LEVEL1_COMPACTION_DURATION: &str = "TsmLevel1CompactionDuration";
const STAT_TSM_LEVEL1_COMPACTION_QUEUE: &str = "TsmLevel1CompactionQueue";

const STAT_TSM_LEVEL2_COMPACTIONS: &str = "TsmLevel2Compactions";
const STAT_TSM_LEVEL2_COMPACTIONS_ACTIVE: &str = "TsmLevel2CompactionsActive";
const STAT_TSM_LEVEL2_COMPACTION_ERROR: &str = "TsmLevel2CompactionErr";
const STAT_TSM_LEVEL2_COMPACTION_DURATION: &str = "TsmLevel2CompactionDuration";
const STAT_TSM_LEVEL2_COMPACTION_QUEUE: &str = "TsmLevel2CompactionQueue";

const STAT_TSM_LEVEL3_COMPACTIONS: &str = "TsmLevel3Compactions";
const STAT_TSM_LEVEL3_COMPACTIONS_ACTIVE: &str = "TsmLevel3CompactionsActive";
const STAT_TSM_LEVEL3_COMPACTION_ERROR: &str = "TsmLevel3CompactionErr";
const STAT_TSM_LEVEL3_COMPACTION_DURATION: &str = "TsmLevel3CompactionDuration";
const STAT_TSM_LEVEL3_COMPACTION_QUEUE: &str = "TsmLevel3CompactionQueue";

const STAT_TSM_OPTIMIZE_COMPACTIONS: &str = "TsmOptimizeCompactions";
const STAT_TSM_OPTIMIZE_COMPACTIONS_ACTIVE: &str = "TsmOptimizeCompactionsActive";
const STAT_TSM_OPTIMIZE_COMPACTION_ERROR: &str = "TsmOptimizeCompactionErr";
const STAT_TSM_OPTIMIZE_COMPACTION_DURATION: &str = "TsmOptimizeCompactionDuration";
const STAT_TSM_OPTIMIZE_COMPACTION_QUEUE: &str = "TsmOptimizeCompactionQueue";

const STAT_TSM_FULL_COMPACTIONS: &str = "TsmFullCompactions";
const STAT_TSM_FULL_COMPACTIONS_ACTIVE: &str = "TsmFullCompactionsActive";
const STAT_TSM_FULL_COMPACTION_ERROR: &str = "TsmFullCompactionErr";
const STAT_TSM_FULL_COMPACTION_DURATION: &str = "TsmFullCompactionDuration";
const STAT_TSM_FULL_COMPACTION_QUEUE: &str = "TsmFullCompactionQueue";

/// Error type for Engine.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// IO error.
    #[snafu(display("{reason}: {source}"))]
    IO {
        reason: String,
        source: std::io::Error,
    },

    /// Point error.
    #[snafu(display("engine point error: {}", source))]
    Point { source: models::points::Error },

    /// Index error.
    #[snafu(display("engine index error: {}", source))]
    Index {
        source: crate::index::tsi1::index::Error,
    },

    /// Index set error.
    #[snafu(display("engine index set error: {}", source))]
    IndexSet { source: crate::index::Error },

    /// Index error.
    #[snafu(display("engine series file error: {}", source))]
    SeriesFile { source: crate::series_file::Error },

    /// WAL error.
    #[snafu(display("engine wal error: {}", source))]
    WAL {
        source: crate::engine::tsm1::wal::Error,
    },

    /// WAL error.
    #[snafu(display("engine index wal error: {}", source))]
    IndexWAL {
        source: crate::engine::vlog::vlog_index_wal::Error,
    },

    /// Cache error.
    #[snafu(display("engine cache error: {}", source))]
    Cache {
        source: crate::engine::tsm1::cache::Error,
    },

    /// Cache error.
    #[snafu(display("engine index cache error: {}", source))]
    IndexCache {
        source: crate::engine::vlog::vlog_index_cache::Error,
    },

    /// File store error.
    #[snafu(display("engine file store error: {}", source))]
    FileStore {
        source: crate::engine::tsm1::file_store::Error,
    },

    /// VLog file store error.
    #[snafu(display("engine file store error: {}", source))]
    VLogFileStore {
        source: crate::engine::vlog::file_store::Error,
    },

    /// Measurement fields error.
    #[snafu(display("engine measurement fields error: {}", source))]
    MeasurementFields {
        source: crate::engine::tsm1::measurement_fields::Error,
    },

    /// TSM reader error.
    #[snafu(display("engine tsm reader error: {}", source))]
    TSMReader {
        source: crate::engine::tsm1::reader::Error,
    },

    // /// FieldSet error.
    // #[snafu(display("engine fieldset error: {}", source))]
    // FieldSet { source: crate::series_file::Error },
    /// Compact error.
    #[snafu(display("engine compact error: {}", source))]
    Compact {
        source: crate::engine::tsm1::compact::Error,
    },

    /// Query iterator error.
    #[snafu(display("engine compact error: {}", source))]
    QueryIterator {
        source: crate::engine::tsm1::query_iterator::Error,
    },

    /// Execute query error.
    #[snafu(display("execute query error: {}", source))]
    ExecuteQuery { source: ql::query::executor::Error },

    // ErrUnknownFieldType is returned when the type of a field cannot be determined.
    #[snafu(display("unknown field type"))]
    ErrUnknownFieldType,

    /// String error.
    #[snafu(display("{}", reason))]
    StringErr { reason: String },
}

/// Result type for Engine.
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<std::io::Error> for Error {
    fn from(source: std::io::Error) -> Error {
        Error::IO {
            reason: "".to_string(),
            source,
        }
    }
}

pub trait CallbackSeriesIDSet {
    fn for_each_series_id_set(&self, ids: &SeriesIDSet, id_set: &Arc<SeriesIDSet>);
}

pub trait SeriesIDSets {
    fn for_each(
        &self,
        ids: &SeriesIDSet,
        f: &dyn CallbackSeriesIDSet,
    ) -> Result<(), Box<dyn std::error::Error>>;

    fn clone_self(&self) -> Box<dyn SeriesIDSets + Sync + Send>;
}

/// Engine represents a storage engine with compressed blocks.
pub struct Engine {
    id: u64, // shard ID
    path: Arc<PathBuf>,

    index: Arc<Index>,
    sfile: Arc<SeriesFile>,
    fieldset: Arc<MeasurementFieldSet>,

    // wal_enabled determines whether writes to the WAL are enabled.  If this is false,
    // writes will only exist in the cache and can be lost if a snapshot has not occurred.
    wal_enabled: bool,

    vlog_enabled: bool,

    // Controls whether to enabled compactions when the engine is open
    enable_compactions_on_open: bool,

    stats: Arc<EngineStatistics>,

    compaction_plan: Arc<DefaultPlanner>,

    // Limiter for concurrent compactions.
    compaction_limiter: Option<Arc<Fixed>>,

    vlog_compaction_plan: Option<VLogCompactPlanner>,
    vlog_compaction_limiter: Option<Arc<Fixed>>, // TODO: 和 level compaction 分开？

    // scheduler: Arc<RwLock<Scheduler>>,

    // provides access to the total set of series IDs
    series_id_sets: Option<Box<dyn SeriesIDSets + Sync + Send>>,

    // // cache_flush_memory_size_threshold specifies the minimum size threshold for
    // // the cache when the engine should write a snapshot to a TSM file
    // cache_flush_memory_size_threshold: u64,

    // // CacheFlushWriteColdDuration specifies the length of time after which if
    // // no writes have been committed to the WAL, the engine will write
    // // a snapshot of the cache to a TSM file
    // cache_flush_write_cold_duration: Duration,
    pub inner: Arc<RwLock<Inner>>,
}

pub struct Inner {
    // cache_flush_memory_size_threshold specifies the minimum size threshold for
    // the cache when the engine should write a snapshot to a TSM file
    cache_flush_memory_size_threshold: u64,

    // CacheFlushWriteColdDuration specifies the length of time after which if
    // no writes have been committed to the WAL, the engine will write
    // a snapshot of the cache to a TSM file
    cache_flush_write_cold_duration: Duration,

    // The following group of fields is used to track the state of level compactions within the
    // Engine. The WaitGroup is used to monitor the compaction goroutines, the 'done' channel is
    // used to signal those goroutines to shutdown. Every request to disable level compactions will
    // call 'Wait' on 'wg', with the first goroutine to arrive (levelWorkers == 0 while holding the
    // lock) will close the done channel and re-assign 'nil' to the variable. Re-enabling will
    // decrease 'levelWorkers', and when it decreases to zero, level compactions will be started
    // back up again.
    wg: WaitGroup,                   // waitgroup for active level compaction tasks
    done: Option<CancellationToken>, // signal level compactions to stop
    level_workers: i32, // Number of "workers" that expect compactions to be in a disabled state

    snap_done: Option<CancellationToken>, // signal snapshot compactions to stop
    snap_wg: WaitGroup,                   // waitgroup for running snapshot compactions

    wal: Arc<WAL>,
    cache: Arc<Cache>,
    compactor: Arc<Compactor>,

    file_store: Arc<FileStore>,

    // vlog
    vlog_compactor: Option<Arc<VLogCompactor>>,
    vlog_inner: Option<Arc<RwLock<VLogInner>>>,

    // The following group of fields is used to track the state of vlog compactions within the
    // Engine.
    vlog_wg: WaitGroup, // waitgroup for active vlog compaction tasks
    vlog_done: Option<CancellationToken>, // signal vlog compactions to stop
    vlog_workers: i32,  // Number of "workers" that expect compactions to be in a disabled state
}

struct VLogInner {
    vlog_file_store: Arc<VLogFileStore>,
    vlog_index_wal: Arc<IndexWAL>,
    vlog_index_cache: Arc<IndexCache>,
}

#[cfg(test)]
static FAIL_ENGINE_WRITE_WAL_AFTER_CACHE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

unsafe impl Send for Inner {}
unsafe impl Sync for Inner {}

impl Inner {
    // Returns true if the Cache is over its flush threshold
    // or if the passed in lastWriteTime is older than the write cold threshold.
    pub fn should_compact_cache(&self, t: Time) -> bool {
        let sz = self.cache.size();
        if sz == 0 {
            return false;
        }

        if sz > self.cache_flush_memory_size_threshold {
            // println!(
            //     "shuuld_compact_cache...2, cache_size: {}, threshold: {}, size-threshold={} MB",
            //     sz,
            //     self.cache_flush_memory_size_threshold,
            //     (sz - self.cache_flush_memory_size_threshold) / 1024 / 1024
            // );
            return true;
        }

        let last_write_time = self.cache.last_write_time();
        if t < last_write_time {
            // Only checked sub can be executed
            return false;
        }

        t - last_write_time > self.cache_flush_write_cold_duration
    }

    /// Returns the time when this shard was last modified.
    pub fn last_modified(&self, wal_enabled: bool) -> time::Time {
        let fs_time = self.file_store.last_modified();

        if wal_enabled && self.wal.last_write_time() > fs_time {
            return self.wal.last_write_time();
        }

        fs_time
    }

    /// Returns the time when this vlog was last modified.
    pub fn vlog_last_modified(&self) -> time::Time {
        self.vlog_inner
            .as_ref()
            .unwrap()
            .read()
            .vlog_file_store
            .last_modified()
    }
}

impl Engine {
    const REINDEX_BATCH_SIZE: usize = 10000;

    /// Return a new instance of Engine.
    pub fn new(
        id: u64,
        index: Arc<Index>,
        path: Arc<PathBuf>,
        wal_path: Arc<PathBuf>,
        index_wal_path: Arc<PathBuf>,
        vlog_path: Arc<PathBuf>,
        sfile: Arc<SeriesFile>,
        opt: EngineOptions,
        // vlog_opt: VLogOptions,
    ) -> Result<Self> {
        fs::create_dir_all(path.as_path())?;
        fs::create_dir_all(vlog_path.as_path())?;
        let permissions = fs::Permissions::from_mode(0o777); // 'o' signifies octal
        fs::set_permissions(path.as_path(), permissions)?;
        // ensure the directory creation is actually fsync'd so that when we create files there
        // we don't lose them (see: https://www.usenix.org/system/files/conference/osdi14/osdi14-paper-pillai.pdf)
        std::fs::File::open(path.as_path())
            .expect("should be able to open just-created wal directory")
            .sync_all()
            .expect("fsync failure");

        // Fill encode pools and decoder pools first.
        init_encoding_pools();

        let wal = if opt.vlog_enabled {
            Arc::new(
                WAL::new_vlog_wal(
                    wal_path,
                    DEFAULT_SEGMENT_SIZE,
                    opt.vlog_config.max_wal_writers,
                    opt.vlog_config.wal_fsync_delay,
                )
                .context(WALSnafu)?,
            )
        } else {
            Arc::new(
                WAL::new_tsm_wal(wal_path, DEFAULT_SEGMENT_SIZE, opt.config.wal_fsync_delay)
                    .context(WALSnafu)?,
            )
        };

        let file_store = Arc::new(FileStore::new(
            Arc::clone(&path),
            Some(opt.open_limiter.clone()),
        ));

        let cache = Arc::new(Cache::new(opt.config.cache_max_memory_size as u64));
        let vlog_index_cache = Arc::new(IndexCache::new(
            opt.vlog_config.index_cache_max_memory_size as u64,
        ));
        let vlog_inner = if opt.vlog_enabled {
            Some(Arc::new(RwLock::new(VLogInner {
                vlog_file_store: Arc::new(
                    VLogFileStore::new(
                        Arc::clone(&vlog_path),
                        Some(opt.open_limiter),
                        Arc::clone(&vlog_index_cache),
                    )
                    .context(VLogFileStoreSnafu)?,
                ),
                vlog_index_wal: Arc::new(
                    IndexWAL::new(
                        index_wal_path,
                        DEFAULT_SEGMENT_SIZE,
                        opt.vlog_config.wal_fsync_delay,
                    )
                    .context(IndexWALSnafu)?,
                ),
                vlog_index_cache: Arc::clone(&vlog_index_cache),
            })))
        } else {
            None
        };

        let compactor = if opt.vlog_enabled {
            let vlog_file_store = Some(Arc::clone(
                &vlog_inner.as_ref().unwrap().read().vlog_file_store,
            ));
            Arc::new(Compactor::new(
                Arc::clone(&path),
                Arc::clone(&vlog_path),
                Arc::clone(&file_store),
                vlog_file_store,
                opt.compaction_throughput_limiter,
                opt.vlog_enabled,
                &opt.vlog_config,
            ))
        } else {
            Arc::new(Compactor::new(
                Arc::clone(&path),
                Arc::clone(&vlog_path),
                Arc::clone(&file_store),
                None,
                opt.compaction_throughput_limiter,
                opt.vlog_enabled,
                &opt.vlog_config,
            ))
        };

        let vlog_compactor = if opt.vlog_enabled {
            let vlog_file_store = Some(Arc::clone(
                &vlog_inner.as_ref().unwrap().read().vlog_file_store,
            ));
            Some(Arc::new(VLogCompactor::new(
                Arc::clone(&vlog_path),
                vlog_file_store,
                opt.vlog_compaction_throughput_limiter,
                &opt.vlog_config,
            )))
        } else {
            None
        };

        let compaction_plan = Arc::new(DefaultPlanner::new(
            Arc::clone(&file_store),
            opt.config.compact_full_write_cold_duration,
        ));

        let stats = Arc::new(EngineStatistics::default());

        let vlog_compaction_plan = if opt.vlog_enabled {
            match opt.vlog_compact_plan.as_str() {
                "default" => {
                    let vlog_file_store =
                        Arc::clone(&vlog_inner.as_ref().unwrap().read().vlog_file_store);
                    Some(VLogCompactPlanner::VLogDefaultPlanner(Arc::new(
                        VLogDefaultPlanner::new(
                            vlog_file_store,
                            opt.vlog_config.vlog_compact_full_write_cold_duration,
                        ),
                    )))
                }
                "lazy" => {
                    let vlog_file_store =
                        Arc::clone(&vlog_inner.as_ref().unwrap().read().vlog_file_store);
                    let config = VLogLazyCompactConfig {
                        vlog_compact_level_1_min_files: opt
                            .vlog_config
                            .vlog_compact_level_1_min_files,
                        vlog_compact_level_2_min_files: opt
                            .vlog_config
                            .vlog_compact_level_2_min_files,
                        vlog_compact_level_3_min_files: opt
                            .vlog_config
                            .vlog_compact_level_3_min_files,
                        vlog_compact_full_min_files: opt.vlog_config.vlog_compact_full_min_files,
                        vlog_level_1_max_size_per_compact: opt
                            .vlog_config
                            .vlog_level_1_max_size_per_compact,
                        vlog_level_2_max_size_per_compact: opt
                            .vlog_config
                            .vlog_level_2_max_size_per_compact,
                        vlog_level_3_max_size_per_compact: opt
                            .vlog_config
                            .vlog_level_3_max_size_per_compact,
                        vlog_level_4_max_size_per_compact: opt
                            .vlog_config
                            .vlog_level_4_max_size_per_compact,
                        compact_full_write_cold_duration: opt
                            .vlog_config
                            .vlog_compact_full_write_cold_duration,
                    };
                    Some(VLogCompactPlanner::VLogLazyPlanner(Arc::new(
                        VLogLazyPlanner::new(
                            Arc::clone(&index),
                            vlog_file_store,
                            vlog_index_cache,
                            config,
                            Arc::clone(&stats),
                            opt.vlog_config.vlog_compact_prioritize_lru_keys,
                            opt.vlog_config.vlog_compact_uncached_keys,
                        ),
                    )))
                }
                _ => panic!("invalid vlog compact plan type"),
            }
        } else {
            None
        };

        let inner = Inner {
            wg: WaitGroup::new(),
            done: None,
            level_workers: 0,
            snap_done: None,
            snap_wg: WaitGroup::new(),

            wal,
            cache,
            compactor,
            vlog_compactor,

            cache_flush_memory_size_threshold: opt.config.cache_snapshot_memory_size as u64,
            cache_flush_write_cold_duration: opt.config.cache_snapshot_write_cold_duration,

            file_store,
            vlog_inner,

            vlog_wg: WaitGroup::new(),
            vlog_done: None,
            vlog_workers: 0,
        };

        Ok(Self {
            id,
            path,

            index,
            sfile,
            fieldset: Arc::new(MeasurementFieldSet::default()),

            wal_enabled: opt.wal_enabled,
            vlog_enabled: opt.vlog_enabled,

            enable_compactions_on_open: true,

            stats,

            compaction_plan,
            compaction_limiter: opt.compaction_limiter,

            vlog_compaction_plan,
            vlog_compaction_limiter: opt.vlog_compaction_limiter,

            series_id_sets: opt.series_id_sets,

            // writers,
            // scheduler,
            inner: Arc::new(RwLock::new(inner)),
        })
    }

    #[cfg(test)]
    pub fn cache(&self) -> Arc<Cache> {
        Arc::clone(&self.inner.read().cache)
    }

    #[cfg(test)]
    pub fn file_store_keys(&self) -> HashMap<String, u8> {
        self.inner.read().file_store.keys()
    }

    // Open opens and initializes the engine.
    pub fn open(&mut self) -> Result<()> {
        // fs::create_dir_all(self.path.as_path())?;
        // let permissions = fs::Permissions::from_mode(0o777); // 'o' signifies octal
        // fs::set_permissions(self.path.as_path(), permissions)?;
        // // ensure the directory creation is actually fsync'd so that when we create files there
        // // we don't lose them (see: https://www.usenix.org/system/files/conference/osdi14/osdi14-paper-pillai.pdf)
        // std::fs::File::open(self.path.as_path())
        //     .expect("should be able to open just-created wal directory")
        //     .sync_all()
        //     .expect("fsync failure");

        self.cleanup()?;

        let fields = Arc::new(
            MeasurementFieldSet::new(self.path.join("fields.idx"))
                .context(MeasurementFieldsSnafu)?,
        );

        let inner = self.inner.write();
        self.fieldset = Arc::clone(&fields);
        self.index.set_field_set(fields);

        // Note: WAL has opened when create wal.

        inner.file_store.open().context(FileStoreSnafu)?;

        if self.wal_enabled && self.vlog_enabled {
            Self::reload_vlog_cache(&inner.cache, inner.wal.path())?;
        } else if self.wal_enabled {
            Self::reload_cache(&inner.cache, inner.wal.path())?;
        }

        if self.vlog_enabled {
            let vlog_inner = inner.vlog_inner.as_ref().unwrap().read();
            Self::reload_index_cache(
                &vlog_inner.vlog_index_cache,
                vlog_inner.vlog_index_wal.path(),
            )?;
            vlog_inner
                .vlog_file_store
                .open()
                .context(VLogFileStoreSnafu)?;
        }

        inner.compactor.open();
        drop(inner);

        if self.enable_compactions_on_open {
            self.set_compactions_enabled(true);
        }

        Ok(())
    }

    // SetEnabled sets whether the engine is enabled.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enable_compactions_on_open = enabled;
        self.set_compactions_enabled(enabled)
    }

    // SetCompactionsEnabled enables compactions on the engine.  When disabled
    // all running compactions are aborted and new compactions stop running.
    pub fn set_compactions_enabled(&self, enabled: bool) {
        if enabled {
            self.enable_snapshot_compactions();
            self.enable_level_compactions(false);
            if self.vlog_enabled {
                self.enable_vlog_compactions(false);
            }
        } else {
            self.disable_snapshot_compactions();
            self.disable_level_compactions(false);
            if self.vlog_enabled {
                self.disable_vlog_compactions(false);
            }
        }
    }

    // enable_level_compactions will request that level compactions start back up again
    //
    // 'wait' signifies that a corresponding call to disable_level_compactions(true) was made at some
    // point, and the associated task that required disabled compactions is now complete
    fn enable_level_compactions(&self, wait: bool) {
        // If we don't need to wait, see if we're already enabled
        if !wait {
            let inner = self.inner.read();
            if inner.done.is_some() {
                // e.done != nil，表示还有compaction goruntine正在进行
                return;
            }
        }

        let mut inner = self.inner.write();
        if wait {
            inner.level_workers -= 1;
        }
        if inner.level_workers != 0 || inner.done.is_some() {
            // e.done != nil，表示还有compaction goruntine正在进行
            // still waiting on more workers or already enabled
            return;
        }

        // last one to enable, start things back up
        inner.compactor.enable_compactions();
        inner.done = Some(CancellationToken::new());
        let wg = WaitGroup::new();
        wg.add(1);
        inner.wg = wg;
        let wg = inner.wg.clone();
        drop(inner);

        let stats = Arc::clone(&self.stats);
        let inner = Arc::clone(&self.inner);
        let wal_enabled = self.wal_enabled;
        let compaction_plan = Arc::clone(&self.compaction_plan);
        let compaction_limiter = self.compaction_limiter.clone();
        let scheduler = match &self.compaction_limiter {
            Some(limiter) => Scheduler::new(Arc::clone(&self.stats), limiter.capacity()),
            None => Scheduler::new(Arc::clone(&self.stats), 0),
        };
        spawn_blocking_compact(move || {
            Self::compact(
                compaction_plan,
                compaction_limiter,
                scheduler,
                wal_enabled,
                inner,
                stats,
                wg.clone(),
            );
            wg.done();
        });
    }

    // disable_level_compactions will stop level compactions before returning.
    //
    // If 'wait' is set to true, then a corresponding call to enable_level_compactions(true) will be
    // required before level compactions will start back up again.
    fn disable_level_compactions(&self, wait: bool) {
        let mut inner = self.inner.write();

        let old = inner.level_workers;
        if wait {
            inner.level_workers += 1;
        }

        // Hold onto the current done channel so we can wait on it if necessary
        let wait = inner.done.clone();
        let wg = inner.wg.clone();

        if old == 0 && inner.done.is_some() {
            // It's possible we have closed the done channel and released the lock and another
            // goroutine has attempted to disable compactions.  We're current in the process of
            // disabling them so check for this and wait until the original completes.
            let done = inner.done.as_ref().unwrap();
            // select! {
            //     recv(done.receiver()) -> _ => return,
            //    default => {},
            // }
            if done.is_cancelled() {
                return;
            }

            // Prevent new compactions from starting
            inner.compactor.disable_compactions();

            // Stop all background compaction tasks
            done.cancel();
            drop(inner);
            wg.wait(); // all compaction tasks have done
            // Signal that all tasks have exited
            let mut inner = self.inner.write();
            inner.done = None; // note that all compaction tasks have done
            return;
        }
        drop(inner);
        // Compaction were already disabled.
        if wait.is_none() {
            return;
        }
        // We were not the first caller to disable compactions and they were in the process
        // of being disabled.  Wait for them to complete before returning.
        // let _ = wait.as_ref().unwrap().recv();
        loop {
            if wait.as_ref().unwrap().is_cancelled() {
                break;
            }
        }
        wg.wait();
    }

    fn enable_snapshot_compactions(&self) {
        // Check if already enabled under read lock
        {
            let inner = self.inner.read();
            if inner.snap_done.is_some() {
                return;
            }
        }

        // Check again under write lock
        let mut inner = self.inner.write();
        if inner.snap_done.is_some() {
            return;
        }

        inner.compactor.enable_snapshots();
        inner.snap_done = Some(CancellationToken::new());
        let wg = WaitGroup::new();
        wg.add(1);
        inner.snap_wg = wg;
        let wg = inner.snap_wg.clone();
        drop(inner);

        let stats = Arc::clone(&self.stats);
        let inner = Arc::clone(&self.inner);
        let wal_enabled = self.wal_enabled;
        spawn_compact(async move {
            Self::compact_cache(wal_enabled, inner, stats, wg.clone()).await;
            wg.done();
        });
    }

    fn disable_snapshot_compactions(&self) {
        let inner = self.inner.write();
        if inner.snap_done.is_none() {
            return;
        }

        // We may be in the process of stopping snapshots.  See if the channel
        // was closed.
        let snap_done = inner.snap_done.as_ref().unwrap();
        // select! {
        //     recv(snap_done.receiver()) -> _ => return,
        //     default => {},
        // }
        if snap_done.is_cancelled() {
            return;
        }

        // first one here, disable and wait for completion
        snap_done.cancel();
        inner.compactor.disable_snapshots();
        let wg = inner.snap_wg.clone();
        drop(inner);

        // Wait for the snapshot goroutine to exit.
        wg.wait();

        // Signal that the tasks are exit and everything is stopped by setting snap_done to None.
        let mut inner = self.inner.write();
        inner.snap_done = None;
        drop(inner);

        // If the cache is empty, free up its resources as well.
        let inner = self.inner.read();
        if inner.cache.size() == 0 {
            inner.cache.free();
        }
    }

    // enable_vlog_compactions will request that vlog compactions start back up again
    //
    // 'wait' signifies that a corresponding call to disable_vlog_compactions(true) was made at some
    // point, and the associated task that required disabled compactions is now complete
    fn enable_vlog_compactions(&self, wait: bool) {
        // If we don't need to wait, see if we're already enabled
        if !wait {
            let inner = self.inner.read();
            if inner.vlog_done.is_some() {
                // e.done != nil，表示还有compaction goruntine正在进行
                return;
            }
        }

        let mut inner = self.inner.write();
        if wait {
            inner.vlog_workers -= 1;
        }
        if inner.vlog_workers != 0 || inner.vlog_done.is_some() {
            // e.done != nil，表示还有compaction goruntine正在进行
            // still waiting on more workers or already enabled
            return;
        }

        // last one to enable, start things back up
        inner
            .vlog_compactor
            .as_ref()
            .unwrap()
            .enable_vlog_compactions();
        inner.vlog_done = Some(CancellationToken::new());
        let wg = WaitGroup::new();
        wg.add(1);
        inner.vlog_wg = wg;
        let wg = inner.vlog_wg.clone();
        drop(inner);

        let stats = Arc::clone(&self.stats);
        let inner = Arc::clone(&self.inner);
        let compaction_plan = self.vlog_compaction_plan.as_ref().unwrap().clone();
        let compaction_limiter = self.vlog_compaction_limiter.clone();
        let scheduler = match &self.vlog_compaction_limiter {
            Some(limiter) => VLogScheduler::new(Arc::clone(&self.stats), limiter.capacity()),
            None => VLogScheduler::new(Arc::clone(&self.stats), 0),
        };
        spawn_blocking_compact(move || {
            Self::compact_vlog(
                compaction_plan,
                compaction_limiter,
                scheduler,
                inner,
                stats,
                wg.clone(),
            );
            wg.done();
        });
    }

    // disable_vlog_compactions will stop vlog compactions before returning.
    //
    // If 'wait' is set to true, then a corresponding call to enable_vlog_compactions(true) will be
    // required before vlog compactions will start back up again.
    fn disable_vlog_compactions(&self, wait: bool) {
        let mut inner = self.inner.write();
        let old = inner.vlog_workers;
        if wait {
            inner.vlog_workers += 1;
        }

        // Hold onto the current done channel so we can wait on it if necessary
        let vlog_wait = inner.vlog_done.clone();
        let vlog_wg = inner.vlog_wg.clone();

        if old == 0 && inner.vlog_done.is_some() {
            // It's possible we have closed the done channel and released the lock and another
            // goroutine has attempted to disable compactions.  We're current in the process of
            // disabling them so check for this and wait until the original completes.
            let vlog_done = inner.vlog_done.as_ref().unwrap();
            // select! {
            //     recv(done.receiver()) -> _ => return,
            //    default => {},
            // }
            if vlog_done.is_cancelled() {
                return;
            }

            // Prevent new compactions from starting
            inner
                .vlog_compactor
                .as_ref()
                .unwrap()
                .disable_vlog_compactions();

            // Stop all background compaction tasks
            vlog_done.cancel();
            drop(inner);

            vlog_wg.wait(); // all compaction tasks have done
            // Signal that all tasks have exited
            let mut inner = self.inner.write();
            inner.vlog_done = None; // note that all compaction tasks have done

            return;
        }
        drop(inner);
        // Compaction were already disabled.
        if vlog_wait.is_none() {
            return;
        }
        // We were not the first caller to disable compactions and they were in the process
        // of being disabled.  Wait for them to complete before returning.
        // let _ = wait.as_ref().unwrap().recv();
        loop {
            if vlog_wait.as_ref().unwrap().is_cancelled() {
                break;
            }
        }
        vlog_wg.wait();
    }

    // schedule_full_compaction will force the engine to fully compact all data stored.
    // This will cancel and running compactions and snapshot any data in the cache to
    // TSM files.  This is an expensive operation.
    pub fn schedule_full_compaction(&self) -> Result<()> {
        // Snapshot any data in the cache
        Self::write_snapshot(self.wal_enabled, Arc::clone(&self.inner))?;

        // Cancel running compactions
        self.set_compactions_enabled(false);

        // Ensure compactions are restarted

        // Force the planner to only create a full plan.
        self.compaction_plan.force_full();

        self.set_compactions_enabled(true);

        Ok(())
    }

    // Returns true if the Cache is over its flush threshold
    // or if the passed in lastWriteTime is older than the write cold threshold.
    pub fn should_compact_cache(&self, t: Time) -> bool {
        let inner = self.inner.read();
        let sz = inner.cache.size();
        if sz == 0 {
            return false;
        }

        if sz > inner.cache_flush_memory_size_threshold {
            // println!(
            //     "shuuld_compact_cache, cache_size: {}, threshold: {}, size-threshold={} MB",
            //     sz,
            //     inner.cache_flush_memory_size_threshold,
            //     (sz - inner.cache_flush_memory_size_threshold) / 1024 / 1024
            // );
            return true;
        }

        let last_write_time = inner.cache.last_write_time();
        if t < last_write_time {
            // Only checked sub can be executed
            return false;
        }

        t - last_write_time > inner.cache_flush_write_cold_duration
    }

    pub fn should_compact_cache2(
        t: Time,
        cache: &Arc<Cache>,
        cache_flush_memory_size_threshold: u64,
        cache_flush_write_cold_duration: Duration,
    ) -> bool {
        // println!(
        //     "shuuld_compact_cache...3, time_now: {:?}",
        //     chrono::Local::now().to_string()
        // );
        let cache_size = cache.size();
        let last_write_time = cache.last_write_time();
        if cache_size == 0 {
            return false;
        }

        if cache_size > cache_flush_memory_size_threshold {
            // println!(
            //     "\t yes, need snapshot, cache_size: {}, threshold: {}, size-threshold={} MB",
            //     cache_size,
            //     cache_flush_memory_size_threshold,
            //     (cache_size - cache_flush_memory_size_threshold) / 1024 / 1024
            // );
            return true;
        }

        if t < last_write_time {
            // Only checked sub can be executed
            return false;
        }

        t - last_write_time > cache_flush_write_cold_duration
    }

    // path returns the path the engine was opened with.
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn measurement_exists(&self, name: &[u8]) -> Result<bool> {
        self.index.measurement_exists(name).context(IndexSnafu)
    }

    // measurement_field_set returns the measurement field set.
    pub fn measurement_field_set(&self) -> Arc<MeasurementFieldSet> {
        Arc::clone(&self.fieldset)
    }

    /// Returns the measurement fields for a measurement.
    pub fn measurement_field_keys(&self, measurement: &[u8]) -> Vec<String> {
        if let Some(mf) = self.fieldset.fields(measurement) {
            return mf.field_keys();
        }
        vec![]
    }

    /// Returns the measurement field keys for a measurement.
    pub fn measurement_fields(&self, measurement: &[u8]) -> Arc<MeasurementFields> {
        self.fieldset.create_fields_if_not_exists(measurement)
    }

    /// Returns a list of measurement names in the engine.
    pub fn measurement_names(&self) -> Result<Vec<Vec<u8>>> {
        let mut names = vec![];
        self.for_each_measurement_name(|name| names.push(name.to_vec()))?;
        Ok(names)
    }

    /// Returns the tag values for the requested keys of a measurement, one inner
    /// vec per key (aligned to `keys` after sorting when `keys_sorted` is false).
    pub fn measurement_tag_key_values(
        &self,
        name: &[u8],
        keys: &mut [String],
        keys_sorted: bool,
    ) -> Result<Vec<Vec<String>>> {
        let index_set =
            index::IndexSet::new(Arc::clone(&self.index), Arc::clone(&self.sfile), None);
        index_set
            .measurement_tag_key_values(name, keys, keys_sorted)
            .context(IndexSetSnafu)
    }

    /// Returns all series keys (line-protocol encoded) for a measurement.
    pub fn measurement_series_keys(&self, name: &[u8]) -> Result<Vec<Vec<u8>>> {
        let index_set =
            index::IndexSet::new(Arc::clone(&self.index), Arc::clone(&self.sfile), None);
        index_set
            .measurement_series_keys(name)
            .context(IndexSetSnafu)
    }

    /// Returns the measurement names that match `expr`.
    pub fn measurement_names_by_expr(
        &self,
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let index_set =
            index::IndexSet::new(Arc::clone(&self.index), Arc::clone(&self.sfile), None);
        index_set
            .measurement_names_by_expr(expr)
            .context(IndexSetSnafu)
    }

    /// Returns the series keys for a measurement filtered by `expr`.
    pub fn series_keys_by_expr(
        &self,
        name: &[u8],
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let index_set =
            index::IndexSet::new(Arc::clone(&self.index), Arc::clone(&self.sfile), None);
        index_set
            .series_keys_by_expr(name, expr)
            .context(IndexSetSnafu)
    }

    pub fn has_tag_key(&self, name: &[u8], key: &[u8]) -> Result<bool> {
        self.index.has_tag_key(name, key).context(IndexSnafu)
    }

    /// Returns the set of tag keys for a measurement.
    pub fn measurement_tag_keys(&self, name: &[u8]) -> Result<HashSet<String>> {
        self.index.measurement_tag_keys(name).context(IndexSnafu)
    }

    pub fn tag_key_cardinality(&self, name: &[u8], key: &[u8]) -> i64 {
        self.index.tag_key_cardinality(name, key)
    }

    // series_n returns the unique number of series in the index.
    pub fn series_n(&self) -> i64 {
        self.index.series_n()
    }

    // measurements_sketches returns sketches that describe the cardinality of the
    // measurements in this shard and measurements that were in this shard, but have
    // been tombstoned.
    pub fn measurements_sketches(&self) -> Result<(HLL, HLL)> {
        self.index.measurements_sketches().context(IndexSnafu)
    }

    // series_sketches returns sketches that describe the cardinality of the
    // series in this shard and series that were in this shard, but have
    // been tombstoned.
    pub fn series_sketches(&self) -> Result<(HLL, HLL)> {
        self.index.series_sketches().context(IndexSnafu)
    }

    /// Returns the time when this shard was last modified.
    pub fn last_modified(&self) -> time::Time {
        let inner = self.inner.read();
        inner.last_modified(self.wal_enabled)
    }

    // Statistics returns statistics for periodic monitoring.
    pub fn statistics(&self, tags: HashMap<String, String>) -> Vec<Statistic> {
        let inner = self.inner.read();

        let mut statistics = vec![];
        statistics.push(Statistic {
            name: "tsm1_engine".to_string(),
            tags: tags.clone(),
            values: HashMap::from([
                (
                    STAT_CACHE_COMPACTIONS.to_string(),
                    self.stats.cache_compactions.load(Ordering::SeqCst),
                ),
                (
                    STAT_CACHE_COMPACTIONS_ACTIVE.to_string(),
                    self.stats.cache_compactions_active.load(Ordering::SeqCst),
                ),
                (
                    STAT_CACHE_COMPACTION_ERROR.to_string(),
                    self.stats.cache_compaction_errors.load(Ordering::SeqCst),
                ),
                (
                    STAT_CACHE_COMPACTION_DURATION.to_string(),
                    self.stats.cache_compaction_duration.load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL1_COMPACTIONS.to_string(),
                    self.stats.tsm_compactions[0].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL1_COMPACTIONS_ACTIVE.to_string(),
                    self.stats.tsm_compactions_active[0].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL1_COMPACTION_ERROR.to_string(),
                    self.stats.tsm_compaction_errors[0].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL1_COMPACTION_DURATION.to_string(),
                    self.stats.tsm_compaction_duration[0].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL1_COMPACTION_QUEUE.to_string(),
                    self.stats.tsm_compactions_queue[0].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL2_COMPACTIONS.to_string(),
                    self.stats.tsm_compactions[1].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL2_COMPACTIONS_ACTIVE.to_string(),
                    self.stats.tsm_compactions_active[1].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL2_COMPACTION_ERROR.to_string(),
                    self.stats.tsm_compaction_errors[1].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL2_COMPACTION_DURATION.to_string(),
                    self.stats.tsm_compaction_duration[1].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL2_COMPACTION_QUEUE.to_string(),
                    self.stats.tsm_compactions_queue[1].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL3_COMPACTIONS.to_string(),
                    self.stats.tsm_compactions[2].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL3_COMPACTIONS_ACTIVE.to_string(),
                    self.stats.tsm_compactions_active[2].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL3_COMPACTION_ERROR.to_string(),
                    self.stats.tsm_compaction_errors[2].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL3_COMPACTION_DURATION.to_string(),
                    self.stats.tsm_compaction_duration[2].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_LEVEL3_COMPACTION_QUEUE.to_string(),
                    self.stats.tsm_compactions_queue[2].load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_OPTIMIZE_COMPACTIONS.to_string(),
                    self.stats.tsm_optimize_compactions.load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_OPTIMIZE_COMPACTIONS_ACTIVE.to_string(),
                    self.stats
                        .tsm_optimize_compactions_active
                        .load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_OPTIMIZE_COMPACTION_DURATION.to_string(),
                    self.stats
                        .tsm_optimize_compaction_duration
                        .load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_OPTIMIZE_COMPACTION_ERROR.to_string(),
                    self.stats
                        .tsm_optimize_compaction_errors
                        .load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_OPTIMIZE_COMPACTION_QUEUE.to_string(),
                    self.stats
                        .tsm_optimize_compactions_queue
                        .load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_FULL_COMPACTIONS.to_string(),
                    self.stats.tsm_full_compactions.load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_FULL_COMPACTIONS_ACTIVE.to_string(),
                    self.stats
                        .tsm_full_compactions_active
                        .load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_FULL_COMPACTION_ERROR.to_string(),
                    self.stats.tsm_full_compaction_errors.load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_FULL_COMPACTION_DURATION.to_string(),
                    self.stats
                        .tsm_full_compaction_duration
                        .load(Ordering::SeqCst),
                ),
                (
                    STAT_TSM_FULL_COMPACTION_QUEUE.to_string(),
                    self.stats.tsm_full_compactions_queue.load(Ordering::SeqCst),
                ),
            ]),
        });
        // TODO: add vlog_index_cache vlog_index_wal statistic
        statistics.push(inner.cache.statistics(tags.clone()));
        statistics.push(inner.file_store.statistics(tags.clone()));

        if self.wal_enabled {
            statistics.push(inner.wal.statistics(tags.clone()));
        }

        statistics
    }

    // DiskSize returns the total size in bytes of all TSM and WAL segments on disk.
    pub fn disk_size(&self) -> i64 {
        let mut wal_disk_size_bytes = 0;
        let mut index_wal_disk_size_bytes = 0;
        let mut vlog_file_store_disk_size_bytes = 0;
        let inner = self.inner.read();
        if self.wal_enabled {
            wal_disk_size_bytes = inner.wal.disk_size_bytes()
        }
        if self.vlog_enabled {
            index_wal_disk_size_bytes = inner
                .vlog_inner
                .as_ref()
                .unwrap()
                .read()
                .vlog_index_wal
                .disk_size_bytes();
            vlog_file_store_disk_size_bytes = inner.file_store.disk_size_bytes();
        }
        inner.file_store.disk_size_bytes()
            + wal_disk_size_bytes
            + index_wal_disk_size_bytes
            + vlog_file_store_disk_size_bytes
    }

    // Close closes the engine. Subsequent calls to Close are a nop.
    pub fn close(&self) -> Result<()> {
        self.set_compactions_enabled(false);
        // Lock now and close everything else down.
        let mut inner = self.inner.write();
        inner.done = None;
        inner.compactor.close();
        if let Some(ref vlog_compactor) = inner.vlog_compactor {
            vlog_compactor.close();
        }
        inner.file_store.close().context(FileStoreSnafu)?;
        if self.wal_enabled {
            inner.wal.close();
        }

        if self.vlog_enabled {
            let vlog_inner = inner.vlog_inner.as_ref().unwrap().write();
            vlog_inner.vlog_index_wal.close();
            vlog_inner
                .vlog_file_store
                .close()
                .context(VLogFileStoreSnafu)?;
        }

        Ok(())
    }

    // TODO: implement me ? 是否需要 load form vlog file store ?
    // load_metadata_index loads the shard metadata into memory.
    //
    // Note, it not safe to call load_metadata_index concurrently. load_metadata_index
    // should only be called when initialising a new Engine.
    pub fn load_metadata_index(&mut self, shard_id: u64, index: Arc<Index>) -> Result<()> {
        // Save reference to index for iterator creation.
        self.index = index;

        // If we have the cached fields index on disk, we can skip scanning all the TSM files.
        if !self.fieldset.is_empty() {
            return Ok(());
        }

        let mut keys = Vec::with_capacity(10000);
        let mut field_types = Vec::with_capacity(10000);

        let inner = self.inner.read();
        inner.file_store.walk_keys::<_, Error>(&[], |key, typ| {
            let field_type = block_type_to_reefs_ql_type(typ);
            ensure!(
                field_type != UNKNOWN,
                StringErrSnafu {
                    reason: format!("unknown block type: {}", field_type),
                }
            );

            keys.push(key);
            field_types.push(field_type);
            if keys.len() == keys.capacity() {
                // Send batch of keys to the index.
                let mut keys2 = keys.iter().map(|k| k.as_slice()).collect::<Vec<&[u8]>>();
                self.add_to_index_from_key(&mut keys2, &field_types)?;

                // Reset buffers.
                keys.clear();
                field_types.clear();
            }

            Ok(())
        })?;

        if !keys.is_empty() {
            // Add remaining partial batch from FileStore.
            let mut keys2 = keys.iter().map(|k| k.as_slice()).collect::<Vec<&[u8]>>();
            let _ = self.add_to_index_from_key(&mut keys2, &field_types);
            keys.clear();
            field_types.clear();
        }

        // load metadata from the Cache
        inner
            .cache
            .apply_entry_fn::<_, cache::Error>(|key, entry| {
                let field_type = match entry.values.read().reefs_ql_type() {
                    Ok(typ) => typ,
                    Err(e) => return Err(cache::Error::EncodingValues { source: e }),
                };

                keys.push(key);
                field_types.push(field_type);
                if keys.len() == keys.capacity() {
                    // Send batch of keys to the index.
                    let mut keys2 = keys.iter().map(|k| k.as_slice()).collect::<Vec<&[u8]>>();
                    let _ = self.add_to_index_from_key(&mut keys2, &field_types);
                    // Reset buffers.
                    keys.clear();
                    field_types.clear();
                }

                Ok(())
            })
            .context(CacheSnafu)?;

        if !keys.is_empty() {
            // Add remaining partial batch from FileStore.
            let mut keys2 = keys.iter().map(|k| k.as_slice()).collect::<Vec<&[u8]>>();
            let _ = self.add_to_index_from_key(&mut keys2, &field_types);
        }

        // Save the field set index so we don't have to rebuild it next time
        self.fieldset.save().context(MeasurementFieldsSnafu)?;

        // e.traceLogger.Info("Meta data index for shard loaded", zap.Uint64("id", shardID), zap.Duration("duration", time.Since(now)))
        Ok(())
    }

    // IsIdle returns true if the cache is empty, there are no running compactions and the
    // shard is fully compacted.
    pub fn is_idle(&self) -> bool {
        let inner = self.inner.read();
        let cache_empty = inner.cache.size() == 0;

        let mut running_compactions = self.stats.cache_compactions_active.load(Ordering::SeqCst);
        running_compactions += self.stats.tsm_compactions_active[0].load(Ordering::SeqCst);
        running_compactions += self.stats.tsm_compactions_active[1].load(Ordering::SeqCst);
        running_compactions += self.stats.tsm_compactions_active[2].load(Ordering::SeqCst);
        running_compactions += self
            .stats
            .tsm_full_compactions_active
            .load(Ordering::SeqCst);
        running_compactions += self
            .stats
            .tsm_optimize_compactions_active
            .load(Ordering::SeqCst);

        cache_empty && running_compactions == 0 && self.compaction_plan.full_compacted()
    }

    // Free releases any resources held by the engine to free up memory or CPU.
    pub fn free(&self) -> Result<()> {
        let inner = self.inner.read();
        inner.cache.free();
        inner.file_store.free().context(FileStoreSnafu)?;
        if self.vlog_enabled {
            let vlog_inner = inner.vlog_inner.as_ref().unwrap().read();
            vlog_inner
                .vlog_file_store
                .free()
                .context(VLogFileStoreSnafu)?;
        }
        Ok(())
    }

    // add_to_index_from_key will pull the measurement names, series keys, and field
    // names from composite keys, and add them to the database index and measurement
    // fields.
    fn add_to_index_from_key(&self, keys: &mut [&[u8]], field_types: &[DataType]) -> Result<()> {
        let mut field = &[] as &[u8];
        let mut names = vec![];
        let mut tags = vec![];

        for i in 0..keys.len() {
            // Replace tsm key format with index key format.
            (keys[i], field) = series_and_file_form_composite_key(keys[i]);
            let name = models::points::parse_name(keys[i]);
            let mf = self.fieldset.create_fields_if_not_exists(&name);
            mf.create_field_if_not_exists(field, field_types[i])
                .context(MeasurementFieldsSnafu)?;

            names.push(name);
            tags.push(models::points::parse_tags(keys[i], None));
        }

        self.index
            .create_series_list_if_not_exists(keys, names, tags)
            .context(IndexSnafu)
    }

    // TODO: validateSeriesAndFields and createFieldsAndMeasurements first:
    // 1. validateSeriesAndFields: checks which series and fields are new and whose metadata should
    //    be saved and indexed.
    // 2. createFieldsAndMeasurements: add any new fields and keep track of what needs to be saved

    /// Writes metadata and point data into the engine.
    /// It returns an error if new points are added to an existing key.
    pub fn write_points(&self, points: &[models::Point]) -> Result<()> {
        let write_total_start = slow_trace::now();
        let mut values = HashMap::<String, Vec<Value>>::new();

        let mut key_buf = vec![];
        for p in points {
            key_buf.clear();
            key_buf.extend_from_slice(p.key());
            key_buf.extend_from_slice(KEY_FIELD_SEPARATOR.as_bytes());
            let base_len = key_buf.len();
            let iter = p.field_iter();
            let t = p.time().timestamp_nanos();
            for field in iter {
                // Skip fields name "time", they are illegal
                if field.field_key() == TIME_BYTES.as_bytes() {
                    continue;
                }

                // key_buf: "measurement,tag_sets#!~#field_key"
                key_buf.truncate(base_len);
                key_buf.extend_from_slice(field.field_key());
                let v = match field.field_type() {
                    models::points::INTEGER => {
                        let iv = field.integer_value().context(PointSnafu)?;
                        Value::IntegerValue(IntegerValue::new(t, iv))
                    }
                    models::points::UNSIGNED => {
                        let uv = field.unsigned_value().context(PointSnafu)?;
                        Value::UnsignedValue(UnsignedValue::new(t, uv))
                    }
                    models::points::FLOAT => {
                        let fv = field.float_value().context(PointSnafu)?;
                        Value::FloatValue(FloatValue::new(t, fv))
                    }
                    models::points::BOOL => {
                        let bv = field.bool_value().context(PointSnafu)?;
                        Value::BoolValue(BoolValue::new(t, bv))
                    }
                    models::points::STRING => {
                        let sv = field.string_value().context(PointSnafu)?;
                        Value::StringValue(StringValue::new(t, sv))
                    }
                    _ => {
                        return Err(Error::StringErr {
                            reason: format!(
                                "unknow field type for {}: {}",
                                to_str!(field.field_key()),
                                p
                            ),
                        });
                    }
                };
                let k = to_string!(&key_buf);
                match values.get_mut(&k) {
                    Some(vals) => {
                        vals.push(v);
                    }
                    None => {
                        values.insert(k, vec![v]);
                    }
                }
            }
        }

        // Hold the engine read guard across the cache-first/WAL-second write lifecycle.
        // Snapshot and close paths take inner.write() before rotating the cache or closing
        // resources, so they wait for this middle state to finish. Concurrent writers may
        // still proceed. If WAL fails after the cache write succeeds, the batch remains
        // cache-visible; callers may retry and later query/snapshot/compaction deduplicates.
        let engine_lock_start = slow_trace::now();
        let inner = self.inner.read();
        slow_trace::log_lock_wait("engine.read", engine_lock_start, "stage=write_total");

        let cache_write_start = slow_trace::now();
        inner
            .cache
            .write_multi(values.clone())
            .context(CacheSnafu)?;
        slow_trace::log_background_stage("write_cache_write", cache_write_start, "");

        if self.wal_enabled {
            #[cfg(test)]
            if FAIL_ENGINE_WRITE_WAL_AFTER_CACHE.swap(false, Ordering::SeqCst) {
                return Err(Error::WAL {
                    source: crate::engine::tsm1::wal::Error::BufferedWriteFailed {
                        reason: "injected engine WAL failure after cache write".to_string(),
                    },
                });
            }

            let wal_write_start = slow_trace::now();
            block_on_global(inner.wal.write_multi(values)).context(WALSnafu)?;
            slow_trace::log_background_stage("write_wal_write", wal_write_start, "");
        }

        slow_trace::log_background_stage("write_total", write_total_start, "component=engine");
        Ok(())
    }

    /// Removes the values between min and max (inclusive) from all series
    /// Note, if this method fails, itr will be closed.
    pub fn delete_series_range(
        &self,
        // mut itr: FilterUndeletedSeriesIterAdapter,
        itr: Box<dyn SeriesIterator>,
        min: i64,
        max: i64,
    ) -> Result<()> {
        self.delete_series_range_with_predicate(
            itr,
            Some(|name: &[u8], tags: &models::Tags| (min, max, true)),
        )
    }

    fn delete_series_range_cleanup(
        disable_once: bool,
        sfile: Option<&Arc<SeriesFile>>,
        engine: Option<&Self>,
        index: &Arc<Index>,
        fs: Option<&FileSet>,
        itr: &Box<dyn SeriesIterator>,
    ) {
        if disable_once {
            if let Some(sfile) = sfile {
                sfile.enable_compactions();
            }

            if let Some(engine) = engine {
                engine.enable_level_compactions(true);
            }
        }

        if let Some(fs) = fs {
            fs.release();
        }

        index.enable_compactions();

        itr.close();
    }

    /// Removes the values between min and max (inclusive) from all series for which predicate()
    /// returns true. If predicate() is None, then all values in range are removed.
    pub fn delete_series_range_with_predicate<F>(
        &self,
        // mut itr: FilterUndeletedSeriesIterAdapter,
        mut itr: Box<dyn SeriesIterator>,
        predicate: Option<F>,
    ) -> Result<()>
    where
        F: Fn(&[u8], &models::Tags) -> (i64, i64, bool),
    {
        let mut disable_once = false;

        // Ensure that the index does not compact away the measurement or series we're
        // going to delete before we're done with them.
        self.index.disable_compactions();
        self.index.wait();
        let fs = match self.index.retain_file_set().context(IndexSnafu) {
            Ok(fs) => fs,
            Err(e) => {
                Self::delete_series_range_cleanup(false, None, None, &self.index, None, &itr);
                return Err(e);
            }
        };

        let mut sz = 0;
        let (mut min, mut max) = (i64::MIN, i64::MAX);
        // Indicator that the min/max time for the current batch has changed and
        // we need to flush the current batch before appending to it.
        let mut flush_batch = false;

        // These are reversed from min/max to ensure they are different the first time through.
        let (mut new_min, mut new_max) = (i64::MAX, i64::MIN);

        // There is no predicate, so setup newMin/newMax to delete the full time range.
        if predicate.is_none() {
            new_min = min;
            new_max = max;
        }
        let mut batch = vec![];
        for elem in itr.by_ref() {
            let (elem_name, elem_tags) = (elem.name(), elem.tags());

            // See if the series should be deleted and if so, what range of time.
            if let Some(ref predicate) = predicate {
                let mut should_delete = false;
                (new_min, new_max, should_delete) = predicate(elem_name, elem_tags);
                if !should_delete {
                    continue;
                }

                // If the min/max happens to change for the batch, we need to flush
                // the current batch and start a new one.
                flush_batch = (min != new_min || max != new_max) && !batch.is_empty();
            }
            if !disable_once {
                // Disable and abort running compactions so that tombstones added existing tsm
                // files don't get removed.  This would cause deleted measurements/series to
                // re-appear once the compaction completed.  We only disable the level compactions
                // so that snapshotting does not stop while writing out tombstones.  If it is stopped,
                // and writing tombstones takes a long time, writes can get rejected due to the cache
                // filling up.
                self.disable_level_compactions(true);
                self.sfile.disable_compactions();
                self.sfile.wait();
                disable_once = true;
            }
            if sz >= DELETE_FLUSH_THRESHOLD || flush_batch {
                // Delete all matching batch.
                if let Err(e) = self.delete_series_range2(batch.clone(), min, max) {
                    // FIXME: in delete_measurement method, if delete_series failed, itr should be closed.
                    Self::delete_series_range_cleanup(
                        disable_once,
                        Some(&self.sfile),
                        Some(self),
                        &self.index,
                        Some(&fs),
                        &itr,
                    );

                    return Err(e);
                }

                // if self.vlog_enabled {
                //     if let Err(e) = self.delete_series_range_from_vlog(batch.clone(), min, max) {
                //         // FIXME: in delete_measurement method, if delete_series failed, itr should be closed.
                //         Self::delete_series_range_cleanup(Some(&self.sfile), Some(self), &self.index, Some(&fs), &itr);
                //         return Err(e);
                //     }
                // }

                batch.clear();
                sz = 0;
                flush_batch = false;
            }
            // Use the new min/max time for the next iteration
            min = new_min;
            max = new_max;

            let key = models::points::make_key(elem_name, elem_tags);
            sz += key.len();
            batch.push(key);
        }

        if !batch.is_empty() {
            // Delete all matching batch.
            if let Err(e) = self.delete_series_range2(batch.clone(), min, max) {
                Self::delete_series_range_cleanup(
                    disable_once,
                    Some(&self.sfile),
                    Some(self),
                    &self.index,
                    Some(&fs),
                    &itr,
                );

                return Err(e);
            }
            if self.vlog_enabled {
                if let Err(e) = self.delete_series_range_from_vlog(batch, min, max) {
                    Self::delete_series_range_cleanup(
                        disable_once,
                        Some(&self.sfile),
                        Some(self),
                        &self.index,
                        Some(&fs),
                        &itr,
                    );

                    return Err(e);
                }
            }
        }

        Self::delete_series_range_cleanup(
            disable_once,
            Some(&self.sfile),
            Some(self),
            &self.index,
            Some(&fs),
            &itr,
        );

        Ok(())
    }

    // Removes the values between min and max (inclusive) from all series.  This
    // does not update the index or disable compactions.  This should mainly be called by DeleteSeriesRange
    // and not directly.
    fn delete_series_range2(
        &self,
        mut series_keys: Vec<Vec<u8>>,
        mut min: i64,
        mut max: i64,
        // cache: &Arc<Cache>,
        // wal: &Arc<WAL>,
        // file_store: &Arc<FileStore>,
    ) -> Result<()> {
        if series_keys.is_empty() {
            return Ok(());
        }

        // Min and max time in the engine are slightly different from the query language values.
        if min == QL_MIN_TIME {
            min = i64::MIN;
        }
        if max == ql::ats::QL_MAX_TIME {
            max = i64::MAX;
        }

        let overlaps_time_range_min_max = Arc::new(Mutex::new(false));
        let overlaps_time_range_min_max2 = Arc::clone(&overlaps_time_range_min_max);
        let (cache, wal, file_store) = {
            let inner = self.inner.read();
            (
                Arc::clone(&inner.cache),
                Arc::clone(&inner.wal),
                Arc::clone(&inner.file_store),
            )
        };

        let _ = file_store.apply(move |r| {
            if r.overlaps_time_range(min, max) {
                *overlaps_time_range_min_max2.lock() = true;
            }
            Ok(())
        });

        let mut overlaps_time_range_min_max = *overlaps_time_range_min_max.lock();
        if !overlaps_time_range_min_max && cache.count() > 0 {
            overlaps_time_range_min_max = true;
        }

        if !overlaps_time_range_min_max {
            return Ok(());
        }

        // Ensure keys are sorted since lower layers require them to be.
        if !bytesutil::is_sorted(&series_keys) {
            bytesutil::sort(&mut series_keys);
        }

        let series_keys = Arc::new(RwLock::new(series_keys));
        let series_keys2 = Arc::clone(&series_keys);
        // Run the delete on each TSM file in parallel
        file_store
            .apply(move |r| {
                let series_keys = series_keys2.read();

                // See if this TSM file contains the keys and time range
                let (min_key, max_key) = (&series_keys[0], &series_keys[series_keys.len() - 1]);
                let (tsm_min, tsm_max) = r.key_range();

                let (tsm_min, _) = series_and_file_form_composite_key(&tsm_min);
                let (tsm_max, _) = series_and_file_form_composite_key(&tsm_max);

                let overlaps = tsm_min <= max_key.as_slice() && tsm_max >= min_key.as_slice();
                if !overlaps || !r.overlaps_time_range(min, max) {
                    return Ok(());
                }

                // Delete each key we find in the file.  We seek to the min key and walk from there.
                let batch = TSMReader::batch_delete(Arc::clone(&r));
                let n = r.key_count();
                let mut j = 0;
                for i in r.seek(min_key)..n {
                    let (index_key, _) = r.key_at(i);
                    let (series_key, _) = series_and_file_form_composite_key(&index_key);

                    while j < series_keys.len() && series_keys[j].as_slice() < series_key {
                        j += 1;
                    }

                    if j >= series_keys.len() {
                        break;
                    }

                    if series_keys[j] == series_key {
                        if let Err(e) = batch.delete_range(&[&index_key], min, max) {
                            let _ = batch.roll_back();
                            return Err(file_store::Error::Reader { source: e });
                        }
                    }
                }

                if let Err(e) = batch.commit() {
                    return Err(file_store::Error::Reader { source: e });
                };

                Ok(())
            })
            .context(FileStoreSnafu)?;

        // find the keys in the cache and remove them
        let mut delete_keys = vec![];
        let series_keys2 = Arc::clone(&series_keys);
        // ApplySerialEntryFn cannot return an error in this invocation.
        cache.apply_entry_fn(|k, _| {
            let series_keys = series_keys2.read();

            let (series_key, _) = series_and_file_form_composite_key(&k);

            // Cache does not walk keys in sorted order, so search the sorted
            // series we need to delete to see if any of the cache keys match.

            let i = bytesutil::search_bytes(&series_keys, series_key);
            if i < series_keys.len() && series_key == series_keys[i].as_slice() {
                // k is the measurement + tags + sep + field
                delete_keys.push(k);
            }

            Ok::<_, Error>(())
        })?;

        // Sort the series keys because ApplyEntryFn iterates over the keys randomly.
        bytesutil::sort(&mut delete_keys);

        let delete_keys2 = delete_keys
            .iter()
            .map(|k| k.as_slice())
            .collect::<Vec<&[u8]>>();
        cache.delete_range(&delete_keys2, min, max);

        // delete from the WAL
        if self.wal_enabled {
            // block on the delete_range so that we don't hold the lock across await points
            let wal = Arc::clone(&wal);
            block_on_global(wal.delete_range(delete_keys.clone(), min, max)).context(WALSnafu)?;
        }

        // The series are deleted on disk, but the index may still say they exist.
        // Depending on the the min,max time passed in, the series may or not actually
        // exists now.  To reconcile the index, we walk the series keys that still exists
        // on disk and cross out any keys that match the passed in series.  Any series
        // left in the slice at the end do not exist and can be deleted from the index.
        // Note: this is inherently racy if writes are occurring to the same measurement/series are
        // being removed.  A write could occur and exist in the cache at this point, but we
        // would delete it from the index.
        let min_key = Arc::new(series_keys.read()[0].clone());

        let series_keys2 = Arc::clone(&series_keys);
        // Apply runs this func concurrently.  The seriesKeys slice is mutated concurrently
        // by different goroutines setting positions to nil.
        file_store
            .apply(move |r| {
                let mut series_keys = series_keys2.write();

                let n = r.key_count();
                let mut j = 0;

                // Start from the min deleted key that exists in this file.
                for i in r.seek(&min_key)..n {
                    if j >= series_keys.len() {
                        return Ok(());
                    }

                    let (index_key, _) = r.key_at(i);
                    let (series_key, _) = series_and_file_form_composite_key(&index_key);

                    // Skip over any deleted keys that are less than our tsm key
                    let series_keys_slice = series_keys
                        .iter()
                        .map(|k| k.as_slice())
                        .collect::<Vec<&[u8]>>();
                    let mut cmp = series_keys_slice[j].cmp(series_key);
                    while j < series_keys_slice.len() && cmp == std::cmp::Ordering::Less {
                        j += 1;
                        if j >= series_keys_slice.len() {
                            return Ok(());
                        }
                        cmp = series_keys_slice[j].cmp(series_key);
                    }

                    // We've found a matching key, cross it out so we do not remove it from the index.
                    if j < series_keys.len() && cmp == std::cmp::Ordering::Equal {
                        series_keys[j] = EMPTY_BYTES.as_bytes().to_vec();
                        j += 1;
                    }
                }
                Ok(())
            })
            .context(FileStoreSnafu)?;

        // let series_keys = Arc::into_inner(series_keys).unwrap().into_inner();
        let mut series_keys = series_keys.write();
        // The seriesKeys slice is mutated if they are still found in the cache.
        let cache_keys = cache.keys();
        for i in 0..series_keys.len() {
            let series_key = &series_keys[i];
            // Already crossed out
            if series_key.is_empty() {
                continue;
            }

            let j = bytesutil::search_bytes(&cache_keys, series_key);
            if j < cache_keys.len() {
                let (cache_series_key, _) = series_and_file_form_composite_key(&cache_keys[j]);
                if series_key == cache_series_key {
                    series_keys[i] = EMPTY_BYTES.as_bytes().to_vec();
                }
            }
        }

        // Have we deleted all values for the series? If so, we need to remove
        // the series from the index.
        let mut has_deleted = false;
        for k in series_keys.iter() {
            if !k.is_empty() {
                has_deleted = true;
                break;
            }
        }

        if has_deleted {
            let ids = SeriesIDSet::new(&[]);
            let mut measurements = HashSet::new();

            for k in series_keys.iter() {
                if k.is_empty() {
                    continue; // This key was wiped because it shouldn't be removed from index.
                }

                let (name, tags) = models::points::parse_key_bytes(k.as_slice());
                let sid = self.sfile.series_id(&name, &tags);
                if sid == 0 {
                    continue;
                }

                // See if this series was found in the cache earlier
                let mut i = bytesutil::search_bytes(&delete_keys, k);

                let mut has_cache_values = false;
                // If there are multiple fields, they will have the same prefix.  If any field
                // has values, then we can't delete it from the index.
                while i < delete_keys.len() && delete_keys[i].as_slice().starts_with(k.as_slice()) {
                    if !cache.values(&delete_keys[i]).is_empty() {
                        has_cache_values = true;
                        break;
                    }
                    i += 1;
                }

                if has_cache_values {
                    continue;
                }

                measurements.insert(name);
                // Remove the series from the local index.
                self.index.drop_series(sid, k, false).context(IndexSnafu)?;

                // Add the id to the set of delete ids.
                ids.add(sid);
            }

            let mut fildset_changed = false;
            for k in measurements.iter() {
                if self
                    .index
                    .drop_measurement_if_series_not_exist(k.as_slice())
                    .context(IndexSnafu)?
                {
                    self.cleanup_measurement(k.as_slice(), &cache, &file_store)?;
                    fildset_changed = true;
                }
            }

            if fildset_changed {
                self.fieldset.save().context(MeasurementFieldsSnafu)?;
            }

            struct DeleteSeriesIDSets;
            impl CallbackSeriesIDSet for DeleteSeriesIDSets {
                fn for_each_series_id_set(&self, ids: &SeriesIDSet, id_set: &Arc<SeriesIDSet>) {
                    ids.and_not(id_set);
                }
            }

            let delete_series_id_sets = DeleteSeriesIDSets {};
            // `series_id_sets` is an optional in-memory index structure; in the
            // default engine configuration it is `None`, so there is nothing to
            // reconcile here — skip it rather than unwrapping a `None` (which
            // panicked whenever a delete emptied a whole series). The series-file
            // cleanup below still runs.
            if let Some(series_id_sets) = self.series_id_sets.as_ref() {
                if let Err(e) = series_id_sets.for_each(&ids, &delete_series_id_sets) {
                    return Err(Error::StringErr {
                        reason: e.to_string(),
                    });
                }
            }

            // Remove the remaining ids from the series file as they no longer exist
            // in any shard.
            let mut err = None;
            ids.for_each(|id| {
                if let Err(e) = self.sfile.delete_series_id(id) {
                    err = Some(e);
                }
            });

            if let Some(e) = err {
                return Err(Error::SeriesFile { source: e });
            }
        }

        Ok(())
    }

    fn delete_series_range_from_vlog(
        &self,
        mut series_keys: Vec<Vec<u8>>,
        mut min: i64,
        mut max: i64,
    ) -> Result<()> {
        if series_keys.is_empty() {
            return Ok(());
        }

        // Min and max time in the engine are slightly different from the query language values.
        if min == QL_MIN_TIME {
            min = i64::MIN;
        }
        if max == ql::ats::QL_MAX_TIME {
            max = i64::MAX;
        }

        let overlaps_time_range_min_max = Arc::new(Mutex::new(false));
        let overlaps_time_range_min_max2 = Arc::clone(&overlaps_time_range_min_max);

        let (cache, wal, file_store, vlog_file_store) = {
            let inner = self.inner.read();
            let vlog_inner = inner.vlog_inner.as_ref().unwrap().read();
            (
                Arc::clone(&inner.cache),
                Arc::clone(&inner.wal),
                Arc::clone(&inner.file_store),
                Arc::clone(&vlog_inner.vlog_file_store),
            )
        };

        let _ = vlog_file_store.apply(move |r| {
            if r.overlaps_time_range(min, max) {
                *overlaps_time_range_min_max2.lock() = true;
            }
            Ok(())
        });

        let mut overlaps_time_range_min_max = *overlaps_time_range_min_max.lock();
        if !overlaps_time_range_min_max && cache.count() > 0 {
            overlaps_time_range_min_max = true;
        }

        if !overlaps_time_range_min_max {
            return Ok(());
        }

        // Ensure keys are sorted since lower layers require them to be.
        if !bytesutil::is_sorted(&series_keys) {
            bytesutil::sort(&mut series_keys);
        }

        let series_keys = Arc::new(RwLock::new(series_keys));
        let series_keys2 = Arc::clone(&series_keys);
        // Run the delete on each TSM file in parallel
        vlog_file_store
            .apply(move |r| {
                let series_keys = series_keys2.read();

                // See if this TSM file contains the keys and time range
                let (min_key, max_key) = (&series_keys[0], &series_keys[series_keys.len() - 1]);
                let (tsm_min, tsm_max) = r.key_range();

                let (tsm_min, _) = series_and_file_form_composite_key(&tsm_min);
                let (tsm_max, _) = series_and_file_form_composite_key(&tsm_max);

                let overlaps = tsm_min <= max_key.as_slice() && tsm_max >= min_key.as_slice();
                if !overlaps || !r.overlaps_time_range(min, max) {
                    return Ok(());
                }

                // Delete each key we find in the file.  We seek to the min key and walk from there.
                let batch = VLogReader::batch_delete(Arc::clone(&r));
                let n = r.key_count();
                let mut j = 0;

                let keys = r.keys();
                for (index_key, typ) in keys {
                    let (series_key, _) = series_and_file_form_composite_key(&index_key);

                    while j < series_keys.len() && series_keys[j].as_slice() < series_key {
                        j += 1;
                    }

                    if j >= series_keys.len() {
                        break;
                    }

                    if series_keys[j] == series_key {
                        if let Err(e) = batch.delete_range(&[&index_key], min, max) {
                            let _ = batch.roll_back();
                            return Err(vlog_file_store::Error::Reader { source: e });
                        }
                    }
                }

                if let Err(e) = batch.commit() {
                    return Err(vlog_file_store::Error::Reader { source: e });
                };

                Ok(())
            })
            .context(VLogFileStoreSnafu)?;

        // find the keys in the cache and remove them
        let mut delete_keys = vec![];

        let series_keys2 = Arc::clone(&series_keys);
        // ApplySerialEntryFn cannot return an error in this invocation.
        cache.apply_entry_fn(|k, _| {
            let series_keys = series_keys2.read();

            let (series_key, _) = series_and_file_form_composite_key(&k);

            // Cache does not walk keys in sorted order, so search the sorted
            // series we need to delete to see if any of the cache keys match.

            let i = bytesutil::search_bytes(&series_keys, series_key);
            if i < series_keys.len() && series_key == series_keys[i].as_slice() {
                // k is the measurement + tags + sep + field
                delete_keys.push(k);
            }

            Ok::<_, Error>(())
        })?;

        // Sort the series keys because ApplyEntryFn iterates over the keys randomly.
        bytesutil::sort(&mut delete_keys);

        let delete_keys2 = delete_keys
            .iter()
            .map(|k| k.as_slice())
            .collect::<Vec<&[u8]>>();
        cache.delete_range(&delete_keys2, min, max);

        // delete from the WAL
        if self.wal_enabled {
            // block on the delete_range so that we don't hold the lock across await points
            let wal = Arc::clone(&wal);
            block_on_global(wal.delete_range(delete_keys.clone(), min, max)).context(WALSnafu)?;
        }

        // The series are deleted on disk, but the index may still say they exist.
        // Depending on the the min,max time passed in, the series may or not actually
        // exists now.  To reconcile the index, we walk the series keys that still exists
        // on disk and cross out any keys that match the passed in series.  Any series
        // left in the slice at the end do not exist and can be deleted from the index.
        // Note: this is inherently racy if writes are occurring to the same measurement/series are
        // being removed.  A write could occur and exist in the cache at this point, but we
        // would delete it from the index.
        let min_key = Arc::new(series_keys.read()[0].clone());

        let series_keys2 = Arc::clone(&series_keys);
        // Apply runs this func concurrently.  The seriesKeys slice is mutated concurrently
        // by different goroutines setting positions to nil.
        vlog_file_store
            .apply(move |r| {
                let mut series_keys = series_keys2.write();

                let n = r.key_count();
                let mut j = 0;

                let keys = r.keys();
                // Start from the min deleted key that exists in this file.
                for (index_key, typ) in keys {
                    if j >= series_keys.len() {
                        return Ok(());
                    }

                    let (series_key, _) = series_and_file_form_composite_key(&index_key);

                    // Skip over any deleted keys that are less than our tsm key
                    let series_keys_slice = series_keys
                        .iter()
                        .map(|k| k.as_slice())
                        .collect::<Vec<&[u8]>>();
                    let mut cmp = series_keys_slice[j].cmp(series_key);
                    while j < series_keys_slice.len() && cmp == std::cmp::Ordering::Less {
                        j += 1;
                        if j >= series_keys_slice.len() {
                            return Ok(());
                        }
                        cmp = series_keys_slice[j].cmp(series_key);
                    }

                    // We've found a matching key, cross it out so we do not remove it from the index.
                    if j < series_keys.len() && cmp == std::cmp::Ordering::Equal {
                        series_keys[j] = EMPTY_BYTES.as_bytes().to_vec();
                        j += 1;
                    }
                }
                Ok(())
            })
            .context(VLogFileStoreSnafu)?;

        // let series_keys = Arc::into_inner(series_keys).unwrap().into_inner();
        let mut series_keys = series_keys.write();

        // The seriesKeys slice is mutated if they are still found in the cache.
        let cache_keys = cache.keys();
        for i in 0..series_keys.len() {
            let series_key = &series_keys[i];
            // Already crossed out
            if series_key.is_empty() {
                continue;
            }

            let j = bytesutil::search_bytes(&cache_keys, series_key);
            if j < cache_keys.len() {
                let (cache_series_key, _) = series_and_file_form_composite_key(&cache_keys[j]);
                if series_key == cache_series_key {
                    series_keys[i] = EMPTY_BYTES.as_bytes().to_vec();
                }
            }
        }

        // Have we deleted all values for the series? If so, we need to remove
        // the series from the index.
        let mut has_deleted = false;
        for k in series_keys.iter() {
            if !k.is_empty() {
                has_deleted = true;
                break;
            }
        }

        if has_deleted {
            let ids = SeriesIDSet::new(&[]);
            let mut measurements = HashSet::new();

            for k in series_keys.iter() {
                if k.is_empty() {
                    continue; // This key was wiped because it shouldn't be removed from index.
                }

                let (name, tags) = models::points::parse_key_bytes(k.as_slice());
                let sid = self.sfile.series_id(&name, &tags);
                if sid == 0 {
                    continue;
                }

                // See if this series was found in the cache earlier
                let mut i = bytesutil::search_bytes(&delete_keys, k);

                let mut has_cache_values = false;
                // If there are multiple fields, they will have the same prefix.  If any field
                // has values, then we can't delete it from the index.
                while i < delete_keys.len() && delete_keys[i].as_slice().starts_with(k.as_slice()) {
                    if !cache.values(&delete_keys[i]).is_empty() {
                        has_cache_values = true;
                        break;
                    }
                    i += 1;
                }

                if has_cache_values {
                    continue;
                }

                measurements.insert(name);
                // Remove the series from the local index.
                self.index.drop_series(sid, k, false).context(IndexSnafu)?;

                // Add the id to the set of delete ids.
                ids.add(sid);
            }

            let mut fildset_changed = false;
            for k in measurements.iter() {
                if self
                    .index
                    .drop_measurement_if_series_not_exist(k.as_slice())
                    .context(IndexSnafu)?
                {
                    self.cleanup_measurement(k.as_slice(), &cache, &file_store)?;
                    fildset_changed = true;
                }
            }

            if fildset_changed {
                self.fieldset.save().context(MeasurementFieldsSnafu)?;
            }

            struct DeleteSeriesIDSets;
            impl CallbackSeriesIDSet for DeleteSeriesIDSets {
                fn for_each_series_id_set(&self, ids: &SeriesIDSet, id_set: &Arc<SeriesIDSet>) {
                    ids.and_not(id_set);
                }
            }

            let delete_series_id_sets = DeleteSeriesIDSets {};
            // `series_id_sets` is an optional in-memory index structure; in the
            // default engine configuration it is `None`, so there is nothing to
            // reconcile here — skip it rather than unwrapping a `None` (which
            // panicked whenever a delete emptied a whole series). The series-file
            // cleanup below still runs.
            if let Some(series_id_sets) = self.series_id_sets.as_ref() {
                if let Err(e) = series_id_sets.for_each(&ids, &delete_series_id_sets) {
                    return Err(Error::StringErr {
                        reason: e.to_string(),
                    });
                }
            }

            // Remove the remaining ids from the series file as they no longer exist
            // in any shard.
            let mut err = None;
            ids.for_each(|id| {
                if let Err(e) = self.sfile.delete_series_id(id) {
                    err = Some(e);
                }
            });

            if let Some(e) = err {
                return Err(Error::SeriesFile { source: e });
            }
        }

        Ok(())
    }

    fn cleanup_measurement(
        &self,
        name: &[u8],
        cache: &Arc<Cache>,
        file_store: &Arc<FileStore>,
    ) -> Result<()> {
        // Under write lock, delete the measurement if we no longer have any data stored for
        // the measurement.  If data exists, we can't delete the field set yet as there
        // were writes to the measurement while we are deleting it.
        match self.fieldset.delete_with_lock(name, || {
            let encoded_name = models::points::escape_measurement(name);
            let sep = encoded_name.len();
            // First scan the cache to see if any series exists for this measurement.
            cache.apply_entry_fn(|k, _| {
                if k.starts_with(encoded_name.as_slice())
                    && (k[sep] == b',' || k[sep] == KEY_FIELD_SEPARATOR.as_bytes()[0])
                {
                    // A sentinel error message to cause delete_with_lock to not delete the measurement
                    return Err(Error::StringErr {
                        reason: "measurements still exist".to_string(),
                    });
                }
                Ok(())
            })?;

            // Check the filestore.
            file_store.walk_keys(name, |k, _| {
                if k.starts_with(encoded_name.as_slice())
                    && (k[sep] == b',' || k[sep] == KEY_FIELD_SEPARATOR.as_bytes()[0])
                {
                    // A sentinel error message to cause delete_with_lock to not delete the measurement
                    return Err(Error::StringErr {
                        reason: "measurements still exist".to_string(),
                    });
                }

                Ok(())
            })?;

            Ok(())
        }) {
            Ok(_) => Ok(()),
            Err(e) => match &e {
                Error::StringErr { reason } => {
                    if reason != "measurements still exist" {
                        return Err(e);
                    }
                    Ok(())
                }
                _ => Ok(()),
            },
        }
    }

    /// Deletes a measurement and all related series.
    /// Note, this will deletes all data and series from the specified measurement
    /// and deletes the measurement from the index.
    pub fn delete_measurement(&self, name: &[u8]) -> Result<()> {
        // Attempt to find the series keys.
        let index_set =
            index::IndexSet::new(Arc::clone(&self.index), Arc::clone(&self.sfile), None);
        let itr = index_set
            .measurement_series_iter(name)
            .context(IndexSetSnafu)?;
        if let Some(itr) = itr {
            self.delete_series_range(
                Box::new(new_filter_undeleted_series_iterator_adapter(
                    Arc::clone(&self.sfile),
                    itr,
                )),
                i64::MIN,
                i64::MAX,
            )
        } else {
            Ok(())
        }
    }

    /// Deletes points of a single measurement selected by `predicate`
    /// (per-series `(name, tags) -> (min, max, should_delete)`, where the tuple
    /// carries both the time range and any tag filter). This is the
    /// range/predicate counterpart of `delete_measurement`, which drops the
    /// whole measurement over the full range; here we reuse its
    /// `measurement_series_iter` construction and defer to
    /// `delete_series_range_with_predicate`. A missing measurement is a no-op,
    /// not an error.
    pub fn delete_series_range_by_measurement<F>(
        &self,
        name: &[u8],
        predicate: Option<F>,
    ) -> Result<()>
    where
        F: Fn(&[u8], &models::Tags) -> (i64, i64, bool),
    {
        let index_set =
            index::IndexSet::new(Arc::clone(&self.index), Arc::clone(&self.sfile), None);
        let itr = index_set
            .measurement_series_iter(name)
            .context(IndexSetSnafu)?;
        match itr {
            Some(itr) => self.delete_series_range_with_predicate(
                Box::new(new_filter_undeleted_series_iterator_adapter(
                    Arc::clone(&self.sfile),
                    itr,
                )),
                predicate,
            ),
            None => Ok(()),
        }
    }

    // TODO: donot need to return error
    // Iterates over each measurement name in the engine.
    pub fn for_each_measurement_name<F>(&self, f: F) -> Result<()>
    where
        F: FnMut(&[u8]),
    {
        self.index.for_each_measurement_name(f).context(IndexSnafu)
    }

    pub fn create_series_list_if_not_exists(
        &self,
        keys: &[&[u8]],
        names: Vec<Vec<u8>>,
        tags_slice: Vec<models::points::Tags>,
    ) -> Result<()> {
        self.index
            .create_series_list_if_not_exists(keys, names, tags_slice)
            .context(IndexSnafu)
    }

    pub fn create_series_if_not_exists(
        &self,
        key: &[u8],
        name: &[u8],
        tags: models::points::Tags,
    ) -> Result<()> {
        self.index
            .create_series_if_not_exists(key, name, tags)
            .context(IndexSnafu)
    }

    // // WriteTo is not implemented.
    // pub fn WriteTo(&self, w io.Writer) (n int64, err error) { panic("not implemented") }

    /// Snapshot the cache and write a new TSM file with its contents, releasing the snapshot when done.
    pub fn write_snapshot(wal_enabled: bool, inner: Arc<RwLock<Inner>>) -> Result<()> {
        let start = std::time::Instant::now();
        // Lock and grab the cache snapshot along with all the closed WAL
        // filenames associated with the snapshot
        let (closed_files, snapshot, cache, compactor) = {
            let inner_gaurd = inner.write();

            let (closed_files, snapshot) = {
                if wal_enabled {
                    inner_gaurd.wal.close_segment().context(WALSnafu)?;
                }

                let segments = inner_gaurd.wal.closed_segments().context(WALSnafu)?;

                let snapshot = inner_gaurd.cache.snapshot().context(CacheSnafu)?;

                (segments, snapshot)
            };

            if snapshot.size() == 0 {
                inner_gaurd.cache.clear_snapshot(true);
                return Ok(());
            }

            (
                closed_files,
                snapshot,
                Arc::clone(&inner_gaurd.cache),
                Arc::clone(&inner_gaurd.compactor),
            )
        };

        // The snapshotted cache may have duplicate points and unsorted data.  We need to deduplicate
        // it before writing the snapshot.  This can be very expensive so it's done while we are not
        // holding the engine write lock.
        snapshot.deduplicate();
        // println!("**** start snapshot, snapshot size: {}", snapshot.size());
        let res = Self::write_snapshot_and_commit(
            wal_enabled,
            Arc::clone(&inner),
            &closed_files,
            snapshot,
            &cache,
            &compactor,
        );
        cache.update_compact_time(start.elapsed());

        // println!("*** Engine.write_snapshot elapsed: {:?}\n", start.elapsed());
        res
    }

    // TODO: used for backup
    // Create a temp directory that holds
    // temporary hardlinks to the underlying shard files.
    // skipCacheOk controls whether it is permissible to fail writing out
    // in-memory cache data when a previous snapshot is in progress.
    pub fn create_snapshot(&self, skip_cache_ok: bool) -> Result<PathBuf> {
        // todo!("implement me");
        let inner = Arc::clone(&self.inner);
        let (mut err, in_progress) = Self::try_write_snapshot(self.wal_enabled, Arc::clone(&inner));
        if err.is_err() && in_progress {
            for i in 0..3 {
                let backoff = std::time::Duration::from_millis(32i32.pow(i) as u64);
                std::thread::sleep(backoff);
                let (err2, in_progress) =
                    Self::try_write_snapshot(self.wal_enabled, Arc::clone(&inner));
                if err.is_ok() {
                    break;
                } else if in_progress {
                    continue;
                } else {
                    err = err2;
                    break;
                }
            }
        }

        match err {
            Err(e) => {
                match &e {
                    Error::Compact { source } => {
                        match &source {
                            compact::Error::CompactionInProgress { reason } => {
                                if skip_cache_ok {
                                    // e.logger.Warn("Snapshotter busy: proceeding without cache contents")
                                }
                            }
                            _ => {
                                return Err(e);
                            }
                        }
                    }
                    _ => {
                        return Err(e);
                    }
                }
            }
            _ => {}
        }

        let inner = self.inner.read();
        Ok(inner.file_store.create_snapshot().context(FileStoreSnafu)?)
    }

    fn try_write_snapshot(wal_enabled: bool, inner: Arc<RwLock<Inner>>) -> (Result<()>, bool) {
        match Self::write_snapshot(wal_enabled, inner) {
            Ok(()) => return (Ok(()), false),
            Err(e) => match &e {
                Error::Compact { source } => match &source {
                    compact::Error::CompactionInProgress { reason } => return (Err(e), true),
                    _ => return (Err(e), false),
                },
                _ => return (Err(e), false),
            },
        }
    }

    // Write the passed cache to a new TSM file and remove the closed WAL segments.
    // fn write_snapshot_and_commit(
    //     wal_enabled: bool,
    //     inner: Arc<RwLock<Inner>>,
    //     closed_files: &[String],
    //     snapshot: Arc<Cache>,
    //     cache: &Arc<Cache>,
    //     compactor: &Arc<Compactor>,
    // ) -> Result<()> {
    //     let mut start = std::time::Instant::now();

    //     // write the new snapshot files
    //     let (new_files, new_vlog_files, vlog_indexes, vlog_publish_metadata) =
    //         match compactor.write_snapshot(snapshot) {
    //             Ok((files, vlog_files, vlog_indexes, vlog_publish_metadata)) => {
    //                 (files, vlog_files, vlog_indexes, vlog_publish_metadata)
    //             }
    //             Err(e) => {
    //                 cache.clear_snapshot(false);
    //                 return Err(Error::Compact { source: e });
    //             }
    //         };

    //     println!("\t Compactor.write_snapshot elapsed: {:?}", start.elapsed());
    //     start = std::time::Instant::now();

    //     let inner_gaurd = inner.read();
    //     // update the file store with these new files
    //     if let Err(e) = inner_gaurd.file_store.replace(&[], &new_files) {
    //         // Remove the new snapshot files. We will try again.
    //         for f in new_files.iter() {
    //             let _ = std::fs::remove_file(f);
    //         }
    //         inner_gaurd.cache.clear_snapshot(false);
    //         return Err(Error::FileStore { source: e });
    //     }

    //     println!("\t file_store.replace elapsed: {:?}", start.elapsed());
    //     start = std::time::Instant::now();

    //     if let Some(vlog_inner) = inner_gaurd.vlog_inner.as_ref() {
    //         // vlog enabled
    //         let vlog_inner = vlog_inner.write();
    //         if !vlog_indexes.is_empty() {
    //             // Write all vlog indexes to wal and cache.
    //             vlog_inner
    //                 .vlog_index_cache
    //                 .write_multi(vlog_indexes.clone())
    //                 .context(IndexCacheSnafu)?;
    //             block_on_global(vlog_inner.vlog_index_wal.write_multi(vlog_indexes))
    //                 .context(IndexWALSnafu)?;
    //         }

    //         println!(
    //             "\t vlog_index_Wal.write_multi elapsed: {:?}",
    //             start.elapsed()
    //         );
    //         start = std::time::Instant::now();

    //         // update the vlog file store with these new files
    //         if let Err(e) = vlog_inner.vlog_file_store.replace_with_publish_metadata(
    //             &[],
    //             &new_vlog_files,
    //             &vlog_publish_metadata,
    //             false,
    //         ) {
    //             // Remove the new snapshot files. We will try again.
    //             for f in new_files.iter() {
    //                 let _ = std::fs::remove_file(f);
    //             }
    //             inner_gaurd.cache.clear_snapshot(false);
    //             return Err(Error::VLogFileStore { source: e });
    //         }

    //         println!("\t vlog_file_store.replace elapsed: {:?}", start.elapsed());
    //         start = std::time::Instant::now();
    //     }

    //     // clear the snapshot from the in-memory cache, then the old WAL files
    //     inner_gaurd.cache.clear_snapshot(true);
    //     if wal_enabled {
    //         if let Err(e) = inner_gaurd.wal.remove(closed_files) {
    //             inner_gaurd.cache.clear_snapshot(false);
    //             return Err(Error::WAL { source: e });
    //         }
    //     }

    //     println!("cache.clean_snapshot elapsed: {:?}", start.elapsed());
    //     start = std::time::Instant::now();

    //     Ok(())
    // }

    fn write_snapshot_and_commit(
        wal_enabled: bool,
        inner: Arc<RwLock<Inner>>,
        closed_files: &[String],
        snapshot: Arc<Cache>,
        cache: &Arc<Cache>,
        compactor: &Arc<Compactor>,
    ) -> Result<()> {
        // write the new snapshot files
        let (new_files, new_vlog_files, vlog_indexes, vlog_publish_metadata) =
            match compactor.write_snapshot(snapshot) {
                Ok((files, vlog_files, vlog_indexes, vlog_publish_metadata)) => {
                    (files, vlog_files, vlog_indexes, vlog_publish_metadata)
                }
                Err(e) => {
                    cache.clear_snapshot(false);
                    return Err(Error::Compact { source: e });
                }
            };

        let inner_gaurd = inner.read();
        // update the file store with these new files
        if let Err(e) = inner_gaurd.file_store.replace(&[], &new_files) {
            // Remove the new snapshot files. We will try again.
            for f in new_files.iter() {
                let _ = std::fs::remove_file(f);
            }
            inner_gaurd.cache.clear_snapshot(false);
            return Err(Error::FileStore { source: e });
        }

        if let Some(vlog_inner) = inner_gaurd.vlog_inner.as_ref() {
            // vlog enabled
            let vlog_inner = vlog_inner.write();
            if !vlog_indexes.is_empty() {
                // Write all vlog indexes to wal and cache.
                vlog_inner
                    .vlog_index_cache
                    .write_multi(vlog_indexes.clone())
                    .context(IndexCacheSnafu)?;
                block_on_global(vlog_inner.vlog_index_wal.write_multi(vlog_indexes))
                    .context(IndexWALSnafu)?;
            }

            // update the vlog file store with these new files
            if let Err(e) = vlog_inner.vlog_file_store.replace_with_publish_metadata(
                &[],
                &new_vlog_files,
                &vlog_publish_metadata,
                false,
            ) {
                // Remove the new snapshot files. We will try again.
                for f in new_files.iter() {
                    let _ = std::fs::remove_file(f);
                }
                inner_gaurd.cache.clear_snapshot(false);
                return Err(Error::VLogFileStore { source: e });
            }
        }

        // clear the snapshot from the in-memory cache, then the old WAL files
        inner_gaurd.cache.clear_snapshot(true);
        if wal_enabled {
            if let Err(e) = inner_gaurd.wal.remove(closed_files) {
                inner_gaurd.cache.clear_snapshot(false);
                return Err(Error::WAL { source: e });
            }
        }

        Ok(())
    }

    // Continually checks if the WAL cache should be written to disk.
    async fn compact_cache(
        wal_enabled: bool,
        inner: Arc<RwLock<Inner>>,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) {
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            let (
                quit,
                cache,
                // cache_size,
                // last_write_time,
                cache_flush_memory_size_threshold,
                cache_flush_write_cold_duration,
            ) = {
                let inner_guard = inner.read();
                (
                    inner_guard.snap_done.clone(),
                    Arc::clone(&inner_guard.cache),
                    // inner_guard.cache.size(),
                    // inner_guard.cache.last_write_time(),
                    inner_guard.cache_flush_memory_size_threshold,
                    inner_guard.cache_flush_write_cold_duration,
                )
            };

            let inner = Arc::clone(&inner);
            let stats = Arc::clone(&stats);
            match quit {
                Some(quit) => {
                    tokio::select! {
                        _ = ticker.tick() => {
                            cache.update_age();
                            if Self::should_compact_cache2(
                                Time::now(),
                                &cache,
                                cache_flush_memory_size_threshold,
                                cache_flush_write_cold_duration,
                            ) {
                                let start = tokio::time::Instant::now();
                                let (tx, rx) = tokio::sync::oneshot::channel();
                                spawn_blocking_compact(move || {
                                    tx.send(Self::write_snapshot(wal_enabled, inner)).expect("write_snapshot channel is closed");
                                });
                                match  rx.await.expect("write_snapshot channel is closed") {
                                    Ok(_) => {
                                        let _ = stats.cache_compactions.fetch_add(1, Ordering::SeqCst);
                                    }
                                    Err(e) => match &e {
                                        Error::Compact {
                                            source: compact::Error::CompactionsDisabled,
                                        } => {
                                            let _ = stats.cache_compactions.fetch_add(1, Ordering::SeqCst);
                                        }
                                        _ => {
                                            let _ = stats.cache_compaction_errors.fetch_add(1, Ordering::SeqCst);
                                        }
                                    },
                                }
                                let _ = stats
                                    .cache_compaction_duration
                                    .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
                            }
                        },
                        _ = quit.cancelled() => return,
                    }
                }
                None => return,
            }
        }
    }

    fn compact(
        compaction_plan: Arc<DefaultPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        mut scheduler: Scheduler,
        wal_enabled: bool,
        inner: Arc<RwLock<Inner>>,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) {
        let ticker = crossbeam_channel::tick(Duration::from_secs(1));

        loop {
            let inner_guard = inner.read();
            let compactor = Arc::clone(&inner_guard.compactor);
            let file_store = Arc::clone(&inner_guard.file_store);
            let quit = inner_guard.done.clone();
            let last_modified = inner_guard.last_modified(wal_enabled);
            drop(inner_guard);

            match quit {
                Some(quit) => {
                    crossbeam_channel::select! {
                        // recv(quit.receiver()) -> _ => return,
                        recv(ticker) -> _ => Self::compact2(&compactor, &file_store, &compaction_plan, &compaction_limiter, &mut scheduler, wal_enabled, last_modified, &inner, &stats, &wg),
                        default => {
                            if quit.is_cancelled() {
                                return;
                            }
                        }
                    }
                }
                None => return,
            }
        }
    }

    fn compact2(
        compactor: &Arc<Compactor>,
        file_store: &Arc<FileStore>,
        compaction_plan: &Arc<DefaultPlanner>,
        compaction_limiter: &Option<Arc<Fixed>>,
        scheduler: &mut Scheduler,
        wal_enabled: bool,
        last_modified: Time,
        inner: &Arc<RwLock<Inner>>,
        stats: &Arc<EngineStatistics>,
        wg: &WaitGroup,
    ) {
        // Find our compaction plans
        let mut l1_groups = compaction_plan.plan_level(1);
        let mut l2_groups = compaction_plan.plan_level(2);
        let mut l3_groups = compaction_plan.plan_level(3);
        let mut l4_groups = compaction_plan.plan(last_modified);
        stats
            .tsm_optimize_compactions_queue
            .store(l4_groups.len() as i64, Ordering::SeqCst);

        // If no full compactions are need, see if an optimize is needed
        if l4_groups.is_empty() {
            l4_groups = compaction_plan.plan_optimize();
            stats
                .tsm_optimize_compactions_queue
                .store(l4_groups.len() as i64, Ordering::SeqCst);
        }

        // Update the level plan queue stats
        stats.tsm_compactions_queue[0].store(l1_groups.len() as i64, Ordering::SeqCst);
        stats.tsm_compactions_queue[1].store(l2_groups.len() as i64, Ordering::SeqCst);
        stats.tsm_compactions_queue[2].store(l3_groups.len() as i64, Ordering::SeqCst);

        // Set the queue depths on the scheduler
        scheduler.set_depth(1, l1_groups.len() as i64);
        scheduler.set_depth(2, l2_groups.len() as i64);
        scheduler.set_depth(3, l3_groups.len() as i64);
        scheduler.set_depth(4, l4_groups.len() as i64);
        // Find the next compaction that can run and try to kick it off
        if let Some((level, runnable)) = scheduler.next() {
            if runnable {
                match level {
                    1 => {
                        if Self::compact_hi_priority_level(
                            Arc::clone(compactor),
                            Arc::clone(file_store),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l1_groups[0].clone().into(),
                            1,
                            false,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            l1_groups.drain(..1);
                        }
                    }
                    2 => {
                        if Self::compact_hi_priority_level(
                            Arc::clone(compactor),
                            Arc::clone(file_store),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l2_groups[0].clone().into(),
                            2,
                            false,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            l2_groups.drain(..1);
                        }
                    }
                    3 => {
                        if Self::compact_lo_priority_level(
                            Arc::clone(compactor),
                            Arc::clone(file_store),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l3_groups[0].clone().into(),
                            3,
                            true,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            l3_groups.drain(..1);
                        }
                    }
                    4 => {
                        if Self::compact_full(
                            Arc::clone(compactor),
                            Arc::clone(file_store),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l4_groups[0].clone().into(),
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            l4_groups.drain(..1);
                        }
                    }
                    _ => {}
                }
            }
        }

        // Release all the plans we didn't start.
        compaction_plan.release(&l1_groups);
        compaction_plan.release(&l2_groups);
        compaction_plan.release(&l3_groups);
        compaction_plan.release(&l4_groups);
    }

    /// Kicks off compactions using the high priority policy. It returns
    /// true if the compaction was started
    fn compact_hi_priority_level(
        compactor: Arc<Compactor>,
        file_store: Arc<FileStore>,
        compaction_plan: Arc<DefaultPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        grp: CompactionGroup,
        level: i64,
        fast: bool,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s =
            Self::level_compaction_strategy(&stats, compactor, file_store, grp, fast, level);

        // Try hi priority limiter, otherwise steal a little from the low priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats.tsm_compactions_active[level as usize - 1].fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    s.apply();
                    // Release the files in the compaction plan
                    compaction_plan.release(&[s.group]);

                    compaction_limiter.release();

                    stats.tsm_compactions_active[level as usize - 1].fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        // Return the unused plans
        false
    }

    /// Kicks off compactions using the lo priority policy. It returns
    /// the plans that were not able to be started
    fn compact_lo_priority_level(
        compactor: Arc<Compactor>,
        file_store: Arc<FileStore>,
        compaction_plan: Arc<DefaultPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        grp: CompactionGroup,
        level: i64,
        fast: bool,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s =
            Self::level_compaction_strategy(&stats, compactor, file_store, grp, fast, level);

        // Try the lo priority limiter, otherwise steal a little from the high priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats.tsm_compactions_active[level as usize - 1].fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    s.apply();
                    // Release the files in the compaction plan
                    compaction_plan.release(&[s.group]);

                    compaction_limiter.release();

                    stats.tsm_compactions_active[level as usize - 1].fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        // Return the unused plans
        false
    }

    /// Kicks off full and optimize compactions using the lo priority policy. It returns
    /// the plans that were not able to be started.
    fn compact_full(
        compactor: Arc<Compactor>,
        file_store: Arc<FileStore>,
        compaction_plan: Arc<DefaultPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        grp: CompactionGroup,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s = Self::full_compaction_strategy(compactor, file_store, grp, false, &stats);

        // Try the lo priority limiter, otherwise steal a little from the high priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats
                    .tsm_full_compactions_active
                    .fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    s.apply();
                    // Release the files in the compaction plan
                    compaction_plan.release(&[s.group]);

                    compaction_limiter.release();

                    stats
                        .tsm_full_compactions_active
                        .fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        false
    }

    /// Returns a CompactionStrategy for the given level.
    /// It returns nil if there are no TSM files to compact.
    fn level_compaction_strategy(
        // inner: Arc<RwLock<Inner>>,
        stats: &Arc<EngineStatistics>,
        compactor: Arc<Compactor>,
        file_store: Arc<FileStore>,
        group: CompactionGroup,
        fast: bool,
        level: i64,
    ) -> CompactionStrategy {
        CompactionStrategy {
            group,
            fast,
            level,

            duration_stat: Arc::clone(&stats.tsm_compaction_duration[level as usize - 1]),
            active_stat: Arc::clone(&stats.tsm_compactions_active[level as usize - 1]),
            success_stat: Arc::clone(&stats.tsm_compactions[level as usize - 1]),
            error_stat: Arc::clone(&stats.tsm_compaction_errors[level as usize - 1]),

            // inner,
            compactor,
            file_store,
        }
    }

    /// Returns a CompactionStrategy for higher level generations of TSM files.
    /// It returns nil if there are no TSM files to compact.
    fn full_compaction_strategy(
        // inner: Arc<RwLock<Inner>>,
        compactor: Arc<Compactor>,
        file_store: Arc<FileStore>,
        group: CompactionGroup,
        optimize: bool,
        stats: &Arc<EngineStatistics>,
    ) -> CompactionStrategy {
        if optimize {
            CompactionStrategy {
                group,
                fast: optimize,
                level: 4,

                active_stat: Arc::clone(&stats.tsm_optimize_compactions_active),
                success_stat: Arc::clone(&stats.tsm_optimize_compactions),
                error_stat: Arc::clone(&stats.tsm_optimize_compaction_errors),
                duration_stat: Arc::clone(&stats.tsm_optimize_compaction_duration),

                // inner,
                compactor,
                file_store,
            }
        } else {
            CompactionStrategy {
                group,
                fast: optimize,
                level: 4,

                active_stat: Arc::clone(&stats.tsm_full_compactions_active),
                success_stat: Arc::clone(&stats.tsm_full_compactions),
                error_stat: Arc::clone(&stats.tsm_full_compaction_errors),
                duration_stat: Arc::clone(&stats.tsm_full_compaction_duration),

                // inner,
                compactor,
                file_store,
            }
        }
    }

    fn compact_vlog(
        compaction_plan: VLogCompactPlanner,
        compaction_limiter: Option<Arc<Fixed>>,
        mut scheduler: VLogScheduler,
        inner: Arc<RwLock<Inner>>,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) {
        let ticker = crossbeam_channel::tick(Duration::from_secs(1));

        loop {
            let inner_guard = inner.read();
            let vlog_inner = Arc::clone(inner_guard.vlog_inner.as_ref().unwrap());
            let compactor = Arc::clone(inner_guard.vlog_compactor.as_ref().unwrap());
            // let file_store = Arc::clone(inner_guard.vlog_file_store.as_ref().unwrap());
            // let vlog_index_cache = Arc::clone(inner_guard.vlog_index_cache.as_ref().unwrap());
            let quit = inner_guard.vlog_done.clone();
            let last_modified = inner_guard.vlog_last_modified();
            drop(inner_guard);

            match quit {
                Some(quit) => {
                    crossbeam_channel::select! {
                        // recv(quit.receiver()) -> _ => return,
                        recv(ticker) -> _ => Self::compact_vlog2(&compactor, &vlog_inner, &compaction_plan, &compaction_limiter, &mut scheduler, last_modified, &inner, &stats, &wg),
                        default => {
                            if quit.is_cancelled() {
                                return;
                            }
                        }
                    }
                }
                None => return,
            }
        }
    }

    fn compact_vlog2(
        compactor: &Arc<VLogCompactor>,
        vlog_inner: &Arc<RwLock<VLogInner>>,
        compaction_plan: &VLogCompactPlanner,
        compaction_limiter: &Option<Arc<Fixed>>,
        scheduler: &mut VLogScheduler,
        last_modified: Time,
        inner: &Arc<RwLock<Inner>>,
        stats: &Arc<EngineStatistics>,
        wg: &WaitGroup,
    ) {
        match compaction_plan {
            VLogCompactPlanner::VLogDefaultPlanner(vlog_default_planner) => {
                Self::compact_vlog_default(
                    compactor,
                    vlog_inner,
                    vlog_default_planner,
                    compaction_limiter,
                    scheduler,
                    last_modified,
                    inner,
                    stats,
                    wg,
                )
            }
            VLogCompactPlanner::VLogLazyPlanner(vlog_lazy_planner) => Self::compact_vlog_lazy(
                compactor,
                vlog_inner,
                vlog_lazy_planner,
                compaction_limiter,
                scheduler,
                last_modified,
                inner,
                stats,
                wg,
            ),
        }
    }

    fn compact_vlog_default(
        compactor: &Arc<VLogCompactor>,
        vlog_inner: &Arc<RwLock<VLogInner>>,
        compaction_plan: &Arc<VLogDefaultPlanner>,
        compaction_limiter: &Option<Arc<Fixed>>,
        scheduler: &mut VLogScheduler,
        last_modified: Time,
        inner: &Arc<RwLock<Inner>>,
        stats: &Arc<EngineStatistics>,
        wg: &WaitGroup,
    ) {
        // Find our compaction plans
        let mut l1_groups = compaction_plan.plan_level(1);
        let mut l2_groups = compaction_plan.plan_level(2);
        let mut l3_groups = compaction_plan.plan_level(3);
        let mut l4_groups = compaction_plan.plan(last_modified);
        stats
            .vlog_optimize_compactions_queue
            .store(l4_groups.len() as i64, Ordering::SeqCst);

        // If no full compactions are need, see if an optimize is needed
        if l4_groups.is_empty() {
            l4_groups = compaction_plan.plan_optimize();
            stats
                .vlog_optimize_compactions_queue
                .store(l4_groups.len() as i64, Ordering::SeqCst);
        }

        // Update the level plan queue stats
        stats.vlog_compactions_queue[0].store(l1_groups.len() as i64, Ordering::SeqCst);
        stats.vlog_compactions_queue[1].store(l2_groups.len() as i64, Ordering::SeqCst);
        stats.vlog_compactions_queue[2].store(l3_groups.len() as i64, Ordering::SeqCst);

        // Set the queue depths on the scheduler
        scheduler.set_depth(1, l1_groups.len() as i64);
        scheduler.set_depth(2, l2_groups.len() as i64);
        scheduler.set_depth(3, l3_groups.len() as i64);
        scheduler.set_depth(4, l4_groups.len() as i64);
        // Find the next compaction that can run and try to kick it off
        if let Some((level, runnable)) = scheduler.next() {
            if runnable {
                match level {
                    1 => {
                        if Self::vlog_compact_hi_priority_level_default(
                            Arc::clone(compactor),
                            Arc::clone(vlog_inner),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l1_groups[0].clone().into(),
                            1,
                            false,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            l1_groups.drain(..1);
                        }
                    }
                    2 => {
                        if Self::vlog_compact_hi_priority_level_default(
                            Arc::clone(compactor),
                            Arc::clone(vlog_inner),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l2_groups[0].clone().into(),
                            2,
                            false,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            l2_groups.drain(..1);
                        }
                    }
                    3 => {
                        if Self::vlog_compact_lo_priority_level_default(
                            Arc::clone(compactor),
                            Arc::clone(vlog_inner),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l3_groups[0].clone().into(),
                            3,
                            true,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            l3_groups.drain(..1);
                        }
                    }
                    4 => {
                        if Self::vlog_compact_full_default(
                            Arc::clone(compactor),
                            Arc::clone(vlog_inner),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l4_groups[0].clone().into(),
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            l4_groups.drain(..1);
                        }
                    }
                    _ => {}
                }
            }
        }

        // Release all the plans we didn't start.
        compaction_plan.release(&l1_groups);
        compaction_plan.release(&l2_groups);
        compaction_plan.release(&l3_groups);
        compaction_plan.release(&l4_groups);
    }

    /// Kicks off compactions using the high priority policy. It returns
    /// true if the compaction was started
    fn vlog_compact_hi_priority_level_default(
        compactor: Arc<VLogCompactor>,
        vlog_inner: Arc<RwLock<VLogInner>>,
        compaction_plan: Arc<VLogDefaultPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        grp: VLogCompactionGroup,
        level: i64,
        fast: bool,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s =
            Self::vlog_compaction_strategy_default(vlog_inner, &stats, compactor, grp, fast, level);

        // Try hi priority limiter, otherwise steal a little from the low priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats.vlog_compactions_active[level as usize - 1].fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    s.apply();
                    // Release the files in the compaction plan
                    compaction_plan.release(&[s.group]);

                    compaction_limiter.release();

                    stats.vlog_compactions_active[level as usize - 1]
                        .fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        // Return the unused plans
        false
    }

    /// Kicks off compactions using the lo priority policy. It returns
    /// the plans that were not able to be started
    fn vlog_compact_lo_priority_level_default(
        compactor: Arc<VLogCompactor>,
        vlog_inner: Arc<RwLock<VLogInner>>,
        compaction_plan: Arc<VLogDefaultPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        grp: VLogCompactionGroup,
        level: i64,
        fast: bool,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s =
            Self::vlog_compaction_strategy_default(vlog_inner, &stats, compactor, grp, fast, level);

        // Try the lo priority limiter, otherwise steal a little from the high priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats.vlog_compactions_active[level as usize - 1].fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    s.apply();
                    // Release the files in the compaction plan
                    compaction_plan.release(&[s.group]);

                    compaction_limiter.release();

                    stats.vlog_compactions_active[level as usize - 1]
                        .fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        // Return the unused plans
        false
    }

    /// Kicks off full and optimize compactions using the lo priority policy. It returns
    /// the plans that were not able to be started.
    fn vlog_compact_full_default(
        compactor: Arc<VLogCompactor>,
        vlog_inner: Arc<RwLock<VLogInner>>,
        compaction_plan: Arc<VLogDefaultPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        grp: VLogCompactionGroup,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s =
            Self::vlog_full_compaction_strategy_default(vlog_inner, compactor, grp, false, &stats);

        // Try the lo priority limiter, otherwise steal a little from the high priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats
                    .vlog_full_compactions_active
                    .fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    s.apply();
                    // Release the files in the compaction plan
                    compaction_plan.release(&[s.group]);

                    compaction_limiter.release();

                    stats
                        .vlog_full_compactions_active
                        .fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        false
    }

    /// Returns a CompactionStrategy for the given level.
    /// It returns nil if there are no TSM files to compact.
    fn vlog_compaction_strategy_default(
        inner: Arc<RwLock<VLogInner>>,
        stats: &Arc<EngineStatistics>,
        compactor: Arc<VLogCompactor>,
        group: VLogCompactionGroup,
        fast: bool,
        level: i64,
    ) -> VLogDefaultCompactionStrategy {
        VLogDefaultCompactionStrategy {
            group,
            fast,
            level,

            duration_stat: Arc::clone(&stats.vlog_compaction_duration[level as usize - 1]),
            active_stat: Arc::clone(&stats.vlog_compactions_active[level as usize - 1]),
            success_stat: Arc::clone(&stats.vlog_compactions[level as usize - 1]),
            error_stat: Arc::clone(&stats.vlog_compaction_errors[level as usize - 1]),

            compactor,
            inner,
        }
    }

    /// Returns a CompactionStrategy for higher level generations of TSM files.
    /// It returns nil if there are no TSM files to compact.
    fn vlog_full_compaction_strategy_default(
        inner: Arc<RwLock<VLogInner>>,
        compactor: Arc<VLogCompactor>,
        group: VLogCompactionGroup,
        optimize: bool,
        stats: &Arc<EngineStatistics>,
    ) -> VLogDefaultCompactionStrategy {
        if optimize {
            VLogDefaultCompactionStrategy {
                group,
                fast: optimize,
                level: 4,

                active_stat: Arc::clone(&stats.vlog_optimize_compactions_active),
                success_stat: Arc::clone(&stats.vlog_optimize_compactions),
                error_stat: Arc::clone(&stats.vlog_optimize_compaction_errors),
                duration_stat: Arc::clone(&stats.vlog_optimize_compaction_duration),

                compactor,
                inner,
            }
        } else {
            VLogDefaultCompactionStrategy {
                group,
                fast: optimize,
                level: 4,

                active_stat: Arc::clone(&stats.vlog_full_compactions_active),
                success_stat: Arc::clone(&stats.vlog_full_compactions),
                error_stat: Arc::clone(&stats.vlog_full_compaction_errors),
                duration_stat: Arc::clone(&stats.vlog_full_compaction_duration),

                compactor,
                inner,
            }
        }
    }

    // ////////////////////////////////////////////////////////////////
    // ////////////////////////////////////////////////////////////////
    // ////////////////////////////////////////////////////////////////
    // ////////////////////////////////////////////////////////////////

    fn compact_vlog_lazy(
        compactor: &Arc<VLogCompactor>,
        vlog_inner: &Arc<RwLock<VLogInner>>,
        compaction_plan: &Arc<VLogLazyPlanner>,
        compaction_limiter: &Option<Arc<Fixed>>,
        scheduler: &mut VLogScheduler,
        last_modified: Time,
        inner: &Arc<RwLock<Inner>>,
        stats: &Arc<EngineStatistics>,
        wg: &WaitGroup,
    ) {
        // Find our compaction plans
        let l1_compact_info = compaction_plan.plan_level(1);
        let l2_compact_info = compaction_plan.plan_level(2);
        let l3_compact_info = compaction_plan.plan_level(3);
        let mut l4_compact_info = compaction_plan.plan(last_modified);

        // let l1_len = if l1_compact_info.is_empty() { 0 } else { l1_compact_info.files.len() };
        // let l2_len = if l2_compact_info.is_empty() { 0 } else { l1_compact_info.files.len() };
        // let l3_len = if l3_compact_info.is_empty() { 0 } else { l1_compact_info.files.len() };
        // let mut l4_len = if l4_compact_info.is_empty() { 0 } else { l1_compact_info.files.len() };

        let l1_len = l1_compact_info.files_len() as i64;
        let l2_len = l2_compact_info.files_len() as i64;
        let l3_len = l3_compact_info.files_len() as i64;
        let mut l4_len = l4_compact_info.files_len() as i64;

        let l1_files = l1_compact_info.files.clone();
        let l2_files = l2_compact_info.files.clone();
        let l3_files = l3_compact_info.files.clone();
        let l4_files = l4_compact_info.files.clone();

        stats
            .vlog_optimize_compactions_queue
            .store(l4_len, Ordering::SeqCst);

        // If no full compactions are need, see if an optimize is needed
        if l4_compact_info.is_empty() {
            l4_compact_info = compaction_plan.plan_optimize();
            l4_len = if l4_compact_info.is_empty() { 0 } else { 1 };
            stats
                .vlog_optimize_compactions_queue
                .store(l4_len, Ordering::SeqCst);
        }

        // Update the level plan queue stats
        stats.vlog_compactions_queue[0].store(l1_len, Ordering::SeqCst);
        stats.vlog_compactions_queue[1].store(l2_len, Ordering::SeqCst);
        stats.vlog_compactions_queue[2].store(l3_len, Ordering::SeqCst);

        // Set the queue depths on the scheduler
        scheduler.set_depth(1, l1_len);
        scheduler.set_depth(2, l2_len);
        scheduler.set_depth(3, l3_len);
        scheduler.set_depth(4, l4_len);

        // Find the next compaction that can run and try to kick it off
        if let Some((level, runnable)) = scheduler.next() {
            if runnable {
                match level {
                    1 => {
                        // println!("====================== compact_vlog_lazy....1");
                        if Self::vlog_compact_hi_priority_level_lazy(
                            Arc::clone(compactor),
                            Arc::clone(vlog_inner),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l1_compact_info,
                            1,
                            false,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            // l1_groups.drain(..1);
                        } else {
                            // println!("====================== compact_vlog_lazy....1 failed");
                        }
                    }
                    2 => {
                        // println!("====================== compact_vlog_lazy....2");
                        if Self::vlog_compact_hi_priority_level_lazy(
                            Arc::clone(compactor),
                            Arc::clone(vlog_inner),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l2_compact_info,
                            2,
                            false,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            // l2_groups.drain(..1);
                            // println!("====================== compact_vlog_lazy....2 ok");
                        } else {
                            // println!("====================== compact_vlog_lazy....1 failed");
                        }
                    }
                    3 => {
                        // println!("====================== compact_vlog_lazy....3");
                        if Self::vlog_compact_lo_priority_level_lazy(
                            Arc::clone(compactor),
                            Arc::clone(vlog_inner),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l3_compact_info,
                            3,
                            true,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            // l3_groups.drain(..1);
                            // println!("====================== compact_vlog_lazy....3 ok");
                        } else {
                            // println!("====================== compact_vlog_lazy....3 failed");
                        }
                    }
                    4 => {
                        // println!("====================== compact_vlog_lazy....4");
                        if Self::vlog_compact_full_lazy(
                            Arc::clone(compactor),
                            Arc::clone(vlog_inner),
                            Arc::clone(compaction_plan),
                            compaction_limiter.clone(),
                            l4_compact_info,
                            Arc::clone(stats),
                            wg.clone(),
                        ) {
                            // l4_groups.drain(..1);
                            // println!("====================== compact_vlog_lazy....4 ok");
                        } else {
                            // println!("====================== compact_vlog_lazy....4 failed");
                        }
                    }
                    _ => {}
                }
            }
        }

        // Release all the plans we didn't start.
        compaction_plan.release(&l1_files);
        compaction_plan.release(&l2_files);
        compaction_plan.release(&l3_files);
        compaction_plan.release(&l4_files);
    }

    /// Kicks off compactions using the high priority policy. It returns
    /// true if the compaction was started
    fn vlog_compact_hi_priority_level_lazy(
        compactor: Arc<VLogCompactor>,
        vlog_inner: Arc<RwLock<VLogInner>>,
        compaction_plan: Arc<VLogLazyPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        vlog_compact_info: VLogCompactInfo,
        level: i64,
        fast: bool,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s = Self::vlog_compaction_strategy_lazy(
            // compaction_plan.compact_done.clone(),
            vlog_inner,
            &stats,
            compactor,
            vlog_compact_info,
            fast,
            level,
        );

        // Try hi priority limiter, otherwise steal a little from the low priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats.vlog_compactions_active[level as usize - 1].fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    s.apply(&compaction_plan);
                    // Release the files in the compaction plan
                    compaction_plan.release(&s.compact_info.files);

                    compaction_limiter.release();

                    stats.vlog_compactions_active[level as usize - 1]
                        .fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        // Return the unused plans
        false
    }

    /// Kicks off compactions using the lo priority policy. It returns
    /// the plans that were not able to be started
    fn vlog_compact_lo_priority_level_lazy(
        compactor: Arc<VLogCompactor>,
        vlog_inner: Arc<RwLock<VLogInner>>,
        compaction_plan: Arc<VLogLazyPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        vlog_compact_info: VLogCompactInfo,
        level: i64,
        fast: bool,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s = Self::vlog_compaction_strategy_lazy(
            // compaction_plan.compact_done.clone(),
            vlog_inner,
            &stats,
            compactor,
            vlog_compact_info,
            fast,
            level,
        );

        // Try the lo priority limiter, otherwise steal a little from the high priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats.vlog_compactions_active[level as usize - 1].fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    let need_to_rename = s.apply(&compaction_plan);
                    // Release the files in the compaction plan
                    compaction_plan.release(&s.compact_info.files);

                    compaction_limiter.release();

                    stats.vlog_compactions_active[level as usize - 1]
                        .fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        // Return the unused plans
        false
    }

    /// Kicks off full and optimize compactions using the lo priority policy. It returns
    /// the plans that were not able to be started.
    fn vlog_compact_full_lazy(
        compactor: Arc<VLogCompactor>,
        vlog_inner: Arc<RwLock<VLogInner>>,
        compaction_plan: Arc<VLogLazyPlanner>,
        compaction_limiter: Option<Arc<Fixed>>,
        vlog_compact_info: VLogCompactInfo,
        stats: Arc<EngineStatistics>,
        wg: WaitGroup,
    ) -> bool {
        let mut s = Self::vlog_full_compaction_strategy_lazy(
            vlog_inner,
            compactor,
            vlog_compact_info,
            false,
            &stats,
        );

        // Try the lo priority limiter, otherwise steal a little from the high priority if we can.
        if let Some(compaction_limiter) = compaction_limiter {
            if compaction_limiter.try_take() {
                stats
                    .vlog_full_compactions_active
                    .fetch_add(1, Ordering::SeqCst);

                wg.add(1);
                spawn_blocking_compact(move || {
                    s.apply(&compaction_plan);
                    // Release the files in the compaction plan
                    compaction_plan.release(&s.compact_info.files);

                    compaction_limiter.release();

                    stats
                        .vlog_full_compactions_active
                        .fetch_sub(1, Ordering::SeqCst);
                    wg.done();
                });

                return true;
            }
        }

        false
    }

    /// Returns a CompactionStrategy for the given level.
    /// It returns nil if there are no TSM files to compact.
    fn vlog_compaction_strategy_lazy(
        inner: Arc<RwLock<VLogInner>>,
        stats: &Arc<EngineStatistics>,
        compactor: Arc<VLogCompactor>,
        compact_info: VLogCompactInfo,
        fast: bool,
        level: i64,
    ) -> VLogLazyCompactionStrategy {
        VLogLazyCompactionStrategy {
            compact_info,
            fast,
            level,

            duration_stat: Arc::clone(&stats.vlog_compaction_duration[level as usize - 1]),
            active_stat: Arc::clone(&stats.vlog_compactions_active[level as usize - 1]),
            success_stat: Arc::clone(&stats.vlog_compactions[level as usize - 1]),
            error_stat: Arc::clone(&stats.vlog_compaction_errors[level as usize - 1]),

            compactor,

            inner,
        }
    }

    /// Returns a CompactionStrategy for higher level generations of TSM files.
    /// It returns nil if there are no TSM files to compact.
    fn vlog_full_compaction_strategy_lazy(
        // compact_done: WaitGroup,
        inner: Arc<RwLock<VLogInner>>,
        compactor: Arc<VLogCompactor>,
        compact_info: VLogCompactInfo,
        optimize: bool,
        stats: &Arc<EngineStatistics>,
    ) -> VLogLazyCompactionStrategy {
        if optimize {
            VLogLazyCompactionStrategy {
                compact_info,
                fast: optimize,
                level: 4,

                active_stat: Arc::clone(&stats.vlog_optimize_compactions_active),
                success_stat: Arc::clone(&stats.vlog_optimize_compactions),
                error_stat: Arc::clone(&stats.vlog_optimize_compaction_errors),
                duration_stat: Arc::clone(&stats.vlog_optimize_compaction_duration),

                compactor,
                inner,
            }
        } else {
            VLogLazyCompactionStrategy {
                compact_info,
                fast: optimize,
                level: 4,

                active_stat: Arc::clone(&stats.vlog_full_compactions_active),
                success_stat: Arc::clone(&stats.vlog_full_compactions),
                error_stat: Arc::clone(&stats.vlog_full_compaction_errors),
                duration_stat: Arc::clone(&stats.vlog_full_compaction_duration),

                compactor,
                inner,
            }
        }
    }

    // ////////////////////////////////////////////////////////////////
    // ////////////////////////////////////////////////////////////////
    // ////////////////////////////////////////////////////////////////
    // ////////////////////////////////////////////////////////////////

    /// Reads the WAL segment files and loads them into the cache.
    fn reload_cache(cache: &Cache, wal_path: &Path) -> Result<()> {
        let files = segment_file_names(wal_path).context(WALSnafu)?;
        let limit = cache.max_size();

        // Disable the max size during loading
        cache.set_max_size(0);

        let loader = CacheLoader::new(files);
        if let Err(e) = loader.load(cache) {
            cache.set_max_size(limit);
            return Err(Error::Cache { source: e });
        }

        Ok(())
    }

    /// Reads the VLog WAL segment files and loads them into the cache.
    fn reload_vlog_cache(cache: &Cache, wal_path: &Path) -> Result<()> {
        let files = vlog_segment_file_names(wal_path).context(WALSnafu)?;
        let mut names = vec![];
        for (_, mut fs) in files {
            names.append(&mut fs);
        }
        let limit = cache.max_size();

        // Disable the max size during loading
        cache.set_max_size(0);

        let loader = CacheLoader::new(names);
        if let Err(e) = loader.load(cache) {
            cache.set_max_size(limit);
            return Err(Error::Cache { source: e });
        }

        Ok(())
    }

    /// Reads the Index WAL segment files and loads them into the cache.
    fn reload_index_cache(cache: &IndexCache, index_wal_path: &Path) -> Result<()> {
        let files = segment_file_names(index_wal_path).context(WALSnafu)?;
        let limit = cache.max_size();

        // Disable the max size during loading
        cache.set_max_size(0);
        let loader = IndexCacheLoader::new(files);
        if let Err(e) = loader.load(cache) {
            cache.set_max_size(limit);
            return Err(Error::IndexCache { source: e });
        }

        Ok(())
    }

    /// Removes all temp files and dirs that exist on disk.  This is should only be run at startup to avoid
    /// removing tmp files that are still in use.
    fn cleanup(&self) -> Result<()> {
        if !Path::exists(&self.path) {
            return Ok(());
        }

        let all_files = std::fs::read_dir(self.path.as_path())?;

        for entry in all_files {
            let entry = entry?;
            // Check to see if there are any `.tmp` directories that were left over from failed shard snapshots
            let path = entry.path();
            if path.is_dir() {
                if let Some(ext) = path.extension() {
                    if ext == TMP_TSM_FILE_EXTENSION {
                        std::fs::remove_dir_all(self.path.join(path.file_name().unwrap()))?;
                    }
                }
            }
        }

        self.cleanup_temp_tsm_files()
    }

    fn cleanup_temp_tsm_files(&self) -> Result<()> {
        let _ = fs::read_dir(self.path.as_path())
            .context(IOSnafu {
                reason: "error getting compaction temp files".to_string(),
            })?
            .map(|entry| -> Result<()> {
                let path = entry.unwrap().path();
                match path.extension() {
                    Some(ext) => {
                        if ext == COMPACTION_TEMP_EXTENSION {
                            std::fs::remove_file(&path).context(IOSnafu {
                                reason: "error removing temp compaction files".to_string(),
                            })?;
                        }
                        Ok(())
                    }
                    _ => Ok(()),
                }
            });

        Ok(())
    }

    /// Returns a KeyCursor for the given key starting at time t.
    fn key_cursor(
        &self,
        key: &[u8],
        t: i64,
        ascending: bool,
    ) -> (KeyCursor, Option<VLogKeyCursor>) {
        let inner = self.inner.read();
        let c = FileStore::key_cursor(Arc::clone(&inner.file_store), key, t, ascending);
        let v = if self.vlog_enabled {
            let vlog_inner = inner.vlog_inner.as_ref().unwrap().read();

            let vlog_indexes = vlog_inner.vlog_index_cache.values_range(key, t, t);
            Some(VLogFileStore::vlog_key_cursor(
                Arc::clone(&vlog_inner.vlog_file_store),
                vlog_indexes,
                key,
                t,
                ascending,
            ))
        } else {
            None
        };

        (c, v)
    }

    // // //////////////////////////////////////////////////////////
    // // ///////////////////////// Iterator ///////////////////////
    // // //////////////////////////////////////////////////////////

    // agilor-cli query -tXXX -dmydb --format=column
    // "SELECT usage FROM cpu_usage WHERE "region"='beijing' AND "host"='server1' AND time >= '2021-10-01T00:00:00.00000000Z'"

    // CreateIterator returns an iterator for the measurement based on opt.
    // opt:
    // start_time:
    // end_time:
    // limit:
    // offst:
    // slimit:
    // soffset:
    // strip_name:
    // dedupe:
    // ascending:
    // condition:
    //            OP = AND
    //            LHS: OP = EQ
    //                 LHS: {Val="region", Type=Tag(7)}
    //                 RHS: {Val="beijing"}
    //            RHS: OP = EQ
    //                 LHS: {Val="host", Type=Tag(7)}
    //                 RHS: {Val="server1"}
    pub fn create_iterator(
        &self,
        measurement: &str,
        opt: Arc<IteratorOptions>,
    ) -> Result<Option<Box<dyn QueryIterator + Sync + Send>>> {
        // var_ref is used to build main cursor.
        let var_ref = if let Some(Expr::VarRef(vr)) = &opt.expr {
            Some(vr.clone())
        } else {
            None
        };

        // Check measurement exists.
        if !self
            .index
            .measurement_exists(measurement.as_bytes())
            .context(IndexSnafu)?
        {
            return Ok(None);
        }

        let index_set =
            index::IndexSet::new(Arc::clone(&self.index), Arc::clone(&self.sfile), None);
        let mut tag_sets = index_set
            .tag_sets(Arc::clone(&self.sfile), measurement.as_bytes(), &opt)
            .context(IndexSetSnafu)?;

        // Reverse the tag sets if we are ordering by descending.
        if !opt.ascending {
            for t in tag_sets.iter_mut() {
                t.reverse();
            }
        }

        let (cache, fieldset, file_store) = {
            let inner = self.inner.read();
            (
                Arc::clone(&inner.cache),
                Arc::clone(&self.fieldset),
                Arc::clone(&inner.file_store),
                // inner.vlog_index_cache.clone(),
                // inner.vlog_file_store.clone(),
            )
        };

        // FIXME:
        // ref, _ := opt.Expr.(*VarRef)
        // Expr:       query IR VarRef {val: "value", typ: UNKNOWN}

        // Calculate tag sets and apply SLIMIT/SOFFSET.
        let tag_sets = index::limit_tag_sets(tag_sets, opt.slimit, opt.soffset);

        // FIXME:
        // ///////////////////////////////////////////////////
        // //Add series keys to lru_series_keys in index  ///
        // Look up fields for measurement.
        // let mf = fieldset.fields_by_string(measurement).unwrap();
        // // Find individual field.
        // let mut series_keys_with_field_key = vec![];
        // if let Some(vr) = &var_ref {
        //     if let Some(f) = mf.field(&vr.name) {
        //         for ts in tag_sets.iter() {
        //             for series_key in ts.series_keys.iter() {
        //                 let skf = series_key.clone() + "#!~#" + &f.name;
        //                 series_keys_with_field_key.push(skf);
        //             }
        //         }
        //     }
        // }

        // Add series keys to lru_series_keys in index.
        // self.index
        //     .add_lru_series_keys(series_keys_with_field_key.as_slice());
        // ///////////////////////////////////////////////////
        // ///////////////////////////////////////////////////

        let mut itrs = vec![];
        if let Err(e) = (|| {
            for t in tag_sets.iter() {
                let cache = Arc::clone(&cache);
                let fieldset = Arc::clone(&fieldset);
                let file_store = Arc::clone(&file_store);
                // [Integer/Unsigned/Bool/Float/String]Iter
                let mut inputs = self.create_tag_set_iters(
                    &measurement,
                    cache,
                    fieldset,
                    file_store,
                    // vlog_index_cache,
                    // vlog_file_store,
                    var_ref.clone(),
                    t,
                    &opt,
                )?;
                if inputs.is_empty() {
                    continue;
                }

                // FIXME:
                // If we have a LIMIT or OFFSET and the grouping of the outer query
                // is different than the current grouping, we need to perform the
                // limit on each of the individual series keys instead to improve
                // performance.
                // if (opt.limit > 0 || opt.offset > 0) && len(opt.Dimensions) != len(opt.GroupBy) {

                inputs = if (opt.limit > 0 || opt.offset > 0)
                    && opt.dimensions.len() != opt.group_by.len()
                {
                    let mut limit_inputs = vec![];
                    for input in inputs {
                        // [Integer/Unsigned/Float/Bool/String]LimitIter
                        limit_inputs
                            .push(iterator::new_limit_iter(input.into_any(), Arc::clone(&opt)));
                    }
                    limit_inputs
                } else {
                    inputs
                };

                // inputs are:
                // [Integer/Unsigned/Float/Bool/String]Iter or
                // [Integer/Unsigned/Float/Bool/String]LimitIter
                let itr = {
                    let itrs = query_iterator::Iterators(inputs);
                    // after merge:###### inputs[0].type
                    // [Integer/Unsigned/Float/Bool/String]SortedMergeIter or
                    // [Integer/Unsigned/Float/Bool/String]MergeIter or
                    // [Integer/Unsigned/Float/Bool/String]InterruptIter
                    itrs.merge(Arc::clone(&opt))
                    // match merged_itr.merge(opt) {
                    //     Ok(itr) => itr,
                    //     Err(e) => {
                    //         let inputs = merged_itr.into_inner();
                    //         query_iterator::Iterators(inputs).close();
                    //         return Err(Error::QueryIterator { source: e });
                    //     }
                    // }
                };
                if let Some(itr) = itr {
                    // Apply a limit on the merged iterator.
                    let itr = if opt.limit > 0 && opt.offset > 0 {
                        if opt.dimensions.len() == opt.group_by.len() {
                            // When the final dimensions and the current grouping are
                            // the same, we will only produce one series so we can use
                            // the faster limit iterator.
                            iterator::new_limit_iter(itr.into_any(), Arc::clone(&opt))
                        } else {
                            // When the dimensions are different than the current
                            // grouping, we need to account for the possibility there
                            // will be multiple series. The limit iterator in the
                            // ql package handles that scenario.
                            query_iterator::new_limit_iter(itr.into_any(), Arc::clone(&opt))
                        }
                    } else {
                        itr
                    };
                    // itr:
                    // [Integer/Unsigned/Float/Bool/String]SortedMergeIter or
                    // [Integer/Unsigned/Float/Bool/String]MergeIter or
                    // [Integer/Unsigned/Float/Bool/String]InterruptIter
                    // [Integer/Unsigned/Float/Bool/String]LimitIter
                    itrs.push(itr);
                }
            }
            Ok(())
        })() {
            query_iterator::Iterators(itrs).close();
            return Err(e);
        };

        // Ok(itrs)

        let itrs = query_iterator::Iterators(itrs);
        Ok(itrs.merge(opt))
    }

    /// Creates a set of iterators for a tagset.
    fn create_tag_set_iters(
        &self,
        name: &str,
        cache: Arc<Cache>,
        fieldset: Arc<MeasurementFieldSet>,
        file_store: Arc<FileStore>,
        // vlog_index_cache: Option<Arc<IndexCache>>,
        // vlog_file_store: Option<Arc<FileStore>>,
        var_ref: Option<VarRef>,
        t: &index::TagSet,
        opt: &Arc<IteratorOptions>,
    ) -> Result<Vec<Box<dyn QueryIterator + Sync + Send>>> {
        // Set parallelism by number of logical cpus.
        let mut parallelism = num_cpus::get();
        if parallelism > t.series_keys.len() {
            parallelism = t.series_keys.len();
        }

        // Create series key groupings w/ return error.
        #[derive(Default)]
        struct Group {
            keys: Vec<String>,
            itrs: Vec<Box<dyn QueryIterator + Sync + Send>>,
            err: Option<Error>,
        }

        let mut groups = vec![];
        // Group series keys.
        let n = t.series_keys.len() / parallelism;
        for i in 0..parallelism {
            if i < parallelism - 1 {
                groups.push(Arc::new(Mutex::new(Group {
                    keys: t.series_keys[i * n..(i + 1) * n].to_vec(),
                    itrs: vec![],
                    err: None,
                })));
            } else {
                groups.push(Arc::new(Mutex::new(Group {
                    keys: t.series_keys[i * n..].to_vec(),
                    itrs: vec![],
                    err: None,
                })));
            }
        }

        let vlog_inner = self.inner.read().vlog_inner.clone();
        // Read series groups in parallel.
        let wg = WaitGroup::new();
        for group in groups.iter() {
            let cache = Arc::clone(&cache);
            let fieldset = Arc::clone(&fieldset);
            let file_store = Arc::clone(&file_store);
            let vlog_inner = vlog_inner.clone();

            let var_ref = var_ref.clone();

            let name = name.to_string();
            let opt = Arc::clone(&opt);
            let group = Arc::clone(group);
            let wg = wg.clone();
            wg.add(1);
            spawn_blocking_global(move || {
                {
                    let mut group = group.lock();
                    match Self::create_tag_set_group_iters(
                        vlog_inner,
                        cache,
                        fieldset,
                        file_store,
                        // vlog_index_cache,
                        // vlog_file_store,
                        var_ref,
                        &name,
                        &group.keys,
                        opt,
                    ) {
                        Ok(itrs) => {
                            group.itrs = itrs;
                        }
                        Err(e) => {
                            group.err = Some(e);
                        }
                    }
                }

                drop(group); // must drop before done to ensure that all tasks release Arc before wg.done (notify)
                wg.done();
            });
        }
        wg.wait();

        // Determine total number of iterators so we can allocate only once.
        let mut itr_n = 0;
        for group in groups.iter() {
            itr_n += group.lock().itrs.len();
        }

        // Combine all iterators together and check for errors.
        let mut err: Option<Error> = None;
        let mut itrs = Vec::with_capacity(itr_n);
        for group in groups {
            let mut group = Arc::into_inner(group).unwrap().into_inner();
            if let Some(e) = group.err {
                err = Some(e);
            } else {
                // IntegerIter/UnsignedIter/FloatIter/BoolIter/StringIter
                itrs.append(&mut group.itrs);
            }
        }

        // If an error occurred, make sure we close all created iterators.
        if err.is_some() {
            for mut itr in itrs {
                itr.close();
            }
            return Err(err.unwrap());
        }

        Ok(itrs)
    }

    /// Creates a set of iterators for a subset of a tagset's series.
    fn create_tag_set_group_iters(
        vlog_inner: Option<Arc<RwLock<VLogInner>>>,
        cache: Arc<Cache>,
        fieldset: Arc<MeasurementFieldSet>,
        file_store: Arc<FileStore>,
        // vlog_index_cache: Option<Arc<IndexCache>>,
        // vlog_file_store: Option<Arc<FileStore>>,
        var_ref: Option<VarRef>,
        name: &str,
        series_keys: &[String],
        opt: Arc<IteratorOptions>,
    ) -> Result<Vec<Box<dyn QueryIterator + Sync + Send>>> {
        let mut itrs = vec![];
        for series_key in series_keys {
            // IntegerIter/UnsignedIter/FloatIter/BoolIter/StringIter
            let itr = Self::create_var_ref_series_iter(
                vlog_inner.clone(),
                &cache,
                &fieldset,
                &file_store,
                // &vlog_index_cache,
                // &vlog_file_store,
                &var_ref,
                name,
                &series_key,
                &opt,
            )?;
            if itr.is_none() {
                continue;
            }

            itrs.push(itr.unwrap());

            // Abort if the query was killed
            // FIXME: opt.interrupt should Option<T>, if opt.interrupt is None, then Iterators(itrs).close() and return
            if let Some(ref interrupt) = opt.interrupt {
                // select! {
                //     recv(interrupt.receiver()) -> _ =>  {
                //         query_iterator::Iterators(itrs).close();
                //         return Err(Error::ExecuteQuery { source: ql::query::executor::Error::QueryInterrupted });
                //     },
                //    default => {},
                // }
                if interrupt.is_cancelled() {
                    query_iterator::Iterators(itrs).close();
                    return Err(Error::ExecuteQuery {
                        source: ql::query::executor::Error::QueryInterrupted,
                    });
                }
            }

            // Enforce series limit at creation time.
            if opt.max_series_n > 0 && itrs.len() as i64 > opt.max_series_n {
                let itrs_len = itrs.len();
                query_iterator::Iterators(itrs).close();
                return Err(Error::StringErr {
                    reason: format!(
                        "max-select-series limit exceeded: ({}/{})",
                        itrs_len, opt.max_series_n
                    ),
                });
            }
        }

        Ok(itrs)
    }

    /// Creates an iterator for a variable reference for a series.
    // fn create_var_ref_series_iter(cache: &Arc<Cache>, fieldset: &Arc<MeasurementFieldSet>, file_store: &Arc<FileStore>, var_ref: &Option<query_iterator::VarRef>, name: &str, series_key: &str, opt: &IteratorOptions) -> Result<Option<iterator::Iter>> {
    fn create_var_ref_series_iter(
        vlog_inner: Option<Arc<RwLock<VLogInner>>>,
        cache: &Arc<Cache>,
        fieldset: &Arc<MeasurementFieldSet>,
        file_store: &Arc<FileStore>,
        var_ref: &Option<VarRef>,
        name: &str,
        series_key: &str,
        opt: &Arc<IteratorOptions>,
    ) -> Result<Option<Box<dyn QueryIterator + Sync + Send>>> {
        let mut name = name;
        let (_, tfs) = models::points::parse_key(series_key.as_bytes());
        let tags = query_point::Tags::new(tfs.map());

        // Build main cursor.
        let mut main_cur = None;
        if let Some(var_ref) = var_ref {
            main_cur = Self::build_cursor(
                vlog_inner.clone(),
                cache,
                fieldset,
                file_store,
                name,
                series_key,
                tfs.clone(),
                var_ref,
                &opt,
            );
            // If the field doesn't exist then don't build an iterator.
            if main_cur.is_none() {
                return Ok(None);
            }
        }

        // Build auxiliary cursors.
        // Tag values should be returned if the field doesn't exist.
        let mut aux: Vec<Box<dyn CursorAt + Sync + Send>> = vec![];
        if !opt.aux.is_empty() {
            for var_ref in opt.aux.iter() {
                // Create cursor from field if a tag wasn't requested.
                if let Some(data_type) = var_ref.data_type
                    && !matches!(data_type, VarRefDataType::Tag)
                {
                    let cur = Self::build_cursor(
                        vlog_inner.clone(),
                        cache,
                        fieldset,
                        file_store,
                        name,
                        series_key,
                        tfs.clone(),
                        var_ref,
                        opt,
                    );
                    if cur.is_some() {
                        aux.push(Box::new(BufCursor::new(cur, opt.ascending)));
                        continue;
                    }

                    // 1) fieldset has no fields for the measurement;
                    // 2) measurementfields has no filed for the fieldvalue
                    // If a field was requested, use a nil cursor of the requested type.
                    match data_type {
                        VarRefDataType::Float | VarRefDataType::AnyField => {
                            aux.push(Box::new(NoneFloatLiteralValueCursor::default()));
                            continue;
                        }
                        VarRefDataType::Integer => {
                            aux.push(Box::new(NoneIntegerLiteralValueCursor::default()));
                            continue;
                        }
                        VarRefDataType::Unsigned => {
                            aux.push(Box::new(NoneUnsignedLiteralValueCursor::default()));
                            continue;
                        }
                        VarRefDataType::Boolean => {
                            aux.push(Box::new(NoneBoolLiteralValueCursor::default()));
                            continue;
                        }
                        VarRefDataType::String => {
                            aux.push(Box::new(NoneStringLiteralValueCursor::default()));
                            continue;
                        }
                        _ => {}
                    }
                }

                // If field doesn't exist, use the tag value.
                match tags.value(&var_ref.name) {
                    Some(v) => aux.push(Box::new(LiteralValueCursor::new(Val::String(v)))),
                    None => {
                        // However, if the tag value is blank then return a None.
                        aux.push(Box::new(NoneStringLiteralValueCursor::default()));
                    }
                }
            }
        }

        // Remove _tagKey condition field.
        // We can't seach on it because we can't join it to _tagValue based on time.
        // if varRefSliceContains(conditionFields, "_tagKey") {
        //     conditionFields = varRefSliceRemove(conditionFields, "_tagKey")

        //     // Remove _tagKey conditional references from iterator.
        //     itrOpt.Condition = agilorql.RewriteExpr(agilorql.CloneExpr(itrOpt.Condition), func(expr agilorql.Expr) agilorql.Expr {
        //         switch expr := expr.(type) {
        //         case *agilorql.BinaryExpr:
        //             if ref, ok := expr.LHS.(*agilorql.VarRef); ok && ref.Val == "_tagKey" {
        //                 return &agilorql.BooleanLiteral{Val: true}
        //             }
        //             if ref, ok := expr.RHS.(*agilorql.VarRef); ok && ref.Val == "_tagKey" {
        //                 return &agilorql.BooleanLiteral{Val: true}
        //             }
        //         }
        //         return expr
        //     })
        // }

        // TODO: implement me
        // Build conditional field cursors.
        // If a conditional field doesn't exist then ignore the series.
        // var conds []cursorAt
        // if len(conditionFields) > 0 {
        //     conds = make([]cursorAt, len(conditionFields))
        //     for i, ref := range conditionFields {
        //         // Create cursor from field if a tag wasn't requested.
        //         if ref.Type != agilorql.Tag {
        //             cur := e.buildCursor(ctx, name, seriesKey, tfs, &ref, opt)
        //             if cur != nil {
        //                 // if condCounter != nil {
        //                 // 	condCounter.Add(1)
        //                 // }
        //                 conds[i] = newBufCursor(cur, opt.Ascending)
        //                 continue
        //             }

        //             // If a field was requested, use a nil cursor of the requested type.
        //             switch ref.Type {
        //             case agilorql.Float, agilorql.AnyField:
        //                 conds[i] = nilFloatLiteralValueCursor
        //                 continue
        //             case agilorql.Integer:
        //                 conds[i] = nilIntegerLiteralValueCursor
        //                 continue
        //             case agilorql.Unsigned:
        //                 conds[i] = nilUnsignedLiteralValueCursor
        //                 continue
        //             case agilorql.String:
        //                 conds[i] = nilStringLiteralValueCursor
        //                 continue
        //             case agilorql.Boolean:
        //                 conds[i] = nilBooleanLiteralValueCursor
        //                 continue
        //             }
        //         }

        //         // If field doesn't exist, use the tag value.
        //         if v := tags.Value(ref.Val); v == "" {
        //             // However, if the tag value is blank then return a null.
        //             conds[i] = nilStringLiteralValueCursor
        //         } else {
        //             conds[i] = &literalValueCursor{value: v}
        //         }
        //     }
        // }
        // condNames := agilorql.VarRefs(conditionFields).Strings()

        // Limit tags to only the dimensions selected.
        let dimensions = opt.get_dimensions();
        let tags = tags.subset(&dimensions);

        // If it's only auxiliary fields then it doesn't matter what type of iterator we use.
        if var_ref.is_none() {
            if opt.strip_name {
                name = "";
            }
            // TODO: implement me: add conds to FloatIter
            // return Ok(Some(iterator::Iter::FloatIter(FloatIter::new(name.to_string(), tags, opt.clone(), None, aux))));
            return Ok(Some(Box::new(FloatIter::new(
                name.to_string(),
                tags,
                Arc::clone(&opt),
                None, // var_ref is none, so the main cursor is none, we just pass the aux cursor.
                aux,
            ))));
        }

        // Remove name if requested.
        if opt.strip_name {
            name = "";
        }

        // FIXME: we donot need to check if main_cur is None
        if let Some(cur) = main_cur {
            match cur {
                Cursor::IntegerCursor(c) => {
                    return Ok(Some(Box::new(IntegerIter::new(
                        name.to_string(),
                        tags,
                        Arc::clone(opt),
                        Some(c),
                        aux,
                    ))));
                }
                Cursor::UnsignedCursor(c) => {
                    return Ok(Some(Box::new(UnsignedIter::new(
                        name.to_string(),
                        tags,
                        Arc::clone(opt),
                        Some(c),
                        aux,
                    ))));
                }
                Cursor::FloatCursor(c) => {
                    return Ok(Some(Box::new(FloatIter::new(
                        name.to_string(),
                        tags,
                        Arc::clone(opt),
                        Some(c),
                        aux,
                    ))));
                }
                Cursor::BoolCursor(c) => {
                    return Ok(Some(Box::new(BoolIter::new(
                        name.to_string(),
                        tags,
                        Arc::clone(opt),
                        Some(c),
                        aux,
                    ))));
                }
                Cursor::StringCursor(c) => {
                    return Ok(Some(Box::new(StringIter::new(
                        name.to_string(),
                        tags,
                        Arc::clone(opt),
                        Some(c),
                        aux,
                    ))));
                }
            }
        }

        Ok(None)
    }

    /// Creates an untyped cursor for a field.
    fn build_cursor(
        vlog_inner: Option<Arc<RwLock<VLogInner>>>,
        cache: &Arc<Cache>,
        fieldset: &Arc<MeasurementFieldSet>,
        file_store: &Arc<FileStore>,
        measurement: &str,
        series_key: &str,
        tags: models::Tags,
        var_ref: &VarRef,
        opt: &Arc<IteratorOptions>,
    ) -> Option<Cursor> {
        // Check if this is a system field cursor.
        // switch ref.Val {
        // case "_name":
        //     return &stringSliceCursor{values: []string{measurement}}
        // case "_tagKey":
        //     return &stringSliceCursor{values: tags.Keys()}
        // case "_tagValue":
        //     return &stringSliceCursor{values: matchTagValues(tags, opt.Condition)}
        // case "_seriesKey":
        //     return &stringSliceCursor{values: []string{seriesKey}}
        // }

        // Look up fields for measurement.
        let mf = fieldset.fields_by_string(measurement)?;

        // Check for system field for field keys.
        // if ref.Val == "_fieldKey" {
        //     return &stringSliceCursor{values: mf.FieldKeys()}
        // }

        // Find individual field.
        let f = mf.field(&var_ref.name)?;

        // Check if we need to perform a cast. Performing a cast in the
        // engine (if it is possible) is much more efficient than an automatic cast.
        if let Some(typ) = var_ref.data_type {
            if !(matches!(typ, VarRefDataType::UnKnown | VarRefDataType::AnyField)
                || typ == VarRefDataType::from_u8(f.typ).unwrap())
            {
                match typ {
                    VarRefDataType::Integer => match f.typ {
                        ql::FLOAT => {
                            let cur = build_float_cursor(
                                cache,
                                Arc::clone(file_store),
                                vlog_inner,
                                measurement,
                                series_key,
                                &var_ref.name,
                                opt,
                            );
                            return Some(Cursor::FloatCursor(cur));
                        }
                        ql::UNSIGNED => {
                            let cur = build_unsigned_cursor(
                                cache,
                                Arc::clone(file_store),
                                vlog_inner,
                                measurement,
                                series_key,
                                &var_ref.name,
                                opt,
                            );
                            return Some(Cursor::UnsignedCursor(cur));
                        }
                        _ => {}
                    },
                    VarRefDataType::Unsigned => match f.typ {
                        ql::FLOAT => {
                            let cur = build_float_cursor(
                                cache,
                                Arc::clone(file_store),
                                vlog_inner,
                                measurement,
                                series_key,
                                &var_ref.name,
                                opt,
                            );
                            return Some(Cursor::FloatCursor(cur));
                        }
                        ql::INTEGER => {
                            let cur = build_integer_cursor(
                                cache,
                                Arc::clone(file_store),
                                vlog_inner,
                                measurement,
                                series_key,
                                &var_ref.name,
                                opt,
                            );
                            return Some(Cursor::IntegerCursor(cur));
                        }
                        _ => {}
                    },
                    VarRefDataType::Float => match f.typ {
                        ql::INTEGER => {
                            let cur = build_integer_cursor(
                                cache,
                                Arc::clone(file_store),
                                vlog_inner,
                                measurement,
                                series_key,
                                &var_ref.name,
                                opt,
                            );
                            return Some(Cursor::IntegerCursor(cur));
                        }
                        ql::UNSIGNED => {
                            let cur = build_unsigned_cursor(
                                cache,
                                Arc::clone(file_store),
                                vlog_inner,
                                measurement,
                                series_key,
                                &var_ref.name,
                                opt,
                            );
                            return Some(Cursor::UnsignedCursor(cur));
                        }
                        _ => {}
                    },
                    _ => return None,
                }
            }
        }

        // Return appropriate cursor based on type.
        match f.typ {
            ql::INTEGER => {
                let cur = build_integer_cursor(
                    cache,
                    Arc::clone(file_store),
                    vlog_inner,
                    measurement,
                    series_key,
                    &var_ref.name,
                    opt,
                );
                Some(Cursor::IntegerCursor(cur))
            }
            ql::UNSIGNED => {
                let cur = build_unsigned_cursor(
                    cache,
                    Arc::clone(file_store),
                    vlog_inner,
                    measurement,
                    series_key,
                    &var_ref.name,
                    opt,
                );
                Some(Cursor::UnsignedCursor(cur))
            }
            ql::FLOAT => {
                let cur = build_float_cursor(
                    cache,
                    Arc::clone(file_store),
                    vlog_inner,
                    measurement,
                    series_key,
                    &var_ref.name,
                    opt,
                );
                Some(Cursor::FloatCursor(cur))
            }
            ql::BOOL => {
                let cur = build_bool_cursor(
                    cache,
                    Arc::clone(file_store),
                    vlog_inner,
                    measurement,
                    series_key,
                    &var_ref.name,
                    opt,
                );
                Some(Cursor::BoolCursor(cur))
            }
            ql::STRING => {
                let cur = build_string_cursor(
                    cache,
                    Arc::clone(file_store),
                    vlog_inner,
                    measurement,
                    series_key,
                    &var_ref.name,
                    opt,
                );
                Some(Cursor::StringCursor(cur))
            }
            _ => panic!("unreachable"),
        }
    }

    // IteratorCost produces the cost of an iterator.
    // 解析和规划查询，然后打印a summary of estimated costs。 许多 SQL 引擎使用 EXPLAIN 语句
    // 显示join order、join algorithms以及predicate and expression pushdown (谓词和表达式下推)。
    //  由于 QL 不支持joins，因此 QL 查询的成本通常是访问的the total series accessed、
    // iterator accesses to a TSM file次数以及the number of TSM blocks that need to be scanned
    // 的“函数”。
    // The elements of EXPLAIN query plan include:

    // expression
    // auxiliary fields
    // number of shards
    // number of series
    // cached values
    // number of files
    // number of blocks
    // size of blocks
    pub fn iterator_cost(
        &self,
        measurement: String,
        opt: Arc<IteratorOptions>,
    ) -> Result<query_iterator::IteratorCost> {
        todo!("implement me");
    }

    /// Returns FieldType for a series.  If the series does not exist, ErrUnknownFieldType is returned.
    pub fn field_type(&self, series: &[u8]) -> Result<FieldType> {
        let inner = self.inner.read();

        if let Ok(typ) = inner.cache.series_type(series) {
            return Ok(typ);
        }

        let typ = inner
            .file_store
            .value_type(series)
            .context(FileStoreSnafu)?;
        match typ {
            BLOCK_INTEGER => Ok(INTEGER),
            BLOCK_UNSIGNED => Ok(UNSIGNED),
            BLOCK_FLOAT64 => Ok(FLOAT),
            BLOCK_BOOL => Ok(BOOL),
            BLOCK_STRING => Ok(STRING),
            _ => Err(Error::ErrUnknownFieldType),
        }
    }

    fn series_cost(
        &self,
        series_key: &str,
        field: &str,
        tmin: i64,
        tmax: i64,
    ) -> query_iterator::IteratorCost {
        let key = series_field_key_bytes(series_key, field);
        let inner = self.inner.read();
        let mut c = inner.file_store.cost(&key, tmin, tmax);

        // Retrieve the range of values within the cache.
        let mut cache_values = inner.cache.values(&key);
        cache_values.include(tmin, tmax);
        c.cached_values = cache_values.len() as i64;

        c
    }

    // TODO: add reindex vlog_index_wal
    /// When open a shard, if index path is not exist, we should reindex the index.
    pub fn reindex(&self) -> Result<()> {
        let mut keys = vec![vec![]; Self::REINDEX_BATCH_SIZE];
        let mut series_keys = vec![vec![]; Self::REINDEX_BATCH_SIZE];
        let mut names = vec![vec![]; Self::REINDEX_BATCH_SIZE];
        let mut tags = vec![Tags::default(); Self::REINDEX_BATCH_SIZE];

        let inner = self.inner.read();
        let mut n = 0;

        // Index data stored in TSM files.
        inner
            .file_store
            .walk_keys(&[], |key, _| {
                Self::reindex_key(
                    Arc::clone(&self.index),
                    key,
                    &mut n,
                    &mut keys,
                    &mut series_keys,
                    &mut names,
                    &mut tags,
                )
            })
            .context(IndexSnafu)?;

        // Index data stored in VLog files.
        if self.vlog_enabled {
            let vlog_file_store = &inner.vlog_inner.as_ref().unwrap().read().vlog_file_store;

            vlog_file_store
                .walk_keys(&[], |key, _| {
                    Self::reindex_key(
                        Arc::clone(&self.index),
                        key,
                        &mut n,
                        &mut keys,
                        &mut series_keys,
                        &mut names,
                        &mut tags,
                    )
                })
                .context(IndexSnafu)?;
        }

        // Make sure all TSM data is indexed.
        Self::reindex_batch(
            Arc::clone(&self.index),
            &mut n,
            &mut keys,
            &mut series_keys,
            &mut names,
            &mut tags,
        )
        .context(IndexSnafu)?;

        if !self.wal_enabled {
            // All done.
            return Ok(());
        }

        // Reindex data stored in the WAL cache.
        for key in inner.cache.keys() {
            Self::reindex_key(
                Arc::clone(&self.index),
                key,
                &mut n,
                &mut keys,
                &mut series_keys,
                &mut names,
                &mut tags,
            )
            .context(IndexSnafu)?;
        }

        // Make sure all WAL data is indexed.
        Self::reindex_batch(
            Arc::clone(&self.index),
            &mut n,
            &mut keys,
            &mut series_keys,
            &mut names,
            &mut tags,
        )
        .context(IndexSnafu)
    }

    fn reindex_batch(
        index: Arc<Index>,
        n: &mut usize,
        keys: &mut [Vec<u8>],
        series_keys: &mut [Vec<u8>],
        names: &mut [Vec<u8>],
        tags: &mut [Tags],
    ) -> index::tsi1::index::Result<()> {
        if *n == 0 {
            return Ok(());
        }

        for (i, key) in keys[..*n].iter().enumerate() {
            let (series_key, _) = series_and_file_form_composite_key(key);
            series_keys[i] = series_key.to_vec();

            let (name, tag) = models::points::parse_key_bytes(&series_keys[i]);
            names[i] = name;
            tags[i] = tag;
        }

        let keys = keys[..*n]
            .iter()
            .map(|k| k.as_slice())
            .collect::<Vec<&[u8]>>();
        index.create_series_list_if_not_exists(
            keys.as_slice(),
            names[..*n].to_vec(),
            tags[..*n].to_vec(),
        )?;

        *n = 0;

        Ok(())
    }

    fn reindex_key(
        index: Arc<Index>,
        key: Vec<u8>,
        n: &mut usize,
        keys: &mut [Vec<u8>],
        series_keys: &mut [Vec<u8>],
        names: &mut [Vec<u8>],
        tags: &mut [Tags],
    ) -> index::tsi1::index::Result<()> {
        keys[*n] = key;
        *n += 1;

        if *n < Self::REINDEX_BATCH_SIZE {
            return Ok(());
        }

        Self::reindex_batch(index, n, keys, series_keys, names, tags)
    }
}

// //////////////////////////////////////
// ///// engine.generation /////////
// //////////////////////////////////////

/// Creates a cursor for a integer field.
fn build_integer_cursor(
    cache: &Arc<Cache>,
    file_store: Arc<FileStore>,
    vlog_inner: Option<Arc<RwLock<VLogInner>>>,
    measurement: &str,
    series_key: &str,
    field: &str,
    opt: &IteratorOptions,
) -> IntegerCursor {
    let key = series_field_key_bytes(series_key, field);
    let cache_values = cache.values(&key);
    let key_cursor = FileStore::key_cursor(file_store, &key, opt.seek_time(), opt.ascending);
    let vlog_key_cursor = if opt.vlog_enabled {
        let vlog_inner = vlog_inner.unwrap();
        let vlog_inner = vlog_inner.read();
        let vlog_indexes =
            vlog_inner
                .vlog_index_cache
                .values_range(&key, opt.start_time, opt.end_time);
        Some(VLogFileStore::vlog_key_cursor(
            Arc::clone(&vlog_inner.vlog_file_store),
            vlog_indexes,
            &key,
            opt.seek_time(),
            opt.ascending,
        ))
    } else {
        None
    };

    match opt.ascending {
        true => IntegerCursor::IntegerAscendingCursor(IntegerAscendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
        false => IntegerCursor::IntegerDescendingCursor(IntegerDescendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
    }
}
/// Creates a cursor for a unsigned field.
fn build_unsigned_cursor(
    cache: &Arc<Cache>,
    file_store: Arc<FileStore>,
    vlog_inner: Option<Arc<RwLock<VLogInner>>>,
    measurement: &str,
    series_key: &str,
    field: &str,
    opt: &IteratorOptions,
) -> UnsignedCursor {
    let key = series_field_key_bytes(series_key, field);
    let cache_values = cache.values(&key);
    let key_cursor = FileStore::key_cursor(file_store, &key, opt.seek_time(), opt.ascending);
    let vlog_key_cursor = if opt.vlog_enabled {
        let vlog_inner = vlog_inner.unwrap();
        let vlog_inner = vlog_inner.read();
        let vlog_indexes =
            vlog_inner
                .vlog_index_cache
                .values_range(&key, opt.start_time, opt.end_time);
        Some(VLogFileStore::vlog_key_cursor(
            Arc::clone(&vlog_inner.vlog_file_store),
            vlog_indexes,
            &key,
            opt.seek_time(),
            opt.ascending,
        ))
    } else {
        None
    };

    match opt.ascending {
        true => UnsignedCursor::UnsignedAscendingCursor(UnsignedAscendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
        false => UnsignedCursor::UnsignedDescendingCursor(UnsignedDescendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
    }
}

/// Creates a cursor for a float field.
fn build_float_cursor(
    cache: &Arc<Cache>,
    file_store: Arc<FileStore>,
    vlog_inner: Option<Arc<RwLock<VLogInner>>>,
    measurement: &str,
    series_key: &str,
    field: &str,
    opt: &IteratorOptions,
) -> FloatCursor {
    let key = series_field_key_bytes(series_key, field);
    let cache_values = cache.values(&key);
    let key_cursor = FileStore::key_cursor(file_store, &key, opt.seek_time(), opt.ascending);
    let vlog_key_cursor = if opt.vlog_enabled {
        let vlog_inner = vlog_inner.unwrap();
        let vlog_inner = vlog_inner.read();
        let vlog_indexes =
            vlog_inner
                .vlog_index_cache
                .values_range(&key, opt.start_time, opt.end_time);
        Some(VLogFileStore::vlog_key_cursor(
            Arc::clone(&vlog_inner.vlog_file_store),
            vlog_indexes,
            &key,
            opt.seek_time(),
            opt.ascending,
        ))
    } else {
        None
    };

    match opt.ascending {
        true => FloatCursor::FloatAscendingCursor(FloatAscendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
        false => FloatCursor::FloatDescendingCursor(FloatDescendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
    }
}

/// Creates a cursor for a bool field.
fn build_bool_cursor(
    cache: &Arc<Cache>,
    file_store: Arc<FileStore>,
    vlog_inner: Option<Arc<RwLock<VLogInner>>>,
    measurement: &str,
    series_key: &str,
    field: &str,
    opt: &IteratorOptions,
) -> BoolCursor {
    let key = series_field_key_bytes(series_key, field);
    let cache_values = cache.values(&key);
    let key_cursor = FileStore::key_cursor(file_store, &key, opt.seek_time(), opt.ascending);
    let vlog_key_cursor = if opt.vlog_enabled {
        let vlog_inner = vlog_inner.unwrap();
        let vlog_inner = vlog_inner.read();
        let vlog_indexes =
            vlog_inner
                .vlog_index_cache
                .values_range(&key, opt.start_time, opt.end_time);
        Some(VLogFileStore::vlog_key_cursor(
            Arc::clone(&vlog_inner.vlog_file_store),
            vlog_indexes,
            &key,
            opt.seek_time(),
            opt.ascending,
        ))
    } else {
        None
    };

    match opt.ascending {
        true => BoolCursor::BoolAscendingCursor(BoolAscendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
        false => BoolCursor::BoolDescendingCursor(BoolDescendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
    }
}

/// Creates a cursor for a string field.
fn build_string_cursor(
    cache: &Arc<Cache>,
    file_store: Arc<FileStore>,
    vlog_inner: Option<Arc<RwLock<VLogInner>>>,
    measurement: &str,
    series_key: &str,
    field: &str,
    opt: &IteratorOptions,
) -> StringCursor {
    let key = series_field_key_bytes(series_key, field);
    let cache_values = cache.values(&key);
    let key_cursor = FileStore::key_cursor(file_store, &key, opt.seek_time(), opt.ascending);
    let vlog_key_cursor = if opt.vlog_enabled {
        let vlog_inner = vlog_inner.unwrap();
        let vlog_inner = vlog_inner.read();
        let vlog_indexes =
            vlog_inner
                .vlog_index_cache
                .values_range(&key, opt.start_time, opt.end_time);
        Some(VLogFileStore::vlog_key_cursor(
            Arc::clone(&vlog_inner.vlog_file_store),
            vlog_indexes,
            &key,
            opt.seek_time(),
            opt.ascending,
        ))
    } else {
        None
    };

    match opt.ascending {
        true => StringCursor::StringAscendingCursor(StringAscendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
        false => StringCursor::StringDescendingCursor(StringDescendingCursor::new(
            opt.vlog_enabled,
            opt.seek_time(),
            cache_values,
            key_cursor,
            vlog_key_cursor,
        )),
    }
}

/// Combine a series key and field name for a unique: String to be hashed to a numeric ID.
pub fn series_field_key(series_key: String, field: String) -> String {
    series_key + KEY_FIELD_SEPARATOR + &field
}

pub fn series_field_key_bytes(series_key: &str, field: &str) -> Vec<u8> {
    let series_key_len = series_key.len();
    let key_field_separator_len = KEY_FIELD_SEPARATOR.len();
    let field_len = field.len();
    let mut b = vec![0u8; series_key_len + key_field_separator_len + field_len];
    b[..series_key_len].copy_from_slice(series_key.as_bytes());
    b[series_key_len..series_key_len + key_field_separator_len]
        .copy_from_slice(KEY_FIELD_SEPARATOR.as_bytes());
    b[series_key_len + key_field_separator_len
        ..series_key_len + key_field_separator_len + field_len]
        .copy_from_slice(field.as_bytes());

    b
}

/// EngineStatistics maintains statistics for the engine.
#[derive(Default)]
pub struct EngineStatistics {
    pub cache_compactions: AtomicI64, // Counter of cache compactions that have ever run.
    pub cache_compactions_active: AtomicI64, // Gauge of cache compactions currently running.
    pub cache_compaction_errors: AtomicI64, // Counter of cache compactions that have failed due to error.
    pub cache_compaction_duration: AtomicI64, // Counter of number of wall nanoseconds spent in cache compactions.

    pub tsm_compactions: [Arc<AtomicI64>; 3], // Counter of TSM compactions (by level) that have ever run.
    pub tsm_compactions_active: [Arc<AtomicI64>; 3], // Gauge of TSM compactions (by level) currently running.
    pub tsm_compaction_errors: [Arc<AtomicI64>; 3], // Counter of TSM compcations (by level) that have failed due to error.
    pub tsm_compaction_duration: [Arc<AtomicI64>; 3], // Counter of number of wall nanoseconds spent in TSM compactions (by level).
    pub tsm_compactions_queue: [AtomicI64; 3],        // Gauge of TSM compactions queues (by level).

    pub tsm_optimize_compactions: Arc<AtomicI64>, // Counter of optimize compactions that have ever run.
    pub tsm_optimize_compactions_active: Arc<AtomicI64>, // Gauge of optimize compactions currently running.
    pub tsm_optimize_compaction_errors: Arc<AtomicI64>, // Counter of optimize compactions that have failed due to error.
    pub tsm_optimize_compaction_duration: Arc<AtomicI64>, // Counter of number of wall nanoseconds spent in optimize compactions.
    pub tsm_optimize_compactions_queue: AtomicI64,        // Gauge of optimize compactions queue.

    pub tsm_full_compactions: Arc<AtomicI64>, // Counter of full compactions that have ever run.
    pub tsm_full_compactions_active: Arc<AtomicI64>, // Gauge of full compactions currently running.
    pub tsm_full_compaction_errors: Arc<AtomicI64>, // Counter of full compactions that have failed due to error.
    pub tsm_full_compaction_duration: Arc<AtomicI64>, // Counter of number of wall nanoseconds spent in full compactions.
    pub tsm_full_compactions_queue: AtomicI64,        // Gauge of full compactions queue.

    // The following group of fields is used to track the state of vlog compactions.
    pub vlog_compactions: [Arc<AtomicI64>; 3], // Counter of VLog compactions (by level) that have ever run.
    pub vlog_compactions_active: [Arc<AtomicI64>; 3], // Gauge of VLog compactions (by level) currently running.
    pub vlog_compaction_errors: [Arc<AtomicI64>; 3], // Counter of VLog compcations (by level) that have failed due to error.
    pub vlog_compaction_duration: [Arc<AtomicI64>; 3], // Counter of number of wall nanoseconds spent in VLog compactions (by level).
    pub vlog_compactions_queue: [AtomicI64; 3], // Gauge of VLog compactions queues (by level).

    pub vlog_optimize_compactions: Arc<AtomicI64>, // Counter of optimize compactions that have ever run.
    pub vlog_optimize_compactions_active: Arc<AtomicI64>, // Gauge of optimize compactions currently running.
    pub vlog_optimize_compaction_errors: Arc<AtomicI64>, // Counter of optimize compactions that have failed due to error.
    pub vlog_optimize_compaction_duration: Arc<AtomicI64>, // Counter of number of wall nanoseconds spent in optimize compactions.
    pub vlog_optimize_compactions_queue: AtomicI64,        // Gauge of optimize compactions queue.

    pub vlog_full_compactions: Arc<AtomicI64>, // Counter of full compactions that have ever run.
    pub vlog_full_compactions_active: Arc<AtomicI64>, // Gauge of full compactions currently running.
    pub vlog_full_compaction_errors: Arc<AtomicI64>, // Counter of full compactions that have failed due to error.
    pub vlog_full_compaction_duration: Arc<AtomicI64>, // Counter of number of wall nanoseconds spent in full compactions.
    pub vlog_full_compactions_queue: AtomicI64,        // Gauge of full compactions queue.
}

// CompactionStrategy holds the details of what to do in a compaction.
struct CompactionStrategy {
    group: CompactionGroup, // []string

    fast: bool,
    level: i64,

    duration_stat: Arc<AtomicI64>,
    active_stat: Arc<AtomicI64>,
    success_stat: Arc<AtomicI64>,
    error_stat: Arc<AtomicI64>,

    compactor: Arc<Compactor>,
    file_store: Arc<FileStore>,
    // inner: Arc<RwLock<Inner>>,
    // engine: Engine,
}

impl CompactionStrategy {
    // Apply concurrently compacts all the groups in a compaction strategy.
    pub fn apply(&mut self) {
        let start = std::time::Instant::now();
        self.compact_group();
        self.duration_stat
            .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
    }

    // Executes the compaction strategy against a single CompactionGroup.
    fn compact_group(&mut self) {
        let group = &self.group;

        let files = if self.fast {
            self.compactor.compact_fast(group)
        } else {
            self.compactor.compact_full(group)
        };
        match files {
            Ok(files) => {
                if let Err(e) = self.file_store.replace(group, &files) {
                    // log.Info("Error replacing new TSM files", zap.Error(err))
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_secs(1));

                    // Remove the new snapshot files. We will try again.
                    for file in files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }
                    return;
                }

                // TODO: log
                // for (i, f) in files.iter().enumerate() {
                //     log.Info("Compacted file", zap.Int("tsm1_index", i), zap.String("tsm1_file", f))
                // }
                // log.Info("Finished compacting files", zap.Int("tsm1_files_n", len(files)))
                self.success_stat.fetch_add(1, Ordering::SeqCst);
            }
            Err(e) => {
                let in_progress = match &e {
                    compact::Error::CompactionInProgress { reason } => true,
                    _ => false,
                };
                let disabled = match &e {
                    compact::Error::CompactionsDisabled => true,
                    _ => false,
                };
                if disabled || in_progress {
                    // log.Info("Aborted compaction", zap.Error(err))
                    if in_progress {
                        std::thread::sleep(Duration::from_secs(1));
                    }
                    return;
                }

                // log.Warn("Error compacting TSM files", zap.Error(err))

                // We hit a bad TSM file - rename so the next compaction can proceed.
                if let compact::Error::BlockRead { file, reason } = &e {
                    // log.Info("Renaming a corrupt TSM file due to compaction error", zap.Error(err))
                    if let Err(e) = self.file_store.replace(std::slice::from_ref(file), &[]) {
                        // log.Info("Error removing bad TSM file", zap.Error(err))
                    }
                    if let Err(e) = fs::rename(file, file.clone() + "." + BAD_TSM_FILE_EXTENSION) {
                        // log.Info("Error renaming corrupt TSM file", zap.Error((err)))
                    }
                };

                self.error_stat.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
}

// VLogDefaultCompactionStrategy holds the details of what to do in a default vlog compaction.
struct VLogDefaultCompactionStrategy {
    group: VLogCompactionGroup, // []string

    fast: bool,
    level: i64,

    duration_stat: Arc<AtomicI64>,
    active_stat: Arc<AtomicI64>,
    success_stat: Arc<AtomicI64>,
    error_stat: Arc<AtomicI64>,

    compactor: Arc<VLogCompactor>,
    // file_store: Arc<FileStore>,
    inner: Arc<RwLock<VLogInner>>,
}

impl VLogDefaultCompactionStrategy {
    // Apply concurrently compacts all the groups in a compaction strategy.
    pub fn apply(&mut self) {
        let start = std::time::Instant::now();
        self.compact_group();
        self.duration_stat
            .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
    }

    // Executes the compaction strategy against a single VLogCompactionGroup.
    fn compact_group(&mut self) {
        let group = &self.group;
        // Get all keys and TSMReaders in the group.
        let (readers, keys) = match self.compactor.vlog_readers_and_keys(&group) {
            Ok((readers, keys)) => (readers, keys),
            Err(_) => return,
        };

        let inner = self.inner.read();
        let mut old_indexes = HashMap::new();
        // keys 是待合并的所有files里的keys， readers和待合并的所有files一一对应
        let mut vlog_indexes = BTreeMap::new();
        let mut vlog_compact_info = VLogCompactInfo::default();
        for (key, typ) in keys.iter() {
            for r in readers.iter() {
                // key在该VLogReader里的index
                let mut indexes =
                    inner
                        .vlog_index_cache
                        .values_by_gen_and_seq(&key, r.generation, r.seq);
                if !indexes.is_empty() {
                    vlog_indexes
                        .entry(to_string!(key))
                        .or_insert_with(Vec::new)
                        .append(&mut indexes.clone());
                    // vlog_readers2
                    //     .entry(to_string!(key))
                    //     .or_insert_with(Vec::new)
                    //     .push(Arc::clone(r));

                    old_indexes
                        .entry(to_string!(key))
                        .or_insert_with(Vec::new)
                        .append(&mut indexes);
                }
            }
        }
        drop(inner);

        let vlog_indexes: Vec<_> = vlog_indexes.into_iter().map(|x| x.1).collect();

        vlog_compact_info.keys = keys; // Keys has been sorted
        vlog_compact_info.indexes = vlog_indexes;
        vlog_compact_info.readers = readers;

        let mut old_file_merged_size = HashMap::<String, u64>::new();
        for indexes in vlog_compact_info.indexes.iter() {
            for idx in indexes.iter() {
                for r in vlog_compact_info.readers.iter() {
                    if (r.generation, r.seq) == (idx.generation, idx.seq) {
                        let path = r.path().to_str().unwrap().to_string();
                        old_file_merged_size
                            .entry(path)
                            .and_modify(|sz| *sz += idx.size as u64)
                            .or_insert(idx.size as u64);
                    }
                }
            }
        }

        let compact_res = if self.fast {
            self.compactor
                .vlog_compact_fast(group, vlog_compact_info, false)
        } else {
            self.compactor
                .vlog_compact_full(group, vlog_compact_info, false)
        };

        let inner = self.inner.write();
        match compact_res {
            Ok((vlog_files, vlog_indexes)) => {
                // Get merged file data size.
                let mut merged_size = HashMap::<String, u64>::new();
                for (_, indexes) in vlog_indexes.iter() {
                    for idx in indexes {
                        let file_name = inner
                            .vlog_file_store
                            .path()
                            .join(vlog_file_store::default_format_file_name(
                                idx.generation,
                                idx.seq,
                            ))
                            .join(vlog::compact::VLOG_FILE_EXTENSION)
                            .to_str()
                            .unwrap()
                            .to_string();
                        merged_size
                            .entry(file_name)
                            .and_modify(|sz| *sz += idx.size as u64)
                            .or_insert(idx.size as u64);
                    }
                }

                // remove old indexes
                inner.vlog_index_cache.delete_multi(&old_indexes);
                // write new indexes to cache and WAL
                if let Err(e) = inner.vlog_index_cache.write_multi(vlog_indexes.clone()) {
                    // FIXME: 上面 file_store.replace 已经完成，如何回滚？
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_secs(1));

                    // Remove the new snapshot files. We will try again.
                    for file in &vlog_files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }
                    return;
                }

                if let Err(e) = block_on_global(inner.vlog_index_wal.delete_multi(old_indexes)) {
                    // FIXME: 上面 file_store.replace 已经完成，如何回滚？
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    // Remove the new snapshot files. We will try again.
                    for file in &vlog_files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }
                    return;
                }

                if let Err(e) = block_on_global(inner.vlog_index_wal.write_multi(vlog_indexes)) {
                    // FIXME: 上面 file_store.replace 已经完成，如何回滚？
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    // Remove the new snapshot files. We will try again.
                    for file in &vlog_files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }
                    return;
                }

                if let Err(e) = inner.vlog_file_store.replace(
                    group,
                    &vlog_files,
                    &inner.vlog_index_cache,
                    false,
                ) {
                    // log.Info("Error replacing new TSM files", zap.Error(err))
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_secs(1));

                    // Remove the new snapshot files. We will try again.
                    for file in &vlog_files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }
                    return;
                }

                // for (i, f) in vlog_files.iter().enumerate() {
                //     log.Info("Compacted file", zap.Int("tsm1_index", i), zap.String("tsm1_file", f))
                // }
                // log.Info("Finished compacting files", zap.Int("tsm1_files_n", len(files)))
                self.success_stat.fetch_add(1, Ordering::SeqCst);
            }
            Err(e) => {
                let in_progress =
                    matches!(&e, vlog::compact::Error::CompactionInProgress { reason });
                let disabled = matches!(&e, vlog::compact::Error::CompactionsDisabled);
                if disabled || in_progress {
                    // log.Info("Aborted compaction", zap.Error(err))
                    if in_progress {
                        std::thread::sleep(Duration::from_secs(1));
                    }
                    return;
                }

                // log.Warn("Error compacting TSM files", zap.Error(err))

                // We hit a bad TSM file - rename so the next compaction can proceed.
                if let vlog::compact::Error::BlockRead { file, reason } = &e {
                    // log.Info("Renaming a corrupt TSM file due to compaction error", zap.Error(err))
                    if let Err(e) = inner.vlog_file_store.replace(
                        std::slice::from_ref(file),
                        &[],
                        &inner.vlog_index_cache,
                        false,
                    ) {
                        // log.Info("Error removing bad TSM file", zap.Error(err))
                    }
                    if let Err(e) = fs::rename(file, file.clone() + "." + BAD_TSM_FILE_EXTENSION) {
                        // log.Info("Error renaming corrupt TSM file", zap.Error((err)))
                    }
                };

                self.error_stat.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
}

// VLogLazyCompactionStrategy holds the details of what to do in a lazy vlog compaction.
struct VLogLazyCompactionStrategy {
    compact_info: VLogCompactInfo,

    fast: bool,
    level: i64,

    duration_stat: Arc<AtomicI64>,
    active_stat: Arc<AtomicI64>,
    success_stat: Arc<AtomicI64>,
    error_stat: Arc<AtomicI64>,

    compactor: Arc<VLogCompactor>,

    inner: Arc<RwLock<VLogInner>>,
}

impl VLogLazyCompactionStrategy {
    // Apply concurrently compacts all the groups in a compaction strategy.
    pub fn apply(&mut self, compact_plan: &Arc<VLogLazyPlanner>) -> Vec<String> {
        let start = std::time::Instant::now();
        let need_to_rename = self.compact_group(compact_plan);
        self.duration_stat
            .fetch_add(start.elapsed().as_nanos() as i64, Ordering::SeqCst);
        need_to_rename
    }

    // Executes the compaction strategy against a single VLogCompactionGroup.
    fn compact_group(&mut self, compact_plan: &Arc<VLogLazyPlanner>) -> Vec<String> {
        // println!("@@@ compact_group...1");
        let compact_group_start = std::time::Instant::now();
        let compaction_id = format!("{:p}", self);
        let mut old_indexes = HashMap::new();
        let mut old_file_merged_size = HashMap::<String, u64>::new();
        for (pos, indexes) in self.compact_info.indexes.iter().enumerate() {
            let (k, _) = &self.compact_info.keys[pos];
            old_indexes.insert(to_string!(k), indexes.clone());
            for idx in indexes.iter() {
                for r in self.compact_info.readers.iter() {
                    // TODO: 有些没有用到
                    if (r.generation, r.seq) == (idx.generation, idx.seq) {
                        let path = r.path();
                        // if path.extension().unwrap() == "cmp" {
                        //     println!("!!!! index file path: {:?}", path);
                        // }
                        old_file_merged_size
                            .entry(path.to_string_lossy().into_owned())
                            .and_modify(|sz| *sz += idx.size as u64)
                            .or_insert(idx.size as u64);
                    }
                }
            }
        }

        // compacted files
        // let mut i = 0;
        // for f in &self.compact_info.files {
        //     // println!("\t file_to_compacted: {:?}", f);
        //     // println!(
        //     //     "\t\t reader_path: {:?}",
        //     //     self.compact_info.readers[i].path()
        //     // );
        //     // println!("\t\t ");

        //     let mut sz = 0;
        //     for idx in &self.compact_info.indexes {
        //         for x in idx {
        //             if (x.generation, x.seq)
        //                 == (
        //                     self.compact_info.readers[i].generation,
        //                     self.compact_info.readers[i].seq,
        //                 )
        //             {
        //                 sz += x.size;
        //             }
        //         }
        //     }
        //     println!("\t file_comp_size: {}", sz);
        //     i += 1;
        // }

        // println!("@@@ compact_group...2");
        let compact_res = if self.fast {
            self.compactor.vlog_compact_fast(
                &self.compact_info.files,
                self.compact_info.clone(),
                true,
            )
        } else {
            self.compactor.vlog_compact_full(
                &self.compact_info.files,
                self.compact_info.clone(),
                true,
            )
        };
        // println!("@@@ compact_group...3");
        let inner = self.inner.write();
        // println!("@@@ compact_group...4");
        match compact_res {
            Ok((vlog_files, vlog_indexes)) => {
                // println!("@@@ compact_group...5, ok");
                // println!("\t @ old compacted files: ");
                // for vf in &self.compact_info.files {
                //     println!("\t{:?}", vf);
                // }
                // println!("\t @ new vlog files: ");
                // for vf in &vlog_files {
                //     println!("\t{:?}", vf);
                // }
                // println!("\t vlog_indexes.size: {}", vlog_indexes.len());

                let selected_index_count = self
                    .compact_info
                    .indexes
                    .iter()
                    .map(Vec::len)
                    .sum::<usize>();
                let output_index_count = vlog_indexes.values().map(Vec::len).sum::<usize>();
                slow_trace::log_vlog_compaction_event(
                    "vlog_lazy_compaction_before_publish",
                    &format!(
                        "compaction_id={} input_files={} output_tmp_files={} selected_index_count={}",
                        compaction_id,
                        self.compact_info.files.len(),
                        vlog_files.len(),
                        selected_index_count,
                    ),
                );
                // remove old indexes
                inner.vlog_index_cache.delete_multi(&old_indexes);
                // println!("@@@ compact_group...5.1... vlog_index_cache.delete_multi ok");
                // write new indexes to cache and WAL
                if let Err(e) = inner.vlog_index_cache.write_multi(vlog_indexes.clone()) {
                    println!("########### vlog_index_cache.write_multi error: {:?}", e);
                    slow_trace::log_vlog_compaction_event(
                        "vlog_compaction_aborted",
                        &format!(
                            "compaction_id={} last_stage=vlog_index_cache_write error={:?} remaining_tmp_files={}",
                            compaction_id,
                            e,
                            vlog_files.len(),
                        ),
                    );
                    // FIXME: 上面 file_store.replace 已经完成，如何回滚？
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_secs(1));

                    // Remove the new snapshot files. We will try again.
                    for file in &vlog_files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }

                    return vec![];
                }
                // println!("@@@ compact_group...5.2... vlog_index_cache.write_multi ok");
                if let Err(e) = block_on_global(inner.vlog_index_wal.delete_multi(old_indexes)) {
                    println!("########### vlog_index_wal.delete_multi error: {:?}", e);
                    slow_trace::log_vlog_compaction_event(
                        "vlog_compaction_aborted",
                        &format!(
                            "compaction_id={} last_stage=vlog_index_wal_delete error={:?} remaining_tmp_files={}",
                            compaction_id,
                            e,
                            vlog_files.len(),
                        ),
                    );
                    // FIXME: 上面 file_store.replace 已经完成，如何回滚？
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    // Remove the new snapshot files. We will try again.
                    for file in &vlog_files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }

                    return vec![];
                }
                // println!("@@@ compact_group...5.3... vlog_index_wal.delete_multi ok");
                if let Err(e) = block_on_global(inner.vlog_index_wal.write_multi(vlog_indexes)) {
                    println!("########### vlog_index_wal.write_multi error: {:?}", e);
                    slow_trace::log_vlog_compaction_event(
                        "vlog_compaction_aborted",
                        &format!(
                            "compaction_id={} last_stage=vlog_index_wal_write error={:?} remaining_tmp_files={}",
                            compaction_id,
                            e,
                            vlog_files.len(),
                        ),
                    );
                    // FIXME: 上面 file_store.replace 已经完成，如何回滚？
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    // Remove the new snapshot files. We will try again.
                    for file in &vlog_files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }

                    return vec![];
                }
                // println!("@@@ compact_group...5.4... vlog_index_wal.write_multi ok");

                // let old_merged_size = rename_merged_size_keys(old_file_merged_size, &need_to_rename);
                // Update merged file size.
                if let Err(e) = inner.vlog_file_store.add_file_size(old_file_merged_size) {
                    println!("########### vlog_file_store.add_file_size error: {:?}", e);
                    slow_trace::log_vlog_compaction_event(
                        "vlog_compaction_aborted",
                        &format!(
                            "compaction_id={} last_stage=file_size_properties_update error={:?} remaining_tmp_files={}",
                            compaction_id,
                            e,
                            vlog_files.len(),
                        ),
                    );
                    // FIXME: 上面 file_store.replace 已经完成，如何回滚？
                    self.error_stat.fetch_add(1, Ordering::SeqCst);
                    // Remove the new snapshot files. We will try again.
                    for file in &vlog_files {
                        if let Err(e) = fs::remove_file(file) {
                            // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                        }
                    }

                    return vec![];
                }
                // println!("@@@ compact_group...5.5... vlog_file_store.add_file_size ok");

                // TODO: 可以在这里精确记录目录的峰值大小

                let need_to_rename = match inner.vlog_file_store.replace(
                    &self.compact_info.files,
                    &vlog_files,
                    &inner.vlog_index_cache,
                    true,
                ) {
                    Ok(need_to_rename) => need_to_rename,
                    Err(e) => {
                        println!("########### vlog_file_store.replace error: {:?}", e);
                        slow_trace::log_vlog_compaction_event(
                            "vlog_compaction_aborted",
                            &format!(
                                "compaction_id={} last_stage=vlog_file_store_replace error={:?} remaining_tmp_files={}",
                                compaction_id,
                                e,
                                vlog_files.len(),
                            ),
                        );
                        // log.Info("Error replacing new TSM files", zap.Error(err))
                        self.error_stat.fetch_add(1, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_secs(1));

                        // Remove the new snapshot files. We will try again.
                        for file in &vlog_files {
                            if let Err(e) = fs::remove_file(file) {
                                // log.Error("Unable to remove file", zap.String("path", file), zap.Error(err))
                            }
                        }

                        return vec![];
                    }
                };
                // println!("@@@ compact_group...5.6... vlog_file_store.replace ok");

                // for (i, f) in vlog_files.iter().enumerate() {
                //     log.Info("Compacted file", zap.Int("tsm1_index", i), zap.String("tsm1_file", f))
                // }
                // log.Info("Finished compacting files", zap.Int("tsm1_files_n", len(files)))
                self.success_stat.fetch_add(1, Ordering::SeqCst);
                slow_trace::log_vlog_compaction_event(
                    "vlog_compaction_success",
                    &format!(
                        "compaction_id={} input_count={} output_count={} output_index_count={} deleted_input_count={} elapsed_ms={}",
                        compaction_id,
                        self.compact_info.files.len(),
                        vlog_files.len(),
                        output_index_count,
                        self.compact_info
                            .files
                            .len()
                            .saturating_sub(need_to_rename.len()),
                        compact_group_start.elapsed().as_millis(),
                    ),
                );
                // println!(
                //     "@@@ compact_group...5.7... need_to_rename: {:?}",
                //     need_to_rename
                // );
                return need_to_rename;
            }
            Err(e) => {
                println!("@@@ compact_group error: {:?}", e);
                let in_progress =
                    matches!(&e, vlog::compact::Error::CompactionInProgress { reason });
                let disabled = matches!(&e, vlog::compact::Error::CompactionsDisabled);
                if disabled || in_progress {
                    // log.Info("Aborted compaction", zap.Error(err))
                    if in_progress {
                        std::thread::sleep(Duration::from_secs(1));
                    }

                    // self.compact_done.done();
                    slow_trace::log_vlog_compaction_event(
                        "vlog_compaction_aborted",
                        &format!(
                            "compaction_id={} last_stage=compact error={:?} remaining_tmp_files=0",
                            compaction_id, e,
                        ),
                    );
                    return vec![];
                }

                println!("########### compact vlog error: {:?}", e);
                slow_trace::log_vlog_compaction_event(
                    "vlog_compaction_aborted",
                    &format!(
                        "compaction_id={} last_stage=compact error={:?} remaining_tmp_files=0",
                        compaction_id, e,
                    ),
                );

                // log.Warn("Error compacting TSM files", zap.Error(err))

                // We hit a bad TSM file - rename so the next compaction can proceed.
                if let vlog::compact::Error::BlockRead { file, reason } = &e {
                    // log.Info("Renaming a corrupt TSM file due to compaction error", zap.Error(err))
                    if let Err(e) = inner.vlog_file_store.replace(
                        std::slice::from_ref(file),
                        &[],
                        &inner.vlog_index_cache,
                        true,
                    ) {
                        // log.Info("Error removing bad TSM file", zap.Error(err))
                    }
                    if let Err(e) = fs::rename(file, file.clone() + "." + BAD_TSM_FILE_EXTENSION) {
                        // log.Info("Error renaming corrupt TSM file", zap.Error((err)))
                    }
                };

                self.error_stat.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_secs(1));

                vec![]
            }
        }
    }
}

fn rename_merged_size_keys(
    old_file_merged_size: HashMap<String, u64>,
    need_to_rename: &[String],
) -> HashMap<String, u64> {
    let need_to_rename: HashSet<&str> = need_to_rename.iter().map(String::as_str).collect();

    old_file_merged_size
        .into_iter()
        .map(|(file_name, size)| {
            if need_to_rename.contains(file_name.as_str()) {
                (format!("{}.cmp", file_name), size) // xxx.vlog -> xxx.vlog.cmp
            } else {
                (file_name, size)
            }
        })
        .collect()
}

const BLOCK_TO_REEFS_QL_TYPE: [DataType; 8] = [
    FLOAT,    // 0: BLOCK_FLOAT64
    INTEGER,  // 1: BLOCK_INTEGER
    UNSIGNED, // 2: BLOCK_UNSIGNED
    STRING,   // 3: BLOCK_STRING
    BOOL,     // 4: BLOCK_BOOL
    UNKNOWN,  // 5
    UNKNOWN,  // 6
    UNKNOWN,  // 7
];

pub fn block_type_to_reefs_ql_type(typ: u8) -> DataType {
    BLOCK_TO_REEFS_QL_TYPE[(typ & 7) as usize]
}

/// Returns the series key and the field key extracted from the composite key.
pub fn series_and_file_form_composite_key(key: &[u8]) -> (&[u8], &[u8]) {
    match key
        .windows(KEY_FIELD_SEPARATOR_BYTES.len())
        .position(|w| w == KEY_FIELD_SEPARATOR_BYTES.as_bytes())
    {
        Some(idx) => (&key[..idx], &key[idx + KEY_FIELD_SEPARATOR.len()..]),
        None => {
            // No field???
            (key, &[])
        }
    }
}

#[cfg(any(test, feature = "benchmarking"))]
pub mod tests {
    use std::{
        any::Any,
        collections::HashMap,
        fs, i64,
        ops::{Deref, DerefMut},
        os::unix::fs::PermissionsExt,
        path::{Path, PathBuf},
        sync::{Arc, atomic::AtomicI32},
    };

    use common_util::{
        runtime::global::{block_on_global, spawn_blocking_global, spawn_global},
        time::Time,
        to_str,
        wait_group::WaitGroup,
    };
    use models::{
        Point, Tags,
        points::{Val, Value},
    };
    use parking_lot::RwLock;
    use ql::{
        self, BinaryExpr, DataType, StringLiteral, Token,
        ir::{
            ConditionalBinary, ConditionalExpression, ConditionalOperator, Expr, Literal,
            TimeDimension, VarRef, VarRefDataType, WhereClause,
        },
        query::iterator::IteratorOptions,
    };
    use rand::{Rng, distributions::Alphanumeric};
    use tokio_util::sync::CancellationToken;

    use super::series_field_key_bytes;
    use crate::{
        db::SERIES_FILE_DIRECTORY,
        engine::{
            EngineOptions, VLogOptions,
            limiter::rate::INF,
            tsm1::{
                cache::tests::must_temp_tsm_dir,
                engine,
                iterator::{self, FloatIter},
                query_iterator::{
                    self, FloatInterruptIter, FloatIterator, FloatLimitIter, FloatMergeIter,
                    FloatSortedMergeIter, QueryIterator,
                },
                query_point,
            },
        },
        index::{self, SeriesElem, SeriesIDIterator},
        series_file::{
            self, SeriesFile,
            tests::{must_open_series_file, new_series_file},
        },
        series_set::{self, SeriesIDSet},
    };

    static TEST_ENGINE_WRITE_FAILURE_HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct EngineWriteFailureHookGuard {
        _guard: std::sync::MutexGuard<'static, ()>,
    }

    impl Drop for EngineWriteFailureHookGuard {
        fn drop(&mut self) {
            super::FAIL_ENGINE_WRITE_WAL_AFTER_CACHE
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn engine_write_failure_hook_guard() -> EngineWriteFailureHookGuard {
        let guard = TEST_ENGINE_WRITE_FAILURE_HOOK_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        super::FAIL_ENGINE_WRITE_WAL_AFTER_CACHE.store(false, std::sync::atomic::Ordering::SeqCst);
        EngineWriteFailureHookGuard { _guard: guard }
    }

    #[test]
    fn test_engine_wal_failure_after_cache_write_leaves_cache_visible() {
        let _hook_guard = engine_write_failure_hook_guard();

        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();
        let key = series_field_key_bytes("cpu,host=A", "value");

        super::FAIL_ENGINE_WRITE_WAL_AFTER_CACHE.store(true, std::sync::atomic::Ordering::SeqCst);
        let err = e
            .write_points_string(&["cpu,host=A value=1.1 1000000000"])
            .unwrap_err();
        super::FAIL_ENGINE_WRITE_WAL_AFTER_CACHE.store(false, std::sync::atomic::Ordering::SeqCst);

        assert!(
            matches!(err, super::Error::WAL { .. }),
            "expected injected WAL error, got {err:?}"
        );
        assert_eq!(
            e.engine.cache().values(&key).len(),
            1,
            "failed WAL write remains cache-visible by design"
        );

        e.close();
    }

    #[test]
    fn test_engine_concurrent_overlapping_write_points_preserve_duplicates() {
        let _hook_guard = engine_write_failure_hook_guard();
        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();
        let mut setup_points = must_parse_points_string("cpu,host=A value=1.1 1000000000");
        for p in setup_points.iter_mut() {
            let tags = p.tags();
            e.engine
                .create_series_if_not_exists(p.key(), &p.name(), tags)
                .unwrap();
        }

        let root = e.root.clone();
        let index = Arc::clone(&e.index);
        let sfile = Arc::clone(&e.sfile);
        let engine = Arc::new(e.engine);
        let key = series_field_key_bytes("cpu,host=A", "value");

        let mut writers = Vec::new();
        for writer_id in 0..2 {
            let writer_engine = Arc::clone(&engine);
            writers.push(std::thread::spawn(move || {
                for i in 0..50 {
                    let points = must_parse_points_string(&format!(
                        "cpu,host=A value=1.1 {}",
                        1_000_000_000i64 + writer_id * 100 + i
                    ));
                    writer_engine.write_points(&points).unwrap();
                }
            }));
        }

        for writer in writers {
            writer.join().expect("concurrent write_points panicked");
        }

        assert_eq!(
            engine.cache().values(&key).len(),
            100,
            "concurrent overlapping writes at distinct timestamps should all remain cache-visible"
        );

        engine.close().unwrap();
        index.close().unwrap();
        sfile.close().unwrap();
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn test_engine_close_concurrent_direct_write_points_does_not_panic() {
        let _hook_guard = engine_write_failure_hook_guard();
        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();
        let root = e.root.clone();
        let index = Arc::clone(&e.index);
        let sfile = Arc::clone(&e.sfile);
        let engine = Arc::new(e.engine);

        let writer_engine = Arc::clone(&engine);
        let writer = std::thread::spawn(move || {
            let points = must_parse_points_string("cpu,host=A value=1.1 1000000000");
            for _ in 0..200 {
                let _ = writer_engine.write_points(&points);
            }
        });

        let closer_engine = Arc::clone(&engine);
        let closer = std::thread::spawn(move || closer_engine.close());

        writer.join().expect("direct write_points panicked");
        closer.join().expect("engine close panicked").unwrap();
        index.close().unwrap();
        sfile.close().unwrap();
        let _ = fs::remove_dir_all(root);
    }

    // Ensure that deletes only sent to the WAL will clear out the data from the cache on restart
    #[test]
    fn test_engine_delete_wal_load_metadata() {
        let mut e = must_open_engine("tsi1".to_string());

        e.write_points_string(&[
            "cpu,host=A value=1.1 1000000000",
            "cpu,host=B value=1.2 2000000000",
        ])
        .unwrap();

        // Remove series.
        let itr = Box::new(TestSeriesIter::new(vec!["cpu,host=A".as_bytes().to_vec()]));

        e.engine
            .delete_series_range(itr, i64::MIN, i64::MAX)
            .unwrap();

        // Ensure we can close and load index from the WAL
        e.reopen();

        let exp = 0;
        let got = e
            .engine
            .cache()
            .values(&series_field_key_bytes("cpu,host=A", "value"))
            .len();
        assert_eq!(
            exp, got,
            "unexpected number of values: got: {}. exp: {}",
            exp, got
        );

        let exp = 1;
        let got = e
            .engine
            .cache()
            .values(&series_field_key_bytes("cpu,host=B", "value"))
            .len();
        assert_eq!(
            exp, got,
            "unexpected number of values: got: {}. exp: {}",
            exp, got
        );

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    // See https://github.com/influxdata/influxdb/issues/14229
    #[test]
    fn test_engine_delete_series_after_cache_snapshot() {
        let mut e = must_open_engine("tsi1".to_string());
        e.write_points_string(&[
            "cpu,host=A value=1.1 1000000000",
            "cpu,host=B value=1.2 2000000000",
        ])
        .unwrap();

        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .create_series_if_not_exists(
                "cpu,host=A".as_bytes(),
                "cpu".as_bytes(),
                models::Tags::from(HashMap::from([(
                    "host".as_bytes().to_vec(),
                    "A".as_bytes().to_vec(),
                )])),
            )
            .unwrap();
        e.engine
            .create_series_if_not_exists(
                "cpu,host=B".as_bytes(),
                "cpu".as_bytes(),
                models::Tags::from(HashMap::from([(
                    "host".as_bytes().to_vec(),
                    "B".as_bytes().to_vec(),
                )])),
            )
            .unwrap();

        // Verify series exist.
        let n = e.series_exist("cpu".to_string(), &["host".to_string()]);
        assert_eq!(n, 2, "got  {} points, expected {}", n, 2);

        // Simulate restart of server.
        e.reopen();

        // Snapshot the cache
        super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();
        // Verify series exist
        let n = e.series_exist("cpu".to_string(), &["host".to_string()]);
        assert_eq!(n, 2, "got  {} points, expected {}", n, 2);

        // Remove series.
        let itr = Box::new(TestSeriesIter::new(vec![
            "cpu,host=A".as_bytes().to_vec(),
            "cpu,host=B".as_bytes().to_vec(),
        ]));

        e.engine
            .delete_series_range(itr, i64::MIN, i64::MAX)
            .unwrap();

        // Verify series are no longer present
        let n = e.series_exist("cpu".to_string(), &["host".to_string()]);
        assert_eq!(n, 0, "got  {} points, expected {}", n, 0);

        // Simulate restart of server
        e.reopen();

        // Verify series are no longer present
        let n = e.series_exist("cpu".to_string(), &["host".to_string()]);
        assert_eq!(n, 0, "got  {} points, expected {}", n, 0);

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    // Ensure engine can create an ascending iterator for cached values.
    #[test]
    fn test_engine_create_iter_cache_ascending() {
        let mut e = must_open_engine("tsi1".to_string());

        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .create_series_if_not_exists(
                "cpu,host=A".as_bytes(),
                "cpu".as_bytes(),
                models::Tags::from(HashMap::from([(
                    "host".as_bytes().to_vec(),
                    "A".as_bytes().to_vec(),
                )])),
            )
            .unwrap();

        e.write_points_string(&[
            "cpu,host=A value=1.1 1000000000",
            "cpu,host=A value=1.2 2000000000",
            "cpu,host=A value=1.3 3000000000",
        ])
        .unwrap();

        let opt = IteratorOptions {
            expr: Some(Expr::VarRef(VarRef {
                name: "value".to_string(),
                data_type: Some(VarRefDataType::UnKnown),
            })),
            dimensions: vec!["host".to_string()],
            start_time: ql::QL_MIN_TIME,
            end_time: ql::QL_MAX_TIME,
            ascending: true,
            ..Default::default()
        };

        let itr = e.engine.create_iterator("cpu", Arc::new(opt));

        let mut itr = match itr {
            Ok(Some(itr)) => itr,
            Ok(None) => panic!("create_iterator failed, get None"),
            Err(e) => panic!("create_iterator failed: {:?}", e),
        };

        let itr = itr.as_any_mut();
        let mut fitr = {
            if let Some(fitr) = itr.downcast_mut::<FloatMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatInterruptIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatLimitIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatSortedMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatIter>() {
                fitr as &mut dyn FloatIterator
            } else {
                panic!("invalid iterator");
            }
        };

        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 1000000000,
                value: 1.1,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(0): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 2000000000,
                value: 1.2,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(1): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 3000000000,
                value: 1.3,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(2): {:?}",
            p
        );
        let p = fitr.next();
        assert_eq!(p, None, "expected eof: {:?}", p);

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    // Ensure engine can create an descending iterator for cached values.
    #[test]
    fn test_engine_create_iter_cache_descending() {
        let mut e = must_open_engine("tsi1".to_string());

        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .create_series_if_not_exists(
                "cpu,host=A".as_bytes(),
                "cpu".as_bytes(),
                models::Tags::from(HashMap::from([(
                    "host".as_bytes().to_vec(),
                    "A".as_bytes().to_vec(),
                )])),
            )
            .unwrap();

        e.write_points_string(&[
            "cpu,host=A value=1.1 1000000000",
            "cpu,host=A value=1.2 2000000000",
            "cpu,host=A value=1.3 3000000000",
        ])
        .unwrap();

        let opt = IteratorOptions {
            expr: Some(Expr::VarRef(VarRef {
                name: "value".to_string(),
                data_type: Some(VarRefDataType::UnKnown),
            })),
            dimensions: vec!["host".to_string()],
            start_time: ql::QL_MIN_TIME,
            end_time: ql::QL_MAX_TIME,
            ascending: false,
            ..Default::default()
        };

        let itr = e.engine.create_iterator("cpu", Arc::new(opt));

        let mut itr = match itr {
            Ok(Some(itr)) => itr,
            Ok(None) => panic!("create_iterator failed, get None"),
            Err(e) => panic!("create_iterator failed: {:?}", e),
        };

        let itr = itr.as_any_mut();
        let mut fitr = {
            if let Some(fitr) = itr.downcast_mut::<FloatMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatInterruptIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatLimitIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatSortedMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatIter>() {
                fitr as &mut dyn FloatIterator
            } else {
                panic!("invalid iterator");
            }
        };

        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 3000000000,
                value: 1.3,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(0): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 2000000000,
                value: 1.2,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(1): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 1000000000,
                value: 1.1,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(2): {:?}",
            p
        );
        let p = fitr.next();
        assert_eq!(p, None, "expected eof: {:?}", p);

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    // Ensure engine can create an ascending iterator for tsm values.
    #[test]
    fn test_engine_create_iter_tsm_ascending() {
        let mut e = must_open_engine("tsi1".to_string());

        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .create_series_if_not_exists(
                "cpu,host=A".as_bytes(),
                "cpu".as_bytes(),
                models::Tags::from(HashMap::from([(
                    "host".as_bytes().to_vec(),
                    "A".as_bytes().to_vec(),
                )])),
            )
            .unwrap();

        e.write_points_string(&[
            "cpu,host=A value=1.1 1000000000",
            "cpu,host=A value=1.2 2000000000",
            "cpu,host=A value=1.3 3000000000",
        ])
        .unwrap();

        // Snapshot the cache and write a new TSM file.
        e.must_write_snapshot();

        let opt = IteratorOptions {
            expr: Some(Expr::VarRef(VarRef {
                name: "value".to_string(),
                data_type: Some(VarRefDataType::UnKnown),
            })),
            dimensions: vec!["host".to_string()],
            start_time: 1000000000,
            end_time: 3000000000,
            ascending: true,
            ..Default::default()
        };

        let itr = e.engine.create_iterator("cpu", Arc::new(opt));
        let mut itr = match itr {
            Ok(Some(itr)) => itr,
            Ok(None) => panic!("create_iterator failed, get None"),
            Err(e) => panic!("create_iterator failed: {:?}", e),
        };

        let itr = itr.as_any_mut();
        let mut fitr = {
            if let Some(fitr) = itr.downcast_mut::<FloatMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatInterruptIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatLimitIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatSortedMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatIter>() {
                fitr as &mut dyn FloatIterator
            } else {
                panic!("invalid iterator");
            }
        };

        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 1000000000,
                value: 1.1,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(0): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 2000000000,
                value: 1.2,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(1): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 3000000000,
                value: 1.3,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(2): {:?}",
            p
        );
        let p = fitr.next();
        assert_eq!(p, None, "expected eof: {:?}", p);

        fitr.close();

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    // Ensure engine can create an descending iterator for tsm values.
    #[test]
    fn test_engine_create_iter_tsm_descending() {
        let mut e = must_open_engine("tsi1".to_string());

        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .create_series_if_not_exists(
                "cpu,host=A".as_bytes(),
                "cpu".as_bytes(),
                models::Tags::from(HashMap::from([(
                    "host".as_bytes().to_vec(),
                    "A".as_bytes().to_vec(),
                )])),
            )
            .unwrap();

        e.write_points_string(&[
            "cpu,host=A value=1.1 1000000000",
            "cpu,host=A value=1.2 2000000000",
            "cpu,host=A value=1.3 3000000000",
        ])
        .unwrap();

        // Snapshot the cache and write a new TSM file.
        e.must_write_snapshot();

        let opt = IteratorOptions {
            expr: Some(Expr::VarRef(VarRef {
                name: "value".to_string(),
                data_type: Some(VarRefDataType::UnKnown),
            })),
            dimensions: vec!["host".to_string()],
            start_time: 1000000000,
            end_time: 3000000000,
            ascending: false,
            ..Default::default()
        };

        let itr = e.engine.create_iterator("cpu", Arc::new(opt));
        let mut itr = match itr {
            Ok(Some(itr)) => itr,
            Ok(None) => panic!("create_iterator failed, get None"),
            Err(e) => panic!("create_iterator failed: {:?}", e),
        };

        let itr = itr.as_any_mut();
        let mut fitr = {
            if let Some(fitr) = itr.downcast_mut::<FloatMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatInterruptIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatLimitIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatSortedMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatIter>() {
                fitr as &mut dyn FloatIterator
            } else {
                panic!("invalid iterator");
            }
        };

        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 3000000000,
                value: 1.3,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(0): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 2000000000,
                value: 1.2,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(1): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 1000000000,
                value: 1.1,
                aux: vec![],
                aggregated: 0,
                none: false
            },
            "unexpected point(2): {:?}",
            p
        );
        let p = fitr.next();
        assert_eq!(p, None, "expected eof: {:?}", p);

        fitr.close();

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    fn write_vlog_float_points(e: &Engine, count: usize) {
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();

        let lines = (0..count)
            .map(|i| {
                format!(
                    "cpu,host=h{} value={} {}",
                    i,
                    i as f64,
                    1_000_000_000i64 + i as i64
                )
            })
            .collect::<Vec<_>>();
        let refs = lines.iter().map(String::as_str).collect::<Vec<_>>();
        e.write_points_string(&refs).unwrap();
    }

    #[test]
    fn test_vlog_snapshot_publish_metadata_avoids_keys_by_gen_scan() {
        let mut e = must_open_vlog_engine("tsi1".to_string());
        write_vlog_float_points(&e, 64);

        crate::engine::vlog::vlog_index_cache::TEST_KEYS_BY_GEN_AND_SEQ_CALLS
            .store(0, std::sync::atomic::Ordering::SeqCst);
        e.must_write_snapshot();

        assert_eq!(
            crate::engine::vlog::vlog_index_cache::TEST_KEYS_BY_GEN_AND_SEQ_CALLS
                .load(std::sync::atomic::Ordering::SeqCst),
            0,
            "snapshot metadata publish must not scan vlog_index_cache keys"
        );

        e.close();
    }

    #[test]
    fn test_vlog_snapshot_publish_metadata_query_after_publish() {
        let mut e = must_open_vlog_engine("tsi1".to_string());
        write_vlog_float_points(&e, 3);

        e.must_write_snapshot();

        let mut points = collect_float_points(&e.engine, "cpu", 1_000_000_000, 1_000_000_002);
        points.sort_by_key(|point| point.time);
        assert_eq!(points.len(), 3);
        assert_eq!(points[0].value, 0.0);
        assert_eq!(points[1].value, 1.0);
        assert_eq!(points[2].value, 2.0);

        e.close();
    }

    #[test]
    fn test_vlog_snapshot_publish_metadata_restart_recovery() {
        let mut e = must_open_vlog_engine("tsi1".to_string());
        write_vlog_float_points(&e, 3);

        e.must_write_snapshot();
        e.reopen();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();

        let mut points = collect_float_points(&e.engine, "cpu", 1_000_000_000, 1_000_000_002);
        points.sort_by_key(|point| point.time);
        assert_eq!(points.len(), 3);
        assert_eq!(points[0].value, 0.0);
        assert_eq!(points[1].value, 1.0);
        assert_eq!(points[2].value, 2.0);

        e.close();
    }

    #[test]
    fn test_vlog_snapshot_publish_metadata_delete_series_after_publish() {
        let mut e = must_open_vlog_engine("tsi1".to_string());
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();
        e.write_points_string(&[
            "cpu,host=h0 value=0 1000000000",
            "cpu,host=h0 value=1 1000000001",
            "cpu,host=h0 value=2 1000000002",
        ])
        .unwrap();

        e.must_write_snapshot();
        let vlog_file_store = {
            let inner = e.engine.inner.read();
            Arc::clone(&inner.vlog_inner.as_ref().unwrap().read().vlog_file_store)
        };
        let key = vlog_file_store
            .keys()
            .into_keys()
            .next()
            .expect("expected one published VLog key");
        vlog_file_store
            .delete_range(vec![key], 1_000_000_001, 1_000_000_001)
            .unwrap();
        vlog_file_store
            .apply(|r| {
                if !r.has_tombstones() {
                    return Err(crate::engine::vlog::file_store::Error::StringErr {
                        reason: "metadata-built reader did not retain tombstone metadata"
                            .to_string(),
                    });
                }
                Ok(())
            })
            .unwrap();

        e.close();
    }

    #[ignore]
    #[test]
    fn test_vlog_snapshot_publish_metadata_high_cardinality_timing() {
        let mut e = must_open_vlog_engine("tsi1".to_string());
        write_vlog_float_points(&e, 10_000);

        crate::engine::vlog::vlog_index_cache::TEST_KEYS_BY_GEN_AND_SEQ_CALLS
            .store(0, std::sync::atomic::Ordering::SeqCst);
        let start = std::time::Instant::now();
        e.must_write_snapshot();
        let elapsed = start.elapsed();
        let scans = crate::engine::vlog::vlog_index_cache::TEST_KEYS_BY_GEN_AND_SEQ_CALLS
            .load(std::sync::atomic::Ordering::SeqCst);

        println!(
            "vlog metadata publish high-cardinality timing: keys=10000 elapsed={:?} keys_by_gen_and_seq_calls={}",
            elapsed, scans
        );
        assert_eq!(scans, 0);

        e.close();
    }

    // Ensure engine can create an iterator with auxiliary fields.
    #[test]
    fn test_engine_create_iter_aux() {
        let mut e = must_open_engine("tsi1".to_string());

        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("F".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .create_series_if_not_exists(
                "cpu,host=A".as_bytes(),
                "cpu".as_bytes(),
                models::Tags::from(HashMap::from([(
                    "host".as_bytes().to_vec(),
                    "A".as_bytes().to_vec(),
                )])),
            )
            .unwrap();

        e.write_points_string(&[
            "cpu,host=A value=1.1 1000000000",
            "cpu,host=A F=100 1000000000",
            "cpu,host=A value=1.2 2000000000",
            "cpu,host=A value=1.3 3000000000",
            "cpu,host=A F=200 3000000000",
        ])
        .unwrap();

        let opt = IteratorOptions {
            expr: Some(Expr::VarRef(VarRef {
                name: "value".to_string(),
                data_type: Some(VarRefDataType::UnKnown),
            })),
            aux: vec![VarRef {
                name: "F".to_string(),
                data_type: Some(VarRefDataType::UnKnown),
            }],
            dimensions: vec!["host".to_string()],
            start_time: ql::QL_MIN_TIME,
            end_time: ql::QL_MAX_TIME,
            ascending: true,
            ..Default::default()
        };

        let itr = e.engine.create_iterator("cpu", Arc::new(opt));
        let mut itr = match itr {
            Ok(Some(itr)) => itr,
            Ok(None) => panic!("create_iterator failed, get None"),
            Err(e) => panic!("create_iterator failed: {:?}", e),
        };

        let itr = itr.as_any_mut();
        let mut fitr = {
            if let Some(fitr) = itr.downcast_mut::<FloatMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatInterruptIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatLimitIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatSortedMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<FloatIter>() {
                fitr as &mut dyn FloatIterator
            } else {
                panic!("invalid iterator");
            }
        };

        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 1000000000,
                value: 1.1,
                aux: vec![models::Val::F64(100.0f64)],
                aggregated: 0,
                none: false
            },
            "unexpected point(0): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 2000000000,
                value: 1.2,
                aux: vec![models::Val::Empty(None)],
                aggregated: 0,
                none: false
            },
            "unexpected point(1): {:?}",
            p
        );
        let p = fitr.next().unwrap();
        assert_eq!(
            p,
            query_point::FloatPoint {
                name: "cpu".to_string(),
                tags: parse_tags("host=A"),
                time: 3000000000,
                value: 1.3,
                aux: vec![models::Val::F64(200.0f64)],
                aggregated: 0,
                none: false
            },
            "unexpected point(2): {:?}",
            p
        );
        let p = fitr.next();
        assert_eq!(p, None, "expected eof: {:?}", p);

        fitr.close();

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    // Test that series id set gets updated and returned appropriately.
    #[test]
    fn test_engine_index_series_id_set() {
        let mut engine = must_open_engine("tsi1".to_string());

        // Add some series.
        engine.must_add_series(
            "cpu".to_string(),
            HashMap::from([
                ("host".as_bytes().to_vec(), "a".as_bytes().to_vec()),
                ("region".as_bytes().to_vec(), "west".as_bytes().to_vec()),
            ]),
        );
        engine.must_add_series(
            "cpu".to_string(),
            HashMap::from([
                ("host".as_bytes().to_vec(), "b".as_bytes().to_vec()),
                ("region".as_bytes().to_vec(), "west".as_bytes().to_vec()),
            ]),
        );
        engine.must_add_series(
            "cpu".to_string(),
            HashMap::from([("host".as_bytes().to_vec(), "b".as_bytes().to_vec())]),
        );
        engine.must_add_series("gpu".to_string(), HashMap::new());
        engine.must_add_series(
            "gpu".to_string(),
            HashMap::from([("host".as_bytes().to_vec(), "b".as_bytes().to_vec())]),
        );
        engine.must_add_series(
            "mem".to_string(),
            HashMap::from([("host".as_bytes().to_vec(), "z".as_bytes().to_vec())]),
        );

        // Collect series IDs.
        let mut series_id_map = HashMap::<String, u64>::new();

        let itr = engine.sfile.series_id_iterator();
        for e in itr {
            if e.series_id == 0 {
                break;
            }

            let (name, tags) =
                series_file::parse_series_key(&engine.sfile.series_key(e.series_id)).unwrap();
            let tags_hash_key = tags.hash_key();
            let key = format!("{}{}", to_str!(&name), to_str!(&tags_hash_key));
            series_id_map.insert(key, e.series_id);
        }

        for (_, id) in series_id_map.iter() {
            if !engine.series_id_set().contains(*id) {
                panic!("bitmap does not contains ID: {}", *id);
            }
        }

        // Drop all the series for the gpu measurement and they should no longer
        // be in the series ID set.
        engine.engine.delete_measurement("gpu".as_bytes()).unwrap();

        if engine
            .series_id_set()
            .contains(*series_id_map.get("gpu").unwrap())
        {
            panic!(
                "bitmap does not contain ID: {} for key {}, but should",
                series_id_map.get("gpu").unwrap(),
                "gpu"
            );
        } else if engine
            .series_id_set()
            .contains(*series_id_map.get("gpu,host=b").unwrap())
        {
            panic!(
                "bitmap does not contain ID: {} for key {}, but should",
                series_id_map.get("gpu,host=b").unwrap(),
                "gpu"
            );
        }

        series_id_map.remove("gpu");
        series_id_map.remove("gpu,host=b");

        // Drop the specific mem series
        let ditr = TestSeriesIter {
            keys: vec!["mem,host=z".as_bytes().to_vec()],
        };
        engine
            .engine
            .delete_series_range(Box::new(ditr), i64::MIN, i64::MAX)
            .unwrap();

        if engine
            .series_id_set()
            .contains(*series_id_map.get("mem,host=z").unwrap())
        {
            panic!(
                "bitmap does not contain ID: {} for key {}, but should",
                series_id_map.get("mem,host=z").unwrap(),
                "mem,host=z"
            );
        }
        series_id_map.remove("mem,host=z");

        // The rest of the keys should still be in the set.
        for (key, id) in series_id_map.iter() {
            if !engine.series_id_set().contains(*id) {
                panic!("bitmap does not contains ID: {} for key {}", *id, key);
            }
        }

        // Reopen the engine, and the series should be re-added to the bitmap.
        engine.reopen();

        // Check bitset is expected.
        let mut exp = series_set::SeriesIDSet::new(&[]);
        for (_, id) in series_id_map.iter() {
            exp.add(*id);
        }

        if !engine.series_id_set().equals(&exp) {
            panic!(
                "got bitset: {:?}, exp: {:?}",
                engine.series_id_set().to_string(),
                exp.to_string()
            );
        }

        // FIXME: if donot close engine, the test cannot return.
        engine.close();
    }

    // Ensures that deleting series from TSM files with multiple fields removes all the series
    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_delete_series() {
        // Create a few points.
        let mut p1 = must_parse_point_string("cpu,host=A value=1.1 1000000000");
        let mut p2 = must_parse_point_string("cpu,host=B value=1.2 2000000000");
        let mut p3 = must_parse_point_string("cpu,host=A sum=1.3 3000000000");

        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();

        e.write_points(&mut [p1, p2, p3]);
        super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();

        let keys = e.engine.file_store_keys();
        assert_eq!(
            keys.len(),
            3,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            3
        );

        let itr = Box::new(TestSeriesIter::new(vec!["cpu,host=A".as_bytes().to_vec()]));

        e.engine
            .delete_series_range(itr, i64::MIN, i64::MAX)
            .unwrap();

        let keys = e.engine.file_store_keys();
        assert_eq!(
            keys.len(),
            1,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            1
        );

        let exp = "cpu,host=B#!~#value";
        assert!(
            keys.contains_key(exp),
            "wrong series deleted: exp {}, got {:?}",
            exp,
            keys
        );

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    #[test]
    #[cfg(feature = "mock_compact_plan")]
    fn test_engine_delete_series_range() {
        // Create a few points.
        let p1 = must_parse_point_string("cpu,host=0 value=1.1 6000000000"); // Should not be deleted
        let p2 = must_parse_point_string("cpu,host=A value=1.2 2000000000"); // Should not be deleted
        let p3 = must_parse_point_string("cpu,host=A value=1.3 3000000000");
        let p4 = must_parse_point_string("cpu,host=B value=1.3 4000000000");
        let p5 = must_parse_point_string("cpu,host=B value=1.3 5000000000"); // Should not be deleted
        let p6 = must_parse_point_string("cpu,host=C value=1.3 1000000000");
        let p7 = must_parse_point_string("mem,host=C value=1.3 1000000000");
        let p8 = must_parse_point_string("disk,host=C value=1.3 1000000000"); // Should not be deleted

        let mut points = [p1, p2, p3, p4, p5, p6, p7, p8];

        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();

        for p in points.iter_mut() {
            let tags = p.tags();
            e.engine
                .create_series_if_not_exists(p.key(), &p.name(), tags)
                .unwrap();
        }

        e.engine.write_points(&points);

        super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();

        let keys = e.engine.file_store_keys(); // (key, type)
        assert_eq!(
            keys.len(),
            6,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            6
        );

        let itr = Box::new(TestSeriesIter::new(vec![
            "cpu,host=0".as_bytes().to_vec(),
            "cpu,host=A".as_bytes().to_vec(),
            "cpu,host=B".as_bytes().to_vec(),
            "cpu,host=C".as_bytes().to_vec(),
        ]));

        e.engine.delete_series_range(itr, 0, 3000000000).unwrap();

        let keys = e.engine.file_store_keys();
        assert_eq!(
            keys.len(),
            4,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            4
        );

        let exp = "cpu,host=B#!~#value";
        assert!(
            keys.contains_key(exp),
            "wrong series deleted: exp {}, got {:?}",
            exp,
            keys
        );

        // Check that the series still exists in the index
        let index_set = index::IndexSet::new(Arc::clone(&e.index), Arc::clone(&e.sfile), None);
        let mut iter = index_set
            .measurement_series_id_iter("cpu".as_bytes())
            .unwrap()
            .unwrap();

        let mut elem = iter.next();
        assert!(elem.is_some(), "series index mismatch: EOF, exp 2 series");
        let elem = elem.unwrap();
        assert!(elem.series_id != 0, "series id mismatch");

        // Lookup series.
        let (name, tags) = e.sfile.series(elem.series_id).unwrap();
        assert_eq!(
            &name,
            "cpu".as_bytes(),
            "series mismatch: got {:?}, exp {:?}",
            &name,
            "cpu".as_bytes()
        );

        let tags = tags.unwrap();
        if !tags.eq(&models::points::Tags::from(HashMap::from([(
            "host".as_bytes().to_vec(),
            "0".as_bytes().to_vec(),
        )])))
            && !tags.eq(&models::points::Tags::from(HashMap::from([(
                "host".as_bytes().to_vec(),
                "B".as_bytes().to_vec(),
            )])))
        {
            panic!(
                "series mismatch: got {:?}, exp either \"host=0\" or \"host=B\"",
                tags
            );
        }

        iter.close().unwrap();

        // Deleting remaining series should remove them from the series.
        let itr = Box::new(TestSeriesIter::new(vec![
            "cpu,host=0".as_bytes().to_vec(),
            "cpu,host=B".as_bytes().to_vec(),
        ]));

        e.engine.delete_series_range(itr, 0, 9000000000).unwrap();

        let index_set = index::IndexSet::new(Arc::clone(&e.index), Arc::clone(&e.sfile), None);
        let iter = index_set
            .measurement_series_id_iter("cpu".as_bytes())
            .unwrap();
        if iter.is_none() {
            e.close();
            return;
        }

        let mut iter = iter.unwrap();
        let elem = iter.next();
        assert!(
            elem.is_none(),
            "got an undeleted series id, but series should be dropped from index"
        );
        iter.close().unwrap();

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_delete_series_range_with_predicate() {
        // Create a few points.
        let p1 = must_parse_point_string("cpu,host=A value=1.1 6000000000"); // Should not be deleted
        let p2 = must_parse_point_string("cpu,host=A value=1.2 2000000000"); // Should not be deleted
        let p3 = must_parse_point_string("cpu,host=B value=1.3 3000000000");
        let p4 = must_parse_point_string("cpu,host=B value=1.3 4000000000");
        let p5 = must_parse_point_string("cpu,host=C value=1.3 5000000000"); // Should not be deleted
        let p6 = must_parse_point_string("mem,host=B value=1.3 1000000000");
        let p7 = must_parse_point_string("mem,host=C value=1.3 1000000000");
        let p8 = must_parse_point_string("disk,host=C value=1.3 1000000000"); // Should not be deleted

        let mut points = [p1, p2, p3, p4, p5, p6, p7, p8];

        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();

        for p in points.iter_mut() {
            let tags = p.tags();
            e.engine
                .create_series_if_not_exists(p.key(), &p.name(), tags)
                .unwrap();
        }

        e.engine.write_points(&points);

        super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();

        let keys = e.engine.file_store_keys(); // (key, type)
        assert_eq!(
            keys.len(),
            6,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            6
        );

        let itr = Box::new(TestSeriesIter::new(vec![
            "cpu,host=A".as_bytes().to_vec(),
            "cpu,host=B".as_bytes().to_vec(),
            "cpu,host=C".as_bytes().to_vec(),
            "mem,host=B".as_bytes().to_vec(),
            "mem,host=C".as_bytes().to_vec(),
        ]));

        e.engine
            .delete_series_range_with_predicate(
                itr,
                Some(|name: &[u8], tags: &models::Tags| -> (i64, i64, bool) {
                    if name == "mem".as_bytes() {
                        return (i64::MIN, i64::MAX, true);
                    }
                    if name == "cpu".as_bytes() {
                        for tag in tags.iter() {
                            if &tag.key == "host".as_bytes() && &tag.value == "B".as_bytes() {
                                return (i64::MIN, i64::MAX, true);
                            }
                        }
                    }

                    (i64::MIN, i64::MAX, false)
                }),
            )
            .unwrap();

        let keys = e.engine.file_store_keys();
        assert_eq!(
            keys.len(),
            3,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            3
        );

        let exps = [
            "cpu,host=A#!~#value",
            "cpu,host=C#!~#value",
            "disk,host=C#!~#value",
        ];
        for exp in exps.iter() {
            assert!(
                keys.contains_key(*exp),
                "wrong series deleted: exp {:?}, got {:?}",
                exps,
                keys
            );
        }

        // Check that the series still exists in the index
        let index_set = index::IndexSet::new(Arc::clone(&e.index), Arc::clone(&e.sfile), None);
        let mut iter = index_set
            .measurement_series_id_iter("cpu".as_bytes())
            .unwrap()
            .unwrap();

        let mut elem = iter.next();
        assert!(elem.is_some(), "series index mismatch: EOF, exp 2 series");
        let elem = elem.unwrap();
        assert!(elem.series_id != 0, "series id mismatch");

        // Lookup series.
        let (name, tags) = e.sfile.series(elem.series_id).unwrap();
        assert_eq!(
            &name,
            "cpu".as_bytes(),
            "series mismatch: got {:?}, exp {:?}",
            &name,
            "cpu".as_bytes()
        );

        let tags = tags.unwrap();
        if !tags.eq(&models::points::Tags::from(HashMap::from([(
            "host".as_bytes().to_vec(),
            "A".as_bytes().to_vec(),
        )])))
            && !tags.eq(&models::points::Tags::from(HashMap::from([(
                "host".as_bytes().to_vec(),
                "C".as_bytes().to_vec(),
            )])))
        {
            panic!(
                "series mismatch: got {:?}, exp either \"host=A\" or \"host=C\"",
                tags
            );
        }

        iter.close().unwrap();

        // Deleting remaining series should remove them from the series.
        let itr = Box::new(TestSeriesIter::new(vec![
            "cpu,host=A".as_bytes().to_vec(),
            "cpu,host=C".as_bytes().to_vec(),
        ]));

        e.engine.delete_series_range(itr, 0, 9000000000).unwrap();

        let index_set = index::IndexSet::new(Arc::clone(&e.index), Arc::clone(&e.sfile), None);
        let iter = index_set
            .measurement_series_id_iter("cpu".as_bytes())
            .unwrap();
        if iter.is_none() {
            e.close();
            return;
        }

        let mut iter = iter.unwrap();
        let elem = iter.next();
        assert!(
            elem.is_none(),
            "got an undeleted series id, but series should be dropped from index"
        );
        iter.close().unwrap();

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    // Tests that a None predicate deletes all values returned from the series iterator.
    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_delete_series_range_with_predicate_none() {
        // Create a few points.
        let p1 = must_parse_point_string("cpu,host=A value=1.1 6000000000"); // Should not be deleted
        let p2 = must_parse_point_string("cpu,host=A value=1.2 2000000000"); // Should not be deleted
        let p3 = must_parse_point_string("cpu,host=B value=1.3 3000000000");
        let p4 = must_parse_point_string("cpu,host=B value=1.3 4000000000");
        let p5 = must_parse_point_string("cpu,host=C value=1.3 5000000000"); // Should not be deleted
        let p6 = must_parse_point_string("mem,host=B value=1.3 1000000000");
        let p7 = must_parse_point_string("mem,host=C value=1.3 1000000000");
        let p8 = must_parse_point_string("disk,host=C value=1.3 1000000000"); // Should not be deleted

        let mut points = [p1, p2, p3, p4, p5, p6, p7, p8];

        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();

        for p in points.iter_mut() {
            let tags = p.tags();
            e.engine
                .create_series_if_not_exists(p.key(), &p.name(), tags)
                .unwrap();
        }

        e.engine.write_points(&points);

        super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();

        let keys = e.engine.file_store_keys(); // (key, type)
        assert_eq!(
            keys.len(),
            6,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            6
        );

        let itr = Box::new(TestSeriesIter::new(vec![
            "cpu,host=A".as_bytes().to_vec(),
            "cpu,host=B".as_bytes().to_vec(),
            "cpu,host=C".as_bytes().to_vec(),
            "mem,host=B".as_bytes().to_vec(),
            "mem,host=C".as_bytes().to_vec(),
        ]));

        let predicate: Option<fn(&[u8], &models::Tags) -> (i64, i64, bool)> = None;
        e.engine
            .delete_series_range_with_predicate(itr, predicate)
            .unwrap();

        let keys = e.engine.file_store_keys();
        assert_eq!(
            keys.len(),
            1,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            1
        );

        // Check that the series still exists in the index
        let index_set = index::IndexSet::new(Arc::clone(&e.index), Arc::clone(&e.sfile), None);
        let mut iter = index_set
            .measurement_series_id_iter("cpu".as_bytes())
            .unwrap();
        if iter.is_none() {
            e.close();
            return;
        }

        let mut iter = iter.unwrap();
        let mut elem = iter.next();
        assert!(elem.is_some(), "series index mismatch: EOF, exp 2 series");
        let elem = elem.unwrap();
        assert!(elem.series_id != 0, "series id mismatch");

        // Check that disk series still exists
        let mut iter = index_set
            .measurement_series_id_iter("disk".as_bytes())
            .unwrap()
            .unwrap();

        let elem = iter.next();
        assert!(
            elem.is_none(),
            "got an undeleted series id, but series should be dropped from index"
        );
        let elem = elem.unwrap();
        assert!(
            elem.series_id != 0,
            "got an undeleted series id, but series should be dropped from index"
        );

        iter.close().unwrap();

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_delete_series_range_with_predicate_flush_batch() {
        // Create a few points.
        let p1 = must_parse_point_string("cpu,host=A value=1.1 6000000000"); // Should not be deleted
        let p2 = must_parse_point_string("cpu,host=A value=1.2 2000000000"); // Should not be deleted
        let p3 = must_parse_point_string("cpu,host=B value=1.3 3000000000");
        let p4 = must_parse_point_string("cpu,host=B value=1.3 4000000000");
        let p5 = must_parse_point_string("cpu,host=C value=1.3 5000000000"); // Should not be deleted
        let p6 = must_parse_point_string("mem,host=B value=1.3 1000000000");
        let p7 = must_parse_point_string("mem,host=C value=1.3 1000000000");
        let p8 = must_parse_point_string("disk,host=C value=1.3 1000000000"); // Should not be deleted

        let mut points = [p1, p2, p3, p4, p5, p6, p7, p8];

        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();

        for p in points.iter_mut() {
            let tags = p.tags();
            e.engine
                .create_series_if_not_exists(p.key(), &p.name(), tags)
                .unwrap();
        }

        e.engine.write_points(&points);

        super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();

        let keys = e.engine.file_store_keys(); // (key, type)
        assert_eq!(
            keys.len(),
            6,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            6
        );

        let itr = Box::new(TestSeriesIter::new(vec![
            "cpu,host=A".as_bytes().to_vec(),
            "cpu,host=B".as_bytes().to_vec(),
            "cpu,host=C".as_bytes().to_vec(),
            "mem,host=B".as_bytes().to_vec(),
            "mem,host=C".as_bytes().to_vec(),
        ]));

        e.engine
            .delete_series_range_with_predicate(
                itr,
                Some(|name: &[u8], tags: &models::Tags| -> (i64, i64, bool) {
                    if name == "mem".as_bytes() {
                        return (1000000000, 1000000000, true);
                    }
                    if name == "cpu".as_bytes() {
                        for tag in tags.iter() {
                            if &tag.key == "host".as_bytes() && &tag.value == "B".as_bytes() {
                                return (3000000000, 4000000000, true);
                            }
                        }
                    }

                    (i64::MIN, i64::MAX, false)
                }),
            )
            .unwrap();

        let keys = e.engine.file_store_keys();
        assert_eq!(
            keys.len(),
            3,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            3
        );

        let exps = [
            "cpu,host=A#!~#value",
            "cpu,host=C#!~#value",
            "disk,host=C#!~#value",
        ];
        for exp in exps.iter() {
            assert!(
                keys.contains_key(*exp),
                "wrong series deleted: exp {:?}, got {:?}",
                exps,
                keys
            );
        }

        // Check that the series still exists in the index
        let index_set = index::IndexSet::new(Arc::clone(&e.index), Arc::clone(&e.sfile), None);
        let mut iter = index_set
            .measurement_series_id_iter("cpu".as_bytes())
            .unwrap()
            .unwrap();

        let mut elem = iter.next();
        assert!(elem.is_some(), "series index mismatch: EOF, exp 2 series");
        let elem = elem.unwrap();
        assert!(elem.series_id != 0, "series id mismatch");

        // Lookup series.
        let (name, tags) = e.sfile.series(elem.series_id).unwrap();
        assert_eq!(
            &name,
            "cpu".as_bytes(),
            "series mismatch: got {:?}, exp {:?}",
            &name,
            "cpu".as_bytes()
        );

        let tags = tags.unwrap();
        if !tags.eq(&models::points::Tags::from(HashMap::from([(
            "host".as_bytes().to_vec(),
            "A".as_bytes().to_vec(),
        )])))
            && !tags.eq(&models::points::Tags::from(HashMap::from([(
                "host".as_bytes().to_vec(),
                "C".as_bytes().to_vec(),
            )])))
        {
            panic!(
                "series mismatch: got {:?}, exp either \"host=A\" or \"host=C\"",
                tags
            );
        }

        iter.close().unwrap();

        // Deleting remaining series should remove them from the series.
        let itr = Box::new(TestSeriesIter::new(vec![
            "cpu,host=A".as_bytes().to_vec(),
            "cpu,host=C".as_bytes().to_vec(),
        ]));

        e.engine.delete_series_range(itr, 0, 9000000000).unwrap();

        let index_set = index::IndexSet::new(Arc::clone(&e.index), Arc::clone(&e.sfile), None);
        let iter = index_set
            .measurement_series_id_iter("cpu".as_bytes())
            .unwrap();
        if iter.is_none() {
            e.close();
            return;
        }

        let mut iter = iter.unwrap();
        let elem = iter.next();
        assert!(
            elem.is_none(),
            "got an undeleted series id, but series should be dropped from index"
        );

        iter.close().unwrap();

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_delete_series_range_outside_time() {
        // Create a few points.
        let p1 = must_parse_point_string("cpu,host=A value=1.1 1000000000"); // Should not be deleted

        let mut points = [p1];

        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();

        for p in points.iter_mut() {
            let tags = p.tags();
            e.engine
                .create_series_if_not_exists(p.key(), &p.name(), tags)
                .unwrap();
        }

        e.engine.write_points(&points);

        super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();

        let keys = e.engine.file_store_keys(); // (key, type)
        assert_eq!(
            keys.len(),
            1,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            1
        );

        let itr = Box::new(TestSeriesIter::new(vec!["cpu,host=A".as_bytes().to_vec()]));

        e.engine.delete_series_range(itr, 0, 0).unwrap();

        let keys = e.engine.file_store_keys();
        assert_eq!(
            keys.len(),
            1,
            "series count mismatch: got {}, exp {}",
            keys.len(),
            1
        );

        let exp = "cpu,host=A#!~#value";
        assert!(
            keys.contains_key(exp),
            "wrong series deleted: exp {:?}, got {:?}",
            exp,
            keys
        );

        // Check that the series still exists in the index
        let mut iter = e
            .index
            .measurement_series_id_iter("cpu".as_bytes())
            .unwrap()
            .unwrap();

        let mut elem = iter.next();
        assert!(elem.is_some(), "series index mismatch: EOF, exp 1 series");
        let elem = elem.unwrap();
        assert!(elem.series_id != 0, "series id mismatch");

        // Lookup series.
        let (name, tags) = e.sfile.series(elem.series_id).unwrap();
        assert_eq!(
            &name,
            "cpu".as_bytes(),
            "series mismatch: got {:?}, exp {:?}",
            &name,
            "cpu".as_bytes()
        );

        let tags = tags.unwrap();
        if !tags.eq(&models::points::Tags::from(HashMap::from([(
            "host".as_bytes().to_vec(),
            "A".as_bytes().to_vec(),
        )]))) {
            panic!("series mismatch: got {:?}, exp either \"host=A\"", tags);
        }

        iter.close().unwrap();
        drop(iter); // must drop iter to release index.partition.file_set reference count

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_last_modified() {
        // Create a few points.
        let p1 = must_parse_point_string("cpu,host=A value=1.1 1000000000");
        let p2 = must_parse_point_string("cpu,host=B value=1.2 2000000000");
        let p3 = must_parse_point_string("cpu,host=A sum=1.3 3000000000");

        let mut points = [p1, p2, p3];

        let mut e = Engine::new("tsi1".to_string());
        e.engine.set_enabled(false);
        e.engine.open().unwrap();

        e.engine.write_points(&points);

        let lm = e.engine.last_modified();
        if lm.is_zero() {
            panic!("expected non-zero time, got {:?}", lm);
        }

        e.engine.set_enabled(true);

        // Artificial sleep added due to filesystems caching the mod time
        // of files.  This prevents the WAL last modified time from being
        // returned and newer than the filestore's mod time.

        std::thread::sleep(std::time::Duration::from_secs(2)); // // Covers most filesystems.

        super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();

        let lm2 = e.engine.last_modified();
        if lm == lm2 {
            panic!(
                "expected time change, got true, exp false: {:?} == {:?}",
                lm, lm2
            );
        }

        let itr = Box::new(TestSeriesIter::new(vec!["cpu,host=A".as_bytes().to_vec()]));
        e.engine
            .delete_series_range(itr, i64::MIN, i64::MAX)
            .unwrap();

        let lm3 = e.engine.last_modified();
        if lm2 == lm3 {
            panic!(
                "expected time change, got true, exp false: {:?} == {:?}",
                lm, lm2
            );
        }

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_snapshots_disabled() {
        let sfile = Arc::new(must_open_series_file().0);

        // Generate temporary file.
        let dir = Arc::new(must_temp_tsm_dir().into_path());
        let wal_path = Arc::new(dir.join("wal"));
        let index_wal_path = Arc::new(dir.join("index_wal_path"));
        let vlog_path = Arc::new(dir.join("vlog_path"));

        // Create a tsm1 engine.
        let db = dir.file_name().unwrap().to_str().unwrap().to_string();
        let mut opt = EngineOptions::default();
        opt.compaction_limiter = None; // close level compaction.
        let idx = Arc::new(crate::index::must_open_index(
            1,
            db,
            &dir.join("index"),
            Arc::new(SeriesIDSet::new(&[])),
            Arc::clone(&sfile),
            &opt,
        ));

        let mut e = super::Engine::new(
            1,
            Arc::clone(&idx),
            Arc::clone(&dir),
            wal_path,
            index_wal_path,
            vlog_path,
            Arc::clone(&sfile),
            opt,
        )
        .unwrap();

        e.set_enabled(false);
        e.open().unwrap();

        // Make sure Snapshots are disabled.
        e.set_compactions_enabled(false);
        e.inner.read().compactor.disable_snapshots();

        // Writing a snapshot should not fail when the snapshot is empty
        // even if snapshots are disabled.
        super::Engine::write_snapshot(true, Arc::clone(&e.inner)).unwrap();

        sfile.close().unwrap();
        idx.close().unwrap();

        e.close().unwrap();

        std::fs::remove_dir_all(dir.as_path());
    }

    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_should_compact_cache() {
        let now = common_util::time::Time::now();

        let mut e = Engine::new("tsi1".to_string());
        e.engine.set_enabled(false);
        e.engine.open().unwrap();

        {
            let mut inner = e.engine.inner.write();
            inner.cache_flush_memory_size_threshold = 1024;
            inner.cache_flush_write_cold_duration = std::time::Duration::from_mins(1);

            if inner.should_compact_cache(now) {
                panic!("nothing written to cache, so should not compact");
            }
        }

        e.write_points_string(&["m,k=v f=3i"]).unwrap();

        {
            let mut inner = e.engine.inner.write();

            if inner.should_compact_cache(now) {
                panic!(
                    "cache size < flush threshold and nothing written to FileStore, so should not compact"
                );
            }

            if !inner
                .should_compact_cache(now.checked_add(std::time::Duration::from_hours(1)).unwrap())
            {
                panic!(
                    "last compaction was longer than flush write cold threshold, so should compact"
                );
            }

            inner.cache_flush_memory_size_threshold = 1;
            if !inner.should_compact_cache(now) {
                panic!("cache size > flush threshold, so should compact");
            }
        }

        // FIXME: if donot close engine, the test cannot return.
        e.close();
    }

    // // Ensure engine can create an ascending cursor for cache and tsm values.
    // #[test]
    // fn test_engine_create_cursor_ascending() {
    //     let mut e = must_open_engine("tsi1".to_string());

    //     e.engine
    //         .measurement_fields("cpu".as_bytes())
    //         .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
    //         .unwrap();
    //     e.engine
    //     .create_series_if_not_exists(
    //         "cpu,host=A".as_bytes(),
    //         "cpu".as_bytes(),
    //         models::Tags::from(HashMap::from([(
    //             "host".as_bytes().to_vec(),
    //             "A".as_bytes().to_vec(),
    //         )])),
    //     )
    //     .unwrap();

    //     e.write_points_string(&[
    //         "cpu,host=A value=1.1 1",
    //         "cpu,host=A value=1.2 2",
    //         "cpu,host=A value=1.3 3",
    //     ]).unwrap();

    //     e.must_write_snapshot();

    //     e.write_points_string(&[
    //         "cpu,host=A value=10.1 10",
    //         "cpu,host=A value=11.2 11",
    //         "cpu,host=A value=12.3 12",
    //     ]).unwrap();

    // }

    // // Ensure engine can create an ascending cursor for tsm values.
    // #[test]
    // fn test_engine_create_cursor_descending() {}

    // This test ensures that "sync: WaitGroup is reused before previous Wait has returned" is
    // is not raised.
    #[test]
    fn test_engine_disable_enable_compactions_concurrent() {
        let e = Arc::new(RwLock::new(must_open_engine("tsi1".to_string())));

        let wg = WaitGroup::new();
        wg.add(2);

        let wg1 = wg.clone();
        let e1 = Arc::clone(&e);
        spawn_blocking_global(move || {
            let e = e1.read();
            for i in 0..1000 {
                e.engine.set_compactions_enabled(true);
                e.engine.set_compactions_enabled(false);
            }
            wg1.done();
        });

        let wg2 = wg.clone();
        let e2 = Arc::clone(&e);
        spawn_blocking_global(move || {
            let e = e2.read();
            for i in 0..1000 {
                e.engine.set_compactions_enabled(false);
                e.engine.set_compactions_enabled(true);
            }
            wg2.done();
        });

        let done = tokio_util::sync::CancellationToken::new();
        let done2 = done.clone();
        spawn_blocking_global(move || {
            wg.wait();
            done2.cancel();
        });

        block_on_global(async {
            tokio::select! {
                _ = done.cancelled() => {}
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    panic!("timed out after 30 seconds waiting for waitgroup")
                }
            }
        });

        // FIXME: if donot close engine, the test cannot return.
        e.write().close();
    }

    // TODO: use radix tree to check series type confilict
    // #[test]
    // fn test_engine_write_points_type_conflict() {
    //     // os.Setenv("INFLUXDB_SERIES_TYPE_CHECK_ENABLED", "1")
    //     // defer os.Unsetenv("INFLUXDB_SERIES_TYPE_CHECK_ENABLED")
    // }

    // TODO: use radix tree to check series type confilict
    // #[test]
    // fn test_engine_write_points_reload() {
    //     // t.Skip("Disabled until INFLUXDB_SERIES_TYPE_CHECK_ENABLED is enabled by default")

    //     let mut e = must_open_engine("tsi1".to_string());

    //     e.write_points_string(&["cpu,host=A value=1.1 1"]).unwrap();

    //     // Series type should be a float
    //     let typ = e
    //         .engine
    //         .field_type(super::series_field_key(
    //             "cpu,host=A".to_string(),
    //             "value".to_string(),
    //         ).as_bytes())
    //         .unwrap();

    //     assert_eq!(
    //         typ,
    //         models::points::FLOAT,
    //         "field type mismatch: got {}, exp {}",
    //         typ,
    //         models::points::FLOAT
    //     );

    //     super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();

    //     e.reopen();

    //     match e.write_points_string(&["cpu,host=A value=1i 1"]) {
    //         Ok(_) => panic!("expected field type conflict"),
    //         Err(e) => match &e {
    //             engine::Error::Cache { source } => match source {
    //                 crate::engine::tsm1::cache::Error::ErrFieldTypeConflict => {},
    //                 _ => panic!("expected field type conflict, got: {:?}", source),
    //             },
    //             engine::Error::MeasurementFields { source } => {
    //                 match source {
    //                     crate::engine::tsm1::measurement_fields::Error::FieldTypeConflict => {},
    //                     _ => panic!("expected field type conflict, got: {:?}", source),
    //                 }
    //             },
    //             _ => panic!("expected field type conflict, got: {:?}", e),
    //         }
    //     }

    //     e.close();
    // }

    #[test]
    #[cfg(feature = "mock_compact_plan")] // mock the planner so compactions don't run during the test
    fn test_engine_invalid_utf8() {
        let name: &[u8] = &[255, 112, 114, 111, 99]; // A known invalid UTF-8 string
        let field: &[u8] = &[255, 110, 101, 116]; // A known invalid UTF-8 string

        // Create a string from the invalid UTF-8 bytes
        let point_str = format!(
            "{:?},host=A {}=1.1 6000000000",
            String::from_utf8_lossy(name),
            String::from_utf8_lossy(field)
        );
        let mut p = must_parse_point_string(&point_str);

        let mut e = Engine::new("tsi1".to_string());
        e.engine.open().unwrap();

        let tags = p.tags();
        e.engine
            .create_series_if_not_exists(p.key(), &p.name(), tags)
            .unwrap();

        e.engine.write_points(&[p]);

        // Re-open the engine
        e.reopen();

        e.close();
    }

    #[test]
    #[ignore]
    fn test_engine_write_large_parallel() {
        let e = Arc::new(must_open_engine("tsi1".to_string()));
        println!("### path: {:?}", e.engine.path());

        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();

        let now = std::time::Instant::now();
        let sz = 200000 * 50;
        let num_cpus = 16;
        let points = Arc::new(generate_data_with_tag_count(sz, num_cpus, 10));
        println!(
            "### generate {} points elapsed: {:?}, now: {:?}",
            sz * num_cpus,
            now.elapsed(),
            common_util::time::Time::now()
        );

        let now = std::time::Instant::now();
        let wg = WaitGroup::new();
        for i in 0..num_cpus {
            let wg = wg.clone();
            wg.add(1);
            let points = Arc::clone(&points);
            let e = Arc::clone(&e);
            let (from, to) = (i * sz, (i + 1) * sz);
            spawn_blocking_global(move || {
                let mut start = from;
                while start + 40000 < to {
                    e.engine
                        .write_points(&points.as_slice()[start..start + 40000])
                        .unwrap();
                    start += 40000;
                }
                if start < to {
                    e.engine
                        .write_points(&points.as_slice()[start..to])
                        .unwrap();
                }
                drop(e);
                wg.done();
            });
        }
        wg.wait();
        println!(
            "### {} tasks, each task write {} points,  total elapsed {:?}, now: {:?}",
            num_cpus,
            sz,
            now.elapsed(),
            common_util::time::Time::now()
        );

        Arc::into_inner(e).unwrap().close_without_remove_file();
    }

    use std::io::{BufRead, BufReader};
    #[test]
    #[ignore]
    fn test_write_large_from_file() {
        let e = Arc::new(must_open_engine("tsi1".to_string()));
        println!("### path: {:?}", e.engine.path());

        // 创建索引
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_user".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_system".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_idle".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_nice".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_iowait".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_irq".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_softirq".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_steal".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_guest".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("usage_guest_nice".as_bytes(), ql::FLOAT)
            .unwrap();

        // read from file
        // let now: std::time::Instant = std::time::Instant::now();
        // let sz = 200000 * 50;
        // let num_cpus = 16;
        // let points = Arc::new(generate_data_with_tag_count(sz, num_cpus, 10));
        // println!(
        //     "### generate {} points elapsed: {:?}, now: {:?}",
        //     sz * num_cpus,
        //     now.elapsed(),
        //     common_util::time::Time::now()
        // );

        // ///////////////////////////////////////////////////////////////
        // ///////////////////////////////////////////////////////////////
        // ///////////////////////////////////////////////////////////////

        // let sz = 200000 * 50;
        // let num_cpus = 16;

        const THREAD_COUNT: usize = 32;
        const CHUNK_SIZE: usize = 3000;

        let file =
            std::fs::File::open("/home/shuailiu/Projects/tsbs_data/influx_data_1000_10_1s_2d.lp")
                .unwrap();
        let reader = BufReader::new(file);

        let now = std::time::Instant::now();

        let mut senders = Vec::with_capacity(THREAD_COUNT);
        // let mut handles = Vec::with_capacity(THREAD_COUNT);

        let wg = WaitGroup::new();
        for _ in 0..THREAD_COUNT {
            let wg = wg.clone();
            wg.add(1);

            let (tx, rx) = std::sync::mpsc::channel::<Vec<models::Point>>();
            let e = Arc::clone(&e);

            // let handle = thread::spawn(move || {
            //     while let Ok(chunk) = rx.recv() {
            //         e.engine.write_points(&chunk);
            //     }
            // });

            spawn_blocking_global(move || {
                while let Ok(chunk) = rx.recv() {
                    e.engine
                        .write_points(&chunk)
                        .expect("### engine.write_points failed: ");
                }

                drop(e);
                wg.done();
            });

            senders.push(tx);
            // handles.push(handle);
        }

        let mut buffer = Vec::with_capacity(CHUNK_SIZE);
        let mut chunk_index = 0;

        for line in reader.lines() {
            let line = line.unwrap();

            let p = must_parse_point_string(&line);

            buffer.push(p);

            if buffer.len() >= CHUNK_SIZE {
                let target_thread = chunk_index % THREAD_COUNT;
                senders[target_thread]
                    .send(buffer)
                    .expect("Failed to send chunk");

                buffer = Vec::with_capacity(CHUNK_SIZE);
                chunk_index += 1;
            }
        }

        // send the last data
        if !buffer.is_empty() {
            let target_thread = chunk_index % THREAD_COUNT;
            senders[target_thread]
                .send(buffer)
                .expect("Failed to send last chunk");
        }

        // notify threads to exit
        drop(senders);

        // wait for all threads close
        // for handle in handles {
        //     handle.join().unwrap();
        // }

        wg.wait();

        println!(
            "### {} tasks, each task write {} points,  total elapsed {:?}, now: {:?}",
            THREAD_COUNT,
            CHUNK_SIZE,
            now.elapsed(),
            common_util::time::Time::now()
        );

        println!("✅ All data written successfully, in ordered assignment.");

        // ////////////////////////////////////////
        // ////////////////////////////////////////
        // ////////////////////////////////////////

        // write concurrently
        // let now = std::time::Instant::now();
        // let wg = WaitGroup::new();
        // for i in 0..num_cpus {
        //     let wg = wg.clone();
        //     wg.add(1);
        //     let points = Arc::clone(&points);
        //     let e = Arc::clone(&e);
        //     let (from, to) = (i * sz, (i + 1) * sz);
        //     spawn_blocking_global(move || {
        //         let mut start = from;
        //         while start + 40000 < to {
        //             e.engine
        //                 .write_points(&points.as_slice()[start..start + 40000])
        //                 .unwrap();
        //             start += 40000;
        //         }
        //         if start < to {
        //             e.engine
        //                 .write_points(&points.as_slice()[start..to])
        //                 .unwrap();
        //         }
        //         drop(e);
        //         wg.done();
        //     });
        // }
        // wg.wait();
        // println!(
        //     "### {} tasks, each task write {} points,  total elapsed {:?}, now: {:?}",
        //     num_cpus,
        //     sz,
        //     now.elapsed(),
        //     common_util::time::Time::now()
        // );

        Arc::into_inner(e).unwrap().close_without_remove_file();
    }

    /*
        1. ReefsDB, disable vlog, 10G,2G,1000
        path: /tmp/tsm1-testjWlZAK
        24.599105ms -> 305.002816ms
        29.102555ms -> 316.21383ms
        24.339926ms -> 306.971369ms

        2. ReefsDB, enable vlog, 10G,2G,4000
        path: /tmp/tsm1-testAx5qVu
        size: 2.3G
        ### generate 320000000 points elapsed: 239.276610515s
        ### 32 tasks, each task write 10000000 points,  total elapsed 45.069309636s (7,111,111 points/s)
        ### query start_time: 1000000000, end_time: 20000001000000000, estimated total_count: 625001
        ### create iter elapsed: 126.838715ms
        ### query 625001 points(totoal 320000000 points), elapsed 383.156702ms
        10.66485ms -> 430.228373ms
        11.653937ms -> 447.773934ms
        10.498957ms -> 429.088362ms

        3. ReefsDB, enable vlog, use vlog_wal, 10G,2G,4000
        path: /tmp/tsm1-testDa8lsj
        size: 2.3G
        ### generate 320000000 points elapsed: 188.437981655s
        ### 32 tasks, each task write 10000000 points,  total elapsed 24.385845455s (12,800,000 points/s)
        ### query start_time: 1000000000, end_time: 20000001000000000, estimated total_count: 625001
        ### create iter elapsed: 11.108661ms
        ### query 625001 points(totoal 320000000 points), elapsed 428.63519ms


        4. ReefsDB, enable vlog, disable wal, 10G,2G,4000
        path: /tmp/tsm1-testdNW1qj/
        size: 2.3G
        ### generate 320000000 points elapsed: 192.723803265s
        ### 32 tasks, each task write 10000000 points,  total elapsed 6.59475099s (48,523,439 points/s)
        ### query start_time: 1000000000, end_time: 20000001000000000, estimated total_count: 625001
        ### create iter elapsed: 16.12761ms
        ### query 625001 points(totoal 320000000 points), elapsed 434.706082ms

        5. influxdb, 10G,2G,1000
        path: /tmp/tsm1-3811352398
        size: 2.3G
        #### generate 320000000 points, elapsed: 5m37.867824024s
        ### 32 tasks, each task write 10000000 points,  total elapsed 50.654451633s (6,400,000 points/s)
        ### query startTime: 1000000000, endTime: 20000001000000000, estimated totalCount: 625001
        ### create iterator elapsed 666.058636ms
        ### query 625001 points(total 320000000 points) elapsed 215.802121ms

        6. influxdb, disable wal, 10G,2G,1000
        path: /tmp/tsm1-3811352398
        size: 2.3G
        #### generate 320000000 points, elapsed: 5m37.534473975s
        ### 32 tasks, each task write 10000000 points,  total elapsed 42.956595113s (7,449,379 points/s)
        ### create iterator elapsed 9.632774ms
        ### query 625001 points(total 320000000 points) elapsed 646.337886ms

        compact cache:
        1. influxdb: (190MB/s)
            2,063MB -> 11s
            693MB -> 3.7s
        2. ReefsDB: (190MB/s)
            2167 MB -> 21.4s
            2518 MB -> 9s
            196 MB -> 1s
        3. ReefsDB_enable_vlog: (482MB/s)
            3,619MB -> 7.5s
            1,263MB -> 3.3s
    */
    #[test]
    #[ignore]
    fn test_engine_create_iter_with_large_write() {
        // Note: If we already have a complete engine, just open the engine
        // 1. new engine
        let e = Arc::new(must_open_engine("tsi1".to_string()));
        // 2. enable vlog
        // NOTE: set vlog_enabled=true
        // DEFAULT_MAX_POINTS_PER_BLOCK = 4 * 1000
        // let e = Arc::new(must_open_engine_with_path(
        //     "tsi1".to_string(),
        //     "/path/to/engine",
        // ));
        // 3. disable vloag
        // NOTE: set vlog_enabled=false
        // DEFAULT_MAX_POINTS_PER_BLOCK = 1000
        // let e = Arc::new(must_open_engine_with_path(
        //     "tsi1".to_string(),
        //     "/path/to/engine",
        // ));

        println!("### path: {:?}", e.engine.path());

        // Force compact cache.
        // super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();
        // return;

        let sz = 200000 * 50;
        let num_cpus = num_cpus::get();
        let tag_count = num_cpus;

        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();

        for i in 1..=tag_count {
            e.engine
                .create_series_if_not_exists(
                    format!("cpu,host={:08}", i).as_bytes(),
                    "cpu".as_bytes(),
                    models::Tags::from(HashMap::from([(
                        "host".as_bytes().to_vec(),
                        format!("{:08}", i).as_bytes().to_vec(),
                    )])),
                )
                .unwrap();
        }

        // ////////////////////////////////////////////////////
        // /////////// generate and write points //////////////

        let now = std::time::Instant::now();
        let points = Arc::new(generate_data_with_tag_count(sz, num_cpus, tag_count));
        println!(
            "### generate {} points elapsed: {:?}",
            sz * num_cpus,
            now.elapsed()
        );

        let now = std::time::Instant::now();
        let wg = WaitGroup::new();
        for i in 0..num_cpus {
            let wg = wg.clone();
            wg.add(1);
            let points = Arc::clone(&points);
            let e = Arc::clone(&e);
            let (from, to) = (i * sz, (i + 1) * sz);
            spawn_blocking_global(move || {
                let mut start = from;
                while start + 40000 < to {
                    e.engine
                        .write_points(&points.as_slice()[start..start + 40000])
                        .unwrap();
                    start += 40000;
                }
                if start < to {
                    e.engine
                        .write_points(&points.as_slice()[start..to])
                        .unwrap();
                }
                drop(e);
                wg.done();
            });
        }
        wg.wait();
        println!(
            "### {} tasks, each task write {} points,  total elapsed {:?}",
            num_cpus,
            sz,
            now.elapsed()
        );

        std::thread::sleep(std::time::Duration::from_secs(60)); // wait for all compactions
        let cache_size = e.engine.cache().size();
        if cache_size > 0 {
            let now = std::time::Instant::now();
            super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();
            println!(
                "\twrite_snapshot before query/close, cache size: {} MB, elapsed: {:?}",
                cache_size / 1024 / 1024,
                now.elapsed()
            );
        }

        // ////////////////////////////////////////////////////
        // //////////// create iter ///////////////////////////

        // let start_time = rand::thread_rng().gen_range(1..=sz as i64) * 1_000_000_000; // ns
        // let end_time = start_time + 2 * (sz as i64) * 1_000_000_000;

        let start_time = 1 * 1_000_000_000;
        let end_time = start_time + (2 * sz * 1_000_000_000) as i64; // 10000000000000000

        let opt = Arc::new(IteratorOptions {
            vlog_enabled: true,
            expr: Some(Expr::VarRef(VarRef {
                name: "value".to_string(),
                data_type: Some(VarRefDataType::Float),
            })),
            // aux: vec![ql::VarRef {
            //     val: "value",
            //     typ: ql::FLOAT,
            // }],
            interval: Some(TimeDimension {
                interval: Expr::Literal(Literal::Duration(0)),
                offset: None,
            }),
            dimensions: vec![], // TODO: None
            group_by: std::collections::HashSet::new(),
            // condition: Some(Box::new(BinaryExpr {
            //     op: Token::OR,
            //     lhs: Some(Box::new(BinaryExpr {
            //         op: Token::EQ,
            //         lhs: Some(Box::new(VarRef {
            //             val: "host",
            //             typ: ql::ats::TAG,
            //         })),
            //         rhs: Some(Box::new(StringLiteral {
            //             val: "00000001".to_string(),
            //         })),
            //     })),
            //     rhs: Some(Box::new(BinaryExpr {
            //         op: Token::EQ,
            //         lhs: Some(Box::new(VarRef {
            //             val: "host",
            //             typ: ql::ats::TAG,
            //         })),
            //         rhs: Some(Box::new(StringLiteral {
            //             val: "00000002".to_string(),
            //         })),
            //     })),
            // })),
            condition: Some(WhereClause::new(ConditionalExpression::Binary(
                ConditionalBinary {
                    lhs: Box::new(ConditionalExpression::Expr(Box::new(Expr::VarRef(
                        VarRef {
                            name: "host".to_string(),
                            data_type: Some(VarRefDataType::Tag),
                        },
                    )))),
                    op: ConditionalOperator::Eq,
                    rhs: Box::new(ConditionalExpression::Expr(Box::new(Expr::Literal(
                        Literal::String("00000001".to_string()),
                    )))),
                },
            ))),
            start_time,
            end_time, // include end_time
            ascending: true,
            // Always request an ordered output for the top level iterators.
            // The emitter will always emit points as ordered.
            ordered: true,
            interrupt: Some(CancellationToken::new()),
            // limit: 10,
            ..Default::default()
        });

        let total_count = (end_time - start_time) / 1_000_000_000 / (tag_count as i64) + 1;

        println!(
            "### query start_time: {}, end_time: {}, estimated total_count: {}",
            start_time, end_time, total_count
        );

        let now = std::time::Instant::now();
        let iter = e
            .engine
            .create_iterator("cpu", Arc::clone(&opt))
            .unwrap()
            .unwrap();

        println!("### create iter elapsed: {:?}", now.elapsed());

        let now = std::time::Instant::now();

        let query_count = drain_expr_iter(Arc::clone(&opt), iter, total_count, true);
        // let query_count = drain_aux_iter(Arc::clone(&opt), iter, total_count, true);

        println!(
            "### query {} points(totoal {} points), elapsed {:?}",
            query_count,
            sz * num_cpus,
            now.elapsed()
        );

        // Arc::into_inner(e).unwrap().close();
        Arc::into_inner(e).unwrap().close_without_remove_file();
    }

    fn generate_data(sz: usize, num_cpus: usize) -> Vec<models::points::Point> {
        let mut points = Vec::with_capacity(sz * num_cpus);
        for i in 0..sz * num_cpus {
            let p = must_parse_point_string(&format!("cpu,host={} value={}", i, i));
            points.push(p);
        }

        points
    }

    pub fn generate_data_with_tag_count(
        sz: usize,
        num_cpus: usize,
        tag_count: usize,
    ) -> Vec<models::points::Point> {
        let mut points = Vec::with_capacity(sz * num_cpus);
        for i in 0..sz * num_cpus {
            // 1. sequence value
            // let mut p = Point::new(
            //     format!("cpu,host={:08}", i % tag_count).as_bytes(),
            //     format!("value={}", i).as_bytes(),
            //     &[],
            // );
            // p.time = Time::from_timestamp_nanos((i + 1) as i64 * 1_000_000_000);

            // 2. random value
            let mut p = Point::new(
                format!("cpu,host={:08}", i % tag_count + 1).as_bytes(),
                format!("value={}", rand::thread_rng().gen_range(-40.0..1.3e5)).as_bytes(),
                &[],
            );
            p.time = Time::from_timestamp_nanos((i + 1) as i64 * 1_000_000_000);
            points.push(p);

            if (i + 1) % 10000000 == 0 {
                println!("generate point count: {}", i + 1);
            }
        }

        points
    }

    #[cfg(test)]
    #[ctor::ctor]
    fn init_runtime() {
        let runtime_opt = common_util::runtime::global::RuntimeOptions::default();
        common_util::runtime::global::init_global_runtimes(&runtime_opt);
    }

    // Engine is a test wrapper for tsm1.Engine.
    pub struct Engine {
        pub engine: super::Engine,
        root: PathBuf,
        index_path: PathBuf,
        index_type: String,
        vlog_enabled: bool,
        pub index: Arc<crate::index::tsi1::index::Index>,
        pub sfile: Arc<crate::series_file::SeriesFile>,
    }

    unsafe impl Send for Engine {}

    impl Engine {
        /// Returns a new instance of Engine at a temporary location.
        fn new(index: String) -> Self {
            Self::with_path(index, "")
        }

        fn with_path(index: String, path: impl AsRef<Path>) -> Self {
            Self::with_path_and_vlog(index, path, false)
        }

        fn with_vlog(index: String) -> Self {
            Self::with_path_and_vlog(index, "", true)
        }

        fn with_path_and_vlog(index: String, path: impl AsRef<Path>, vlog_enabled: bool) -> Self {
            let root = if path.as_ref().as_os_str().is_empty() {
                tempfile::TempDir::with_prefix("tsm1-test")
                    .expect("unable to create tsm temporary working directory")
                    .into_path()
            } else {
                path.as_ref().to_path_buf()
            };

            let db = "db0";
            let db_path = root.join("data").join(db);

            fs::create_dir_all(&db_path).unwrap();
            let permissions = fs::Permissions::from_mode(0o777);
            fs::set_permissions(&db_path, permissions).unwrap();

            // Setup series file.
            let mut sfile = SeriesFile::new(db_path.join(SERIES_FILE_DIRECTORY));
            sfile.open().unwrap();
            let sfile = Arc::new(sfile);

            let mut opt = EngineOptions::default();
            // opt.compaction_limiter = None; // close level compaction.
            // opt.compaction_throughput_limiter = None; // close write snapshot rate limit
            opt.index_version = index.clone();
            // opt.wal_enabled = false;
            // opt.vlog_enabled = true; // open vlog engine
            opt.vlog_enabled = vlog_enabled;
            if vlog_enabled {
                opt.vlog_config.min_vlog_size = 0;
                opt.vlog_config.max_vlog_writers = 1;
            }

            // // Initialise series id sets. Need to do this as it's normally done at the store level.
            let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
            opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

            let index_path = db_path.join("index");
            let idx = Arc::new(index::must_open_index(
                1,
                db.to_string(),
                &index_path,
                series_ids,
                Arc::clone(&sfile),
                &opt,
            ));

            let tsm1_engine = engine::Engine::new(
                1,
                Arc::clone(&idx),
                Arc::new(root.join("data")),
                Arc::new(root.join("wal")),
                Arc::new(root.join("vlog_index_wal")),
                Arc::new(root.join("vlog")),
                Arc::clone(&sfile),
                opt,
            )
            .unwrap();

            Self {
                engine: tsm1_engine,
                root: root,
                index_path: index_path,
                index_type: index,
                vlog_enabled,
                index: idx,
                sfile,
            }
        }

        fn series_exist(&self, m: String, dims: &[String]) -> i64 {
            let opt = IteratorOptions {
                expr: Some(Expr::VarRef(VarRef {
                    name: "value".to_string(),
                    data_type: Some(VarRefDataType::UnKnown),
                })),
                dimensions: vec!["host".to_string()],
                start_time: ql::QL_MIN_TIME,
                end_time: ql::QL_MAX_TIME,
                ascending: false,
                ..Default::default()
            };
            let mut itr =
                if let Some(itr) = self.engine.create_iterator("cpu", Arc::new(opt)).unwrap() {
                    itr
                } else {
                    return 0;
                };

            // let input = itr.unwrap().into_any();
            // let mut fitr = {
            //     if let Ok(fitr) = input.downcast::<FloatMergeIter>() {
            //         fitr as Box<dyn FloatIterator + Sync + Send>
            //     } else if let Ok(fitr) = input.downcast::<FloatInterruptIter>() {
            //         fitr as Box<dyn FloatIterator + Sync + Send>
            //     } else {
            //         panic!("invalid iterator");
            //     }
            // };

            // /////////////////////////////////////////////////////////////////////////////
            // /////////////////////////////////////////////////////////////////////////////
            // if (&*itr).type_id() == std::any::TypeId::of::<FloatIter>()

            let input = itr.as_any_mut();
            let mut fitr = {
                if let Some(fitr) = input.downcast_mut::<FloatMergeIter>() {
                    fitr as &mut dyn FloatIterator
                } else if let Some(fitr) = input.downcast_mut::<FloatInterruptIter>() {
                    fitr as &mut dyn FloatIterator
                } else {
                    panic!("invalid iterator");
                }
            };

            let mut n = 0;
            while let Some(p) = fitr.next() {
                n += 1;
            }

            // /////////////////////////////////////////////////////////////////////////////
            // /////////////////////////////////////////////////////////////////////////////
            itr.close();

            n
        }

        /// Close the engine and removes all underlying data.
        pub fn close(&mut self) {
            self.close2(true)
        }

        pub fn close_without_remove_file(&mut self) {
            self.close2(false)
        }

        fn close2(&mut self, cleanup: bool) {
            self.index.close().unwrap();
            self.sfile.close().unwrap();

            self.engine.close().unwrap(); // close file_store and wal

            if cleanup {
                fs::remove_dir_all(&self.root);
            }
        }

        /// Reopen closes and reopens the engine.
        fn reopen(&mut self) {
            // Close engine without removing underlying engine data.
            self.close2(false);

            // Re-open series file. Must create a new series file using the same data.
            let mut sfile = SeriesFile::new(self.sfile.path());
            sfile.open().unwrap();
            let sfile = Arc::new(sfile);
            self.sfile = Arc::clone(&sfile);

            let db = self.root.file_name().unwrap().to_str().unwrap();
            let mut opt = EngineOptions::default();
            opt.compaction_limiter = None; // close level compaction.
            opt.compaction_throughput_limiter = None; // close write snapshot rate limit
            opt.index_version = self.index_type.clone();
            opt.vlog_enabled = self.vlog_enabled;
            if self.vlog_enabled {
                opt.vlog_config.min_vlog_size = 0;
                opt.vlog_config.max_vlog_writers = 1;
            }

            // Re-initialise the series id set
            let series_id_set = Arc::new(series_set::SeriesIDSet::new(&[]));
            opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_id_set)])));

            // Re-open index.
            self.index = Arc::new(index::must_open_index(
                1,
                db.to_string(),
                &self.index_path,
                series_id_set,
                Arc::clone(&sfile),
                &opt,
            ));

            // Re-initialize engine.
            self.engine = super::Engine::new(
                1,
                Arc::clone(&self.index),
                Arc::new(self.root.join("data")),
                Arc::new(self.root.join("wal")),
                Arc::new(self.root.join("vlog_index_wal")),
                Arc::new(self.root.join("vlog")),
                Arc::clone(&self.sfile),
                opt,
            )
            .unwrap();

            // Reopen engine
            self.engine.open().unwrap();

            // Reload series data into index (no-op on TSI).
            self.engine
                .load_metadata_index(1, Arc::clone(&self.index))
                .unwrap();
        }

        /// Rrovides access to the underlying series id bitset in the engine's index.
        /// It will panic if the underlying index does not have a SeriesIDSet method.
        fn series_id_set(&self) -> series_set::SeriesIDSet {
            self.index.series_id_set()
        }

        /// Adds the provided series data to the index and writes a point to
        /// the engine with default values for a field and a time of now.
        fn add_series(&mut self, name: String, tags: HashMap<Vec<u8>, Vec<u8>>) {
            let point = models::points::new_point(
                name,
                models::Tags::from(tags),
                models::Fields(HashMap::from([("v".to_string(), models::RawVal::F64(1.0))])),
                Time::now(),
            )
            .unwrap();

            self.write_points(&mut [point]);
        }

        /// Parse the string points, adds the associated series to the index and write points to the underlying engine.
        pub fn write_points_string(&self, ptstr: &[&str]) -> super::Result<()> {
            let (mut points, _) = models::points::parse_points_string(&ptstr.join(
                "
",
            ))
            .unwrap();
            self.write_points(&mut points)
        }

        /// Adds the series for the provided points to the index, and writes the point data to the engine.
        pub fn write_points(&self, points: &mut [models::Point]) -> super::Result<()> {
            for p in points.iter_mut() {
                // Write into the index.
                let tags = p.tags();
                self.engine
                    .create_series_if_not_exists(p.key(), &p.name(), tags)?;
            }

            // Write the points into the cache/wal.
            self.engine.write_points(points)
        }

        /// Calls AddSeries, panicking if there is an error.
        fn must_add_series(&mut self, name: String, tags: HashMap<Vec<u8>, Vec<u8>>) {
            self.add_series(name, tags)
        }

        /// Forces a snapshot of the engine. Panic on error.
        fn must_write_snapshot(&self) {
            super::Engine::write_snapshot(true, Arc::clone(&self.engine.inner)).unwrap()
        }
    }

    /// Returns a new, open instance of Engine.
    pub fn must_open_engine(index: String) -> Engine {
        must_open_engine_with_path(index, "")
    }

    pub fn must_open_engine_with_path(index: String, path: impl AsRef<Path>) -> Engine {
        let mut e = Engine::with_path(index, path);
        e.engine.open().unwrap();
        e
    }

    pub fn must_open_vlog_engine(index: String) -> Engine {
        let mut e = Engine::with_vlog(index);
        e.engine.open().unwrap();
        e
    }

    fn collect_float_points(
        engine: &super::Engine,
        measurement: &str,
        start_time: i64,
        end_time: i64,
    ) -> Vec<query_point::FloatPoint> {
        let opt = IteratorOptions {
            expr: Some(Expr::VarRef(VarRef {
                name: "value".to_string(),
                data_type: Some(VarRefDataType::UnKnown),
            })),
            dimensions: vec!["host".to_string()],
            start_time,
            end_time,
            ascending: true,
            vlog_enabled: engine.vlog_enabled,
            ..Default::default()
        };

        let itr = engine.create_iterator(measurement, Arc::new(opt));
        let mut itr = match itr {
            Ok(Some(itr)) => itr,
            Ok(None) => return vec![],
            Err(e) => panic!("create_iterator failed: {:?}", e),
        };

        let itr_any = itr.as_any_mut();
        let mut fitr = if let Some(fitr) = itr_any.downcast_mut::<FloatMergeIter>() {
            fitr as &mut dyn FloatIterator
        } else if let Some(fitr) = itr_any.downcast_mut::<FloatInterruptIter>() {
            fitr as &mut dyn FloatIterator
        } else if let Some(fitr) = itr_any.downcast_mut::<FloatLimitIter>() {
            fitr as &mut dyn FloatIterator
        } else if let Some(fitr) = itr_any.downcast_mut::<FloatSortedMergeIter>() {
            fitr as &mut dyn FloatIterator
        } else if let Some(fitr) = itr_any.downcast_mut::<FloatIter>() {
            fitr as &mut dyn FloatIterator
        } else {
            panic!("invalid iterator");
        };

        let mut points = vec![];
        while let Some(point) = fitr.next() {
            points.push(point);
        }
        fitr.close();
        itr.close();
        points
    }

    // must_parse_points_string parses points from a string. Panic on error.
    pub fn must_parse_points_string(buf: &str) -> Vec<models::Point> {
        let (a, _) = models::points::parse_points_string(buf).unwrap();
        a
    }

    // parses the first point from a string. Panic on error.
    pub fn must_parse_point_string(buf: &str) -> models::Point {
        let mut a = must_parse_points_string(buf);
        a.swap_remove(0)
    }

    /// Returns an instance of Tags for a comma-delimited list of key/values.
    fn parse_tags(s: &str) -> query_point::Tags {
        let mut m = HashMap::new();
        let split: Vec<&str> = s.split(",").collect();
        for kv in split {
            let a: Vec<&str> = kv.split("=").collect();
            m.insert(a[0].to_string(), a[1].to_string());
        }
        query_point::Tags::new(m)
    }

    /// Reads and discards all points from itr.
    pub fn drain_aux_iter(
        opt: Arc<IteratorOptions>,
        mut itr: Box<dyn QueryIterator + Send + Sync>,
        total: i64,
        random: bool,
    ) -> i64 {
        let itr = itr.as_any_mut();
        let mut fitr = {
            if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatInterruptIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatLimitIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatSortedMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<iterator::FloatIter>() {
                fitr as &mut dyn FloatIterator
            } else {
                panic!("invalid iterator");
            }
        };

        // 1.sort opt.aux
        // sort.Sort(agilorql.VarRefs(opt.Aux))
        // 2. add field keys to aux_keys
        // auxKeys = make([]agilorql.VarRef, len(opt.Aux))
        // for i, ref := range opt.Aux {
        // 	auxKeys[i] = valueMapper.symbols[ref.String()]
        // }
        // 3. create scanner (aux_kyes -> scanner.keys)
        // floatIteratorScanner scans the results of a FloatIterator into a map.
        // type floatIteratorScanner struct {
        //     input        *bufFloatIterator
        //     err          error
        //     keys         []agilorql.VarRef
        //     defaultValue interface{}
        // }
        // 4. ScanAt
        // for i, v := range p.Aux {
        //     k := s.keys[i+1]
        //     switch v.(type) {
        //     case float64, int64, uint64, string, bool:
        //         m[k.Val] = v
        //     default:
        //         // Insert the fill value if one was specified.
        //         if s.defaultValue != SkipDefault {
        //             m[k.Val] = castToType(s.defaultValue, k.Type)
        //         }
        //     }
        // }
        let mut aux_keys = opt.aux.clone();
        aux_keys.sort_by(|a, b| a.name.cmp(&b.name));
        let mut m = HashMap::<&str, Val>::with_capacity(aux_keys.len());
        let mut count = 0;
        while let Some(p) = fitr.next() {
            // take a time, name, and tags and scan the point that matches those into the map.
            for (i, val) in p.aux.iter().enumerate() {
                let k = &aux_keys[i];
                match val {
                    Val::I64(_) | Val::U64(_) | Val::F64(_) | Val::Bool(_) | Val::String(_) => {
                        m.insert(&k.name, val.clone());
                    }
                    _ => {
                        //         // Insert the fill value if one was specified.
                        //         if s.defaultValue != SkipDefault {
                        //             m[k.Val] = castToType(s.defaultValue, k.Type)
                        //         }
                    }
                }
            }

            for (k, v) in &m {
                if !random {
                    match v {
                        Val::I64(vv) => assert!(*vv == p.time() / 1_000_000_000),
                        Val::U64(vv) => assert!(*vv as i64 == p.time() / 1_000_000_000),
                        Val::F64(vv) => assert!(*vv as i64 == p.time() / 1_000_000_000),
                        Val::Bool(vv) => todo!(),
                        Val::String(vv) => todo!(),
                        _ => panic!("invalid value type"),
                    }
                }
                count += 1;
                // if count % 100000 == 0 {
                //     println!("query count: {}", count);
                // }
            }
        }

        assert!(
            count == total || count == total - 1 || count == total - 2,
            "got {} values, expected {}",
            count,
            total
        );

        fitr.close();

        count
    }

    pub fn drain_expr_iter(
        opt: Arc<IteratorOptions>,
        mut itr: Box<dyn QueryIterator + Send + Sync>,
        total: i64,
        random: bool,
    ) -> i64 {
        let itr = itr.as_any_mut();
        let mut fitr = {
            if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatInterruptIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatLimitIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatSortedMergeIter>() {
                fitr as &mut dyn FloatIterator
            } else if let Some(fitr) = itr.downcast_mut::<iterator::FloatIter>() {
                fitr as &mut dyn FloatIterator
            } else {
                panic!("invalid iterator");
            }
        };

        let mut count = 0;
        while let Some(p) = fitr.next() {
            if !random {
                assert!(
                    p.value as i64 == p.time() / 1_000_000_000,
                    "count: {}, value: {}, time: {}",
                    count,
                    p.value,
                    p.time()
                );
            }

            count += 1;
        }

        assert!(
            count == total || count == total - 1 || count == total - 2,
            "got {} values, expected {}",
            count,
            total
        );

        fitr.close();

        count
    }
    struct TestSeriesIter {
        keys: Vec<Vec<u8>>,
    }

    impl TestSeriesIter {
        fn new(keys: Vec<Vec<u8>>) -> Self {
            Self { keys }
        }
    }

    impl crate::index::SeriesIterator for TestSeriesIter {
        fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
            Ok(())
        }
    }

    impl Iterator for TestSeriesIter {
        type Item = Box<dyn SeriesElem>;

        fn next(&mut self) -> Option<Self::Item> {
            if self.keys.is_empty() {
                return None;
            }

            let (name, tags) = models::points::parse_key_bytes(&self.keys[0]);
            let s = TestSeries {
                name,
                tags,
                deleted: false,
            };
            self.keys.drain(..1);

            Some(Box::new(s))
        }
    }

    struct TestSeries {
        name: Vec<u8>,
        tags: models::Tags,
        deleted: bool,
    }

    impl crate::index::SeriesElem for TestSeries {
        fn name(&self) -> &[u8] {
            &self.name
        }

        fn tags(&self) -> &models::points::Tags {
            &self.tags
        }

        fn deleted(&self) -> bool {
            self.deleted
        }
    }

    #[derive(Clone)]
    pub struct TestSeriesIDSets(pub Vec<Arc<series_set::SeriesIDSet>>);

    impl Deref for TestSeriesIDSets {
        type Target = Vec<Arc<series_set::SeriesIDSet>>;

        fn deref(&self) -> &Self::Target {
            &self.0
        }
    }

    impl DerefMut for TestSeriesIDSets {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.0
        }
    }

    // fn for_each_series_id_set(&self, ids: &SeriesIDSet, id_set: &Arc<SeriesIDSet>);
    impl super::SeriesIDSets for TestSeriesIDSets {
        // fn for_each(&self, f: &dyn engine::CallbackSeriesIDSet) -> super::Result<()> {
        fn for_each(
            &self,
            ids: &SeriesIDSet,
            f: &dyn engine::CallbackSeriesIDSet,
        ) -> Result<(), Box<dyn std::error::Error>> {
            for id_set in self.iter() {
                f.for_each_series_id_set(ids, id_set);
            }
            Ok(())
        }

        fn clone_self(&self) -> Box<dyn engine::SeriesIDSets + Sync + Send> {
            Box::new(self.clone())
        }
    }
}
