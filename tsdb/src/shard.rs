//! Shard represents a self-contained time series database.

// use std::{path::PathBuf, sync::Arc};

#[cfg(tests)]
use std::fmt::Result;
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::Write,
    ops::{Deref, DerefMut},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};

use common_util::{bytesutil, hll::HLL, sync, time, to_str, to_string};
use models::field_validator::data_type_from_models_field_type;
use parking_lot::RwLock;
use ql::{
    INTEGER, UNSIGNED,
    ats::DataType,
    ir::{ConditionalExpression, Measurement},
    query::iterator::IteratorOptions,
};
// use bytes::{Buf, BufMut};
// use integer_encoding::VarInt;
// use models;
// // use parking_lot::{RwLock, RwLockWriteGuard, RwLockReadGuard};
use snafu::{ResultExt, Snafu, ensure};
use tokio::select;

use crate::{
    engine::{
        EngineOptions, VLogOptions,
        tsm1::{
            engine::{Engine, TIME_BYTES},
            measurement_fields::MeasurementFields,
            query_iterator::{self, QueryIterator},
            query_point,
        },
    },
    index,
    index::{IndexSet, SeriesIterator, SeriesPointIter, tsi1::index::Index},
    series_file::{self, SeriesFile},
    series_set, slow_trace,
};
// use tokio::{
//     fs, io,
//     sync::{RwLock, RwLockReadGuard, RwLockWriteGuard},
// };

// use crate::{series_file::*, series_partition::*};

const STAT_WRITE_REQ: &str = "write_req";
const STAT_WRITE_REQ_OK: &str = "write_req_ok";
const STAT_WRITE_REQ_ERR: &str = "write_req_err";
const STAT_SERIES_CREATE: &str = "series_create";
const STAT_FIELDS_CREATE: &str = "fields_create";
const STAT_WRITE_POINTS_ERR: &str = "write_points_err";
const STAT_WRITE_POINTS_DROPPED: &str = "write_points_dropped";
const STAT_WRITE_POINTS_OK: &str = "write_points_ok";
const STAT_WRITE_BYTES: &str = "write_bytes";
const STAT_DISK_BYTES: &str = "disk_bytes";

/// Error type for Shard.
#[derive(Debug, Snafu)]
pub enum Error {
    /// IO error.
    #[snafu(display("integer encode/decode error: {}", source))]
    IOError { source: std::io::Error },

    #[snafu(display("Generic {}", source))]
    Generic {
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },

    /// FieldTypeConflict is returned when a new field already exists with a different type.
    #[snafu(display("field type conflict"))]
    FieldTypeConflict,

    // ErrEngineClosed is returned when a caller attempts indirectly to
    // access the shard's underlying engine.
    #[snafu(display("engine is closed"))]
    EngineClosed,

    // ErrShardDisabled is returned when a the shard is not available for
    // queries or writes.
    #[snafu(display("shard is disabled"))]
    ShardDisabled,

    // ErrShardNotIdle is returned when an operation requiring the shard to be idle/cold is
    // attempted on a hot shard.
    #[snafu(display("shard not idle"))]
    ShardNotIdle,

    /// Index error.
    #[snafu(display("{}", source))]
    Index { source: crate::index::Error },

    /// Engine error.
    #[snafu(display("{}", source))]
    Engine {
        source: crate::engine::tsm1::engine::Error,
    },

    /// Measurement fields error.
    #[snafu(display("{}", source))]
    MeasurementFields {
        source: crate::engine::tsm1::measurement_fields::Error,
    },

    /// Partial write error
    /// #[snafu(display("Partial write error"))]
    PartialWrite {
        reason: String,
        dropped: i32,

        // A sorted slice of series keys that were dropped.
        dropped_keys: Vec<Vec<u8>>,
    },

    /// Execute query error.
    #[snafu(display("execute query error: {}", source))]
    ExecuteQuery { source: ql::query::executor::Error },

    /// String error.
    #[snafu(display("{}", reason))]
    StringErr { reason: String },
}

impl From<crate::index::Error> for Error {
    fn from(err: crate::index::Error) -> Error {
        Error::Index { source: err }
    }
}

impl From<crate::index::tsi1::index::Error> for Error {
    fn from(err: crate::index::tsi1::index::Error) -> Error {
        Error::Index {
            source: crate::index::Error::Index { source: err },
        }
    }
}

impl From<crate::engine::tsm1::engine::Error> for Error {
    fn from(err: crate::engine::tsm1::engine::Error) -> Error {
        Error::Engine { source: err }
    }
}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Error {
        Error::IOError { source: err }
    }
}

/// Result type for Shard.
pub type Result<T, E = Error> = std::result::Result<T, E>;

// #[derive(Clone, Debug, Default, PartialEq, Eq)]
// pub struct Measurement {
//     name: String,
//     system_iterator: Option<SystemIterator>,
// }

// impl Measurement {
//     pub fn new(name: impl Into<String>) -> Self {
//         Self {
//             name: name.into(),
//             system_iterator: None,
//         }
//     }

//     pub fn with_system_iterator(name: impl Into<String>, system_iterator: SystemIterator) -> Self {
//         Self {
//             name: name.into(),
//             system_iterator: Some(system_iterator),
//         }
//     }

//     pub fn name(&self) -> &str {
//         &self.name
//     }

//     pub fn system_iterator(&self) -> Option<SystemIterator> {
//         self.system_iterator.clone()
//     }
// }

// #[derive(Clone, Debug, PartialEq, Eq)]
// pub enum SystemIterator {
//     FieldKeys,
//     Series,
//     TagKeys,
// }

// Shards represents a sortable list of shards.
#[derive(Default, Clone)]
pub struct Shards(pub Vec<Arc<Shard>>);

impl Shards {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn less(&self, i: usize, j: usize) -> bool {
        self.0[i].id < self.0[j].id
    }

    pub fn swap(&mut self, i: usize, j: usize) {
        self.0.swap(i, j);
    }

    pub fn sort(&mut self) {
        self.0.sort_by(|a, b| a.id.cmp(&b.id));
    }

    /// Returns a de-duplicated, sorted, set of field keys for the provided measurement name.
    pub fn field_keys_by_measurement(&self, name: &[u8]) -> Vec<String> {
        if self.0.is_empty() {
            return vec![];
        } else if self.0.len() == 1 {
            let mut keys = self.0[0]
                .measurement_fields(name)
                .map(|mf| mf.field_keys())
                .unwrap_or_default();
            keys.sort();
            return keys;
        }

        let mut set = std::collections::HashSet::new();
        for shard in &self.0 {
            if let Some(mf) = shard.measurement_fields(name) {
                for key in mf.field_keys() {
                    set.insert(key);
                }
            }
        }

        let mut keys = set.into_iter().collect::<Vec<_>>();
        keys.sort();
        keys
    }

    /// Returns a de-duplicated, sorted set of measurement names across all shards.
    pub fn measurement_names(&self) -> Result<Vec<Vec<u8>>> {
        let mut set = HashSet::new();
        for shard in &self.0 {
            for name in shard.measurement_names()? {
                set.insert(name);
            }
        }

        let mut names: Vec<Vec<u8>> = set.into_iter().collect();
        names.sort();
        Ok(names)
    }

    /// FieldDimensions returns the unique sets of fields and dimensions across a
    /// list of measurement sources, merged over all shards. When a field key
    /// appears with differing types across shards the widest type wins.
    pub fn field_dimensions(
        &self,
        measurements: &[&[u8]],
    ) -> Result<(HashMap<String, DataType>, HashSet<String>)> {
        let mut fields: HashMap<String, DataType> = HashMap::new();
        let mut dimensions: HashSet<String> = HashSet::new();

        for shard in &self.0 {
            let (f, d) = shard.field_dimensions(measurements)?;
            for (k, typ) in f {
                let entry = fields.entry(k).or_insert(ql::UNKNOWN);
                if less_than(*entry, typ) {
                    *entry = typ;
                }
            }
            for k in d {
                dimensions.insert(k);
            }
        }

        Ok((fields, dimensions))
    }

    /// Builds the Arrow schema for a measurement (merged over all shards):
    /// a `time` column plus every tag key (as Utf8) and field key (typed),
    /// in one flat column space. Ready for a DataFusion `TableProvider`.
    pub fn arrow_schema(&self, measurement: &[u8]) -> Result<arrow::datatypes::SchemaRef> {
        let (fields, dimensions) = self.field_dimensions(&[measurement])?;
        Ok(crate::metadata::build_arrow_schema(&fields, &dimensions))
    }

    /// SHOW TAG KEYS FROM <measurement>: union of tag keys across all shards,
    /// sorted and de-duplicated.
    pub fn tag_keys(&self, name: &[u8]) -> Result<Vec<String>> {
        let mut set = HashSet::new();
        for shard in &self.0 {
            for k in shard.tag_keys(name)? {
                set.insert(k);
            }
        }

        let mut keys: Vec<String> = set.into_iter().collect();
        keys.sort();
        Ok(keys)
    }

    /// SHOW TAG VALUES FROM <measurement> WITH KEY IN (<keys>): for each
    /// requested tag key, the union of its values across all shards (sorted,
    /// de-duplicated). Returned as `(key, values)` pairs ordered by key.
    pub fn tag_values(&self, name: &[u8], keys: &[&str]) -> Result<Vec<(String, Vec<String>)>> {
        let mut acc: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
            std::collections::BTreeMap::new();
        for shard in &self.0 {
            for (k, vals) in shard.tag_values(name, keys)? {
                let entry = acc.entry(k).or_default();
                entry.extend(vals);
            }
        }

        Ok(acc
            .into_iter()
            .map(|(k, vs)| (k, vs.into_iter().collect()))
            .collect())
    }

    /// SHOW SERIES FROM <measurement>: union of series keys across all shards,
    /// sorted and de-duplicated.
    pub fn measurement_series_keys(&self, name: &[u8]) -> Result<Vec<Vec<u8>>> {
        let mut set = std::collections::BTreeSet::new();
        for shard in &self.0 {
            for k in shard.measurement_series_keys(name)? {
                set.insert(k);
            }
        }

        Ok(set.into_iter().collect())
    }

    /// SHOW MEASUREMENTS WHERE <expr>: union of matching measurement names
    /// across all shards (sorted, de-duplicated). `None` returns all names.
    pub fn measurement_names_by_predicate(
        &self,
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let mut set = HashSet::new();
        for shard in &self.0 {
            for name in shard.measurement_names_by_predicate(expr)? {
                set.insert(name);
            }
        }

        let mut names: Vec<Vec<u8>> = set.into_iter().collect();
        names.sort();
        Ok(names)
    }

    /// SHOW SERIES FROM <m> WHERE <expr>: union of matching series keys across
    /// all shards (sorted, de-duplicated).
    pub fn series_keys_by_expr(
        &self,
        name: &[u8],
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let mut set = std::collections::BTreeSet::new();
        for shard in &self.0 {
            for k in shard.series_keys_by_expr(name, expr)? {
                set.insert(k);
            }
        }

        Ok(set.into_iter().collect())
    }

    /// Returns measurement names matching a regular expression (matched against
    /// the raw measurement-name bytes).
    pub fn measurements_by_regex(&self, re: &str) -> Result<Vec<Vec<u8>>> {
        let re = regex::bytes::Regex::new(re).map_err(|e| Error::Generic {
            source: Box::new(e),
        })?;
        let names = self.measurement_names()?;
        Ok(names.into_iter().filter(|n| re.is_match(n)).collect())
    }

    pub fn map_type(&self, measurement: &str, field: &str) -> DataType {
        let mut typ = ql::UNKNOWN;
        for shard in &self.0 {
            let other = match shard.map_type(measurement, field) {
                Ok(other) => other,
                Err(_) => continue,
            };
            if less_than(typ, other) {
                typ = other;
            }
        }
        typ
    }

    pub fn create_iterator(
        &self,
        measurement: &Measurement,
        opt: Arc<IteratorOptions>,
    ) -> Result<Option<Box<dyn QueryIterator + Sync + Send>>> {
        match measurement.system_iterator.as_deref() {
            Some("_series") => return self.create_series_iterator(Arc::clone(&opt)),
            _ => {}
        }

        let mut itrs = vec![];
        for shard in &self.0 {
            match shard.create_iterator(measurement, Arc::clone(&opt))? {
                Some(itr) => itrs.push(itr),
                None => continue,
            }

            if opt.interrupt.as_ref().unwrap().is_cancelled() {
                query_iterator::Iterators(itrs).close();
                return Err(Error::ExecuteQuery {
                    source: ql::query::executor::Error::QueryInterrupted,
                });
            }

            // Enforce series limit at creation time.
            if opt.max_series_n > 0 {
                let stats = itrs.last().as_ref().unwrap().stats();
                if stats.series_n > opt.max_series_n as i32 {
                    query_iterator::Iterators(itrs).close();
                    return Err(Error::ExecuteQuery {
                        source: ql::query::executor::Error::QueryInterrupted,
                    });
                }
            }
        }

        Ok(query_iterator::Iterators(itrs).merge(opt))
    }

    pub fn create_series_iterator(
        &self,
        opt: Arc<IteratorOptions>,
    ) -> Result<Option<Box<dyn QueryIterator + Sync + Send>>> {
        if self.is_empty() {
            return Ok(None);
        }

        let sfile = self.0[0].series_file()?.unwrap();
        let index = self.0[0].index()?.unwrap();

        // let mut sfile = None;
        // let mut idxs = vec![];
        // for sh in self.0 {
        //     if let Some(idx) = sh.index()? {
        //         idxs.push(idx);
        //     }

        //     if sfile.is_none() {
        //         sfile = sh.series_file()?;
        //     }
        // }

        // if sfile.is_none() {
        //     return Ok(None);
        // }

        Ok(Some(Box::new(
            index::SeriesPointIter::new(IndexSet::new(index, sfile, None), opt)
                .context(IndexSnafu)?,
        )))
    }

    #[cfg(test)]
    fn shards(&self) -> Self {
        let mut all = vec![];
        for s in self.0.iter() {
            all.push(Arc::clone(s));
        }

        Shards(all)
    }

    pub fn close(&self) -> Result<()> {
        for s in self.0.iter() {
            s.close()?;
        }

        Ok(())
    }
}

impl Deref for Shards {
    type Target = Vec<Arc<Shard>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for Shards {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

fn less_than(a: DataType, b: DataType) -> bool {
    if a == ql::UNKNOWN {
        return true;
    } else if a == UNSIGNED {
        return b != ql::UNKNOWN && a <= ql::INTEGER;
    } else if b == ql::UNSIGNED {
        return a >= ql::STRING;
    }

    b != ql::UNKNOWN && b < a
}

// struct StringPointsIterator {
//     points: Vec<query_point::StringPoint>,
//     idx: usize,
//     stats: query_iterator::IteratorStats,
// }

// impl QueryIterator for StringPointsIterator {
//     fn data_type(&self) -> VarRefDataType {
//         VarRefDataType::String
//     }

//     fn stats(&self) -> query_iterator::IteratorStats {
//         self.stats.clone()
//     }

//     fn close(&mut self) {
//         self.idx = self.points.len();
//     }

//     fn as_any(&self) -> &dyn std::any::Any {
//         self
//     }

//     fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
//         self
//     }

//     fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
//         self
//     }
// }

// impl query_iterator::StringIterator for StringPointsIterator {
//     fn next(&mut self) -> Option<query_point::StringPoint> {
//         if self.idx >= self.points.len() {
//             return None;
//         }

//         let point = self.points[self.idx].clone();
//         self.idx += 1;
//         Some(point)
//     }
// }

// fn new_string_points_iterator(values: Vec<String>, opt: Arc<IteratorOptions>) -> StringPointsIterator {
//     let mut values = values;
//     if !opt.ascending {
//         values.reverse();
//     }

//     let points = values
//         .into_iter()
//         .map(|value| query_point::StringPoint {
//             name: String::new(),
//             tags: query_point::Tags::default(),
//             time: 0,
//             value,
//             aux: vec![],
//             aggregated: 0,
//             none: false,
//         })
//         .collect::<Vec<_>>();

//     StringPointsIterator {
//         stats: query_iterator::IteratorStats {
//             series_n: points.len() as i32,
//             point_n: points.len() as i32,
//         },
//         points,
//         idx: 0,
//     }
// }
/// Shard represents a self-contained time series database. An inverted index of
/// the measurement and tag data is kept along with the raw time series data.
/// Data can be split across many shards. The query engine in TSDB is responsible
/// for combining the output of many shards into a single query result.
pub struct Shard {
    path: Arc<PathBuf>,
    wal_path: Arc<PathBuf>,
    index_wal_path: Arc<PathBuf>,
    vlog_path: Arc<PathBuf>,
    id: u64,

    database: String,
    retention_policy: String,

    sfile: Arc<SeriesFile>,
    options: EngineOptions,

    // inner: RwLock<Inner>,
    inner: Arc<RwLock<Inner>>,

    enable_on_open: bool,
    // compaction_disabled specifies the shard should not schedule compactions.
    // This option is intended for offline tooling.
    compaction_disabled: bool,
    // TODO: implement me
    // expvar-based stats.
    stats: ShardStatistics,
    default_tags: models::StatisticTags,
}
impl std::fmt::Debug for Shard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shard").finish()
    }
}
struct Inner {
    enabled: bool,
    engine: Option<Engine>,
    index: Option<Arc<Index>>,
}

impl Shard {
    pub fn new(
        id: u64,
        path: impl Into<PathBuf>,
        wal_path: impl Into<PathBuf>,
        vlog_path: impl Into<PathBuf>,
        index_wal_path: impl Into<PathBuf>,
        sfile: Arc<SeriesFile>,
        opt: EngineOptions,
    ) -> Result<Self> {
        let path: Arc<PathBuf> = Arc::new(path.into());
        let wal_path: Arc<PathBuf> = Arc::new(wal_path.into());
        let index_wal_path: Arc<PathBuf> = Arc::new(index_wal_path.into());
        let vlog_path: Arc<PathBuf> = Arc::new(vlog_path.into());
        let (db, rp) = decode_sotre_path(path.as_path().as_os_str().to_str().unwrap());

        Ok(Self {
            path,
            wal_path,
            index_wal_path,
            vlog_path,
            id,
            database: db,
            retention_policy: rp,
            sfile,
            options: opt,

            inner: Arc::new(RwLock::new(Inner {
                enabled: false,
                engine: None,
                index: None,
            })),

            enable_on_open: true,
            compaction_disabled: false,
            stats: ShardStatistics::default(),
            default_tags: models::StatisticTags::default(),
        })
    }

    /// Enables the shard for queries and write.  When disabled, all
    /// writes and queries return an error and compactions are stopped for the shard.
    pub fn set_enabled(&self, enabled: bool) {
        let mut inner = self.inner.write();
        // Prevent writes and queries
        inner.enabled = enabled;
        if inner.engine.is_some() && !self.compaction_disabled {
            // Disable background compactions and snapshotting
            inner.engine.as_mut().unwrap().set_enabled(enabled);
        }
    }

    /// Forces a full compaction to be schedule on the shard.
    pub fn schedule_full_compaction(&self) -> Result<()> {
        let inner = self.inner.read();
        let engine = inner.engine()?;
        Ok(engine.schedule_full_compaction()?)
    }

    /// Returns the shards ID.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Returns the database of the shard.
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Returns the retention policy of the shard.
    pub fn retention_policy(&self) -> &str {
        &self.retention_policy
    }

    /// Returns the path set on the shard when it was created.
    pub fn path(&self) -> &Path {
        &*self.path
    }

    pub fn vlog_enabled(&self) -> bool {
        self.options.vlog_enabled
    }

    pub fn open(&self) -> Result<()> {
        {
            let mut inner = self.inner.write();

            // Return if the shard is already open
            if inner.engine.is_some() {
                return Ok(());
            }

            // Initialize underlying index.
            let ipath = self.path.join("index");
            let index = Arc::new(Index::new(
                Arc::clone(&self.sfile),
                self.database.clone(),
                &ipath,
                self.options.config.max_index_log_file_size,
                self.options.config.series_id_set_cache_size,
            ));

            // Check if the index needs to be rebuilt before Open() initializes its file system layout.
            let mut should_reindex = false;
            if let Err(e) = fs::metadata(ipath) {
                if e.kind() == std::io::ErrorKind::NotFound {
                    should_reindex = true;
                }
            }

            // Open index.
            index.open()?;

            // Initialize underlying engine.
            let mut engine = Engine::new(
                self.id,
                Arc::clone(&index),
                Arc::clone(&self.path),
                Arc::clone(&self.wal_path),
                Arc::clone(&self.index_wal_path),
                Arc::clone(&self.vlog_path),
                Arc::clone(&self.sfile),
                self.options.clone(),
            )?;

            // Open engine.
            engine.set_enabled(false);
            engine.open()?;

            if should_reindex {
                engine.reindex()?;
            }

            engine.load_metadata_index(self.id, Arc::clone(&index))?;

            inner.index = Some(index);
            inner.engine = Some(engine);
        }

        // Enable engine.
        if self.enable_on_open {
            self.set_enabled(true);
        }

        Ok(())
    }

    /// Close shuts down the shard's store.
    pub fn close(&self) -> Result<()> {
        let mut inner = self.inner.write();
        if inner.engine.is_none() {
            return Ok(());
        }
        inner.engine.as_ref().unwrap().close()?;
        inner.engine = None;

        inner.index.as_ref().unwrap().close()?;
        inner.index = None;

        Ok(())
    }

    /// Returns the index version being used for this shard.
    ///
    /// index_type returns the empty string if it is called before the shard is opened,
    /// since it is only that point that the underlying index type is known.
    pub fn index_type(&self) -> String {
        let inner = self.inner.read();
        if inner.engine.is_none() || inner.index.is_none() {
            // Shard not open yet.
            return String::new();
        }
        inner.index.as_ref().unwrap().index_type().to_string()
    }

    /// Ready determines if the Shard is ready for queries or writes.
    /// It returns nil if ready, otherwise ErrShardClosed or ErrShardDisabled
    pub fn ready(&self) -> Result<()> {
        let inner = self.inner.read();
        let mut err = Ok(());
        if inner.engine.is_none() {
            err = Err(Error::EngineClosed);
        } else if !inner.enabled {
            err = Err(Error::ShardDisabled);
        }

        err
    }

    /// Returns the time when this shard was last modified.
    pub fn last_modified(&self) -> time::Time {
        let inner = self.inner.read();
        match &inner.engine {
            Some(e) => e.last_modified(),
            None => time::Time::from_timestamp(0, 0),
        }
    }

    /// Returns a reference to the underlying index.
    /// It returns an error if the index is None.
    pub fn index(&self) -> Result<Option<Arc<Index>>> {
        let inner = self.inner.read();
        if let Some(_e) = &inner.engine {
            self.ready()?;
            return Ok(inner.index.clone());
        }

        Ok(None)
    }

    /// Returns a reference the underlying series file.
    /// If return an error if the series file is None.
    pub fn series_file(&self) -> Result<Option<Arc<SeriesFile>>> {
        let inner = self.inner.read();
        if let Some(_e) = &inner.engine {
            self.ready()?;
            return Ok(Some(Arc::clone(&self.sfile)));
        }

        Ok(None)
    }

    /// Return true if the shard is not receiving writes and is fully compacted.
    pub fn is_idle(&self) -> bool {
        let inner = self.inner.read();
        if let Some(_e) = &inner.engine {
            let _ = self.ready();
            return true;
        }

        false
    }

    pub fn free(&self) -> Result<()> {
        let inner = self.inner.read();
        if let Some(e) = &inner.engine {
            self.ready()?;
            // Disable compactions to stop background task.
            self.set_compactions_enabled(false);
            return e.free().context(EngineSnafu);
        }

        Ok(())
    }

    /// Enables or disable shard background compactions.
    pub fn set_compactions_enabled(&self, enabled: bool) {
        let inner = self.inner.read();
        if let Some(e) = &inner.engine {
            e.set_compactions_enabled(enabled);
        }
    }

    pub fn disk_size(&self) -> Result<i64> {
        let inner = self.inner.read();
        // We don't use engine() because we still want to report the shard's disk
        // size even if the shard has been disabled.
        ensure!(inner.engine.is_some(), EngineClosedSnafu);

        let size = inner.engine.as_ref().unwrap().disk_size();
        self.stats.disk_bytes.fetch_add(size, Ordering::SeqCst);

        Ok(size)
    }

    #[cfg(test)]
    fn write_points_string(&self, ptstr: &[&str]) -> Result<()> {
        let (mut points, _) = models::points::parse_points_string(&ptstr.join(
            "
",
        ))
        .unwrap();
        self.write_points(&mut points)
    }

    /// write_points will write the raw data points and any new metadata to the index in the shard.
    pub fn write_points(&self, points: &mut [models::Point]) -> Result<()> {
        let write_total_start = slow_trace::now();
        let shard_lock_start = slow_trace::now();
        let inner = self.inner.read();
        slow_trace::log_lock_wait("shard.read", shard_lock_start, "stage=write_total");
        let engine = inner.engine()?;

        let mut write_err = Ok(());
        self.stats.write_req.fetch_add(1, Ordering::SeqCst);
        let validate_start = slow_trace::now();
        let (points, fields_to_create, err) = Self::validate_series_and_fields(
            self.options.config.validate_keys,
            points,
            engine,
            &self.stats,
        );
        slow_trace::log_background_stage("write_validate_series_and_fields", validate_start, "");

        if let Err(e) = err {
            match &e {
                Error::PartialWrite {
                    reason,
                    dropped,
                    dropped_keys,
                } => {
                    // There was a partial write (points dropped), hold onto the error to return
                    // to the caller, but continue on writing the remaining points.
                    write_err = Err(e);
                }
                _ => {
                    return Err(e);
                }
            }
        }

        self.stats
            .fields_created
            .fetch_add(fields_to_create.len() as i64, Ordering::SeqCst);

        // add any new fields and keep track of what needs to be saved
        self.create_fields_and_measurements(&fields_to_create, engine)?;
        // Write to the engine.
        if let Err(e) = engine.write_points(points) {
            self.stats
                .write_points_err
                .fetch_add(points.len() as i64, Ordering::SeqCst);
            self.stats.write_req_err.fetch_add(1, Ordering::SeqCst);
            return Err(Error::StringErr {
                reason: format!("engine: {:?}", e),
            });
        }
        self.stats
            .write_points_ok
            .fetch_add(points.len() as i64, Ordering::SeqCst);
        self.stats.write_req_ok.fetch_add(1, Ordering::SeqCst);
        slow_trace::log_background_stage("write_total", write_total_start, "");
        write_err
    }

    fn validate_series_and_fields<'a>(
        validate_keys: bool,
        points: &'a mut [models::Point],
        // inner: &Inner,
        engine: &Engine,
        stats: &ShardStatistics,
    ) -> (&'a [models::Point], Vec<FieldCreate>, Result<()>) {
        let mut fields_to_create = vec![];
        let mut err = Ok(());
        let mut points_dropped = 0i32;
        // only first error reason is set unless returned from create_series_list_if_not_exists
        let mut err_reason = String::new();

        // Create all series against the index in bulk.
        let mut keys = vec![vec![]; points.len()];
        let mut names = vec![vec![]; points.len()];
        let mut tags_slice = vec![models::Tags::default(); points.len()];

        // Check if keys should be unicode validated.
        let mut j = 0;
        for i in 0..points.len() {
            let p = &mut points[i];
            let tags = p.tags();
            // Drop any series w/ a "time" tag, these are illegal
            if tags.get(TIME_BYTES.as_bytes()).is_some() {
                points_dropped += 1;
                if err_reason.is_empty() {
                    let point_name = p.name();
                    err_reason = format!(
                        "invalid tag key: input tag \"{}\" on measurement \"{}\" is invalid",
                        "time",
                        to_str!(point_name.as_slice())
                    );
                }
                continue;
            }

            // Drop any series with invalid unicode characters in the key.
            if validate_keys && !models::points::valid_key_tokens(&p.name(), &tags) {
                points_dropped += 1;
                if err_reason.is_empty() {
                    err_reason = format!("key contains invalid unicode: {:?}", to_str!(p.key()));
                }
                continue;
            }

            keys[j] = p.key.clone();
            names[j] = p.name();
            tags_slice[j] = tags;
            points[j] = points[i].clone();
            j += 1;
        }
        let (points, keys, names, tags_slice) = (
            &mut points[..j],
            &keys[..j],
            names[..j].to_vec(),
            &tags_slice[..j],
        );
        let keys = keys.iter().map(|k| k.as_slice()).collect::<Vec<&[u8]>>();

        // Add new series. Check for partial writes.
        // var droppedKeys [][]byte
        // if err := engine.CreateSeriesListIfNotExists(keys, names, tagsSlice); err != nil {
        //     switch err := err.(type) {
        //     // TODO(jmw): why is this a *PartialWriteError when everything else is not a pointer?
        //     // Maybe we can just change it to be consistent if we change it also in all
        //     // the places that construct it.
        //     case *PartialWriteError:
        //         reason = err.Reason
        //         dropped += err.Dropped
        //         droppedKeys = err.DroppedKeys
        //         atomic.AddInt64(&s.stats.WritePointsDropped, int64(err.Dropped))
        //     default:
        //         return nil, nil, err
        //     }
        // }
        let mut dropped_keys = vec![];
        let index_create_start = slow_trace::now();
        if let Err(e) = engine.create_series_list_if_not_exists(&keys, names, tags_slice.to_vec()) {
            return (&[], vec![], Err(Error::Engine { source: e }));
        }
        slow_trace::log_background_stage("write_index_create_series", index_create_start, "");

        let mut j = 0;
        for i in 0..points.len() {
            let p = &points[i];
            // Skip any points with only invalid fields.
            let iter = p.field_iter();
            let mut valid_field = false;
            for k in iter {
                if k.field_key() == TIME_BYTES.as_bytes() {
                    continue;
                }
                valid_field = true;
                break;
            }

            if !valid_field {
                if err_reason.is_empty() {
                    let point_name = p.name();
                    err_reason = format!(
                        "invalid field name: input field {} on measurement {} is invalid",
                        "time",
                        to_str!(point_name.as_slice()),
                    );
                }
                points_dropped += 1;
                continue;
            }

            // Skip any points whos keys have been dropped. Dropped has already been incremented for them.
            if !dropped_keys.is_empty() && bytesutil::contains(&dropped_keys, keys[i]) {
                continue;
            }

            let name = p.name();
            let mf = engine.measurement_fields(&name);
            // Check with the field validator.
            if let Err(e) = validate_field(&mf, p) {
                match e {
                    Error::PartialWrite {
                        reason,
                        dropped,
                        dropped_keys,
                    } => {
                        if err_reason.is_empty() {
                            err_reason = reason;
                            points_dropped += dropped;
                            stats.write_points_dropped.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                    _ => {
                        return (&[], vec![], Err(e));
                    }
                }
                continue;
            }

            points[j] = points[i].clone();
            j += 1;

            // Create any fields that are missing.
            // iter.reset();
            let iter = points[i].field_iter(); // or iter.reset
            for field in iter {
                let field_key = field.field_key();
                // Skip fields named "time". They are illegal.
                if field_key == TIME_BYTES.as_bytes() {
                    continue;
                }

                if mf.field_bytes(&field_key).is_some() {
                    continue;
                }

                let data_type = data_type_from_models_field_type(field.field_type());
                if data_type == ql::UNKNOWN {
                    continue;
                }

                fields_to_create.push(FieldCreate {
                    measurement: name.clone(),
                    field: Field {
                        id: 0,
                        name: to_string!(field_key.to_vec()),
                        typ: data_type,
                    },
                });
            }
        }

        if points_dropped > 0 {
            err = Err(Error::PartialWrite {
                reason: err_reason,
                dropped: points_dropped,
                dropped_keys: vec![],
            })
        }

        (&points[..j], fields_to_create, err)
    }

    /// Deletes all values from for seriesKeys between min and max (inclusive)
    /// Note, if this method fails, itr will be closed.
    pub fn delete_series_range(
        &self,
        itr: Box<dyn SeriesIterator>,
        min: i64,
        max: i64,
    ) -> Result<()> {
        let inner = self.inner.read();
        let engine = inner.engine()?;
        engine
            .delete_series_range(itr, min, max)
            .context(EngineSnafu)
    }

    /// Deletes all values from for seriesKeys between min and max (inclusive)
    /// for which predicate() returns true. If predicate() is nil, then all values in range are deleted.
    /// Note, if this method fails, itr will be closed.
    pub fn delete_series_range_with_predicate<F>(
        &self,
        mut itr: Box<dyn SeriesIterator>,
        predicate: Option<F>,
    ) -> Result<()>
    where
        F: Fn(&[u8], &models::Tags) -> (i64, i64, bool),
    {
        let inner = self.inner.read();
        let engine = inner.engine()?;
        engine
            .delete_series_range_with_predicate(itr, predicate)
            .context(EngineSnafu)
    }

    // DROP MEASUREMENT <measurement_name>
    // The DROP MEASUREMENT query deletes all data and series from the specified measurement and
    // deletes the measurement from the index.
    // DeleteMeasurement deletes a measurement and all underlying series.
    pub fn delete_measurement(&self, name: &[u8]) -> Result<()> {
        let inner = self.inner.read();
        let engine = inner.engine()?;
        engine.delete_measurement(name).context(EngineSnafu)
    }

    /// Deletes points of a single measurement matching `predicate` (per-series
    /// `(name, tags) -> (min, max, should_delete)`). The predicate carries both
    /// the time range and any tag filter, so this is the range/predicate
    /// counterpart of `delete_measurement`. A missing measurement is a no-op.
    pub fn delete_series_range_by_measurement<F>(
        &self,
        name: &[u8],
        predicate: Option<F>,
    ) -> Result<()>
    where
        F: Fn(&[u8], &models::Tags) -> (i64, i64, bool),
    {
        let inner = self.inner.read();
        let engine = inner.engine()?;
        engine
            .delete_series_range_by_measurement(name, predicate)
            .context(EngineSnafu)
    }

    /// Returns the unique number of series in the shard.
    pub fn series_n(&self) -> i64 {
        let inner = self.inner.read();
        match inner.engine() {
            Ok(engine) => engine.series_n(),
            Err(err) => 0,
        }
    }

    /// Returns fields for a measurement.
    pub fn measurement_fields(&self, name: &[u8]) -> Option<Arc<MeasurementFields>> {
        let inner = self.inner.read();
        match inner.engine() {
            Ok(engine) => Some(engine.measurement_fields(name)),
            Err(_) => None,
        }
    }

    // Returns true if the shard contains name.
    // TODO(edd): This method is currently only being called from tests; do we
    // really need it?
    pub fn measurement_exists(&self, name: &[u8]) -> Result<bool> {
        let inner = self.inner.read();
        Ok(inner.engine()?.measurement_exists(name)?)
    }

    fn create_fields_and_measurements(
        &self,
        fields_to_create: &[FieldCreate],
        engine: &Engine,
    ) -> Result<()> {
        if fields_to_create.is_empty() {
            return Ok(());
        }

        // add fields
        for f in fields_to_create {
            let mf = engine.measurement_fields(&f.measurement);

            mf.create_field_if_not_exists(f.field.name.as_bytes(), f.field.typ)
                .context(MeasurementFieldsSnafu)?;
        }

        engine
            .measurement_field_set()
            .save()
            .context(MeasurementFieldsSnafu)
    }

    /// Returns an iterator for the data in the shard.
    pub fn create_iterator(
        &self,
        measurement: &Measurement,
        opt: Arc<IteratorOptions>,
    ) -> Result<Option<Box<dyn QueryIterator + Sync + Send>>> {
        let shard_lock_start = slow_trace::now();
        let inner = self.inner.read();
        slow_trace::log_lock_wait(
            "shard.read",
            shard_lock_start,
            "stage=query_wait_for_shard_lock",
        );
        let engine = inner.engine()?;

        match measurement.system_iterator.as_deref() {
            Some("_field_series") => {
                // return NewFieldKeysIterator(s, opt)
            }
            Some("_series") => {
                // TODO(benbjohnson): Move up to the Shards.CreateIterator().
                // index, err := s.Index()
                // if err != nil {
                //     return nil, err
                // }
                // indexSet := IndexSet{Indexes: []Index{index}, SeriesFile: s.sfile}

                // itr, err := NewSeriesPointIterator(indexSet, opt)
                // if err != nil {
                //     return nil, err
                // }

                // return query.NewInterruptIterator(itr, opt.InterruptCh), nil
            }
            Some("_tag_keys") => {
                // return NewTagKeysIterator(s, opt)
            }
            _ => {}
        }
        if let Some(system_iterator) = &measurement.system_iterator {
            match system_iterator.as_str() {
                "_field_series" => {
                    // return NewFieldKeysIterator(s, opt)
                }
                "_series" => {
                    // TODO(benbjohnson): Move up to the Shards.CreateIterator().
                    // index, err := s.Index()
                    // if err != nil {
                    //     return nil, err
                    // }
                    // indexSet := IndexSet{Indexes: []Index{index}, SeriesFile: s.sfile}

                    // itr, err := NewSeriesPointIterator(indexSet, opt)
                    // if err != nil {
                    //     return nil, err
                    // }

                    // return query.NewInterruptIterator(itr, opt.InterruptCh), nil
                }
                "_tag_keys" => {
                    // return NewTagKeysIterator(s, opt)
                }
                _ => {}
            }
        }

        let measurement = &measurement.name;
        let query_start = slow_trace::now();
        let iter = engine.create_iterator(measurement, opt)?;
        slow_trace::log_query_stage(
            "query_total",
            query_start,
            "component=shard_create_iterator",
        );
        Ok(iter)
    }

    /// Returns a list of measurement names for the shard.
    pub fn measurement_names(&self) -> Result<Vec<Vec<u8>>> {
        let inner = self.inner.read();
        Ok(inner.engine()?.measurement_names()?)
    }

    /// FieldDimensions returns unique sets of fields and dimensions across a
    /// list of measurement sources for this shard. `fields` maps each field key
    /// to its data type; `dimensions` is the set of tag keys. This is the
    /// primary metadata used to build a query/table schema.
    pub fn field_dimensions(
        &self,
        measurements: &[&[u8]],
    ) -> Result<(HashMap<String, DataType>, HashSet<String>)> {
        let inner = self.inner.read();
        let engine = inner.engine()?;

        let mut fields: HashMap<String, DataType> = HashMap::new();
        let mut dimensions: HashSet<String> = HashSet::new();

        for &name in measurements {
            // Handle system sources (names prefixed with '_').
            if name.first() == Some(&b'_') {
                let keys: &[&str] = if name == b"_field_keys" {
                    &["field_key", "field_type"]
                } else if name == b"_series" {
                    &["key"]
                } else if name == b"_tag_keys" {
                    &["tag_key"]
                } else {
                    &[]
                };

                if !keys.is_empty() {
                    for k in keys {
                        let entry = fields.entry((*k).to_string()).or_insert(ql::UNKNOWN);
                        if less_than(*entry, ql::STRING) {
                            *entry = ql::STRING;
                        }
                    }
                    continue;
                }
                // Unknown system source: fall through to a measurement lookup.
            }

            if !engine.measurement_exists(name)? {
                continue;
            }

            // Append fields and keep the widest type per key.
            let mf = engine.measurement_fields(name);
            for (k, typ) in mf.field_set() {
                let entry = fields.entry(k).or_insert(ql::UNKNOWN);
                if less_than(*entry, typ) {
                    *entry = typ;
                }
            }

            // Tag keys become dimensions.
            for key in engine.measurement_tag_keys(name)? {
                dimensions.insert(key);
            }
        }

        Ok((fields, dimensions))
    }

    /// Builds the Arrow schema for a measurement on this shard: a `time` column
    /// plus every tag key (as Utf8) and field key (typed), in one flat column
    /// space. Ready for a DataFusion `TableProvider`.
    pub fn arrow_schema(&self, measurement: &[u8]) -> Result<arrow::datatypes::SchemaRef> {
        let (fields, dimensions) = self.field_dimensions(&[measurement])?;
        Ok(crate::metadata::build_arrow_schema(&fields, &dimensions))
    }

    /// Returns the set of tag keys for a measurement on this shard.
    pub fn measurement_tag_keys(&self, name: &[u8]) -> Result<HashSet<String>> {
        let inner = self.inner.read();
        Ok(inner.engine()?.measurement_tag_keys(name)?)
    }

    /// SHOW TAG KEYS FROM <measurement>: the sorted set of tag keys.
    pub fn tag_keys(&self, name: &[u8]) -> Result<Vec<String>> {
        let mut keys: Vec<String> = self.measurement_tag_keys(name)?.into_iter().collect();
        keys.sort();
        Ok(keys)
    }

    /// SHOW TAG VALUES FROM <measurement> WITH KEY IN (<keys>): the values for
    /// each requested tag key, returned as `(key, values)` pairs.
    pub fn tag_values(&self, name: &[u8], keys: &[&str]) -> Result<Vec<(String, Vec<String>)>> {
        // The collector sorts `owned` in place and returns values aligned to it.
        let mut owned: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
        let inner = self.inner.read();
        let values = inner
            .engine()?
            .measurement_tag_key_values(name, &mut owned, false)?;
        Ok(owned.into_iter().zip(values).collect())
    }

    /// SHOW SERIES FROM <measurement>: all series keys for a measurement.
    pub fn measurement_series_keys(&self, name: &[u8]) -> Result<Vec<Vec<u8>>> {
        let inner = self.inner.read();
        Ok(inner.engine()?.measurement_series_keys(name)?)
    }

    /// SHOW MEASUREMENTS WHERE <expr>: measurement names matching `expr`
    /// (predicate pushdown). `None` returns all names.
    pub fn measurement_names_by_predicate(
        &self,
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let inner = self.inner.read();
        Ok(inner.engine()?.measurement_names_by_expr(expr)?)
    }

    /// SHOW SERIES FROM <measurement> WHERE <expr>: series keys matching `expr`.
    pub fn series_keys_by_expr(
        &self,
        name: &[u8],
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let inner = self.inner.read();
        Ok(inner.engine()?.series_keys_by_expr(name, expr)?)
    }

    /// Estimated cardinality of a single tag key within a measurement.
    pub fn tag_key_cardinality(&self, name: &[u8], key: &[u8]) -> i64 {
        let inner = self.inner.read();
        match inner.engine() {
            Ok(engine) => engine.tag_key_cardinality(name, key),
            Err(_) => 0,
        }
    }

    /// HLL sketches (present, tombstoned) estimating series cardinality.
    pub fn series_sketches(&self) -> Result<(HLL, HLL)> {
        let inner = self.inner.read();
        Ok(inner.engine()?.series_sketches()?)
    }

    /// HLL sketches (present, tombstoned) estimating measurement cardinality.
    pub fn measurements_sketches(&self) -> Result<(HLL, HLL)> {
        let inner = self.inner.read();
        Ok(inner.engine()?.measurements_sketches()?)
    }

    /// Returns the data type for the field within the measurement.
    fn map_type(&self, measurement: &str, field: &str) -> Result<DataType> {
        let inner = self.inner.read();
        let engine = inner.engine()?;

        match field {
            "_name" | "_tag_key" | "_tag_value" | "_series_key" => return Ok(ql::STRING),
            _ => {}
        }

        match measurement {
            "_field_keys" => {
                if field == "field_key" || field == "field_type" {
                    return Ok(ql::STRING);
                }
                return Ok(ql::UNKNOWN);
            }
            "_series" => {
                if field == "key" {
                    return Ok(ql::STRING);
                }
                return Ok(ql::UNKNOWN);
            }
            "_tag_keys" => {
                if field == "tag_key" {
                    return Ok(ql::STRING);
                }
                return Ok(ql::UNKNOWN);
            }
            _ => {}
        }

        if !engine.measurement_exists(measurement.as_bytes())? {
            return Ok(ql::UNKNOWN);
        }

        let mf = engine.measurement_fields(measurement.as_bytes());
        if let Some(f) = mf.field(field) {
            return Ok(f.typ);
        }

        if engine.has_tag_key(measurement.as_bytes(), field.as_bytes())? {
            return Ok(ql::TAG);
        }

        Ok(ql::UNKNOWN)
    }

    /// create_snapshot will return a path to a temp directory
    /// containing hard links to the underlying shard files.
    pub fn create_snapshot(&self, skip_cache_ok: bool) -> Result<PathBuf> {
        let inner = self.inner.read();
        let engine = inner.engine()?;
        engine.create_snapshot(skip_cache_ok).context(EngineSnafu)
    }

    pub fn statistics(&self, tags: HashMap<String, String>) -> Vec<models::Statistic> {
        let inner = self.inner.read();
        let engine = match inner.engine() {
            Ok(engine) => engine,
            Err(err) => {
                return vec![];
            }
        };

        // Refresh our disk size stat
        if self.disk_size().is_err() {
            return vec![];
        }
        let series_n = engine.series_n();

        let mut tags = self.default_tags.merge(tags);

        // Set the index type on the tags.  N.B this needs to be checked since it's
        // only set when the shard is opened.
        let index_type = self.index_type();
        if !index_type.is_empty() {
            tags.insert("index_type".to_string(), index_type);
        }

        let mut statistics: Vec<models::Statistic> = vec![models::Statistic {
            name: "shard".to_string(),
            tags: tags.clone(),
            values: HashMap::from([
                (
                    STAT_WRITE_REQ.to_string(),
                    self.stats.write_req.load(Ordering::SeqCst),
                ),
                (
                    STAT_WRITE_REQ_OK.to_string(),
                    self.stats.write_req_ok.load(Ordering::SeqCst),
                ),
                (
                    STAT_WRITE_REQ_ERR.to_string(),
                    self.stats.write_req_err.load(Ordering::SeqCst),
                ),
                (STAT_SERIES_CREATE.to_string(), series_n),
                (
                    STAT_FIELDS_CREATE.to_string(),
                    self.stats.fields_created.load(Ordering::SeqCst),
                ),
                (
                    STAT_WRITE_POINTS_ERR.to_string(),
                    self.stats.write_points_err.load(Ordering::SeqCst),
                ),
                (
                    STAT_WRITE_POINTS_DROPPED.to_string(),
                    self.stats.write_points_dropped.load(Ordering::SeqCst),
                ),
                (
                    STAT_WRITE_POINTS_OK.to_string(),
                    self.stats.write_points_ok.load(Ordering::SeqCst),
                ),
                (
                    STAT_WRITE_BYTES.to_string(),
                    self.stats.bytes_written.load(Ordering::SeqCst),
                ),
                (
                    STAT_DISK_BYTES.to_string(),
                    self.stats.disk_bytes.load(Ordering::SeqCst),
                ),
            ]),
        }];

        // Add the index and engine statistics.
        statistics.append(&mut engine.statistics(tags));

        statistics
    }
}

impl Inner {
    /// engine safely (under an RLock) returns a reference to the shard's Engine, or
    /// an error if the Engine is closed, or the shard is currently disabled.
    ///
    /// The shard's Engine should always be accessed via a call to inner.engine(), rather
    /// than directly referencing Shard.engine.
    fn engine(&self) -> Result<&Engine> {
        self.ready()?;
        Ok(self.engine.as_ref().unwrap())
    }

    fn ready(&self) -> Result<()> {
        let mut err = Ok(());
        if self.engine.is_none() {
            err = Err(Error::EngineClosed);
        } else if !self.enabled {
            err = Err(Error::ShardDisabled);
        }

        err
    }
}

// ShardStatistics maintains statistics for a shard.
#[derive(Default)]
pub struct ShardStatistics {
    write_req: AtomicI64,
    write_req_ok: AtomicI64,
    write_req_err: AtomicI64,
    fields_created: AtomicI64,
    write_points_err: AtomicI64,
    write_points_dropped: AtomicI64,
    write_points_ok: AtomicI64,
    bytes_written: AtomicI64,
    disk_bytes: AtomicI64,
}

pub struct FieldCreate {
    measurement: Vec<u8>,
    field: Field,
}

// Field represents a series field. All of the fields must be hashable.
pub struct Field {
    id: u8,
    name: String,
    typ: ql::DataType,
}

fn validate_field(mf: &Arc<MeasurementFields>, point: &models::Point) -> Result<()> {
    let iter = point.field_iter();
    for k in iter {
        // Skip fields name "time", they are illegal.
        if k.field_key() == TIME_BYTES.as_bytes() {
            continue;
        }

        // If the fields is not present, there cannot be a conflict.
        let f = mf.field_bytes(k.field_key());
        if f.is_none() {
            continue;
        }

        let f = f.unwrap();
        let data_type = data_type_from_models_field_type(k.field_type());
        if data_type == ql::UNKNOWN {
            continue;
        }
        // If the types are not the same, there is a conflict.
        if f.typ != data_type {
            let point_name = point.name();
            return Err(Error::PartialWrite {
                reason: format!(
                    "{}: input field \"{}\" on measurement \"{}\" is type {}, already exists as type {}",
                    Error::FieldTypeConflict,
                    to_str!(k.field_key()),
                    to_str!(&point_name),
                    data_type,
                    f.typ
                ),
                dropped: 1,
                dropped_keys: vec![],
            });
        }
    }

    Ok(())
}

fn decode_sotre_path(path: &str) -> (String, String) {
    // path: "/tmp/shard_test1818931483/shard"
    // db: tmp
    // rp: "shard_test1818931483"
    // Clean and convert to Path
    let path = Path::new(path)
        .canonicalize()
        .unwrap_or_else(|_| Path::new(path).to_path_buf());

    // Strip last segment (shard or wal name)
    let path = path.parent().unwrap_or_else(|| Path::new(""));

    // Get retention policy
    let retention_policy = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();

    // Go up one more level to get database
    let db_path = path.parent().unwrap_or_else(|| Path::new(""));
    let database = db_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();

    (database, retention_policy)
}

#[cfg(any(test, feature = "benchmarking"))]
pub mod tests {
    use std::{
        any::Any,
        collections::{HashMap, VecDeque},
        path::Path,
        sync::Arc,
    };

    use common_util::{runtime::global::spawn_blocking_global, time, wait_group::WaitGroup};
    use models::{self, Fields, RawVal, points::Point};
    use ql::{
        ir::{
            ConditionalExpression, Expr, Literal, Measurement, TimeDimension, VarRef,
            VarRefDataType, WhereClause,
        },
        query::iterator::IteratorOptions,
    };
    use scopeguard::defer;
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;

    use super::Error;
    use crate::{
        engine::{
            EngineOptions, VLogOptions,
            tsm1::{
                engine::tests::{TestSeriesIDSets, generate_data_with_tag_count},
                iterator,
                measurement_fields::MeasurementFieldSet,
                query_iterator::{self, FloatIterator, IntegerIterator, QueryIterator},
                query_point,
            },
        },
        series_file::{self, SeriesFile, tests::must_open_series_file},
        series_set,
        shard::{Shard, Shards},
    };

    /// Create several shards all sharing the same
    fn new_test_shard(
        id: u64,
        root: &Path,
        sfile: Arc<SeriesFile>,
        mut opt: EngineOptions,
    ) -> Arc<Shard> {
        let shard_root = root.join(format!("shard_{id}"));
        let wal_root = root.join(format!("wal_{id}"));
        let vlog_root = root.join(format!("vlog_{id}"));
        let vlog_index_wal_root = root.join(format!("vlog_index_wal_{id}"));

        // let mut opt = EngineOptions::default();
        opt.config.wal_dir = wal_root.to_str().unwrap().to_string();
        // let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
        // opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

        let shard = Arc::new(
            Shard::new(
                id,
                shard_root,
                wal_root,
                vlog_root,
                vlog_index_wal_root,
                sfile,
                opt,
            )
            .unwrap(),
        );
        shard.open().unwrap();
        shard
    }

    fn new_test_shards(root: &Path, sfile: Arc<SeriesFile>, n: u64) -> Shards {
        let mut shards = vec![];
        let mut id_sets = vec![];
        for i in 0..n {
            id_sets.push(Arc::new(series_set::SeriesIDSet::new(&[])));
        }

        for i in 0..n {
            // Build engine options.
            let mut opt = EngineOptions::default();
            // opt.config.wal_dir = wal_root.to_str().unwrap().to_string();
            // Initialise series id sets. Need to do this as it's normally done at the store level.
            opt.series_id_sets = Some(Box::new(TestSeriesIDSets(id_sets.clone())));

            let sh = new_test_shard(i, root, Arc::clone(&sfile), opt);
            shards.push(sh);
        }

        Shards(shards)
    }

    // fn collect_float_points(
    //     mut itr: Box<dyn QueryIterator + Send + Sync>,
    // ) -> Vec<query_point::FloatPoint> {
    //     let itr = itr.as_any_mut();
    //     let mut fitr = {
    //         if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatMergeIter>() {
    //             fitr as &mut dyn FloatIterator
    //         } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatInterruptIter>() {
    //             fitr as &mut dyn FloatIterator
    //         } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatLimitIter>() {
    //             fitr as &mut dyn FloatIterator
    //         } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatSortedMergeIter>() {
    //             fitr as &mut dyn FloatIterator
    //         } else if let Some(fitr) = itr.downcast_mut::<iterator::FloatIter>() {
    //             fitr as &mut dyn FloatIterator
    //         } else {
    //             panic!("invalid iterator");
    //         }
    //     };

    //     let mut points = vec![];
    //     while let Some(p) = fitr.next() {
    //         points.push(p);
    //     }
    //     fitr.close();
    //     points
    // }

    // fn collect_string_points(
    //     mut itr: Box<dyn QueryIterator + Send + Sync>,
    // ) -> Vec<query_point::StringPoint> {
    //     let itr = itr.as_any_mut();
    //     let mut sitr = {
    //         if let Some(sitr) = itr.downcast_mut::<query_iterator::StringMergeIter>() {
    //             sitr as &mut dyn query_iterator::StringIterator
    //         } else if let Some(sitr) = itr.downcast_mut::<query_iterator::StringInterruptIter>() {
    //             sitr as &mut dyn query_iterator::StringIterator
    //         } else if let Some(sitr) = itr.downcast_mut::<query_iterator::StringLimitIter>() {
    //             sitr as &mut dyn query_iterator::StringIterator
    //         } else if let Some(sitr) = itr.downcast_mut::<query_iterator::StringSortedMergeIter>() {
    //             sitr as &mut dyn query_iterator::StringIterator
    //         } else if let Some(sitr) = itr.downcast_mut::<iterator::StringIter>() {
    //             sitr as &mut dyn query_iterator::StringIterator
    //         } else if let Some(sitr) = itr.downcast_mut::<super::StringPointsIterator>() {
    //             sitr as &mut dyn query_iterator::StringIterator
    //         } else {
    //             panic!("invalid iterator");
    //         }
    //     };

    //     let mut points = vec![];
    //     while let Some(p) = sitr.next() {
    //         points.push(p);
    //     }
    //     sitr.close();
    //     points
    // }

    fn host_condition(host0: &str, host1: &str) -> WhereClause {
        let lhs = ConditionalExpression::Expr(Box::new(Expr::VarRef(VarRef {
            name: "host".into(),
            data_type: Some(VarRefDataType::Tag),
        })))
        .eq(ConditionalExpression::Expr(Box::new(Expr::Literal(
            Literal::from(host0.to_string()),
        ))));
        let rhs = ConditionalExpression::Expr(Box::new(Expr::VarRef(VarRef {
            name: "host".into(),
            data_type: Some(VarRefDataType::Tag),
        })))
        .eq(ConditionalExpression::Expr(Box::new(Expr::Literal(
            Literal::from(host1.to_string()),
        ))));

        WhereClause::new(lhs.or(rhs))
    }

    // #[test]
    // fn test_shards_sort() {
    //     let tmp_dir = must_temp_shard_dir();
    //     let sfile = Arc::new(must_open_series_file().0);
    //     let sf = Arc::clone(&sfile);
    //     defer! {
    //         sf.close();
    //     }

    //     let mut opt = EngineOptions::default();
    //     let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
    //     opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

    //     let sh1 = new_test_shard(10, tmp_dir.path(), Arc::clone(&sfile), opt.clone());
    //     let sh2 = new_test_shard(2, tmp_dir.path(), Arc::clone(&sfile), opt.clone());
    //     let sh3 = new_test_shard(7, tmp_dir.path(), Arc::clone(&sfile), opt);

    //     let mut shards = Shards(vec![Arc::clone(&sh1), Arc::clone(&sh2), Arc::clone(&sh3)]);
    //     assert_eq!(shards.len(), 3);
    //     assert!(shards.less(1, 0));
    //     shards.swap(0, 1);
    //     assert_eq!(shards.0[0].id(), 2);
    //     assert_eq!(shards.0[1].id(), 10);

    //     shards.sort();
    //     assert_eq!(shards.0[0].id(), 2);
    //     assert_eq!(shards.0[1].id(), 7);
    //     assert_eq!(shards.0[2].id(), 10);

    //     sh1.close().unwrap();
    //     sh2.close().unwrap();
    //     sh3.close().unwrap();
    // }

    // #[test]
    // fn test_shards_field_keys_by_measurement() {
    //     let tmp_dir = must_temp_shard_dir();
    //     let sfile = Arc::new(must_open_series_file().0);
    //     let sf = Arc::clone(&sfile);
    //     defer! {
    //         sf.close();
    //     }

    //     let mut opt = EngineOptions::default();
    //     let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
    //     opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

    //     let sh1 = new_test_shard(1, tmp_dir.path(), Arc::clone(&sfile), opt.clone());
    //     let sh2 = new_test_shard(2, tmp_dir.path(), Arc::clone(&sfile), opt);

    //     let shards = Shards(vec![sh1, sh2]);

    //     shards[0]
    //         .write_points_string(&["cpu,host=serverA,region=uswest a=2.2,b=33.3,value=100 0"])
    //         .unwrap();
    //     shards[1]
    //         .write_points_string(&[
    //             "cpu,host=serverA,region=uswest a=2.2,c=12.3,value=100,z=\"hello\" 0",
    //             "disk q=100 0",
    //         ])
    //         .unwrap();

    //     let exp = vec!["a".to_string(), "b".to_string(), "value".to_string()];
    //     let got = Shards(vec![Arc::clone(&shards[0])]).field_keys_by_measurement("cpu".as_bytes());
    //     assert_eq!(exp, got, "exp={:?}, got={:?}", exp, got);

    //     let exp = vec![
    //         "a".to_string(),
    //         "b".to_string(),
    //         "c".to_string(),
    //         "value".to_string(),
    //         "z".to_string(),
    //     ];
    //     let got = shards.shards().field_keys_by_measurement("cpu".as_bytes());
    //     assert_eq!(exp, got, "exp={:?}, got={:?}", exp, got);

    //     shards.close().unwrap()
    // }

    // #[test]
    // fn test_shard_map_type() {
    //     let tmp_dir = must_temp_shard_dir();
    //     let sfile = Arc::new(must_open_series_file().0);
    //     let sf = Arc::clone(&sfile);
    //     defer! {
    //         sf.close();
    //     }

    //     let mut opt = EngineOptions::default();
    //     let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
    //     opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

    //     let sh1 = new_test_shard(1, tmp_dir.path(), Arc::clone(&sfile), opt.clone());
    //     sh1.write_points_string(&[
    //         "cpu,host=serverA,region=uswest value=100 0",
    //         "cpu,host=serverA,region=uswest value=50,val2=5  10",
    //         "cpu,host=serverB,region=uswest value=25  0",
    //     ])
    //     .unwrap();

    //     let sh2 = new_test_shard(2, tmp_dir.path(), Arc::clone(&sfile), opt.clone());
    //     sh2.write_points_string(&[
    //         "mem,host=serverA value=25i 0",
    //         "mem,host=serverB value=50i,val3=t 10",
    //         "_reserved,region=uswest value=\"foo\" 0",
    //     ])
    //     .unwrap();

    //     let sh = Shards(vec![sh1, sh2]);

    //     assert_eq!(sh.map_type("cpu", "value"), ql::FLOAT);
    //     assert_eq!(sh.map_type("cpu", "host"), ql::TAG);
    //     assert_eq!(sh.map_type("cpu", "region"), ql::TAG);
    //     assert_eq!(sh.map_type("cpu", "val2"), ql::FLOAT);
    //     assert_eq!(sh.map_type("cpu", "unknown"), ql::UNKNOWN);
    //     assert_eq!(sh.map_type("mem", "value"), ql::INTEGER);
    //     assert_eq!(sh.map_type("mem", "val3"), ql::BOOL);
    //     assert_eq!(sh.map_type("mem", "host"), ql::TAG);
    //     assert_eq!(sh.map_type("unknown", "unknown"), ql::UNKNOWN);
    //     assert_eq!(sh.map_type("_field_keys", "field_key"), ql::STRING);
    //     assert_eq!(sh.map_type("_field_keys", "field_type"), ql::STRING);
    //     assert_eq!(sh.map_type("_field_keys", "unknown"), ql::UNKNOWN);
    //     assert_eq!(sh.map_type("_series", "key"), ql::STRING);
    //     assert_eq!(sh.map_type("_series", "unknown"), ql::UNKNOWN);
    //     assert_eq!(sh.map_type("_tag_keys", "tag_key"), ql::STRING);
    //     assert_eq!(sh.map_type("_tag_keys", "unknown"), ql::UNKNOWN);
    //     assert_eq!(sh.map_type("_reserved", "value"), ql::STRING);
    //     assert_eq!(sh.map_type("_reserved", "region"), ql::TAG);

    //     sh.close().unwrap();
    // }

    // #[test]
    // fn test_shards_create_iterator_ascending() {
    //     let tmp_dir = must_temp_shard_dir();
    //     let sfile = Arc::new(must_open_series_file().0);
    //     let sf = Arc::clone(&sfile);
    //     defer! {
    //         sf.close();
    //     }

    //     let shards = new_test_shards(tmp_dir.path(), Arc::clone(&sfile), 2);
    //     shards[0]
    //         .write_points_string(&[
    //             "cpu,host=server01 value=1.0 1000000000",
    //             "cpu,host=server01 value=3.0 3000000000",
    //         ])
    //         .unwrap();
    //     shards[1]
    //         .write_points_string(&[
    //             "cpu,host=server02 value=2.0 2000000000",
    //             "cpu,host=server02 value=4.0 4000000000",
    //         ])
    //         .unwrap();

    //     let opt = Arc::new(IteratorOptions {
    //         expr: Some(Expr::VarRef(VarRef {
    //             name: "value".into(),
    //             data_type: Some(VarRefDataType::Float),
    //         })),
    //         interval: Some(TimeDimension {
    //             interval: Expr::Literal(Literal::Duration(0)),
    //             offset: None,
    //         }),
    //         condition: Some(host_condition("server01", "server02")),
    //         start_time: ql::QL_MIN_TIME,
    //         end_time: ql::QL_MAX_TIME,
    //         ascending: true,
    //         ordered: true,
    //         interrupt: Some(CancellationToken::new()),
    //         ..Default::default()
    //     });

    //     let measurement = Measurement {
    //         name: QualifiedMeasurementName {
    //             database: None,
    //             retention_policy: None,
    //             name: MeasurementName::Name(Identifier::new("cpu".to_string())),
    //         },
    //         system_iterator: None,
    //     };
    //     let itr = shards
    //         .create_iterator(&measurement, Arc::clone(&opt))
    //         .unwrap()
    //         .unwrap();
    //     let points = collect_float_points(itr);
    //     let got = points
    //         .iter()
    //         .map(|p| (p.time(), p.value()))
    //         .collect::<Vec<_>>();
    //     let exp = vec![
    //         (1_000_000_000, 1.0),
    //         (2_000_000_000, 2.0),
    //         (3_000_000_000, 3.0),
    //         (4_000_000_000, 4.0),
    //     ];
    //     assert_eq!(exp, got, "exp={:?}, got={:?}", exp, got);

    //     shards.close().unwrap();
    // }

    // #[test]
    // fn test_shards_create_iterator_descending() {
    //     let tmp_dir = must_temp_shard_dir();
    //     let sfile = Arc::new(must_open_series_file().0);
    //     let sf = Arc::clone(&sfile);
    //     defer! {
    //         sf.close();
    //     }

    //     let shards = new_test_shards(tmp_dir.path(), Arc::clone(&sfile), 2);
    //     shards[0]
    //         .write_points_string(&[
    //             "cpu,host=server01 value=1.0 1000000000",
    //             "cpu,host=server01 value=3.0 3000000000",
    //         ])
    //         .unwrap();
    //     shards[1]
    //         .write_points_string(&[
    //             "cpu,host=server02 value=2.0 2000000000",
    //             "cpu,host=server02 value=4.0 4000000000",
    //         ])
    //         .unwrap();

    //     let opt = Arc::new(IteratorOptions {
    //         expr: Some(Expr::VarRef(VarRef {
    //             name: "value".into(),
    //             data_type: Some(VarRefDataType::Float),
    //         })),
    //         interval: Some(TimeDimension {
    //             interval: Expr::Literal(Literal::Duration(0)),
    //             offset: None,
    //         }),
    //         condition: Some(host_condition("server01", "server02")),
    //         start_time: ql::QL_MIN_TIME,
    //         end_time: ql::QL_MAX_TIME,
    //         ascending: false,
    //         ordered: true,
    //         interrupt: Some(CancellationToken::new()),
    //         ..Default::default()
    //     });

    //             let measurement = Measurement {
    //         name: QualifiedMeasurementName {
    //             database: None,
    //             retention_policy: None,
    //             name: MeasurementName::Name(Identifier::new("cpu".to_string())),
    //         },
    //         system_iterator: None,
    //     };
    //     let itr = shards
    //         .create_iterator(&measurement, Arc::clone(&opt))
    //         .unwrap()
    //         .unwrap();
    //     let points = collect_float_points(itr);
    //     let got = points
    //         .iter()
    //         .map(|p| (p.time(), p.value()))
    //         .collect::<Vec<_>>();
    //     let exp = vec![
    //         (4_000_000_000, 4.0),
    //         (3_000_000_000, 3.0),
    //         (2_000_000_000, 2.0),
    //         (1_000_000_000, 1.0),
    //     ];
    //     assert_eq!(exp, got, "exp={:?}, got={:?}", exp, got);

    //     shards.close().unwrap();
    // }

    // // #[test]
    // // fn test_shards_create_iterator_series() {
    // //     let tmp_dir = must_temp_shard_dir();
    // //     let sfile = Arc::new(must_open_series_file().0);
    // //     let sf = Arc::clone(&sfile);
    // //     defer! {
    // //         sf.close();
    // //     }

    // //     let shards = new_test_shards(tmp_dir.path(), Arc::clone(&sfile), 2);
    // //     shards[0]
    // //         .write_points_string(&[
    // //             "cpu,host=server01,region=west value=1.0 0",
    // //             "cpu,host=server02,region=east value=2.0 0",
    // //         ])
    // //         .unwrap();
    // //     shards[1]
    // //         .write_points_string(&[
    // //             "mem,host=server03 value=3.0 0",
    // //             "disk,host=server04 value=4.0 0",
    // //         ])
    // //         .unwrap();

    // //     let opt = Arc::new(IteratorOptions {
    // //         ascending: true,
    // //         ordered: true,
    // //         interrupt: Some(CancellationToken::new()),
    // //         ..Default::default()
    // //     });

    // //     let measurement = Measurement::with_system_iterator("_series", SystemIterator::Series);
    // //     let itr = shards
    // //         .create_iterator(&measurement, Arc::clone(&opt))
    // //         .unwrap()
    // //         .unwrap();
    // //     let points = collect_string_points(itr);
    // //     let got = points.iter().map(|p| p.value()).collect::<Vec<_>>();
    // //     let exp = vec![
    // //         "cpu,host=server01,region=west".to_string(),
    // //         "cpu,host=server02,region=east".to_string(),
    // //         "disk,host=server04".to_string(),
    // //         "mem,host=server03".to_string(),
    // //     ];
    // //     assert_eq!(exp, got, "exp={:?}, got={:?}", exp, got);

    // //     shards.close().unwrap();
    // // }

    #[test]
    fn test_shard_write_and_index() {
        let tmp_dir = must_temp_shard_dir();
        let tmp_shard = tmp_dir.path().join("shard");
        let tmp_wal = tmp_dir.path().join("wal");
        let tmp_vlog = tmp_dir.path().join("vlog");
        let tmp_vlog_index_wal = tmp_dir.path().join("vlog_index_wal");

        let sfile = Arc::new(must_open_series_file().0);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();

        let mut sh = Shard::new(
            1,
            tmp_shard.clone(),
            tmp_wal.clone(),
            tmp_vlog.clone(),
            tmp_vlog_index_wal.clone(),
            Arc::clone(&sfile),
            opt.clone(),
        )
        .unwrap();

        // Calling WritePoints when the engine is not open will return
        // ErrEngineClosed.
        let got = sh.write_points(&mut []);
        match got {
            Err(Error::EngineClosed) => {}
            _ => panic!("got: {:?}, exp: {:?}", got, Error::EngineClosed),
        }

        sh.open().unwrap();

        let mut pt = models::points::must_new_point(
            "cpu".to_string(),
            models::Tags::from(HashMap::from([(
                "host".as_bytes().to_vec(),
                "server".as_bytes().to_vec(),
            )])),
            Fields(HashMap::from([("value".to_string(), RawVal::F64(1.0))])),
            time::Time::from_timestamp(1, 2),
        );

        sh.write_points(&mut [pt.clone()]).unwrap();

        pt.set_time(time::Time::from_timestamp(2, 3));
        sh.write_points(&mut [pt.clone()]).unwrap();

        let cnt = sh.series_n();
        assert_eq!(cnt, 1, "got {}, exp {} series in index", cnt, 1);

        // ensure the index gets loaded after closing and opening the shard
        sh.close().unwrap();

        let mut sh = Shard::new(
            1,
            tmp_shard,
            tmp_wal,
            tmp_vlog,
            tmp_vlog_index_wal,
            sfile,
            opt,
        )
        .unwrap();
        sh.open().unwrap();

        let cnt = sh.series_n();
        assert_eq!(cnt, 1, "got {}, exp {} series in index", cnt, 1);

        // and ensure that we can still write data
        pt.set_time(time::Time::from_timestamp(2, 6));
        sh.write_points(&mut [pt]).unwrap();
    }

    fn validate_index(sh: &Shard, path: &Path) {
        let cnt = sh.series_n();
        assert_eq!(cnt, 1, "got {}, exp {} series in index", cnt, 1);

        match std::fs::metadata(path) {
            Err(e) => {
                if e.kind() == std::io::ErrorKind::NotFound {
                    panic!("index path {:?} does not exist", path);
                }
            }
            Ok(meta) => {
                if !meta.is_dir() {
                    panic!("index path {:?} is not a directory", path);
                }
            }
        }
    }

    #[test]
    fn test_shard_rebuid_index() {
        let tmp_dir = must_temp_shard_dir();
        let tmp_shard = tmp_dir.path().join("shard");
        let tmp_wal = tmp_dir.path().join("wal");
        let tmp_vlog = tmp_dir.path().join("vlog");
        let tmp_vlog_index_wal = tmp_dir.path().join("vlog_index_wal");

        let sfile = Arc::new(must_open_series_file().0);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();

        let mut sh = Shard::new(
            1,
            tmp_shard.clone(),
            tmp_wal.clone(),
            tmp_vlog.clone(),
            tmp_vlog_index_wal.clone(),
            Arc::clone(&sfile),
            opt.clone(),
        )
        .unwrap();
        sh.open().unwrap();

        let mut pt = models::points::must_new_point(
            "cpu".to_string(),
            models::Tags::from(HashMap::from([(
                "host".as_bytes().to_vec(),
                "server".as_bytes().to_vec(),
            )])),
            Fields(HashMap::from([("value".to_string(), RawVal::F64(1.0))])),
            time::Time::from_timestamp(1, 2),
        );

        sh.write_points(&mut [pt.clone()]).unwrap();

        pt.set_time(time::Time::from_timestamp(2, 3));
        sh.write_points(&mut [pt.clone()]).unwrap();

        let index_path = tmp_shard.join("index");

        validate_index(&sh, &index_path);

        // ensure the index gets rebuilt after its directory is deleted and
        // the shard is reopened.
        sh.close().unwrap();

        std::fs::remove_dir_all(&index_path).unwrap();

        let mut sh = Shard::new(
            1,
            tmp_shard,
            tmp_wal,
            tmp_vlog,
            tmp_vlog_index_wal,
            sfile,
            opt,
        )
        .unwrap();
        sh.open().unwrap();

        validate_index(&sh, &index_path);

        pt.set_time(time::Time::from_timestamp(2, 6));
        sh.write_points(&mut [pt]).unwrap();
    }

    #[test]
    fn test_shard_open_corrupt_fields_index() {
        let tmp_dir = must_temp_shard_dir();
        let tmp_shard = tmp_dir.path().join("shard");
        let tmp_wal = tmp_dir.path().join("wal");
        let tmp_vlog = tmp_dir.path().join("vlog");
        let tmp_vlog_index_wal = tmp_dir.path().join("vlog_index_wal");

        let sfile = Arc::new(must_open_series_file().0);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();

        let mut sh = Shard::new(
            1,
            tmp_shard.clone(),
            tmp_wal.clone(),
            tmp_vlog.clone(),
            tmp_vlog_index_wal.clone(),
            Arc::clone(&sfile),
            opt.clone(),
        )
        .unwrap();

        // Calling WritePoints when the engine is not open will return
        // ErrEngineClosed.
        let got = sh.write_points(&mut []);
        match got {
            Err(Error::EngineClosed) => {}
            _ => panic!("got: {:?}, exp: {:?}", got, Error::EngineClosed),
        }

        sh.open().unwrap();

        let pt = models::points::must_new_point(
            "cpu".to_string(),
            models::Tags::from(HashMap::from([(
                "host".as_bytes().to_vec(),
                "server".as_bytes().to_vec(),
            )])),
            Fields(HashMap::from([("value".to_string(), RawVal::F64(1.0))])),
            time::Time::from_timestamp(1, 2),
        );

        sh.write_points(&mut [pt]).unwrap();

        sh.close().unwrap();

        let path = tmp_shard.join("fields.idx");
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)
            .unwrap();
        f.set_len(6).unwrap();

        let err = sh.open();
        if err.is_err() {
            eprintln!("error opening shard: {:?}", err);
        }
    }

    #[test]
    fn test_shard_write_time_tag() {
        let tmp_dir = must_temp_shard_dir();
        let tmp_shard = tmp_dir.path().join("shard");
        let tmp_wal = tmp_dir.path().join("wal");
        let tmp_vlog = tmp_dir.path().join("vlog");
        let tmp_vlog_index_wal = tmp_dir.path().join("vlog_index_wal");

        let sfile = Arc::new(must_open_series_file().0);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();

        let mut sh = Shard::new(
            1,
            tmp_shard.clone(),
            tmp_wal.clone(),
            tmp_vlog.clone(),
            tmp_vlog_index_wal.clone(),
            Arc::clone(&sfile),
            opt.clone(),
        )
        .unwrap();
        sh.open().unwrap();

        // FIXME: append_field ERROR!!!! 应该是 "time=1"，而不是"time=1.0" !!!!!
        let pt = models::points::must_new_point(
            "cpu".to_string(),
            models::Tags::from(HashMap::new()),
            Fields(HashMap::from([("time".to_string(), RawVal::F64(1.0))])),
            time::Time::from_timestamp(1, 2),
        );

        assert!(
            sh.write_points(&mut [pt]).is_err(),
            "expected error: got Ok"
        );

        let pt = models::points::must_new_point(
            "cpu".to_string(),
            models::Tags::from(HashMap::new()),
            Fields(HashMap::from([
                ("value".to_string(), RawVal::F64(1.0)),
                ("time".to_string(), RawVal::F64(1.0)),
            ])),
            time::Time::from_timestamp(1, 2),
        );

        let err = sh.write_points(&mut [pt]);
        assert!(err.is_ok(), "unexpected error: {:?}", err);

        let mf = sh.measurement_fields("cpu".as_bytes());
        assert!(mf.is_some(), "expected cpu measurement fields");

        let field_n = mf.unwrap().field_n();
        assert_eq!(
            field_n, 1,
            "invalid numnber of field names, got={}, exp={}",
            field_n, 1
        );

        sh.close().unwrap();
    }

    #[test]
    fn test_shard_write_time_field() {
        let tmp_dir = must_temp_shard_dir();
        let tmp_shard = tmp_dir.path().join("shard");
        let tmp_wal = tmp_dir.path().join("wal");
        let tmp_vlog = tmp_dir.path().join("vlog");
        let tmp_vlog_index_wal = tmp_dir.path().join("vlog_index_wal");

        let sfile = Arc::new(must_open_series_file().0);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();

        let mut sh = Shard::new(
            1,
            tmp_shard.clone(),
            tmp_wal.clone(),
            tmp_vlog.clone(),
            tmp_vlog_index_wal.clone(),
            Arc::clone(&sfile),
            opt.clone(),
        )
        .unwrap();
        sh.open().unwrap();

        let mut pt = models::points::must_new_point(
            "cpu".to_string(),
            models::Tags::from(HashMap::from([(
                "time".as_bytes().to_vec(),
                "now".as_bytes().to_vec(),
            )])),
            Fields(HashMap::from([("value".to_string(), RawVal::F64(1.0))])),
            time::Time::from_timestamp(1, 2),
        );

        assert!(
            sh.write_points(&mut [pt]).is_err(),
            "expected error: got Ok"
        );

        let key = models::points::make_key("cpu".as_bytes(), &models::Tags::default());
        assert_eq!(
            sh.measurement_exists(&key).unwrap(),
            false,
            "unexpected series"
        );

        sh.close().unwrap();
    }

    #[test]
    fn test_shard_write_add_new_field() {
        let tmp_dir = must_temp_shard_dir();
        let tmp_shard = tmp_dir.path().join("shard");
        let tmp_wal = tmp_dir.path().join("wal");
        let tmp_vlog = tmp_dir.path().join("vlog");
        let tmp_vlog_index_wal = tmp_dir.path().join("vlog_index_wal");

        let sfile = Arc::new(must_open_series_file().0);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();

        let mut sh = Shard::new(
            1,
            tmp_shard.clone(),
            tmp_wal.clone(),
            tmp_vlog.clone(),
            tmp_vlog_index_wal.clone(),
            Arc::clone(&sfile),
            opt.clone(),
        )
        .unwrap();
        sh.open().unwrap();

        let mut pt = models::points::must_new_point(
            "cpu".to_string(),
            models::Tags::from(HashMap::from([(
                "host".as_bytes().to_vec(),
                "server".as_bytes().to_vec(),
            )])),
            Fields(HashMap::from([("value".to_string(), RawVal::F64(1.0))])),
            time::Time::from_timestamp(1, 2),
        );

        sh.write_points(&mut [pt]).unwrap();

        let mut pt = models::points::must_new_point(
            "cpu".to_string(),
            models::Tags::from(HashMap::from([(
                "host".as_bytes().to_vec(),
                "server".as_bytes().to_vec(),
            )])),
            Fields(HashMap::from([
                ("value".to_string(), RawVal::F64(1.0)),
                ("value2".to_string(), RawVal::F64(2.0)),
            ])),
            time::Time::from_timestamp(1, 2),
        );

        sh.write_points(&mut [pt]).unwrap();

        let series_n = sh.series_n();
        assert_eq!(
            series_n, 1,
            "got {} series, exp {} series in index",
            series_n, 1
        );

        sh.close().unwrap();
    }

    // Tests concurrently writing to the same shard with different field types which
    // can trigger a panic when the shard is snapshotted to TSM files.
    #[test]
    fn test_shard_write_points_field_conflict_concurrent() {
        let tmp_dir = must_temp_shard_dir();
        let tmp_shard = tmp_dir.path().join("shard");
        let tmp_wal = tmp_dir.path().join("wal");
        let tmp_vlog = tmp_dir.path().join("vlog");
        let tmp_vlog_index_wal = tmp_dir.path().join("vlog_index_wal");

        let sfile = Arc::new(must_open_series_file().0);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();
        let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
        opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

        let mut sh = Arc::new(
            Shard::new(
                1,
                tmp_shard.clone(),
                tmp_wal.clone(),
                tmp_vlog.clone(),
                tmp_vlog_index_wal.clone(),
                Arc::clone(&sfile),
                opt.clone(),
            )
            .unwrap(),
        );
        sh.open().unwrap();

        let mut points = vec![];
        for i in 0..1000 {
            if i < 500 {
                points.push(models::points::must_new_point(
                    "cpu".to_string(),
                    models::Tags::from(HashMap::from([(
                        "host".as_bytes().to_vec(),
                        "server".as_bytes().to_vec(),
                    )])),
                    Fields(HashMap::from([("value".to_string(), RawVal::F64(1.0))])),
                    time::Time::from_timestamp(i, 0),
                ));
            } else {
                points.push(models::points::must_new_point(
                    "cpu".to_string(),
                    models::Tags::from(HashMap::from([(
                        "host".as_bytes().to_vec(),
                        "server".as_bytes().to_vec(),
                    )])),
                    Fields(HashMap::from([("value".to_string(), RawVal::I64(1))])),
                    time::Time::from_timestamp(i, 0),
                ));
            }
        }

        let mut ps1 = points.split_off(500);

        let wg = WaitGroup::new();
        wg.add(2);

        let wg1 = wg.clone();
        let sh1 = Arc::clone(&sh);
        let (tx1, rx1) = tokio::sync::oneshot::channel();
        spawn_blocking_global(move || {
            for _ in 0..50 {
                if let Err(e) = sh1.delete_measurement("cpu".as_bytes()) {
                    tx1.send(Err(e));
                    return;
                }

                let _ = sh1.write_points(&mut ps1);
                if let Ok(path) = sh1.create_snapshot(false) {
                    let _ = std::fs::remove_dir_all(&path);
                }
            }
            tx1.send(Ok(()));
            wg1.done();
        });

        let wg2 = wg.clone();
        let sh2 = Arc::clone(&sh);
        let (tx2, rx2) = tokio::sync::oneshot::channel();
        spawn_blocking_global(move || {
            for _ in 0..50 {
                if let Err(e) = sh2.delete_measurement("cpu".as_bytes()) {
                    tx2.send(Err(e));
                    return;
                }
                let _ = sh2.write_points(&mut points);
                if let Ok(path) = sh2.create_snapshot(false) {
                    let _ = std::fs::remove_dir_all(&path);
                }
            }
            tx2.send(Ok(()));
            wg2.done();
        });

        wg.wait();

        if let Err(e) = rx1.blocking_recv().unwrap() {
            panic!("{:?}", e);
        }
        if let Err(e) = rx2.blocking_recv().unwrap() {
            panic!("{:?}", e);
        }

        sh.close().unwrap();
    }

    // FIXME: too slow !
    #[test]
    #[ignore]
    fn test_shard_write_points_field_conflict_concurrent_query() {
        let tmp_dir = must_temp_shard_dir();
        let tmp_shard = tmp_dir.path().join("shard");
        let tmp_wal = tmp_dir.path().join("wal");
        let tmp_vlog = tmp_dir.path().join("vlog");
        let tmp_vlog_index_wal = tmp_dir.path().join("vlog_index_wal");

        let sfile = Arc::new(must_open_series_file().0);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();
        let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
        opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

        let mut sh = Arc::new(
            Shard::new(
                1,
                tmp_shard.clone(),
                tmp_wal.clone(),
                tmp_vlog.clone(),
                tmp_vlog_index_wal.clone(),
                Arc::clone(&sfile),
                opt.clone(),
            )
            .unwrap(),
        );
        sh.open().unwrap();

        // Spin up two goroutines that write points with different field types in reverse
        // order concurrently.  After writing them, query them back.

        let sh1 = Arc::clone(&sh);
        let (tx, rx) = crossbeam_channel::bounded(2);
        let tx1 = tx.clone();
        spawn_blocking_global(move || {
            // Write 250 floats and then ints to the same field
            let mut points = vec![];
            for i in 0..500 {
                if i < 250 {
                    points.push(models::points::must_new_point(
                        "cpu".to_string(),
                        models::Tags::from(HashMap::from([(
                            "host".as_bytes().to_vec(),
                            "server".as_bytes().to_vec(),
                        )])),
                        Fields(HashMap::from([("value".to_string(), RawVal::F64(1.0))])),
                        time::Time::from_timestamp(i, 0),
                    ));
                } else {
                    points.push(models::points::must_new_point(
                        "cpu".to_string(),
                        models::Tags::from(HashMap::from([(
                            "host".as_bytes().to_vec(),
                            "server".as_bytes().to_vec(),
                        )])),
                        Fields(HashMap::from([("value".to_string(), RawVal::I64(1))])),
                        time::Time::from_timestamp(i, 0),
                    ));
                }
            }

            for i in 0..500 {
                if let Err(e) = sh1.delete_measurement("cpu".as_bytes()) {
                    tx1.send(Err(e)).expect("tx1 send error");
                    drop(tx1);
                    return;
                }
                let _ = sh1.write_points(&mut points);

                let opt = Arc::new(IteratorOptions {
                    vlog_enabled: false,
                    // TODO: expr should be None
                    expr: Some(Expr::VarRef(VarRef {
                        name: "value".into(),
                        data_type: Some(VarRefDataType::Float),
                    })),

                    aux: vec![VarRef {
                        name: "value".into(),
                        data_type: Some(VarRefDataType::Float),
                    }],

                    interval: Some(TimeDimension {
                        interval: Expr::Literal(Literal::Duration(0)),
                        offset: None,
                    }),

                    dimensions: vec![], // TODO: None
                    group_by: std::collections::HashSet::new(),
                    condition: None,
                    // condition: Some(Box::new(BinaryExpr {
                    //     op: Token::EQ,
                    //     lhs: Some(Box::new(VarRef {
                    //         val: "host".to_string(),
                    //         typ: ql::ats::TAG,
                    //     })),
                    //     rhs: Some(Box::new(StringLiteral {
                    //         val: "server".to_string(),
                    //     })),
                    // })),
                    start_time: ql::QL_MIN_TIME,
                    end_time: ql::QL_MAX_TIME, // include end_time
                    ascending: true,
                    // Always request an ordered output for the top level iterators.
                    // The emitter will always emit points as ordered.
                    ordered: true,
                    interrupt: Some(CancellationToken::new()),
                    // limit: 10,
                    ..Default::default()
                });

                let measurement = Measurement::new("cpu");

                let mut iter = match sh1.create_iterator(&measurement, Arc::clone(&opt)) {
                    Ok(iter) => iter,
                    Err(e) => {
                        tx1.send(Err(e)).expect("tx1 send error");
                        drop(tx1);
                        return;
                    }
                }
                .unwrap();

                match iter.data_type() {
                    VarRefDataType::Integer => {
                        let iter = iter.as_any_mut();
                        let mut iiter = {
                            if let Some(iiter) =
                                iter.downcast_mut::<query_iterator::IntegerMergeIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else if let Some(iiter) =
                                iter.downcast_mut::<query_iterator::IntegerInterruptIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else if let Some(iiter) =
                                iter.downcast_mut::<query_iterator::IntegerLimitIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else if let Some(iiter) =
                                iter.downcast_mut::<query_iterator::IntegerSortedMergeIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else if let Some(iiter) = iter.downcast_mut::<iterator::IntegerIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else {
                                panic!("invalid iterator");
                            }
                        };

                        let mut _count = 0;
                        while let Some(_p) = iiter.next() {
                            _count += 1;
                        }
                        iiter.close();
                    }
                    VarRefDataType::Float => {
                        let iter = iter.as_any_mut();
                        let mut fiter = {
                            if let Some(fiter) =
                                iter.downcast_mut::<query_iterator::FloatMergeIter>()
                            {
                                fiter as &mut dyn FloatIterator
                            } else if let Some(fiter) =
                                iter.downcast_mut::<query_iterator::FloatInterruptIter>()
                            {
                                fiter as &mut dyn FloatIterator
                            } else if let Some(fiter) =
                                iter.downcast_mut::<query_iterator::FloatLimitIter>()
                            {
                                fiter as &mut dyn FloatIterator
                            } else if let Some(fiter) =
                                iter.downcast_mut::<query_iterator::FloatSortedMergeIter>()
                            {
                                fiter as &mut dyn FloatIterator
                            } else if let Some(fiter) = iter.downcast_mut::<iterator::FloatIter>() {
                                fiter as &mut dyn FloatIterator
                            } else {
                                panic!("invalid iterator");
                            }
                        };

                        let mut _count = 0;
                        while let Some(_p) = fiter.next() {
                            _count += 1;
                        }
                        fiter.close();
                    }
                    _ => {}
                } // match iter.data_type
            } // for
            tx1.send(Ok(())).expect("tx1 send error");
            drop(tx1);
        });

        let sh2 = Arc::clone(&sh);
        let tx2 = tx.clone();
        spawn_blocking_global(move || {
            // Write 250 floats and then ints to the same field
            let mut points = vec![];
            for i in 0..500 {
                if i < 250 {
                    let pt = models::points::must_new_point(
                        "cpu".to_string(),
                        models::Tags::from(HashMap::from([(
                            "host".as_bytes().to_vec(),
                            "server".as_bytes().to_vec(),
                        )])),
                        Fields(HashMap::from([("value".to_string(), RawVal::F64(1.0))])),
                        time::Time::from_timestamp(i, 0),
                    );
                    points.push(pt);
                } else {
                    points.push(models::points::must_new_point(
                        "cpu".to_string(),
                        models::Tags::from(HashMap::from([(
                            "host".as_bytes().to_vec(),
                            "server".as_bytes().to_vec(),
                        )])),
                        Fields(HashMap::from([("value".to_string(), RawVal::I64(1))])),
                        time::Time::from_timestamp(i, 0),
                    ));
                }
            }

            for j in 0..500 {
                if let Err(e) = sh2.delete_measurement("cpu".as_bytes()) {
                    tx2.send(Err(e)).expect("tx1 send error");
                    drop(tx2);
                    return;
                }
                let _ = sh2.write_points(&mut points);

                let opt = Arc::new(IteratorOptions {
                    vlog_enabled: false,
                    // TODO: expr should be None
                    expr: Some(Expr::VarRef(VarRef {
                        name: "value".into(),
                        data_type: Some(VarRefDataType::Float),
                    })),

                    aux: vec![VarRef {
                        name: "value".into(),
                        data_type: Some(VarRefDataType::Float),
                    }],

                    interval: Some(TimeDimension {
                        interval: Expr::Literal(Literal::Duration(0)),
                        offset: None,
                    }),
                    dimensions: vec![], // TODO: None
                    group_by: std::collections::HashSet::new(),
                    condition: None,
                    // condition: Some(Box::new(BinaryExpr {
                    //     op: Token::EQ,
                    //     lhs: Some(Box::new(VarRef {
                    //         val: "host".to_string(),
                    //         typ: ql::ats::TAG,
                    //     })),
                    //     rhs: Some(Box::new(StringLiteral {
                    //         val: "server".to_string(),
                    //     })),
                    // })),
                    start_time: ql::QL_MIN_TIME,
                    end_time: ql::QL_MAX_TIME, // include end_time
                    ascending: true,
                    // Always request an ordered output for the top level iterators.
                    // The emitter will always emit points as ordered.
                    ordered: true,
                    interrupt: Some(CancellationToken::new()),
                    // limit: 10,
                    ..Default::default()
                });

                let measurement = Measurement::new("cpu");
                let mut iter = match sh2.create_iterator(&measurement, Arc::clone(&opt)) {
                    Ok(iter) => iter,
                    Err(e) => {
                        tx2.send(Err(e)).expect("tx1 send error");
                        drop(tx2);
                        return;
                    }
                }
                .unwrap();

                match iter.data_type() {
                    VarRefDataType::Integer => {
                        let iter = iter.as_any_mut();
                        let mut iiter = {
                            if let Some(iiter) =
                                iter.downcast_mut::<query_iterator::IntegerMergeIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else if let Some(iiter) =
                                iter.downcast_mut::<query_iterator::IntegerInterruptIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else if let Some(iiter) =
                                iter.downcast_mut::<query_iterator::IntegerLimitIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else if let Some(iiter) =
                                iter.downcast_mut::<query_iterator::IntegerSortedMergeIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else if let Some(iiter) = iter.downcast_mut::<iterator::IntegerIter>()
                            {
                                iiter as &mut dyn IntegerIterator
                            } else {
                                panic!("invalid iterator");
                            }
                        };
                        let mut _count = 0;
                        while let Some(_p) = iiter.next() {
                            _count += 1;
                        }
                        iiter.close();
                    }
                    VarRefDataType::Float => {
                        let iter = iter.as_any_mut();
                        let mut fiter = {
                            if let Some(fiter) =
                                iter.downcast_mut::<query_iterator::FloatMergeIter>()
                            {
                                fiter as &mut dyn FloatIterator
                            } else if let Some(fiter) =
                                iter.downcast_mut::<query_iterator::FloatInterruptIter>()
                            {
                                fiter as &mut dyn FloatIterator
                            } else if let Some(fiter) =
                                iter.downcast_mut::<query_iterator::FloatLimitIter>()
                            {
                                fiter as &mut dyn FloatIterator
                            } else if let Some(fiter) =
                                iter.downcast_mut::<query_iterator::FloatSortedMergeIter>()
                            {
                                fiter as &mut dyn FloatIterator
                            } else if let Some(fiter) = iter.downcast_mut::<iterator::FloatIter>() {
                                fiter as &mut dyn FloatIterator
                            } else {
                                panic!("invalid iterator");
                            }
                        };
                        let mut _count = 0;
                        while let Some(_p) = fiter.next() {
                            _count += 1;
                        }
                        fiter.close();
                    }
                    _ => {}
                } // match iter.data_type
            } // for
            tx2.send(Ok(())).expect("tx1 send error");
            drop(tx2);
        });

        for i in 0..2 {
            match rx.recv() {
                Ok(Err(e)) => {
                    panic!("shard error: {:?}", e);
                }
                Err(e) => {
                    panic!("recv error: {:?}", e)
                }
                _ => {}
            }
        }

        sh.close().unwrap();
    }

    /*
    1. ReefsDB, `engine.write_points`, enable vlog, use vlog_wal, 10G,2G,4000
    path: /tmp/tsm1-testDa8lsj
    size: 2.3G
    ### generate 320000000 points elapsed: 188.437981655s
    ### 32 tasks, each task write 10000000 points,  total elapsed 24.385845455s (12,800,000 points/s)
    ### query start_time: 1000000000, end_time: 20000001000000000, estimated total_count: 625001
    ### create iter elapsed: 11.108661ms
    ### query 625001 points(totoal 320000000 points), elapsed 428.63519ms

    2. ReefsDB, `shard.write_points`, enable vlog, use vlog_wal, 10G,2G,4000
    path: /tmp/shard-testFqDLrC/
    ### generate 320000000 points elapsed: 188.286746241s
    ### 32 tasks, each task write 10000000 points,  total elapsed 241.826136206s (1,323,264 points/s)

     */
    #[test]
    #[ignore]
    fn test_shard_create_iter_with_large_write() {
        let tmp_dir = must_temp_shard_dir().into_path();

        let db = "db0";
        let retention_policy = "autogen";
        let shard_id = "1";

        // auto create
        let tmp_shard = tmp_dir
            .as_path()
            .join("data")
            .join(db)
            .join(retention_policy)
            .join(shard_id);
        // auto create
        let tmp_series = tmp_dir.as_path().join("data").join(db).join("_series");
        // auto create
        let tmp_wal = tmp_dir
            .as_path()
            .join("wal")
            .join(db)
            .join(retention_policy)
            .join(shard_id);
        // auto create
        let tmp_vlog = tmp_shard.as_path().join("vlog");
        // auto create
        let tmp_vlog_index_wal = tmp_shard.as_path().join("vlog_index_wal");

        let mut sfile = series_file::SeriesFile::new(tmp_series);
        sfile.open().unwrap();
        let sfile = Arc::new(sfile);
        let sf = Arc::clone(&sfile);
        defer! {
            sf.close();
        }

        let mut opt = EngineOptions::default();
        opt.config.wal_dir = tmp_wal.to_str().unwrap().to_string();
        let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
        opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

        let mut sh = Arc::new(
            Shard::new(
                1,
                tmp_shard.clone(),
                tmp_wal.clone(),
                tmp_vlog.clone(),
                tmp_vlog_index_wal.clone(),
                Arc::clone(&sfile),
                opt.clone(),
            )
            .unwrap(),
        );
        sh.open().unwrap();

        // let sz = 200000 * 50;
        // let num_cpus = num_cpus::get();
        // let tag_count = num_cpus;

        let sz = 200000 * 10;
        let num_cpus = 16;
        let tag_count = num_cpus;

        // ////////////////////////////////////////////////////////
        // ////////////////////////////////////////////////////
        // /////////// generate and write points //////////////

        let mut points = generate_data_with_tag_count(sz, num_cpus, tag_count);

        let mut points_to_write = VecDeque::new();
        for i in 0..num_cpus {
            points_to_write.push_back(points.drain(..sz).collect::<Vec<Point>>());
        }

        let wg = WaitGroup::new();
        for i in 0..num_cpus {
            let wg = wg.clone();
            wg.add(1);
            let sh = Arc::clone(&sh);
            let mut data = points_to_write.pop_front().unwrap();
            spawn_blocking_global(move || {
                let (mut start, end) = (0, sz);
                while start + 40000 < end {
                    sh.write_points(&mut data.as_mut_slice()[start..start + 40000])
                        .unwrap();
                    start += 40000;
                }
                if start < sz {
                    sh.write_points(&mut data.as_mut_slice()[start..end])
                        .unwrap();
                }
                wg.done();
            });
        }
        wg.wait();

        // std::thread::sleep(std::time::Duration::from_secs(60)); // wait for all compactions
        // let cache_size = e.engine.cache().size();
        // if cache_size > 0 {
        //     let now = std::time::Instant::now();
        //     super::Engine::write_snapshot(true, Arc::clone(&e.engine.inner)).unwrap();
        // }

        // ////////////////////////////////////////////////////
        // //////////// create iter ///////////////////////////

        // // let start_time = rand::thread_rng().gen_range(1..=sz as i64) * 1_000_000_000; // ns
        // // let end_time = start_time + 2 * (sz as i64) * 1_000_000_000;

        // let start_time = 1 * 1_000_000_000;
        // let end_time = start_time + (2 * sz * 1_000_000_000) as i64; // 10000000000000000

        // let opt = Arc::new(IteratorOptions {
        //     vlog_enabled: true,
        //     expr: Some(Box::new(ql::VarRef {
        //         // TODO: expr should be None
        //         val: "value".to_string(),
        //         typ: ql::FLOAT,
        //     })),
        //     // aux: vec![ql::VarRef {
        //     //     val: "value",
        //     //     typ: ql::FLOAT,
        //     // }],
        //     interval: query_iterator::Interval {
        //         duration: literal::Duration::new(0),
        //         offset: literal::Duration::new(0),
        //     },
        //     dimensions: vec![], // TODO: None
        //     group_by: std::collections::HashSet::new(),
        //     // condition: Some(Box::new(BinaryExpr {
        //     //     op: Token::OR,
        //     //     lhs: Some(Box::new(BinaryExpr {
        //     //         op: Token::EQ,
        //     //         lhs: Some(Box::new(VarRef {
        //     //             val: "host",
        //     //             typ: ql::ats::TAG,
        //     //         })),
        //     //         rhs: Some(Box::new(StringLiteral {
        //     //             val: "00000001".to_string(),
        //     //         })),
        //     //     })),
        //     //     rhs: Some(Box::new(BinaryExpr {
        //     //         op: Token::EQ,
        //     //         lhs: Some(Box::new(VarRef {
        //     //             val: "host",
        //     //             typ: ql::ats::TAG,
        //     //         })),
        //     //         rhs: Some(Box::new(StringLiteral {
        //     //             val: "00000002".to_string(),
        //     //         })),
        //     //     })),
        //     // })),
        //     condition: Some(Box::new(BinaryExpr {
        //         op: Token::EQ,
        //         lhs: Some(Box::new(VarRef {
        //             val: "host".to_string(),
        //             typ: ql::ats::TAG,
        //         })),
        //         rhs: Some(Box::new(StringLiteral {
        //             val: "00000001".to_string(),
        //         })),
        //     })),
        //     start_time,
        //     end_time, // include end_time
        //     ascending: true,
        //     // Always request an ordered output for the top level iterators.
        //     // The emitter will always emit points as ordered.
        //     ordered: true,
        //     interrupt: Some(CancellationToken::new()),
        //     // limit: 10,
        //     ..Default::default()
        // });

        // let total_count = (end_time - start_time) / 1_000_000_000 / (tag_count as i64) + 1;

        // let now = std::time::Instant::now();
        // let iter = e
        //     .engine
        //     .create_iterator("cpu", Arc::clone(&opt))
        //     .unwrap()
        //     .unwrap();

        // let now = std::time::Instant::now();

        // let query_count = drain_expr_iter(Arc::clone(&opt), iter, total_count, true);
        // // let query_count = drain_aux_iter(Arc::clone(&opt), iter, total_count, true);

        sh.close().unwrap();
    }

    #[test]
    fn test_measurement_field_set_concurrent_save() {
        let dir = must_temp_shard_dir();
        let iterations = 200;
        let mt = vec!["cpu", "dpu", "epu", "fpu"];
        let mut ft = vec![vec![]; mt.len()];
        for (i, m) in mt.iter().enumerate() {
            ft[i] = vec![String::new(); iterations];
            for j in 0..iterations {
                ft[i][j] = format!("{}_{}_{}", m, "value", i);
            }
        }

        let path = dir.path().join("fields.idx");
        let mfs = Arc::new(MeasurementFieldSet::new(&path).unwrap());

        let wg = WaitGroup::new();
        wg.add(ft.len());
        for (i, fs) in ft.iter().enumerate() {
            let wg = wg.clone();
            let mfs = Arc::clone(&mfs);
            let measurement = mt[i].to_string();
            let field_names = fs.clone();
            spawn_blocking_global(move || {
                let fields = mfs.create_fields_if_not_exists(measurement.as_bytes());
                for field_name in field_names {
                    fields
                        .create_field_if_not_exists(field_name.as_bytes(), ql::FLOAT)
                        .unwrap();
                    mfs.save().unwrap();
                }
                wg.done();
            });
        }
        wg.wait();

        let mfs2 = MeasurementFieldSet::new(&path).unwrap();
        for (i, fs) in ft.iter().enumerate() {
            let mf = mfs.fields(mt[i].as_bytes()).unwrap();
            let mf2 = mfs2.fields(mt[i].as_bytes()).unwrap();
            for f in fs {
                assert!(
                    mf2.field(f).is_some(),
                    "Created field not found on reloaded MeasurementFieldSet: {}",
                    f
                );
                assert!(
                    mf.field(f).is_some(),
                    "Created field not found on original MeasurementFieldSet: {}",
                    f
                );
            }
        }
    }

    // //////////////////////////////////////////

    #[cfg(test)]
    #[ctor::ctor]
    fn init_runtime() {
        let runtime_opt = common_util::runtime::global::RuntimeOptions::default();
        common_util::runtime::global::init_global_runtimes(&runtime_opt);
    }

    pub fn must_temp_shard_dir() -> TempDir {
        tempfile::TempDir::with_prefix("shard-test")
            .expect("unable to create shard temporary working directory")
    }
}
