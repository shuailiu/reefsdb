// Statistics gathered by the store.
pub const STAT_DATABASE_SERIES: &str = "num_series"; // number of series in a database
pub const STAT_DATABASE_MEASUREMENTS: &str = "num_measurements"; // number of measurements in a database

// SERIES_FILE_DIRECTORY is the name of the directory containing series files for
// a database.
pub const SERIES_FILE_DIRECTORY: &str = "_series";

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use common_util::hll::HLL;
use parking_lot::RwLock;
use ql::{ats::DataType, ir::ConditionalExpression};
use snafu::{ResultExt, Snafu};

use crate::shard::{Shard, Shards};

/// Error type for the store / catalog layer.
#[derive(Debug, Snafu)]
pub enum Error {
    /// An error from an underlying shard.
    #[snafu(display("shard error: {}", source))]
    Shard { source: crate::shard::Error },

    /// An error merging HLL cardinality sketches.
    #[snafu(display("hll error: {}", source))]
    Hll { source: common_util::hll::Error },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Store is the top-level metadata catalog. It groups opened shards by database
/// and aggregates metadata across them.
///
/// This is the natural anchor for a DataFusion `CatalogProvider`: a database
/// maps to a `SchemaProvider`, a measurement to a `TableProvider`, and a
/// measurement's Arrow schema is produced by [`Store::arrow_schema`]. All the
/// returned types are either plain owned data or Arrow types so the query
/// engine can consume them directly.
#[derive(Default)]
pub struct Store {
    // database name -> shards belonging to that database.
    databases: RwLock<HashMap<String, Shards>>,
}

impl Store {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an (already-opened) shard under its database.
    pub fn add_shard(&self, shard: Arc<Shard>) {
        let db = shard.database().to_string();
        let mut dbs = self.databases.write();
        dbs.entry(db).or_default().0.push(shard);
    }

    /// Returns the sorted set of known database names (DataFusion schema list).
    pub fn databases(&self) -> Vec<String> {
        let dbs = self.databases.read();
        let mut names: Vec<String> = dbs.keys().cloned().collect();
        names.sort();
        names
    }

    /// Returns a snapshot of the shards for a database (empty if unknown).
    pub fn shards(&self, database: &str) -> Shards {
        let dbs = self.databases.read();
        dbs.get(database).cloned().unwrap_or_default()
    }

    /// SHOW MEASUREMENTS ON <database> [WHERE <expr>] — the table list, with
    /// optional predicate pushdown.
    pub fn measurement_names(
        &self,
        database: &str,
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let shards = self.shards(database);
        if expr.is_none() {
            shards.measurement_names().context(ShardSnafu)
        } else {
            shards
                .measurement_names_by_predicate(expr)
                .context(ShardSnafu)
        }
    }

    /// SHOW TAG KEYS ON <database> FROM <measurement>.
    pub fn tag_keys(&self, database: &str, name: &[u8]) -> Result<Vec<String>> {
        self.shards(database).tag_keys(name).context(ShardSnafu)
    }

    /// SHOW TAG VALUES ON <database> FROM <measurement> WITH KEY IN (<keys>).
    pub fn tag_values(
        &self,
        database: &str,
        name: &[u8],
        keys: &[&str],
    ) -> Result<Vec<(String, Vec<String>)>> {
        self.shards(database)
            .tag_values(name, keys)
            .context(ShardSnafu)
    }

    /// SHOW SERIES ON <database> FROM <measurement> [WHERE <expr>].
    pub fn series_keys(
        &self,
        database: &str,
        name: &[u8],
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let shards = self.shards(database);
        if expr.is_none() {
            shards.measurement_series_keys(name).context(ShardSnafu)
        } else {
            shards.series_keys_by_expr(name, expr).context(ShardSnafu)
        }
    }

    /// Field/dimension sets for the given measurements (schema building blocks).
    pub fn field_dimensions(
        &self,
        database: &str,
        measurements: &[&[u8]],
    ) -> Result<(HashMap<String, DataType>, HashSet<String>)> {
        self.shards(database)
            .field_dimensions(measurements)
            .context(ShardSnafu)
    }

    /// Arrow schema for a measurement (DataFusion `TableProvider::schema`).
    pub fn arrow_schema(
        &self,
        database: &str,
        measurement: &[u8],
    ) -> Result<arrow::datatypes::SchemaRef> {
        self.shards(database)
            .arrow_schema(measurement)
            .context(ShardSnafu)
    }

    /// SHOW SERIES CARDINALITY ON <database> — estimated unique series count
    /// merged across all shards via HLL sketches (present minus tombstoned).
    pub fn series_cardinality(&self, database: &str) -> Result<u64> {
        self.merged_cardinality(database, true)
    }

    /// SHOW MEASUREMENT CARDINALITY ON <database>.
    pub fn measurement_cardinality(&self, database: &str) -> Result<u64> {
        self.merged_cardinality(database, false)
    }

    fn merged_cardinality(&self, database: &str, series: bool) -> Result<u64> {
        let shards = self.shards(database);
        let (mut sketch, mut tsketch) = (HLL::default(), HLL::default());
        for shard in shards.iter() {
            let (s, t) = if series {
                shard.series_sketches().context(ShardSnafu)?
            } else {
                shard.measurements_sketches().context(ShardSnafu)?
            };
            sketch.merge(Some(&s)).context(HllSnafu)?;
            tsketch.merge(Some(&t)).context(HllSnafu)?;
        }
        let n = sketch.count() as i64 - tsketch.count() as i64;
        Ok(n.max(0) as u64)
    }
}
