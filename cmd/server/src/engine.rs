use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};

use config::Config;
use models::points::{self, Point};
use tsdb::{
    db::SERIES_FILE_DIRECTORY,
    engine::{
        EngineOptions, VLogOptions,
        tsm1::{
            engine::{self, Engine},
            iterator, query_iterator,
            query_iterator::QueryIterator,
            query_point,
        },
    },
    index,
    series_file::SeriesFile,
    series_set,
    shard::Shard,
};
pub fn init_shard(index: &str, config: Config) -> Arc<Shard> {
    let root = if config.storage.engine_path.is_empty() {
        tempfile::TempDir::with_prefix("tsm1-test")
            .expect("unable to create tsm temporary working directory")
            .into_path()
    } else {
        PathBuf::from(&config.storage.engine_path)
    };

    let db = "db0";
    let db_path = root.join("data").join(db);

    std::fs::create_dir_all(&db_path).unwrap();
    let permissions = std::fs::Permissions::from_mode(0o777);
    std::fs::set_permissions(&db_path, permissions).unwrap();

    // Setup series file.
    let mut sfile = SeriesFile::new(db_path.join(SERIES_FILE_DIRECTORY));
    sfile.open().unwrap();
    let sfile = Arc::new(sfile);

    let index_path = root.join(index);
    let wal_path = root.join("wal");
    let vlog_path = root.join("vlog");
    let index_wal_path = root.join("vlog_index_wal");

    // Create engine optinos.
    let mut opt = EngineOptions::new(config.storage, config.vlog);
    // opt.compaction_limiter = None; // close level compaction.
    // opt.compaction_throughput_limiter = None; // close write snapshot rate limit
    opt.index_version = index.to_string();
    // opt.wal_enabled = false;
    // opt.vlog_enabled = false; // close vlog engine

    // Initialise series id sets. Need to do this as it's normally done at the store level.
    let series_ids = Arc::new(series_set::SeriesIDSet::new(&[]));
    opt.series_id_sets = Some(Box::new(TestSeriesIDSets(vec![Arc::clone(&series_ids)])));

    Arc::new(
        Shard::new(1, db_path, wal_path, vlog_path, index_wal_path, sfile, opt)
            .expect("create new shard failed"),
    )
}

#[derive(Clone)]
struct TestSeriesIDSets(Vec<Arc<series_set::SeriesIDSet>>);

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
impl engine::SeriesIDSets for TestSeriesIDSets {
    fn for_each(
        &self,
        ids: &series_set::SeriesIDSet,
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
