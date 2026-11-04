#[cfg(feature = "slow-trace")]
use std::collections::BTreeSet;
use std::{cmp::Reverse, collections::BTreeMap, sync::Arc};

use crate::common::to_str;
use crate::models::points::{
    BoolValue, FloatValue, IntegerValue, StringValue, UnsignedValue, Value,
};
use crate::runtime::execution::{ExecutorRef, RuntimeExecutorExt, legacy_global_executor};
use bytes::Buf;
use parking_lot::RwLock;
use snafu::ensure;

use super::reader::{self, Result, TimeRange, VLogReader};
#[cfg(feature = "slow-trace")]
use crate::query::storage_ir::StorageScanProfile;
use crate::{
    common::slow_trace,
    storage::tsm1::{
        data_encoding::encoding_values::{
            BoolValues, FloatValues, IntegerValues, StringValues, UnsignedValues,
        },
        vlog::{VLogIndex, vlog_index_ring::VLogIndexes, writer::INDEX_ENTRY_SIZE},
    },
};

// FIXME: may be too small or too big
const DEFAULT_READ_INDEXS_PER_THREAD: usize = 100;

/// VLogKeyCursor allows iteration through keys in a set of files within a VLog FileStore.
pub struct VLogKeyCursor {
    key: Vec<u8>,

    // // seeks is all the file locations that we need to return during iteration.
    seeks: Vec<VLogLocation>, // sorted by min_time first, then by file id

    // pos is the index within seeks.
    pub pos: usize,

    // // current is the set of blocks possibly containing the next set of points.
    // // Normally this is just one entry, but there may be multiple if points have
    // // been overwritten.
    current: BTreeMap<Arc<VLogReader>, Vec<VLogIndex>>,

    ascending: bool,
    executor: ExecutorRef,
    #[cfg(feature = "slow-trace")]
    profile: Option<Arc<StorageScanProfile>>,
}

impl VLogKeyCursor {
    /// Returns a new instance of KeyCursor.
    /// This function assumes the read-lock has been taken.
    pub fn new(
        files: &[Arc<VLogReader>],
        mut indexes: VLogIndexes, // sort by gen then by min time.
        key: &[u8],
        t: i64,
        ascending: bool,
    ) -> Self {
        Self::new_with_executor(files, indexes, key, t, ascending, legacy_global_executor())
    }

    pub fn new_with_executor(
        files: &[Arc<VLogReader>],
        mut indexes: VLogIndexes,
        key: &[u8],
        t: i64,
        ascending: bool,
        executor: ExecutorRef,
    ) -> Self {
        // FIXME:
        // FIXME:
        // FIXME:
        // FIXME:
        // FIXME:
        /*
        为了发挥SSD性能，这里应该这样操作：
        1、vlog_locations 根据vlog_indexes进行分组和排序：
            a、每一组Vec<Locations>，都能通过多个tharead一次从多个files中读取数据，并且读取完的数据可以
               “很容易”进行merge、sort
            b、分组里，按照cpu_cores作为数量？比如，换一个分组里存在cpu_cores个VLogReader，可以cpu_cores个thread
              从这些VLogReader里读取数据
        2、分组细节：
            a、遍历这些VLogIndex，找到有overlap time range的VLogIndex
            b、重新整理 所有的VLogIndex，以及overlap vlog index，创建新的 Vec<VLogIndex>，这里的都没有overlap了
            c、对new_vlog_indexes进行分组，比如，根据(gen, seq)，对前面x个vlogindex分组：
                partitined_vlog_index:
                    vec![
                        time_range_1:
                        vec![
                            vec![index, index, index,...],  // 同一个 (gen, seq)
                            vec![index, index, index,...],  // 同一个 (gen, seq)
                            ...
                        ]
                        time_range_2:
                        vec![
                            vec![index, index, index,...],  // 同一个 (gen, seq)
                            vec![index, index, index,...],  // 同一个 (gen, seq)
                            ...
                        ]
                        ...
                    ]
                ]

        3、对于partitined_vlog_index，每次对其中的一个 time_range_1 一次全部取出数据，使用y个thread并行从files中取数



         */

        let mut c = Self {
            key: key.to_vec(),
            seeks: vec![],
            pos: 0,
            current: BTreeMap::new(),
            ascending,
            executor,
            #[cfg(feature = "slow-trace")]
            profile: None,
        };

        if ascending {
            indexes.sort_unstable_by(|a, b| {
                if a.overlaps_time_range(b.min, b.max) {
                    match a.generation.cmp(&b.generation) {
                        std::cmp::Ordering::Equal => a.seq.cmp(&b.seq),
                        other => other,
                    }
                } else {
                    a.min.cmp(&b.min)
                }
            });
        } else {
            indexes.sort_unstable_by(|a, b| {
                if a.overlaps_time_range(b.min, b.max) {
                    match a.generation.cmp(&b.generation) {
                        std::cmp::Ordering::Equal => a.seq.cmp(&b.seq),
                        other => other,
                    }
                } else {
                    a.max.cmp(&b.max)
                }
            });
        }

        c.seeks = vlog_locations(files, indexes, key);

        // Determine the distinct set of TSM files in use and mark then as in-use
        for f in c.seeks.iter() {
            f.r.ref_reader();
        }

        c.seek();

        c
    }

    #[cfg(feature = "slow-trace")]
    pub(crate) fn attach_profile(&mut self, profile: Arc<StorageScanProfile>) {
        let files = self
            .seeks
            .iter()
            .map(|location| (location.r.generation, location.r.seq))
            .collect::<BTreeSet<_>>()
            .len() as u64;
        profile.record_vlog_cursor(files, self.seeks.len() as u64);
        self.profile = Some(profile);
    }

    #[cfg(feature = "slow-trace")]
    fn record_read_profile(&self, values_decoded: usize, started: std::time::Instant) {
        let Some(profile) = &self.profile else {
            return;
        };
        let blocks_decoded = self
            .current
            .values()
            .map(|indexes| indexes.len() as u64)
            .sum();
        let block_bytes = self
            .current
            .values()
            .flat_map(|indexes| indexes.iter())
            .filter_map(|index| u64::try_from(index.size).ok())
            .sum();
        profile.record_vlog_read(
            blocks_decoded,
            values_decoded as u64,
            block_bytes,
            self.current.len() as u64,
            started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64,
        );
    }

    #[cfg(feature = "slow-trace")]
    fn record_sort_profile(&self, started: std::time::Instant) {
        if let Some(profile) = &self.profile {
            profile
                .record_vlog_sort(started.elapsed().as_micros().min(u128::from(u64::MAX)) as u64);
        }
    }

    /// Removes all references on the cursor.
    pub fn close(&mut self) {
        // Remove all of our in-use references since we're done
        for f in self.seeks.iter() {
            f.r.unref_reader();
        }

        // self.buf = vec![];
        self.seeks = vec![];
        self.current = BTreeMap::new();
    }

    pub fn seek(&mut self) {
        if self.seeks.is_empty() {
            return;
        }

        self.current.clear();
        if self.pos == self.seeks.len() {
            return;
        }
        // if self.seeks.len() == 1 {
        //     let index = self.seeks.first().unwrap();
        //     self.current.insert(Arc::clone(&index.r), vec![index.vlog_index.clone()]);
        //     return;
        // }

        // 按照file id分组，每组里的index按照file_1,file_2,...放到一起，且一组里最多有cpu_cores*10个index
        // 即，一个file里最大有10个index。
        let mut n = num_cpus::get();
        if self.seeks.len() - self.pos < n {
            n = self.seeks.len() - self.pos;
        }
        let mut total = n * DEFAULT_READ_INDEXS_PER_THREAD;
        if self.seeks.len() - self.pos < total {
            total = self.seeks.len() - self.pos;
        }

        let mut i = 0;
        while i < total && self.current.keys().len() <= n {
            // let (gen, seq) = (self.seeks[i].r.gen, self.seeks[i].r.seq);
            let r = Arc::clone(&self.seeks[self.pos + i].r);
            self.current
                .entry(r)
                .or_default()
                .push(self.seeks[self.pos + i].vlog_index.clone());

            i += 1;
        }

        // Extend the batch to include any trailing blocks that overlap the last
        // selected block. The reader and index must come from the same location.
        while i < total
            && i > 0
            && self.seeks[self.pos + i - 1].vlog_index.overlaps_time_range(
                self.seeks[self.pos + i].vlog_index.min,
                self.seeks[self.pos + i].vlog_index.max,
            )
        {
            let r = Arc::clone(&self.seeks[self.pos + i].r);
            self.current
                .entry(r)
                .or_default()
                .push(self.seeks[self.pos + i].vlog_index.clone());
            i += 1;
        }

        // self.seeks.drain(..i);
        self.pos += i;
    }

    /// Moves the cursor to the next position.
    /// Data should be read by the ReadBlock functions.
    pub fn next(&mut self) {
        if self.current.is_empty() {
            return;
        }

        self.current.clear();
        self.seek();
    }

    /// Reads the next block as a set of integer values.
    pub fn read_integer_block(&mut self) -> Result<Vec<IntegerValue>> {
        let read_start = slow_trace::now();
        // No matching blocks to decode
        if self.current.is_empty() {
            return Ok(vec![]);
        }

        let mut notifications = vec![];
        for (r, indexes) in self.current.iter() {
            let r = Arc::clone(r);
            let indexes = indexes.clone();
            let key = self.key.clone();
            notifications.push(
                self.executor
                    .spawn_blocking(move || {
                        r.read_integer_multi_block_and_exclude_tombstones(&r, &key, &indexes)
                    })
                    .map_err(|source| reader::Error::Execution { source })?,
            );
        }

        let mut values = futures::executor::block_on(async {
            let mut values = vec![];
            for notify in notifications {
                match notify.await {
                    Ok(Ok(mut vals)) => {
                        values.append(&mut vals);
                    }
                    Ok(Err(e)) => {
                        return Err(e);
                    }
                    Err(e) => {
                        return Err(reader::Error::StringErr {
                            reason: format!("read_integer_block from vlog failed: {:?}", e),
                        });
                    }
                }
            }
            Ok(values)
        })?;
        #[cfg(feature = "slow-trace")]
        self.record_read_profile(values.len(), read_start);
        slow_trace::log_query_stage(
            "query_vlog_lookup",
            read_start,
            "component=vlog_read_blocks",
        );

        let sort_start = slow_trace::now();
        if self.ascending {
            values.sort_by_key(|v| v.unix_nano);
        } else {
            values.sort_by_key(|v| Reverse(v.unix_nano));
        }
        #[cfg(feature = "slow-trace")]
        self.record_sort_profile(sort_start);
        slow_trace::log_query_stage("query_merge_sort", sort_start, "component=vlog_sort");

        Ok(values)
    }

    /// Reads the next block as a set of unsigned values.
    pub fn read_unsigned_block(&mut self) -> Result<Vec<UnsignedValue>> {
        let read_start = slow_trace::now();
        // No matching blocks to decode
        if self.current.is_empty() {
            return Ok(vec![]);
        }

        let mut notifications = vec![];
        for (r, indexes) in self.current.iter() {
            let r = Arc::clone(r);
            let indexes = indexes.clone();
            let key = self.key.clone();
            notifications.push(
                self.executor
                    .spawn_blocking(move || {
                        r.read_unsigned_multi_block_and_exclude_tombstones(&r, &key, &indexes)
                    })
                    .map_err(|source| reader::Error::Execution { source })?,
            );
        }

        let mut values = futures::executor::block_on(async {
            let mut values = vec![];
            for notify in notifications {
                match notify.await {
                    Ok(Ok(mut vals)) => {
                        values.append(&mut vals);
                    }
                    Ok(Err(e)) => {
                        return Err(e);
                    }
                    Err(e) => {
                        return Err(reader::Error::StringErr {
                            reason: format!("read_unsigned_block from vlog failed: {:?}", e),
                        });
                    }
                }
            }
            Ok(values)
        })?;
        #[cfg(feature = "slow-trace")]
        self.record_read_profile(values.len(), read_start);
        slow_trace::log_query_stage(
            "query_vlog_lookup",
            read_start,
            "component=vlog_read_blocks",
        );

        let sort_start = slow_trace::now();
        if self.ascending {
            values.sort_by_key(|v| v.unix_nano);
        } else {
            values.sort_by_key(|v| Reverse(v.unix_nano));
        }
        #[cfg(feature = "slow-trace")]
        self.record_sort_profile(sort_start);
        slow_trace::log_query_stage("query_merge_sort", sort_start, "component=vlog_sort");

        Ok(values)
    }

    /// Reads the next block as a set of float values.
    pub fn read_float_block(&mut self) -> Result<Vec<FloatValue>> {
        let read_start = slow_trace::now();
        // No matching blocks to decode
        if self.current.is_empty() {
            return Ok(vec![]);
        }

        let mut notifications = vec![];
        for (r, indexes) in self.current.iter() {
            let r = Arc::clone(r);
            let indexes = indexes.clone();
            let key = self.key.clone();
            notifications.push(
                self.executor
                    .spawn_blocking(move || {
                        r.read_float_multi_block_and_exclude_tombstones(&r, &key, &indexes)
                    })
                    .map_err(|source| reader::Error::Execution { source })?,
            );
        }

        let mut values = futures::executor::block_on(async {
            let mut values = vec![];
            for notify in notifications {
                match notify.await {
                    Ok(Ok(mut vals)) => {
                        values.append(&mut vals);
                    }
                    Ok(Err(e)) => {
                        return Err(e);
                    }
                    Err(e) => {
                        return Err(reader::Error::StringErr {
                            reason: format!("read_float_block from vlog failed: {:?}", e),
                        });
                    }
                }
            }
            Ok(values)
        })?;
        #[cfg(feature = "slow-trace")]
        self.record_read_profile(values.len(), read_start);
        slow_trace::log_query_stage(
            "query_vlog_lookup",
            read_start,
            "component=vlog_read_blocks",
        );

        let sort_start = slow_trace::now();
        if self.ascending {
            values.sort_by_key(|v| v.unix_nano);
        } else {
            values.sort_by_key(|v| Reverse(v.unix_nano));
        }
        #[cfg(feature = "slow-trace")]
        self.record_sort_profile(sort_start);
        slow_trace::log_query_stage("query_merge_sort", sort_start, "component=vlog_sort");

        Ok(values)
    }

    /// Reads the next block as a set of bool values.
    pub fn read_bool_block(&mut self) -> Result<Vec<BoolValue>> {
        let read_start = slow_trace::now();
        // No matching blocks to decode
        if self.current.is_empty() {
            return Ok(vec![]);
        }

        let mut notifications = vec![];
        for (r, indexes) in self.current.iter() {
            let r = Arc::clone(r);
            let indexes = indexes.clone();
            let key = self.key.clone();
            notifications.push(
                self.executor
                    .spawn_blocking(move || {
                        r.read_bool_multi_block_and_exclude_tombstones(&r, &key, &indexes)
                    })
                    .map_err(|source| reader::Error::Execution { source })?,
            );
        }

        let mut values = futures::executor::block_on(async {
            let mut values = vec![];
            for notify in notifications {
                match notify.await {
                    Ok(Ok(mut vals)) => {
                        values.append(&mut vals);
                    }
                    Ok(Err(e)) => {
                        return Err(e);
                    }
                    Err(e) => {
                        return Err(reader::Error::StringErr {
                            reason: format!("read_bool_block from vlog failed: {:?}", e),
                        });
                    }
                }
            }
            Ok(values)
        })?;
        #[cfg(feature = "slow-trace")]
        self.record_read_profile(values.len(), read_start);
        slow_trace::log_query_stage(
            "query_vlog_lookup",
            read_start,
            "component=vlog_read_blocks",
        );

        let sort_start = slow_trace::now();
        if self.ascending {
            values.sort_by_key(|v| v.unix_nano);
        } else {
            values.sort_by_key(|v| Reverse(v.unix_nano));
        }
        #[cfg(feature = "slow-trace")]
        self.record_sort_profile(sort_start);
        slow_trace::log_query_stage("query_merge_sort", sort_start, "component=vlog_sort");

        Ok(values)
    }

    /// Reads the next block as a set of string values.
    pub fn read_string_block(&mut self) -> Result<Vec<StringValue>> {
        let read_start = slow_trace::now();
        // No matching blocks to decode
        if self.current.is_empty() {
            return Ok(vec![]);
        }

        let mut notifications = vec![];
        for (r, indexes) in self.current.iter() {
            let r = Arc::clone(r);
            let indexes = indexes.clone();
            let key = self.key.clone();
            notifications.push(
                self.executor
                    .spawn_blocking(move || {
                        r.read_string_multi_block_and_exclude_tombstones(&r, &key, &indexes)
                    })
                    .map_err(|source| reader::Error::Execution { source })?,
            );
        }

        let mut values = futures::executor::block_on(async {
            let mut values = vec![];
            for notify in notifications {
                match notify.await {
                    Ok(Ok(mut vals)) => {
                        values.append(&mut vals);
                    }
                    Ok(Err(e)) => {
                        return Err(e);
                    }
                    Err(e) => {
                        return Err(reader::Error::StringErr {
                            reason: format!("read_string_block from vlog failed: {:?}", e),
                        });
                    }
                }
            }
            Ok(values)
        })?;
        #[cfg(feature = "slow-trace")]
        self.record_read_profile(values.len(), read_start);
        slow_trace::log_query_stage(
            "query_vlog_lookup",
            read_start,
            "component=vlog_read_blocks",
        );

        let sort_start = slow_trace::now();
        if self.ascending {
            values.sort_by_key(|v| v.unix_nano);
        } else {
            values.sort_by_key(|v| Reverse(v.unix_nano));
        }
        #[cfg(feature = "slow-trace")]
        self.record_sort_profile(sort_start);
        slow_trace::log_query_stage("query_merge_sort", sort_start, "component=vlog_sort");

        Ok(values)
    }
}

#[derive(Clone)]
pub struct VLogLocation {
    pub r: Arc<VLogReader>,
    pub vlog_index: VLogIndex,
}

/// Returns the files and index blocks for a key and time.  ascending indicates
/// whether the key will be scan in ascending time order or descenging time order.
/// This function assumes the read-lock has been taken.
pub fn vlog_locations(
    files: &[Arc<VLogReader>],
    vlog_indexes: VLogIndexes,
    key: &[u8],
) -> Vec<VLogLocation> {
    let mut locations = vec![];
    for f in files {
        'outer: for idx in vlog_indexes.iter() {
            if (idx.generation, idx.seq) == (f.generation, f.seq) {
                // TODO: optimize me, iterator a vary large vlog_indexes mutli times.
                let tombstones = f.tombstone_range(key);

                // Skip any blocks only contain values that are tombstoned.
                for t in tombstones.iter() {
                    if t.min <= idx.min && t.max >= idx.max {
                        continue 'outer;
                    }
                }

                let location = VLogLocation {
                    r: Arc::clone(f),
                    vlog_index: idx.clone(),
                };

                locations.push(location);
            }
        }
    }
    locations
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, fs, path::Path, sync::Arc};

    use crate::models::points::{FLOAT, INTEGER};

    use super::*;
    use crate::storage::tsm1::{
        cursor::array_values::{FloatArray, IntegerArray},
        data_encoding::encoding_values::{encode_float_array_block, encode_integer_array_block},
        vlog::{
            compact::VLOG_FILE_EXTENSION, file_store::default_format_file_name,
            vlog_index_cache::Cache, writer::VLogWriter,
        },
    };

    fn encoded_float_block(timestamp: i64, value: f64) -> Vec<u8> {
        let mut values = FloatArray {
            timestamps: vec![timestamp],
            values: vec![value],
        };
        encode_float_array_block(&mut values, &[]).unwrap()
    }

    fn encoded_integer_block(timestamp: i64, value: i64) -> Vec<u8> {
        let mut values = IntegerArray {
            timestamps: vec![timestamp],
            values: vec![value],
        };
        encode_integer_array_block(&mut values, &[]).unwrap()
    }

    fn write_reader_with_shifted_integer_block(
        dir: &Path,
        generation: i64,
        pad_blocks: usize,
        pad_key: &[u8],
        target_key: &[u8],
    ) -> (Arc<VLogReader>, VLogIndex) {
        let seq = 1;
        let path = dir.join(format!(
            "{}.{}",
            default_format_file_name(generation, seq),
            VLOG_FILE_EXTENSION
        ));
        let fd = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)
            .unwrap();
        let mut writer = VLogWriter::new(fd, generation, seq, &path);
        let mut indexes_by_key = HashMap::<String, Vec<VLogIndex>>::new();

        for i in 0..pad_blocks {
            let timestamp = i as i64;
            let block = encoded_float_block(timestamp, timestamp as f64);
            let (offset, size) = writer
                .write_block(pad_key, timestamp, timestamp, &block)
                .unwrap();
            indexes_by_key
                .entry(String::from_utf8(pad_key.to_vec()).unwrap())
                .or_default()
                .push(VLogIndex {
                    count: 1,
                    typ: FLOAT,
                    min: timestamp,
                    max: timestamp,
                    generation,
                    seq,
                    offset,
                    size,
                });
        }

        let block = encoded_integer_block(10, 1000 + generation);
        let (offset, size) = writer.write_block(target_key, 10, 10, &block).unwrap();
        let target_index = VLogIndex {
            count: 1,
            typ: INTEGER,
            min: 10,
            max: 10,
            generation,
            seq,
            offset,
            size,
        };
        indexes_by_key
            .entry(String::from_utf8(target_key.to_vec()).unwrap())
            .or_default()
            .push(target_index.clone());

        writer.close().unwrap();

        let cache = Arc::new(Cache::new(0));
        cache.write_multi(indexes_by_key).unwrap();
        let reader = VLogReader::new(
            fs::OpenOptions::new().read(true).open(&path).unwrap(),
            &path,
            generation,
            seq,
            vec![(pad_key.to_vec(), FLOAT), (target_key.to_vec(), INTEGER)],
            cache,
        )
        .unwrap();

        (Arc::new(reader), target_index)
    }

    #[test]
    fn test_vlog_key_cursor_overlap_batch_keeps_reader_index_pairs() {
        let dir = tempfile::tempdir().unwrap();
        let pad_key = b"cpu,host=A#!~#pad";
        let target_key = b"cpu,host=A#!~#value";
        let reader_count = num_cpus::get() + 3;
        let mut readers = Vec::with_capacity(reader_count);
        let mut indexes = Vec::with_capacity(reader_count);

        for generation in 1..=reader_count {
            let (reader, index) = write_reader_with_shifted_integer_block(
                dir.path(),
                generation as i64,
                generation,
                pad_key,
                target_key,
            );
            readers.push(reader);
            indexes.push(index);
        }

        let mut cursor = VLogKeyCursor::new(&readers, VLogIndexes(indexes), target_key, 0, true);
        let mut values = cursor.read_integer_block().unwrap();
        cursor.close();

        values.sort_by_key(|value| value.value);
        let got = values
            .into_iter()
            .map(|value| value.value)
            .collect::<Vec<_>>();
        let expected = (1..=reader_count)
            .map(|generation| 1000 + generation as i64)
            .collect::<Vec<_>>();
        assert_eq!(got, expected);
    }
}
