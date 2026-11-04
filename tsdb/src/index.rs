//! Time Series Index.
use std::{
    collections::{HashMap, HashSet},
    fs,
    ops::{Deref, DerefMut},
    path::Path,
    sync::Arc,
};

use common_util::{to_str, to_string};
use models::{
    Val,
    points::{append_make_key, make_tags_key},
};
use ql::ir::{
    ConditionalBinary, ConditionalExpression, ConditionalOperator, Expr, Literal, VarRef,
    VarRefDataType,
};
use ql::query::{
    iterator::IteratorOptions,
    {self},
};
use scopeguard::defer;
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use tsi1::{index::Index, partition::VERSION};

use crate::{
    config::{DEFAULT_MAX_INDEX_LOG_FILE_SIZE, DEFAULT_SERIES_ID_SET_CACHE_SIZE},
    engine::{
        EngineOptions,
        tsm1::{
            measurement_fields::MeasurementFieldSet,
            query_iterator::{self, QueryIterator},
            query_point,
        },
    },
    index::tsi1::{
        file_set::{
            self, OneFileSetMeasurementIter, OneFileSetSeriesIDSetIter, OneFileSetTagKeyIter,
            OneFileSetTagValueIter,
        },
        measurement_block::RawSeriesIDIter,
    },
    series_file::{self, SeriesFile, compare_series_keys, parse_series_key},
    series_set::{self, SeriesIDSet},
};

pub const TSI1_INDEX_NAME: &str = "tsi1";

pub mod tsi1;

/// Error type for Index.
#[derive(Debug, Snafu)]
pub enum Error {
    /// IO error.
    #[snafu(display("io error: {}", source))]
    IOError { source: std::io::Error },

    /// Index closing.
    #[snafu(display("index is closing"))]
    IndexClosing,

    /// Index error.
    #[snafu(display("tsdb index error: {}", source))]
    Index {
        source: crate::index::tsi1::index::Error,
    },

    /// Series file error.
    #[snafu(display("tsdb series file error: {}", source))]
    SeriesFile { source: crate::series_file::Error },

    /// Measurement block error.
    #[snafu(display("tsdb measurement error: {}", source))]
    MeasurementBlock {
        source: crate::index::tsi1::measurement_block::Error,
    },

    /// Query error.
    #[snafu(display("query error: {}", source))]
    Query { source: ql::query::executor::Error },

    /// String error.
    #[snafu(display("tsi: {}", reason))]
    StringErr { reason: String },
}

/// Result type for Index.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// SeriesElem represents a generic series element.
pub trait SeriesElem {
    fn name(&self) -> &[u8];
    fn tags(&self) -> &models::points::Tags;
    fn deleted(&self) -> bool;

    // Query IR expression associated with series during filtering.
}

pub trait SeriesIterator: Iterator<Item = Box<dyn SeriesElem>> {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>>;
}

pub struct SeriesIterAdapter {
    sfile: Arc<series_file::SeriesFile>,
    itr: FileSetSeriesIDIter,
}

pub fn new_series_iterator_adapter(
    sfile: Arc<series_file::SeriesFile>,
    itr: FileSetSeriesIDIter,
) -> SeriesIterAdapter {
    SeriesIterAdapter { sfile, itr }
}

impl SeriesIterator for SeriesIterAdapter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        self.itr.close()
    }
}

impl Iterator for SeriesIterAdapter {
    type Item = Box<dyn SeriesElem>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(elem) = self.itr.next() {
                if elem.series_id == 0 {
                    return None;
                }
                // skip if this key has been tombstoned
                let key = self.sfile.series_key(elem.series_id);
                if !key.is_empty() {
                    let (name, tags) = series_file::parse_series_key(key.as_slice()).unwrap();
                    let deleted = self.sfile.is_deleted(elem.series_id);

                    return Some(Box::new(SeriesElemAdapter {
                        name,
                        tags,
                        deleted,
                    }));
                } else {
                    continue;
                }
            }

            return None;
        }
    }
}

/// An adapter for converting series ids to series.
pub struct FilterUndeletedSeriesIterAdapter {
    sfile: Arc<series_file::SeriesFile>,
    itr: FilterUndeletedSeriesIDIter,
}

pub fn new_filter_undeleted_series_iterator_adapter(
    sfile: Arc<series_file::SeriesFile>,
    itr: FilterUndeletedSeriesIDIter,
) -> FilterUndeletedSeriesIterAdapter {
    FilterUndeletedSeriesIterAdapter { sfile, itr }
}

impl SeriesIterator for FilterUndeletedSeriesIterAdapter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        self.itr.close()
    }
}

impl Iterator for FilterUndeletedSeriesIterAdapter {
    type Item = Box<dyn SeriesElem>;

    // type Item = SeriesElemAdapter;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(elem) = self.itr.next() {
                if elem.series_id == 0 {
                    return None;
                }
                // skip if this key has been tombstoned
                let key = self.sfile.series_key(elem.series_id);
                if !key.is_empty() {
                    let (name, tags) = series_file::parse_series_key(key.as_slice()).unwrap();
                    let deleted = self.sfile.is_deleted(elem.series_id);

                    return Some(Box::new(SeriesElemAdapter {
                        name,
                        tags,
                        deleted,
                    }));
                } else {
                    continue;
                }
            }

            return None;
        }
    }
}

pub struct SeriesElemAdapter {
    name: Vec<u8>,
    tags: models::points::Tags,
    deleted: bool,
    // expr    query IR expression
}

impl SeriesElem for SeriesElemAdapter {
    fn name(&self) -> &[u8] {
        self.name.as_slice()
    }

    fn tags(&self) -> &models::points::Tags {
        &self.tags
    }

    fn deleted(&self) -> bool {
        self.deleted
    }
}

/// Represents a iterator over a list of series ids.
pub trait SeriesIDIterator: Iterator<Item = SeriesIDElem> {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>>;
    fn as_any(&self) -> &dyn std::any::Any;
}

// /// Represents an iterator that can produce a SeriesIDSet.
// pub trait SeriesIDSetIterator: Iterator {
//     fn series_id_set(&self) -> Arc<series_set::SeriesIDSet>;
// }

pub enum SeriesIDIter {
    SeriesIDSetIter(SeriesIDSetIter),
    SeriesIDSliceIter(SeriesIDSliceIter),
    MeasurementRawSeriesIDIter(RawSeriesIDIter),
    SeriesIDMergeIter(SeriesIDMergeIter),
    // TODO: belows are used for query iterator in engine
    // SeriesIDIntersectIter(SeriesIDIntersectIter),
    // SeriesIDUnionIter(SeriesIDUnionIter),
}

impl SeriesIDIter {
    pub fn series_id_set(&self) -> Option<Arc<series_set::SeriesIDSet>> {
        match self {
            SeriesIDIter::SeriesIDSetIter(itr) => Some(itr.series_id_set()),
            SeriesIDIter::SeriesIDSliceIter(itr) => Some(itr.series_id_set()),
            SeriesIDIter::MeasurementRawSeriesIDIter(itr) => Some(itr.series_id_set()),
            _ => None,
        }
    }
}

impl SeriesIDIterator for SeriesIDIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        match self {
            SeriesIDIter::SeriesIDSetIter(itr) => itr.close(),
            SeriesIDIter::SeriesIDSliceIter(itr) => itr.close(),
            SeriesIDIter::MeasurementRawSeriesIDIter(itr) => itr.close(),
            SeriesIDIter::SeriesIDMergeIter(itr) => itr.close(),
            // SeriesIDIter::SeriesIDIntersectIter(itr) => itr.close(),
            // SeriesIDIter::SeriesIDUnionIter(itr) => itr.close(),
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        match self {
            SeriesIDIter::SeriesIDSetIter(itr) => itr,
            SeriesIDIter::SeriesIDSliceIter(itr) => itr,
            SeriesIDIter::MeasurementRawSeriesIDIter(itr) => itr,
            SeriesIDIter::SeriesIDMergeIter(itr) => itr,
            // SeriesIDIter::SeriesIDIntersectIter(itr) => itr.close(),
            // SeriesIDIter::SeriesIDUnionIter(itr) => itr.close(),
        }
    }
}

impl Iterator for SeriesIDIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            SeriesIDIter::SeriesIDSetIter(itr) => itr.next(),
            SeriesIDIter::SeriesIDSliceIter(itr) => itr.next(),
            SeriesIDIter::MeasurementRawSeriesIDIter(itr) => itr.next(),
            SeriesIDIter::SeriesIDMergeIter(itr) => itr.next(),
            // SeriesIDIter::SeriesIDIntersectIter(itr) => itr.next(),
            // SeriesIDIter::SeriesIDUnionIter(itr) => itr.next(),
        }
    }
}
pub struct SeriesIDSetIter {
    ss: Arc<series_set::SeriesIDSet>,
    itr: Box<dyn Iterator<Item = SeriesIDElem>>,
}

pub fn new_series_id_set_iter(ss: series_set::SeriesIDSet) -> SeriesIDSetIter {
    let itr = ss.iterator_no_lock().map(|x| SeriesIDElem {
        series_id: x as u64,
        expr: None,
    });
    SeriesIDSetIter {
        ss: Arc::new(ss),
        itr: Box::new(itr),
    }
}

impl SeriesIDSetIter {
    pub fn series_id_set(&self) -> Arc<series_set::SeriesIDSet> {
        Arc::clone(&self.ss)
    }
}

impl SeriesIDIterator for SeriesIDSetIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for SeriesIDSetIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        self.itr.next()
    }
}

/// Returns a slice of SeriesIDSetIterator if all itrs can be type casted.
/// Otherwise returns None.
pub fn new_series_id_set_iters(itrs: &[SeriesIDIter]) -> Option<Vec<&SeriesIDSetIter>> {
    if itrs.is_empty() {
        return None;
    }

    let mut a = Vec::with_capacity(itrs.len());
    for itr in itrs {
        match itr {
            SeriesIDIter::SeriesIDSetIter(itr) => {
                a.push(itr);
            }
            _ => {
                return None;
            }
        }
    }

    Some(a)
}

pub fn new_series_id_set_iters2(
    itrs: &[Box<dyn SeriesIDIterator>],
) -> Option<Vec<&SeriesIDSetIter>> {
    if itrs.is_empty() {
        return None;
    }

    let mut a = Vec::with_capacity(itrs.len());
    for itr in itrs {
        // if let Some(itr) = itr.as_any().downcast_ref::<SeriesIDSetIter>() {
        // if let Some(itr) = (*itr).as_any().downcast_ref::<SeriesIDSetIter>() {
        if let Some(itr) = (*itr)
            .as_any()
            .downcast_ref::<crate::index::FileSetSeriesIDIter>()
        {
            if let crate::index::FileSetSeriesIDIter::SeriesIDSetIter(itr) = itr {
                a.push(itr)
            }
        } else if let Some(itr) = (*itr).as_any().downcast_ref::<SeriesIDSetIter>() {
            a.push(itr)
        } else {
            return None;
        }
    }

    Some(a)
}

/// Returns all ids from the iterator.
pub fn read_all_series_id_iterator(
    itr: &mut impl Iterator<Item = SeriesIDElem>,
) -> Option<Vec<SeriesIDElem>> {
    let mut a = Vec::<SeriesIDElem>::new();
    loop {
        match itr.next() {
            Some(id) => {
                if id.series_id == 0 {
                    break;
                }
                a.push(id);
            }
            _ => {
                return None;
            }
        }
    }
    Some(a)
}

/// Iterates over a slice of series ids.
pub struct SeriesIDSliceIter {
    ids: Vec<u64>,
    iter_i: usize,
}

pub fn new_series_id_slice_iterator(ids: Vec<u64>) -> SeriesIDIter {
    SeriesIDIter::SeriesIDSliceIter(SeriesIDSliceIter {
        ids,
        iter_i: 0usize,
    })
}

impl Iterator for SeriesIDSliceIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        if self.ids.is_empty() || self.iter_i == self.ids.len() {
            return None;
        }
        let curr_iter_i = self.iter_i;
        self.iter_i += 1;

        Some(SeriesIDElem {
            series_id: self.ids[curr_iter_i],
            expr: None,
        })
    }
}

impl SeriesIDIterator for SeriesIDSliceIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl SeriesIDSliceIter {
    fn series_id_set(&self) -> Arc<series_set::SeriesIDSet> {
        let s = series_set::SeriesIDSet::new(&[]);
        for id in &self.ids {
            s.add_no_lock(*id);
        }
        Arc::new(s)
    }
}

struct SeriesIDIters<'a>(&'a [SeriesIDIter]);

// impl SeriesIDIterators {
//     fn filter_non_none(&self) -> Self {
//         let mut other = Vec::<Box<dyn SeriesIDIterator>>::with_capacity(self.0.len());
//         for itr in self.0 {
//             if itr.is_none() {
//                 continue;
//             }
//             other.push(itr)
//         }
//         SeriesIDIterators(other)
//     }
// }

impl<'a> SeriesIDIters<'a> {
    fn close(&self) -> Result<(), Box<dyn std::error::Error>> {
        let mut err: Option<Box<dyn std::error::Error>> = None;
        let siiv = self.0.iter();
        for itr in siiv {
            if let Err(e) = itr.close() {
                if err.is_none() {
                    err = Some(e);
                }
            }
        }

        if let Some(e) = err { Err(e) } else { Ok(()) }
    }
}

impl<'a> Deref for SeriesIDIters<'a> {
    type Target = &'a [SeriesIDIter];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for SeriesIDIters<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

// SeriesIDElem represents a single series and optional expression.
#[derive(Clone, Default, Debug)]
pub struct SeriesIDElem {
    pub series_id: u64,
    pub expr: Option<Box<ql::Expr>>,
}

impl PartialEq for SeriesIDElem {
    fn eq(&self, other: &Self) -> bool {
        self.series_id == other.series_id
    }
}

impl PartialOrd for SeriesIDElem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.series_id.partial_cmp(&other.series_id)
    }
}

pub struct SeriesIDElems(Vec<SeriesIDElem>);

impl SeriesIDElems {
    pub fn less(&mut self, i: usize, j: usize) -> bool {
        self.0[i] < self.0[j]
    }
}

impl Deref for SeriesIDElems {
    type Target = Vec<SeriesIDElem>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for SeriesIDElems {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// Returns an iterator that merges a set of iterators.
/// Iterators that are first in the list take precedence and a deletion by those
/// early iterators will invalidate elements by later iterators.
pub fn merge_series_id_iterators(mut itrs: Vec<SeriesIDIter>) -> Option<SeriesIDIter> {
    if itrs.is_empty() {
        return None;
    } else if itrs.len() == 1 {
        return itrs.pop();
    }

    // There is no need to filter non None.
    // let itrs = SeriesIDIterators(itrs)/*.filter_non_none()*/;

    // Merge as series id sets, if available.
    if let Some(a) = new_series_id_set_iters(&itrs) {
        let mut sets = Vec::with_capacity(itrs.len());
        for itr in a {
            sets.push(itr.series_id_set());
        }

        let ss = series_set::SeriesIDSet::new(&[]);
        ss.merge(
            sets.iter()
                .map(|item| item.as_ref())
                .collect::<Vec<&SeriesIDSet>>()
                .as_slice(),
        );
        SeriesIDIters(&itrs).close().ok();

        return Some(SeriesIDIter::SeriesIDSetIter(new_series_id_set_iter(ss)));
    }

    Some(SeriesIDIter::SeriesIDMergeIter(SeriesIDMergeIter {
        buf: Vec::<SeriesIDElem>::with_capacity(itrs.len()),
        itrs,
    }))
}

pub struct SeriesIDMergeIter {
    buf: Vec<SeriesIDElem>,
    itrs: Vec<SeriesIDIter>,
}

impl SeriesIDIterator for SeriesIDMergeIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        SeriesIDIters(self.itrs.as_slice()).close()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for SeriesIDMergeIter {
    type Item = SeriesIDElem;

    // Returns the element with the next lowest name/tags across the iterators.
    fn next(&mut self) -> Option<Self::Item> {
        let mut elem = SeriesIDElem::default();
        for (i, buf) in self.buf.iter_mut().enumerate() {
            // Fill buffer.
            if buf.series_id == 0 {
                let itrs = &mut self.itrs;
                match itrs[i].next() {
                    Some(id) => {
                        if id.series_id == 0 {
                            continue;
                        }
                        elem = id;
                    }
                    _ => {
                        return None;
                    }
                }
                *buf = elem.clone();
            }

            if elem.series_id == 0 || *buf < elem {
                elem = buf.clone();
            }
        }

        // Return EOF if no elements remaining.
        if elem.series_id == 0 {
            return None;
        }

        // Clear matching buffers.
        for sie in self.buf.iter_mut() {
            if *sie == elem {
                *sie = SeriesIDElem::default();
            }
        }

        Some(elem)
    }
}

// /////////////////// merge file set measurement iters ////////

/// Returns a slice of SeriesIDSetIterator if all itrs can be type casted.
/// Otherwise returns None.
pub fn new_file_set_series_id_set_iters(
    itrs: &[crate::index::tsi1::file_set::FileSetSeriesIDIter],
) -> Option<Vec<&OneFileSetSeriesIDSetIter>> {
    if itrs.is_empty() {
        return None;
    }

    let mut a = Vec::with_capacity(itrs.len());
    for itr in itrs {
        match itr {
            crate::index::tsi1::file_set::FileSetSeriesIDIter::OneFileSetSeriesIDSetIter(itr) => {
                a.push(itr);
            }
            _ => {
                return None;
            }
        }
    }

    Some(a)
}

/// Returns an iterator that merges a set of iterators.
/// Iterators that are first in the list take precedence and a deletion by those
/// early iterators will invalidate elements by later iterators.
pub fn merge_file_set_series_id_iters(
    mut itrs: Vec<crate::index::tsi1::file_set::FileSetSeriesIDIter>,
) -> Option<FileSetSeriesIDIter> {
    if itrs.is_empty() {
        return None;
    } else if itrs.len() == 1 {
        // return Some(FileSetSeriesIDIter::FileSetSeriesIDMergeIter(
        //     FileSetSeriesIDMergeIter {
        //         buf: Vec::<SeriesIDElem>::with_capacity(1usize),
        //         itrs,
        //     },
        // ));
        let itr = match itrs.pop().unwrap() {
            crate::index::tsi1::file_set::FileSetSeriesIDIter::OneFileSetSeriesIDSetIter(itr) => {
                itr
            }
            _ => unreachable!("merge_file_set_series_id_iters invalid itr"),
        };
        return Some(FileSetSeriesIDIter::OneFileSetSeriesIDSetIter(itr));
    }

    // There is no need to filter non None.
    // let itrs = SeriesIDIterators(itrs)/*.filter_non_none()*/;

    // Merge as series id sets, if available.
    if let Some(a) = new_file_set_series_id_set_iters(itrs.as_slice()) {
        let mut sets = Vec::with_capacity(itrs.len());
        for itr in a {
            sets.push(itr.series_id_set());
        }

        let ss = series_set::SeriesIDSet::new(&[]);
        ss.merge(
            sets.iter()
                .map(|item| &**item.as_ref().unwrap())
                .collect::<Vec<&SeriesIDSet>>()
                .as_slice(),
        );
        FileSetSeriesIDIters(&itrs).close().ok();

        return Some(FileSetSeriesIDIter::SeriesIDSetIter(
            new_series_id_set_iter(ss),
        ));
    }

    Some(FileSetSeriesIDIter::FileSetSeriesIDMergeIter(
        FileSetSeriesIDMergeIter {
            buf: Vec::<SeriesIDElem>::with_capacity(itrs.len()),
            itrs,
        },
    ))
}

pub enum FileSetSeriesIDIter {
    SeriesIDSetIter(SeriesIDSetIter),
    OneFileSetSeriesIDSetIter(OneFileSetSeriesIDSetIter),
    FileSetSeriesIDMergeIter(FileSetSeriesIDMergeIter),
    // FilterUndeletedSeriesIDIter(FilterUndeletedSeriesIDIter),
}

impl SeriesIDIterator for FileSetSeriesIDIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        match self {
            FileSetSeriesIDIter::SeriesIDSetIter(itr) => itr.close(),
            FileSetSeriesIDIter::OneFileSetSeriesIDSetIter(itr) => itr.close(),
            FileSetSeriesIDIter::FileSetSeriesIDMergeIter(itr) => itr.close(),
            // FileSetSeriesIDIter::FilterUndeletedSeriesIDIter(itr) => itr.close(),
        }
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for FileSetSeriesIDIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            FileSetSeriesIDIter::SeriesIDSetIter(itr) => itr.next(),
            FileSetSeriesIDIter::OneFileSetSeriesIDSetIter(itr) => itr.next(),
            FileSetSeriesIDIter::FileSetSeriesIDMergeIter(itr) => itr.next(),
            // FileSetSeriesIDIter::FilterUndeletedSeriesIDIter(itr) => itr.next(),
        }
    }
}

pub struct FileSetSeriesIDMergeIter {
    buf: Vec<SeriesIDElem>,
    itrs: Vec<crate::index::tsi1::file_set::FileSetSeriesIDIter>,
}

impl SeriesIDIterator for FileSetSeriesIDMergeIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        Ok(FileSetSeriesIDIters(self.itrs.as_slice()).close()?)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for FileSetSeriesIDMergeIter {
    type Item = SeriesIDElem;

    // Returns the element with the next lowest name/tags across the iterators.
    fn next(&mut self) -> Option<Self::Item> {
        let mut elem = SeriesIDElem::default();
        for (i, buf) in self.buf.iter_mut().enumerate() {
            // Fill buffer.
            if buf.series_id == 0 {
                let itrs = &mut self.itrs;
                match itrs[i].next() {
                    Some(id) => {
                        if id.series_id == 0 {
                            continue;
                        }
                        elem = id;
                    }
                    _ => {
                        return None;
                    }
                }
                *buf = elem.clone();
            }

            if elem.series_id == 0 || *buf < elem {
                elem = buf.clone();
            }
        }

        // Return EOF if no elements remaining.
        if elem.series_id == 0 {
            return None;
        }

        // Clear matching buffers.
        for sie in self.buf.iter_mut() {
            if *sie == elem {
                *sie = SeriesIDElem::default();
            }
        }

        Some(elem)
    }
}

struct FileSetSeriesIDIters<'a>(&'a [crate::index::tsi1::file_set::FileSetSeriesIDIter]);

impl<'a> FileSetSeriesIDIters<'a> {
    fn close(&self) -> Result<()> {
        let mut err = None;
        let itrs = self.0.iter();
        for itr in itrs {
            if let Err(e) = itr.close() {
                if err.is_none() {
                    err = Some(e);
                }
            }
        }

        if let Some(e) = err {
            StringErrSnafu {
                reason: format!("{:?}", e),
            }
            .fail()
        } else {
            Ok(())
        }
    }
}

impl<'a> Deref for FileSetSeriesIDIters<'a> {
    type Target = &'a [crate::index::tsi1::file_set::FileSetSeriesIDIter];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for FileSetSeriesIDIters<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

// /////////////////////////////////////////////
// ///////////// measurement  //////////////////
// /////////////////////////////////////////////

// .influxdbv2/engine/data/e74b6adef544b1eb/autogen/1/index/0~7
/// Returns an iterator that merges a set of iterators (iterators in all index
/// partitions: ".influxdbv2/engine/data/e74b6adef544b1eb/autogen/1/index/0~7").
/// Iterators that are first in the list take precedence and a deletion by those
/// early iterators will invalidate elements by later iterators.
pub fn merge_measurement_iters(
    itrs: Vec<OneFileSetMeasurementIter>,
) -> Option<MeasurementMergeIter> {
    if itrs.is_empty() {
        return None;
    }

    Some(MeasurementMergeIter {
        buf: vec![None; itrs.len()],
        itrs,
    })
}

pub struct MeasurementMergeIter {
    buf: Vec<Option<Vec<u8>>>,
    itrs: Vec<OneFileSetMeasurementIter>,
}

impl MeasurementMergeIter {
    pub fn close(&self) -> Result<(), file_set::Error> {
        let mut err = None;
        for itr in self.itrs.iter() {
            if let Err(e) = itr.close() {
                if err.is_none() {
                    err = Some(e);
                }
            }
        }

        if let Some(e) = err {
            return Err(e);
        }
        Ok(())
    }
}

impl Iterator for MeasurementMergeIter {
    type Item = Vec<u8>;

    // Next returns the element with the next lowest name across the iterators.
    //
    // If multiple iterators contain the same name then the first is returned
    // and the remaining ones are skipped.
    fn next(&mut self) -> Option<Self::Item> {
        // Find next lowest name amongst the buffers.
        let mut name = vec![];
        for (i, buf) in self.buf.iter_mut().enumerate() {
            // Fill buffer if empty.
            if buf.is_none() {
                if let Some(b) = self.itrs[i].next() {
                    *buf = Some(b);
                } else {
                    continue;
                }
            }

            // Find next lowest name.
            if name.is_empty()
                || buf.as_ref().unwrap().as_slice().cmp(&name) == std::cmp::Ordering::Less
            {
                name.clone_from(buf.as_ref().unwrap());
            }
        }

        // Return nil if no elements remaining.
        if name.is_empty() {
            return None;
        }

        // Merge all elements together and clear buffers.
        for buf in self.buf.iter_mut() {
            if buf.is_none() || !buf.as_ref().unwrap().as_slice().eq(&name) {
                continue;
            }
            *buf = None;
        }
        Some(name)
    }
}

// /////////////////////////////////////////////
// ///////////// tag key  //////////////////////
// /////////////////////////////////////////////

/// Rreturns an iterator that merges a set of iterators.
pub fn merge_tag_key_iters(itrs: Vec<OneFileSetTagKeyIter>) -> Option<TagKeyMergeIter> {
    if itrs.is_empty() {
        return None;
    }

    Some(TagKeyMergeIter {
        buf: vec![None; itrs.len()],
        itrs,
    })
}

pub struct TagKeyMergeIter {
    buf: Vec<Option<Vec<u8>>>,
    itrs: Vec<OneFileSetTagKeyIter>,
}

impl TagKeyMergeIter {
    pub fn close(&self) -> Result<()> {
        for itr in self.itrs.iter() {
            let _ = itr.close();
        }

        Ok(())
    }
}

impl Iterator for TagKeyMergeIter {
    type Item = Vec<u8>;

    fn next(&mut self) -> Option<Self::Item> {
        // Find next lowest key amongst the buffers.
        let mut key = vec![];
        for (i, buf) in self.buf.iter_mut().enumerate() {
            if buf.is_none() {
                if let Some(b) = self.itrs[i].next() {
                    // self.buf[i] = Some(Box::new(buf));
                    *buf = Some(b);
                } else {
                    continue;
                }
            }

            // Find next lowest key.
            if key.is_empty()
                || buf.as_ref().unwrap().as_slice().cmp(&key) == std::cmp::Ordering::Less
            {
                key = buf.as_ref().unwrap().as_slice().to_vec();
            }
        }

        // Return nil if no elements remaining.
        if key.is_empty() {
            return None;
        }

        // Merge all elements together and clear buffers.
        for buf in self.buf.iter_mut() {
            if buf.is_none() || !buf.as_ref().unwrap().as_slice().eq(&key) {
                continue;
            }
            *buf = None;
        }
        Some(key)
    }
}

// /////////////////////////////////////////////
// ///////////// tag value  ////////////////////
// /////////////////////////////////////////////

/// Returns an iterator that merges a set of iterators.
pub fn merge_tag_value_iters(itrs: Vec<OneFileSetTagValueIter>) -> Option<TagValueMergeIter> {
    if itrs.is_empty() {
        return None;
    }

    Some(TagValueMergeIter {
        buf: vec![None; itrs.len()],
        itrs,
    })
}

pub struct TagValueMergeIter {
    buf: Vec<Option<Vec<u8>>>,
    itrs: Vec<OneFileSetTagValueIter>,
}

impl TagValueMergeIter {
    pub fn close(&self) -> Result<()> {
        for itr in self.itrs.iter() {
            let _ = itr.close();
        }

        Ok(())
    }
}

impl Iterator for TagValueMergeIter {
    type Item = Vec<u8>;

    fn next(&mut self) -> Option<Self::Item> {
        // Find next lowest value amongst the buffers.
        let mut value = vec![];
        for (i, buf) in self.buf.iter_mut().enumerate() {
            if buf.is_none() {
                if let Some(b) = self.itrs[i].next() {
                    // self.buf[i] = Some(Box::new(buf));
                    *buf = Some(b);
                } else {
                    continue;
                }
            }

            // Find next lowest value.
            if value.is_empty()
                || buf.as_ref().unwrap().as_slice().cmp(&value) == std::cmp::Ordering::Less
            {
                value = buf.as_ref().unwrap().as_slice().to_vec();
            }
        }

        // Return nil if no elements remaining.
        if value.is_empty() {
            return None;
        }

        // Merge all elements together and clear buffers.
        for buf in self.buf.iter_mut() {
            if buf.is_none() || !buf.as_ref().unwrap().as_slice().eq(&value) {
                continue;
            }
            *buf = None;
        }
        Some(value)
    }
}

pub struct FilterUndeletedSeriesIDIter {
    sfile: Arc<SeriesFile>,
    // itr: FileSetSeriesIDIter,
    itr: Box<dyn SeriesIDIterator>,
}

impl SeriesIDIterator for FilterUndeletedSeriesIDIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        self.itr.close()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for FilterUndeletedSeriesIDIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        for e in self.itr.by_ref() {
            if self.sfile.is_deleted(e.series_id) {
                continue;
            }
            return Some(e);
        }

        None
    }
}

/// IndexSet represents a list of indexes, all belonging to one database.
pub struct IndexSet {
    index: Arc<Index>,                            // The engine's index.
    series_file: Arc<SeriesFile>, // // The Series File associated with the db for this set.
    field_sets: Option<Arc<MeasurementFieldSet>>, // field sets for _all_ indexes in this set's DB.
}

impl IndexSet {
    pub fn new(
        index: Arc<Index>,
        series_file: Arc<SeriesFile>,
        field_sets: Option<Arc<MeasurementFieldSet>>,
    ) -> Self {
        let field_sets = if field_sets.is_none() {
            index.field_set()
        } else {
            field_sets
        };

        Self {
            index,
            series_file,
            field_sets,
        }
    }

    /// Returns the database name of the first index.
    pub fn database(&self) -> &str {
        // if self.index.is_empty() {
        //     return "";
        // }
        self.index.database()
    }

    /// Determines if any of the field sets on the set of indexes in the
    /// IndexSet have the provided field for the provided measurement.
    pub fn has_field(&self, measurement: &[u8], field: &str) -> bool {
        // if self.index.is_empty() {
        //     return false;
        // }

        // if self.field_sets.is_none() {
        //     self.field_sets = self.index.field_set();
        // }

        // for fs in self.field_sets.iter() {
        if let Some(fs) = &self.field_sets {
            if let Some(fields) = fs.fields(measurement) {
                if fields.has_field(field) {
                    return true;
                }
            }
        }
        // }

        false
    }

    /// Returns true if the tag key exists in any index for the provided measurement.
    pub fn has_tag_key(&self, name: &[u8], key: &[u8]) -> Result<bool> {
        self.index.has_tag_key(name, key).context(IndexSnafu)
    }

    /// Returns true if the tag value exists in any index for the provided measurement and tag key.
    pub fn has_tag_value(&self, name: &[u8], key: &[u8], value: &[u8]) -> Result<bool> {
        self.index
            .hash_tag_value(name, key, value)
            .context(IndexSnafu)
    }

    // TODO:
    // MeasurementNamesByExpr
    // measurementNamesByExpr
    // measurementNamesByNameFilter
    // MeasurementNamesByPredicate
    // measurementNamesByPredicate
    // measurementNamesByTagFilter
    // measurementNamesByTagPredicate
    // measurementAuthorizedSeries
    // measurementHasTagValue
    // measurementHasEmptyTagValue
    // measurementHasTagValueRegex

    /// Returns a slice of measurement names.
    pub fn measurement_names(&self) -> Result<Vec<Vec<u8>>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        // Iterate over all measurements if no condition exists.
        let mut names = vec![];
        if let Some(itr) = self.measurement_iter()? {
            for e in itr {
                names.push(e);
            }
        }

        Ok(names)
    }

    /// Returns an iterator over all non-tombstoned series for the provided measurement.
    pub fn measurement_series_id_iter(
        &self,
        name: &[u8],
        // ) -> Result<Option<FilterUndeletedSeriesIDIter>> {
    ) -> Result<Option<FileSetSeriesIDIter>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        // if let Some(itr) = self
        //     .index
        //     .measurement_series_id_iter(name)
        //     .context(IndexSnafu)?
        // {
        //     return Ok(Some(FilterUndeletedSeriesIDIter {
        //         sfile: Arc::clone(&self.series_file),
        //         itr,
        //     }));
        // }

        // Ok(None)
        if let Some(itr) = self
            .index
            .measurement_series_id_iter(name)
            .context(IndexSnafu)?
        {
            return Ok(Some(itr));
        }

        Ok(None)
    }

    pub fn measurement_series_id_iter2(&self, name: &[u8]) -> Result<Option<FileSetSeriesIDIter>> {
        self.index
            .measurement_series_id_iter(name)
            .context(IndexSnafu)
    }

    /// Returns an iterator over all measurements in the index.
    pub fn measurement_iter(&self) -> Result<Option<MeasurementMergeIter>> {
        self.index.measurement_iter().context(IndexSnafu)
    }

    /// Returns a key iterator for a measurement.
    pub fn tag_key_iter(&self, name: &[u8]) -> Result<Option<TagKeyMergeIter>> {
        self.index.tag_key_iter(name).context(IndexSnafu)
    }

    /// Returns a value iterator for a tag key.
    pub fn tag_value_iter(&self, name: &[u8], key: &[u8]) -> Result<Option<TagValueMergeIter>> {
        self.index.tag_value_iter(name, key).context(IndexSnafu)
    }

    /// Iterates over all tag keys in a measurement and applies the provided function.
    pub fn for_each_measurement_tag_key<F, E>(&self, name: &[u8], mut f: F) -> Result<(), E>
    where
        F: FnMut(Vec<u8>) -> Result<(), E>,
    {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        if let Ok(Some(mut itr)) = self.tag_key_iter(name) {
            for key in itr.by_ref() {
                if let Err(e) = f(key) {
                    let _ = itr.close();
                    return Err(e);
                }
            }
        }

        Ok(())
    }

    /// Returns the tag keys for the measurement.
    pub fn measurement_tag_keys(&self, name: &[u8]) -> Result<HashSet<String>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        self.index.measurement_tag_keys(name).context(IndexSnafu)
    }

    /// Returns a series iterator for all values across a single key.
    pub fn tag_key_series_id_iter(
        &self,
        name: &[u8],
        key: &[u8],
    ) -> Result<Option<FilterUndeletedSeriesIDIter>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        self.tag_key_series_id_iter2(name, key)
    }

    pub fn tag_key_series_id_iter2(
        &self,
        name: &[u8],
        key: &[u8],
    ) -> Result<Option<FilterUndeletedSeriesIDIter>> {
        if let Some(itr) = self
            .index
            .tag_key_series_id_iter(name, key)
            .context(IndexSnafu)?
        {
            return Ok(Some(FilterUndeletedSeriesIDIter {
                sfile: Arc::clone(&self.series_file),
                itr: Box::new(itr),
            }));
        }

        Ok(None)
    }

    /// Returns a series iterator for a single tag value.
    pub fn tag_value_series_id_iter(
        &self,
        name: &[u8],
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<FilterUndeletedSeriesIDIter>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        if let Some(itr) = self.tag_value_series_id_iter2(name, key, value)? {
            return Ok(Some(FilterUndeletedSeriesIDIter {
                sfile: Arc::clone(&self.series_file),
                itr: Box::new(itr),
            }));
        }

        Ok(None)
    }

    pub fn tag_value_series_id_iter2(
        &self,
        name: &[u8],
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<crate::index::FileSetSeriesIDIter>> {
        self.index
            .tag_value_series_id_iter(name, key, value)
            .context(IndexSnafu)
    }

    /// Returns a series iterator for a measurement that is filtered by expr.
    /// If expr only contains time expressions then this
    /// call is equivalent to measurement_series_id_iter().
    pub fn measurement_series_by_expr_iter(
        &self,
        name: &[u8],
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Option<FilterUndeletedSeriesIDIter>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        self.measurement_series_by_expr_iter2(name, expr)
    }

    /// Returns a series iterator for a measurement that is filtered by expr.
    /// See MeasurementSeriesByExprIterator for more details.
    ///
    /// measurement_series_by_expr_iter guarantees to never take any locks on the
    /// series file.
    pub fn measurement_series_by_expr_iter2(
        &self,
        name: &[u8],
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Option<FilterUndeletedSeriesIDIter>> {
        // Return all series for the measurement if there are no tag expressions.
        if expr.is_none() {
            if let Some(itr) = self.measurement_series_id_iter2(name)? {
                return Ok(Some(FilterUndeletedSeriesIDIter {
                    sfile: Arc::clone(&self.series_file),
                    itr: Box::new(itr),
                }));
            }
            return Ok(None);
        }

        // itr: tsdb/index.go/seriesIDSetIteartor  (struct)
        if let Some(itr) = self.series_by_expr_iter(name, expr)? {
            return Ok(Some(FilterUndeletedSeriesIDIter {
                sfile: Arc::clone(&self.series_file),
                itr,
            }));
        }

        Ok(None)
    }

    /// Returns a series iterator for a measurement.
    /// Note, this call is equivalent to measurement_series_id_iter.
    pub fn measurement_series_iter(
        &self,
        name: &[u8],
    ) -> Result<Option<FilterUndeletedSeriesIDIter>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }
        self.measurement_series_iter2(name)
    }

    pub fn measurement_series_iter2(
        &self,
        name: &[u8],
    ) -> Result<Option<FilterUndeletedSeriesIDIter>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        if let Some(itr) = self.measurement_series_id_iter(name)? {
            return Ok(Some(FilterUndeletedSeriesIDIter {
                sfile: Arc::clone(&self.series_file),
                itr: Box::new(itr),
            }));
        }

        Ok(None)
    }

    // TODO:
    // MeasurementSeriesKeysByExpr

    /// Returns a list of series keys for a measurement.
    pub fn measurement_series_keys(&self, name: &[u8]) -> Result<Vec<Vec<u8>>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        // Create iterator for all matching series.
        let itr = self.measurement_series_iter(name)?;
        if let Some(mut itr) = itr {
            let mut keys = vec![];
            // Iterate over all series and generate keys.
            for e in itr {
                let series_key = self.series_file.series_key(e.series_id);
                if series_key.is_empty() {
                    continue;
                }

                let (names, tags) = parse_series_key(&series_key).context(SeriesFileSnafu)?;
                keys.push(models::points::make_key(&names, &tags));
            }

            keys.sort();

            return Ok(keys);
        }

        Ok(vec![])
    }

    /// Returns the series keys for a measurement filtered by `expr`.
    ///
    /// Mirrors [`measurement_series_keys`](Self::measurement_series_keys) but
    /// uses the expression-filtered series iterator. With `expr == None` it
    /// returns all series keys for the measurement.
    pub fn series_keys_by_expr(
        &self,
        name: &[u8],
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        if let Some(itr) = self.measurement_series_by_expr_iter2(name, expr)? {
            let mut keys = vec![];
            for e in itr {
                let series_key = self.series_file.series_key(e.series_id);
                if series_key.is_empty() {
                    continue;
                }
                let (names, tags) = parse_series_key(&series_key).context(SeriesFileSnafu)?;
                keys.push(models::points::make_key(&names, &tags));
            }
            keys.sort();
            return Ok(keys);
        }

        Ok(vec![])
    }

    /// Returns the measurement names that match `expr`.
    ///
    /// A measurement matches when at least one of its (undeleted) series
    /// satisfies `expr`. This reuses the existing series-by-expression
    /// evaluation, so it supports `_name`, tag equality/regex and AND/OR
    /// combinations. With `expr == None`, all measurement names are returned.
    pub fn measurement_names_by_expr(
        &self,
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Vec<Vec<u8>>> {
        let all = self.measurement_names()?;
        if expr.is_none() {
            return Ok(all);
        }

        let mut out = vec![];
        for name in all {
            if let Some(itr) = self.measurement_series_by_expr_iter2(&name, expr)? {
                // Include the measurement if any series satisfies the predicate.
                let mut matched = false;
                for _ in itr {
                    matched = true;
                    break;
                }
                if matched {
                    out.push(name);
                }
            }
        }

        Ok(out)
    }

    // return value:'
    // tsdb::index::SeriesIDSetIter or FileSetSeriesIDIter ?
    fn series_by_expr_iter(
        &self,
        name: &[u8],
        expr: &Option<Box<ConditionalExpression>>,
    ) -> Result<Option<Box<dyn SeriesIDIterator>>> {
        match expr {
            Some(c) => {
                match &**c {
                    ConditionalExpression::Binary(b) => {
                        if b.op == ConditionalOperator::And || b.op == ConditionalOperator::Or {
                            // Get the series IDs and filter expressions for the LHS.
                            // // itr: tsdb/index.go/seriesIDSetIteartor  (struct)
                            let litr = self.series_by_expr_iter(name, &Some(b.lhs.clone()))?;
                            // Get the series IDs and filter expressions for the RHS.
                            // itr: tsdb/index.go/seriesIDSetIteartor  (struct)
                            let ritr = match self.series_by_expr_iter(name, &Some(b.rhs.clone())) {
                                Ok(itr) => itr,
                                Err(e) => {
                                    if let Some(litr) = litr {
                                        litr.close();
                                    }
                                    return Err(e);
                                }
                            };

                            // Intersect iterators if expression is "AND".
                            if b.op == ConditionalOperator::And {
                                return Ok(intersect_series_id_iters(litr, ritr));
                                // 参数都是：tsdb/index.go/seriesIDSetIteartor  (struct)
                            }

                            // Union iterators if expression is "OR".
                            return Ok(union_series_id_iters(litr, ritr)); // 参数都是：tsdb/index.go/seriesIDSetIteartor  (struct)
                        } else {
                            return self.series_by_binary_expr_iter(name, b);
                        }
                    }
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        }

        // TODO:
        // case *agilorql.ParenExpr:
        // return is.seriesByExprIterator(name, expr.Expr)

        // case *agilorql.BooleanLiteral:
        //     if expr.Val {
        //         return is.measurementSeriesIDIterator(name)
        //     }
        //     return nil, nil

        // default:
        //     return nil, nil
        // }
    }

    fn series_by_binary_expr_iter(
        &self,
        name: &[u8],
        expr: &ConditionalBinary,
    ) -> Result<Option<Box<dyn SeriesIDIterator>>> {
        // If this binary expression has another binary expression, then this
        // is some expression math and we should just pass it to the underlying query.
        if let ConditionalExpression::Binary(b) = &*expr.lhs {
            match self.measurement_series_id_iter2(name)? {
                Some(itr) => {
                    return Ok(Some(Box::new(SeriesIDExprIter {
                        itr,
                        // expr: Box::new(expr.clone()),
                        expr: expr.clone(),
                    })));
                }
                _ => {
                    return Ok(None);
                }
            }
        }

        if let ConditionalExpression::Binary(b) = &*expr.rhs {
            match self.measurement_series_id_iter2(name)? {
                Some(itr) => {
                    return Ok(Some(Box::new(SeriesIDExprIter {
                        itr,
                        expr: expr.clone(),
                    })));
                }
                _ => {
                    return Ok(None);
                }
            }
        }

        // Retrieve the variable reference from the correct side of the expression.
        let mut key = match &*expr.lhs {
            ConditionalExpression::Expr(expr) => match &**expr {
                Expr::VarRef(v) => Some(v),
                _ => None,
            },
            _ => None,
        };
        let mut value = &*expr.rhs;
        if key.is_none() {
            key = match &*expr.lhs {
                ConditionalExpression::Expr(expr) => match &**expr {
                    Expr::VarRef(v) => Some(v),
                    _ => None,
                },
                _ => None,
            };
            if key.is_none() {
                // This is an expression we do not know how to evaluate. Let the
                // query engine take care of this.
                let itr = self.measurement_series_id_iter2(name)?;
                if let Some(itr) = SeriesIDExprIter::new(itr, expr.clone()) {
                    return Ok(Some(Box::new(itr)));
                }
                return Ok(None);
            }
            value = &*expr.lhs;
        }

        let key = key.unwrap();
        // For fields, return all series from this measurement.
        if &*key.name != "_name"
            && ((key.data_type.unwrap_or(VarRefDataType::UnKnown) == VarRefDataType::UnKnown
                && self.has_field(name, &key.name))
                || key.data_type.unwrap_or(VarRefDataType::UnKnown) == VarRefDataType::AnyField
                || (key.data_type.unwrap_or(VarRefDataType::UnKnown) != VarRefDataType::Tag
                    && key.data_type.unwrap_or(VarRefDataType::UnKnown) != VarRefDataType::UnKnown))
        {
            let itr = self.measurement_series_id_iter2(name)?;
            if let Some(itr) = SeriesIDExprIter::new(itr, expr.clone()) {
                return Ok(Some(Box::new(itr)));
            }
            return Ok(None);
        } else if let ConditionalExpression::Expr(value) = value {
            // Check if the RHS is a variable and if it is a field.
            match &**value {
                Expr::VarRef(v) => {
                    if &*v.name != "_name"
                        && ((v.data_type.unwrap() == VarRefDataType::UnKnown
                            && self.has_field(name, &v.name))
                            || v.data_type.unwrap() == VarRefDataType::AnyField
                            || (v.data_type.unwrap() != VarRefDataType::Tag
                                && v.data_type.unwrap() != VarRefDataType::UnKnown))
                    {
                        let itr = self.measurement_series_id_iter2(name)?;
                        if let Some(itr) = SeriesIDExprIter::new(itr, expr.clone()) {
                            return Ok(Some(Box::new(itr)));
                        }
                        return Ok(None);
                    }
                }
                _ => {}
            }
        }

        // Create iterator based on value type.
        if let ConditionalExpression::Expr(value) = value {
            // Check if the RHS is a variable and if it is a field.
            match &**value {
                Expr::VarRef(v) => {
                    return self.series_by_binary_expr_var_ref_iter(
                        name,
                        key.name.as_bytes(),
                        v,
                        expr.op,
                    );
                }
                _ => {}
            }
        }

        if let ConditionalExpression::Expr(value) = value {
            // Check if the RHS is a variable and if it is a field.
            match &**value {
                Expr::Literal(Literal::String(v)) => {
                    return self.series_by_binary_expr_var_string_iter(
                        name,
                        key.name.as_bytes(),
                        v.as_bytes(),
                        expr.op,
                    );
                }
                _ => {}
            }
        }
        // ----------------------------------------------------------------
        // let mut key = expr.lhs.as_ref().unwrap().as_any().downcast_ref::<VarRef>();
        // let mut value = expr.rhs.as_ref().unwrap();
        // if key.is_none() {
        //     key = expr.rhs.as_ref().unwrap().as_any().downcast_ref::<VarRef>();
        //     if key.is_none() {
        //         // This is an expression we do not know how to evaluate. Let the
        //         // query engine take care of this.
        //         let itr = self.measurement_series_id_iter2(name)?;
        //         if let Some(itr) = SeriesIDExprIter::new(itr, Box::new(expr.clone())) {
        //             return Ok(Some(Box::new(itr)));
        //         }
        //         return Ok(None);
        //     }
        //     value = expr.lhs.as_ref().unwrap();
        // }

        // let key = key.unwrap();
        // // For fields, return all series from this measurement.
        // if key.val != "_name"
        //     && ((key.typ == ql::UNKNOWN && self.has_field(name, &key.val))
        //         || key.typ == ql::ANY_FIELD
        //         || (key.typ != ql::TAG && key.typ != ql::UNKNOWN))
        // {
        //     let itr = self.measurement_series_id_iter2(name)?;
        //     if let Some(itr) = SeriesIDExprIter::new(itr, Box::new(expr.clone())) {
        //         return Ok(Some(Box::new(itr)));
        //     }
        //     return Ok(None);
        // } else if let Some(value) = value.as_any().downcast_ref::<VarRef>() {
        //     // Check if the RHS is a variable and if it is a field.
        //     if value.val != "_name"
        //         && ((value.typ == ql::UNKNOWN && self.has_field(name, &value.val))
        //             || value.typ == ql::ANY_FIELD
        //             || (value.typ != ql::TAG && value.typ != ql::UNKNOWN))
        //     {
        //         let itr = self.measurement_series_id_iter2(name)?;
        //         if let Some(itr) = SeriesIDExprIter::new(itr, Box::new(expr.clone())) {
        //             return Ok(Some(Box::new(itr)));
        //         }
        //         return Ok(None);
        //     }
        // }

        // // Create iterator based on value type.
        // if let Some(value) = (&*value).as_any().downcast_ref::<VarRef>() {
        //     return self.series_by_binary_expr_var_ref_iter(
        //         name,
        //         key.val.as_bytes(),
        //         value,
        //         expr.op,
        //     );
        // }

        // if let Some(value) = (&*value).as_any().downcast_ref::<StringLiteral>() {
        //     return self.series_by_binary_expr_var_string_iter(
        //         name,
        //         key.val.as_bytes(),
        //         value.val.as_bytes(),
        //         expr.op,
        //     );
        // }
        // TODO: implement me
        // if let Some(value) = (&*value).as_any().downcast_ref::<StringLiteral>() {
        //     return self.series_by_binary_expr_var_ref_iter(name, key.val.as_bytes(), value, expr.op);
        // }
        // if let Some(value) = (&*value).as_any().downcast_ref::<RegexLiteral>() {
        //     return self.series_by_binary_expr_var_ref_iter(name, key.val.as_bytes(), value, expr.op);
        // }

        // We do not know how to evaluate this expression so pass it
        // on to the query engine.
        let itr = self.measurement_series_id_iter2(name)?;
        if let Some(itr) = SeriesIDExprIter::new(itr, expr.clone()) {
            return Ok(Some(Box::new(itr)));
        }

        Ok(None)
    }

    // TODO:
    // seriesByBinaryExprIterator
    fn series_by_binary_expr_var_string_iter(
        &self,
        name: &[u8],
        key: &[u8],
        value: &[u8],
        op: ConditionalOperator,
    ) -> Result<Option<Box<dyn SeriesIDIterator>>> {
        // Special handling for "_name" to match measurement name.
        if key == "_name".as_bytes() {
            if (op == ConditionalOperator::Eq && value == name)
                || (op == ConditionalOperator::NotEq && value != name)
            {
                if let Some(itr) = self.measurement_series_id_iter2(name)? {
                    return Ok(Some(Box::new(itr)));
                }
            }
            return Ok(None);
        }

        if op == ConditionalOperator::Eq {
            // Match a specific value.
            if !value.is_empty() {
                if let Some(itr) = self.tag_value_series_id_iter2(name, key, value)? {
                    return Ok(Some(Box::new(itr)));
                }
                return Ok(None);
            }

            let mitr = match self.measurement_series_id_iter2(name)? {
                Some(itr) => Some(Box::new(itr) as Box<dyn SeriesIDIterator>),
                None => None,
            };

            let kitr = match self.tag_key_series_id_iter(name, key) {
                Ok(Some(itr)) => Some(Box::new(itr) as Box<dyn SeriesIDIterator>),
                Ok(None) => None,
                Err(e) => {
                    if let Some(mitr) = mitr {
                        mitr.close();
                    }
                    return Err(e);
                }
            };

            // Return all measurement series that have no values from this tag key.
            return Ok(difference_series_id_iters(mitr, kitr));
        }

        // Return all measurement series without this tag value.
        if !value.is_empty() {
            let mitr = match self.measurement_series_id_iter2(name)? {
                Some(itr) => Some(Box::new(itr) as Box<dyn SeriesIDIterator>),
                None => None,
            };

            let vitr = match self.tag_value_series_id_iter2(name, key, value) {
                Ok(Some(itr)) => Some(Box::new(itr) as Box<dyn SeriesIDIterator>),
                Ok(None) => None,
                Err(e) => {
                    if let Some(mitr) = mitr {
                        mitr.close();
                    }
                    return Err(e);
                }
            };

            return Ok(difference_series_id_iters(mitr, vitr));
        }

        if let Some(itr) = self.tag_key_series_id_iter(name, key)? {
            return Ok(Some(Box::new(itr)));
        }

        Ok(None)
    }

    // seriesByBinaryExprRegexIterator
    fn series_by_binary_expr_var_ref_iter(
        &self,
        name: &[u8],
        key: &[u8],
        value: &VarRef,
        op: ConditionalOperator,
    ) -> Result<Option<Box<dyn SeriesIDIterator>>> {
        let itr0 = match self.tag_key_series_id_iter(name, key) {
            Ok(Some(itr)) => Some(Box::new(itr) as Box<dyn SeriesIDIterator>),
            Ok(None) => None,
            Err(e) => return Err(e),
        };

        let itr1 = match self.tag_key_series_id_iter(name, value.name.as_bytes()) {
            Ok(Some(itr)) => Some(Box::new(itr) as Box<dyn SeriesIDIterator>),
            Ok(None) => None,
            Err(e) => {
                if let Some(itr0) = itr0 {
                    itr0.close();
                }
                return Err(e);
            }
        };

        if op == ConditionalOperator::Eq {
            return Ok(intersect_series_id_iters(itr0, itr1));
        }
        Ok(difference_series_id_iters(itr0, itr1))
    }

    // MatchTagValueSeriesIDIterator
    // matchTagValueSeriesIDIterator
    // matchTagValueEqualEmptySeriesIDIterator
    // matchTagValueEqualNotEmptySeriesIDIterator
    // matchTagValueNotEqualEmptySeriesIDIterator
    // matchTagValueNotEqualNotEmptySeriesIDIterator
    // TagValuesByKeyAndExpr
    // tagValuesByKeyAndExpr
    // MeasurementTagKeyValuesByExpr

    /// Returns a set of tag values fro a measurement keys.
    pub fn measurement_tag_key_values(
        &self,
        name: &[u8],
        keys: &mut [String],
        keys_sorted: bool,
    ) -> Result<Vec<Vec<String>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        let mut res = vec![];
        // If the keys are not sorted, then sort them.
        if !keys_sorted {
            keys.sort();
        }

        for key in keys.iter() {
            let vitr = self.tag_value_iter(name, key.as_bytes())?;
            if let Some(mut vitr) = vitr {
                // defer! {
                //     vitr.close();
                // }

                let mut values = vec![];
                for val in vitr.by_ref() {
                    values.push(to_string!(val));
                }
                res.push(values);
                let _ = vitr.close();
                continue;
            }

            break;
        }

        Ok(res)
    }

    // FIXME:
    // opt.max_series_n
    /// Returns an ordered list of tag sets for a measurement by dimension and filtered by an optional conditional expression.
    pub fn tag_sets(
        &self,
        sfile: Arc<SeriesFile>,
        name: &[u8],
        opt: &IteratorOptions,
    ) -> Result<Vec<TagSet>> {
        self.series_file.retain();
        defer! {
            self.series_file.release();
        }

        let itr = self.measurement_series_by_expr_iter2(
            name,
            &opt.condition.as_ref().map(|c| Box::new(c.deref().clone())),
        )?;
        if itr.is_none() {
            return Ok(vec![]);
        }
        let mut itr = itr.unwrap();

        let mut dims = vec![];
        if !opt.dimensions.is_empty() {
            dims.clone_from(&opt.dimensions);
            dims.sort();
        }

        let mut tag_sets = HashMap::<String, TagSet>::with_capacity(64);

        let (mut series_n, mut max_series_n) = (0, 0);
        let db = self.database();

        if opt.max_series_n > 0 {
            max_series_n = opt.max_series_n;
        } else {
            max_series_n = (!0usize >> 1) as i64;
        }

        // The tag sets require a string for each series key in the set, The series
        // file formatted keys need to be parsed into models format. Since they will
        // end up as strings we can re-use an intermediate buffer for this process.

        let mut tags_buf = models::Tags::new(); // Buffer for tags. Tags are not needed outside of each loop iteration.
        for se in itr.by_ref() {
            if se.series_id == 0 {
                break;
            }

            // Skip if the series has been tombstoned.
            let key = sfile.series_key(se.series_id);
            if key.is_empty() {
                continue;
            }

            if series_n & 0x3fff == 0x3fff {
                // check every 16384 series if the query has been canceled
                // select! {
                //     recv(opt.interrupt.as_ref().unwrap().receiver()) -> _ => {
                //         let _ = itr.close();
                //         return Err(Error::Query { source: ql::query::executor::Error::QueryInterrupted });
                //     }
                //     default => {},
                // }
                if opt.interrupt.as_ref().unwrap().is_cancelled() {
                    let _ = itr.close();
                    return Err(Error::Query {
                        source: ql::query::executor::Error::QueryInterrupted,
                    });
                }
            }

            if series_n > max_series_n {
                let _ = itr.close();
                return Err(Error::StringErr {
                    reason: format!(
                        "max-select-series limit exceeded: ({}/{})",
                        series_n, opt.max_series_n
                    ),
                });
            }

            // NOTE - must not escape this loop iteration.
            (_, tags_buf) = match parse_series_key(&key) {
                Ok((name, tags)) => (name, tags),
                Err(e) => {
                    let _ = itr.close();
                    return Err(Error::SeriesFile { source: e });
                }
            };

            let mut tags_as_key = vec![];
            if !dims.is_empty() {
                tags_as_key = make_tags_key(&dims, &tags_buf);
            }

            let tag_set = if tag_sets.contains_key(to_str!(&tags_as_key)) {
                tag_sets.get_mut(to_str!(&tags_as_key)).unwrap()
            } else {
                tag_sets.insert(
                    to_string!(&tags_as_key),
                    TagSet::new(HashMap::new(), vec![], tags_as_key.clone()),
                );
                tag_sets.get_mut(to_str!(&tags_as_key)).unwrap()
            };

            // Associate the series and filter with the Tagset.
            let mut key_buf = vec![];
            key_buf = append_make_key(Some(&key_buf), name, &tags_buf);
            tag_set.add_series_keys(to_string!(&key_buf));
            // tag_set.ass_filter(to_string!(key_buf).unwrap(), se.expr);

            series_n += 1;
        }

        // Sort the series in each tag set.
        for (_, t) in tag_sets.iter_mut() {
            t.series_keys.sort();
        }

        // The tag_sets have been created, as a map of tag_sets. Just send
        // the values back as a slice, sorting for consistency.
        let mut sorted_tags_sets = vec![];
        for (_, v) in tag_sets {
            sorted_tags_sets.push(v);
        }
        sorted_tags_sets.sort_by(|a, b| a.key.cmp(&b.key));

        let _ = itr.close();

        Ok(sorted_tags_sets)
    }
}

/// TagSet is a fundamental concept within the query system. It represents a composite series,
/// composed of multiple individual series that share a set of tag attributes.

#[derive(Default, Clone)]
pub struct TagSet {
    pub tags: HashMap<String, String>,
    pub series_keys: Vec<String>,
    pub key: Vec<u8>,
}

impl TagSet {
    pub fn new(tags: HashMap<String, String>, series_keys: Vec<String>, key: Vec<u8>) -> Self {
        Self {
            tags,
            series_keys,
            key,
        }
    }

    pub fn len(&self) -> usize {
        self.series_keys.len()
    }

    pub fn add_series_keys(&mut self, key: String) {
        self.series_keys.push(key);
    }

    /// Reverses the order of series keys and filters in the TagSet.
    pub fn reverse(&mut self) {
        self.series_keys.reverse();
    }
}

pub fn limit_tag_sets(mut a: Vec<TagSet>, slimit: i64, soffset: i64) -> Vec<TagSet> {
    // Ignore if no limit or offset is specified.
    if slimit == 0 && soffset == 0 {
        return a;
    }

    // If offset is beyond the number of tag sets then return nil.
    if soffset > a.len() as i64 {
        return vec![];
    }

    // Clamp limit to the max number of tag sets.
    let slimit = if soffset + slimit > a.len() as i64 {
        a.len() as i64 - soffset
    } else {
        slimit
    };

    a.drain(soffset as usize..(soffset + slimit) as usize)
        .collect()
}

// new_index returns an instance of an index based on its format.
// If the path does not exist then the DefaultFormat is used.
pub fn new_index(
    _id: u64,
    database: String,
    path: &Path,
    _series_id_set: Arc<SeriesIDSet>,
    sfile: Arc<SeriesFile>,
    opt: &EngineOptions,
) -> Result<Index> {
    match fs::metadata(path) {
        Ok(_) => {}
        Err(e) => {
            if e.kind() != std::io::ErrorKind::NotFound {
                return Err(Error::IOError { source: e });
            }
        }
    }

    Ok(Index::new(
        sfile,
        database,
        path,
        opt.config.max_index_log_file_size,
        opt.config.series_id_set_cache_size,
    ))
}

pub fn must_open_index(
    id: u64,
    database: String,
    path: &Path,
    series_id_set: Arc<SeriesIDSet>,
    sfile: Arc<SeriesFile>,
    opt: &EngineOptions,
) -> Index {
    let mut idx = new_index(id, database, path, series_id_set, sfile, opt).unwrap();
    idx.open().unwrap();

    idx
}

// SeriesIDExprIterator is an iterator that attaches an associated expression.
struct SeriesIDExprIter {
    itr: FileSetSeriesIDIter,
    expr: ConditionalBinary,
}

impl SeriesIDExprIter {
    fn new(itr: Option<FileSetSeriesIDIter>, expr: ConditionalBinary) -> Option<Self> {
        if itr.is_none() {
            return None;
        }

        Some(SeriesIDExprIter {
            itr: itr.unwrap(),
            expr,
        })
    }

    fn close(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.itr.close()
    }

    /// Returns the next element in the iterator.
    fn next(&mut self) -> Option<SeriesIDElem> {
        if let Some(item) = self.itr.next() {
            // TODO: add expr in SeriesIDElem
            // item.expr = itr.expr

            return Some(item);
        }

        None
    }
}

impl SeriesIDIterator for SeriesIDExprIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        self.itr.close()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for SeriesIDExprIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        self.itr.next()
    }
}

/// Returns an iterator that only returns series which occur in both iterators.
/// If both series have associated expressions then they are combined together.
pub fn intersect_series_id_iters(
    itr0: Option<Box<dyn SeriesIDIterator>>,
    itr1: Option<Box<dyn SeriesIDIterator>>,
) -> Option<Box<dyn SeriesIDIterator>> {
    if itr0.is_none() || itr1.is_none() {
        if let Some(itr0) = itr0 {
            itr0.close();
        }
        if let Some(itr1) = itr1 {
            itr1.close();
        }
        return None;
    }

    // Create series id set, if available.
    let itrs = [itr0.unwrap(), itr1.unwrap()];
    if let Some(a) = new_series_id_set_iters2(&itrs) {
        let ss = a[0].series_id_set().and(&a[1].series_id_set());
        // `a` holds references to itr0/itr1 so itr0/itr1 should not be closed when `a` is still in use
        itrs[0].close();
        itrs[1].close();
        return Some(Box::new(new_series_id_set_iter(ss)));
    }

    Some(Box::new(SeriesIDIntersectIter {
        buf: [SeriesIDElem::default(), SeriesIDElem::default()],
        itrs,
    }))
}

// SeriesIDIntersectIter is an iterator that merges two iterators together.
struct SeriesIDIntersectIter {
    buf: [SeriesIDElem; 2],
    itrs: [Box<dyn SeriesIDIterator>; 2],
}

impl SeriesIDIterator for SeriesIDIntersectIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut err = Ok(());
        if let Err(e) = self.itrs[0].close() {
            if err.is_ok() {
                err = Err(e);
            }
        }

        if let Err(e) = self.itrs[1].close() {
            if err.is_ok() {
                err = Err(e);
            }
        }

        err
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for SeriesIDIntersectIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // Fill buffers.
            if self.buf[0].series_id == 0 {
                if let Some(n) = self.itrs[0].next() {
                    self.buf[0] = n;
                }
                return None;
            }
            if self.buf[1].series_id == 0 {
                if let Some(n) = self.itrs[1].next() {
                    self.buf[1] = n;
                }
                return None;
            }

            // Exit if either buffer is still empty.
            if self.buf[0].series_id == 0 || self.buf[1].series_id == 0 {
                return None;
            }

            // Skip if both series are not equal.
            let (a, b) = (self.buf[0].series_id, self.buf[1].series_id);
            if a < b {
                self.buf[0].series_id = 0;
                continue;
            } else if a > b {
                self.buf[1].series_id = 0;
                continue;
            }

            // Merge series together if equal.
            let mut elem = self.buf[0].clone();

            // Attach expression.
            let expr0 = &self.buf[0].expr;
            let expr1 = &self.buf[1].expr;
            if expr0.is_none() {
                elem.expr = expr1.clone();
            } else if expr1.is_none() {
                elem.expr = expr0.clone();
            } else {
                // TODO: implement me
                // elem.Expr = agilorql.Reduce(&agilorql.BinaryExpr{
                //     Op:  agilorql.AND,
                //     LHS: expr0,
                //     RHS: expr1,
                // }, nil)
            }

            (self.buf[0].series_id, self.buf[1].series_id) = (0, 0);
            return Some(elem);
        }
    }
}

/// Returns an iterator that only returns series which occur the first iterator
/// but not the second iterator.
pub fn difference_series_id_iters(
    itr0: Option<Box<dyn SeriesIDIterator>>,
    itr1: Option<Box<dyn SeriesIDIterator>>,
) -> Option<Box<dyn SeriesIDIterator>> {
    if itr0.is_none() && itr1.is_none() {
        return None;
    } else if itr1.is_none() {
        return itr0;
    } else if itr0.is_none() {
        itr1.unwrap().close();
        return None;
    }

    // Create series id set, if available.
    let itrs = [itr0.unwrap(), itr1.unwrap()];
    if let Some(a) = new_series_id_set_iters2(&itrs) {
        let ss = a[0].series_id_set().and_not(&a[1].series_id_set());
        // `a` holds references to itr0/itr1 so itr0/itr1 should not be closed when `a` is still in use
        itrs[0].close();
        itrs[1].close();
        return Some(Box::new(new_series_id_set_iter(ss)));
    }

    Some(Box::new(SeriesIDDifferenceIter {
        buf: [SeriesIDElem::default(), SeriesIDElem::default()],
        itrs,
    }))
}

// SeriesIDDifferenceIter is an iterator that merges two iterators together.
struct SeriesIDDifferenceIter {
    buf: [SeriesIDElem; 2],
    itrs: [Box<dyn SeriesIDIterator>; 2],
}

impl SeriesIDIterator for SeriesIDDifferenceIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut err = Ok(());
        if let Err(e) = self.itrs[0].close() {
            if err.is_ok() {
                err = Err(e);
            }
        }

        if let Err(e) = self.itrs[1].close() {
            if err.is_ok() {
                err = Err(e);
            }
        }

        err
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for SeriesIDDifferenceIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // Fill buffers.
            if self.buf[0].series_id == 0 {
                if let Some(n) = self.itrs[0].next() {
                    self.buf[0] = n;
                }
                return None;
            }
            if self.buf[1].series_id == 0 {
                if let Some(n) = self.itrs[1].next() {
                    self.buf[1] = n;
                }
                return None;
            }

            // Exit if first buffer is still empty.
            if self.buf[0].series_id == 0 {
                return None;
            } else if self.buf[1].series_id == 0 {
                let elem = self.buf[0].clone();
                self.buf[0].series_id = 0;
                return Some(elem);
            }

            // Return first series if it's less.
            // If second series is less then skip it.
            // If both series are equal then skip both.
            let (a, b) = (self.buf[0].series_id, self.buf[1].series_id);
            if a < b {
                let elem = self.buf[0].clone();
                self.buf[0].series_id = 0;
                return Some(elem);
            } else if a > b {
                self.buf[1].series_id = 0;
                continue;
            } else {
                (self.buf[0].series_id, self.buf[1].series_id) = (0, 0);
                continue;
            }
        }
    }
}

/// Returns an iterator that returns series from both both iterators.
/// If both series have associated expressions then they are combined together.
pub fn union_series_id_iters(
    itr0: Option<Box<dyn SeriesIDIterator>>,
    itr1: Option<Box<dyn SeriesIDIterator>>,
) -> Option<Box<dyn SeriesIDIterator>> {
    // Return other iterator if either one is nil.
    if itr0.is_none() {
        return itr1;
    }

    if itr1.is_none() {
        return itr0;
    }

    // Create series id set, if available.
    // let (itr0, itr1) = (itr0.unwrap(), itr1.unwrap());
    let itrs = [itr0.unwrap(), itr1.unwrap()];
    if let Some(a) = new_series_id_set_iters2(&itrs) {
        let ss = series_set::SeriesIDSet::new(&[]);
        ss.merge(&[&*a[0].series_id_set(), &*a[1].series_id_set()]);
        // `a` holds references to itr0/itr1 so itr0/itr1 should not be closed when `a` is still in use
        itrs[0].close();
        itrs[1].close();
        return Some(Box::new(new_series_id_set_iter(ss)));
    }

    Some(Box::new(SeriesIDUnionIter {
        buf: [SeriesIDElem::default(), SeriesIDElem::default()],
        itrs,
    }))
}

struct SeriesIDUnionIter {
    buf: [SeriesIDElem; 2],
    itrs: [Box<dyn SeriesIDIterator>; 2],
}

impl SeriesIDIterator for SeriesIDUnionIter {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut err = Ok(());
        if let Err(e) = self.itrs[0].close() {
            if err.is_ok() {
                err = Err(e);
            }
        }

        if let Err(e) = self.itrs[1].close() {
            if err.is_ok() {
                err = Err(e);
            }
        }

        err
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl Iterator for SeriesIDUnionIter {
    type Item = SeriesIDElem;

    fn next(&mut self) -> Option<Self::Item> {
        // Fill buffers.
        if self.buf[0].series_id == 0 {
            if let Some(n) = self.itrs[0].next() {
                self.buf[0] = n;
            }
            return None;
        }
        if self.buf[1].series_id == 0 {
            if let Some(n) = self.itrs[1].next() {
                self.buf[1] = n;
            }
            return None;
        }

        // Return non-zero or lesser series.
        let (a, b) = (self.buf[0].series_id, self.buf[1].series_id);
        if a == 0 && b == 0 {
            return None;
        } else if b == 0 || (a != 0 && a < b) {
            let elem = self.buf[0].clone();
            self.buf[0].series_id = 0;
            return Some(elem);
        } else if a == 0 || (b != 0 && a > b) {
            let elem = self.buf[1].clone();
            self.buf[1].series_id = 0;
            return Some(elem);
        }

        // Attach element.
        let mut elem = self.buf[0].clone();

        // Attach expression.
        let expr0 = &self.buf[0].expr;
        let expr1 = &self.buf[1].expr;
        if expr0.is_some() && expr1.is_some() {
            // TODO: implement me
            // elem.Expr = agilorql.Reduce(&agilorql.BinaryExpr{
            //     Op:  agilorql.OR,
            //     LHS: expr0,
            //     RHS: expr1,
            // }, nil)
        } else {
            elem.expr = None;
        }

        (self.buf[0].series_id, self.buf[1].series_id) = (0, 0);
        return Some(elem);
    }
}

/// SeriesPointIter SeriesIterator to an agilorql.Iterator.
pub struct SeriesPointIter {
    once: std::sync::Once,
    index_set: IndexSet,
    // mitr: Option<Box<dyn MeasurementIterator + Send + Sync>>,
    mitr: Option<MeasurementMergeIter>,
    keys: Vec<Vec<u8>>,
    opt: Arc<ql::query::iterator::IteratorOptions>,
    point: query_point::FloatPoint, // // reusable point
}

unsafe impl Sync for SeriesPointIter {}
unsafe impl Send for SeriesPointIter {}

impl SeriesPointIter {
    /// Returns a new instance of SeriesPointIter.
    pub fn new(
        index_set: IndexSet,
        opt: Arc<ql::query::iterator::IteratorOptions>,
    ) -> Result<Self> {
        // FIXME:
        // // Only equality operators are allowed.
        // agilorql.WalkFunc(opt.Condition, func(n agilorql.Node) {
        //     switch n := n.(type) {
        //     case *agilorql.BinaryExpr:
        //         switch n.Op {
        //         case agilorql.EQ, agilorql.NEQ, agilorql.EQREGEX, agilorql.NEQREGEX,
        //             agilorql.OR, agilorql.AND:
        //         default:
        //             err = errors.New("invalid tag comparison operator")
        //         }
        //     }
        // })
        // if err != nil {
        //     return nil, err
        // }

        let mitr = index_set.measurement_iter()?;
        Ok(Self {
            once: std::sync::Once::new(),
            index_set,
            mitr,
            keys: vec![],
            point: query_point::FloatPoint {
                aux: vec![Val::F64(0.0); opt.aux.len()],
                ..Default::default()
            },
            opt,
        })
    }

    fn read_series_keys(&mut self, name: &[u8]) -> Result<()> {
        let expr = self
            .opt
            .condition
            .as_ref()
            .map(|c| Box::new(c.deref().clone()));

        let mut sitr = self
            .index_set
            .measurement_series_by_expr_iter(name, &expr)?
            .unwrap();
        // defer! {
        //     sitr.close();
        // }

        // Slurp all series keys.
        self.keys.clear();
        let mut i = 0;
        while let Some(elem) = sitr.next() {
            i += 1;
            if elem.series_id == 0 {
                break;
            }

            // Periodically check for interrupt.
            if i & 0xFF == 0xFF {
                if let Some(interrupt) = &self.opt.interrupt {
                    if interrupt.is_cancelled() {
                        self.close();
                        sitr.close();
                        return Ok(());
                    }
                }
            }

            let key = self.index_set.series_file.series_key(elem.series_id);
            if key.is_empty() {
                continue;
            }

            self.keys.push(key);
        }

        // Sort keys.
        // Convert to keys and sort.
        self.keys.sort_by(|a, b| compare_series_keys(a, b).unwrap());
        sitr.close();
        Ok(())
    }
}

impl Iterator for SeriesPointIter {
    type Item = query_point::FloatPoint;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // Read series keys for next measurement if no more keys remaining.
            // Exit if there are no measurements remaining.
            if self.keys.is_empty() {
                match self.mitr.as_mut().unwrap().next() {
                    Some(m) => {
                        if let Err(e) = self.read_series_keys(&m) {
                            return None;
                        }
                    }
                    None => return None,
                }
                continue;
            }

            let (name, tags) = match parse_series_key(&self.keys[0]) {
                Ok((name, tags)) => (name, tags),
                Err(_) => return None,
            };

            // // TODO(edd): It seems to me like this authorisation check should be
            // // further down in the index. At this point we're going to be filtering
            // // series that have already been materialised in the LogFiles and
            // // IndexFiles.
            // if itr.opt.Authorizer != nil && !itr.opt.Authorizer.AuthorizeSeriesRead(itr.indexSet.Database(), name, tags) {
            //     continue
            // }

            // Convert to a key.
            let key = models::points::make_key(&name, &tags);

            // Write auxiliary fields.
            for (i, f) in self.opt.aux.iter().enumerate() {
                if f.name.as_str() == "key" {
                    self.point.aux[i] = Val::String(to_string!(key));
                }
            }
            // FIXME: we need reuse self.point
            return Some(self.point.clone());
        }
    }
}

impl QueryIterator for SeriesPointIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Float
    }

    fn stats(&self) -> query_iterator::IteratorStats {
        query_iterator::IteratorStats::default()
    }

    fn close(&mut self) {
        self.once.call_once(|| {
            if let Some(mitr) = &self.mitr {
                let _ = mitr.close();
            }
        });
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
        self
    }
}

pub trait MeasurementIterator: Iterator<Item = Vec<u8>> {
    fn close(&self) -> std::result::Result<(), Box<dyn std::error::Error>>;
}
