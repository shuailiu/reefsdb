use std::{
    any::Any,
    collections::HashMap,
    ops::{Deref, DerefMut},
    sync::Arc,
};

use common_util::runtime::global::spawn_blocking_global;
use models::points::{BoolValue, FloatValue, IntegerValue, StringValue, UnsignedValue, Val};
use parking_lot::Mutex;
use ql::{
    ats::{self, EvalValue},
    ir::{Expr, VarRefDataType},
    query::iterator::IteratorOptions,
};

use super::{
    key_cursor::KeyCursor,
    query_iterator::{
        self, BoolIterator, FloatIterator, IntegerIterator, QueryIterator, UnsignedIterator,
    },
    query_point,
};
use crate::{
    cursor::EOF,
    engine::{
        data_encoding::encoding_values::Values,
        tsm1::query_iterator::{
            BoolInterruptIter, BoolMergeIter, BoolSortedMergeIter, FloatInterruptIter,
            FloatMergeIter, FloatSortedMergeIter, IntegerInterruptIter, IntegerMergeIter,
            IntegerSortedMergeIter, StringInterruptIter, StringMergeIter, StringSortedMergeIter,
            UnsignedInterruptIter, UnsignedMergeIter, UnsignedSortedMergeIter,
        },
        vlog::key_cursor::VLogKeyCursor,
    },
};

/// STATS_BUFFER_COPY_INTERVAL_N is the number of points that are read before
/// copying the stats buffer to the iterator's stats field. This is used to
/// amortize the cost of using a mutex when updating stats.
const STATS_BUFFER_COPY_INTERVAL_N: i32 = 100;

fn val_to_eval_value(value: &Val) -> Option<EvalValue> {
    match value {
        Val::I64(value) => Some(EvalValue::I64(*value)),
        Val::U64(value) => Some(EvalValue::U64(*value)),
        Val::F64(value) => Some(EvalValue::F64(*value)),
        Val::Bool(value) => Some(EvalValue::Bool(*value)),
        Val::String(value) => Some(EvalValue::String(value.clone())),
        Val::Empty(_) => None,
    }
}

fn insert_main_value(
    values: &mut HashMap<String, EvalValue>,
    opt: &IteratorOptions,
    value: EvalValue,
) {
    if let Some(Expr::VarRef(var_ref)) = &opt.expr {
        values.insert(var_ref.name.as_str().to_string(), value);
    }
}

fn condition_matches(
    opt: &IteratorOptions,
    name: &str,
    tags: &query_point::Tags,
    time: i64,
    main_value: EvalValue,
    aux_values: &[Val],
) -> bool {
    let Some(condition) = &opt.condition else {
        return true;
    };

    let mut values = HashMap::new();
    values.insert("time".to_string(), EvalValue::I64(time));
    values.insert("name".to_string(), EvalValue::String(name.to_string()));
    values.insert("_name".to_string(), EvalValue::String(name.to_string()));

    for (key, value) in tags.key_values() {
        values.insert(key, EvalValue::String(value));
    }

    insert_main_value(&mut values, opt, main_value);

    for (var_ref, value) in opt.aux.iter().zip(aux_values.iter()) {
        if let Some(value) = val_to_eval_value(value) {
            values.insert(var_ref.name.as_str().to_string(), value);
        }
    }

    ats::eval_condition_bool(condition, &values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ql::ir::{
        ConditionalExpression, ConditionalOperator, Identifier, Literal, VarRef, binary_cond,
    };
    use std::collections::HashMap;

    fn var_ref(name: &str) -> VarRef {
        VarRef {
            name: Identifier::from(name),
            data_type: None,
        }
    }

    fn cond_var(name: &str) -> ConditionalExpression {
        ConditionalExpression::Expr(Box::new(Expr::VarRef(var_ref(name))))
    }

    fn cond_lit(literal: Literal) -> ConditionalExpression {
        ConditionalExpression::Expr(Box::new(Expr::Literal(literal)))
    }

    #[test]
    fn casts_iterator_condition_filters_selected_field_tags_aux_and_time() {
        let condition = binary_cond(
            binary_cond(
                binary_cond(
                    cond_var("host"),
                    ConditionalOperator::Eq,
                    cond_lit(Literal::String("host_1".to_string())),
                ),
                ConditionalOperator::And,
                binary_cond(
                    cond_var("usage"),
                    ConditionalOperator::Gt,
                    cond_lit(Literal::Integer(10)),
                ),
            ),
            ConditionalOperator::And,
            binary_cond(
                binary_cond(
                    cond_var("aux_field"),
                    ConditionalOperator::LtEq,
                    cond_lit(Literal::Unsigned(99)),
                ),
                ConditionalOperator::And,
                binary_cond(
                    cond_var("time"),
                    ConditionalOperator::Eq,
                    cond_lit(Literal::Integer(42)),
                ),
            ),
        );

        let opt = IteratorOptions {
            expr: Some(Expr::VarRef(var_ref("usage"))),
            aux: vec![var_ref("aux_field")],
            condition: Some(ql::ir::WhereClause::new(condition)),
            ..Default::default()
        };

        let tags =
            query_point::Tags::new(HashMap::from([("host".to_string(), "host_1".to_string())]));

        assert!(condition_matches(
            &opt,
            "cpu",
            &tags,
            42,
            EvalValue::I64(11),
            &[Val::U64(99)],
        ));

        assert!(!condition_matches(
            &opt,
            "cpu",
            &tags,
            42,
            EvalValue::I64(9),
            &[Val::U64(99)],
        ));
    }
}

// ////////////////////////////////////////////
// //////////// iterator.gen //////////////
// ////////////////////////////////////////////

pub enum Cursor {
    IntegerCursor(IntegerCursor),
    UnsignedCursor(UnsignedCursor),
    FloatCursor(FloatCursor),
    BoolCursor(BoolCursor),
    StringCursor(StringCursor),
}

unsafe impl Sync for Cursor {}
unsafe impl Send for Cursor {}

impl Cursor {
    fn close(&mut self) {
        match self {
            Cursor::IntegerCursor(c) => c.close(),
            Cursor::UnsignedCursor(c) => c.close(),
            Cursor::FloatCursor(c) => c.close(),
            Cursor::BoolCursor(c) => c.close(),
            Cursor::StringCursor(c) => c.close(),
        }
    }
}

impl Iterator for Cursor {
    type Item = (i64, Val);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Cursor::IntegerCursor(c) => c.next().map(|(t, v)| (t, Val::I64(v))),
            Cursor::UnsignedCursor(c) => c.next().map(|(t, v)| (t, Val::U64(v))),
            Cursor::FloatCursor(c) => c.next().map(|(t, v)| (t, Val::F64(v))),
            Cursor::BoolCursor(c) => c.next().map(|(t, v)| (t, Val::Bool(v))),
            Cursor::StringCursor(c) => c.next().map(|(t, v)| (t, Val::String(v))),
        }
    }
}

// CursorAt provides a bufferred cursor interface.
// This required for literal value cursors which don't have a time value.
pub trait CursorAt {
    fn close(&mut self);
    fn peek(&mut self) -> Option<(i64, Val)>;
    fn next_at(&mut self, seek: i64) -> Option<Val>;
}

// BufCursor implements a bufferred cursor.
pub struct BufCursor {
    cur: Option<Cursor>,
    buf: Buf,
    ascending: bool,
}

#[derive(Default)]
struct Buf {
    key: i64,
    value: Val,
    filled: bool,
}

impl BufCursor {
    pub fn new(cur: Option<Cursor>, ascending: bool) -> Self {
        Self {
            cur,
            buf: Buf::default(),
            ascending,
        }
    }

    /// Pushes k and v onto the buffer.
    pub fn unread(&mut self, k: i64, v: Val) {
        (self.buf.key, self.buf.value) = (k, v);
        self.buf.filled = true;
    }
}

impl Iterator for BufCursor {
    type Item = (i64, Val);

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.filled {
            let (k, v) = (self.buf.key, self.buf.value.clone());
            self.buf.filled = false;
            return Some((k, v));
        }
        self.cur.as_mut().unwrap().next()
    }
}

impl CursorAt for BufCursor {
    fn close(&mut self) {
        if let Some(cur) = self.cur.as_mut() {
            cur.close();
        }
        self.cur = None;
    }

    /// Reads next next key/value without removing them from the cursor.
    fn peek(&mut self) -> Option<(i64, Val)> {
        match self.next() {
            Some((k, v)) => {
                self.unread(k, v.clone());
                Some((k, v))
            }
            None => None,
        }
    }

    /// Returns the next value where key is equal to seek.
    /// Skips over any keys that are less than seek.
    /// If the key doesn't exist then a None value is returned instead.
    fn next_at(&mut self, seek: i64) -> Option<Val> {
        loop {
            let (k, v) = self.next()?;

            if k != EOF {
                if k == seek {
                    return Some(v);
                } else if self.ascending && k < seek {
                    continue;
                } else if !self.ascending && k > seek {
                    continue;
                }
                self.unread(k, v);
            }

            // Return `None` value for type.
            match self.cur.as_ref().unwrap() {
                Cursor::IntegerCursor(_)
                | Cursor::UnsignedCursor(_)
                | Cursor::FloatCursor(_)
                | Cursor::BoolCursor(_)
                | Cursor::StringCursor(_) => return None,
                _ => panic!("unreachable"),
            }
        }
    }
}

#[derive(Default)]
struct CursorCache {
    values: Values,
    pos: i64,
}

pub struct IntegerIter {
    cur: Option<IntegerCursor>,
    aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    opt: Arc<IteratorOptions>,

    point: query_point::IntegerPoint, // reusable buffer

    stats: Mutex<query_iterator::IteratorStats>,
    stats_buf: query_iterator::IteratorStats,
}

impl IntegerIter {
    pub fn new(
        name: String,
        tags: query_point::Tags,
        opt: Arc<IteratorOptions>,
        cur: Option<IntegerCursor>,
        aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    ) -> Self {
        let aux_len = aux.len();
        let stats = query_iterator::IteratorStats {
            series_n: 1,
            point_n: 0,
        };
        let mut itr = Self {
            cur,
            aux,
            opt,

            point: query_point::IntegerPoint {
                name,
                tags,
                ..Default::default()
            },
            stats: Mutex::new(stats.clone()),
            stats_buf: stats,
        };

        if aux_len > 0 {
            itr.point.aux = vec![Val::default(); aux_len];
        }
        itr
    }

    /// Copie from the itr stats buffer to the stats under lock.
    fn copy_stats(&self) {
        let mut stats = self.stats.lock();
        *stats = self.stats_buf.clone();
    }
}

impl query_iterator::QueryIterator for IntegerIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Integer
    }

    /// Returns stats on the points processed.
    fn stats(&self) -> query_iterator::IteratorStats {
        self.stats.lock().clone()
    }

    fn close(&mut self) {
        for c in &mut self.aux {
            c.close();
        }
        self.aux = vec![];

        if let Some(c) = &mut self.cur {
            c.close();
        }
        self.cur = None;
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::IntegerIterator for IntegerIter {
    fn next(&mut self) -> Option<query_point::IntegerPoint> {
        loop {
            let mut seek = EOF;

            if let Some(cur) = &mut self.cur {
                // Read from the main cursor if we have one.
                (self.point.time, self.point.value) = cur.next_integer();
                seek = self.point.time;
            } else {
                // Otherwise find lowest aux timestamp.
                for c in self.aux.iter_mut() {
                    if let Some((k, _)) = c.peek() {
                        if seek == EOF
                            || (self.opt.ascending && k < seek)
                            || (!self.opt.ascending && k > seek)
                        {
                            seek = k;
                        }
                    }
                }
                self.point.time = seek;
            }

            // Exit if we have no more points or we are outside our time range.
            if self.point.time == EOF
                || (self.opt.ascending && self.point.time > self.opt.end_time)
                || (!self.opt.ascending && self.point.time < self.opt.start_time)
            {
                self.copy_stats();
                return None;
            }

            // Read from each auxiliary cursor.
            for (i, _) in self.opt.aux.iter().enumerate() {
                self.point.aux[i] = match self.aux[i].next_at(seek) {
                    Some(val) => val,
                    None => Val::Empty(None),
                }
            }

            if !condition_matches(
                &self.opt,
                &self.point.name,
                &self.point.tags,
                self.point.time,
                EvalValue::I64(self.point.value),
                &self.point.aux,
            ) {
                continue;
            }

            // Track points returned.
            self.stats_buf.point_n += 1;

            // Copy buffer to stats periodically.
            if self.stats_buf.point_n % STATS_BUFFER_COPY_INTERVAL_N == 0 {
                self.copy_stats();
            }

            return Some(self.point.clone());
        }
    }
}

unsafe impl Sync for IntegerIter {}
unsafe impl Send for IntegerIter {}

pub enum IntegerCursor {
    IntegerAscendingCursor(IntegerAscendingCursor),
    IntegerDescendingCursor(IntegerDescendingCursor),
}

impl IntegerCursor {
    fn close(&mut self) {
        match self {
            IntegerCursor::IntegerAscendingCursor(c) => c.close(),
            IntegerCursor::IntegerDescendingCursor(c) => c.close(),
        }
    }

    pub fn next_integer(&mut self) -> (i64, i64) {
        match self {
            IntegerCursor::IntegerAscendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
            IntegerCursor::IntegerDescendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
        }
    }
}

impl Iterator for IntegerCursor {
    type Item = (i64, i64);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            IntegerCursor::IntegerAscendingCursor(c) => c.next(),
            IntegerCursor::IntegerDescendingCursor(c) => c.next(),
        }
    }
}

struct IntegerTSM {
    values: Vec<IntegerValue>,
    pos: i64,
    key_cursor: Option<KeyCursor>,
}

struct IntegerVLog {
    values: Vec<IntegerValue>,
    pos: i64,
    key_cursor: Option<VLogKeyCursor>,
}

pub struct IntegerAscendingCursor {
    cache: CursorCache,
    tsm: IntegerTSM,
    vlog_enabled: bool,
    vlog: IntegerVLog,
}

impl IntegerAscendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = IntegerTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = IntegerVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = IntegerAscendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c
            .cache
            .values
            .binary_search_by(|v| {
                if v.unix_nano() >= seek {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .or_else(|i| {
                // i is the insertion point
                if i < c.cache.values.len() {
                    Ok(i) // Return the index where seek could be inserted
                } else {
                    Err(i) // Handle case where seek is greater than all elements
                }
            }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_integer_block()
            .expect("IntegerAscendingCursor read integer block failed");
        c.tsm.pos = match c
            .tsm
            .values
            .binary_search_by(|v| {
                if v.unix_nano >= seek {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .or_else(|i| {
                // i is the insertion point
                if i < c.tsm.values.len() {
                    Ok(i) // Return the index where seek could be inserted
                } else {
                    Err(i) // Handle case where seek is greater than all elements
                }
            }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_integer_block()
                .expect("IntegerAscendingCursor read vlog integer block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, i64) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.integer_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, i64) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, i64) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return;
        }

        self.cache.pos += 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos += 1;
        if self.tsm.pos >= self.tsm.values.len() as i64 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_integer_block()
                .expect("IntegerAscendingCursor read integer block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = 0;
        }
    }

    /// Returns the next value from the VLog files.
    fn next_vlog(&mut self) {
        self.vlog.pos += 1;
        if self.vlog.pos >= self.vlog.values.len() as i64 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_integer_block()
                .expect("IntegerAscendingCursor read vlog integer block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = 0;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, i64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, 0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey < tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered VLog key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, i64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, 0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey && vkey == tkey {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey < tkey || tkey == EOF) && (ckey < vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in VLog.
        if tkey != EOF && (tkey < vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for IntegerAscendingCursor {
    type Item = (i64, i64);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct IntegerDescendingCursor {
    cache: CursorCache,
    tsm: IntegerTSM,
    vlog_enabled: bool,
    vlog: IntegerVLog,
}

impl IntegerDescendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = IntegerTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = IntegerVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = IntegerDescendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c.cache.values.binary_search_by(|v| {
            if v.unix_nano() >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        let (t, _) = c.peek_cache();
        if t != seek {
            c.cache.pos -= 1;
        }

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_integer_block()
            .expect("IntegerDescendingCursor read integer block failed");
        c.tsm.pos = match c.tsm.values.binary_search_by(|v| {
            if v.unix_nano >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        let (t, _) = c.peek_tsm();
        if t != seek {
            c.tsm.pos -= 1;
        }

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_integer_block()
                .expect("IntegerAscendingCursor read vlog integer block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };

            let (t, _) = c.peek_vlog();
            if t != seek {
                c.vlog.pos -= 1;
            }
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, i64) {
        if self.cache.pos < 0 || self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.integer_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, i64) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Returns the current time/value from tsm.
    fn peek_vlog(&self) -> (i64, i64) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos < 0 {
            return;
        }

        self.cache.pos -= 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos -= 1;
        if self.tsm.pos < 0 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_integer_block()
                .expect("IntegerDescendingCursor read integer block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = self.tsm.values.len() as i64 - 1;
        }
    }

    /// Returns the next value from the VLog files.
    fn next_vlog(&mut self) {
        self.vlog.pos -= 1;
        if self.vlog.pos < 0 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_integer_block()
                .expect("IntegerDescendingCursor read vlog integer block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = self.vlog.values.len() as i64 - 1;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, i64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, 0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey > tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, i64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, 0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey && (ckey == vkey) {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey > tkey || tkey == EOF) && (ckey > vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in VLog.
        if tkey != EOF && (tkey > vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for IntegerDescendingCursor {
    type Item = (i64, i64);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct UnsignedIter {
    cur: Option<UnsignedCursor>,
    aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    opt: Arc<IteratorOptions>,

    point: query_point::UnsignedPoint, // reusable buffer

    stats: Mutex<query_iterator::IteratorStats>,
    stats_buf: query_iterator::IteratorStats,
}

impl UnsignedIter {
    pub fn new(
        name: String,
        tags: query_point::Tags,
        opt: Arc<IteratorOptions>,
        cur: Option<UnsignedCursor>,
        aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    ) -> Self {
        let aux_len = aux.len();
        let stats = query_iterator::IteratorStats {
            series_n: 1,
            point_n: 0,
        };
        let mut itr = Self {
            cur,
            aux,
            opt,

            point: query_point::UnsignedPoint {
                name,
                tags,
                ..Default::default()
            },
            stats: Mutex::new(stats.clone()),
            stats_buf: stats,
        };

        if aux_len > 0 {
            itr.point.aux = vec![Val::default(); aux_len];
        }

        itr
    }

    /// Copie from the itr stats buffer to the stats under lock.
    fn copy_stats(&self) {
        let mut stats = self.stats.lock();
        *stats = self.stats_buf.clone();
    }
}

impl query_iterator::QueryIterator for UnsignedIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Unsigned
    }

    /// Returns stats on the points processed.
    fn stats(&self) -> query_iterator::IteratorStats {
        self.stats.lock().clone()
    }

    fn close(&mut self) {
        for c in &mut self.aux {
            c.close();
        }
        self.aux = vec![];

        if let Some(c) = &mut self.cur {
            c.close();
        }
        self.cur = None;
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::UnsignedIterator for UnsignedIter {
    fn next(&mut self) -> Option<query_point::UnsignedPoint> {
        loop {
            let mut seek = EOF;

            if let Some(cur) = &mut self.cur {
                // Read from the main cursor if we have one.
                (self.point.time, self.point.value) = cur.next_unsigned();
                seek = self.point.time;
            } else {
                // Otherwise find lowest aux timestamp.
                for c in self.aux.iter_mut() {
                    if let Some((k, _)) = c.peek() {
                        if seek == EOF
                            || (self.opt.ascending && k < seek)
                            || (!self.opt.ascending && k > seek)
                        {
                            seek = k;
                        }
                    }
                }
                self.point.time = seek;
            }

            // Exit if we have no more points or we are outside our time range.
            if self.point.time == EOF
                || (self.opt.ascending && self.point.time > self.opt.end_time)
                || (!self.opt.ascending && self.point.time < self.opt.start_time)
            {
                self.copy_stats();
                return None;
            }

            // Read from each auxiliary cursor.
            for (i, _) in self.opt.aux.iter().enumerate() {
                self.point.aux[i] = match self.aux[i].next_at(seek) {
                    Some(val) => val,
                    None => Val::Empty(None),
                }
            }

            if !condition_matches(
                &self.opt,
                &self.point.name,
                &self.point.tags,
                self.point.time,
                EvalValue::U64(self.point.value),
                &self.point.aux,
            ) {
                continue;
            }

            // Track points returned.
            self.stats_buf.point_n += 1;

            // Copy buffer to stats periodically.
            if self.stats_buf.point_n % STATS_BUFFER_COPY_INTERVAL_N == 0 {
                self.copy_stats();
            }

            return Some(self.point.clone());
        }
    }
}

unsafe impl Sync for UnsignedIter {}
unsafe impl Send for UnsignedIter {}

pub enum UnsignedCursor {
    UnsignedAscendingCursor(UnsignedAscendingCursor),
    UnsignedDescendingCursor(UnsignedDescendingCursor),
}

impl UnsignedCursor {
    fn close(&mut self) {
        match self {
            UnsignedCursor::UnsignedAscendingCursor(c) => c.close(),
            UnsignedCursor::UnsignedDescendingCursor(c) => c.close(),
        }
    }

    pub fn next_unsigned(&mut self) -> (i64, u64) {
        match self {
            UnsignedCursor::UnsignedAscendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
            UnsignedCursor::UnsignedDescendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
        }
    }
}

impl Iterator for UnsignedCursor {
    type Item = (i64, u64);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            UnsignedCursor::UnsignedAscendingCursor(c) => c.next(),
            UnsignedCursor::UnsignedDescendingCursor(c) => c.next(),
        }
    }
}

struct UnsignedTSM {
    values: Vec<UnsignedValue>,
    pos: i64,
    key_cursor: Option<KeyCursor>,
}

struct UnsignedVLog {
    values: Vec<UnsignedValue>,
    pos: i64,
    key_cursor: Option<VLogKeyCursor>,
}

pub struct UnsignedAscendingCursor {
    cache: CursorCache,
    tsm: UnsignedTSM,
    vlog_enabled: bool,
    vlog: UnsignedVLog,
}

impl UnsignedAscendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = UnsignedTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = UnsignedVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = UnsignedAscendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c
            .cache
            .values
            .binary_search_by(|v| {
                if v.unix_nano() >= seek {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .or_else(|i| {
                // i is the insertion point
                if i < c.cache.values.len() {
                    Ok(i) // Return the index where seek could be inserted
                } else {
                    Err(i) // Handle case where seek is greater than all elements
                }
            }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_unsigned_block()
            .expect("UnsignedAscendingCursor read unsigned block failed");
        c.tsm.pos = match c
            .tsm
            .values
            .binary_search_by(|v| {
                if v.unix_nano >= seek {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .or_else(|i| {
                // i is the insertion point
                if i < c.tsm.values.len() {
                    Ok(i) // Return the index where seek could be inserted
                } else {
                    Err(i) // Handle case where seek is greater than all elements
                }
            }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_unsigned_block()
                .expect("UnsignedAscendingCursor read vlog unsigned block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, u64) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.unsigned_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, u64) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, u64) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return;
        }

        self.cache.pos += 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos += 1;
        if self.tsm.pos >= self.tsm.values.len() as i64 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_unsigned_block()
                .expect("UnsignedAscendingCursor read unsigned block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = 0;
        }
    }

    /// Returns the next value from the VLog files.
    fn next_vlog(&mut self) {
        self.vlog.pos += 1;
        if self.vlog.pos >= self.vlog.values.len() as i64 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_unsigned_block()
                .expect("UnsignedAscendingCursor read vlog unsigned block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = 0;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, u64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, 0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey < tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, u64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, 0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey && (ckey == vkey) {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey < tkey || tkey == EOF) && (ckey < vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in VLog.
        if tkey != EOF && (tkey < vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for UnsignedAscendingCursor {
    type Item = (i64, u64);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct UnsignedDescendingCursor {
    cache: CursorCache,
    tsm: UnsignedTSM,
    vlog_enabled: bool,
    vlog: UnsignedVLog,
}

impl UnsignedDescendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = UnsignedTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = UnsignedVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = UnsignedDescendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c.cache.values.binary_search_by(|v| {
            if v.unix_nano() >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        let (t, _) = c.peek_cache();
        if t != seek {
            c.cache.pos -= 1;
        }

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_unsigned_block()
            .expect("UnsignedDescendingCursor read unsigned block failed");
        c.tsm.pos = match c.tsm.values.binary_search_by(|v| {
            if v.unix_nano >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        let (t, _) = c.peek_tsm();
        if t != seek {
            c.tsm.pos -= 1;
        }

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_unsigned_block()
                .expect("UnsignedAscendingCursor read vlog unsigned block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };

            let (t, _) = c.peek_vlog();
            if t != seek {
                c.vlog.pos -= 1;
            }
        }
        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, u64) {
        if self.cache.pos < 0 || self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.unsigned_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, u64) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, u64) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, 0);
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos < 0 {
            return;
        }

        self.cache.pos -= 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos -= 1;
        if self.tsm.pos < 0 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_unsigned_block()
                .expect("UnsignedDescendingCursor read unsigned block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = self.tsm.values.len() as i64 - 1;
        }
    }

    /// Returns the next value from the VLog files.
    fn next_vlog(&mut self) {
        self.vlog.pos -= 1;
        if self.vlog.pos < 0 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_unsigned_block()
                .expect("UnsignedDescendingCursor read unsigned vlog block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = self.vlog.values.len() as i64 - 1;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, u64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, 0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey > tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, u64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, 0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey && ckey == vkey {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey > tkey || tkey == EOF) && (ckey > vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in VLog.
        if tkey != EOF && (tkey > vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for UnsignedDescendingCursor {
    type Item = (i64, u64);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct FloatIter {
    cur: Option<FloatCursor>,
    aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    opt: Arc<IteratorOptions>,

    point: query_point::FloatPoint, // reusable buffer

    stats: Mutex<query_iterator::IteratorStats>,
    stats_buf: query_iterator::IteratorStats,
}

impl FloatIter {
    pub fn new(
        name: String,
        tags: query_point::Tags,
        opt: Arc<IteratorOptions>,
        cur: Option<FloatCursor>,
        aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    ) -> Self {
        let aux_len = aux.len();
        let stats = query_iterator::IteratorStats {
            series_n: 1,
            point_n: 0,
        };
        let mut itr = Self {
            cur,
            aux,
            opt,

            point: query_point::FloatPoint {
                name,
                tags,
                ..Default::default()
            },
            stats: Mutex::new(stats.clone()),
            stats_buf: stats,
        };

        if aux_len > 0 {
            itr.point.aux = vec![Val::default(); aux_len];
        }

        itr
    }

    /// Copie from the itr stats buffer to the stats under lock.
    fn copy_stats(&self) {
        let mut stats = self.stats.lock();
        *stats = self.stats_buf.clone();
    }
}

impl query_iterator::QueryIterator for FloatIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Float
    }

    /// Returns stats on the points processed.
    fn stats(&self) -> query_iterator::IteratorStats {
        self.stats.lock().clone()
    }

    fn close(&mut self) {
        for c in &mut self.aux {
            c.close();
        }
        self.aux = vec![];

        if let Some(c) = &mut self.cur {
            c.close();
        }
        self.cur = None;
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::FloatIterator for FloatIter {
    fn next(&mut self) -> Option<query_point::FloatPoint> {
        loop {
            let mut seek = EOF;

            if let Some(cur) = &mut self.cur {
                // Read from the main cursor if we have one.
                (self.point.time, self.point.value) = cur.next_float();
                seek = self.point.time;
            } else {
                // Otherwise find lowest aux timestamp.
                for c in self.aux.iter_mut() {
                    if let Some((k, _)) = c.peek() {
                        if seek == EOF
                            || (self.opt.ascending && k < seek)
                            || (!self.opt.ascending && k > seek)
                        {
                            seek = k;
                        }
                    }
                }
                self.point.time = seek;
            }

            // Exit if we have no more points or we are outside our time range.
            if self.point.time == EOF
                || (self.opt.ascending && self.point.time > self.opt.end_time)
                || (!self.opt.ascending && self.point.time < self.opt.start_time)
            {
                self.copy_stats();
                return None;
            }

            // Read from each auxiliary cursor.
            for (i, _) in self.opt.aux.iter().enumerate() {
                self.point.aux[i] = match self.aux[i].next_at(seek) {
                    Some(val) => val,
                    None => Val::Empty(None),
                }
            }

            if !condition_matches(
                &self.opt,
                &self.point.name,
                &self.point.tags,
                self.point.time,
                EvalValue::F64(self.point.value),
                &self.point.aux,
            ) {
                continue;
            }

            // Track points returned.
            self.stats_buf.point_n += 1;

            // Copy buffer to stats periodically.
            if self.stats_buf.point_n % STATS_BUFFER_COPY_INTERVAL_N == 0 {
                self.copy_stats();
            }

            return Some(self.point.clone());
        }
    }
}

unsafe impl Sync for FloatIter {}
unsafe impl Send for FloatIter {}

pub enum FloatCursor {
    FloatAscendingCursor(FloatAscendingCursor),
    FloatDescendingCursor(FloatDescendingCursor),
}

impl FloatCursor {
    fn close(&mut self) {
        match self {
            FloatCursor::FloatAscendingCursor(c) => c.close(),
            FloatCursor::FloatDescendingCursor(c) => c.close(),
        }
    }

    pub fn next_float(&mut self) -> (i64, f64) {
        match self {
            FloatCursor::FloatAscendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
            FloatCursor::FloatDescendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
        }
    }
}

impl Iterator for FloatCursor {
    type Item = (i64, f64);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            FloatCursor::FloatAscendingCursor(c) => c.next(),
            FloatCursor::FloatDescendingCursor(c) => c.next(),
        }
    }
}

struct FloatTSM {
    values: Vec<FloatValue>,
    pos: i64,
    key_cursor: Option<KeyCursor>,
}

struct FloatVLog {
    values: Vec<FloatValue>,
    pos: i64,
    key_cursor: Option<VLogKeyCursor>,
}

pub struct FloatAscendingCursor {
    cache: CursorCache,
    tsm: FloatTSM,
    vlog_enabled: bool,
    vlog: FloatVLog,
}

impl FloatAscendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = FloatTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = FloatVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = FloatAscendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };

        c.cache.values = cache_values;
        // FIXME: using binary search
        c.cache.pos = c
            .cache
            .values
            .iter()
            .position(|v| v.unix_nano() >= seek)
            .unwrap_or(c.cache.values.len()) as i64;

        // c.cache.pos = match c
        //     .cache
        //     .values
        //     .binary_search_by(|v| {
        //         if v.unix_nano() >= seek {
        //             std::cmp::Ordering::Greater
        //         } else {
        //             std::cmp::Ordering::Less
        //         }
        //     })
        //     .or_else(|i| {
        //         // i is the insertion point
        //         if i < c.cache.values.len() {
        //             Ok(i) // Return the index where seek could be inserted
        //         } else {
        //             Err(i) // Handle case where seek is greater than all elements
        //         }
        //     }) {
        //     Ok(pos) => pos as i64,
        //     Err(_) => c.cache.values.len() as i64,

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_float_block()
            .expect("FloatAscendingCursor read float block failed");
        // FIXME: using binary search
        c.tsm.pos = c
            .tsm
            .values
            .iter()
            .position(|v| v.unix_nano >= seek)
            .unwrap_or(c.tsm.values.len()) as i64;

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_float_block()
                .expect("FloatAscendingCursor read vlog float block failed");
            // FIXME: using binary search
            c.vlog.pos = c
                .vlog
                .values
                .iter()
                .position(|v| v.unix_nano >= seek)
                .unwrap_or(c.tsm.values.len()) as i64;
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, f64) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, 0.0);
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.float_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, f64) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, 0.0);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, f64) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, 0.0);
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return;
        }

        self.cache.pos += 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos += 1;
        if self.tsm.pos >= self.tsm.values.len() as i64 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_float_block()
                .expect("FloatAscendingCursor read float block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = 0;
        }
    }

    /// Returns the next value from the VLog.
    fn next_vlog(&mut self) {
        self.vlog.pos += 1;
        if self.vlog.pos >= self.vlog.values.len() as i64 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_float_block()
                .expect("FloatAscendingCursor read float vlog block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = 0;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, f64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, 0.0);
        }

        // Cache, tsm files files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey < tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, f64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, 0.0);
        }

        // Cache, tsm files and vlog files have the same key, cache takes precedence.
        if (ckey == tkey) && (ckey == vkey) {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file and VLog.
        if ckey != EOF && ((ckey < tkey || tkey == EOF) && (ckey < vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in VLog.
        if tkey != EOF && (tkey < vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for FloatAscendingCursor {
    type Item = (i64, f64);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct FloatDescendingCursor {
    cache: CursorCache,
    tsm: FloatTSM,
    vlog_enabled: bool,
    vlog: FloatVLog,
}

impl FloatDescendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = FloatTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = FloatVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = FloatDescendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c.cache.values.binary_search_by(|v| {
            if v.unix_nano() >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        let (t, _) = c.peek_cache();
        if t != seek {
            c.cache.pos -= 1;
        }

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_float_block()
            .expect("FloatDescendingCursor read float block failed");
        c.tsm.pos = match c.tsm.values.binary_search_by(|v| {
            if v.unix_nano >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        let (t, _) = c.peek_tsm();
        if t != seek {
            c.tsm.pos -= 1;
        }

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_float_block()
                .expect("FloatAscendingCursor read vlog float block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };

            let (t, _) = c.peek_vlog();
            if t != seek {
                c.vlog.pos -= 1;
            }
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, f64) {
        if self.cache.pos < 0 || self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, 0.0);
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.float_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, f64) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, 0.0);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, f64) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, 0.0);
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos < 0 {
            return;
        }

        self.cache.pos -= 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos -= 1;
        if self.tsm.pos < 0 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_float_block()
                .expect("FloatDescendingCursor read float block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = self.tsm.values.len() as i64 - 1;
        }
    }

    /// Returns the next value from the VLog files.
    fn next_vlog(&mut self) {
        self.vlog.pos -= 1;
        if self.vlog.pos < 0 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_float_block()
                .expect("FloatDescendingCursor read vlog float block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = self.vlog.values.len() as i64 - 1;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, f64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, 0.0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey > tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    /// Returns the next key/value for the cursor.
    fn next_value_with_vlog(&mut self) -> (i64, f64) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, 0.0);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey && (ckey == vkey) {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey > tkey || tkey == EOF) && (ckey > vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in cache.
        if tkey != EOF && (tkey > vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for FloatDescendingCursor {
    type Item = (i64, f64);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct BoolIter {
    cur: Option<BoolCursor>,
    aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    opt: Arc<IteratorOptions>,

    point: query_point::BoolPoint, // reusable buffer

    stats: Mutex<query_iterator::IteratorStats>,
    stats_buf: query_iterator::IteratorStats,
}

impl BoolIter {
    pub fn new(
        name: String,
        tags: query_point::Tags,
        opt: Arc<IteratorOptions>,
        cur: Option<BoolCursor>,
        aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    ) -> Self {
        let aux_len = aux.len();
        let stats = query_iterator::IteratorStats {
            series_n: 1,
            point_n: 0,
        };
        let mut itr = Self {
            cur,
            aux,
            opt,

            point: query_point::BoolPoint {
                name,
                tags,
                ..Default::default()
            },
            stats: Mutex::new(stats.clone()),
            stats_buf: stats,
        };

        if aux_len > 0 {
            itr.point.aux = vec![Val::default(); aux_len];
        }

        itr
    }

    /// Copie from the itr stats buffer to the stats under lock.
    fn copy_stats(&self) {
        let mut stats = self.stats.lock();
        *stats = self.stats_buf.clone();
    }
}

impl query_iterator::QueryIterator for BoolIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Boolean
    }

    /// Returns stats on the points processed.
    fn stats(&self) -> query_iterator::IteratorStats {
        self.stats.lock().clone()
    }

    fn close(&mut self) {
        for c in &mut self.aux {
            c.close();
        }
        self.aux = vec![];

        if let Some(c) = &mut self.cur {
            c.close();
        }
        self.cur = None;
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::BoolIterator for BoolIter {
    fn next(&mut self) -> Option<query_point::BoolPoint> {
        loop {
            let mut seek = EOF;

            if let Some(cur) = &mut self.cur {
                // Read from the main cursor if we have one.
                (self.point.time, self.point.value) = cur.next_bool();
                seek = self.point.time;
            } else {
                // Otherwise find lowest aux timestamp.
                for c in self.aux.iter_mut() {
                    if let Some((k, _)) = c.peek() {
                        if seek == EOF
                            || (self.opt.ascending && k < seek)
                            || (!self.opt.ascending && k > seek)
                        {
                            seek = k;
                        }
                    }
                }
                self.point.time = seek;
            }

            // Exit if we have no more points or we are outside our time range.
            if self.point.time == EOF
                || (self.opt.ascending && self.point.time > self.opt.end_time)
                || (!self.opt.ascending && self.point.time < self.opt.start_time)
            {
                self.copy_stats();
                return None;
            }

            // Read from each auxiliary cursor.
            for (i, _) in self.opt.aux.iter().enumerate() {
                self.point.aux[i] = match self.aux[i].next_at(seek) {
                    Some(val) => val,
                    None => Val::Empty(None),
                }
            }

            if !condition_matches(
                &self.opt,
                &self.point.name,
                &self.point.tags,
                self.point.time,
                EvalValue::Bool(self.point.value),
                &self.point.aux,
            ) {
                continue;
            }

            // Track points returned.
            self.stats_buf.point_n += 1;

            // Copy buffer to stats periodically.
            if self.stats_buf.point_n % STATS_BUFFER_COPY_INTERVAL_N == 0 {
                self.copy_stats();
            }

            return Some(self.point.clone());
        }
    }
}

unsafe impl Sync for BoolIter {}
unsafe impl Send for BoolIter {}

pub enum BoolCursor {
    BoolAscendingCursor(BoolAscendingCursor),
    BoolDescendingCursor(BoolDescendingCursor),
}

impl BoolCursor {
    fn close(&mut self) {
        match self {
            BoolCursor::BoolAscendingCursor(c) => c.close(),
            BoolCursor::BoolDescendingCursor(c) => c.close(),
        }
    }

    pub fn next_bool(&mut self) -> (i64, bool) {
        match self {
            BoolCursor::BoolAscendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
            BoolCursor::BoolDescendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
        }
    }
}

impl Iterator for BoolCursor {
    type Item = (i64, bool);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            BoolCursor::BoolAscendingCursor(c) => c.next(),
            BoolCursor::BoolDescendingCursor(c) => c.next(),
        }
    }
}
struct BoolTSM {
    values: Vec<BoolValue>,
    pos: i64,
    key_cursor: Option<KeyCursor>,
}

struct BoolVLog {
    values: Vec<BoolValue>,
    pos: i64,
    key_cursor: Option<VLogKeyCursor>,
}

pub struct BoolAscendingCursor {
    cache: CursorCache,
    tsm: BoolTSM,
    vlog_enabled: bool,
    vlog: BoolVLog,
}

impl BoolAscendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = BoolTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = BoolVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = BoolAscendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c
            .cache
            .values
            .binary_search_by(|v| {
                if v.unix_nano() >= seek {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .or_else(|i| {
                // i is the insertion point
                if i < c.cache.values.len() {
                    Ok(i) // Return the index where seek could be inserted
                } else {
                    Err(i) // Handle case where seek is greater than all elements
                }
            }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_bool_block()
            .expect("BoolAscendingCursor read bool block failed");
        c.tsm.pos = match c
            .tsm
            .values
            .binary_search_by(|v| {
                if v.unix_nano >= seek {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .or_else(|i| {
                // i is the insertion point
                if i < c.tsm.values.len() {
                    Ok(i) // Return the index where seek could be inserted
                } else {
                    Err(i) // Handle case where seek is greater than all elements
                }
            }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_bool_block()
                .expect("BoolAscendingCursor read vlog bool block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, bool) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, false);
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.bool_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, bool) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, false);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, bool) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, false);
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return;
        }

        self.cache.pos += 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos += 1;
        if self.tsm.pos >= self.tsm.values.len() as i64 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_bool_block()
                .expect("BoolAscendingCursor read bool block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = 0;
        }
    }

    /// Returns the next value from the TSM files.
    fn next_vlog(&mut self) {
        self.vlog.pos += 1;
        if self.vlog.pos >= self.vlog.values.len() as i64 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_bool_block()
                .expect("BoolAscendingCursor read vlog bool block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = 0;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, bool) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, false);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey < tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, bool) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, false);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey && ckey == vkey {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey < tkey || tkey == EOF) && (ckey < vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in vlog.
        if tkey != EOF && (tkey < vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for BoolAscendingCursor {
    type Item = (i64, bool);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct BoolDescendingCursor {
    cache: CursorCache,
    tsm: BoolTSM,
    vlog_enabled: bool,
    vlog: BoolVLog,
}

impl BoolDescendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = BoolTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = BoolVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = BoolDescendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c.cache.values.binary_search_by(|v| {
            if v.unix_nano() >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        let (t, _) = c.peek_cache();
        if t != seek {
            c.cache.pos -= 1;
        }

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_bool_block()
            .expect("BoolDescendingCursor read bool block failed");
        c.tsm.pos = match c.tsm.values.binary_search_by(|v| {
            if v.unix_nano >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        let (t, _) = c.peek_tsm();
        if t != seek {
            c.tsm.pos -= 1;
        }

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_bool_block()
                .expect("BoolAscendingCursor read vlog bool block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };

            let (t, _) = c.peek_vlog();
            if t != seek {
                c.vlog.pos -= 1;
            }
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, bool) {
        if self.cache.pos < 0 || self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, false);
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.bool_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, bool) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, false);
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, bool) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, false);
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value)
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos < 0 {
            return;
        }

        self.cache.pos -= 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos -= 1;
        if self.tsm.pos < 0 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_bool_block()
                .expect("BoolDescendingCursor read bool block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = self.tsm.values.len() as i64 - 1;
        }
    }

    /// Returns the next value from the TSM files.
    fn next_vlog(&mut self) {
        self.vlog.pos -= 1;
        if self.vlog.pos < 0 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_bool_block()
                .expect("BoolDescendingCursor read vlog bool block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = self.vlog.values.len() as i64 - 1;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, bool) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, false);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey > tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, bool) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, false);
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if (ckey == tkey) && (ckey == vkey) {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey > tkey || tkey == EOF) && (ckey > vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in VLog.
        if tkey != EOF && (tkey > vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for BoolDescendingCursor {
    type Item = (i64, bool);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct StringIter {
    cur: Option<StringCursor>,
    aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    opt: Arc<IteratorOptions>,

    point: query_point::StringPoint, // reusable buffer

    stats: Mutex<query_iterator::IteratorStats>,
    stats_buf: query_iterator::IteratorStats,
}

impl StringIter {
    pub fn new(
        name: String,
        tags: query_point::Tags,
        opt: Arc<IteratorOptions>,
        cur: Option<StringCursor>,
        aux: Vec<Box<dyn CursorAt + Sync + Send>>,
    ) -> Self {
        let aux_len = aux.len();
        let stats = query_iterator::IteratorStats {
            series_n: 1,
            point_n: 0,
        };
        let mut itr = Self {
            cur,
            aux,
            opt,

            point: query_point::StringPoint {
                name,
                tags,
                ..Default::default()
            },
            stats: Mutex::new(stats.clone()),
            stats_buf: stats,
        };

        if aux_len > 0 {
            itr.point.aux = vec![Val::default(); aux_len];
        }

        itr
    }

    /// Copie from the itr stats buffer to the stats under lock.
    fn copy_stats(&self) {
        let mut stats = self.stats.lock();
        *stats = self.stats_buf.clone();
    }
}

impl query_iterator::QueryIterator for StringIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::String
    }

    /// Returns stats on the points processed.
    fn stats(&self) -> query_iterator::IteratorStats {
        self.stats.lock().clone()
    }

    fn close(&mut self) {
        for c in &mut self.aux {
            c.close();
        }
        self.aux = vec![];

        if let Some(c) = &mut self.cur {
            c.close();
        }
        self.cur = None;
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::StringIterator for StringIter {
    fn next(&mut self) -> Option<query_point::StringPoint> {
        loop {
            let mut seek = EOF;

            if let Some(cur) = &mut self.cur {
                // Read from the main cursor if we have one.
                (self.point.time, self.point.value) = cur.next_string();
                seek = self.point.time;
            } else {
                // Otherwise find lowest aux timestamp.
                for c in self.aux.iter_mut() {
                    if let Some((k, _)) = c.peek() {
                        if seek == EOF
                            || (self.opt.ascending && k < seek)
                            || (!self.opt.ascending && k > seek)
                        {
                            seek = k;
                        }
                    }
                }
                self.point.time = seek;
            }

            // Exit if we have no more points or we are outside our time range.
            if self.point.time == EOF
                || (self.opt.ascending && self.point.time > self.opt.end_time)
                || (!self.opt.ascending && self.point.time < self.opt.start_time)
            {
                self.copy_stats();
                return None;
            }

            // Read from each auxiliary cursor.
            for (i, _) in self.opt.aux.iter().enumerate() {
                self.point.aux[i] = match self.aux[i].next_at(seek) {
                    Some(val) => val,
                    None => Val::Empty(None),
                }
            }

            if !condition_matches(
                &self.opt,
                &self.point.name,
                &self.point.tags,
                self.point.time,
                EvalValue::String(self.point.value.clone()),
                &self.point.aux,
            ) {
                continue;
            }

            // Track points returned.
            self.stats_buf.point_n += 1;

            // Copy buffer to stats periodically.
            if self.stats_buf.point_n % STATS_BUFFER_COPY_INTERVAL_N == 0 {
                self.copy_stats();
            }

            return Some(self.point.clone());
        }
    }
}

unsafe impl Sync for StringIter {}
unsafe impl Send for StringIter {}

pub enum StringCursor {
    StringAscendingCursor(StringAscendingCursor),
    StringDescendingCursor(StringDescendingCursor),
}

impl StringCursor {
    fn close(&mut self) {
        match self {
            StringCursor::StringAscendingCursor(c) => c.close(),
            StringCursor::StringDescendingCursor(c) => c.close(),
        }
    }

    pub fn next_string(&mut self) -> (i64, String) {
        match self {
            StringCursor::StringAscendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
            StringCursor::StringDescendingCursor(c) => {
                if c.vlog_enabled {
                    c.next_value_with_vlog()
                } else {
                    c.next_value()
                }
            }
        }
    }
}

impl Iterator for StringCursor {
    type Item = (i64, String);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            StringCursor::StringAscendingCursor(c) => c.next(),
            StringCursor::StringDescendingCursor(c) => c.next(),
        }
    }
}

struct StringTSM {
    values: Vec<StringValue>,
    pos: i64,
    key_cursor: Option<KeyCursor>,
}

struct StringVLog {
    values: Vec<StringValue>,
    pos: i64,
    key_cursor: Option<VLogKeyCursor>,
}

pub struct StringAscendingCursor {
    cache: CursorCache,
    tsm: StringTSM,
    vlog_enabled: bool,
    vlog: StringVLog,
}

impl StringAscendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = StringTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = StringVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = StringAscendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c
            .cache
            .values
            .binary_search_by(|v| {
                if v.unix_nano() >= seek {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .or_else(|i| {
                // i is the insertion point
                if i < c.cache.values.len() {
                    Ok(i) // Return the index where seek could be inserted
                } else {
                    Err(i) // Handle case where seek is greater than all elements
                }
            }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_string_block()
            .expect("StringAscendingCursor read string block failed");
        c.tsm.pos = match c
            .tsm
            .values
            .binary_search_by(|v| {
                if v.unix_nano >= seek {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            })
            .or_else(|i| {
                // i is the insertion point
                if i < c.tsm.values.len() {
                    Ok(i) // Return the index where seek could be inserted
                } else {
                    Err(i) // Handle case where seek is greater than all elements
                }
            }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_string_block()
                .expect("StringAscendingCursor read vlog string block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, String) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, String::new());
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.string_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, String) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, String::new());
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value.clone())
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, String) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, String::new());
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value.clone())
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos >= self.cache.values.len() as i64 {
            return;
        }

        self.cache.pos += 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos += 1;
        if self.tsm.pos >= self.tsm.values.len() as i64 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_string_block()
                .expect("StringAscendingCursor read string block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = 0;
        }
    }

    /// Returns the next value from the TSM files.
    fn next_vlog(&mut self) {
        self.vlog.pos += 1;
        if self.vlog.pos >= self.vlog.values.len() as i64 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_string_block()
                .expect("StringAscendingCursor read vlog string block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = 0;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, String) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, String::new());
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey < tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, String) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, String::new());
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey && ckey == vkey {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey < tkey || tkey == EOF) && (ckey < vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in VLog.
        if tkey != EOF && (tkey < vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for StringAscendingCursor {
    type Item = (i64, String);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct StringDescendingCursor {
    cache: CursorCache,
    tsm: StringTSM,
    vlog_enabled: bool,
    vlog: StringVLog,
}

impl StringDescendingCursor {
    pub fn new(
        vlog_enabled: bool,
        seek: i64,
        cache_values: Values,
        tsm_key_cursor: KeyCursor,
        vlog_key_cursor: Option<VLogKeyCursor>,
    ) -> Self {
        let tsm = StringTSM {
            values: vec![],
            pos: 0,
            key_cursor: Some(tsm_key_cursor),
        };
        let vlog = StringVLog {
            values: vec![],
            pos: 0,
            key_cursor: vlog_key_cursor,
        };
        let mut c = StringDescendingCursor {
            cache: CursorCache::default(),
            tsm,
            vlog_enabled,
            vlog,
        };
        c.cache.values = cache_values;
        c.cache.pos = match c.cache.values.binary_search_by(|v| {
            if v.unix_nano() >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.cache.values.len() as i64,
        };

        let (t, _) = c.peek_cache();
        if t != seek {
            c.cache.pos -= 1;
        }

        c.tsm.values = c
            .tsm
            .key_cursor
            .as_mut()
            .unwrap()
            .read_string_block()
            .expect("StringDescendingCursor read string block failed");
        c.tsm.pos = match c.tsm.values.binary_search_by(|v| {
            if v.unix_nano >= seek {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }) {
            Ok(pos) => pos as i64,
            Err(_) => c.tsm.values.len() as i64,
        };

        let (t, _) = c.peek_tsm();
        if t != seek {
            c.tsm.pos -= 1;
        }

        if vlog_enabled {
            c.vlog.values = c
                .vlog
                .key_cursor
                .as_mut()
                .unwrap()
                .read_string_block()
                .expect("StringAscendingCursor read vlog string block failed");

            c.vlog.pos = match c
                .vlog
                .values
                .binary_search_by(|v| {
                    if v.unix_nano >= seek {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    }
                })
                .or_else(|i| {
                    // i is the insertion point
                    if i < c.vlog.values.len() {
                        Ok(i) // Return the index where seek could be inserted
                    } else {
                        Err(i) // Handle case where seek is greater than all elements
                    }
                }) {
                Ok(pos) => pos as i64,
                Err(_) => c.vlog.values.len() as i64,
            };

            let (t, _) = c.peek_vlog();
            if t != seek {
                c.vlog.pos -= 1;
            }
        }

        c
    }

    /// Returns the current time/value from the cache.
    fn peek_cache(&self) -> (i64, String) {
        if self.cache.pos < 0 || self.cache.pos >= self.cache.values.len() as i64 {
            return (EOF, String::new());
        }

        let item = &self.cache.values[self.cache.pos as usize];
        (item.unix_nano(), item.string_value().unwrap())
    }

    /// Returns the current time/value from tsm.
    fn peek_tsm(&self) -> (i64, String) {
        if self.tsm.pos < 0 || self.tsm.pos >= self.tsm.values.len() as i64 {
            return (EOF, String::new());
        }

        let item = &self.tsm.values[self.tsm.pos as usize];
        (item.unix_nano, item.value.clone())
    }

    /// Returns the current time/value from vlog.
    fn peek_vlog(&self) -> (i64, String) {
        if self.vlog.pos < 0 || self.vlog.pos >= self.vlog.values.len() as i64 {
            return (EOF, String::new());
        }

        let item = &self.vlog.values[self.vlog.pos as usize];
        (item.unix_nano, item.value.clone())
    }

    /// Close the cursor and any dependent cursors.
    fn close(&mut self) {
        if let Some(c) = &mut self.tsm.key_cursor {
            c.close();
        } else {
            return;
        }

        if let Some(c) = &mut self.vlog.key_cursor {
            c.close();
        } else {
            return;
        }

        self.tsm.key_cursor = None;
        self.cache.values = Values(vec![]);
        self.tsm.values = vec![];

        self.vlog.key_cursor = None;
        self.vlog.values = vec![];
    }

    /// Returns the next value from the cache.
    fn next_cache(&mut self) {
        if self.cache.pos < 0 {
            return;
        }

        self.cache.pos -= 1;
    }

    /// Returns the next value from the TSM files.
    fn next_tsm(&mut self) {
        self.tsm.pos -= 1;
        if self.tsm.pos < 0 {
            let key_cursor = self.tsm.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.tsm.values = key_cursor
                .read_string_block()
                .expect("StringDescendingCursor read string block failed");
            if self.tsm.values.is_empty() {
                return;
            }
            self.tsm.pos = self.tsm.values.len() as i64 - 1;
        }
    }

    /// Returns the next value from the VLog files.
    fn next_vlog(&mut self) {
        self.vlog.pos -= 1;
        if self.vlog.pos < 0 {
            let key_cursor = self.vlog.key_cursor.as_mut().unwrap();
            key_cursor.next();
            self.vlog.values = key_cursor
                .read_string_block()
                .expect("StringDescendingCursor read vlog string block failed");
            if self.vlog.values.is_empty() {
                return;
            }
            self.vlog.pos = self.vlog.values.len() as i64 - 1;
        }
    }

    /// Returns the next key/value for the cursor.
    fn next_value(&mut self) -> (i64, String) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF {
            return (EOF, String::new());
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey {
            self.next_cache();
            self.next_tsm();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && (ckey > tkey || tkey == EOF) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in Cache.
        self.next_tsm();
        (tkey, tvalue)
    }

    fn next_value_with_vlog(&mut self) -> (i64, String) {
        let (ckey, cvalue) = self.peek_cache();
        let (tkey, tvalue) = self.peek_tsm();
        let (vkey, vvalue) = self.peek_vlog();

        // No more data in cache or in TSM files.
        if ckey == EOF && tkey == EOF && vkey == EOF {
            return (EOF, String::new());
        }

        // Both cache and tsm files have the same key, cache takes precedence.
        if ckey == tkey && ckey == vkey {
            self.next_cache();
            self.next_tsm();
            self.next_vlog();
            return (ckey, cvalue);
        }

        // Buffered cache key precedes that in TSM file.
        if ckey != EOF && ((ckey > tkey || tkey == EOF) && (ckey > vkey || vkey == EOF)) {
            self.next_cache();
            return (ckey, cvalue);
        }

        // Buffered TSM key precedes that in VLog.
        if tkey != EOF && (tkey > vkey || vkey == EOF) {
            self.next_tsm();
            return (tkey, tvalue);
        }

        // Buffered VLog key precedes that in TSM.
        self.next_vlog();

        (vkey, vvalue)
    }
}

impl Iterator for StringDescendingCursor {
    type Item = (i64, String);

    fn next(&mut self) -> Option<Self::Item> {
        let (t, v) = if self.vlog_enabled {
            self.next_value_with_vlog()
        } else {
            self.next_value()
        };

        if t == EOF { None } else { Some((t, v)) }
    }
}

pub struct LiteralValueCursor {
    value: Val,
}

impl LiteralValueCursor {
    pub fn new(value: Val) -> Self {
        Self { value }
    }

    pub fn next(&mut self) -> (i64, Val) {
        (EOF, self.value.clone())
    }
}

impl Default for LiteralValueCursor {
    fn default() -> Self {
        Self {
            value: Val::Empty(None),
        }
    }
}

impl CursorAt for LiteralValueCursor {
    fn close(&mut self) {}

    fn peek(&mut self) -> Option<(i64, Val)> {
        // (EOF, self.value.clone())
        None
    }

    fn next_at(&mut self, seek: i64) -> Option<Val> {
        Some(self.value.clone())
    }
}

#[derive(Default)]
pub struct NoneIntegerLiteralValueCursor(LiteralValueCursor);

impl NoneIntegerLiteralValueCursor {
    pub fn new(value: Val) -> Self {
        NoneIntegerLiteralValueCursor(LiteralValueCursor::new(value))
    }
}

impl CursorAt for NoneIntegerLiteralValueCursor {
    fn close(&mut self) {}

    fn peek(&mut self) -> Option<(i64, Val)> {
        // (EOF, self.value.clone())
        None
    }

    fn next_at(&mut self, seek: i64) -> Option<Val> {
        Some(self.value.clone())
    }
}

impl Deref for NoneIntegerLiteralValueCursor {
    type Target = LiteralValueCursor;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for NoneIntegerLiteralValueCursor {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[derive(Default)]
pub struct NoneUnsignedLiteralValueCursor(LiteralValueCursor);

impl NoneUnsignedLiteralValueCursor {
    pub fn new(value: Val) -> Self {
        NoneUnsignedLiteralValueCursor(LiteralValueCursor::new(value))
    }
}

impl CursorAt for NoneUnsignedLiteralValueCursor {
    fn close(&mut self) {}

    fn peek(&mut self) -> Option<(i64, Val)> {
        // (EOF, self.value.clone())
        None
    }

    fn next_at(&mut self, seek: i64) -> Option<Val> {
        Some(self.value.clone())
    }
}

impl Deref for NoneUnsignedLiteralValueCursor {
    type Target = LiteralValueCursor;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for NoneUnsignedLiteralValueCursor {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[derive(Default)]
pub struct NoneFloatLiteralValueCursor(LiteralValueCursor);

impl NoneFloatLiteralValueCursor {
    pub fn new(value: Val) -> Self {
        NoneFloatLiteralValueCursor(LiteralValueCursor::new(value))
    }
}

impl CursorAt for NoneFloatLiteralValueCursor {
    fn close(&mut self) {}

    fn peek(&mut self) -> Option<(i64, Val)> {
        // (EOF, self.value.clone())
        None
    }

    fn next_at(&mut self, seek: i64) -> Option<Val> {
        Some(self.value.clone())
    }
}

impl Deref for NoneFloatLiteralValueCursor {
    type Target = LiteralValueCursor;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for NoneFloatLiteralValueCursor {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[derive(Default)]
pub struct NoneBoolLiteralValueCursor(LiteralValueCursor);

impl NoneBoolLiteralValueCursor {
    pub fn new(value: Val) -> Self {
        NoneBoolLiteralValueCursor(LiteralValueCursor::new(value))
    }
}

impl CursorAt for NoneBoolLiteralValueCursor {
    fn close(&mut self) {}

    fn peek(&mut self) -> Option<(i64, Val)> {
        // (EOF, self.value.clone())
        None
    }

    fn next_at(&mut self, seek: i64) -> Option<Val> {
        Some(self.value.clone())
    }
}

impl Deref for NoneBoolLiteralValueCursor {
    type Target = LiteralValueCursor;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for NoneBoolLiteralValueCursor {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[derive(Default)]
pub struct NoneStringLiteralValueCursor(LiteralValueCursor);

impl NoneStringLiteralValueCursor {
    pub fn new(value: Val) -> Self {
        NoneStringLiteralValueCursor(LiteralValueCursor::new(value))
    }
}

impl CursorAt for NoneStringLiteralValueCursor {
    fn close(&mut self) {}

    fn peek(&mut self) -> Option<(i64, Val)> {
        // (EOF, self.value.clone())
        None
    }

    fn next_at(&mut self, seek: i64) -> Option<Val> {
        Some(self.value.clone())
    }
}

impl Deref for NoneStringLiteralValueCursor {
    type Target = LiteralValueCursor;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for NoneStringLiteralValueCursor {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

// // ////////////////////// Iter.gen ////////////////////////////
// pub enum Iter {
//     IntegerIter(IntegerIter),
//     UnsignedIter(UnsignedIter),
//     FloatIter(FloatIter),
//     BoolIter(BoolIter),
//     StringIter(StringIter),
//     IntegerLimitIter(IntegerLimitIter),
//     UnsignedLimitIter(UnsignedLimitIter),
//     FloatLimitIter(FloatLimitIter),
//     BoolLimitIter(BoolLimitIter),
//     StringLimitIter(StringLimitIter),
// }

// pub enum LimitIter {
//     IntegerLimitIter(IntegerLimitIter),
//     UnsignedLimitIter(UnsignedLimitIter),
//     FloatLimitIter(FloatLimitIter),
//     BoolLimitIter(BoolLimitIter),
//     StringLimitIter(StringLimitIter),
// }

pub fn new_limit_iter(
    itr: Box<dyn Any>,
    opt: Arc<IteratorOptions>,
) -> Box<dyn QueryIterator + Sync + Send> {
    if (*itr).downcast_ref::<IntegerIter>().is_some() {
        let itr = itr.downcast::<IntegerIter>().unwrap();
        return Box::new(IntegerLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<IntegerLimitIter>().is_some() {
        let itr = itr.downcast::<IntegerLimitIter>().unwrap();
        return Box::new(IntegerLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<IntegerMergeIter>().is_some() {
        let itr = itr.downcast::<IntegerMergeIter>().unwrap();
        return Box::new(IntegerLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<IntegerSortedMergeIter>().is_some() {
        let itr = itr.downcast::<IntegerSortedMergeIter>().unwrap();
        return Box::new(IntegerLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<IntegerInterruptIter>().is_some() {
        let itr = itr.downcast::<IntegerInterruptIter>().unwrap();
        return Box::new(IntegerLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<UnsignedIter>().is_some() {
        let itr = itr.downcast::<UnsignedIter>().unwrap();
        return Box::new(UnsignedLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<UnsignedLimitIter>().is_some() {
        let itr = itr.downcast::<UnsignedLimitIter>().unwrap();
        return Box::new(UnsignedLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<UnsignedMergeIter>().is_some() {
        let itr = itr.downcast::<UnsignedMergeIter>().unwrap();
        return Box::new(UnsignedLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<UnsignedSortedMergeIter>().is_some() {
        let itr = itr.downcast::<UnsignedSortedMergeIter>().unwrap();
        return Box::new(UnsignedLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<UnsignedInterruptIter>().is_some() {
        let itr = itr.downcast::<UnsignedInterruptIter>().unwrap();
        return Box::new(UnsignedLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<FloatIter>().is_some() {
        let itr = itr.downcast::<FloatIter>().unwrap();
        return Box::new(FloatLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<FloatLimitIter>().is_some() {
        let itr = itr.downcast::<FloatLimitIter>().unwrap();
        return Box::new(FloatLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<FloatMergeIter>().is_some() {
        let itr = itr.downcast::<FloatMergeIter>().unwrap();
        return Box::new(FloatLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<FloatSortedMergeIter>().is_some() {
        let itr = itr.downcast::<FloatSortedMergeIter>().unwrap();
        return Box::new(FloatLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<FloatInterruptIter>().is_some() {
        let itr = itr.downcast::<FloatInterruptIter>().unwrap();
        return Box::new(FloatLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<BoolIter>().is_some() {
        let itr = itr.downcast::<BoolIter>().unwrap();
        return Box::new(BoolLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<BoolLimitIter>().is_some() {
        let itr = itr.downcast::<BoolLimitIter>().unwrap();
        return Box::new(BoolLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<BoolMergeIter>().is_some() {
        let itr = itr.downcast::<BoolMergeIter>().unwrap();
        return Box::new(BoolLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<BoolSortedMergeIter>().is_some() {
        let itr = itr.downcast::<BoolSortedMergeIter>().unwrap();
        return Box::new(BoolLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<BoolInterruptIter>().is_some() {
        let itr = itr.downcast::<BoolInterruptIter>().unwrap();
        return Box::new(BoolLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<StringIter>().is_some() {
        let itr = itr.downcast::<StringIter>().unwrap();
        return Box::new(StringLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<StringLimitIter>().is_some() {
        let itr = itr.downcast::<StringLimitIter>().unwrap();
        return Box::new(StringLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<StringMergeIter>().is_some() {
        let itr = itr.downcast::<StringMergeIter>().unwrap();
        return Box::new(StringLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<StringSortedMergeIter>().is_some() {
        let itr = itr.downcast::<StringSortedMergeIter>().unwrap();
        return Box::new(StringLimitIter::new(itr, opt));
    }

    if (*itr).downcast_ref::<StringInterruptIter>().is_some() {
        let itr = itr.downcast::<StringInterruptIter>().unwrap();
        return Box::new(StringLimitIter::new(itr, opt));
    }

    panic!("unsupported limit iterator type: {:?}", itr);
}

/// If we have a LIMIT or OFFSET and the grouping of the outer query
/// is different than the current grouping, FloatLimitIter performs the
/// limit on each of the individual series keys instead to improve
/// performance.
pub struct IntegerLimitIter {
    input: Box<dyn query_iterator::IntegerIterator + Sync + Send>,
    opt: Arc<IteratorOptions>,
    n: i64,
}

impl IntegerLimitIter {
    pub fn new(
        input: Box<dyn query_iterator::IntegerIterator + Sync + Send>,
        opt: Arc<IteratorOptions>,
    ) -> Self {
        Self { input, opt, n: 0 }
    }
}

impl query_iterator::QueryIterator for IntegerLimitIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Integer
    }

    fn stats(&self) -> query_iterator::IteratorStats {
        self.input.stats()
    }

    fn close(&mut self) {
        self.input.close()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::IntegerIterator for IntegerLimitIter {
    fn next(&mut self) -> Option<query_point::IntegerPoint> {
        // Check if we are beyond the limit.
        if self.n - self.opt.offset > self.opt.limit {
            return None;
        }

        // Read the next point.
        let p = self.input.next();
        if p.is_none() {
            return None;
        }

        // Increment counter.
        self.n += 1;

        // Offsets are handled by a higher level iterator so return all points.
        p
    }
}

/// If we have a LIMIT or OFFSET and the grouping of the outer query
/// is different than the current grouping, FloatLimitIter performs the
/// limit on each of the individual series keys instead to improve
/// performance.
pub struct UnsignedLimitIter {
    input: Box<dyn query_iterator::UnsignedIterator + Sync + Send>,
    opt: Arc<IteratorOptions>,
    n: i64,
}

impl UnsignedLimitIter {
    pub fn new(
        input: Box<dyn query_iterator::UnsignedIterator + Sync + Send>,
        opt: Arc<IteratorOptions>,
    ) -> Self {
        Self { input, opt, n: 0 }
    }
}

impl query_iterator::QueryIterator for UnsignedLimitIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Unsigned
    }

    fn stats(&self) -> query_iterator::IteratorStats {
        self.input.stats()
    }

    fn close(&mut self) {
        self.input.close()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::UnsignedIterator for UnsignedLimitIter {
    fn next(&mut self) -> Option<query_point::UnsignedPoint> {
        // Check if we are beyond the limit.
        if self.n - self.opt.offset > self.opt.limit {
            return None;
        }

        // Read the next point.
        let p = self.input.next();
        if p.is_none() {
            return None;
        }

        // Increment counter.
        self.n += 1;

        // Offsets are handled by a higher level iterator so return all points.
        p
    }
}

/// If we have a LIMIT or OFFSET and the grouping of the outer query
/// is different than the current grouping, FloatLimitIter performs the
/// limit on each of the individual series keys instead to improve
/// performance.
pub struct FloatLimitIter {
    input: Box<dyn query_iterator::FloatIterator + Sync + Send>,
    opt: Arc<IteratorOptions>,
    n: i64,
}

impl FloatLimitIter {
    pub fn new(
        input: Box<dyn query_iterator::FloatIterator + Sync + Send>,
        opt: Arc<IteratorOptions>,
    ) -> Self {
        Self { input, opt, n: 0 }
    }
}

impl query_iterator::QueryIterator for FloatLimitIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Float
    }

    fn stats(&self) -> query_iterator::IteratorStats {
        self.input.stats()
    }

    fn close(&mut self) {
        self.input.close()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::FloatIterator for FloatLimitIter {
    fn next(&mut self) -> Option<query_point::FloatPoint> {
        // Check if we are beyond the limit.
        if self.n - self.opt.offset > self.opt.limit {
            return None;
        }

        // Read the next point.
        let p = self.input.next();
        if p.is_none() {
            return None;
        }

        // Increment counter.
        self.n += 1;

        // Offsets are handled by a higher level iterator so return all points.
        p
    }
}

/// If we have a LIMIT or OFFSET and the grouping of the outer query
/// is different than the current grouping, FloatLimitIter performs the
/// limit on each of the individual series keys instead to improve
/// performance.
pub struct BoolLimitIter {
    input: Box<dyn query_iterator::BoolIterator + Sync + Send>,
    opt: Arc<IteratorOptions>,
    n: i64,
}

impl BoolLimitIter {
    pub fn new(
        input: Box<dyn query_iterator::BoolIterator + Sync + Send>,
        opt: Arc<IteratorOptions>,
    ) -> Self {
        Self { input, opt, n: 0 }
    }
}

impl query_iterator::QueryIterator for BoolLimitIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::Boolean
    }

    fn stats(&self) -> query_iterator::IteratorStats {
        self.input.stats()
    }

    fn close(&mut self) {
        self.input.close()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::BoolIterator for BoolLimitIter {
    fn next(&mut self) -> Option<query_point::BoolPoint> {
        // Check if we are beyond the limit.
        if self.n - self.opt.offset > self.opt.limit {
            return None;
        }

        // Read the next point.
        let p = self.input.next();
        if p.is_none() {
            return None;
        }

        // Increment counter.
        self.n += 1;

        // Offsets are handled by a higher level iterator so return all points.
        p
    }
}
/// If we have a LIMIT or OFFSET and the grouping of the outer query
/// is different than the current grouping, FloatLimitIter performs the
/// limit on each of the individual series keys instead to improve
/// performance.
pub struct StringLimitIter {
    input: Box<dyn query_iterator::StringIterator + Sync + Send>,
    opt: Arc<IteratorOptions>,
    n: i64,
}

impl StringLimitIter {
    pub fn new(
        input: Box<dyn query_iterator::StringIterator + Sync + Send>,
        opt: Arc<IteratorOptions>,
    ) -> Self {
        Self { input, opt, n: 0 }
    }
}

impl query_iterator::QueryIterator for StringLimitIter {
    fn data_type(&self) -> VarRefDataType {
        VarRefDataType::String
    }

    fn stats(&self) -> query_iterator::IteratorStats {
        self.input.stats()
    }

    fn close(&mut self) {
        self.input.close()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl query_iterator::StringIterator for StringLimitIter {
    fn next(&mut self) -> Option<query_point::StringPoint> {
        // Check if we are beyond the limit.
        if self.n - self.opt.offset > self.opt.limit {
            return None;
        }

        // Read the next point.
        let p = self.input.next();
        if p.is_none() {
            return None;
        }

        // Increment counter.
        self.n += 1;

        // Offsets are handled by a higher level iterator so return all points.
        p
    }
}
