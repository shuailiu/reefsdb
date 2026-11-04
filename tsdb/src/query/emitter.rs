use models::Val;
use snafu::{ResultExt, Snafu, ensure};

use super::cursor::{Cursor, Row, RowCursor, Series};

/// Error type for emitter.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// Cursor error.
    #[snafu(display("{}", source))]
    Cursor { source: super::cursor::Error },

    /// String error.
    #[snafu(display("{}", reason))]
    StringErr { reason: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

// Emitter reads from a cursor into rows.
pub struct Emitter {
    cur: RowCursor, // TODO: should be Box<dyn Cursor>
    chunk_size: usize,

    series: super::cursor::Series,
    row: Option<models::rows::Row>,
    columns: Vec<String>,
}

impl Emitter {
    /// Returns a new instance of Emitter that pulls from itrs.
    pub fn new(cur: RowCursor, chunk_size: usize) -> Self {
        let mut columns = Vec::with_capacity(cur.columns().len());
        for col in cur.columns() {
            columns.push((*col.name).clone());
        }
        Self {
            cur,
            chunk_size,
            series: super::cursor::Series::default(),
            row: None,
            columns,
        }
    }

    /// Closes the underlying iterators.
    pub fn close(&mut self) -> Result<()> {
        self.cur.close().context(CursorSnafu)
    }

    /// Returns the next row from the iterators.
    pub fn emit(&mut self) -> Result<(Option<models::Row>, bool)> {
        // Continually read from the cursor until it is exhausted.
        loop {
            // Scan the next row. If there are no rows left, return the current row.
            let mut row = Row::default();
            if !self.cur.scan(&mut row) {
                // TODO: implement me
                // if err := e.cur.Err(); err != nil {
                //     return nil, false, err
                // }

                let r = std::mem::take(&mut self.row);
                return Ok((r, false));
            }

            // If there's no row yet then create one.
            // If the name and tags match the existing row, append to that row if
            // the number of values doesn't exceed the chunk size.
            // Otherwise return existing row and add values to next emitted row.
            if self.row.is_none() {
                self.create_row(&row.series, &row.values);
            } else if self.series.same_series(&row.series) {
                if self.chunk_size > 0 && self.row.as_ref().unwrap().values.len() >= self.chunk_size
                {
                    let mut r = std::mem::take(&mut self.row).unwrap();
                    r.partial = true;
                    self.create_row(&row.series, &row.values);
                    return Ok((Some(r), true));
                }
                self.row.as_mut().unwrap().values.append(&mut row.values);
            } else {
                let r = std::mem::take(&mut self.row);
                self.create_row(&row.series, &row.values);
                return Ok((r, true));
            }
        }
    }

    /// Creates a new row attached to the emitter.
    fn create_row(&mut self, series: &Series, values: &Vec<Val>) {
        self.series.clone_from(series);
        let mut row = models::Row::default();
        row.name.clone_from(&self.series.name);
        row.tags = self.series.tags.key_values();
        row.columns.clone_from(&self.columns);
        row.values.clone_from(values);

        self.row = Some(row);
    }
}
