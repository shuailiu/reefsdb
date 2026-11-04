use std::collections::HashSet;

use crate::ir::{self, Expr, FillClause, Literal, TimeDimension, VarRef, WhereClause};

/// IteratorOptions is an object passed to create_iterator to specify creation options.
#[derive(Default)]
pub struct IteratorOptions {
    pub vlog_enabled: bool,

    // Reference cursor created for SELECT projections that include a function,
    //  such as or .last()mean()
    // Expression to iterate for, this can be VarRef or a Call.
    // It is used to build main cursor.
    pub expr: Option<Expr>,

    // Auxiliary cursor created for simple expression projections
    // (not selectors or an aggregation).
    // For example, SELECT foo FROM m or SELECT foo+bar FROM m, where foo and bar are fields.
    // Auxiliary tags or values to also retrieve for the point.
    // It is used to build aux cursor.
    pub aux: Vec<VarRef>,

    // // Data sources from which to receive data. This is only used for encoding
    // // measurements over RPC and is no longer used in the open source version.
    // Sources []agilorql.Source

    // The following group of parameters is used to track group by interval and tags.
    // GROUP BY "A","host","X","region","C","X","X","D","C"
    // interval: Zero
    // dimensions: vec!["A","host","X","region","C","X","X","D","C"];
    // group_by: HashSet["A","host","X","region","C","D"]
    // Group by interval and tags.
    pub interval: Option<TimeDimension>,
    // 如果没有where，那么 dimensions和group_by为empty
    pub dimensions: Vec<String>, // The final dimensions of the query (stays the same even in subqueries).  // group by
    pub group_by: HashSet<String>, // Dimensions to group points by in intermediate iterators.
    // Location   *time.location,

    // Fill options.
    pub fill: FillClause,
    // pub fill_value: Val,

    // Condition cursor created for fields referenced in a WHERE clause.
    // // Condition to filter by.
    pub condition: Option<WhereClause>,

    // Time range for the iterator.
    pub start_time: i64,
    pub end_time: i64, // include

    // Sorted in time ascending order if true.
    pub ascending: bool,

    // Limits the number of points per series.
    pub limit: i64,
    pub offset: i64,

    // Limits the number of series.
    pub slimit: i64,
    pub soffset: i64,

    // Removes the measurement name. Useful for meta queries.
    pub strip_name: bool,

    // Removes duplicate rows from raw queries.
    pub dedupe: bool,

    // Determines if this is a query for raw data or an aggregate/selector.
    pub ordered: bool,

    // Limits on the creation of iterators.
    pub max_series_n: i64,

    // If this channel is set and is closed, the iterator should try to exit
    // and close as soon as possible.
    pub interrupt: Option<tokio_util::sync::CancellationToken>,
}

impl IteratorOptions {
    /// Returns true if the options require a sorted merge.
    pub fn merge_sorted(&self) -> bool {
        self.ordered
    }

    /// Returns the time the iterator should start from.
    /// For ascending iterators this is the start time, for descending iterators it's the end time.
    pub fn seek_time(&self) -> i64 {
        if self.ascending {
            return self.start_time;
        }
        self.end_time
    }

    /// Returns the time the iterator should end at.
    /// For ascending iterators this is the end time, for descending iterators it's the start time.
    pub fn stop_time(&self) -> i64 {
        if self.ascending {
            return self.end_time;
        }
        self.start_time
    }

    /// Returns the time window [start,end) that t falls within.
    pub fn window(&self, t: i64) -> (i64, i64) {
        if self.interval.is_none() {
            return (self.start_time, self.end_time + 1);
        }

        let (duration, offset) = {
            let interval = match self.interval.as_ref().unwrap().interval {
                Expr::Literal(Literal::Duration(v)) => v,
                _ => panic!(
                    "invalid TIME interval, expected duration literal, got {:?}",
                    self.interval.as_ref().unwrap().interval
                ),
            };

            let offset = match &self.interval.as_ref().unwrap().offset {
                Some(offset) => match offset {
                    Expr::Literal(Literal::Duration(v)) => *v,
                    _ => {
                        panic!(
                            "invalid TIME offset, expected duration literal, got {:?}",
                            offset
                        );
                    }
                },
                _ => ir::Duration(0),
            };

            (interval, offset)
        };

        // Subtract the offset to the time so we calculate the correct base interval.
        let t = t - *offset as i64;

        // Retrieve the zone offset for the start time.
        let zone = 0i64;
        // if opt.Location != nil {
        //     _, zone = opt.Zone(t)
        // }

        // Truncate time by duration.
        let mut dt = (t + zone) % *duration;
        if dt < 0 {
            // Negative modulo rounds up instead of down, so offset
            // with the duration.
            dt += *duration;
        }

        // Find the start time.
        let mut start = if crate::QL_MIN_TIME + dt >= t {
            crate::QL_MIN_TIME
        } else {
            t - dt
        };

        start += *offset;

        // Look for the start offset again because the first time may have been
        // after the offset switch. Now that we are at midnight in UTC, we can
        // lookup the zone offset again to get the real starting offset.
        // if opt.Location != nil {
        //     _, startOffset := opt.Zone(start)
        //     // Do not adjust the offset if the offset change is greater than or
        //     // equal to the duration.
        //     if o := zone - startOffset; o != 0 && abs(o) < int64(opt.Interval.Duration) {
        //         start += o
        //     }
        // }

        // Find the end time.
        let dt = *duration - dt;
        let mut end = if crate::QL_MAX_TIME <= dt {
            crate::QL_MAX_TIME
        } else {
            t + dt
        };

        // Retrieve the zone offset for the end time.
        // if opt.Location != nil {
        //     _, endOffset := opt.Zone(end)
        //     // Adjust the end time if the offset is different from the start offset.
        //     // Only apply the offset if it is smaller than the duration.
        //     // This prevents going back in time and creating time windows
        //     // that don't make any sense.
        //     if o := zone - endOffset; o != 0 && abs(o) < int64(opt.Interval.Duration) {
        //         // If the offset is greater than 0, that means we are adding time.
        //         // Added time goes into the previous interval because the clocks
        //         // move backwards. If the offset is less than 0, then we are skipping
        //         // time. Skipped time comes after the switch so if we have a time
        //         // interval that lands on the switch, it comes from the next
        //         // interval and not the current one. For this reason, we need to know
        //         // when the actual switch happens by seeing if the time switch is within
        //         // the current interval. We calculate the zone offset with the offset
        //         // and see if the value is the same. If it is, we apply the
        //         // offset.
        //         if o > 0 {
        //             end += o
        //         } else if _, z := opt.Zone(end + o); z == endOffset {
        //             end += o
        //         }
        //     }
        // }

        end += *offset;

        (start, end)
    }

    /// Returns the time interval for the derivative function.
    pub fn derivative_interval(&self) -> TimeDimension {
        todo!("implemet me "); // used for functions
    }

    /// Returns the time interval for the elapsed function.
    pub fn elapsed_interval(&self) -> TimeDimension {
        todo!("implemet me "); // used for functions
    }

    /// Returns the time interval for the integral function.
    pub fn integral_interval(&self) -> TimeDimension {
        todo!("implemet me "); // used for functions
    }

    /// Retrieves the dimensions for this query.
    pub fn get_dimensions(&self) -> Vec<String> {
        if !self.group_by.is_empty() {
            let mut dims = Vec::with_capacity(self.group_by.len());
            for dim in self.group_by.iter() {
                dims.push(dim.clone());
            }
            return dims;
        }
        self.dimensions.clone()
    }

    /// Returns the zone information for the given time. The offset is in nanoseconds.
    pub fn zone(&self, _ns: i64) -> (String, i64) {
        todo!("implemet me ");
    }
}
