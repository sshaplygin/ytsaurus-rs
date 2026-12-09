//! Custom statistics: numbers that a job reports and the operation aggregates.
//!
//! The system measures a job from its external values: CPU, memory, input
//! rows and output rows. The system cannot measure the work of the job.
//! Examples are the number of rejected rows, the time to load a dictionary
//! and the number of lookups that found nothing. These numbers are custom
//! statistics, and this module is how a job sends them.
//!
//! A job writes custom statistics to file descriptor 5, which YTsaurus keeps
//! for them. The data is a YSON list fragment that contains one map.
//! The reference implementation is `write_statistics` of the Python wrapper.
//! The cluster aggregates the statistics of all the jobs and puts them in
//! `custom` in the `job_statistics` of the operation.
//!
//! ```no_run
//! use ytsaurus_job::JobStatistics;
//!
//! # fn main() -> ytsaurus_job::Result<()> {
//! let mut stats = JobStatistics::new();
//!
//! // ... while processing rows ...
//! stats.add("rows/rejected", 1)?;
//! stats.set("dictionary_bytes", 4096)?;
//!
//! // Nothing is sent until this is called.
//! stats.finish()?;
//! # Ok(())
//! # }
//! ```
//!
//! **A job can report a maximum of 128 custom statistics.** Thus `set` and
//! `add` do not accept a 129th name. Without this limit in `set` and `add`,
//! the cluster rejects all the statistics of the job.
//!
//! Reference:
//! <https://ytsaurus.tech/docs/en/user-guide/problems/jobstatistics>

use std::collections::BTreeMap;
use std::io::Write;

use crate::error::{JobError, Result};

/// The descriptor that YTsaurus keeps for custom statistics.
const STATISTICS_FD: i32 = 5;

/// The number of different statistics that one job can report.
const MAX_STATISTICS: usize = 128;

/// Numbers that a job reports about its own work.
///
/// This type keeps the values in memory, and [`JobStatistics::finish`] writes
/// them one time. The cluster has no defined behavior for a name that comes
/// two times, and thus this type does not send a name two times.
#[derive(Debug, Default)]
pub struct JobStatistics {
    values: BTreeMap<String, i64>,
    finished: bool,
}

impl JobStatistics {
    /// An empty set of statistics.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `name` to `value` and replaces the value that it had.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::TooManyStatistics`] if this name is new and the job
    /// reports 128 names.
    pub fn set(&mut self, name: impl Into<String>, value: i64) -> Result<()> {
        let name = name.into();
        self.reserve(&name)?;
        self.values.insert(name, value);
        Ok(())
    }

    /// Adds `delta` to `name`. A new name starts from zero.
    ///
    /// This method is for a counter: the job calls it for each row and reports
    /// the total one time.
    ///
    /// # Errors
    ///
    /// Returns [`JobError::TooManyStatistics`] if this name is new and the job
    /// reports 128 names.
    pub fn add(&mut self, name: impl Into<String>, delta: i64) -> Result<()> {
        let name = name.into();
        self.reserve(&name)?;
        let slot = self.values.entry(name).or_insert(0);
        *slot = slot.saturating_add(delta);
        Ok(())
    }

    /// The value that `name` has at this time, before the job sends it.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<i64> {
        self.values.get(name).copied()
    }

    /// The number of different statistics that are set.
    #[must_use]
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns `true` if the job recorded nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Sends all the recorded statistics to the cluster.
    ///
    /// When the process is not a job, this method sends nothing and tells that
    /// on stderr. Descriptor 5 belongs to YTsaurus only in a job. With the
    /// pattern for one binary, the launcher is the same program. In a
    /// launcher, descriptor 5 is possibly an open socket to the cluster and
    /// possibly nothing. A write of YSON into that descriptor is worse than a
    /// statistic that the cluster does not get.
    ///
    /// # Errors
    ///
    /// Returns [`JobError`] if the method cannot encode or write the
    /// statistics.
    pub fn finish(&mut self) -> Result<()> {
        if self.finished || self.values.is_empty() {
            return Ok(());
        }
        self.finished = true;

        if !crate::is_inside_job() {
            eprintln!(
                "ytsaurus-job: not running as a job, so {} statistic(s) were not sent",
                self.values.len()
            );
            return Ok(());
        }

        let encoded = self.encode()?;
        write_to_statistics_fd(&encoded)
    }

    /// The bytes that a job puts on descriptor 5: one map, as a list fragment.
    fn encode(&self) -> Result<Vec<u8>> {
        let map = ytsaurus_yson::YsonValue {
            attributes: None,
            node: ytsaurus_yson::YsonNode::Map(
                self.values
                    .iter()
                    .map(|(name, value)| {
                        (
                            name.as_bytes().to_vec(),
                            ytsaurus_yson::YsonValue {
                                attributes: None,
                                node: ytsaurus_yson::YsonNode::Int64(*value),
                            },
                        )
                    })
                    .collect(),
            ),
        };

        // Text YSON, not binary YSON: the reference implementation sends this
        // format, and descriptor 5 has no format negotiation that can select
        // a different one.
        let mut encoded =
            ytsaurus_yson::to_vec(&map, ytsaurus_yson::YsonFormat::Text).map_err(|e| {
                JobError::Statistics {
                    reason: format!("could not encode them: {e}"),
                }
            })?;
        // A list fragment: the separator is part of the record.
        encoded.push(b';');
        Ok(encoded)
    }

    /// Does not accept a new name when the job has the maximum number of
    /// names.
    fn reserve(&self, name: &str) -> Result<()> {
        if self.values.len() >= MAX_STATISTICS && !self.values.contains_key(name) {
            return Err(JobError::TooManyStatistics {
                limit: MAX_STATISTICS,
                name: name.to_owned(),
            });
        }
        Ok(())
    }
}

impl Drop for JobStatistics {
    /// The last try to send. Without it, the statistics go away with no error
    /// when the caller did not call `finish`. `drop` cannot report an error,
    /// and that is the cause for `finish`.
    fn drop(&mut self) {
        if self.finished || self.values.is_empty() {
            return;
        }
        if let Err(e) = self.finish() {
            eprintln!("ytsaurus-job: could not send job statistics: {e}");
        }
    }
}

/// Writes to descriptor 5 and does not get ownership of it.
///
/// The descriptor belongs to the job proxy. The drop of a `File` closes the
/// descriptor, and that closes the statistics channel, the same as for the
/// output tables.
fn write_to_statistics_fd(bytes: &[u8]) -> Result<()> {
    use std::mem::ManuallyDrop;
    use std::os::fd::FromRawFd;

    // SAFETY: the job proxy opens descriptor 5 for the statistics, and
    // `ManuallyDrop` prevents a close of the descriptor by this code.
    let mut file = ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(STATISTICS_FD) });

    file.write_all(bytes)
        .and_then(|()| file.flush())
        .map_err(|source| JobError::Statistics {
            reason: format!("writing to descriptor {STATISTICS_FD}: {source}"),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_accumulate_and_replace() {
        let mut stats = JobStatistics::new();

        stats.add("rows", 1).unwrap();
        stats.add("rows", 2).unwrap();
        assert_eq!(stats.get("rows"), Some(3));

        stats.set("rows", 10).unwrap();
        assert_eq!(stats.get("rows"), Some(10));
        assert_eq!(stats.len(), 1);
    }

    #[test]
    fn a_counter_that_runs_away_saturates_instead_of_panicking() {
        let mut stats = JobStatistics::new();
        stats.set("rows", i64::MAX).unwrap();
        stats.add("rows", 1).unwrap();
        assert_eq!(stats.get("rows"), Some(i64::MAX));
    }

    #[test]
    fn the_hundred_and_twenty_ninth_name_is_refused() {
        let mut stats = JobStatistics::new();
        for i in 0..MAX_STATISTICS {
            stats.add(format!("stat_{i}"), 1).unwrap();
        }

        // A name that the job has continues to operate. The limit is on
        // names, not on writes.
        stats.add("stat_0", 1).unwrap();
        assert_eq!(stats.get("stat_0"), Some(2));

        let err = stats.add("one_too_many", 1).expect_err("must refuse");
        assert!(err.to_string().contains("128"), "{err}");
        assert!(err.to_string().contains("one_too_many"), "{err}");
    }

    #[test]
    fn the_encoding_is_a_yson_list_fragment_of_one_map() {
        let mut stats = JobStatistics::new();
        stats.set("rows/rejected", 7).unwrap();
        stats.set("bytes", 4096).unwrap();

        let encoded = String::from_utf8(stats.encode().unwrap()).unwrap();

        // The keys are sorted, because a BTreeMap gives them sorted. This
        // makes the assertion stable.
        assert_eq!(encoded, r#"{bytes=4096;"rows/rejected"=7};"#);
    }

    #[test]
    fn nothing_is_encoded_for_no_statistics() {
        let mut stats = JobStatistics::new();
        assert!(stats.is_empty());
        // The call does not use a descriptor. Thus it is safe to call in a
        // job that recorded nothing.
        stats.finish().unwrap();
    }
}
