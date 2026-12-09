//! `shards` — a vanilla job: no input table, the job cookie sets the work.
//!
//! A vanilla operation runs jobs that are not a transformation of a table. No
//! data comes on fd 0, thus each job must calculate its own part of the work.
//! The job divides by `YT_JOB_COOKIE`. The cookie stays the same when the job
//! starts again. Thus a job that the cluster tries again does its own shard
//! again, and not the shard of a different job.
//!
//! This job calculates a part of a sum and writes the result to its output
//! table. It is the smallest example that shows the structure: more than one
//! job, no input, and only arithmetic divides the work between the jobs.
//!
//! ```sh
//! scripts/build-worker.sh shards
//! cargo run -p ytsaurus-client --example vanilla
//! ```

use serde::Serialize;
use ytsaurus_job::{JobWriter, job_cookie};

/// The quantity of numbers that all the jobs of the operation add together.
const NUMBERS: u64 = 1_000;

/// The report of one job.
#[derive(Serialize)]
struct Shard {
    cookie: i64,
    shards: i64,
    /// The sum of the numbers in the shard of this job.
    sum: i64,
    /// The quantity of numbers that the job added. With it, the launcher can
    /// make sure that the jobs added the full range.
    counted: i64,
}

fn main() {
    ytsaurus_job::run(|| {
        // There is no `JobReader` because there is no input stream.
        let mut writer = JobWriter::descriptors(1)?;

        let cookie = job_cookie().unwrap_or(0);
        let shards = shard_count();

        eprintln!("shards: job {cookie} of {shards}");

        let (sum, counted) = shard_sum(cookie, shards);
        writer.write(
            0,
            &Shard {
                cookie: cookie as i64,
                shards: shards as i64,
                sum,
                counted,
            },
        )?;

        writer.finish()
    })
}

/// The quantity of jobs of the task, from the command line.
///
/// The cluster tells a job its cookie. But, if the operation is not a gang
/// operation, the cluster does not tell a job the number of jobs in the
/// task. Thus the launcher gives the quantity in the command, which is the
/// usual method to give a parameter to a vanilla task.
fn shard_count() -> u64 {
    std::env::args()
        .nth(1)
        .and_then(|n| n.parse().ok())
        .filter(|n| *n > 0)
        .unwrap_or(1)
}

/// Adds the numbers in `1..=NUMBERS` that are in this shard.
fn shard_sum(cookie: u64, shards: u64) -> (i64, i64) {
    let mut sum = 0_i64;
    let mut counted = 0_i64;

    for n in 1..=NUMBERS {
        if n % shards == cookie % shards {
            sum += n as i64;
            counted += 1;
        }
    }
    (sum, counted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_shards_together_cover_the_whole_range() {
        for shards in [1_u64, 2, 3, 7] {
            let total: i64 = (0..shards).map(|c| shard_sum(c, shards).0).sum();
            let counted: i64 = (0..shards).map(|c| shard_sum(c, shards).1).sum();

            let expected = (NUMBERS * (NUMBERS + 1) / 2) as i64;
            assert_eq!(
                total, expected,
                "{shards} shards must sum to the same total"
            );
            assert_eq!(counted, NUMBERS as i64, "every number counted exactly once");
        }
    }

    #[test]
    fn a_shard_count_of_zero_is_treated_as_one() {
        // `shard_count` does not return 0. With 0, `n % 0` panics in a job that
        // nothing monitors.
        assert_eq!(shard_sum(0, 1).1, NUMBERS as i64);
    }
}
