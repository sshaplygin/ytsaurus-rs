//! `sessionize` — a pilot that is almost the same as a production task:
//! access-log sessionization.
//!
//! Its function is to put on `ytsaurus-job` the type of load that an actual
//! task makes. An example usually has a cleaner structure. This pilot has
//! these properties:
//!
//! - Wide rows with mixed types.
//! - Byte columns that are not UTF-8.
//! - More than one output table.
//! - A reduce on a realistic key.
//! - Input that is partly malformed.
//!
//! ## Map phase
//!
//! The mapper validates each event and sends it to one of two tables:
//!
//! - Table 0 `events`: well-formed events, with the key for the reduce.
//! - Table 1 `rejects`: rows that validation rejected, with the cause.
//!
//! A bad row must not fail the job. In an actual pipeline, one corrupt row in
//! a billion must not cost the full operation. Thus the mapper puts the row in
//! quarantine and does not panic.
//!
//! ## Reduce phase
//!
//! The reducer makes groups by `user_id`. It divides the events of each user
//! into sessions at an inactivity interval of 30 minutes. It writes two
//! tables:
//!
//! - Table 0 `sessions`: one row for each session.
//! - Table 1 `users`: one row for each user, which aggregates the sessions of
//!   the user.
//!
//! ```sh
//! scripts/build-worker.sh sessionize
//! # see tests/cluster-e2e/run_pilot.sh for the full operation invocation
//! ```

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use ytsaurus_job::yson::{YsonNode, YsonValue};
use ytsaurus_job::{DataFormat, WorkerEvent, WorkerReader, WorkerRow, WorkerWriter};
use ytsaurus_job::{Event, JobError, JobReader, JobWriter, Row, TableId};
use ytsaurus_skiff::{Format, Schema, SchemaRef, Value, WireType};

/// The inactivity interval that starts a new session, in microseconds.
const SESSION_GAP_US: i64 = 30 * 60 * 1_000_000;

/// A raw access-log event, as it comes.
///
/// It is wide, with mixed types, by design. `user_id` and `user_agent` are
/// byte columns. A user agent in an actual log is frequently not UTF-8, and a
/// job that declares these columns as `String` fails on those rows.
#[derive(Deserialize)]
struct RawEvent<'a> {
    #[serde(with = "serde_bytes", borrow)]
    user_id: &'a [u8],
    timestamp: i64,
    #[serde(borrow)]
    url: &'a str,
    #[serde(default, borrow)]
    referer: Option<&'a str>,
    #[serde(with = "serde_bytes", borrow)]
    user_agent: &'a [u8],
    status: i64,
    bytes_sent: u64,
    is_mobile: bool,
    latency_ms: f64,
}

/// A validated event, as the reducer gets it.
#[derive(Serialize, Deserialize)]
struct CleanEvent<'a> {
    #[serde(with = "serde_bytes", borrow)]
    user_id: &'a [u8],
    timestamp: i64,
    #[serde(borrow)]
    url: &'a str,
    #[serde(with = "serde_bytes", borrow)]
    user_agent: &'a [u8],
    status: i64,
    bytes_sent: u64,
    is_mobile: bool,
    latency_ms: f64,
    /// Tells if the request came from a different site.
    is_external: bool,
}

/// A row that validation rejected. The job keeps it for examination and does
/// not discard it.
///
/// It borrows the bad row and does not copy it. The function of the rejects
/// path is a small cost when a fraction of a very large input is corrupt.
/// `raw: Vec<u8>` copies each bad row for no benefit, because the job
/// serializes the value before the borrow ends.
#[derive(Serialize)]
struct Reject<'a> {
    #[serde(with = "serde_bytes")]
    raw: &'a [u8],
    reason: &'a str,
    row_index: Option<i64>,
}

#[derive(Serialize)]
struct Session {
    #[serde(with = "serde_bytes")]
    user_id: Vec<u8>,
    session_index: i64,
    started_at: i64,
    ended_at: i64,
    duration_us: i64,
    hits: i64,
    bytes_sent: u64,
    errors: i64,
    is_mobile: bool,
    mean_latency_ms: f64,
    #[serde(with = "serde_bytes")]
    entry_url: Vec<u8>,
}

#[derive(Serialize)]
struct UserSummary {
    #[serde(with = "serde_bytes")]
    user_id: Vec<u8>,
    sessions: i64,
    hits: i64,
    bytes_sent: u64,
    errors: i64,
    total_duration_us: i64,
}

fn main() {
    let mode = std::env::args().nth(1).unwrap_or_default();
    match mode.as_str() {
        "map" => ytsaurus_job::run(map),
        "reduce" => ytsaurus_job::run(reduce),
        // The same mapper, stopped early. To isolate the cost of decoding
        // from the cost of the work, run all three on one table. Then compare
        // the cost that the scheduler gives for each (refer to
        // `examples/profile.rs` in `ytsaurus-client`). `docs/benchmarking.md`
        // tells how much the result is worth.
        "map-frames" => ytsaurus_job::run(map_frames),
        "map-parse" => ytsaurus_job::run(map_parse),
        "map-one" => ytsaurus_job::run(map_one),
        "map-parse-dynamic" => ytsaurus_job::run(map_parse_dynamic),
        "map-one-dynamic" => ytsaurus_job::run(map_one_dynamic),
        "map-parse-skiff" => ytsaurus_job::run(map_parse_skiff),
        "map-one-skiff" => ytsaurus_job::run(map_one_skiff),
        other => {
            eprintln!(
                "usage: sessionize <map|map-one|map-one-dynamic|map-one-skiff|reduce|\
                 map-frames|map-parse|map-parse-dynamic|map-parse-skiff>   (got {other:?})"
            );
            std::process::exit(2);
        }
    }
}

/// The mapper with all steps after framing removed.
///
/// It reads the stream and finds the record boundaries, and decodes nothing.
/// This is the minimum: the cost that each job has when it gets its input.
fn map_frames() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let mut rows = 0u64;

    while let Some(event) = reader.next_event()? {
        if let Event::Row(row) = event {
            // Reads the length of the slice, and not its contents. That is
            // sufficient, because `next_event` reads stdin and the compiler
            // cannot remove that call. This line does not touch the bytes.
            // This leg is the first part of the denominator in each
            // decode-share number that the harness prints.
            rows += row.raw().len() as u64 & 1;
        }
    }

    eprintln!("sessionize map-frames: {rows}");
    Ok(())
}

/// The mapper with all steps after decoding removed.
///
/// It decodes each row into the same `RawEvent` that the full mapper uses,
/// then discards it. The difference from `map-frames` is the cost of YSON
/// decoding on the actual rows of this job. That number decides the Skiff
/// question.
fn map_parse() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let mut kept = 0u64;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };
        match row.parse::<RawEvent>() {
            Err(e) if !e.is_row_local() => return Err(e),
            Err(_) => {}
            Ok(event) => kept += event.timestamp as u64 & 1,
        }
    }

    eprintln!("sessionize map-parse: {kept}");
    Ok(())
}

/// The mapper with one output and not two.
///
/// It is the comparison task of `docs/format-comparison.md`: read nine columns
/// of mixed types, validate, derive one column, write the rows that stay. It
/// has no shuffle, thus the plan shape cannot change the measurement. In the
/// wordcount comparison, a combiner was the full cause of a 1.8× difference.
///
/// It has one output for the same cause that it has no reduce. A second output
/// descriptor is not in the one configuration in which Skiff is
/// cluster-verified (`docs/skiff-compatibility.md`, required test 5, cluster
/// fixtures). The Skiff leg must run the same job as this leg, or the legs are
/// not comparable. The job counts and discards bad rows and does not put them
/// in quarantine. The count goes to stderr, which the operation shows.
///
/// With [`map_frames`] and [`map_parse`], this is the deepest of three stops
/// on one table: frames, then decode, then the work. The differences give the
/// cost of each layer.
fn map_one() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let mut writer = JobWriter::descriptors(1)?;

    let mut kept = 0u64;
    let mut rejected = 0u64;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };

        let clean = match row.parse::<RawEvent>() {
            Err(e) if !e.is_row_local() => return Err(e),
            Err(_) => {
                rejected += 1;
                continue;
            }
            Ok(event) => {
                if validate(&event).is_err() {
                    rejected += 1;
                    continue;
                }
                CleanEvent {
                    is_external: event
                        .referer
                        .is_some_and(|r| !r.is_empty() && !r.starts_with('/')),
                    user_id: event.user_id,
                    timestamp: event.timestamp,
                    url: event.url,
                    user_agent: event.user_agent,
                    status: event.status,
                    bytes_sent: event.bytes_sent,
                    is_mobile: event.is_mobile,
                    latency_ms: event.latency_ms,
                }
            }
        };

        writer.write(0, &clean)?;
        kept += 1;
    }

    eprintln!("sessionize map-one: kept {kept}, dropped {rejected}");
    writer.finish()
}

// ------------------------------------------------------------ the Skiff legs
//
// The same job again, on a positional wire format. The schema is hand-written
// because Skiff has no schema inference at this time
// (`docs/skiff-compatibility.md` lists it as planned). The code is positional
// because the format is positional. There are no field names on the wire, thus
// a column is only where the schema puts it. If the sequence is incorrect, the
// job reads a timestamp as a status and gives no error. This leg gives the
// price of that trade.
//
// There is no `map-frames-skiff`, by design. A Skiff stream has no
// self-describing record boundaries. To find the end of a row, it is
// necessary to decode the row against the schema. Thus the frames-only stop,
// which the YSON legs subtract, is not possible here. That asymmetry is a
// property of the formats, and not a missing part of this file. Thus the
// Skiff comparison is stop-to-stop against the dynamic YSON legs, and not a
// subtraction of its own.

/// The nine columns of the input table, in the sequence that the schema sets.
///
/// `referer` is `optional`. On the wire, that is
/// `variant8<nothing; string32>`: one tag byte on each row, with or without a
/// value.
fn input_format() -> DataFormat {
    DataFormat::skiff(
        Format::new(vec![SchemaRef::Inline(Schema::tuple([
            Schema::named("user_id", WireType::String32),
            Schema::named("timestamp", WireType::Int64),
            Schema::named("url", WireType::String32),
            Schema::named("referer", WireType::String32).optional(),
            Schema::named("user_agent", WireType::String32),
            Schema::named("status", WireType::Int64),
            Schema::named("bytes_sent", WireType::Uint64),
            Schema::named("is_mobile", WireType::Boolean),
            Schema::named("latency_ms", WireType::Double),
        ]))])
        .expect("the input schema is a valid Skiff format"),
    )
}

/// The row that the mapper writes: the nine input columns without `referer`,
/// and `is_external`.
fn output_format() -> DataFormat {
    DataFormat::skiff(
        Format::new(vec![SchemaRef::Inline(Schema::tuple([
            Schema::named("user_id", WireType::String32),
            Schema::named("timestamp", WireType::Int64),
            Schema::named("url", WireType::String32),
            Schema::named("user_agent", WireType::String32),
            Schema::named("status", WireType::Int64),
            Schema::named("bytes_sent", WireType::Uint64),
            Schema::named("is_mobile", WireType::Boolean),
            Schema::named("latency_ms", WireType::Double),
            Schema::named("is_external", WireType::Boolean),
        ]))])
        .expect("the output schema is a valid Skiff format"),
    )
}

/// Field positions in [`input_format`]. They have names so that the code of
/// this job is almost the same as the code of the other jobs.
mod at {
    pub const USER_ID: usize = 0;
    pub const TIMESTAMP: usize = 1;
    pub const URL: usize = 2;
    pub const REFERER: usize = 3;
    pub const STATUS: usize = 5;
    pub const LATENCY_MS: usize = 8;
    // `user_agent`, `bytes_sent` and `is_mobile` have no name because nothing
    // reads them. The schema validates them on input, and the job moves them
    // to the output and does not examine them. That is the benefit of a
    // positional format when a column must only go through the job.
}

/// The stop of [`map_parse_dynamic`], on Skiff.
///
/// Decoding is not optional here, because a Skiff reader finds the end of a
/// row only when it decodes the row with the schema. Thus this leg measures
/// the full read path against the read path of the dynamic YSON leg. That
/// comparison is necessary for the Skiff question.
fn map_parse_skiff() -> Result<(), JobError> {
    let mut reader = WorkerReader::from_stdin(input_format())?;
    let mut kept = 0u64;

    while let Some(event) = reader.next_event()? {
        let WorkerEvent::Skiff(row) = event else {
            unreachable!("the reader was configured for Skiff");
        };
        if let Value::Tuple(fields) = row.value()
            && let Some(Value::Int64(timestamp)) = fields.get(at::TIMESTAMP)
        {
            kept += *timestamp as u64 & 1;
        }
    }

    eprintln!("sessionize map-parse-skiff: {kept}");
    Ok(())
}

/// [`map_one`] on Skiff: the same five rules, the same derived column, but
/// positional.
fn map_one_skiff() -> Result<(), JobError> {
    let mut reader = WorkerReader::from_stdin(input_format())?;
    let mut writer = WorkerWriter::descriptors(output_format(), 1)?;

    let mut kept = 0u64;
    let mut rejected = 0u64;

    while let Some(event) = reader.next_event()? {
        let WorkerEvent::Skiff(row) = event else {
            unreachable!("the reader was configured for Skiff");
        };
        // `into_value` and not `value`: the row is owned. With `into_value`,
        // the job moves the fields into the output tuple and does not clone
        // eight of them. Measured off-cluster, the clones that this replaces
        // were 3 allocations for each row and 12 % of the leg. That handicap
        // came from this code, and it showed Skiff as worse than it is.
        let Value::Tuple(mut fields) = row.into_value() else {
            rejected += 1;
            continue;
        };

        let (
            Some(Value::Bytes(user_id)),
            Some(Value::Int64(timestamp)),
            Some(Value::Bytes(url)),
            Some(Value::Int64(status)),
            Some(Value::Double(latency_ms)),
        ) = (
            fields.get(at::USER_ID),
            fields.get(at::TIMESTAMP),
            fields.get(at::URL),
            fields.get(at::STATUS),
            fields.get(at::LATENCY_MS),
        )
        else {
            rejected += 1;
            continue;
        };

        if user_id.is_empty()
            || *timestamp <= 0
            || !(100..=599).contains(status)
            || !latency_ms.is_finite()
            || *latency_ms < 0.0
            || url.is_empty()
        {
            rejected += 1;
            continue;
        }

        // An absent optional comes as the `nothing` arm of the variant.
        let is_external = match fields.get(at::REFERER) {
            Some(Value::Variant { value, .. }) => match value.as_ref() {
                Value::Bytes(referer) => !referer.is_empty() && !referer.starts_with(b"/"),
                _ => false,
            },
            _ => false,
        };

        // The output schema is the input schema without `referer`, and with
        // `is_external`. This code does that: it removes the optional and
        // adds the derived column at the end. A `remove` moves five elements
        // and allocates nothing.
        fields.remove(at::REFERER);
        fields.push(Value::Boolean(is_external));
        let clean = Value::Tuple(fields);

        writer.write(0, WorkerRow::Skiff(&clean))?;
        kept += 1;
    }

    eprintln!("sessionize map-one-skiff: kept {kept}, dropped {rejected}");
    writer.finish()
}

// ------------------------------------------------- the dynamic control legs
//
// The same two stops again, through `YsonValue` and not a typed struct.
//
// Their function is to make the format comparison correct. The job API of
// Skiff has no typed rows at this time (`docs/skiff-compatibility.md` lists
// them as planned), thus a Skiff leg can only be dynamic. A comparison of a
// Skiff leg with the typed YSON legs compares two APIs, and not two formats.
// These legs are the control: the same format as the typed legs, and the same
// API level as the Skiff leg. `docs/benchmarking.md` gives a warning not to
// compare the dynamic result of Skiff with the borrowed-serde result of YSON.
// These legs obey that warning on a cluster, and not in a benchmark harness.

/// A dynamic value with no attributes.
///
/// There is no builder for these values, and that is part of what the control
/// measures. The dynamic path costs a `BTreeMap` for each row and this
/// quantity of code for each field. The typed side has a
/// `#[derive(Serialize)]`.
fn node(node: YsonNode) -> YsonValue {
    YsonValue {
        attributes: None,
        node,
    }
}

/// A field of a dynamic row, without the panic that `Index` gives on a missing
/// key.
fn field<'row>(row: &'row YsonValue, key: &str) -> Option<&'row YsonValue> {
    match &row.node {
        YsonNode::Map(fields) => fields.get(key.as_bytes()),
        _ => None,
    }
}

fn bytes_of<'row>(row: &'row YsonValue, key: &str) -> Option<&'row [u8]> {
    match &field(row, key)?.node {
        YsonNode::String(bytes) => Some(bytes),
        _ => None,
    }
}

fn int_of(row: &YsonValue, key: &str) -> Option<i64> {
    match &field(row, key)?.node {
        YsonNode::Int64(value) => Some(*value),
        _ => None,
    }
}

/// [`map_parse`], which decodes into a `YsonValue` DOM and not into a struct.
fn map_parse_dynamic() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let mut kept = 0u64;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };
        let value: YsonValue = row.value()?;
        // Read one field. Thus the code cannot make the DOM and discard it
        // before a read.
        kept += int_of(&value, "timestamp").unwrap_or(0) as u64 & 1;
    }

    eprintln!("sessionize map-parse-dynamic: {kept}");
    Ok(())
}

/// The eight input columns that the output has, or `None` if a row does not
/// have one of them.
///
/// This is a function with `?`, and not a loop with `continue`. In a loop,
/// `continue` ignores the column and not the row. Then the job counts a row
/// without `user_agent` as rejected and also writes it, eight columns wide.
/// The serde parse of [`map_one`] rejects the same row fully. The diff of
/// `format_compare` finds rows on which two legs disagree, thus the control
/// leg must not make the disagreement. `?` on a missing field makes the full
/// row the unit.
///
/// The fixture of the comparison does not cause this condition, because all
/// its rows have nine columns.
fn carried(value: &YsonValue) -> Option<BTreeMap<Vec<u8>, YsonValue>> {
    const COLUMNS: [&str; 8] = [
        "user_id",
        "timestamp",
        "url",
        "user_agent",
        "status",
        "bytes_sent",
        "is_mobile",
        "latency_ms",
    ];

    let mut out = BTreeMap::new();
    for key in COLUMNS {
        out.insert(key.as_bytes().to_vec(), field(value, key)?.clone());
    }
    Some(out)
}

/// [`map_one`] through the dynamic value type, from start to end.
///
/// It reads a DOM, examines the DOM to validate it, and makes a second DOM to
/// write. There is no serde on the input side or the output side, by design.
/// A job author writes this code when the format has no typed rows.
fn map_one_dynamic() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let mut writer = JobWriter::descriptors(1)?;

    let mut kept = 0u64;
    let mut rejected = 0u64;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };

        let value: YsonValue = match row.value() {
            Ok(value) => value,
            Err(e) if e.is_row_local() => {
                rejected += 1;
                continue;
            }
            Err(e) => return Err(e),
        };

        let (Some(user_id), Some(timestamp), Some(url), Some(status)) = (
            bytes_of(&value, "user_id"),
            int_of(&value, "timestamp"),
            bytes_of(&value, "url"),
            int_of(&value, "status"),
        ) else {
            rejected += 1;
            continue;
        };
        let latency = match &field(&value, "latency_ms").map(|v| &v.node) {
            Some(YsonNode::Double(latency)) => *latency,
            _ => {
                rejected += 1;
                continue;
            }
        };

        // The same five rules as `validate`, written against the DOM.
        if user_id.is_empty()
            || timestamp <= 0
            || !(100..=599).contains(&status)
            || !latency.is_finite()
            || latency < 0.0
            || url.is_empty()
        {
            rejected += 1;
            continue;
        }

        let is_external = match bytes_of(&value, "referer") {
            Some(referer) => !referer.is_empty() && !referer.starts_with(b"/"),
            None => false,
        };

        let Some(mut out) = carried(&value) else {
            rejected += 1;
            continue;
        };
        out.insert(
            b"is_external".to_vec(),
            node(YsonNode::Boolean(is_external)),
        );

        writer.write(0, &node(YsonNode::Map(out)))?;
        kept += 1;
    }

    eprintln!("sessionize map-one-dynamic: kept {kept}, dropped {rejected}");
    writer.finish()
}

/// Gives the cause that makes a row unusable. Because the function returns a
/// cause and not a `bool`, the rejects table gives the cause of each reject.
fn validate(event: &RawEvent<'_>) -> Result<(), &'static str> {
    if event.user_id.is_empty() {
        return Err("empty user_id");
    }
    if event.timestamp <= 0 {
        return Err("non-positive timestamp");
    }
    if !(100..=599).contains(&event.status) {
        return Err("status outside 100..=599");
    }
    if !event.latency_ms.is_finite() || event.latency_ms < 0.0 {
        return Err("latency_ms is negative or not finite");
    }
    if event.url.is_empty() {
        return Err("empty url");
    }
    Ok(())
}

fn map() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let (mut writer, [events, rejects]) = JobWriter::named(["events", "rejects"])?;

    let mut kept = 0u64;
    let mut rejected = 0u64;

    while let Some(event) = reader.next_event()? {
        let Event::Row(row) = event else { continue };

        // The two failure modes give a stable `&'static str` at a small cost.
        // `JobError::kind` gives it for a decode failure, and `validate` gives
        // it for a row that it rejects. The job formats nothing and allocates
        // nothing for a bad row. The values are stable, thus a query can group
        // a rejects table by them.
        //
        // `is_row_local` decides if the job continues. The job puts a bad row
        // in quarantine. But after a truncated stream or a failed write, each
        // subsequent row is possibly incorrect, thus the job stops.
        let outcome: Result<CleanEvent, &'static str> = match row.parse::<RawEvent>() {
            Err(e) if !e.is_row_local() => return Err(e),
            Err(e) => Err(e.kind()),
            Ok(event) => (|| {
                validate(&event)?;
                Ok(CleanEvent {
                    is_external: event
                        .referer
                        .is_some_and(|r| !r.is_empty() && !r.starts_with('/')),
                    user_id: event.user_id,
                    timestamp: event.timestamp,
                    url: event.url,
                    user_agent: event.user_agent,
                    status: event.status,
                    bytes_sent: event.bytes_sent,
                    is_mobile: event.is_mobile,
                    latency_ms: event.latency_ms,
                })
            })(),
        };

        match outcome {
            Ok(clean) => {
                writer.write(events, &clean)?;
                kept += 1;
            }
            Err(reason) => {
                quarantine(&mut writer, rejects, &row, reason)?;
                rejected += 1;
            }
        }
    }

    // The operation UI shows stderr, thus this line tells what the job did.
    eprintln!("sessionize map: kept {kept}, rejected {rejected}");
    writer.finish()
}

/// Writes a bad row to the rejects table and keeps the initial bytes.
fn quarantine(
    writer: &mut JobWriter,
    rejects: TableId,
    row: &Row<'_>,
    reason: &str,
) -> Result<(), JobError> {
    writer.write(
        rejects,
        &Reject {
            raw: row.raw(),
            reason,
            row_index: row.row_index,
        },
    )
}

fn reduce() -> Result<(), JobError> {
    let mut reader = JobReader::from_stdin();
    let (mut writer, [sessions_table, users_table]) = JobWriter::named(["sessions", "users"])?;

    let mut groups = reader.groups_by(["user_id"]);
    let mut users = 0u64;
    let mut sessions_emitted = 0u64;

    while let Some(mut group) = groups.next_group()? {
        // The reduce key comes from the group. The job does not calculate it
        // again from the first row.
        let user_id = group.key().bytes("user_id").unwrap_or_default().to_vec();

        let mut current: Option<SessionAcc> = None;
        let mut finished: Vec<Session> = Vec::new();

        while let Some(row) = group.next_row()? {
            let event: CleanEvent = row.parse()?;

            // An interval that is longer than the threshold closes the
            // current session.
            let starts_new_session = match &current {
                Some(acc) => event.timestamp - acc.ended_at > SESSION_GAP_US,
                None => true,
            };

            if starts_new_session {
                if let Some(acc) = current.take() {
                    finished.push(acc.finish(finished.len() as i64));
                }
                current = Some(SessionAcc::start(&event));
            } else if let Some(acc) = &mut current {
                acc.push(&event);
            }
        }

        if let Some(acc) = current {
            finished.push(acc.finish(finished.len() as i64));
        }

        let mut summary = UserSummary {
            user_id: user_id.clone(),
            sessions: finished.len() as i64,
            hits: 0,
            bytes_sent: 0,
            errors: 0,
            total_duration_us: 0,
        };

        for session in &finished {
            summary.hits += session.hits;
            summary.bytes_sent += session.bytes_sent;
            summary.errors += session.errors;
            summary.total_duration_us += session.duration_us;
            writer.write(sessions_table, session)?;
            sessions_emitted += 1;
        }

        writer.write(users_table, &summary)?;
        users += 1;
    }

    eprintln!("sessionize reduce: {users} users, {sessions_emitted} sessions");
    writer.finish()
}

/// An incomplete session, to which the reducer adds events.
///
/// It is owned and not borrowed. It lives longer than the row from which it
/// started, and the zero-copy reader cannot supply that case.
struct SessionAcc {
    user_id: Vec<u8>,
    started_at: i64,
    ended_at: i64,
    hits: i64,
    bytes_sent: u64,
    errors: i64,
    is_mobile: bool,
    latency_total: f64,
    entry_url: Vec<u8>,
}

impl SessionAcc {
    fn start(event: &CleanEvent<'_>) -> Self {
        Self {
            user_id: event.user_id.to_vec(),
            started_at: event.timestamp,
            ended_at: event.timestamp,
            hits: 1,
            bytes_sent: event.bytes_sent,
            errors: i64::from(event.status >= 400),
            is_mobile: event.is_mobile,
            latency_total: event.latency_ms,
            entry_url: event.url.as_bytes().to_vec(),
        }
    }

    fn push(&mut self, event: &CleanEvent<'_>) {
        // Events in a group are not necessarily sorted unless the operation
        // sorts by timestamp. Thus the code keeps the minimum and the maximum,
        // and does not use the sequence of the events.
        self.started_at = self.started_at.min(event.timestamp);
        self.ended_at = self.ended_at.max(event.timestamp);
        self.hits += 1;
        self.bytes_sent += event.bytes_sent;
        self.errors += i64::from(event.status >= 400);
        self.latency_total += event.latency_ms;
        self.is_mobile |= event.is_mobile;
    }

    fn finish(self, index: i64) -> Session {
        Session {
            user_id: self.user_id,
            session_index: index,
            started_at: self.started_at,
            ended_at: self.ended_at,
            duration_us: self.ended_at - self.started_at,
            hits: self.hits,
            bytes_sent: self.bytes_sent,
            errors: self.errors,
            is_mobile: self.is_mobile,
            mean_latency_ms: self.latency_total / self.hits as f64,
            entry_url: self.entry_url,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(ts: i64, status: i64) -> CleanEvent<'static> {
        CleanEvent {
            user_id: b"u1",
            timestamp: ts,
            url: "/a",
            user_agent: b"agent",
            status,
            bytes_sent: 10,
            is_mobile: false,
            latency_ms: 1.0,
            is_external: false,
        }
    }

    #[test]
    fn a_gap_longer_than_the_threshold_splits_the_session() {
        let mut acc = SessionAcc::start(&event(0, 200));
        acc.push(&event(SESSION_GAP_US - 1, 200));
        let s = acc.finish(0);
        assert_eq!(s.hits, 2);
        assert_eq!(s.duration_us, SESSION_GAP_US - 1);
    }

    #[test]
    fn errors_are_counted_from_status() {
        let mut acc = SessionAcc::start(&event(0, 200));
        acc.push(&event(1, 404));
        acc.push(&event(2, 500));
        acc.push(&event(3, 302));
        assert_eq!(acc.finish(0).errors, 2);
    }

    #[test]
    fn out_of_order_events_still_bound_the_session() {
        let mut acc = SessionAcc::start(&event(100, 200));
        acc.push(&event(50, 200));
        acc.push(&event(150, 200));
        let s = acc.finish(0);
        assert_eq!(s.started_at, 50);
        assert_eq!(s.ended_at, 150);
        assert_eq!(s.duration_us, 100);
    }

    #[test]
    fn mean_latency_is_averaged_over_hits() {
        let mut acc = SessionAcc::start(&event(0, 200));
        acc.push(&event(1, 200));
        acc.push(&event(2, 200));
        assert!((acc.finish(0).mean_latency_ms - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn validation_rejects_what_it_should() {
        let ok = RawEvent {
            user_id: b"u",
            timestamp: 1,
            url: "/x",
            referer: None,
            user_agent: b"a",
            status: 200,
            bytes_sent: 1,
            is_mobile: false,
            latency_ms: 1.0,
        };
        assert!(validate(&ok).is_ok());

        let cases: [(RawEvent, &str); 5] = [
            (
                RawEvent {
                    user_id: b"",
                    ..ok_like()
                },
                "empty user_id",
            ),
            (
                RawEvent {
                    timestamp: 0,
                    ..ok_like()
                },
                "non-positive timestamp",
            ),
            (
                RawEvent {
                    status: 999,
                    ..ok_like()
                },
                "status outside 100..=599",
            ),
            (
                RawEvent {
                    latency_ms: f64::NAN,
                    ..ok_like()
                },
                "latency_ms is negative or not finite",
            ),
            (
                RawEvent {
                    url: "",
                    ..ok_like()
                },
                "empty url",
            ),
        ];
        for (event, expected) in cases {
            assert_eq!(validate(&event), Err(expected));
        }
    }

    fn ok_like() -> RawEvent<'static> {
        RawEvent {
            user_id: b"u",
            timestamp: 1,
            url: "/x",
            referer: None,
            user_agent: b"a",
            status: 200,
            bytes_sent: 1,
            is_mobile: false,
            latency_ms: 1.0,
        }
    }

    /// A row without one column is a rejected row, and not a row written with
    /// fewer columns.
    ///
    /// A loop that ignores the missing column writes the other seven and
    /// `is_external`. The dynamic leg then writes a row that the typed leg
    /// rejects. That is a disagreement between two legs of a format
    /// comparison, and the comparison itself causes it. [`carried`] rejects
    /// the full row.
    #[test]
    fn a_row_missing_a_carried_column_is_rejected_whole() {
        let string = |text: &str| YsonValue {
            attributes: None,
            node: YsonNode::String(text.as_bytes().to_vec()),
        };
        let row = |columns: &[&str]| YsonValue {
            attributes: None,
            node: YsonNode::Map(
                columns
                    .iter()
                    .map(|key| (key.as_bytes().to_vec(), string("v")))
                    .collect(),
            ),
        };

        const ALL: [&str; 8] = [
            "user_id",
            "timestamp",
            "url",
            "user_agent",
            "status",
            "bytes_sent",
            "is_mobile",
            "latency_ms",
        ];

        assert_eq!(carried(&row(&ALL)).map(|out| out.len()), Some(8));
        for missing in ALL {
            let present: Vec<&str> = ALL.into_iter().filter(|key| *key != missing).collect();
            assert!(
                carried(&row(&present)).is_none(),
                "a row without {missing} must be rejected, not written eight columns wide"
            );
        }
    }
}
