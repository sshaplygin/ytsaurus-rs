//! The interface as another crate sees it.
//!
//! `#[non_exhaustive]` only bites outside the defining crate, so these are an
//! integration test: inside the crate a `match` without a `_` arm compiles
//! whatever the attribute says. Without the attribute each `_` arm below is
//! unreachable, which `deny(unreachable_patterns)` makes a compile error.
//!
//! The struct variants of `JobError` are checked by the `compile_fail` doctests
//! in `src/non_exhaustive_variants.rs` instead: no lint, rustc's or clippy's,
//! flags a `..` that a variant pattern does not need.

#![deny(unreachable_patterns)]

use std::io::Cursor;

use ytsaurus_job::{
    Event, JobReader, JobWriter, WorkerEvent, WorkerReader, WorkerRow, WorkerWriter,
};
use ytsaurus_yson::YsonFormat;

const STREAM: &[u8] = b"{a=1};<key_switch=%true>#;{a=2};";

/// A `match` on `Event` here needs the `_` arm: YTsaurus can add control
/// records.
#[test]
fn a_match_on_an_event_needs_a_wildcard_arm() {
    let mut reader = JobReader::text(Cursor::new(STREAM));
    let mut seen = Vec::new();
    while let Some(event) = reader.next_event().unwrap() {
        seen.push(match event {
            Event::Row(_) => "row",
            Event::KeySwitch => "key switch",
            _ => "unknown",
        });
    }
    assert_eq!(seen, ["row", "key switch", "row"]);
}

/// The worker enums wrap one variant per [`ytsaurus_format::DataFormat`],
/// which is itself `#[non_exhaustive]`: a third format adds a variant to each.
#[test]
fn a_match_on_a_worker_enum_needs_a_wildcard_arm() {
    let mut reader = WorkerReader::new(
        Cursor::new(STREAM),
        ytsaurus_format::DataFormat::text_yson(),
    )
    .unwrap();
    let reader_kind = match &reader {
        WorkerReader::Yson(_) => "yson",
        WorkerReader::Skiff(_) => "skiff",
        _ => "unknown",
    };
    let event = reader.next_event().unwrap().unwrap();
    let event_kind = match event {
        WorkerEvent::Yson(_) => "yson",
        WorkerEvent::Skiff(_) => "skiff",
        _ => "unknown",
    };
    let row_kind = match WorkerRow::YsonRaw(b"{a=1}") {
        WorkerRow::YsonRaw(_) => "yson",
        WorkerRow::Skiff(_) => "skiff",
        _ => "unknown",
    };
    let writer = WorkerWriter::Yson(JobWriter::from_writers(
        vec![Box::new(Vec::new())],
        YsonFormat::Text,
    ));
    let writer_kind = match &writer {
        WorkerWriter::Yson(_) => "yson",
        WorkerWriter::Skiff(_) => "skiff",
        _ => "unknown",
    };
    assert_eq!(
        [reader_kind, event_kind, row_kind, writer_kind],
        ["yson"; 4]
    );
}
