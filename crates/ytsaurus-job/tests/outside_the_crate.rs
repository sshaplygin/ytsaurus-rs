//! The interface as a different crate sees it.
//!
//! `#[non_exhaustive]` has an effect only in a crate that does not declare the
//! type, thus these tests are an integration test. In the crate that declares
//! the type, a `match` without a `_` arm compiles with or without the
//! attribute. Without the attribute, each `_` arm in this file is unreachable,
//! and `deny(unreachable_patterns)` makes that a compile error.
//!
//! The `compile_fail` doctests in `src/non_exhaustive_variants.rs` examine the
//! struct variants of `JobError`. No lint of rustc or of clippy finds a `..`
//! that is not necessary in a variant pattern.

#![deny(unreachable_patterns)]

use std::io::Cursor;

use ytsaurus_job::{
    Event, JobReader, JobWriter, WorkerEvent, WorkerReader, WorkerRow, WorkerWriter,
};
use ytsaurus_yson::YsonFormat;

const STREAM: &[u8] = b"{a=1};<key_switch=%true>#;{a=2};";

/// A `match` on `Event` here must have the `_` arm, because YTsaurus can add
/// control records.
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

/// Each worker enum has one variant for each [`ytsaurus_format::DataFormat`],
/// which is itself `#[non_exhaustive]`. A third format adds a variant to each
/// enum.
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
