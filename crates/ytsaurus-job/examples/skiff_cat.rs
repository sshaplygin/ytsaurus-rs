//! `skiff_cat` — a dynamic Skiff identity mapper.
//!
//! It is small by design. It reads and writes one `string32` column with the
//! same validated schema, and the bytes can be non-UTF-8. The `skiff_launch`
//! example of `ytsaurus-client` makes the table that agrees with this schema.
//! It also selects Skiff for the map operation and does a check of the decoded
//! result.

use ytsaurus_job::{DataFormat, WorkerEvent, WorkerReader, WorkerRow, WorkerWriter};
use ytsaurus_skiff::{Format, Schema, SchemaRef, WireType};

/// The dynamic Skiff table format with one column that this worker reads and
/// writes.
///
/// `value` is `string32` by design. Thus the offline example and the cluster
/// example show that all bytes, and not only UTF-8 bytes, stay the same
/// through the worker path.
///
/// This file declares the schema and does not share it with
/// `tests/skiff_cat_e2e.rs`, which declares the same schema. A test that gets
/// its fixture from the code that it examines always agrees with that code.
/// Two independent declarations must agree with each other. For the same
/// cause, `run_e2e.sh` reads the tables with the official Python client.
fn skiff_passthrough_format() -> Format {
    Format::new(vec![SchemaRef::Inline(Schema::tuple([Schema::named(
        "value",
        WireType::String32,
    )]))])
    .expect("the fixed skiff_cat table schema is valid")
}

fn main() {
    ytsaurus_job::run(|| {
        let format = DataFormat::skiff(skiff_passthrough_format());
        let mut reader = WorkerReader::from_stdin(format.clone())?;
        let mut writer = WorkerWriter::descriptors(format, 1)?;

        while let Some(event) = reader.next_event()? {
            let WorkerEvent::Skiff(row) = event else {
                unreachable!("the reader was configured for Skiff");
            };
            writer.write(0, WorkerRow::Skiff(row.value()))?;
        }

        writer.finish()
    });
}
