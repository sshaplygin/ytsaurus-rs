use std::io::Cursor;

use ytsaurus_job::{JobError, SkiffJobReader};
use ytsaurus_skiff::{Encoder, Format, Schema, SchemaRef, Value, WireType};

fn optional_index(name: &str) -> Schema {
    Schema {
        wire_type: WireType::Variant8,
        name: Some(name.to_owned()),
        children: vec![
            Schema::leaf(WireType::Nothing),
            Schema::leaf(WireType::Int64),
        ],
    }
}

fn schema() -> Schema {
    Schema::tuple([
        Schema::named("$key_switch", WireType::Boolean),
        optional_index("$row_index"),
        optional_index("$range_index"),
        Schema::named("count", WireType::Uint64),
    ])
}

fn format(schema: Schema) -> Format {
    Format::new(vec![SchemaRef::Inline(schema)]).unwrap()
}

fn hex_fixture(input: &str) -> Vec<u8> {
    let digits: String = input
        .lines()
        .filter_map(|line| line.split('#').next())
        .flat_map(str::chars)
        .filter(|character| !character.is_ascii_whitespace())
        .collect();
    assert_eq!(
        digits.len() % 2,
        0,
        "fixture has an odd number of hex digits"
    );
    (0..digits.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&digits[index..index + 2], 16).unwrap())
        .collect()
}

#[test]
fn extracts_skiff_system_columns_from_each_row() {
    let input = hex_fixture(include_str!(
        "../../../tests/skiff-go-interop/control_rows.hex"
    ));

    let mut reader = SkiffJobReader::new(Cursor::new(input), format(schema())).unwrap();
    let first = reader.next_row().unwrap().unwrap();
    assert_eq!(first.table_index, 0);
    assert_eq!(first.row_index, Some(2));
    assert_eq!(first.range_index, Some(0));
    assert!(!first.key_switch);
    assert_eq!(first.value(), &Value::Tuple(vec![Value::Uint64(7)]));

    let second = reader.next_row().unwrap().unwrap();
    assert_eq!(second.row_index, Some(3));
    assert_eq!(second.range_index, Some(3));
    assert!(second.key_switch);
    assert_eq!(second.into_value(), Value::Tuple(vec![Value::Uint64(11)]));
    assert_eq!(reader.next_row().unwrap(), None);
}

#[test]
fn rejects_a_system_column_after_data() {
    let schema = Schema::tuple([
        Schema::named("count", WireType::Uint64),
        Schema::named("$key_switch", WireType::Boolean),
    ]);

    assert!(matches!(
        SkiffJobReader::new(Cursor::new(Vec::new()), format(schema)),
        Err(JobError::BadSkiffSchema { table: 0, .. })
    ));
}

#[test]
fn indexes_are_none_for_a_table_without_the_columns() {
    let plain = Schema::tuple([Schema::named("count", WireType::Uint64)]);
    let keyed = Schema::tuple([
        Schema::named("$key_switch", WireType::Boolean),
        Schema::named("count", WireType::Uint64),
    ]);
    let input_format = Format::new(vec![
        SchemaRef::Inline(plain.clone()),
        SchemaRef::Inline(keyed.clone()),
    ])
    .unwrap();

    let mut first = Encoder::new(Vec::new(), plain.clone()).unwrap();
    first.write(&Value::Tuple(vec![Value::Uint64(1)])).unwrap();
    first.write(&Value::Tuple(vec![Value::Uint64(2)])).unwrap();
    let mut second = Encoder::new(Vec::new(), keyed).unwrap();
    second
        .write(&Value::Tuple(vec![Value::Boolean(true), Value::Uint64(3)]))
        .unwrap();

    let mut input = first.into_inner().unwrap();
    let mut keyed_bytes = second.into_inner().unwrap();
    // `Encoder` always gives its one table the tag zero. This line changes the
    // framing tag of this row to table one, as YTsaurus does on a multiplexed
    // input stream.
    keyed_bytes[..2].copy_from_slice(&1_u16.to_le_bytes());
    input.extend_from_slice(&keyed_bytes);

    let mut reader = SkiffJobReader::new(Cursor::new(input), input_format).unwrap();
    let first = reader.next_row().unwrap().unwrap();
    let second = reader.next_row().unwrap().unwrap();
    let third = reader.next_row().unwrap().unwrap();

    assert_eq!((first.table_index, first.row_index), (0, None));
    assert_eq!((second.table_index, second.row_index), (0, None));
    assert_eq!((third.table_index, third.row_index), (1, None));
    for row in [&first, &second, &third] {
        assert_eq!(row.range_index, None);
    }
    assert!(third.key_switch);
}

fn absent() -> Value {
    Value::Variant {
        tag: 0,
        value: Box::new(Value::Nothing),
    }
}

fn present(index: i64) -> Value {
    Value::Variant {
        tag: 1,
        value: Box::new(Value::Int64(index)),
    }
}

/// Writes `rows` of `($row_index, $range_index)` with `schema()`, and reads
/// the indexes that the reader gives.
fn read_indexes(rows: &[(Value, Value)]) -> Vec<(Option<i64>, Option<i64>)> {
    let mut encoder = Encoder::new(Vec::new(), schema()).unwrap();
    for (count, (row_index, range_index)) in (0_u64..).zip(rows) {
        encoder
            .write(&Value::Tuple(vec![
                Value::Boolean(false),
                row_index.clone(),
                range_index.clone(),
                Value::Uint64(count),
            ]))
            .unwrap();
    }
    let input = encoder.into_inner().unwrap();
    let mut reader = SkiffJobReader::new(Cursor::new(input), format(schema())).unwrap();
    let mut indexes = Vec::new();
    while let Some(row) = reader.next_row().unwrap() {
        indexes.push((row.row_index, row.range_index));
    }
    indexes
}

#[test]
fn row_index_is_none_until_the_stream_sends_one_then_counts_from_it() {
    let indexes = read_indexes(&[
        (absent(), absent()),
        (present(40), absent()),
        (absent(), absent()),
        (absent(), absent()),
    ]);

    let row_indexes: Vec<_> = indexes.iter().map(|(row, _)| *row).collect();
    assert_eq!(row_indexes, [None, Some(40), Some(41), Some(42)]);
}

#[test]
fn range_index_is_zero_until_the_stream_names_a_range() {
    let indexes = read_indexes(&[
        (absent(), absent()),
        (absent(), present(2)),
        (absent(), absent()),
    ]);

    let range_indexes: Vec<_> = indexes.iter().map(|(_, range)| *range).collect();
    assert_eq!(range_indexes, [Some(0), Some(2), Some(2)]);
}

/// One row of `schema()` for input table `table`.
fn row_of_table(table: u16, row_index: Value, range_index: Value) -> Vec<u8> {
    let mut encoder = Encoder::new(Vec::new(), schema()).unwrap();
    encoder
        .write(&Value::Tuple(vec![
            Value::Boolean(false),
            row_index,
            range_index,
            Value::Uint64(0),
        ]))
        .unwrap();
    let mut bytes = encoder.into_inner().unwrap();
    // An encoder with one table writes table index 0 as the first variant16
    // tag.
    bytes[..2].copy_from_slice(&table.to_le_bytes());
    bytes
}

#[test]
fn indexes_are_kept_per_input_table() {
    let mut input = row_of_table(0, present(10), present(2));
    input.extend(row_of_table(1, absent(), absent()));
    input.extend(row_of_table(0, absent(), absent()));
    let format = Format::new(vec![
        SchemaRef::Inline(schema()),
        SchemaRef::Inline(schema()),
    ])
    .unwrap();
    let mut reader = SkiffJobReader::new(Cursor::new(input), format).unwrap();
    let mut indexes = Vec::new();
    while let Some(row) = reader.next_row().unwrap() {
        indexes.push((row.table_index, row.row_index, row.range_index));
    }

    assert_eq!(
        indexes,
        [
            (0, Some(10), Some(2)),
            (1, None, Some(0)),
            (0, Some(11), Some(2)),
        ]
    );
}
