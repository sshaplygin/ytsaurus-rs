//! `rich_path`: the columns and rows that a path can name, with a check
//! against a cluster.
//!
//! `TablePath::columns` and `TablePath::range` are attributes on the path, as
//! `<append=%true>` is. `tests/request_shape.rs` pins the request shapes
//! offline. This example does a check of the rows that come back. On a key of
//! two columns, `a..b` and `a..=b` are different by a full group of rows. The
//! cause is that `key` and `key_bound` compare a short key by different
//! rules.
//!
//! The example also does a check of the selections that the client does not
//! send. The tables stay in `//tmp/ytsaurus_rs_rich_path`.
//!
//! ```sh
//! export YT_PROXY=http://localhost:8000
//! cargo run -p ytsaurus-client --example rich_path
//! ```

use std::collections::BTreeMap;
use std::ops::Bound;
use std::process::ExitCode;

use serde::{Deserialize, Serialize};
use ytsaurus_client::{
    Client, ClientError, Column, ColumnType, Key, RowRange, SkiffFormat, SkiffSchema,
    SkiffSchemaRef, SkiffWireType, TablePath, TableSchema, yson_build,
};
use ytsaurus_skiff::Decoder as SkiffDecoder;

/// The location where the example keeps its tables.
const BASE: &str = "//tmp/ytsaurus_rs_rich_path";

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("\nrich_path failed: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), ClientError> {
    let client = Client::from_env()?;
    let visits = format!("{BASE}/visits");

    step("Preparing Cypress");
    client.remove_tree(BASE)?;
    client.create("map_node", BASE)?;
    // Two key columns: the two key selectors do not agree on a prefix of the
    // key, and a key of one column cannot show it.
    let schema = TableSchema::new([
        Column::new("host", ColumnType::Utf8).required().key(),
        Column::new("path", ColumnType::Utf8).required().key(),
        Column::new("n", ColumnType::Int64).required(),
    ]);
    client.create_table(&visits, &schema)?;
    client.write_table_rows(&visits, rows())?;
    check(
        "5 rows on a table keyed (host, path): a/x a/y b/x b/y c/x",
        summary(&client.read_table_rows::<Visit>(&visits)?) == "a/x a/y b/x b/y c/x",
    )?;

    step("Naming columns");
    // The code reads into a map, which shows the keys that each row has. A
    // struct gives an error on the fields that are not there.
    let only_n: Vec<BTreeMap<String, i64>> =
        client.read_table_rows(TablePath::new(&visits).columns(["n"]))?;
    check(
        "columns([n]) gives 5 rows of exactly one key",
        only_n.len() == 5 && only_n.iter().all(|row| row.keys().eq(["n"].iter())),
    )?;

    // An unknown column name is not an error. The column is only not there.
    // Thus an incorrect name reads without an error and decodes with fewer
    // fields.
    let with_typo: Vec<BTreeMap<String, i64>> =
        client.read_table_rows(TablePath::new(&visits).columns(["n", "nosuch"]))?;
    check(
        "a column the table does not have is not an error, just absent",
        with_typo == only_n,
    )?;

    step("Naming rows by index");
    check(
        "range(0..2) is rows 0 and 1, as `&rows[0..2]` would be",
        summary(&client.read_table_rows::<Visit>(TablePath::new(&visits).range(0..2))?)
            == "a/x a/y",
    )?;
    // "The specified ranges will be read sequentially, in the order in which
    // they are specified", thus the client must not sort them.
    check(
        "two ranges arrive in the order given, not in table order",
        summary(&client.read_table_rows::<Visit>(TablePath::new(&visits).range(3..4).range(0..1))?)
            == "b/y a/x",
    )?;

    step("Naming rows by key — where the two selectors disagree");
    // `keys(a..b)` sends `{key=[a]}` … `{key=[b]}`. The cluster compares a
    // short key with the full key of the row, one component at a time. When
    // the components are equal up to the end of the shorter key, the shorter
    // key is smaller. Thus the `b` group is not in the result.
    check(
        "keys(a..b) stops before host b: a/x a/y",
        summary(&client.read_table_rows::<Visit>(
            TablePath::new(&visits).range(RowRange::keys(Key::from("a")..Key::from("b"))),
        )?) == "a/x a/y",
    )?;

    // `keys(a..=b)` sends `{key=[a]}` … `{key_bound=["<=";[b]]}`. These are
    // two representations of a limit in one range entry, which the cluster
    // accepts. `key_bound` truncates the key of the row to the length of the
    // bound. Thus each row of host b compares equal to `[b]`, and `<=`
    // includes the full group.
    check(
        "keys(a..=b) takes all of host b, and the mixed key/key_bound entry is accepted",
        summary(&client.read_table_rows::<Visit>(
            TablePath::new(&visits).range(RowRange::keys(Key::from("a")..=Key::from("b"))),
        )?) == "a/x a/y b/x b/y",
    )?;

    // The same truncation in the other direction: `>` on a prefix removes the
    // full group.
    check(
        "keys((Excluded(a), Unbounded)) drops every row of host a, not one row",
        summary(
            &client.read_table_rows::<Visit>(TablePath::new(&visits).range(RowRange::keys((
                Bound::Excluded(Key::from("a")),
                Bound::Unbounded,
            ))))?,
        ) == "b/x b/y c/x",
    )?;

    // The difference is two rows, which is a full prefix group.
    let half_open = client
        .read_table_rows::<Visit>(
            TablePath::new(&visits).range(RowRange::keys(Key::from("a")..Key::from("b"))),
        )?
        .len();
    let inclusive = client
        .read_table_rows::<Visit>(
            TablePath::new(&visits).range(RowRange::keys(Key::from("a")..=Key::from("b"))),
        )?
        .len();
    check(
        &format!("a..b is {half_open} rows and a..=b is {inclusive}: a group apart, not a row"),
        inclusive - half_open == 2,
    )?;

    step("The exact selector");
    check(
        "exact_key(a) is every row of host a",
        summary(&client.read_table_rows::<Visit>(
            TablePath::new(&visits).range(RowRange::exact_key(Key::from("a"))),
        )?) == "a/x a/y",
    )?;
    check(
        "and says the same as keys(a..=a), which is what its doc claims",
        client.read_table_rows::<Visit>(
            TablePath::new(&visits).range(RowRange::exact_key(Key::from("a"))),
        )? == client.read_table_rows::<Visit>(
            TablePath::new(&visits).range(RowRange::keys(Key::from("a")..=Key::from("a"))),
        )?,
    )?;
    // A full key selects one row.
    let full = Key::new([yson_build::string("a"), yson_build::string("/y")]);
    check(
        "a full key selects the single row it names",
        summary(
            &client.read_table_rows::<Visit>(
                TablePath::new(&visits).range(RowRange::exact_key(full)),
            )?,
        ) == "a/y",
    )?;

    step("Columns and rows together, including through Skiff");
    check(
        "columns and a range on one path narrow both ways",
        client
            .read_table_rows::<BTreeMap<String, i64>>(
                TablePath::new(&visits).columns(["n"]).range(1..3),
            )?
            .len()
            == 2,
    )?;
    // The columns of a Skiff read are the fields of its format, thus the
    // cluster gets `<columns=[n];ranges=[…]>` on one path. The code counts
    // the rows: if the cluster accepts a range and then does not apply it,
    // the answer is the full table.
    let skiff = client.read_skiff_table(TablePath::new(&visits).range(0..2), &n_only())?;
    check(
        "a Skiff read merges its schema's columns with a typed row range: 2 rows of the 5",
        skiff_rows(&skiff)? == 2,
    )?;

    step("A read still takes a string-spelled selection verbatim");
    // A string, for example `//tmp/t[#0:#2]`, goes through with no parsing,
    // and the cluster obeys it.
    check(
        "//…[#0:#2] reads the first two rows, as it always did",
        summary(&client.read_table_rows::<Visit>(format!("{visits}[#0:#2]"))?) == "a/x a/y",
    )?;
    // This is also true on a Skiff read. The `<columns=[n]>` that the client
    // makes and a string `[…]` select different things, thus the cluster
    // accepts the two.
    let ranged_skiff = client.read_skiff_table(format!("{visits}[#0:#2]"), &n_only())?;
    check(
        "a Skiff read takes a string-spelled range: 2 rows from the string, columns from the schema",
        skiff_rows(&ranged_skiff)? == 2,
    )?;
    // A string row range and typed columns also combine. The row count is
    // the check of the first. The keys of each row are the check of the
    // second.
    let both: Vec<BTreeMap<String, i64>> =
        client.read_table_rows(TablePath::new(format!("{visits}[#0:#2]")).columns(["n"]))?;
    check(
        "a string-spelled range and a typed column selection combine: 2 rows of exactly n",
        both.len() == 2 && both.iter().all(|row| row.keys().eq(["n"].iter())),
    )?;

    step("An empty projection counts rows without reading any of them");
    // `columns([])` counts the rows of a range or a key window at a small
    // cost. `row_count` reads `@row_count`, which is for the full table.
    check(
        "columns([]) over a row range answers one empty record per row",
        client
            .read_table_rows::<BTreeMap<String, i64>>(
                TablePath::new(&visits)
                    .columns(Vec::<String>::new())
                    .range(1..3),
            )?
            .len()
            == 2,
    )?;
    check(
        "and over a key range, where @row_count has nothing to say",
        client
            .read_table_rows::<BTreeMap<String, i64>>(
                TablePath::new(&visits)
                    .columns(Vec::<String>::new())
                    .range(RowRange::keys(Key::from("a")..Key::from("c"))),
            )?
            .len()
            == 4,
    )?;

    step("And the shapes this client refuses to send");
    // A write with a read selection: the cluster does not apply the selection
    // and replaces the full table with a 200. The client gives the error
    // locally, and the check of the table after that shows that the client
    // sent nothing.
    refused(
        "a write that names a row range",
        client.write_table_rows(TablePath::new(&visits).range(0..2), rows()),
    )?;
    refused(
        "a write whose path string spells a range",
        client.write_table_rows(format!("{visits}[#0:#2]"), rows()),
    )?;
    check(
        "and the table is untouched: still 5 rows",
        client.row_count(&visits)? == 5,
    )?;

    // The same type of selection, written two times:
    // `<ranges=[…]>"//tmp/t[#0:#2]"`. The cluster uses the attribute and
    // discards the part of the string, with a 200. The client does not send
    // that. Thus the check here is that the cluster obeys a string block
    // when the block is alone.
    check(
        "a path string's own `<columns=[n]>` is honoured when nothing is added",
        client
            .read_table_rows::<BTreeMap<String, i64>>(format!("<columns=[n]>{visits}"))?
            .iter()
            .all(|row| row.len() == 1 && row.contains_key("n")),
    )?;
    refused(
        "a read spelling a row selection twice, once in the string and once typed",
        client.read_table_rows::<Visit>(TablePath::new(format!("{visits}[#0:#2]")).range(0..2)),
    )?;
    refused(
        "a Skiff read whose path string names columns — its format already does",
        client.read_skiff_table(format!("{visits}{{n}}"), &n_only()),
    )?;
    // A path string that starts with an attribute block. The contents of the
    // block are not important: the client does not parse the block. If the
    // block names the attribute that the client adds, the cluster discards
    // the attribute of the caller with no message.
    refused(
        "a typed range on a path whose string already opens with `<…>`",
        client
            .read_table_rows::<Visit>(TablePath::new(format!("<columns=[n]>{visits}")).range(0..2)),
    )?;

    // A range with its limits in the incorrect sequence comes back empty with
    // a 200. The cluster changes a negative row index to 0, and the read
    // comes back with real rows. The code makes `5..3` from variables because
    // clippy rejects the literal.
    let (from, to) = (5_i64, 3_i64);
    refused(
        "range(5..3), as `&rows[5..3]` would be",
        client.read_table_rows::<Visit>(TablePath::new(&visits).range(from..to)),
    )?;
    refused(
        "range(-5..2), which the cluster would have read as range(0..2)",
        client.read_table_rows::<Visit>(TablePath::new(&visits).range(-5..2)),
    )?;
    refused(
        "keys(b..a), the same mistake in the other selector",
        client.read_table_rows::<Visit>(
            TablePath::new(&visits).range(RowRange::keys(Key::from("b")..Key::from("a"))),
        ),
    )?;
    // The cause of the error: a negative lower limit reads from row 0.
    check(
        "and the cluster really does clamp: <ranges=[{lower_limit={row_index=-5}}]> is all 5 rows",
        client
            .read_table_rows::<Visit>(format!(
                "<ranges=[{{lower_limit={{row_index=-5}}}}]>{visits}"
            ))?
            .len()
            == 5,
    )?;

    println!(
        "\nThe rule to carry away: on a key *prefix*, `<=` takes the whole group and `>` drops it."
    );
    println!("Tables left at {BASE}");
    Ok(())
}

/// One row of the visits table.
#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct Visit {
    host: String,
    path: String,
    n: i64,
}

/// The five rows that each check above uses, in key sequence.
fn rows() -> impl Iterator<Item = Visit> {
    [
        ("a", "/x"),
        ("a", "/y"),
        ("b", "/x"),
        ("b", "/y"),
        ("c", "/x"),
    ]
    .into_iter()
    .enumerate()
    .map(|(n, (host, path))| Visit {
        host: host.to_owned(),
        path: path.to_owned(),
        n: n as i64 + 1,
    })
}

/// The rows as `host/path host/path …`, thus a check has the same form as
/// the table.
fn summary(rows: &[Visit]) -> String {
    rows.iter()
        .map(|row| format!("{}{}", row.host, row.path))
        .collect::<Vec<_>>()
        .join(" ")
}

/// A Skiff format that names one column of the table.
fn n_only() -> SkiffFormat {
    SkiffFormat::new(vec![SkiffSchemaRef::Inline(SkiffSchema::tuple([
        SkiffSchema::named("n", SkiffWireType::Int64),
    ]))])
    .expect("one named tuple is a valid format")
}

/// The number of rows in a Skiff answer.
///
/// The code decodes the rows and does not divide the byte count.
fn skiff_rows(stream: &[u8]) -> Result<usize, ClientError> {
    let mut decoder = SkiffDecoder::new(stream, n_only());
    let mut rows = 0;
    while decoder
        .skip_row()
        .map_err(|error| ClientError::decode("read_skiff_table", error.to_string()))?
        .is_some()
    {
        rows += 1;
    }
    Ok(rows)
}

/// Makes sure that the client stopped a call locally, before it sent a
/// request.
///
/// `ClientError::Config` is the assertion: an answer from a cluster gives
/// `Transport` or `Cluster`.
fn refused<T>(what: &str, outcome: Result<T, ClientError>) -> Result<(), ClientError> {
    match outcome {
        Ok(_) => {
            eprintln!("   FAIL {what} was not refused");
            Err(ClientError::Config(format!("{what} was allowed through")))
        }
        Err(ClientError::Config(reason)) => {
            done(what);
            println!("   {}", first_line(&reason));
            Ok(())
        }
        Err(other) => {
            eprintln!("   FAIL {what} failed elsewhere: {other}");
            Err(other)
        }
    }
}

fn first_line(message: &str) -> &str {
    message.lines().next().unwrap_or(message)
}

fn step(what: &str) {
    println!("\n== {what}");
}

fn done(what: &str) {
    println!("   ok {what}");
}

fn check(what: &str, passed: bool) -> Result<(), ClientError> {
    if passed {
        done(what);
        return Ok(());
    }
    eprintln!("   FAIL {what}");
    Err(ClientError::Config(format!("check failed: {what}")))
}
