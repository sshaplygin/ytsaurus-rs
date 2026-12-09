//! Table paths that have attributes.
//!
//! A YTsaurus path is a YSON value, and the attributes on it change what a
//! command does. `<append=%true>//tmp/log` adds rows, where `//tmp/log`
//! replaces them. `columns` and `ranges` select a part of a table on a read.
//! [`TablePath`] makes these paths, and `From<&str>` keeps a plain path plain.
//! The syntax is that of the
//! [rich YPath reference](https://ytsaurus.tech/docs/en/user-guide/storage/ypath),
//! as `ypath.Rich` of the Go SDK renders it.

use std::ops::{Bound, RangeBounds};

use ytsaurus_yson::{YsonFormat, YsonNode, YsonValue};

use crate::yson_build;

/// A table to read from or write to, and which part of it.
///
/// ```
/// # use ytsaurus_client::TablePath;
/// let replace = TablePath::from("//tmp/log");
/// let add = TablePath::new("//tmp/log").append();
/// let head = TablePath::new("//tmp/log").columns(["host", "status"]).range(0..100);
/// ```
///
/// Append is a write attribute. Columns and ranges are read attributes, as in
/// the C++ `TRichYPath` and the Go `ypath.Rich`. The client does not parse the
/// path string. Each refusal in this list replaces a 200 with no message
/// ([Selecting columns and rows on a path](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#selecting-columns-and-rows-on-a-path)):
///
/// - A write refuses a typed selection, because the cluster ignores it and
///   replaces all of the table.
/// - A write refuses a string that starts with `<…>` or has an unescaped `[`
///   or `{`. A read sends such a string with no change.
/// - A read refuses a typed selection of a type that the string has (`{…}`
///   columns, `[…]` rows). It also refuses each typed selection on a string
///   that starts with `<…>`.
/// - A read refuses a [`RowRange`] with a negative row index, or one that ends
///   before it starts.
#[derive(Debug, Clone, PartialEq)]
pub struct TablePath {
    path: String,
    append: bool,
    columns: Option<Vec<String>>,
    ranges: Vec<RowRange>,
}

impl TablePath {
    /// A path that names all of the table. A write **replaces** the contents
    /// of the table, and a read returns each row of each column. These are
    /// the defaults in all of YTsaurus.
    #[must_use]
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            append: false,
            columns: None,
            ranges: Vec::new(),
        }
    }

    /// Adds rows to the table and does not replace it. The table must be
    /// there, or the cluster answers
    /// `Error getting basic attributes of user objects`. A sorted table stays
    /// sorted: the cluster refuses a row with a key that is less than the last
    /// key, with `Sort order violation`. More data is in
    /// [Appending to a table](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#appending-to-a-table).
    #[must_use]
    pub fn append(mut self) -> Self {
        self.append = true;
        self
    }

    /// Reads only the named columns, as the `columns` attribute of the path.
    /// Only read commands use that attribute. A second call replaces the
    /// selection.
    ///
    /// A column that the table does not have is not an error: the rows arrive
    /// without it. Thus an incorrect name gives a map with fewer entries, and
    /// gives an error only for a struct. The client sends an empty selection,
    /// and the answer is one empty map for each row. That is the row count of
    /// a range with no column bytes, which
    /// [`Client::row_count`](crate::Client::row_count) cannot give.
    #[must_use]
    pub fn columns(mut self, columns: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.columns = Some(columns.into_iter().map(Into::into).collect());
        self
    }

    /// Reads only the rows that a [`RowRange`] selects. After more than one
    /// call, the cluster reads the ranges one after the other, in the sequence
    /// of the calls. Plain Rust ranges convert:
    ///
    /// ```
    /// # use ytsaurus_client::{Key, RowRange, TablePath};
    /// let first_two = TablePath::new("//tmp/t").range(0..2);
    /// let from_key = TablePath::new("//tmp/t")
    ///     .range(RowRange::keys(Key::from("alice")..Key::from("bob")));
    /// ```
    #[must_use]
    pub fn range(mut self, range: impl Into<RowRange>) -> Self {
        self.ranges.push(range.into());
        self
    }

    /// Tells if a caller called [`TablePath::append`]. It is `false` for a
    /// string that has `<append=%true>` in it, which a write refuses.
    #[must_use]
    pub fn is_append(&self) -> bool {
        self.append
    }

    /// The columns that [`TablePath::columns`] selected, if there are some.
    #[must_use]
    pub fn selected_columns(&self) -> Option<&[String]> {
        self.columns.as_deref()
    }

    /// The ranges that [`TablePath::range`] added, in the sequence in which
    /// the cluster reads them.
    #[must_use]
    pub fn selected_ranges(&self) -> &[RowRange] {
        &self.ranges
    }

    /// The path itself, without the attributes.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.path
    }

    /// The path in the form of the command parameter: a bare string when
    /// there are no attributes.
    pub(crate) fn to_yson(&self) -> YsonValue {
        let path = yson_build::string(&self.path);
        let mut attributes: Vec<(&str, YsonValue)> = Vec::new();
        if self.append {
            attributes.push(("append", yson_build::boolean(true)));
        }
        if let Some(columns) = &self.columns {
            attributes.push((
                "columns",
                yson_build::list(columns.iter().map(yson_build::string)),
            ));
        }
        if !self.ranges.is_empty() {
            attributes.push((
                "ranges",
                yson_build::list(self.ranges.iter().map(RowRange::to_yson)),
            ));
        }
        if attributes.is_empty() {
            path
        } else {
            yson_build::with_attributes(path, attributes)
        }
    }

    /// The cause for which a write must not send this path. The causes are a
    /// typed selection, a `<…>` block at the start, and an unescaped `[` or
    /// `{` in the string. The cluster ignores a selection on a write and
    /// replaces all of the table with a 200.
    pub(crate) fn write_refusal(&self) -> Option<String> {
        if self.columns.is_some() {
            return Some(format!(
                "{self}: a write cannot select columns — the cluster ignores the \
                 `columns` attribute on a write and writes whole rows, reporting \
                 success; column selection belongs on reads"
            ));
        }
        if !self.ranges.is_empty() {
            return Some(format!(
                "{self}: a write cannot take a row range — the cluster ignores the \
                 `ranges` attribute on a write and replaces the whole table with a \
                 200, which is silent data loss; ranges belong on reads"
            ));
        }
        if self.path.starts_with('<') {
            return Some(format!(
                "{}: this client does not parse attributes out of a path string, and \
                 that one syntax hides two opposite outcomes on a write — the cluster \
                 honours `<append=%true>` there, as it did before this type existed, \
                 and silently ignores `<ranges=…>` or `<columns=…>` while replacing \
                 the whole table with a 200. Refusing is the only answer that is right \
                 for both: use TablePath::append() to append, or Client::raw_command \
                 for any other write attribute",
                self.path
            ));
        }
        if let Some(selector) = first_unescaped_selector(&self.path) {
            return Some(format!(
                "{}: `{selector}` in the path string is rich YPath selection syntax, \
                 which the cluster silently ignores on a write — \
                 write_table(\"//tmp/t[#0:#2]\", …) replaced the whole table and \
                 answered 200 — so a write takes a bare path; select rows and \
                 columns on reads, with TablePath::range and TablePath::columns \
                 (a literal `[` or `{{` in a node name is escaped as `\\[` / `\\{{`)",
                self.path
            ));
        }
        None
    }

    /// The cause for which a read must not send this path. The causes are a
    /// range that asks for rows that no table has, and a typed selection that
    /// conflicts with the string ([`TablePath::selection_conflict`]).
    pub(crate) fn read_refusal(&self) -> Option<String> {
        for range in &self.ranges {
            if let Some(reason) = range.refusal() {
                return Some(format!("{}: {reason}", self.path));
            }
        }
        self.selection_conflict(
            self.columns.is_some(),
            !self.ranges.is_empty(),
            "TablePath::columns",
            "TablePath::range",
        )
    }

    /// The cause for which this path string cannot have the attributes that
    /// the command adds.
    ///
    /// The string goes as a YSON string node, and the attributes are on the
    /// node (`<columns=[n]>"//tmp/t{k}"`). The cluster uses the outer
    /// attribute and answers 200. Thus the method refuses a type of selection
    /// that the string has, because the cluster discards the part in the
    /// string with no message. Different types combine and pass. The method
    /// refuses a `<…>` at the start because this client does not parse it to
    /// find which attribute it names.
    ///
    /// `columns_source` and `rows_source` name the code that adds each
    /// attribute, because a Skiff read makes `columns` from the fields of its
    /// format.
    pub(crate) fn selection_conflict(
        &self,
        adding_columns: bool,
        adding_rows: bool,
        columns_source: &str,
        rows_source: &str,
    ) -> Option<String> {
        if !adding_columns && !adding_rows {
            return None;
        }
        if self.path.starts_with('<') {
            return Some(format!(
                "{}: the path string opens with an attribute block, and this client \
                 does not parse it, so it cannot tell whether that block names the \
                 same attribute this command is about to add. If it does, the added \
                 one wins and the block's is discarded silently, at 200 — measured, \
                 `<columns=[k]>\"<columns=[n]>//tmp/t\"` read column `k` and said \
                 nothing about `n`. Give the command a bare path and say the \
                 attributes once, with TablePath",
                self.path
            ));
        }
        // One string can have the two (`//tmp/t{a}[#0:#2]`), and thus the code
        // examines each.
        let spelled = unescaped_selectors(&self.path);
        if adding_columns && spelled.columns {
            return Some(format!(
                "{}: the path string already selects columns with `{{…}}`, and this \
                 client does not parse it; the `columns` attribute {columns_source} \
                 adds would be the second column selection on one path, and the \
                 added attribute wins — measured, `<columns=[n]>\"//tmp/t{{k}}\"` read \
                 column `n` and discarded the `{{k}}` without a word, at 200. Say the \
                 column selection once",
                self.path
            ));
        }
        if adding_rows && spelled.rows {
            return Some(format!(
                "{}: the path string already selects rows with `[…]`, and this client \
                 does not parse it; the `ranges` attribute {rows_source} adds would be \
                 the second row selection on one path, and the added attribute wins — \
                 measured, `<ranges=[…0:2]>\"//tmp/t[#3:#5]\"` read rows 0-1 and \
                 discarded the `[#3:#5]` without a word, at 200. Say the row \
                 selection once",
                self.path
            ));
        }
        None
    }
}

/// The first unescaped `[` or `{` in a path string. It is selection syntax,
/// because rich YPath escapes a literal one (and `\\`) with a backslash.
fn first_unescaped_selector(path: &str) -> Option<char> {
    let mut bytes = path.bytes();
    while let Some(byte) = bytes.next() {
        match byte {
            b'\\' => {
                bytes.next();
            }
            b'[' => return Some('['),
            b'{' => return Some('{'),
            _ => {}
        }
    }
    None
}

/// The selections that a path string has. One string can have the two, and
/// only a type that is added a second time conflicts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Selectors {
    /// An unescaped `[`: a row range.
    rows: bool,
    /// An unescaped `{`: a column selection.
    columns: bool,
}

fn unescaped_selectors(path: &str) -> Selectors {
    let mut found = Selectors {
        rows: false,
        columns: false,
    };
    let mut bytes = path.bytes();
    while let Some(byte) = bytes.next() {
        match byte {
            b'\\' => {
                bytes.next();
            }
            b'[' => found.rows = true,
            b'{' => found.columns = true,
            _ => {}
        }
    }
    found
}

/// One entry of the `ranges` attribute of a path: the rows to read, by one of
/// the selectors of the
/// [rich YPath reference](https://ytsaurus.tech/docs/en/user-guide/storage/ypath):
///
/// - [`RowRange::rows`]: by row index. Plain Rust ranges convert through
///   `Into`.
/// - [`RowRange::keys`]: by key, on a sorted table.
/// - [`RowRange::exact_key`]: the rows with a key that starts with a tuple.
///
/// No constructor mixes `exact` with a limit. A read refuses a negative row
/// index, which the cluster clamps to 0. It also refuses a range that ends
/// before it starts, for which the cluster answers with no rows. The client
/// sends an empty range, for example `5..5`.
#[derive(Debug, Clone, PartialEq)]
pub struct RowRange {
    lower: Option<Limit>,
    upper: Option<Limit>,
    exact: Option<Limit>,
}

impl RowRange {
    /// Rows by index: `rows(0..100)`, `rows(100..)`, `rows(..)`. The
    /// `row_index` limits of the cluster are inclusive at the lower end and
    /// exclusive at the upper end, as Rust ranges are. Thus `0..2` is rows 0
    /// and 1, and `..=2` is rows 0 to 2.
    #[must_use]
    pub fn rows(rows: impl RangeBounds<i64>) -> Self {
        // Saturation at i64::MAX is accurate: no row has that index, and thus
        // the bound selects the same rows.
        let lower = match rows.start_bound() {
            Bound::Included(&index) => Some(Limit::RowIndex(index)),
            Bound::Excluded(&index) => Some(Limit::RowIndex(index.saturating_add(1))),
            Bound::Unbounded => None,
        };
        let upper = match rows.end_bound() {
            Bound::Included(&index) => index.checked_add(1).map(Limit::RowIndex),
            Bound::Excluded(&index) => Some(Limit::RowIndex(index)),
            Bound::Unbounded => None,
        };
        Self {
            lower,
            upper,
            exact: None,
        }
    }

    /// Rows by key, on a sorted table. The range sets if each bound is
    /// inclusive.
    ///
    /// `keys(a..b)` sends `{key=[…]}` on the two sides, as `ypath.Key` of the
    /// Go SDK does. An inclusive upper bound goes as
    /// `{key_bound=["<="; […]]}`, and an exclusive lower bound goes as
    /// `{key_bound=[">"; […]]}`. The cluster accepts a range that has the two
    /// selectors.
    ///
    /// A key that is shorter than the key columns of the table is a prefix,
    /// which the two selectors compare by opposite rules. `key` compares full
    /// keys, and the shorter tuple is smaller. `key_bound` truncates the key
    /// of the row to the prefix, and thus each row with that prefix compares
    /// equal. `a..b` and `a..=b` are different by a full prefix group. An
    /// exclusive lower bound removes each row of its prefix, and a full key
    /// removes one row. On a table with the key `(host, path)` that has
    /// `(a,/x) (a,/y) (b,/x) (b,/y) (c,/x)`:
    ///
    /// | asked for | rows back |
    /// | --- | --- |
    /// | `keys(a..b)` | `(a,/x) (a,/y)` |
    /// | `keys(a..=b)` | `(a,/x) (a,/y) (b,/x) (b,/y)` |
    /// | `keys((Excluded(a), Unbounded))` | `(b,/x) (b,/y) (c,/x)` |
    ///
    /// More data: [Selecting columns and rows on a path](https://github.com/sshaplygin/ytsaurus-rs/blob/main/docs/protocol-reference.md#selecting-columns-and-rows-on-a-path).
    #[must_use]
    pub fn keys(keys: impl RangeBounds<Key>) -> Self {
        let lower = match keys.start_bound() {
            Bound::Included(key) => Some(Limit::Key(key.clone())),
            Bound::Excluded(key) => Some(Limit::KeyBound {
                relation: ">",
                key: key.clone(),
            }),
            Bound::Unbounded => None,
        };
        let upper = match keys.end_bound() {
            Bound::Included(key) => Some(Limit::KeyBound {
                relation: "<=",
                key: key.clone(),
            }),
            Bound::Excluded(key) => Some(Limit::Key(key.clone())),
            Bound::Unbounded => None,
        };
        Self {
            lower,
            upper,
            exact: None,
        }
    }

    /// The rows with a full key that starts with `key`: the `exact` selector
    /// of the reference. On a table with the key `(host, path)`,
    /// `exact_key(Key::from("example.com"))` is each row of that host, the
    /// same rows as `keys(k..=k)`.
    #[must_use]
    pub fn exact_key(key: impl Into<Key>) -> Self {
        Self {
            lower: None,
            upper: None,
            exact: Some(Limit::Key(key.into())),
        }
    }

    /// The range as one entry of the `ranges` attribute.
    pub(crate) fn to_yson(&self) -> YsonValue {
        let mut entries: Vec<(&str, YsonValue)> = Vec::new();
        if let Some(exact) = &self.exact {
            entries.push(("exact", exact.to_yson()));
        }
        if let Some(lower) = &self.lower {
            entries.push(("lower_limit", lower.to_yson()));
        }
        if let Some(upper) = &self.upper {
            entries.push(("upper_limit", upper.to_yson()));
        }
        yson_build::map(entries)
    }

    /// The cause for which this range asks for rows that no table has. One
    /// cause is a negative row index, which the cluster clamps to 0. Then a
    /// lower bound reads from the start and an upper bound reads nothing. The
    /// other cause is a range that ends before it starts, for which the
    /// cluster answers with no rows.
    ///
    /// The two come from an incorrect calculation of an offset, and the
    /// answer to each is a 200. Thus the client refuses them, as
    /// `&rows[5..3]` panics. An empty range (`5..5`, `keys(a..a)`) is
    /// permitted.
    fn refusal(&self) -> Option<String> {
        for limit in [&self.lower, &self.upper] {
            if let Some(Limit::RowIndex(index)) = limit
                && *index < 0
            {
                return Some(format!(
                    "row index {index} is negative, and rows are numbered from 0 — the \
                     cluster clamps it to 0 and answers 200, so a negative lower limit \
                     reads from the start of the table as if it had said 0 and a \
                     negative upper limit selects nothing; either way a bound that was \
                     never honoured is reported as success"
                ));
            }
        }
        if let (Some(Limit::RowIndex(lower)), Some(Limit::RowIndex(upper))) =
            (&self.lower, &self.upper)
            && lower > upper
        {
            return Some(format!(
                "the row range starts at {lower} and ends at {upper}, as \
                 `&rows[{lower}..{upper}]` would; the cluster answers it with 200 and \
                 no rows rather than with an error"
            ));
        }
        if let (Some(lower), Some(upper)) = (self.lower.as_ref(), self.upper.as_ref())
            && let (Some(lower), Some(upper)) = (lower.key(), upper.key())
            && key_ordering(lower, upper) == Some(std::cmp::Ordering::Greater)
        {
            return Some(
                "the key range starts after it ends, the same mistake as \
                 `&rows[5..3]`; the cluster answers it with 200 and no rows rather \
                 than with an error"
                    .to_owned(),
            );
        }
        None
    }
}

/// The sequence of two key tuples, when this client can know it: by
/// component, and a shorter tuple first when the other components are equal.
/// Components of different types give `None` and no refusal, because the
/// cluster reads int64 `42` and uint64 `42u` as one key.
fn key_ordering(lower: &Key, upper: &Key) -> Option<std::cmp::Ordering> {
    for (lower, upper) in lower.0.iter().zip(upper.0.iter()) {
        if lower.attributes.is_some() || upper.attributes.is_some() {
            return None;
        }
        let ordering = match (&lower.node, &upper.node) {
            (YsonNode::Boolean(lower), YsonNode::Boolean(upper)) => lower.cmp(upper),
            (YsonNode::Int64(lower), YsonNode::Int64(upper)) => lower.cmp(upper),
            (YsonNode::Uint64(lower), YsonNode::Uint64(upper)) => lower.cmp(upper),
            (YsonNode::String(lower), YsonNode::String(upper)) => lower.cmp(upper),
            (YsonNode::Double(lower), YsonNode::Double(upper)) => lower.partial_cmp(upper)?,
            _ => return None,
        };
        if ordering != std::cmp::Ordering::Equal {
            return Some(ordering);
        }
    }
    Some(lower.0.len().cmp(&upper.0.len()))
}

impl From<std::ops::Range<i64>> for RowRange {
    fn from(rows: std::ops::Range<i64>) -> Self {
        Self::rows(rows)
    }
}

impl From<std::ops::RangeFrom<i64>> for RowRange {
    fn from(rows: std::ops::RangeFrom<i64>) -> Self {
        Self::rows(rows)
    }
}

impl From<std::ops::RangeTo<i64>> for RowRange {
    fn from(rows: std::ops::RangeTo<i64>) -> Self {
        Self::rows(rows)
    }
}

impl From<std::ops::RangeInclusive<i64>> for RowRange {
    fn from(rows: std::ops::RangeInclusive<i64>) -> Self {
        Self::rows(rows)
    }
}

impl From<std::ops::RangeToInclusive<i64>> for RowRange {
    fn from(rows: std::ops::RangeToInclusive<i64>) -> Self {
        Self::rows(rows)
    }
}

impl From<std::ops::RangeFull> for RowRange {
    fn from(rows: std::ops::RangeFull) -> Self {
        Self::rows(rows)
    }
}

/// One limit of a [`RowRange`], in the representation of the cluster.
#[derive(Debug, Clone, PartialEq)]
enum Limit {
    /// `{row_index=N}`.
    RowIndex(i64),
    /// `{key=[…]}`: inclusive as a lower limit, exclusive as an upper limit.
    Key(Key),
    /// `{key_bound=[relation; […]]}`: the two limits that `key` cannot give.
    KeyBound { relation: &'static str, key: Key },
}

impl Limit {
    /// The key with which this limit compares. `keys(a..=b)` uses the two
    /// forms.
    fn key(&self) -> Option<&Key> {
        match self {
            Limit::RowIndex(_) => None,
            Limit::Key(key) | Limit::KeyBound { key, .. } => Some(key),
        }
    }

    fn to_yson(&self) -> YsonValue {
        match self {
            Limit::RowIndex(index) => yson_build::map([("row_index", yson_build::int(*index))]),
            Limit::Key(key) => yson_build::map([("key", key.to_yson())]),
            Limit::KeyBound { relation, key } => yson_build::map([(
                "key_bound",
                yson_build::list([yson_build::string(relation), key.to_yson()]),
            )]),
        }
    }
}

/// A key tuple: the value of the key columns of one row, or a prefix of them.
/// The cluster compares it by component, as `ypath.Key` of the Go SDK accepts
/// it. One component converts from the value. A composite key uses
/// [`yson_build`]:
///
/// ```
/// # use ytsaurus_client::{Key, yson_build};
/// let host = Key::from("example.com");
/// let host_and_code = Key::new([yson_build::string("example.com"), yson_build::int(404)]);
/// let visit = Key::new([yson_build::uint(1_700_000_000)]);
/// ```
///
/// `From<i64>` sends an int64, which a `uint64` key column also accepts
/// (`{exact={key=[42]}}` and `{exact={key=[42u]}}` return the same row). A
/// key of more than `i64::MAX` must use [`yson_build::uint`].
#[derive(Debug, Clone, PartialEq)]
pub struct Key(Vec<YsonValue>);

impl Key {
    /// A key from its component values, in the sequence of the key columns.
    #[must_use]
    pub fn new(parts: impl IntoIterator<Item = YsonValue>) -> Self {
        Self(parts.into_iter().collect())
    }

    fn to_yson(&self) -> YsonValue {
        yson_build::list(self.0.iter().cloned())
    }
}

impl From<&str> for Key {
    fn from(part: &str) -> Self {
        Self(vec![yson_build::string(part)])
    }
}

impl From<String> for Key {
    fn from(part: String) -> Self {
        Self(vec![yson_build::string(part)])
    }
}

impl From<i64> for Key {
    fn from(part: i64) -> Self {
        Self(vec![yson_build::int(part)])
    }
}

impl From<Vec<YsonValue>> for Key {
    fn from(parts: Vec<YsonValue>) -> Self {
        Self(parts)
    }
}

impl From<&str> for TablePath {
    fn from(path: &str) -> Self {
        Self::new(path)
    }
}

impl From<String> for TablePath {
    fn from(path: String) -> Self {
        Self::new(path)
    }
}

impl From<&String> for TablePath {
    fn from(path: &String) -> Self {
        Self::new(path.as_str())
    }
}

impl From<&TablePath> for TablePath {
    fn from(path: &TablePath) -> Self {
        path.clone()
    }
}

// `&&str` comes from an iteration of `&[&str]`, and `Cow<str>` comes from
// code that can change a path.
impl From<&&str> for TablePath {
    fn from(path: &&str) -> Self {
        Self::new(*path)
    }
}

impl From<std::borrow::Cow<'_, str>> for TablePath {
    fn from(path: std::borrow::Cow<'_, str>) -> Self {
        Self::new(path.into_owned())
    }
}

impl std::fmt::Display for TablePath {
    /// Prints the path in the form of the cluster,
    /// `<append=%true;columns=[a]>//tmp/out`. Thus an error names the
    /// selection and the table.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value = self.to_yson();
        if let Some(attributes) = &value.attributes {
            f.write_str("<")?;
            for (i, (name, attribute)) in attributes.iter().enumerate() {
                if i > 0 {
                    f.write_str(";")?;
                }
                // No error is possible: each leaf that this type makes is a
                // string, an int or a boolean.
                let rendered = ytsaurus_yson::to_string(attribute, YsonFormat::Text)
                    .unwrap_or_else(|_| "?".to_owned());
                write!(f, "{}={rendered}", String::from_utf8_lossy(name))?;
            }
            f.write_str(">")?;
        }
        f.write_str(&self.path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ytsaurus_yson::to_string;

    fn rendered(path: &TablePath) -> String {
        to_string(&path.to_yson(), YsonFormat::Text).expect("encodes")
    }

    #[test]
    fn a_plain_path_is_a_plain_string() {
        // Each version of this crate sends a plain path as a plain string. A
        // path with `<append=%false>` is a change in the request with no
        // change in the meaning.
        assert_eq!(rendered(&TablePath::from("//tmp/out")), r#""//tmp/out""#);
    }

    #[test]
    fn an_appending_path_carries_the_attribute() {
        assert_eq!(
            rendered(&TablePath::new("//tmp/out").append()),
            r#"<append=%true>"//tmp/out""#
        );
    }

    #[test]
    fn a_column_selection_is_a_list_on_the_path() {
        // The syntax of the documentation: `columns` is an attribute on the
        // path, and its value is a list of names. The cluster ignores a
        // parameter next to the path, as it ignores `append` next to the
        // path.
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").columns(["host", "status"])),
            r#"<columns=[host;status]>"//tmp/t""#
        );
    }

    #[test]
    fn naming_columns_again_replaces_the_selection() {
        // Two calls are one decision that changed, not a union. A caller that
        // goes through possible selections in a loop must get the last one,
        // not the sum.
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").columns(["a"]).columns(["b"])),
            r#"<columns=[b]>"//tmp/t""#
        );
    }

    #[test]
    fn a_row_range_renders_the_documented_limits() {
        // `0..2` is rows 0 and 1 in Rust and on the cluster: lower_limit is
        // inclusive, upper_limit is exclusive, and the two use row_index.
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(0..2)),
            r#"<ranges=[{lower_limit={row_index=0};upper_limit={row_index=2}}]>"//tmp/t""#
        );
    }

    #[test]
    fn half_open_row_ranges_leave_the_absent_limit_out() {
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(10..)),
            r#"<ranges=[{lower_limit={row_index=10}}]>"//tmp/t""#
        );
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(..5)),
            r#"<ranges=[{upper_limit={row_index=5}}]>"//tmp/t""#
        );
        // `..` is a range with no limits, and an empty map in the ranges list
        // means "all rows".
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(..)),
            r#"<ranges=[{}]>"//tmp/t""#
        );
    }

    #[test]
    fn inclusive_row_bounds_become_the_exclusive_wire_form() {
        // `..=2` includes row 2. The wire has only an exclusive upper
        // row_index, and thus the value is 3.
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(0..=2)),
            r#"<ranges=[{lower_limit={row_index=0};upper_limit={row_index=3}}]>"//tmp/t""#
        );
        // An exclusive lower bound also has no wire form, and goes as the
        // next index.
        assert_eq!(
            rendered(
                &TablePath::new("//tmp/t")
                    .range(RowRange::rows((Bound::Excluded(4_i64), Bound::Unbounded)))
            ),
            r#"<ranges=[{lower_limit={row_index=5}}]>"//tmp/t""#
        );
    }

    #[test]
    fn an_inclusive_bound_at_the_top_of_i64_means_unbounded() {
        // `..=i64::MAX` has no exclusive form that is one more, and none is
        // necessary. No row index is more than i64::MAX. Thus the correct
        // translation is "no upper limit". A saturated bound removes the last
        // possible row with no message.
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(0..=i64::MAX)),
            r#"<ranges=[{lower_limit={row_index=0}}]>"//tmp/t""#
        );
    }

    #[test]
    fn key_ranges_use_the_key_selector_where_it_says_the_right_thing() {
        // By definition, the `key` selector is inclusive at the lower end and
        // exclusive at the upper end, which is the meaning of `a..b` in Rust.
        // Thus the client sends those two bounds in the plain form of the
        // documentation, which the Go SDK also sends.
        assert_eq!(
            rendered(
                &TablePath::new("//tmp/t")
                    .range(RowRange::keys(Key::from("alice")..Key::from("bob")))
            ),
            r#"<ranges=[{lower_limit={key=[alice]};upper_limit={key=[bob]}}]>"//tmp/t""#
        );
    }

    #[test]
    fn the_other_two_inclusivities_use_key_bound() {
        // `key` cannot say "more than" or "to and including". The documented
        // `key_bound` form, `[relation; prefix]`, can. The relation that the
        // constructor selects is one of the two that the documentation permits
        // on that side (`>` `>=` for the lower limit, `<` `<=` for the upper
        // limit).
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(RowRange::keys((
                Bound::Excluded(Key::from("alice")),
                Bound::Included(Key::from("bob"))
            )))),
            r#"<ranges=[{lower_limit={key_bound=[">";[alice]]};upper_limit={key_bound=["<=";[bob]]}}]>"//tmp/t""#
        );
        // `a..=b` is the usual request for an inclusive upper bound.
        assert_eq!(
            rendered(
                &TablePath::new("//tmp/t")
                    .range(RowRange::keys(Key::from("alice")..=Key::from("bob")))
            ),
            r#"<ranges=[{lower_limit={key=[alice]};upper_limit={key_bound=["<=";[bob]]}}]>"//tmp/t""#
        );
    }

    #[test]
    fn an_exact_key_is_the_exact_selector() {
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(RowRange::exact_key(Key::from("alice")))),
            r#"<ranges=[{exact={key=[alice]}}]>"//tmp/t""#
        );
    }

    #[test]
    fn a_composite_key_keeps_its_components_in_order() {
        // A key is a tuple that the cluster compares by component. The client
        // sends the components in the given sequence, because a different
        // sequence compares different columns.
        //
        // `example.com` renders unquoted: the identifier rule of the text
        // writer (`ser::is_safe_unquoted`) permits `.` after the first byte.
        // The two forms are the same YSON string, and this literal is fixed.
        // Thus an assertion on the rendered text is safe here, and is not
        // safe for a generated value.
        let key = Key::new([yson_build::string("example.com"), yson_build::int(404)]);
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(RowRange::exact_key(key))),
            r#"<ranges=[{exact={key=[example.com;404]}}]>"//tmp/t""#
        );
    }

    #[test]
    fn several_ranges_are_read_in_the_order_given() {
        // "The specified ranges will be read sequentially, in the order in
        // which they are specified". Thus the code must not sort the Vec or
        // remove duplicates from it.
        assert_eq!(
            rendered(&TablePath::new("//tmp/t").range(5..6).range(0..1)),
            r#"<ranges=[{lower_limit={row_index=5};upper_limit={row_index=6}};{lower_limit={row_index=0};upper_limit={row_index=1}}]>"//tmp/t""#
        );
    }

    #[test]
    fn everything_a_path_can_say_fits_on_one_path() {
        // Append with a read selection renders with no error. The write
        // methods refuse the combination, and the renderer does not. A read
        // of a path with the append mark does no harm, and a refusal here
        // makes TablePath sensitive to the call sequence.
        assert_eq!(
            rendered(
                &TablePath::new("//tmp/t")
                    .append()
                    .columns(["a"])
                    .range(0..1)
            ),
            r#"<append=%true;columns=[a];ranges=[{lower_limit={row_index=0};upper_limit={row_index=1}}]>"//tmp/t""#
        );
    }

    #[test]
    fn it_is_built_from_every_shape_of_string_a_call_site_has() {
        // Each shape that a call site can pass. `for path in &paths` gives
        // `&&str`, and a function that can change a path returns `Cow`.
        let owned = String::from("//tmp/out");
        let borrowed: &str = "//tmp/out";
        let paths = vec!["//tmp/out"];

        assert_eq!(TablePath::from("//tmp/out").as_str(), "//tmp/out");
        assert_eq!(TablePath::from(owned.clone()).as_str(), "//tmp/out");
        assert_eq!(TablePath::from(&owned).as_str(), "//tmp/out");
        assert_eq!(TablePath::from(&borrowed).as_str(), "//tmp/out");
        assert_eq!(
            TablePath::from(std::borrow::Cow::Borrowed("//tmp/out")).as_str(),
            "//tmp/out"
        );
        for path in &paths {
            assert_eq!(TablePath::from(path).as_str(), "//tmp/out");
        }
    }

    #[test]
    fn it_prints_the_way_the_cluster_spells_it() {
        // An error message that names the path then tells which of the two it
        // was. "wrote to //tmp/out" and "appended to //tmp/out" are different
        // events, and that difference is the full function.
        assert_eq!(TablePath::from("//tmp/out").to_string(), "//tmp/out");
        assert_eq!(
            TablePath::new("//tmp/out").append().to_string(),
            "<append=%true>//tmp/out"
        );
        // A selection also prints: an error about a partial read must tell
        // which part the client read.
        assert_eq!(
            TablePath::new("//tmp/t")
                .columns(["a"])
                .range(0..2)
                .to_string(),
            "<columns=[a];ranges=[{lower_limit={row_index=0};upper_limit={row_index=2}}]>//tmp/t"
        );
    }

    #[test]
    fn append_is_a_property_of_the_path_and_not_of_the_string() {
        let path = TablePath::new("//tmp/out");
        assert!(!path.is_append());
        assert!(path.clone().append().is_append());
        // The initial value has no change, because the builder returns a new
        // value. Thus no code can change a path that a caller keeps for a
        // second use into a path that appends.
        assert!(!path.is_append());
    }

    #[test]
    fn a_write_refuses_a_typed_read_selection() {
        // The cause of the design of this module: on a write the cluster
        // ignores `columns` and `ranges` and replaces all of the table with a
        // 200. If the client sends them, the result is that data loss with no
        // message.
        //
        // Each assertion names the sentence that only one branch can make.
        // `contains("range")` is also true for the `Display` prefix at the
        // start of this message, because `<ranges=…>//tmp/t` has "range" in
        // it. Thus it cannot find the difference between the two branches.
        let columns = TablePath::new("//tmp/t").columns(["a"]);
        let reason = columns.write_refusal().expect("refused");
        assert!(reason.contains("a write cannot select columns"), "{reason}");
        assert!(
            !reason.contains("a write cannot take a row range"),
            "{reason}"
        );

        let ranged = TablePath::new("//tmp/t").range(0..2);
        let reason = ranged.write_refusal().expect("refused");
        assert!(
            reason.contains("a write cannot take a row range"),
            "{reason}"
        );
        assert!(
            !reason.contains("a write cannot select columns"),
            "{reason}"
        );

        assert!(TablePath::new("//tmp/t").write_refusal().is_none());
        assert!(TablePath::new("//tmp/t").append().write_refusal().is_none());
    }

    #[test]
    fn a_range_asking_for_rows_no_table_has_is_refused() {
        // The range comes from variables, because `reversed_empty_ranges` of
        // clippy does not compile the literal `5..3`. A real caller has the
        // same shape: a reversed range always comes from a calculation, from
        // a page number or an offset with an incorrect value. Measured: the
        // cluster answers it with 200 and no rows.
        let (from, to) = (5_i64, 3_i64);
        let backwards = TablePath::new("//tmp/t").range(from..to);
        let reason = backwards.read_refusal().expect("refused");
        assert!(reason.contains("starts at 5 and ends at 3"), "{reason}");

        // A negative row index is the other error, and is not an empty read.
        // Measured: the cluster clamps it to 0 and answers 200.
        // `{lower_limit={row_index=-5}}` returned all five rows of a table of
        // five rows, and `-5..2` returned rows 0 and 1. The cluster replaces
        // the bound with no message and does not refuse it, and for this
        // cause the client catches it here. The assertion names the clamp,
        // and thus the text "200 and no rows" cannot satisfy it.
        for range in [-5..2, -5..0] {
            let negative = TablePath::new("//tmp/t").range(range);
            let reason = negative.read_refusal().expect("refused");
            assert!(reason.contains("is negative"), "{reason}");
            assert!(reason.contains("clamps it to 0"), "{reason}");
            assert!(
                reason.contains("reads from the start of the table"),
                "{reason}"
            );
        }
        // The upper limit also gets a check. There, the clamp makes the read
        // empty.
        let negative_upper = TablePath::new("//tmp/t").range(..-2);
        assert!(
            negative_upper
                .read_refusal()
                .expect("refused")
                .contains("is negative")
        );

        // A reversed key range is the same error in the other selector, and
        // the cluster gives the same answer. Measured:
        // `{lower_limit={key=[3]};upper_limit={key=[1]}}` returned 200 with
        // no rows, as `rows(5..3)` did. No cause supports a refusal of one
        // and not of the other.
        let reason = TablePath::new("//tmp/t")
            .range(RowRange::keys(Key::from("b")..Key::from("a")))
            .read_refusal()
            .expect("refused");
        assert!(reason.contains("starts after it ends"), "{reason}");
        // This is also true for the two forms that one range entry can mix.
        // An inclusive key range puts `key` on the lower side and `key_bound`
        // on the upper side, and a reversed range stays reversed.
        assert!(
            TablePath::new("//tmp/t")
                .range(RowRange::keys(Key::from("b")..=Key::from("a")))
                .read_refusal()
                .is_some()
        );

        // An empty range is not an incorrect range. `&rows[5..5]` is legal
        // and means no rows. Thus a caller with a calculated `start..end` of
        // equal values gets a correct empty read and not an error. The same
        // applies to keys, and to a forward range of the two types.
        for path in [
            TablePath::new("//tmp/t").range(5..5),
            TablePath::new("//tmp/t").range(0..1),
            TablePath::new("//tmp/t").range(RowRange::keys(Key::from("a")..Key::from("a"))),
            TablePath::new("//tmp/t").range(RowRange::keys(Key::from("a")..Key::from("b"))),
            // A prefix sorts before the longer key that starts with it, which
            // is the `key` rule. Thus this range is forward, and the client
            // sends it.
            TablePath::new("//tmp/t").range(RowRange::keys(
                Key::from("a")..Key::new([yson_build::string("a"), yson_build::int(1)]),
            )),
            // The client does not compare components of different types. The
            // cluster reads int64 42 and uint64 42u as one key, and thus this
            // client does not decide which of two types sorts first.
            TablePath::new("//tmp/t").range(RowRange::keys(
                Key::new([yson_build::uint(9)])..Key::new([yson_build::int(2)]),
            )),
        ] {
            assert!(path.read_refusal().is_none(), "{path} was refused");
        }
    }

    #[test]
    fn an_empty_column_selection_is_sent() {
        // Measured on a local cluster: `<columns=[]>` answers 200 with one
        // empty map for each row, and it combines with a range.
        // `<columns=[];ranges=[{lower_limit={row_index=0};upper_limit={row_index=2}}]>`
        // returned two empty maps. That is a row count of a range with no
        // column bytes on the wire. `Client::row_count` cannot give that,
        // because it reads `@row_count`, an attribute of the full table. A
        // read that returns one correct record for each row is a request that
        // can get a correct answer, and thus the client sends it.
        let empty = TablePath::new("//tmp/t").columns(Vec::<String>::new());
        assert!(empty.read_refusal().is_none());
        assert_eq!(
            ytsaurus_yson::to_string(&empty.to_yson(), YsonFormat::Text).unwrap(),
            r#"<columns=[]>"//tmp/t""#
        );
        let counted = TablePath::new("//tmp/t")
            .columns(Vec::<String>::new())
            .range(0..2);
        assert!(counted.read_refusal().is_none());
    }

    #[test]
    fn a_write_refuses_selection_syntax_spelled_into_the_string() {
        // The measured case, as the local cluster gave it:
        // write_table_rows("//tmp/t[#0:#2]", rows) replaced all of the table
        // and returned no error. The client does not parse the string, and
        // refuses it.
        for path in ["//tmp/t[#0:#2]", "//tmp/t{a,b}", "<append=%true>//tmp/t"] {
            let refusal = TablePath::new(path).write_refusal();
            assert!(refusal.is_some(), "{path} was not refused");
        }
        // An escaped bracket is a node name, not syntax, and a write accepts
        // it.
        assert!(TablePath::new(r"//tmp/t\[x\]").write_refusal().is_none());
        assert!(TablePath::new(r"//tmp/t\{x\}").write_refusal().is_none());
    }

    #[test]
    fn a_read_takes_the_string_verbatim_unless_the_same_selection_joins_it() {
        // A read accepts ranges in the string, and the cluster reads them
        // correctly. The client passes a bare string through with each
        // content.
        for path in [
            "//tmp/t[#0:#2]",
            "//tmp/t{a}",
            "<columns=[a]>//tmp/t",
            "//tmp/t{a}[#0:#2]",
        ] {
            assert!(
                TablePath::new(path).read_refusal().is_none(),
                "bare {path} was refused"
            );
        }
        assert!(
            TablePath::new("//tmp/t")
                .columns(["a"])
                .read_refusal()
                .is_none()
        );

        // The same type of selection given two times has no correct answer.
        // Measured, the two do not have equal priority. In the wire shape
        // that this client sends, the attributes are on a YSON string node.
        // The cluster uses the added attribute and discards the part in the
        // string of the caller with no message, with a 200.
        // `<ranges=[…0:2]>"//tmp/t[#3:#5]"` returned rows 0-1, and
        // `<columns=[n]>"//tmp/t{k}"` returned column `n`.
        let reason = TablePath::new("//tmp/t[#0:#2]")
            .range(0..2)
            .read_refusal()
            .expect("refused");
        assert!(reason.contains("already selects rows"), "{reason}");
        let reason = TablePath::new("//tmp/t{a}")
            .columns(["b"])
            .read_refusal()
            .expect("refused");
        assert!(reason.contains("already selects columns"), "{reason}");

        // Different types combine, and the client sends them. Measured:
        // `<columns=[n]>"//tmp/t[#3:#5]"` gave rows 3-4 with only `n`, and
        // `<ranges=[…0:2]>"//tmp/t{k}"` gave rows 0-1 with only `k`. The two
        // are the read that the caller asked for. A refusal removes a
        // function that operates, for a conflict that is not there.
        assert!(
            TablePath::new("//tmp/t[#0:#2]")
                .columns(["a"])
                .read_refusal()
                .is_none()
        );
        assert!(
            TablePath::new("//tmp/t{a}")
                .range(0..2)
                .read_refusal()
                .is_none()
        );
        // But if the string has the two, the type that is given two times is
        // a conflict. `first_unescaped_selector` finds only the `{`.
        assert!(
            TablePath::new("//tmp/t{a}[#0:#2]")
                .range(0..2)
                .read_refusal()
                .is_some()
        );

        // The client refuses a leading attribute block for each content and
        // for each added attribute. The cluster does not object:
        // `<ranges=[…0:2]>"<columns=[n]>//tmp/t"` answered 200 with rows 0-1
        // that had only `n`, and the two combined as different types do. But
        // this client cannot read the block to know which attribute it names.
        //
        // If the block names the added attribute, the cluster uses the added
        // one with no message: `<columns=[k]>"<columns=[n]>//tmp/t"` read
        // `k`. Without a parser, the refusal is the only safe answer.
        for path in ["<columns=[a]>//tmp/t", "<primary_medium=default>//tmp/t"] {
            let reason = TablePath::new(path)
                .range(0..2)
                .read_refusal()
                .expect("refused");
            assert!(reason.contains("cannot tell whether"), "{reason}");
            assert!(reason.contains("discarded silently"), "{reason}");
        }
    }
}
