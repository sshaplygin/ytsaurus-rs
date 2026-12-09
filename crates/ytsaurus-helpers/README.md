# ytsaurus-helpers

[![CI](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/sshaplygin/ytsaurus-rs/actions/workflows/ci.yml)
[![licence](https://img.shields.io/badge/licence-Apache--2.0-blue.svg)](LICENSE)

This crate has the derive macros for [`ytsaurus-client`](../ytsaurus-client/).

A Rust struct gives the rows of a job before the schema does. `#[derive(TableRow)]` makes the
table schema from that struct. Thus a second copy that a person writes is not
necessary:

```rust
use ytsaurus_client::TableRow;

#[derive(TableRow)]
struct Visit<'a> {
    #[yt(key)]
    host: &'a str,               // utf8, required, sorted
    size: i64,                   // int64, required
    referrer: Option<&'a str>,   // utf8, optional, as the Rust type says
}

client.create_table("//tmp/visits", &Visit::table_schema())?;
```

Get the derive through the client, which re-exports it:

```toml
[dependencies]
ytsaurus-client = { version = "0.4", features = ["derive"] }
```

## What the types mean

| Rust | column type |
| --- | --- |
| `i8` `i16` `i32` `i64` | `int8` … `int64` |
| `u8` `u16` `u32` `u64` | `uint8` … `uint64` |
| `f32` / `f64` | `float` / `double` |
| `bool` | `boolean` |
| `String`, `&str`, `Cow<str>` | `utf8` |
| `Vec<u8>`, `&[u8]` | `string` |
| `YsonValue` | `any` |
| `Option<T>` | `T`, not required |

A Rust `String` is always UTF-8 and becomes `utf8`. `Vec<u8>` becomes
`string`, which is the byte string of YTsaurus. A `utf8` column rejects a byte
that is not UTF-8, and a `string` column stores it.

Each other type is a compile error that names the field. The cause is that the
cluster makes sure that each write obeys the schema. A column type from a
guess can disagree with the data. `#[yt(column_type = "…")]` gives the type by
its name. Each type that the cluster accepts is available. Examples are
`timestamp`, `date`, `interval`, `json` and `uuid`, and no Rust type becomes
one of these types automatically.

## Attributes

On the struct:

| | |
| --- | --- |
| `#[yt(non_strict)]` | Rows can have columns that the schema does not give. |
| `#[yt(unique_keys)]` | A promise that no two rows have the same key. A key column is necessary. |
| `#[yt(crate_path = "…")]` | for a `ytsaurus-client` dependency that has a different name |

On a field:

| | |
| --- | --- |
| `#[yt(key)]` | a key column, with ascending sort order |
| `#[yt(name = "…")]` | the column name, when it is different from the field name |
| `#[yt(column_type = "…")]` | the column type, by its wire name |
| `#[yt(skip)]` | not a column |

## What it refuses, and why

For each of these items, a cluster gives error 314 after one round trip. The
derive rejects them at compile time, with a message below the field:

- Key columns that are not a prefix (`Key columns must form a prefix of
  schema`). The macro names the field that you must move, and it does not
  change the sequence of the fields in your struct.
- `unique_keys` with no key column.
- Duplicate column names, after the derive applies the names from
  `#[yt(name = "…")]`.
- `Option<Option<T>>`. A column is present or it is not present, and a schema
  cannot show a second level.

It is not possible for an `any`, `null` or `void` column to be required. Each
of these types tells the cluster that the column can have no value. The derive does not mark them as
required, and the Rust type of the field does not change this.

## License

The license is Apache-2.0 (refer to [LICENSE](LICENSE) and
[NOTICE](../../NOTICE)).
