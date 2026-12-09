# Changelog

This file records each important change to this fork.

`ytsaurus-yson` is a fork of [ss123she/yson-rs](https://github.com/ss123she/yson-rs).
It is a condition of the Apache-2.0 license (section 4b) to record the changes. The list below is
that record: all that is different from upstream `ba2044c`.

## Unreleased

### Other changes

- The comments in `src/` and `tests/`, `README.md`, `BENCHMARKS.md`, this file
  and `tests/fixtures/README.md` are written to the rules of ASD-STE100
  Simplified Technical English. The code is the same.
- The `# Errors` rustdoc of `StreamDeserializer::next_item` gives only the
  errors that the code returns. An item separator is optional, and input that
  ends after a separator gives `Ok(None)`.
- `Deserializer`, `StreamDeserializer`, `Serializer` and `ser::Compound`
  implement `Debug` (`src/{de,ser}.rs`). The text is the name of the type only.
- The lexer copies the 8 bytes of a binary double into an array
  (`src/lexer.rs`). Before, it used `try_into().unwrap()`. The result is the
  same.
- The rustdoc examples use `?` and not `unwrap()` on a `Result`.

## 0.4.0 - 2026-12-07

### Breaking changes

- `YsonError` and its `UnexpectedToken`, `ParsedValue`, `RepeatedKey`, `Entries::Map` and
  `YsonFormat` (new method `name`) are `#[non_exhaustive]` (`src/{error,tree,ser,lib}.rs`). A
  `match` must have a `_` arm, and a pattern must have `..`. Tests: `tests/outside_the_crate.rs`,
  `tests/option_and_newtype_tests.rs` and doctests in the new `src/non_exhaustive_variants.rs`.
- The deserializer reads a newtype struct from its inner value, as the serializer writes it
  (`src/de.rs`). `struct Id(i64)` reads `5` and round-trips, and `struct W(YsonValue)` reads each
  value. Before, the two did not read `5`, and read `[5]` as `5`. `Id` does not read `[5]`, and `W`
  reads it as the list `[5]`. Tests: `tests/option_and_newtype_tests.rs`.
- `Option<T>` gives attributes to `T` (`src/de.rs`). `Option<YsonValue>` (before, `Some(5)`),
  `Option<WithAttributes<..>>` and an `Option` of a struct with `@` fields keep `a=1` from
  `<a=1>5`. If `T` uses `deserialize_any` (for example, an untagged enum), `<a=1>5`, `<>5` or a
  second `<...>` is an error of `T`. `#` and `<...>#` are `None` for each `T`, also `YsonValue`.
- When the `Deserializer` of this crate reads a `YsonValue`, it uses the parser of `parse_value`
  and gets attributes only from `<...>` (`src/{de,node,tree}.rs`). A map key `@x` or `$value` stays
  a key, and `<>#` is `#`. A second `<...>`, no `;` between two items, or a `;` without an item
  (`[;]`) gives `UnexpectedToken`. Tests: `tests/{map_key,attribute,coverage}_tests.rs`.
- Text tokens are as in upstream (`detail.h`, `escape.cpp`), in `src/lexer.rs`. `\v` is whitespace,
  `%` continues an unquoted string, and the lexer reads `%+inf`. In quoted strings, it unescapes
  `\a \b \f \v \u \U` (before, the letter after `\`) and a `\x` with one digit, and reads `\x`
  alone as `x`. In `tests/coverage_tests.rs`, `"\x4"` must give `\x04`, not an error.
- A text number (`src/lexer.rs`) that does not parse and has no `u` gives `UnexpectedEof`, not a
  parse error, if the input ends with it (`-`, `1e`, `-.`, `18446744073709551615`). An incomplete
  `%` literal (`%tr`) and a text input that ends in `/` also give `UnexpectedEof`. Thus,
  `scan_value` reports `Incomplete` for these inputs, also if the input stops in a comment.
- `from_slice` does a check of an attribute block that it does not decode, as `scan_value` does
  (`src/de.rs`). Thus, an incorrect block gives an error. Tests: `tests/coverage_tests.rs` has the
  256 limit, and makes sure that serde decodes 256 levels on a 16 MiB stack.

### Other changes

- To find `#` after an attribute block, `Option<T>` scans the block and rewinds (`YsonIterator` in
  `src/lexer.rs` is `Copy`). The scan records the nested blocks (`src/scan.rs`), thus an `Option`
  in one of them does not scan it again. Tests: `tests/option_and_newtype_tests.rs`.
- `parse_entries` and `Entries` (`src/tree.rs`) are new. They give one value as `parse_value` reads
  it, but a top-level map keeps its entries in the input order. If a key occurs more than one time,
  the map has one entry for it, at its first position and with its last value.
- `parse_value` (`src/tree.rs`) is new. It gives one value as a `YsonValue` with attributes only
  from `<...>`, thus a map key `@x` or `$value` stays a key. It also gives the first key that
  occurs again, and tells if the top level has attributes or an empty `<>`. It is iterative, thus
  no input causes a stack overflow.
- `scan_value`, `from_slice` and `parse_value` accept a maximum of 256 levels, the innermost node
  included, as upstream does (`yt/yt/core/yson/parser_detail.h:171-177`, b335ac7), in
  `src/{lib,access,de,scan,tree}.rs`. Before, the limit was 128 containers. An attribute value is a
  level deeper than its node.
- `is_space` (`src/lexer.rs`) is new. It tells if a byte is whitespace for the lexer.
- The comments in `src/{de,lib,scan,varint}.rs` and
  `tests/{attribute,coverage,ytsaurus_protocol}_tests.rs` tell what the code does, not its history.
  The doc of `scan_value` is shorter. This change has no effect on the code.
- Binary mode also reads text tokens and whitespace (not comments) between tokens, as the lexer of
  YTsaurus does (`yt/yt/core/yson/lexer_detail.h`, ytsaurus/ytsaurus@b335ac7), in `src/lexer.rs`.
  If an `any` value is stored as text, the HTTP proxy returns it in binary output without a change.
  Input that is only binary decodes as before. Tests: `tests/{mixed_stream,fuzz_smoke}_tests.rs`.

## 0.3.1 - 2026-08-16

This crate has no changes of its own. Its version is the version of the workspace.

## 0.3.0 - 2026-08-16

This crate has no changes of its own. Its version is the version of the workspace.

## 0.2.6

There was no release of this version: no one made its tag. This crate had no changes of its own.

## 0.2.5 - 2026-08-10

This crate has no changes of its own. Its version is the version of the workspace.

## 0.2.0

This crate has no changes of its own. Its version is the version of the workspace.

## 0.1.0 — the fork

All the changes below were in 0.1.0, and they continue to apply.

### Forked

- This crate vendors `ss123she/yson-rs` at revision `ba2044c711cefa65259e25122fea21c36f451093`
  (2026-04-01, published as v0.1.3). That revision was `main@HEAD` at that time.
- The package `yson-rs` has the new name `ytsaurus-yson`. The module layout did not change, thus
  `yson_rs::x` becomes `ytsaurus_yson::x`.
- The license is Apache-2.0. Upstream gives yson-rs with the MIT license or the Apache-2.0 license,
  and the recipient selects one. This project gets yson-rs with the Apache-2.0 license, which is the
  license of the repository.
- The two license texts of upstream (`LICENSE-APACHE`, `LICENSE-MIT`) stay without a change, as
  notices that came with the code. [`NOTICE`](NOTICE) gives the attribution and the derivation.
- The versions of the shared dependencies moved to the workspace, and the crate has no
  `[profile.release]` of its own. Cargo uses profiles only from the workspace root.
  `panic = "abort"` must not apply to a library, and it is in the `release-worker` profile of the
  workspace.
- The fuzz crate `yson-fuzz` has the new name `ytsaurus-yson-fuzz`, and its path dependency is
  correct. Before, the path dependency named `yson`, and there was no package with that name.

### Fixed

- For three shapes of a struct, the serializer gave output that does not parse, not correct YSON or
  an error. Regression test: `struct_shapes_serialize_to_valid_yson_or_error`.

- A struct field renamed to `@x` after a plain field put its `<` in the open map body (`{a=1<x=2>}`,
  which the parser of this crate does not accept). That shape is a serialization error, because
  attributes come before their value. `$value` together with plain fields is an error for the same
  cause.

- Before, an empty struct gave zero bytes, and it gives `{}`. Before, a struct with only attributes
  gave `<x=1>` with no value node, and it gives `<x=1>#`.

- `from_slice` ignored all input after the first value. Thus, `42 garbage` gave `Ok(42)`, and a
  truncated document or a document with a second document after it gave no error. `from_slice` gives
  an error if bytes other than whitespace come after the value, and the error names the offset of
  the first of these bytes. `StreamDeserializer` reads a sequence of values.

- A varint that is longer than `u64` gives an error. Before, it decoded to an incorrect number. Byte
  10 of a `u64` varint has one payload bit (bit 63), and the decoder discarded the payload after
  that bit with no error. A 10-byte varint that goes into a `u64` (for example, `u64::MAX`) decodes
  as before. Regression test: `a_ten_byte_varint_that_overflows_is_an_error`.

- A visitor with a fixed length (a tuple, a tuple struct, an array) did not read its `]`. This type
  of visitor stops after its length, but a `Vec` gets one more `None`, which reads the bracket.
  Regression test: `a_tuple_consumes_the_bracket_that_closes_it`.

- At the top level, the `]` of a fixed-length visitor stayed as data after the value. In a nested
  list, the `]` closed the container around it, thus `[[1;2];3]` into `(Vec<i32>, i32)` gave no `3`
  and no error.

- The deserializer that opens a container closes it if the visitor did not. A list that is longer
  than its tuple gives an error, and the deserializer does not truncate it. This applies to text and
  to binary.

- When the crate decoded a map with attributes into `YsonValue`, the result did not have the map.
  Thus, `<a=b>{x=10}` decoded to an entity with attributes, and each cluster response with
  attributes has this shape. Regression test: `an_attributed_map_keeps_its_body`.

- The visitor of `YsonValue` gets the attributes as `@` keys. It gets the body as a `"$value"` entry
  (for a scalar) or as plain keys (for a map), and it knew only `"$value"`. Plain keys are the body
  when there is no `"$value"`. `"$value"` together with plain keys is a deserialization error that
  names the other key.

- A `/` in text input that starts no comment caused an infinite loop in the parser. In
  `skip_ignored`, a `/` before a byte other than `/` or `*` went into the comment branch. That
  branch got to `continue` and did not move the cursor, thus `/a` did not return.

- A `/` that starts no comment stops `skip_ignored`, and the lexer gives an error for the byte. A
  `/*` with no end reads to the end of the input, and no byte stays after it. Binary mode
  (`<format=binary>yson`) does not call `skip_ignored`, and it did not have this defect.

- Regression tests for the `/` defect: `stray_slash_in_text_input_errors_instead_of_hanging`
  (thread-guarded) and `text_comments_are_still_skipped`.

- The crate did not accept a map key that is not UTF-8. The visitor of `YsonValue` read keys through
  `String` and gave the error `invalid value: byte array, expected a string`. But `YsonNode::Map`
  stores keys as `Vec<u8>`, and the lexer decodes them correctly.

- Map keys go through an internal `MapKey` type, which accepts the string calls and the bytes calls
  of a visitor. Regression test: `non_utf8_map_keys_survive_binary_round_trip`.

- An attribute name that is not UTF-8 became an empty string. `FlatStructAccess` made attribute keys
  with `std::str::from_utf8(..).unwrap_or("")`. Thus, the result did not have the name, and all
  these attributes had the same key.

- Attribute keys get to the visitor as bytes through an internal `ByteKeyDeserializer`. This does
  not change struct fields with the `@` prefix, because `#[derive(Deserialize)]` makes a
  `visit_bytes` arm for field identifiers. Regression test:
  `non_utf8_attribute_names_survive_binary_round_trip`.

- The corrections for map keys and for attribute names are important. The string columns and the
  attribute names of YTsaurus are not text: they are byte strings that can contain each byte value.

### Added

- `Serialize` for `YsonValue` and `YsonNode` is new. Upstream decoded only into the DOM, thus a
  pass-through job had no method to encode the DOM again.

- With `Serialize`, a string that is correct UTF-8 uses the `serialize_str` path, thus text output
  can use unquoted identifiers. All other strings use `serialize_bytes`. In the binary format, the
  two paths give the same bytes.

- With `Serialize`, attributes go through the `$__yson_attributes` marker, which is not new, thus
  `<attrs>value` is in the output again. A map round-trips as a value, not as bytes: `YsonNode::Map`
  is a `BTreeMap`, thus the output has the keys sorted.

- The `scan` module is new. `scan_value(input, format)` reports the byte length of the first
  complete value in a buffer, or `Scan::Incomplete` if more bytes are necessary. The API of upstream
  gets a full slice, thus without `scan` a caller cannot read an input that is larger than memory.
  `scan_value` goes through the token stream, allocates nothing and makes no values.

- `Serializer::with_buffer` and `Serializer::into_output` are new. With them, a caller that writes
  many values can use one allocation for all the values. `Serializer::new` uses `with_buffer`.

- `YsonFormat` has `#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]`. `YsonFormat` is an enum
  without fields, and each entry point gets it by value. Only with `Copy` can a caller use one
  `YsonFormat` for more than one call.

- `tests/ytsaurus_protocol_tests.rs` is new. It has golden bytes for each control record in the
  YTsaurus documentation (`table_index`, `row_index`, `range_index`, `key_switch`), in binary and in
  text. It parses the reduce input stream from that documentation as a list fragment.

- `tests/ytsaurus_protocol_tests.rs` also has strings, keys and attribute names that are not UTF-8,
  and strings larger than 64 MiB. Other inputs are rows with 10 000 columns, input with an incorrect
  format and input with many nested levels.

- `tests/interop_tests.rs` is new. It does round trips with fixtures that the Go YSON implementation
  made. This crate vendors the fixtures from
  [ss123she/yson-interop-tests](https://github.com/ss123she/yson-interop-tests).

- `tests/fuzz_smoke_tests.rs` is new. It is a deterministic sweep with a seed, and it makes sure
  that no input causes a panic (a random corpus, truncation at each offset, corruption of one bit).
  It runs in CI, where `cargo fuzz` cannot run.

### Known limitations

These limitations come from upstream, and this crate did not correct them. The list is in the README
of the crate.
