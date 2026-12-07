//! The interface as another crate sees it.
//!
//! `#[non_exhaustive]` only bites outside the defining crate, so these are an
//! integration test. The `match` names every variant, so without the attribute
//! its `_` arm is unreachable, which `deny(unreachable_patterns)` makes a
//! compile error; the struct patterns need `..`, which
//! `clippy::rest_pat_in_fully_bound_structs` rejects on a struct without it.
//! That lint does not look at enum variants, so the struct variants are checked
//! by the `compile_fail` doctests in `src/non_exhaustive_variants.rs`.

#![deny(unreachable_patterns)]
#![deny(clippy::rest_pat_in_fully_bound_structs)]

use ytsaurus_yson::{ParsedValue, RepeatedKey, YsonError, YsonFormat, YsonNode, parse_value};

/// A `match` on `YsonError` here needs the `_` arm: variants may be added.
#[test]
fn a_match_on_a_yson_error_needs_a_wildcard_arm() {
    fn kind(error: &YsonError) -> &'static str {
        match error {
            YsonError::Eof
            | YsonError::UnexpectedEof(_)
            | YsonError::InvalidMarker(_, _)
            | YsonError::MalformedVarint(_)
            | YsonError::InvalidUtf8(_)
            | YsonError::UnexpectedToken { .. }
            | YsonError::Custom(_) => "known",
            _ => "unknown",
        }
    }
    let error = parse_value(b"{a=", YsonFormat::Text).unwrap_err();
    assert_eq!(kind(&error), "known");
}

/// A `match` on `YsonFormat` here needs the `_` arm: YTsaurus's `EYsonFormat`
/// also has `Pretty`.
#[test]
fn a_match_on_a_yson_format_needs_a_wildcard_arm() {
    fn binary(format: YsonFormat) -> Option<bool> {
        match format {
            YsonFormat::Binary => Some(true),
            YsonFormat::Text => Some(false),
            _ => None,
        }
    }
    assert_eq!(
        [YsonFormat::Binary, YsonFormat::Text].map(binary),
        [Some(true), Some(false)]
    );
}

/// `ParsedValue` and `RepeatedKey` can report more of what the input said, so
/// a pattern on them needs `..` even when it names every field.
#[test]
fn a_pattern_on_a_parsed_value_needs_a_rest() {
    let ParsedValue {
        value,
        top_level_attributes,
        repeated_key,
        ..
    } = parse_value(b"{a=1;a=2}", YsonFormat::Text).unwrap();
    let Some(RepeatedKey {
        key, in_attributes, ..
    }) = repeated_key
    else {
        panic!("the repeated key is not reported");
    };
    assert!(matches!(&value.node, YsonNode::Map(map) if map.len() == 1));
    assert_eq!(
        (top_level_attributes, key.as_slice(), in_attributes),
        (false, &b"a"[..], false)
    );
}
