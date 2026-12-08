//! The interface, used from a different crate.
//!
//! `#[non_exhaustive]` has an effect only in a crate that does not contain the
//! item, so this is an integration test. The `match` names each variant. Thus,
//! without the attribute, its `_` arm is unreachable, and
//! `deny(unreachable_patterns)` makes that a compile error.
//!
//! The `compile_fail` doctests in `src/non_exhaustive_variants.rs` do the check
//! of the struct variants of `ClientError`. No lint of rustc or of clippy
//! reports a `..` that is not necessary in a variant pattern.

#![deny(unreachable_patterns)]

use std::io::ErrorKind;

use ytsaurus_client::{ClientError, OperationType};

/// A `match` on `OperationType` in this file must have the `_` arm: the
/// scheduler can register more operation types.
#[test]
fn a_match_on_an_operation_type_needs_a_wildcard_arm() {
    fn has_user_code(kind: OperationType) -> Option<bool> {
        match kind {
            OperationType::Map
            | OperationType::MapReduce
            | OperationType::Reduce
            | OperationType::Vanilla
            | OperationType::JoinReduce => Some(true),
            OperationType::Sort
            | OperationType::Merge
            | OperationType::Erase
            | OperationType::RemoteCopy => Some(false),
            _ => None,
        }
    }
    assert_eq!(
        [OperationType::Map, OperationType::Merge].map(has_user_code),
        [Some(true), Some(false)]
    );
}

/// In a different crate, a caller can make a struct variant only through a
/// constructor.
#[test]
fn a_caller_builds_a_decode_or_io_error_through_its_constructor() {
    let decode = ClientError::decode("get_supported_features", "no \"features\" key");
    assert!(matches!(
        &decode,
        ClientError::Decode { command, reason, .. }
            if command == "get_supported_features" && reason == "no \"features\" key"
    ));

    let io = ClientError::io("/no/such/worker", ErrorKind::NotFound.into());
    assert!(matches!(
        &io,
        ClientError::Io { path, source, .. }
            if path == "/no/such/worker" && source.kind() == ErrorKind::NotFound
    ));
}
