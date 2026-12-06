//! The interface as another crate sees it.
//!
//! `#[non_exhaustive]` only bites outside the defining crate, so this is an
//! integration test. The `match` names every variant, so without the attribute
//! its `_` arm is unreachable, which `deny(unreachable_patterns)` makes a
//! compile error.

#![deny(unreachable_patterns)]

use ytsaurus_client::OperationType;

/// A `match` on `OperationType` here needs the `_` arm: the scheduler can
/// register more operation types.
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
