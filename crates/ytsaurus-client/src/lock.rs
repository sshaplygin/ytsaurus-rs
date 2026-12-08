//! Locks: the items that Cypress gives a transaction for coordination.
//!
//! A lock belongs to a transaction, and the cluster releases the lock when
//! the transaction ends. A lock without a transaction is not possible: the
//! cluster answers `A valid master transaction is required`. Thus
//! [`Client::lock`](crate::Client::lock) returns an error before it sends a
//! request when the client is not in a transaction.
//!
//! A write to a node gets an exclusive lock automatically. An explicit call
//! gets the lock at the time of the call and not at a subsequent time. Thus
//! a lock is a tool for coordination and not only a part of the
//! implementation.

/// What other transactions can do while a transaction holds a lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
    /// No other transaction can write to the node or get this lock.
    ///
    /// A writer gets this lock, and the cluster gets it for a transaction
    /// that writes. A conflict occurs when two transactions ask for this
    /// lock. The design of the caller must include that conflict: the cluster
    /// tells the transaction without the lock which transaction got the lock.
    Exclusive,

    /// Other transactions can get this lock too. No transaction can get an
    /// exclusive lock.
    ///
    /// This lock is for more than one writer of different parts of a node
    /// (for example, different children of a map node, or different
    /// attributes). It is not for more than one writer of the same part.
    Shared,

    /// Pins the node in the condition that it has at the time of the lock,
    /// for this transaction to read.
    ///
    /// This lock is compatible with the exclusive lock of a different
    /// transaction. That transaction continues to write, and this transaction
    /// continues to read the version that it pinned. This lock is for a long
    /// read of a table that other transactions replace again and again.
    Snapshot,
}

impl LockMode {
    /// The text that the cluster uses for this mode.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            LockMode::Exclusive => "exclusive",
            LockMode::Shared => "shared",
            LockMode::Snapshot => "snapshot",
        }
    }
}

/// A lock that a transaction holds.
///
/// The cluster releases the lock when the transaction ends, and the cause of
/// the end makes no difference. This type has no method that releases the
/// lock. The lifetime of the lock is the lifetime of the transaction. Only
/// that property makes it safe to hold a lock when an error occurs.
///
/// The answer of the cluster also has a revision. The revision is `0` for a
/// lock that is in the queue, thus it gives less information than its name
/// shows. This type does not have the revision, because the number has two
/// different meanings.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Lock {
    /// The ID of the lock. The cluster gives its state at `#<id>/@state`.
    pub id: String,
    /// The node that the lock is on.
    pub node_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modes_are_spelled_the_way_the_cluster_spells_them() {
        assert_eq!(LockMode::Exclusive.as_str(), "exclusive");
        assert_eq!(LockMode::Shared.as_str(), "shared");
        assert_eq!(LockMode::Snapshot.as_str(), "snapshot");
    }
}
