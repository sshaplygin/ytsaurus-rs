//! One source of IDs for the two items in this crate that use them.
//!
//! The first item is a [`MutationId`](crate::MutationId). The cluster uses
//! it to find a command that the client sent again. The second item is the
//! trace ID and the span ID in a [`TraceContext`](crate::TraceContext). The
//! same property of an ID is necessary for the two items, so they get the ID
//! from one place.
//!
//! With two copies of this code, the argument for uniqueness must be true in
//! two places. A correction to one copy is then possibly not in the other
//! copy. Examples of a correction are a different clock, a real random
//! source, and the truncation in this file.

use std::sync::atomic::{AtomicU64, Ordering};

/// Counts the calls, so that two words from the same nanosecond are different.
static WORDS: AtomicU64 = AtomicU64::new(0);

/// Returns 64 bits. The probability that a result occurs two times is small.
///
/// The entropy comes from `RandomState`. The standard library gives
/// `RandomState` a seed from the OS one time for each process. This function
/// mixes that entropy with a counter and the clock. For the two callers an ID
/// must be unique, not unpredictable. That is not a sufficient cause to add a
/// random-number crate to a dependency list as short as this one.
///
/// A third caller uses a property between those two. The heavy-proxy pool
/// (`http::HeavyPool::pick`) calculates an index with `word() % n`. The
/// result must be approximately uniform. If it is not, the pool goes toward
/// one pinned selection and does not divide the load, which is its function.
/// The hash of a counter gives that property. A function with a pattern (for
/// example, the counter alone) is also "unique", but it breaks that caller
/// and gives no error.
///
/// `salt` makes the words of one ID different from each other. Each call
/// makes a new `RandomState` with its own keys, so two words are not two
/// views of one 64-bit value. The salt shows the same fact at the call site.
pub(crate) fn word(salt: u64) -> u64 {
    use std::hash::{BuildHasher, Hasher, RandomState};

    let counter = WORDS.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);

    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(counter);
    hasher.write_u64(nanos);
    hasher.write_u64(salt);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_do_not_repeat() {
        // The two callers must have only this property. The test gets the
        // words in one thread and with the same salt. The counter is for
        // this case: the clock alone does not make two calls in the same
        // nanosecond different.
        let drawn: std::collections::HashSet<u64> = (0..100_000).map(|_| word(0)).collect();
        assert_eq!(drawn.len(), 100_000, "a word was drawn twice");
    }

    #[test]
    fn the_salt_separates_words_of_one_id() {
        let together: std::collections::HashSet<u64> = (0..4).map(word).collect();
        assert_eq!(together.len(), 4, "two words of one id collided");
    }
}
