//! The CRC64 of YTsaurus, the checksum that each bus packet header contains.
//!
//! This checksum is not one of the CRC-64 variants that have a name. YTsaurus
//! calculates it in `yt/yt/core/misc/checksum.cpp`, which calls ISA-L. The Go
//! SDK implements the same function again in `yt/go/crc64/crc64.go`. The Go
//! SDK has a table of 256 entries in its source. It swaps the bytes of the
//! result, so that it can use the LSB-first `hash/crc64.Update` of Go.
//!
//! This file does not copy 256 constants from the Go source. The compiler
//! calculates the table from the one polynomial that gives it. The
//! polynomial comes from the Go table, and two tests make sure that it is
//! correct. The generated table is the same as the Go table for each entry
//! (`table_matches_the_go_sdk` compares four entries that are far apart).
//! The checksums agree with all twelve canonical vectors in
//! `yt/go/crc64/crc64_test.go` (`canonical_vectors`).
//!
//! The checksum is a normal (MSB-first) CRC-64 with `POLYNOMIAL`, an initial
//! value of zero and no last xor. `finish` swaps the bytes of the register.
//! Because `build_table` swaps the bytes of each table entry, the update
//! loop stays LSB-first.

/// The generator polynomial in normal (MSB-first) form.
///
/// The value comes from `yt/go/crc64/crc64.go`. In an MSB-first table, entry
/// 1 is the polynomial. `build_table` swaps the bytes of each entry, thus
/// `TABLE[1]` is `0x81789265972743e5`.
const POLYNOMIAL: u64 = 0xe543_2797_6592_7881;

/// The MSB-first table. `build_table` swaps the bytes of each entry, so that
/// the update loop can be LSB-first.
const TABLE: [u64; 256] = build_table();

const fn build_table() -> [u64; 256] {
    let mut table = [0u64; 256];
    let mut index = 0usize;
    while index < 256 {
        let mut register = (index as u64) << 56;
        let mut bit = 0;
        while bit < 8 {
            register = if register & (1 << 63) != 0 {
                (register << 1) ^ POLYNOMIAL
            } else {
                register << 1
            };
            bit += 1;
        }
        table[index] = register.swap_bytes();
        index += 1;
    }
    table
}

/// The checksum of one contiguous buffer.
pub fn checksum(bytes: &[u8]) -> u64 {
    Crc64::new().chain(bytes).finish()
}

/// An incremental checksum, for the parts of a message that are not contiguous.
#[derive(Debug, Clone, Copy, Default)]
pub struct Crc64 {
    register: u64,
}

impl Crc64 {
    /// A checksum of no bytes. The register is zero.
    pub const fn new() -> Self {
        Self { register: 0 }
    }

    /// Adds `bytes` to the checksum. Two calls give the same checksum as one
    /// call with the two buffers together.
    pub fn update(&mut self, bytes: &[u8]) {
        let mut register = self.register;
        for &byte in bytes {
            register = TABLE[((register ^ byte as u64) & 0xff) as usize] ^ (register >> 8);
        }
        self.register = register;
    }

    /// Does [`update`](Self::update) and returns the checksum, so that one
    /// expression can have a sequence of calls.
    #[must_use]
    pub fn chain(mut self, bytes: &[u8]) -> Self {
        self.update(bytes);
        self
    }

    /// The checksum in its wire form.
    pub const fn finish(&self) -> u64 {
        self.register.swap_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each vector from `yt/go/crc64/crc64_test.go`, with no change. The
    /// vectors come from the reference implementation. This file does not
    /// calculate them, and that is their function.
    const CANONICAL: &[(u64, &str)] = &[
        (0x0000000000000000, ""),
        (0x74b42565ce6232d5, "a"),
        (0x5f02be5e81cf7b1c, "ab"),
        (0xaadaac6d7d340c20, "abc"),
        (0xd35b54234f7f70a0, "abcd"),
        (0xe729d85f050fa861, "abcde"),
        (0x4852bb31b666ae4f, "abcdef"),
        (0xab31ee2e0fe39abb, "abcdefg"),
        (0x3dc543531acca62b, "abcdefgh"),
        (0x43c501e26fc35778, "abcdefghi"),
        (0x4cc4843d59c1373e, "abcdefghij"),
        (
            0x481ac76eee0d3ebd,
            "There is no reason for any individual to have a computer in their home. -Ken Olsen, 1977",
        ),
    ];

    #[test]
    fn canonical_vectors() {
        for &(expected, input) in CANONICAL {
            assert_eq!(
                checksum(input.as_bytes()),
                expected,
                "checksum of {input:?} disagrees with the Go SDK"
            );
        }
    }

    /// The calculated table must be the Go table. Four entries from different
    /// parts of the table are sufficient to find an incorrect polynomial or a
    /// byte swap that is not there. They are the only entries of the Go
    /// table that are in this file.
    #[test]
    fn table_matches_the_go_sdk() {
        assert_eq!(TABLE[0], 0x0000000000000000);
        assert_eq!(TABLE[1], 0x81789265972743e5);
        assert_eq!(TABLE[128], 0xceb75cdca3c3c984);
        assert_eq!(TABLE[255], 0x0b0d194bb09f4fa4);
    }

    /// The same bytes in more than one piece must give the same checksum,
    /// because the bus calculates the checksum of a message part by part.
    #[test]
    fn incremental_matches_one_shot() {
        let data: Vec<u8> = (0..=255u8).cycle().take(1000).collect();
        for split in [0, 1, 7, 8, 9, 255, 256, 999, 1000] {
            let (head, tail) = data.split_at(split);
            assert_eq!(
                Crc64::new().chain(head).chain(tail).finish(),
                checksum(&data),
                "split at {split} disagrees with the one-shot checksum"
            );
        }
    }

    #[test]
    fn empty_input_is_zero() {
        assert_eq!(checksum(b""), 0);
        assert_eq!(Crc64::new().finish(), 0);
    }
}
