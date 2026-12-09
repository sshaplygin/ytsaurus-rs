//! A deterministic replacement for the libFuzzer targets in `fuzz/`.
//!
//! For `cargo fuzz`, nightly and a different installation are necessary, so
//! it cannot be a gate of each CI run. These tests call the same entry
//! points (`YsonValue` from arbitrary bytes, in the two formats) with a fixed
//! pseudorandom corpus. They assert only one invariant: the parser does not
//! panic, it returns `Err`.
//!
//! The generator has a seed, so a failed test gives the same result again.
//! These commands, from `crates/ytsaurus-yson/`, run the actual
//! coverage-guided fuzzer:
//!
//! ```sh
//! cargo install cargo-fuzz
//! cargo +nightly fuzz run fuzz_target_1 -- -max_total_time=60   # binary
//! cargo +nightly fuzz run fuzz_target_2 -- -max_total_time=60   # text
//! ```

use ytsaurus_yson::{StreamDeserializer, YsonFormat, YsonValue, from_slice};

/// xorshift64*, so the corpus is the same on each platform and in each run.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn byte(&mut self) -> u8 {
        (self.next_u64() >> 33) as u8
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() >> 33) as usize % n
    }
}

/// Bytes that have a meaning in YSON. With them, the corpus gets to actual
/// parser paths much more frequently than uniform noise does.
const INTERESTING: &[u8] = &[
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x7F, 0x80, 0xFF, b'#', b'<', b'>', b'[', b']',
    b'{', b'}', b'=', b';', b'"', b'\\', b'%', b'u', b'n', b't', b'a', b'0', b'9', b'-', b'+',
    b'.', b'e', b' ', b'\n', b'/', b'*',
];

fn corpus(rng: &mut Rng, len: usize) -> Vec<u8> {
    (0..len)
        .map(|_| {
            if rng.below(4) == 0 {
                rng.byte()
            } else {
                INTERESTING[rng.below(INTERESTING.len())]
            }
        })
        .collect()
}

#[test]
fn random_input_never_panics() {
    let mut rng = Rng(0x1234_5678_9ABC_DEF0);

    for _ in 0..20_000 {
        let len = rng.below(64) + 1;
        let data = corpus(&mut rng, len);

        for format in [YsonFormat::Binary, YsonFormat::Text] {
            // The test asserts only that there is no panic. `Err` is a
            // correct result, and so is `Ok` when the bytes are a correct
            // document.
            let _: Result<YsonValue, _> = from_slice(&data, format);
        }
    }
}

/// The streaming path has its own code for separators, so it has its own run.
#[test]
fn random_input_never_panics_in_the_streaming_parser() {
    let mut rng = Rng(0x0FED_CBA9_8765_4321);

    for _ in 0..10_000 {
        let len = rng.below(128) + 1;
        let data = corpus(&mut rng, len);

        for binary in [true, false] {
            let mut stream = StreamDeserializer::<YsonValue>::new(&data, binary);
            // The loop has a limit, so a parser that does not move forward
            // cannot make the test run without end.
            for _ in 0..64 {
                match stream.next_item() {
                    Ok(Some(_)) => continue,
                    Ok(None) | Err(_) => break,
                }
            }
        }
    }
}

/// A correct document, truncated at each possible offset, must not cause a
/// panic. This is the realistic failure mode of a job: a stream that ends
/// too early.
#[test]
fn truncated_valid_documents_never_panic() {
    let sources: [&[u8]; 4] = [
        include_bytes!("fixtures/go_to_rust_binary.bin"),
        include_bytes!("fixtures/rust_to_go_binary.bin"),
        include_bytes!("fixtures/go_to_rust_text.txt"),
        include_bytes!("fixtures/rust_to_go_text.txt"),
    ];

    for (i, source) in sources.iter().enumerate() {
        let format = if i < 2 {
            YsonFormat::Binary
        } else {
            YsonFormat::Text
        };
        for cut in 0..source.len() {
            let _: Result<YsonValue, _> = from_slice(&source[..cut], format);
        }
    }
}

/// A change of one byte of a correct document must also not cause a panic.
#[test]
fn single_byte_corruption_never_panics() {
    let source: &[u8] = include_bytes!("fixtures/go_to_rust_binary.bin");
    let mut rng = Rng(0xDEAD_BEEF_CAFE_F00D);

    for _ in 0..5_000 {
        let mut data = source.to_vec();
        let pos = rng.below(data.len());
        data[pos] ^= 1 << rng.below(8);
        let _: Result<YsonValue, _> = from_slice(&data, YsonFormat::Binary);
    }
}

/// Binary mode also reads text tokens. Thus a document that mixes the two
/// forms gets the same truncation tests and corruption tests, in the two
/// parsers.
#[test]
fn mixed_binary_and_text_documents_never_panic() {
    let source: &[u8] =
        b"{\x01\x06key=\x02\x02;\x01\x06val=[ -12 ; 1.5e3;%false;\"q\\x41\";2u;ident;#];\
          b=<a=\x05>{b=1;a=%nan}};\x02\x04;";
    let mut rng = Rng(0x0BAD_5EED_1234_ABCD);

    let mut whole = StreamDeserializer::<YsonValue>::new(source, true);
    for _ in 0..2 {
        assert!(
            matches!(whole.next_item(), Ok(Some(_))),
            "the source must be valid"
        );
    }
    assert!(matches!(whole.next_item(), Ok(None)));

    let parse = |data: &[u8]| {
        let _: Result<YsonValue, _> = from_slice(data, YsonFormat::Binary);
        let mut stream = StreamDeserializer::<YsonValue>::new(data, true);
        for _ in 0..8 {
            match stream.next_item() {
                Ok(Some(_)) => continue,
                Ok(None) | Err(_) => break,
            }
        }
    };

    for cut in 0..=source.len() {
        parse(&source[..cut]);
    }
    for _ in 0..5_000 {
        let mut data = source.to_vec();
        let pos = rng.below(data.len());
        data[pos] ^= 1 << rng.below(8);
        parse(&data);
    }
}
