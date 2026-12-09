//! Bus packet framing: the sans-io half of layer 1.
//!
//! A packet has a 36-byte fixed header, an optional variable header, and
//! then the parts. The variable header has the size and the checksum of each
//! part. All values are little-endian. The layout is `TPacketHeader` in
//! `yt/yt/core/bus/tcp/packet.cpp`. Its declaration is in
//! `#pragma pack(push, 4)`, so the `ui64` checksum is at offset 28 with no
//! padding before it:
//!
//! ```text
//! offset  size  field
//!      0     4  signature = 0x78616d4f
//!      4     2  type      (EPacketType)
//!      6     2  flags     (EPacketFlags)
//!      8    16  packet id (four little-endian u32 words)
//!     24     4  part count
//!     28     8  checksum of bytes 0..28
//! ```
//!
//! When the packet has a variable header, this block comes next:
//!
//! ```text
//!   u32 part_sizes[part_count]
//!   u64 part_checksums[part_count]
//!   u64 checksum of everything above in this block
//! ```
//!
//! Then the bytes of each non-null part come, with no bytes between them.
//!
//! This file has no `async` and must not have it. The file parses bytes from
//! a socket, and those bytes are not trusted. Thus it stays a pure function
//! of its input, and its tests use no runtime. Fuzzing of this file is gate E
//! in `docs/rpc-compatibility.md`, and the project does not do it at this
//! time.

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::crc64::{self, Crc64};
use crate::guid::Guid;
use crate::le;

/// `PacketSignature` (`yt/yt/core/bus/tcp/packet.cpp`).
pub const SIGNATURE: u32 = 0x7861_6d4f;

/// The size of the fixed header, in bytes.
pub const FIXED_HEADER_SIZE: usize = 36;

/// `NullPacketPartSize`: the part-size word with the meaning "this part is
/// absent". An absent part is different from a part of length zero.
pub const NULL_PART_SIZE: u32 = 0xffff_ffff;

/// `MaxMessagePartSize` (`yt/yt/core/bus/public.h`), 1 GB.
///
/// The Go SDK has a limit of 512 MB for a part. This crate uses the value of
/// the C++, which is the specification. Thus the crate refuses no part that a
/// real server can legally send.
pub const MAX_PART_SIZE: u32 = 1 << 30;

/// `MaxMessagePartCount` (`yt/yt/core/bus/public.h`).
pub const MAX_PART_COUNT: u32 = 1 << 28;

/// The default number of parts that this crate accepts in one packet.
///
/// The number is much less than `MAX_PART_COUNT` of the protocol, by design.
/// A part is 12 bytes on the wire but approximately 44 bytes in memory after
/// decoding. The 44 bytes are 4 in the vector of sizes, 8 in the checksums,
/// and 32 in the `Option<Bytes>` of the part. Thus a packet below a byte
/// limit of 512 MB can declare 44 million empty parts, and the receiver then
/// uses some gigabytes of memory. Measured without this limit: a 512 MiB
/// packet increased the peak RSS to 2.31 GiB.
///
/// A real message has a header, a body and a small number of attachments.
/// Sixty-four thousand parts are much more than the API service sends. Thus
/// this limit stops no legitimate message, and it changes a memory
/// amplification into an error.
pub const DEFAULT_MAX_PART_COUNT: u32 = 1 << 16;

/// `NullChecksum`. A checksum field with this value means that the sender did
/// not calculate a checksum, and the receiver must not compare it.
/// `yt/yt/core/bus/tcp/packet.cpp` puts `expectedChecksum != NullChecksum`
/// before each comparison.
pub const NULL_CHECKSUM: u64 = 0;

/// `EPacketType` (`yt/yt/core/bus/tcp/packet.h`).
///
/// A `match` on it must have a `_` arm. The server sends the type, so a new
/// type can arrive although the client did not ask for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
#[non_exhaustive]
pub enum PacketType {
    /// A packet with the parts of one message. It always has a variable header.
    Message = 0,
    /// An acknowledgement. This crate sends none, and its connection discards
    /// each one that arrives.
    Ack = 1,
    /// `SslAck` in `EPacketType`. This crate sends none, and its connection
    /// discards each one that arrives.
    SslAck = 2,
}

impl PacketType {
    fn from_wire(value: u16) -> Option<Self> {
        match value {
            0 => Some(Self::Message),
            1 => Some(Self::Ack),
            2 => Some(Self::SslAck),
            _ => None,
        }
    }
}

/// `EPacketFlags`: a bit set. The crate keeps an unknown bit and does not
/// refuse it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct PacketFlags(pub u16);

impl PacketFlags {
    /// No bit is set. Each packet that this crate sends has this value.
    pub const NONE: Self = Self(0x0000);
    /// Bit `0x0001`. This crate does not set it and does not read it.
    pub const REQUEST_ACKNOWLEDGEMENT: Self = Self(0x0001);

    /// True if each bit of `other` is set in `self`.
    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

/// One decoded packet.
///
/// A part is `None` when its size word was [`NULL_PART_SIZE`]. The difference
/// is necessary: the RPC layer sends null parts for optional message
/// components that are absent. If the null parts become empty parts, the
/// meaning of a message changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    /// The type word of the fixed header.
    pub packet_type: PacketType,
    /// The flags word of the fixed header.
    pub flags: PacketFlags,
    /// The packet ID of the fixed header. The handshake uses a fixed ID. Each
    /// other packet that this crate sends has a random ID.
    pub id: Guid,
    /// The parts, in the sequence of the variable header. `None` is a null
    /// part.
    pub parts: Vec<Option<Bytes>>,
}

impl Packet {
    /// A message packet that contains the given parts.
    pub fn message(id: Guid, parts: Vec<Option<Bytes>>, flags: PacketFlags) -> Self {
        Self {
            packet_type: PacketType::Message,
            flags,
            id,
            parts,
        }
    }

    /// True if this packet has a variable header.
    ///
    /// A message packet always has one, also with no parts. Other types have
    /// one only when they have parts. `yt/go/bus/bus.go` gives the same rule:
    /// "Message packets always have variable header, other only when have payload".
    fn has_variable_header(&self) -> bool {
        self.packet_type == PacketType::Message || !self.parts.is_empty()
    }
}

/// The error from the decoding of bytes from the wire.
///
/// A `match` on it must have a `_` arm, and a pattern on a struct variant
/// must have `..`. A subsequent version can add variants and fields.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum PacketError {
    /// The first word of the packet is not [`SIGNATURE`]. The value is the word
    /// that the packet has.
    #[error("packet signature mismatch: expected {SIGNATURE:#x}, got {0:#x}")]
    Signature(u32),
    /// The type word is not a value of [`PacketType`]. The value is the type
    /// word.
    #[error("unknown packet type {0}")]
    UnknownType(u16),
    /// The packet has more parts than [`MAX_PART_COUNT`], or more parts than
    /// the limit that the caller gave to [`decode_with`].
    #[error("packet declares {count} parts, more than the {MAX_PART_COUNT} allowed")]
    #[non_exhaustive]
    TooManyParts {
        /// The number of parts. [`validate`] clamps it to `u32::MAX`.
        count: u32,
    },
    /// A part is larger than [`MAX_PART_SIZE`].
    #[error("part {index} is {size} bytes, more than the {MAX_PART_SIZE} allowed")]
    #[non_exhaustive]
    PartTooLarge {
        /// The index of the part in the packet. The first part has index 0.
        index: usize,
        /// The size of the part, in bytes. [`validate`] clamps it to
        /// `u32::MAX`.
        size: u32,
    },
    /// The checksum field of the fixed header is not [`NULL_CHECKSUM`] and is
    /// not the checksum of bytes 0..28.
    #[error(
        "fixed header checksum mismatch: header says {expected:#018x}, bytes give {actual:#018x}"
    )]
    #[non_exhaustive]
    FixedHeaderChecksum {
        /// The checksum that the header has.
        expected: u64,
        /// The checksum that the decoder calculated from the bytes.
        actual: u64,
    },
    /// The last word of the variable header is not [`NULL_CHECKSUM`] and is
    /// not the checksum of the bytes before it in that header.
    #[error(
        "variable header checksum mismatch: header says {expected:#018x}, bytes give {actual:#018x}"
    )]
    #[non_exhaustive]
    VariableHeaderChecksum {
        /// The checksum that the header has.
        expected: u64,
        /// The checksum that the decoder calculated from the bytes.
        actual: u64,
    },
    /// The checksum word of a part is not [`NULL_CHECKSUM`] and is not the
    /// checksum of the bytes of the part.
    #[error(
        "part {index} checksum mismatch: header says {expected:#018x}, bytes give {actual:#018x}"
    )]
    #[non_exhaustive]
    PartChecksum {
        /// The index of the part in the packet. The first part has index 0.
        index: usize,
        /// The checksum that the variable header has for the part.
        expected: u64,
        /// The checksum that the decoder calculated from the bytes.
        actual: u64,
    },
    /// The packet is larger than the `max_message_size` of the decoder.
    #[error("packet is {size} bytes, more than the {limit} this connection accepts")]
    #[non_exhaustive]
    MessageTooLarge {
        /// The size in bytes of the two headers, or of the full packet. The
        /// decoder compares the size of the headers first.
        size: u64,
        /// The `max_message_size` that the caller gave to the decoder, in
        /// bytes.
        limit: u64,
    },
}

/// Makes sure that the wire format can contain a packet.
///
/// The part-size word is a `u32`, so a part larger than 4 GiB wraps it. The
/// receiver then reads the incorrect number of bytes and parses the
/// remaining payload as more packets. That is corruption of the full
/// connection with no error. The reference also refuses parts that are too
/// large on the send path (`connection.cpp` refuses `part.Size() >
/// MaxMessagePartSize`). Thus this function refuses the same parts as a real
/// peer.
///
/// # Errors
///
/// - [`PacketError::TooManyParts`]: the packet has more than
///   [`MAX_PART_COUNT`] parts.
/// - [`PacketError::PartTooLarge`]: a part is larger than [`MAX_PART_SIZE`].
pub fn validate(packet: &Packet) -> Result<(), PacketError> {
    if packet.parts.len() as u64 > u64::from(MAX_PART_COUNT) {
        return Err(PacketError::TooManyParts {
            count: packet.parts.len().min(u32::MAX as usize) as u32,
        });
    }
    for (index, part) in packet.parts.iter().enumerate() {
        if let Some(bytes) = part
            && bytes.len() as u64 > u64::from(MAX_PART_SIZE)
        {
            return Err(PacketError::PartTooLarge {
                index,
                size: bytes.len().min(u32::MAX as usize) as u32,
            });
        }
    }
    Ok(())
}

/// Appends the encoded packet to `out`.
///
/// The encoder always writes checksums. The Go SDK always does this, and the
/// C++ does it when `generate_checksums` is on. The encoder writes a null
/// part with [`NULL_PART_SIZE`] and [`NULL_CHECKSUM`], which agrees with
/// `SetPartChecksum(index, NullChecksum)` in the C++ encoder.
///
/// Returns an error for a packet that [`validate`] refuses. Thus `encode` and
/// `decode` stay inverses: the decoder of this crate and the decoder of the
/// proxy accept each packet that `encode` writes.
///
/// # Errors
///
/// Returns the error of [`validate`], and then appends nothing to `out`.
pub fn encode(packet: &Packet, out: &mut BytesMut) -> Result<(), PacketError> {
    validate(packet)?;
    let part_count = packet.parts.len() as u32;

    let fixed_start = out.len();
    out.put_u32_le(SIGNATURE);
    out.put_u16_le(packet.packet_type as u16);
    out.put_u16_le(packet.flags.0);
    out.put_slice(&packet.id.0);
    out.put_u32_le(part_count);
    let fixed_checksum = crc64::checksum(&out[fixed_start..]);
    out.put_u64_le(fixed_checksum);

    if !packet.has_variable_header() {
        return Ok(());
    }

    let variable_start = out.len();
    for part in &packet.parts {
        match part {
            Some(bytes) => out.put_u32_le(bytes.len() as u32),
            None => out.put_u32_le(NULL_PART_SIZE),
        }
    }
    for part in &packet.parts {
        match part {
            Some(bytes) => out.put_u64_le(crc64::checksum(bytes)),
            None => out.put_u64_le(NULL_CHECKSUM),
        }
    }
    let variable_checksum = crc64::checksum(&out[variable_start..]);
    out.put_u64_le(variable_checksum);

    for part in packet.parts.iter().flatten() {
        out.put_slice(part);
    }
    Ok(())
}

/// The number of bytes that [`encode`] appends for this packet.
pub fn encoded_size(packet: &Packet) -> usize {
    if !packet.has_variable_header() {
        return FIXED_HEADER_SIZE;
    }
    let payload: usize = packet.parts.iter().flatten().map(|part| part.len()).sum();
    FIXED_HEADER_SIZE + variable_header_size(packet.parts.len()) + payload
}

fn variable_header_size(part_count: usize) -> usize {
    part_count * (size_of::<u32>() + size_of::<u64>()) + size_of::<u64>()
}

/// Decodes one packet from the start of `input`, if a full packet is there.
///
/// Returns `Ok(None)` when more bytes are necessary, and then removes no
/// bytes. On success, the function removes the bytes of the packet from
/// `input`, and the parts share the allocation of `input` without a copy.
///
/// `max_message_size` is the limit of the total packet length. Thus a
/// malicious or corrupt header cannot make the caller reserve an arbitrary
/// buffer. The function applies the limits of the C++ for the part size and
/// the part count first, and independently.
///
/// # Errors
///
/// Returns the errors of [`decode_with`], with [`DEFAULT_MAX_PART_COUNT`] as
/// the limit of the part count.
pub fn decode(input: &mut BytesMut, max_message_size: u64) -> Result<Option<Packet>, PacketError> {
    decode_with(input, max_message_size, DEFAULT_MAX_PART_COUNT)
}

/// Decodes with an explicit limit of the part count and a limit of bytes.
///
/// The two limits are necessary. The byte limit is a limit of the data that
/// arrives. The part limit is a limit of the memory that the data uses,
/// which is a much larger number.
///
/// # Errors
///
/// - [`PacketError::Signature`]: the first word is not [`SIGNATURE`].
/// - [`PacketError::UnknownType`]: the type word is not a [`PacketType`].
/// - [`PacketError::FixedHeaderChecksum`]: the fixed header has a checksum
///   that does not agree with its bytes.
/// - [`PacketError::VariableHeaderChecksum`]: the variable header has a
///   checksum that does not agree with its bytes.
/// - [`PacketError::PartChecksum`]: a part has a checksum that does not
///   agree with its bytes.
/// - [`PacketError::TooManyParts`]: the part count is more than
///   [`MAX_PART_COUNT`] or more than `max_part_count`.
/// - [`PacketError::PartTooLarge`]: the size of a part is more than
///   [`MAX_PART_SIZE`].
/// - [`PacketError::MessageTooLarge`]: the headers or the full packet are
///   larger than `max_message_size`.
///
/// A checksum of [`NULL_CHECKSUM`] gives no error.
pub fn decode_with(
    input: &mut BytesMut,
    max_message_size: u64,
    max_part_count: u32,
) -> Result<Option<Packet>, PacketError> {
    if input.len() < FIXED_HEADER_SIZE {
        return Ok(None);
    }

    let header = &input[..FIXED_HEADER_SIZE];
    let signature = le::u32_at(header, 0);
    if signature != SIGNATURE {
        return Err(PacketError::Signature(signature));
    }

    let raw_type = le::u16_at(header, 4);
    let packet_type = PacketType::from_wire(raw_type).ok_or(PacketError::UnknownType(raw_type))?;
    let flags = PacketFlags(le::u16_at(header, 6));
    let id = Guid(le::array_at(header, 8));
    let part_count = le::u32_at(header, 24);
    let stored_checksum = le::u64_at(header, 28);

    // The checksum of the fixed header is for bytes 0..28, which are all the
    // bytes before the checksum field.
    if stored_checksum != NULL_CHECKSUM {
        let actual = crc64::checksum(&header[..28]);
        if actual != stored_checksum {
            return Err(PacketError::FixedHeaderChecksum {
                expected: stored_checksum,
                actual,
            });
        }
    }

    // The limit of the protocol comes first, then the limit of this
    // connection. Thus a packet that is illegal for all connections gets that
    // error. A packet that is only more than this client accepts gets the
    // error of the limit that it broke.
    if part_count > MAX_PART_COUNT.min(max_part_count) {
        return Err(PacketError::TooManyParts { count: part_count });
    }

    let has_variable_header = packet_type == PacketType::Message || part_count > 0;
    if !has_variable_header {
        input.advance(FIXED_HEADER_SIZE);
        return Ok(Some(Packet {
            packet_type,
            flags,
            id,
            parts: Vec::new(),
        }));
    }

    // The code allocates no memory from `part_count` until the related bytes
    // arrive. It reads the variable header only when the buffer has all of
    // it. It reads the parts only when the buffer has the full packet.
    let variable_size = variable_header_size(part_count as usize);
    let header_total = FIXED_HEADER_SIZE + variable_size;
    if (header_total as u64) > max_message_size {
        return Err(PacketError::MessageTooLarge {
            size: header_total as u64,
            limit: max_message_size,
        });
    }
    if input.len() < header_total {
        return Ok(None);
    }

    let variable = &input[FIXED_HEADER_SIZE..header_total];
    let stored_variable_checksum = le::u64_at(variable, variable_size - 8);
    if stored_variable_checksum != NULL_CHECKSUM {
        let actual = crc64::checksum(&variable[..variable_size - 8]);
        if actual != stored_variable_checksum {
            return Err(PacketError::VariableHeaderChecksum {
                expected: stored_variable_checksum,
                actual,
            });
        }
    }

    let part_count = part_count as usize;
    let mut payload_size = 0u64;
    for index in 0..part_count {
        let size = le::u32_at(variable, index * 4);
        if size == NULL_PART_SIZE {
            continue;
        }
        if size > MAX_PART_SIZE {
            return Err(PacketError::PartTooLarge { index, size });
        }
        payload_size += u64::from(size);
    }

    let total = header_total as u64 + payload_size;
    if total > max_message_size {
        return Err(PacketError::MessageTooLarge {
            size: total,
            limit: max_message_size,
        });
    }
    if (input.len() as u64) < total {
        return Ok(None);
    }

    // All checks passed and the buffer has the full packet. Only at this
    // point does the code allocate or split memory with a size from the
    // header.
    let checksums_at = part_count * 4;
    let mut sizes = Vec::with_capacity(part_count);
    let mut checksums = Vec::with_capacity(part_count);
    for index in 0..part_count {
        sizes.push(le::u32_at(variable, index * 4));
        let at = checksums_at + index * 8;
        checksums.push(le::u64_at(variable, at));
    }

    input.advance(header_total);
    let mut parts = Vec::with_capacity(part_count);
    for (index, size) in sizes.into_iter().enumerate() {
        if size == NULL_PART_SIZE {
            // A null part also has a checksum word, and the C++ encoder
            // writes NullChecksum there.
            parts.push(None);
            continue;
        }
        let part = input.split_to(size as usize).freeze();
        let expected = checksums[index];
        if expected != NULL_CHECKSUM {
            let actual = crc64::checksum(&part);
            if actual != expected {
                return Err(PacketError::PartChecksum {
                    index,
                    expected,
                    actual,
                });
            }
        }
        parts.push(Some(part));
    }

    Ok(Some(Packet {
        packet_type,
        flags,
        id,
        parts,
    }))
}

/// The checksum of the parts of a message, as the variable header has them.
///
/// Public for tests and for the diagnostics of the connection. The encoder
/// calculates these checksums itself.
pub fn part_checksum(part: Option<&Bytes>) -> u64 {
    match part {
        Some(bytes) => Crc64::new().chain(bytes).finish(),
        None => NULL_CHECKSUM,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NO_LIMIT: u64 = u64::MAX;

    fn round_trip(packet: &Packet) -> Packet {
        let mut buffer = BytesMut::new();
        encode(packet, &mut buffer).unwrap();
        assert_eq!(
            buffer.len(),
            encoded_size(packet),
            "encoded_size disagrees with what encode wrote"
        );
        let decoded = decode(&mut buffer, NO_LIMIT)
            .expect("a packet this encoder wrote must decode")
            .expect("a whole packet was written, so a whole one must come back");
        assert!(
            buffer.is_empty(),
            "decode left {} bytes behind",
            buffer.len()
        );
        decoded
    }

    #[test]
    fn fixed_header_is_thirty_six_bytes_in_the_documented_order() {
        let packet = Packet {
            packet_type: PacketType::Ack,
            flags: PacketFlags::NONE,
            id: Guid::from_parts([1, 0, 0, 0]),
            parts: Vec::new(),
        };
        let mut buffer = BytesMut::new();
        encode(&packet, &mut buffer).unwrap();

        assert_eq!(buffer.len(), FIXED_HEADER_SIZE, "an ack is header-only");
        // The comparison is with the literal bytes, not with `SIGNATURE`. An
        // assertion that reads the same constant as the encoder is a check of
        // the offset and not of the value. And this value is the first item
        // that a proxy examines.
        assert_eq!(&buffer[0..4], b"Omax");
        assert_eq!(SIGNATURE, 0x7861_6d4f);
        assert_eq!(&buffer[4..6], &1u16.to_le_bytes(), "type");
        assert_eq!(&buffer[6..8], &0u16.to_le_bytes(), "flags");
        assert_eq!(
            &buffer[8..24],
            &Guid::from_parts([1, 0, 0, 0]).0,
            "packet id"
        );
        assert_eq!(&buffer[24..28], &0u32.to_le_bytes(), "part count");
        assert_eq!(
            u64::from_le_bytes(buffer[28..36].try_into().unwrap()),
            crc64::checksum(&buffer[..28]),
            "the header checksum covers bytes 0..28 and not itself"
        );
    }

    #[test]
    fn message_packets_always_carry_a_variable_header() {
        // Also with no parts. This rule makes a zero-part message different
        // from an acknowledgement on the wire.
        let packet = Packet::message(Guid::random(), Vec::new(), PacketFlags::NONE);
        let mut buffer = BytesMut::new();
        encode(&packet, &mut buffer).unwrap();
        assert_eq!(
            buffer.len(),
            FIXED_HEADER_SIZE + 8,
            "just the trailing checksum"
        );
        assert_eq!(round_trip(&packet), packet);
    }

    #[test]
    fn acks_with_no_parts_carry_no_variable_header() {
        let packet = Packet {
            packet_type: PacketType::Ack,
            flags: PacketFlags::NONE,
            id: Guid::random(),
            parts: Vec::new(),
        };
        assert_eq!(encoded_size(&packet), FIXED_HEADER_SIZE);
        assert_eq!(round_trip(&packet), packet);
    }

    #[test]
    fn parts_round_trip_including_empty_and_null() {
        let packet = Packet::message(
            Guid::random(),
            vec![
                Some(Bytes::from_static(b"header")),
                None,
                Some(Bytes::new()),
                Some(Bytes::from_static(b"a longer attachment payload")),
            ],
            PacketFlags::REQUEST_ACKNOWLEDGEMENT,
        );
        let decoded = round_trip(&packet);
        assert_eq!(decoded, packet);
        assert_eq!(decoded.parts[1], None, "a null part must not become empty");
        assert_eq!(
            decoded.parts[2],
            Some(Bytes::new()),
            "an empty part must not become null"
        );
    }

    #[test]
    fn a_null_part_and_an_empty_part_differ_on_the_wire() {
        let null = Packet::message(Guid::NULL, vec![None], PacketFlags::NONE);
        let empty = Packet::message(Guid::NULL, vec![Some(Bytes::new())], PacketFlags::NONE);
        let mut null_bytes = BytesMut::new();
        let mut empty_bytes = BytesMut::new();
        encode(&null, &mut null_bytes).unwrap();
        encode(&empty, &mut empty_bytes).unwrap();
        assert_ne!(null_bytes, empty_bytes);
        assert_eq!(
            u32::from_le_bytes(null_bytes[36..40].try_into().unwrap()),
            NULL_PART_SIZE
        );
        assert_eq!(
            u32::from_le_bytes(empty_bytes[36..40].try_into().unwrap()),
            0
        );
    }

    #[test]
    fn decoding_is_incremental_and_consumes_nothing_until_the_packet_is_whole() {
        let packet = Packet::message(
            Guid::random(),
            vec![
                Some(Bytes::from_static(b"one")),
                Some(Bytes::from_static(b"two")),
            ],
            PacketFlags::NONE,
        );
        let mut whole = BytesMut::new();
        encode(&packet, &mut whole).unwrap();

        // One byte at a time: the decoder decodes no packet and removes no
        // bytes until the last byte arrives.
        let mut buffer = BytesMut::new();
        for (index, byte) in whole.iter().enumerate() {
            buffer.put_u8(*byte);
            let result = decode(&mut buffer, NO_LIMIT).expect("valid bytes");
            if index + 1 < whole.len() {
                assert!(result.is_none(), "decoded early at byte {index}");
                assert_eq!(buffer.len(), index + 1, "consumed bytes at {index}");
            } else {
                assert_eq!(result, Some(packet.clone()));
                assert!(buffer.is_empty());
            }
        }
    }

    #[test]
    fn two_packets_in_one_buffer_decode_in_order() {
        let first = Packet::message(
            Guid::from_parts([1, 0, 0, 0]),
            vec![Some(Bytes::from_static(b"first"))],
            PacketFlags::NONE,
        );
        let second = Packet {
            packet_type: PacketType::Ack,
            flags: PacketFlags::NONE,
            id: Guid::from_parts([2, 0, 0, 0]),
            parts: Vec::new(),
        };
        let mut buffer = BytesMut::new();
        encode(&first, &mut buffer).unwrap();
        encode(&second, &mut buffer).unwrap();

        assert_eq!(decode(&mut buffer, NO_LIMIT).unwrap(), Some(first));
        assert_eq!(decode(&mut buffer, NO_LIMIT).unwrap(), Some(second));
        assert_eq!(decode(&mut buffer, NO_LIMIT).unwrap(), None);
        assert!(buffer.is_empty());
    }

    #[test]
    fn a_wrong_signature_is_rejected() {
        let mut buffer = BytesMut::new();
        encode(
            &Packet::message(Guid::NULL, vec![], PacketFlags::NONE),
            &mut buffer,
        )
        .unwrap();
        buffer[0] ^= 0xff;
        assert!(matches!(
            decode(&mut buffer, NO_LIMIT),
            Err(PacketError::Signature(_))
        ));
    }

    #[test]
    fn an_unknown_packet_type_is_rejected() {
        let mut buffer = BytesMut::new();
        encode(
            &Packet::message(Guid::NULL, vec![], PacketFlags::NONE),
            &mut buffer,
        )
        .unwrap();
        buffer[4] = 9;
        // The header checksum also does not agree, and the decoder reports
        // that error first. The test calculates the checksum again, so that
        // the type check runs.
        let checksum = crc64::checksum(&buffer[..28]);
        buffer[28..36].copy_from_slice(&checksum.to_le_bytes());
        assert_eq!(
            decode(&mut buffer, NO_LIMIT),
            Err(PacketError::UnknownType(9))
        );
    }

    #[test]
    fn a_corrupted_part_is_caught_by_its_checksum() {
        let packet = Packet::message(
            Guid::NULL,
            vec![Some(Bytes::from_static(b"payload bytes"))],
            PacketFlags::NONE,
        );
        let mut buffer = BytesMut::new();
        encode(&packet, &mut buffer).unwrap();
        let last = buffer.len() - 1;
        buffer[last] ^= 0xff;
        assert!(matches!(
            decode(&mut buffer, NO_LIMIT),
            Err(PacketError::PartChecksum { index: 0, .. })
        ));
    }

    #[test]
    fn a_corrupted_fixed_header_is_caught_by_its_checksum() {
        let mut buffer = BytesMut::new();
        encode(
            &Packet::message(Guid::random(), vec![], PacketFlags::NONE),
            &mut buffer,
        )
        .unwrap();
        buffer[10] ^= 0xff;
        assert!(matches!(
            decode(&mut buffer, NO_LIMIT),
            Err(PacketError::FixedHeaderChecksum { .. })
        ));
    }

    #[test]
    fn a_corrupted_variable_header_is_caught_by_its_checksum() {
        let packet = Packet::message(
            Guid::NULL,
            vec![Some(Bytes::from_static(b"payload"))],
            PacketFlags::NONE,
        );
        let mut buffer = BytesMut::new();
        encode(&packet, &mut buffer).unwrap();
        // The first part-checksum word, in the variable header.
        buffer[FIXED_HEADER_SIZE + 4] ^= 0xff;
        assert!(matches!(
            decode(&mut buffer, NO_LIMIT),
            Err(PacketError::VariableHeaderChecksum { .. })
        ));
    }

    /// The C++ decoder does not compare the checksum when the stored
    /// checksum is `NullChecksum`. This lets a peer operate that calculates
    /// no checksums, or calculates them only for its first parts. A decoder
    /// that always compares refuses those packets.
    #[test]
    fn a_null_checksum_means_do_not_verify() {
        let packet = Packet::message(
            Guid::random(),
            vec![Some(Bytes::from_static(b"unchecksummed"))],
            PacketFlags::NONE,
        );
        let mut buffer = BytesMut::new();
        encode(&packet, &mut buffer).unwrap();

        // The test sets all three checksums to zero, as a sender without
        // checksums does.
        buffer[28..36].copy_from_slice(&NULL_CHECKSUM.to_le_bytes());
        let variable_end = FIXED_HEADER_SIZE + variable_header_size(1);
        buffer[FIXED_HEADER_SIZE + 4..FIXED_HEADER_SIZE + 12]
            .copy_from_slice(&NULL_CHECKSUM.to_le_bytes());
        buffer[variable_end - 8..variable_end].copy_from_slice(&NULL_CHECKSUM.to_le_bytes());

        assert_eq!(decode(&mut buffer, NO_LIMIT).unwrap(), Some(packet));
    }

    #[test]
    fn an_absurd_part_count_is_rejected_without_allocating() {
        let mut buffer = BytesMut::new();
        encode(
            &Packet::message(Guid::NULL, vec![], PacketFlags::NONE),
            &mut buffer,
        )
        .unwrap();
        buffer[24..28].copy_from_slice(&(MAX_PART_COUNT + 1).to_le_bytes());
        let checksum = crc64::checksum(&buffer[..28]);
        buffer[28..36].copy_from_slice(&checksum.to_le_bytes());
        assert!(matches!(
            decode(&mut buffer, NO_LIMIT),
            Err(PacketError::TooManyParts { .. })
        ));
    }

    #[test]
    fn a_packet_larger_than_the_limit_is_rejected_before_it_is_buffered() {
        let packet = Packet::message(
            Guid::NULL,
            vec![Some(Bytes::from(vec![0u8; 4096]))],
            PacketFlags::NONE,
        );
        let mut buffer = BytesMut::new();
        encode(&packet, &mut buffer).unwrap();
        // The test truncates the packet. The limit must apply from the header
        // alone, before the body arrives.
        buffer.truncate(FIXED_HEADER_SIZE + variable_header_size(1));
        assert!(matches!(
            decode(&mut buffer, 1024),
            Err(PacketError::MessageTooLarge { .. })
        ));
    }

    /// A part count that the protocol permits but that is very expensive to
    /// receive.
    ///
    /// 2^27 parts is less than `MAX_PART_COUNT`. At 12 wire bytes for each
    /// part, it is a 1.5 GB packet. But the receiver uses approximately 44
    /// bytes for each part, so the byte limit alone is not a memory limit.
    /// The decoder refuses the packet when the buffer has 36 bytes and
    /// before it reserves memory.
    #[test]
    fn a_huge_part_count_is_rejected_before_the_bytes_arrive() {
        let mut buffer = BytesMut::new();
        encode(
            &Packet::message(Guid::NULL, vec![], PacketFlags::NONE),
            &mut buffer,
        )
        .unwrap();
        buffer[24..28].copy_from_slice(&(1u32 << 27).to_le_bytes());
        let checksum = crc64::checksum(&buffer[..28]);
        buffer[28..36].copy_from_slice(&checksum.to_le_bytes());
        // The fixed header and the variable-header checksum at the end, which
        // a zero-part message packet also has. The test sends none of the
        // 1.5 GB that the header declares.
        assert_eq!(buffer.len(), FIXED_HEADER_SIZE + 8);
        assert!(matches!(
            decode(&mut buffer, 64 * 1024 * 1024),
            Err(PacketError::TooManyParts { .. })
        ));
    }

    /// The byte limit is not a limit of the memory that a received packet
    /// uses, so the part count has its own limit.
    ///
    /// Measured without this limit: a peer that sent 512 MiB and declared
    /// 44 739 239 empty parts increased the peak RSS to 2.31 GiB. Each of
    /// those parts is 12 bytes on the wire and approximately 44 in memory.
    /// The packet in this test is much smaller than a byte limit of 512 MB,
    /// and the decoder must refuse it.
    #[test]
    fn a_part_count_within_the_byte_ceiling_is_still_bounded() {
        let mut buffer = BytesMut::new();
        encode(
            &Packet::message(Guid::NULL, vec![], PacketFlags::NONE),
            &mut buffer,
        )
        .unwrap();
        let parts = DEFAULT_MAX_PART_COUNT + 1;
        buffer[24..28].copy_from_slice(&parts.to_le_bytes());
        let checksum = crc64::checksum(&buffer[..28]);
        buffer[28..36].copy_from_slice(&checksum.to_le_bytes());

        // 65 537 parts are 786 KB on the wire, much less than the byte limit.
        assert!(u64::from(parts) * 12 < 512 * 1024 * 1024);
        assert_eq!(
            decode(&mut buffer.clone(), 512 * 1024 * 1024),
            Err(PacketError::TooManyParts { count: parts })
        );

        // A caller that wants more parts can increase the limit, and then the
        // byte limit applies.
        assert!(matches!(
            decode_with(&mut buffer, 512 * 1024 * 1024, MAX_PART_COUNT),
            Ok(None)
        ));
    }

    #[test]
    fn truncated_input_never_panics() {
        let packet = Packet::message(
            Guid::random(),
            vec![Some(Bytes::from_static(b"abc")), None, Some(Bytes::new())],
            PacketFlags::REQUEST_ACKNOWLEDGEMENT,
        );
        let mut whole = BytesMut::new();
        encode(&packet, &mut whole).unwrap();
        for length in 0..whole.len() {
            let mut truncated = BytesMut::from(&whole[..length]);
            // The result is "need more" or a clean error, and not a panic.
            let _ = decode(&mut truncated, NO_LIMIT);
        }
    }

    /// The numbers of the protocol, as literals.
    ///
    /// Each other limit test uses `MAX_X + 1`, which also passes if the limit
    /// is incorrect. With half of `MAX_PART_SIZE`, the crate refuses traffic
    /// that the protocol permits, and the tests stay green.
    #[test]
    fn the_limits_are_the_protocol_s_limits() {
        assert_eq!(
            MAX_PART_SIZE,
            1024 * 1024 * 1024,
            "MaxMessagePartSize is 1 GB"
        );
        assert_eq!(
            MAX_PART_COUNT, 268_435_456,
            "MaxMessagePartCount is 1 << 28"
        );
        assert_eq!(FIXED_HEADER_SIZE, 36);
        assert_eq!(NULL_PART_SIZE, 4_294_967_295);
        assert_eq!(NULL_CHECKSUM, 0);
    }

    /// The encoder must refuse a part that is larger than the size word can
    /// contain, and must not truncate it. A truncated part breaks the
    /// connection permanently: the peer reads the declared number of bytes
    /// and then parses the remaining payload as more packets.
    ///
    /// The part is one byte larger than `MAX_PART_SIZE`. The test does not
    /// read or write the bytes of the part: `validate` reads only the length.
    #[test]
    fn a_part_too_large_for_the_size_word_is_refused() {
        // `MAX_PART_SIZE` is 1 GiB, much less than the u32 limit. Thus the
        // protocol limit applies first and a wrap cannot occur.
        assert!(u64::from(MAX_PART_SIZE) < u64::from(u32::MAX));

        let too_large = MAX_PART_SIZE as usize + 1;
        let packet = Packet::message(
            Guid::NULL,
            vec![Some(Bytes::from(vec![0_u8; too_large]))],
            PacketFlags::NONE,
        );
        assert!(matches!(
            validate(&packet),
            Err(PacketError::PartTooLarge { index: 0, size }) if size == MAX_PART_SIZE + 1
        ));

        // `encode` calls `validate` first, and it writes nothing for a
        // packet that `validate` refuses.
        let mut out = BytesMut::new();
        assert!(matches!(
            encode(&packet, &mut out),
            Err(PacketError::PartTooLarge { index: 0, size }) if size == MAX_PART_SIZE + 1
        ));
        assert!(out.is_empty());
    }

    #[test]
    fn a_packet_with_one_part_passes_validate() {
        // `validate` accepts a packet that has a legal part count. It is not
        // practical to make 2^28 parts, thus this test does not examine the
        // refusal of a count that is too large.
        // `an_absurd_part_count_is_rejected_without_allocating` examines the
        // refusal of the decoder.
        let packet = Packet::message(
            Guid::NULL,
            vec![Some(Bytes::from_static(b"small"))],
            PacketFlags::NONE,
        );
        assert!(validate(&packet).is_ok());
    }

    #[test]
    fn flags_are_a_bit_set() {
        assert!(
            PacketFlags::REQUEST_ACKNOWLEDGEMENT.contains(PacketFlags::REQUEST_ACKNOWLEDGEMENT)
        );
        assert!(!PacketFlags::NONE.contains(PacketFlags::REQUEST_ACKNOWLEDGEMENT));
        assert!(PacketFlags::REQUEST_ACKNOWLEDGEMENT.contains(PacketFlags::NONE));
    }

    #[test]
    fn part_checksum_of_a_null_part_is_the_null_checksum() {
        assert_eq!(part_checksum(None), NULL_CHECKSUM);
        assert_eq!(part_checksum(Some(&Bytes::new())), 0);
        assert_ne!(
            part_checksum(Some(&Bytes::from_static(b"x"))),
            NULL_CHECKSUM
        );
    }
}
