use crate::error::YsonError;

#[inline]
pub fn read_uvarint(input: &[u8]) -> Result<(u64, usize), YsonError> {
    let mut result: u64 = 0;
    let mut shift = 0;

    for (i, &byte) in input.iter().enumerate() {
        if i >= 10 {
            return Err(YsonError::Custom("Varint too long (overflow u64)".into()));
        }

        let bits = u64::from(byte & 0x7F);
        // The 10th byte holds only the top bit of a `u64`. Without this
        // check, the shift discards all other bits with no error, and
        // corrupt input decodes to an incorrect value.
        if shift == 63 && bits > 1 {
            return Err(YsonError::Custom("Varint overflows u64".into()));
        }
        result |= bits << shift;
        if (byte & 0x80) == 0 {
            return Ok((result, i + 1));
        }
        shift += 7;
    }

    // When the bytes end in a varint, the input is truncated, not corrupt.
    // `UnexpectedEof` lets a streaming reader know that the buffer ends in a
    // record and that more data is necessary. With a `Custom` error here, the
    // reader cannot know that the data is not corrupt.
    Err(YsonError::UnexpectedEof(input.len()))
}

#[inline]
pub fn read_varint(input: &[u8]) -> Result<(i64, usize), YsonError> {
    let (u_val, consumed) = read_uvarint(input)?;
    let val = ((u_val >> 1) as i64) ^ (-((u_val & 1) as i64));
    Ok((val, consumed))
}

#[inline]
pub fn write_uvarint(mut val: u64, buf: &mut Vec<u8>) {
    while val >= 0x80 {
        buf.push((val as u8) | 0x80);
        val >>= 7;
    }
    buf.push(val as u8);
}

#[inline]
pub fn write_varint(val: i64, buf: &mut Vec<u8>) {
    let zigzag = ((val << 1) ^ (val >> 63)) as u64;
    write_uvarint(zigzag, buf);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_varint_overflow_exact() {
        let mut input = vec![0x80; 11];
        input.push(0x01);
        let res = read_uvarint(&input);
        assert!(res.is_err());
    }

    /// A varint of a `u64` can have 10 bytes, but the 10th byte holds only
    /// one bit. A payload with more bits there is an error. It is not a value
    /// that the decoder truncates from incorrect input.
    #[test]
    fn a_ten_byte_varint_that_overflows_is_an_error() {
        let mut overflowing = vec![0x81; 9];
        overflowing.push(0x7F);
        assert!(read_uvarint(&overflowing).is_err());

        // `u64::MAX` has 10 bytes with only one bit in the last byte, and
        // the decoder must continue to decode it.
        let mut buf = Vec::new();
        write_uvarint(u64::MAX, &mut buf);
        assert_eq!(buf.len(), 10);
        assert_eq!(read_uvarint(&buf).unwrap(), (u64::MAX, 10));
    }

    #[test]
    fn test_roundtrip_varint() {
        let mut buf = Vec::new();
        write_varint(-12345, &mut buf);
        let (val, consumed) = read_varint(&buf).unwrap();
        assert_eq!(val, -12345);
        assert_eq!(consumed, buf.len());
    }
}
