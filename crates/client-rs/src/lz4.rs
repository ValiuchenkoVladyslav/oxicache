//! LZ4 for large values, a matter between clients: the server stores the
//! bytes it is given. A compressed value is [`MARK`], the length of the
//! MessagePack as a `u32` (little-endian), then that MessagePack as one LZ4
//! block. No MessagePack starts with [`MARK`], so a reader tells the two
//! apart by the first byte, whatever its own threshold is.

use bytes::Bytes;
use lz4_flex::block;
use serde::de::DeserializeOwned;

use crate::{Error, MAX_FRAME, Result};

/// The one byte the MessagePack format never uses.
const MARK: u8 = 0xc1;
/// `MARK` and the `u32` length.
const HEAD: usize = 1 + size_of::<u32>();

/// The threshold of a client that compresses nothing: no value is longer.
pub(crate) const OFF: usize = usize::MAX;

/// `prefix` and then `value` compressed, or `None` if `value` is to be sent
/// as it is: it is no longer than `above`, does not get smaller, or is one
/// that readers would refuse to decompress.
pub(crate) fn compress(prefix: &[u8], value: &[u8], above: usize) -> Option<Bytes> {
    if value.len() <= above || value.len() > MAX_FRAME {
        return None;
    }
    let at = prefix.len() + HEAD;
    let mut out = Vec::with_capacity(at + block::get_maximum_output_size(value.len()));
    out.extend_from_slice(prefix);
    out.push(MARK);
    out.extend_from_slice(&(value.len() as u32).to_le_bytes());
    out.resize(out.capacity(), 0);
    let len = block::compress_into(value, &mut out[at..]).ok()?;
    if HEAD + len >= value.len() {
        return None;
    }
    out.truncate(at + len);
    Some(out.into())
}

/// A stored value, compressed or not, as `V`.
pub(crate) fn decode<V: DeserializeOwned>(stored: &[u8]) -> Result<V> {
    let Some(packed) = stored.strip_prefix(&[MARK]) else {
        return Ok(rmp_serde::from_slice(stored)?);
    };
    let (len, block) = block::uncompressed_size(packed)?;
    // The length is only a claim, and allocated before it is proven.
    if len > MAX_FRAME {
        return Err(Error::DecompressedTooLarge(len));
    }
    Ok(rmp_serde::from_slice(&block::decompress(block, len)?)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// "a" 100 times as the TypeScript client stores it with a threshold
    /// below that; its tests read what this client makes of it.
    const FROM_TS: &[u8] = b"\xc1\x66\0\0\0\x3f\xd9\x64\x61\x01\0\x4a\x60aaaaaa";

    fn encoded(value: &str) -> Vec<u8> {
        rmp_serde::to_vec_named(value).unwrap()
    }

    #[test]
    fn only_longer_values_that_shrink_are_compressed() {
        let value = encoded(&"a".repeat(100));
        assert_eq!(compress(b"", &value, value.len()), None);
        assert_eq!(compress(b"", &value, OFF), None);
        let stored = compress(b"key", &value, value.len() - 1).unwrap();
        let stored = stored.strip_prefix(b"key").unwrap();
        assert!(stored.len() < value.len());
        assert_eq!(decode::<String>(stored).unwrap(), "a".repeat(100));
        let random: Vec<u8> = (0..=255).collect();
        assert_eq!(compress(b"", &random, 0), None);
        assert_eq!(compress(b"", &[], 0), None);
        assert_eq!(compress(b"", &vec![0; MAX_FRAME + 1], 0), None);
    }

    #[test]
    fn the_typescript_clients_values_are_read() {
        assert_eq!(decode::<String>(FROM_TS).unwrap(), "a".repeat(100));
    }

    #[test]
    fn broken_values_are_errors() {
        for bad in [&FROM_TS[..1], &FROM_TS[..4], &FROM_TS[..8]] {
            let err = decode::<String>(bad).unwrap_err();
            assert!(matches!(err, Error::Decompress(_)), "{err}");
        }
        let err = decode::<String>(b"\xc1\xff\xff\xff\xff\0").unwrap_err();
        assert!(
            matches!(err, Error::DecompressedTooLarge(0xffff_ffff)),
            "{err}"
        );
    }
}
