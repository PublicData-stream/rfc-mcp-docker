//! Version 1 byte trigrams, derived directly from the digest-verified original.

use std::io::{self, Read};

use rfc_core::BlobDigest;

const UNIVERSE: usize = 1 << 24;
pub const MAX_GRAMS: usize = 131_072;
const BUFFER: usize = 64 * 1024;

pub fn gram(bytes: [u8; 3]) -> i32 {
    i32::from_be_bytes([0, bytes[0], bytes[1], bytes[2]])
}

/// None means the verified original exceeded the per-digest posting limit.
pub fn verified_grams(
    original: impl Read,
    length: u64,
    digest: BlobDigest,
) -> io::Result<Option<Vec<i32>>> {
    let limit = length.checked_add(1).ok_or(io::ErrorKind::InvalidInput)?;
    let mut original = original.take(limit);
    let mut bits = vec![0u64; UNIVERSE / 64];
    let mut selected = Vec::new();
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0; BUFFER];
    let mut rolling = 0usize;
    let mut read = 0u64;
    loop {
        let n = original.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        if selected.len() <= MAX_GRAMS {
            for &byte in &buffer[..n] {
                rolling = ((rolling << 8) | usize::from(byte)) & (UNIVERSE - 1);
                read += 1;
                if read >= 3 {
                    let word = &mut bits[rolling / 64];
                    let bit = 1u64 << (rolling % 64);
                    if *word & bit == 0 {
                        *word |= bit;
                        selected.push(rolling as i32);
                        if selected.len() > MAX_GRAMS {
                            break;
                        }
                    }
                }
            }
        }
    }
    if limit - original.limit() != length || hasher.finalize().as_bytes() != digest.as_bytes() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "original content differs",
        ));
    }
    if selected.len() > MAX_GRAMS {
        return Ok(None);
    }
    selected.sort_unstable();
    Ok(Some(selected))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verified_stream_preserves_bytes_and_boundaries() {
        let mut bytes = vec![b'T'; BUFFER - 1];
        bytes.extend_from_slice(b"LS\r\n\0\xffTLS");
        let want = bytes
            .windows(3)
            .map(|w| gram([w[0], w[1], w[2]]))
            .collect::<std::collections::BTreeSet<_>>();
        let digest = BlobDigest::hash(&bytes);
        let actual = verified_grams(&*bytes, bytes.len() as u64, digest)
            .unwrap()
            .unwrap();
        assert_eq!(actual, want.into_iter().collect::<Vec<_>>());
        assert_eq!(gram(*b"TLS"), 0x544c53);
        assert!(verified_grams(&*bytes, bytes.len() as u64 - 1, digest).is_err());
        bytes[0] = b'L';
        assert!(verified_grams(&*bytes, bytes.len() as u64, digest).is_err());
        for short in [b"".as_slice(), b"T", b"TL"] {
            assert_eq!(
                verified_grams(short, short.len() as u64, BlobDigest::hash(short)).unwrap(),
                Some(vec![])
            );
        }
    }
}
