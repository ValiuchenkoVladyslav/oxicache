//! On-disk layout of the log file.
//!
//! ```text
//! offset 0      superblock slot 0   (one 4 KiB block)
//! offset 4096   superblock slot 1   (one 4 KiB block)
//! offset 8192   data area: `data_size` bytes, a multiple of 4 KiB, used as a ring
//! ```
//!
//! A log sequence number (LSN) is a byte position in the endless logical log;
//! it lives at `DATA_OFFSET + lsn % data_size` in the file. Records are packed
//! back to back with no alignment and may wrap around the end of the data
//! area. A record is
//!
//! ```text
//! crc32c u32 | len u32 | lsn u64 | epoch u32 | kind u8 | payload (len bytes)
//! ```
//!
//! with the CRC over everything after itself. SET's payload is
//! `klen u32 | key | value`; DEL's is the key. Integers are little-endian.
//!
//! The file is reused in place, so the bytes after the end of the log are
//! zeros (fresh file), records from an earlier lap of the ring, or records a
//! crashed run wrote but never acknowledged. None of them is read as part of
//! the log: a zero header fails its CRC, an earlier lap's record names an LSN
//! `data_size` lower than its position, and a crashed run's leftovers carry an
//! epoch lower than the records the next run wrote before them.

/// Unit of every write: the file is written in whole, aligned 4 KiB blocks,
/// which is the page size of current SSDs and what `O_DIRECT` needs.
pub const BLOCK: usize = 4096;
/// Where the data area starts, after the two superblock slots.
pub const DATA_OFFSET: u64 = 2 * BLOCK as u64;
pub const HEADER: usize = 4 + 4 + 8 + 4 + 1;

const SET: u8 = 1;
const DEL: u8 = 2;

const MAGIC: [u8; 8] = *b"OXIWAL\0\x01";
/// Bytes of the superblock the CRC covers; the CRC follows them.
const SUPER_BODY: usize = 8 + 8 + 4 + 8 + 8;

/// One logged write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Record<'a> {
    Set(&'a [u8], &'a [u8]),
    Del(&'a [u8]),
}

impl Record<'_> {
    /// Bytes this record takes in the log, header included.
    #[inline]
    pub fn size(&self) -> u64 {
        (HEADER + self.payload_len()) as u64
    }

    #[inline]
    fn payload_len(&self) -> usize {
        match self {
            Record::Set(k, v) => 4 + k.len() + v.len(),
            Record::Del(k) => k.len(),
        }
    }

    /// Append the encoded record, stamped with `lsn` and `epoch`, to `buf`.
    pub fn encode(&self, lsn: u64, epoch: u32, buf: &mut Vec<u8>) {
        let start = buf.len();
        buf.reserve(self.size() as usize);
        buf.extend_from_slice(&[0; 4]);
        buf.extend_from_slice(&(self.payload_len() as u32).to_le_bytes());
        buf.extend_from_slice(&lsn.to_le_bytes());
        buf.extend_from_slice(&epoch.to_le_bytes());
        match self {
            Record::Set(k, v) => {
                buf.push(SET);
                buf.extend_from_slice(&(k.len() as u32).to_le_bytes());
                buf.extend_from_slice(k);
                buf.extend_from_slice(v);
            }
            Record::Del(k) => {
                buf.push(DEL);
                buf.extend_from_slice(k);
            }
        }
        let crc = crc32c::crc32c(&buf[start + 4..]);
        buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
    }
}

/// A record header as read, before its payload is checked.
#[derive(Clone, Copy, Debug)]
pub struct Header {
    crc: u32,
    pub len: u32,
    pub lsn: u64,
    pub epoch: u32,
}

impl Header {
    pub fn parse(b: &[u8; HEADER]) -> Self {
        Self {
            crc: u32::from_le_bytes(b[0..4].try_into().unwrap()),
            len: u32::from_le_bytes(b[4..8].try_into().unwrap()),
            lsn: u64::from_le_bytes(b[8..16].try_into().unwrap()),
            epoch: u32::from_le_bytes(b[16..20].try_into().unwrap()),
        }
    }

    /// Check the CRC over the header's tail and `payload`, then decode.
    /// `None` for anything that is not a well-formed record.
    pub fn decode<'a>(&self, raw: &[u8; HEADER], payload: &'a [u8]) -> Option<Record<'a>> {
        let mut crc = crc32c::crc32c(&raw[4..]);
        crc = crc32c::crc32c_append(crc, payload);
        if crc != self.crc {
            return None;
        }
        match raw[20] {
            SET => {
                let klen = u32::from_le_bytes(payload.get(..4)?.try_into().unwrap()) as usize;
                let rest = &payload[4..];
                (klen <= rest.len()).then(|| Record::Set(&rest[..klen], &rest[klen..]))
            }
            DEL => Some(Record::Del(payload)),
            _ => None,
        }
    }
}

/// The file's root: where replay starts and which epoch last wrote. Two
/// slots, written alternately, so a torn superblock write leaves the other
/// slot intact; the valid slot with the higher `seq` wins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Superblock {
    pub seq: u64,
    /// Epoch of the run that wrote this; the next run takes `epoch + 1`.
    pub epoch: u32,
    /// LSN replay starts at. Everything before it is free space.
    pub start: u64,
    pub data_size: u64,
}

impl Superblock {
    pub fn slot(&self) -> u64 {
        (self.seq % 2) * BLOCK as u64
    }

    pub fn encode(&self, b: &mut [u8]) {
        b.fill(0);
        b[0..8].copy_from_slice(&MAGIC);
        b[8..16].copy_from_slice(&self.seq.to_le_bytes());
        b[16..20].copy_from_slice(&self.epoch.to_le_bytes());
        b[20..28].copy_from_slice(&self.start.to_le_bytes());
        b[28..36].copy_from_slice(&self.data_size.to_le_bytes());
        let crc = crc32c::crc32c(&b[..SUPER_BODY]);
        b[SUPER_BODY..SUPER_BODY + 4].copy_from_slice(&crc.to_le_bytes());
    }

    pub fn decode(b: &[u8]) -> Option<Self> {
        if b[0..8] != MAGIC {
            return None;
        }
        let crc = u32::from_le_bytes(b[SUPER_BODY..SUPER_BODY + 4].try_into().unwrap());
        if crc != crc32c::crc32c(&b[..SUPER_BODY]) {
            return None;
        }
        Some(Self {
            seq: u64::from_le_bytes(b[8..16].try_into().unwrap()),
            epoch: u32::from_le_bytes(b[16..20].try_into().unwrap()),
            start: u64::from_le_bytes(b[20..28].try_into().unwrap()),
            data_size: u64::from_le_bytes(b[28..36].try_into().unwrap()),
        })
    }
}

/// A 4 KiB-aligned, zero-initialised byte buffer, as `O_DIRECT` requires.
/// Built from aligned pages, so it needs no custom allocator.
#[derive(Default)]
pub struct Aligned(Vec<Page>);

#[derive(Clone, Copy)]
#[repr(C, align(4096))]
struct Page([u8; BLOCK]);

impl Aligned {
    pub fn zeroed(len: usize) -> Self {
        assert!(len.is_multiple_of(BLOCK));
        Self(vec![Page([0; BLOCK]); len / BLOCK])
    }

    /// Grow to at least `len` bytes (a multiple of [`BLOCK`]).
    pub fn reserve(&mut self, len: usize) {
        let pages = len.div_ceil(BLOCK);
        if self.0.len() < pages {
            self.0.resize(pages, Page([0; BLOCK]));
        }
    }

    pub fn len(&self) -> usize {
        self.0.len() * BLOCK
    }

    pub fn as_mut(&mut self) -> &mut [u8] {
        // SAFETY: `Page` is plain bytes with no padding, and the pages are
        // contiguous in the vector.
        unsafe { std::slice::from_raw_parts_mut(self.0.as_mut_ptr().cast(), self.0.len() * BLOCK) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(r: Record<'_>) {
        let mut buf = vec![0xAA];
        r.encode(77, 3, &mut buf);
        assert_eq!(buf.len() as u64 - 1, r.size());
        let raw: [u8; HEADER] = buf[1..1 + HEADER].try_into().unwrap();
        let h = Header::parse(&raw);
        assert_eq!((h.lsn, h.epoch), (77, 3));
        let payload = &buf[1 + HEADER..];
        assert_eq!(payload.len(), h.len as usize);
        assert_eq!(h.decode(&raw, payload), Some(r));
        // Any flipped bit fails the CRC.
        let mut bad = payload.to_vec();
        if let Some(b) = bad.last_mut() {
            *b ^= 1;
            assert_eq!(h.decode(&raw, &bad), None);
        }
    }

    #[test]
    fn records_roundtrip() {
        roundtrip(Record::Set(b"key", b"value"));
        roundtrip(Record::Set(b"", b""));
        roundtrip(Record::Del(b"key"));
        roundtrip(Record::Del(b""));
    }

    #[test]
    fn zeros_are_not_a_record() {
        let raw = [0; HEADER];
        assert_eq!(Header::parse(&raw).decode(&raw, &[]), None);
    }

    #[test]
    fn superblock_roundtrip_and_corruption() {
        let s = Superblock {
            seq: 5,
            epoch: 9,
            start: 123_456,
            data_size: 1 << 30,
        };
        let mut b = vec![0; BLOCK];
        s.encode(&mut b);
        assert_eq!(Superblock::decode(&b), Some(s));
        assert_eq!(s.slot(), BLOCK as u64);
        b[25] ^= 1;
        assert_eq!(Superblock::decode(&b), None);
        assert_eq!(Superblock::decode(&[0; BLOCK]), None);
    }

    #[test]
    fn aligned_buffers_are_aligned() {
        let mut a = Aligned::zeroed(2 * BLOCK);
        a.reserve(3 * BLOCK + 1);
        let s = a.as_mut();
        assert_eq!(s.len(), 4 * BLOCK);
        assert_eq!(s.as_ptr() as usize % BLOCK, 0);
        assert!(s.iter().all(|&b| b == 0));
    }
}
