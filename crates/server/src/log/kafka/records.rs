//! Batches of records as Kafka stores them (magic 2), which its brokers hand on as
//! they were written: <https://kafka.apache.org/documentation/#recordbatch>.
//!
//! Only what the logs need: no compression, no transactions and no headers. The
//! time of a batch is the broker's, which writes it over the header's last field
//! and leaves the rest as it was.

use bytes::{BufMut, Bytes, BytesMut};
use crc_fast::{CrcAlgorithm, checksum};

/// Everything before the records.
const HEADER: usize = 61;
/// Where the checksum is; it covers what follows it.
const CRC: usize = 17;
/// Attributes: how it is compressed, and whether it is Kafka's own.
const COMPRESSED: u16 = 0b111;
const CONTROL: u16 = 1 << 5;

/// What the header of a batch says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Batch {
    /// The number after its last record, whether or not that is still there.
    pub next: i64,
    /// When the broker wrote it, in milliseconds since 1970.
    pub time: i64,
    /// Whether it has records that were not given, as they are compressed.
    pub compressed: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Unreadable;

/// A batch of these records, each a key and a value.
pub fn encode(records: impl Iterator<Item = (Vec<u8>, Vec<u8>)>, now: i64) -> Bytes {
    let mut b = BytesMut::new();
    b.put_i64(0);
    b.put_i32(0); // its length, below
    b.put_i32(-1);
    b.put_i8(2);
    b.put_u32(0); // the checksum, below
    b.put_i16(0);
    b.put_i32(0); // the number of the last record, below
    b.put_i64(now);
    b.put_i64(now);
    b.put_i64(-1);
    b.put_i16(-1);
    b.put_i32(-1);
    b.put_i32(0); // how many there are, below
    let mut count = 0;
    let mut record = Vec::new();
    for (i, (key, value)) in records.enumerate() {
        record.clear();
        record.push(0);
        put_varint(&mut record, 0);
        put_varint(&mut record, i as i64);
        for part in [&key, &value] {
            put_varint(&mut record, part.len() as i64);
            record.extend_from_slice(part);
        }
        put_varint(&mut record, 0);
        let mut len = Vec::new();
        put_varint(&mut len, record.len() as i64);
        b.put_slice(&len);
        b.put_slice(&record);
        count += 1;
    }
    let len = i32::try_from(b.len() - 12).expect("a batch is small");
    b[8..12].copy_from_slice(&len.to_be_bytes());
    b[23..27].copy_from_slice(&i32::to_be_bytes(count - 1));
    b[57..HEADER].copy_from_slice(&i32::to_be_bytes(count));
    let crc = crc32c(&b[CRC + 4..]);
    b[CRC..CRC + 4].copy_from_slice(&crc.to_be_bytes());
    b.freeze()
}

/// Read the batches in `b` one by one: for each, give `sink` its time and the
/// records from number `next` on, a key and its value, and then return what its
/// header says. `None` at the end, where a batch may be cut off.
pub fn decode(
    b: &mut &[u8],
    next: i64,
    sink: &mut impl FnMut(i64, &[u8], &[u8]),
) -> Result<Option<Batch>, Unreadable> {
    let Some(len) = b.get(8..12) else {
        return Ok(None);
    };
    let len = 12 + i32::from_be_bytes(len.try_into().expect("four bytes")).max(0) as usize;
    let Some((batch, rest)) = b.split_at_checked(len) else {
        return Ok(None);
    };
    *b = rest;
    let (head, mut records) = batch.split_first_chunk::<HEADER>().ok_or(Unreadable)?;
    let i64_at = |at: usize| i64::from_be_bytes(head[at..at + 8].try_into().expect("eight"));
    let i32_at = |at: usize| i32::from_be_bytes(head[at..at + 4].try_into().expect("four"));
    let attributes = u16::from_be_bytes([head[21], head[22]]);
    let (base, last) = (i64_at(0), i32_at(23));
    if head[16] != 2 || crc32c(&batch[CRC + 4..]) != i32_at(CRC) as u32 {
        return Err(Unreadable);
    }
    let mut batch = Batch {
        next: base + i64::from(last) + 1,
        time: i64_at(35),
        compressed: false,
    };
    if attributes & CONTROL != 0 || batch.next <= next {
        return Ok(Some(batch));
    }
    if attributes & COMPRESSED != 0 {
        batch.compressed = true;
        return Ok(Some(batch));
    }
    for _ in 0..i32_at(57) {
        let len = varint(&mut records)?;
        let mut record = take(&mut records, len)?;
        take(&mut record, 1)?;
        varint(&mut record)?;
        let number = base + varint(&mut record)?;
        let len = varint(&mut record)?;
        let key = take(&mut record, len.max(0))?;
        let len = varint(&mut record)?;
        let value = take(&mut record, len.max(0))?;
        if number >= next {
            sink(batch.time, key, value);
        }
    }
    Ok(Some(batch))
}

fn crc32c(b: &[u8]) -> u32 {
    checksum(CrcAlgorithm::Crc32Iscsi, b) as u32
}

fn take<'a>(b: &mut &'a [u8], len: i64) -> Result<&'a [u8], Unreadable> {
    let len = usize::try_from(len).map_err(|_| Unreadable)?;
    let (part, rest) = b.split_at_checked(len).ok_or(Unreadable)?;
    *b = rest;
    Ok(part)
}

/// Seven bits a byte, the lowest first; negative numbers take turns with the others.
fn put_varint(b: &mut Vec<u8>, n: i64) {
    let mut n = ((n << 1) ^ (n >> 63)) as u64;
    while n >= 0x80 {
        b.push(n as u8 | 0x80);
        n >>= 7;
    }
    b.push(n as u8);
}

fn varint(b: &mut &[u8]) -> Result<i64, Unreadable> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let byte = take(b, 1)?[0];
        n |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok((n >> 1) as i64 ^ -((n & 1) as i64));
        }
    }
    Err(Unreadable)
}

#[cfg(test)]
mod tests {
    use kafka_protocol::records::{
        Compression, NO_PARTITION_LEADER_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE,
        Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
    };

    use super::*;

    fn some(n: u8) -> impl Iterator<Item = (Vec<u8>, Vec<u8>)> {
        (0..n).map(|i| (vec![i; 21], vec![i; usize::from(i % 3)]))
    }

    /// What a broker does to a batch.
    fn stored(b: Bytes, base: i64, time: i64) -> Vec<u8> {
        let mut b = b.to_vec();
        b[..8].copy_from_slice(&base.to_be_bytes());
        b[22] |= 1 << 3;
        b[35..43].copy_from_slice(&time.to_be_bytes());
        let crc = crc32c(&b[CRC + 4..]);
        b[CRC..CRC + 4].copy_from_slice(&crc.to_be_bytes());
        b
    }

    /// The time, the key and the value.
    type Read = (i64, Vec<u8>, Vec<u8>);

    fn all(mut b: &[u8], next: i64) -> (Vec<Read>, Vec<Batch>) {
        let (mut records, mut batches) = (Vec::new(), Vec::new());
        let mut sink = |t, k: &[u8], v: &[u8]| records.push((t, k.to_vec(), v.to_vec()));
        while let Some(batch) = decode(&mut b, next, &mut sink).unwrap() {
            batches.push(batch);
        }
        (records, batches)
    }

    #[test]
    fn batches_come_back() {
        let mut log = stored(encode(some(200), 5), 100, 1_000);
        log.extend(stored(encode(some(3), 5), 300, 2_000));
        let (records, batches) = all(&log, 0);
        assert_eq!(
            batches,
            [
                Batch {
                    next: 300,
                    time: 1_000,
                    compressed: false
                },
                Batch {
                    next: 303,
                    time: 2_000,
                    compressed: false
                }
            ]
        );
        assert_eq!(records.len(), 203);
        assert_eq!(records[7], (1_000, vec![7; 21], vec![7; 1]));
        assert_eq!(records[202], (2_000, vec![2; 21], vec![2; 2]));
        // From the middle of a batch, and past the first one.
        assert_eq!(all(&log, 299).0.len(), 4);
        assert_eq!(all(&log, 301).0.len(), 2);
        // Cut off, the last batch is left out.
        for cut in [1, 50, log.len() - 1] {
            assert!(all(&log[..cut], 0).1.len() <= 1);
        }
        let mut broken = log.clone();
        broken[80] ^= 1;
        assert_eq!(
            decode(&mut &broken[..], 0, &mut |_, _, _| {}),
            Err(Unreadable)
        );
    }

    #[test]
    fn as_another_client_reads_and_writes_them() {
        let mut ours = encode(some(50), 77);
        let read = RecordBatchDecoder::decode(&mut ours).unwrap().records;
        assert_eq!(read.len(), 50);
        for (i, (record, (key, value))) in read.iter().zip(some(50)).enumerate() {
            assert_eq!(record.offset, i as i64);
            assert_eq!(record.timestamp, 77);
            assert_eq!(record.key.as_deref(), Some(&key[..]));
            assert_eq!(record.value.as_deref(), Some(&value[..]));
        }

        let theirs = some(50).enumerate().map(|(i, (key, value))| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: NO_PARTITION_LEADER_EPOCH,
            producer_id: NO_PRODUCER_ID,
            producer_epoch: NO_PRODUCER_EPOCH,
            timestamp_type: TimestampType::LogAppend,
            // With holes, as compaction leaves them.
            offset: 2 * i as i64,
            sequence: NO_SEQUENCE,
            timestamp: 77 + i as i64,
            key: Some(key.into()),
            value: (i % 2 == 0).then(|| value.into()),
            headers: [("a".into(), Some(Bytes::from_static(b"b")))].into(),
        });
        let theirs: Vec<Record> = theirs.collect();
        let mut b = BytesMut::new();
        let options = RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        };
        RecordBatchEncoder::encode(&mut b, &theirs, &options).unwrap();
        let (records, batches) = all(&b, 0);
        assert_eq!(batches.last().unwrap().next, 99);
        assert_eq!(records.len(), 50);
        assert_eq!(records[4].1, [4; 21]);
        assert_eq!(records[5].2, [0; 0]);
    }

    #[test]
    fn varints() {
        for n in [0, 1, -1, 63, 64, -64, -65, 300, i64::MAX, i64::MIN] {
            let mut b = Vec::new();
            put_varint(&mut b, n);
            assert_eq!(varint(&mut &b[..]), Ok(n));
        }
        assert_eq!(varint(&mut &[0x80; 11][..]), Err(Unreadable));
        assert_eq!(varint(&mut &[0x80][..]), Err(Unreadable));
    }
}
