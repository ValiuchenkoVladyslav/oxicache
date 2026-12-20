//! Every decoder in `oxicache-wire` on arbitrary input: none may panic, and
//! what they accept must be consistent with how it was framed.
#![no_main]

use std::pin::pin;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use oxicache_wire::io::{FrameReader, split_frame};
use oxicache_wire::{HEADER_LEN, Op, any_set_body, decode_header, decode_replies, frames};

/// Read all of `input` into `reader`; a byte slice never makes it wait.
fn feed(reader: &mut FrameReader, mut input: &[u8]) {
    while !input.is_empty() {
        let mut cx = Context::from_waker(Waker::noop());
        match pin!(reader.fill(&mut input)).poll(&mut cx) {
            Poll::Ready(Ok(true)) => {}
            other => panic!("reading from a slice: {other:?}"),
        }
    }
}

fuzz_target!(|data: &[u8]| {
    for op in [Op::Set as u8, Op::SetEx as u8, Op::SetXf as u8] {
        if let Ok((k, v, ..)) = any_set_body(op, data) {
            assert!(k.len() + v.len() <= data.len());
        }
    }

    if let Ok(items) = frames(data) {
        let n = items.len();
        let total: usize = items.map(|(_, body)| HEADER_LEN + body.len()).sum();
        // A validated body is a count and its frames, nothing left over.
        assert_eq!(4 + total, data.len());
        let replies = decode_replies(Bytes::copy_from_slice(data)).expect("validated above");
        assert_eq!(replies.len(), n);
    }

    // The same input as a stream arriving in two reads, cut where its first
    // byte says: the incremental reader must agree with the one-shot split.
    let max = 1 << 16;
    let cut = data.first().map_or(0, |&b| b as usize).min(data.len());
    let mut reader = FrameReader::new(max);
    let mut rest = data;
    for chunk in [&data[..cut], &data[cut..]] {
        feed(&mut reader, chunk);
        loop {
            let one = split_frame(rest, max);
            match reader.next_buffered() {
                Ok(Some((tag, body))) => {
                    let Ok(Some((t, b))) = one else {
                        panic!("the reader found a frame split_frame did not");
                    };
                    assert_eq!((tag, body), (t, b));
                    rest = &rest[HEADER_LEN + b.len()..];
                }
                Ok(None) => break,
                Err(e) => {
                    assert!(one.is_err());
                    let (_, len) = decode_header(rest[..HEADER_LEN].try_into().unwrap());
                    assert_eq!(e.0, len);
                    return;
                }
            }
        }
    }
    // Whatever is left is less than one whole frame.
    assert!(matches!(split_frame(rest, max), Ok(None)));
});
