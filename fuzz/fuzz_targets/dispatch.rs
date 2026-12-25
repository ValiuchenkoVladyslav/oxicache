//! A request stream served by the TCP front end's `dispatch` against a
//! cache small enough to evict: every request gets exactly one well-formed
//! response, a GET or GETDEL answers with the value last written or not
//! at all, an ADD refuses only a key that may be cached, and EXPIRE, PERSIST
//! and TTL find only such a key and change no value.
#![no_main]

use std::collections::HashMap;
use std::num::NonZeroUsize;

use libfuzzer_sys::fuzz_target;
use oxicache_core::{Cache, epoch};
use oxicache_server::Metrics;
use oxicache_server::tcp::dispatch;
use oxicache_wire::io::{FrameWriter, split_frame};
use oxicache_wire::{
    HEADER_LEN, Op, Status, any_set_body, expire_body, frames, incr_body, incr_value,
    lease_get_body, lease_set_body, lease_token, retry_ms, set_xf_body, take_body, take_reply,
    ttl_ms,
};

/// What a key may read as: a known value, known absent, or either of
/// several (a refused write or a batch may have changed it).
#[derive(Clone)]
enum Known {
    Value(Vec<u8>),
    Absent,
    Unknown,
}

fuzz_target!(|data: &[u8]| {
    let cache = Cache::new(
        NonZeroUsize::new(64 << 10).unwrap(),
        NonZeroUsize::new(2).unwrap(),
    );
    let metrics = Metrics::new();
    let mut model: HashMap<Vec<u8>, Known> = HashMap::new();
    let mut rest = data;
    while let Ok(Some((op, body))) = split_frame(rest, 1 << 20) {
        rest = &rest[HEADER_LEN + body.len()..];
        let mut out = FrameWriter::new();
        dispatch(op, body, &cache, &metrics, &mut out, &epoch::pin());
        let raw = out.take();
        let Ok(Some((status, reply))) = split_frame(&raw, usize::MAX) else {
            panic!("no whole response frame");
        };
        assert_eq!(
            HEADER_LEN + reply.len(),
            raw.len(),
            "one response per request"
        );
        let status = Status::from_u8(status).expect("a known status");

        match Op::from_u8(op) {
            Some(Op::Get | Op::GetDel) => {
                let known = model.get(body).cloned().unwrap_or(Known::Absent);
                match (status, known) {
                    (Status::NotFound, _) => {}
                    (Status::Ok, Known::Value(v)) => assert_eq!(reply, v.as_slice()),
                    (Status::Ok, Known::Unknown) => {}
                    (s, _) => panic!("{op} answered {s:?} for a key never written"),
                }
                if op == Op::GetDel as u8 {
                    model.insert(body.to_vec(), Known::Absent);
                }
            }
            Some(Op::Set | Op::SetEx | Op::SetXf) => {
                if let Ok((k, v, ttl, _)) = any_set_body(op, body) {
                    let known = match (status, ttl) {
                        // A TTL may run out while the input is served.
                        (Status::Ok, 0) => Known::Value(v.to_vec()),
                        (Status::TooLarge, _) => Known::Absent,
                        _ => Known::Unknown,
                    };
                    model.insert(k.to_vec(), known);
                } else {
                    assert_eq!(status, Status::BadRequest);
                }
            }
            Some(Op::Del) => {
                model.insert(body.to_vec(), Known::Absent);
            }
            Some(Op::LeaseGet) => match lease_get_body(body) {
                Ok((_, k)) => {
                    let known = model.get(k).cloned().unwrap_or(Known::Absent);
                    match (status, known) {
                        (Status::NotFound, _) => {}
                        (Status::Lease, _) => assert_ne!(lease_token(reply).unwrap(), 0),
                        (Status::Retry, _) => assert!(retry_ms(reply).unwrap() >= 1),
                        (Status::Ok, Known::Value(v)) => assert_eq!(reply, v.as_slice()),
                        (Status::Ok, Known::Unknown) => {}
                        (s, _) => panic!("LEASEGET answered {s:?} for a key never written"),
                    }
                }
                Err(_) => assert_eq!(status, Status::BadRequest),
            },
            Some(Op::LeaseSet) => match lease_set_body(body) {
                Ok(l) => {
                    let known = match (status, l.ttl_ms) {
                        (Status::Ok, 0) => Known::Value(l.value.to_vec()),
                        // Refused for a stale token: unchanged.
                        (Status::NotFound, _) => continue,
                        (Status::TooLarge, _) => Known::Absent,
                        _ => Known::Unknown,
                    };
                    model.insert(l.key.to_vec(), known);
                }
                Err(_) => assert_eq!(status, Status::BadRequest),
            },
            Some(Op::Add) => match set_xf_body(body) {
                Ok((ttl, _, k, v)) => {
                    let known = model.get(k).cloned().unwrap_or(Known::Absent);
                    let known = match (status, ttl, known) {
                        (Status::Ok, 0, _) => Known::Value(v.to_vec()),
                        // Only a cached key is refused, and left as it was.
                        (Status::Exists, _, Known::Absent) => {
                            panic!("ADD answered Exists for a key known absent")
                        }
                        (Status::Exists | Status::TooLarge, _, known) => known,
                        (Status::Ok, ..) => Known::Unknown,
                        (s, ..) => panic!("ADD answered {s:?}"),
                    };
                    model.insert(k.to_vec(), known);
                }
                Err(_) => assert_eq!(status, Status::BadRequest),
            },
            Some(Op::Expire | Op::Persist | Op::Ttl) => {
                let key = if op == Op::Expire as u8 {
                    match expire_body(body) {
                        Ok((_, k)) => k,
                        Err(_) => {
                            assert_eq!(status, Status::BadRequest);
                            continue;
                        }
                    }
                } else {
                    body
                };
                let known = model.get(key).cloned().unwrap_or(Known::Absent);
                match (status, known) {
                    (Status::NotFound, _) => assert!(reply.is_empty()),
                    (Status::Ok, Known::Absent) => {
                        panic!("{op} answered Ok for a key known absent")
                    }
                    (Status::Ok, _) if op == Op::Ttl as u8 => {
                        ttl_ms(reply).expect("a TTL answer is a u64");
                    }
                    (Status::Ok, _) => assert!(reply.is_empty()),
                    (s, _) => panic!("{op} answered {s:?}"),
                }
            }
            Some(Op::Take) => match take_body(body) {
                Ok((buckets, n)) => match status {
                    Status::Ok => {
                        let r = take_reply(reply, n).expect("an answer for every bucket");
                        for (b, left) in buckets[..n].iter().zip(r.remaining) {
                            assert!(left <= b.capacity);
                            if r.retry_us == 0 {
                                model.insert(b.key.to_vec(), Known::Unknown);
                            }
                        }
                    }
                    Status::BadRequest | Status::TooLarge => {}
                    s => panic!("TAKE answered {s:?}"),
                },
                Err(_) => assert_eq!(status, Status::BadRequest),
            },
            Some(Op::Incr | Op::Decr) => match incr_body(body) {
                Ok((delta, _, k)) => {
                    let known = model.get(k).cloned().unwrap_or(Known::Absent);
                    match (status, known) {
                        (Status::Ok, known) => {
                            let n = incr_value(reply).expect("an INCR answer is an i64");
                            if matches!(known, Known::Absent) {
                                let want = if op == Op::Incr as u8 { delta } else { -delta };
                                assert_eq!(n, want);
                            }
                            model.insert(k.to_vec(), Known::Unknown);
                        }
                        // Refused: unchanged.
                        // (nothing less the least i64 is past the greatest).
                        (Status::BadRequest, Known::Absent) if delta != i64::MIN => {
                            panic!("INCR refused a key known absent")
                        }
                        (Status::BadRequest, _) => {}
                        (Status::TooLarge, _) => {
                            model.insert(k.to_vec(), Known::Absent);
                        }
                        (s, _) => panic!("INCR answered {s:?}"),
                    }
                }
                Err(_) => assert_eq!(status, Status::BadRequest),
            },
            Some(Op::Batch) => match frames(body) {
                Ok(items) => {
                    assert_eq!(status, Status::Ok);
                    let replies = frames(reply).expect("a batch answer is a batch");
                    assert_eq!(replies.len(), items.len(), "one answer per item");
                    for (iop, ibody) in items {
                        let key = match Op::from_u8(iop) {
                            Some(Op::Set | Op::SetEx | Op::SetXf) => {
                                any_set_body(iop, ibody).ok().map(|(k, ..)| k)
                            }
                            Some(Op::Del | Op::GetDel) => Some(ibody),
                            Some(Op::Incr | Op::Decr) => incr_body(ibody).ok().map(|(.., k)| k),
                            Some(Op::LeaseSet) => lease_set_body(ibody).ok().map(|l| l.key),
                            Some(Op::Add) => set_xf_body(ibody).ok().map(|(_, _, k, _)| k),
                            _ => None,
                        };
                        if let Some(k) = key {
                            model.insert(k.to_vec(), Known::Unknown);
                        }
                    }
                }
                Err(_) => assert_eq!(status, Status::BadRequest),
            },
            Some(Op::Auth | Op::Ping) => assert_eq!(status, Status::Ok),
            None => assert_eq!(status, Status::UnknownOp),
        }
    }
});
