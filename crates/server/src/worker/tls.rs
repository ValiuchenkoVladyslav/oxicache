//! TLS for a worker's connections: rustls's unbuffered API, fed by hand.
//! Records are decrypted in the buffer they were received into; only one
//! that a buffer ends in the middle of is copied, into a buffer of the
//! connection's own that is freed once it is empty again. (rustls's
//! buffered `ServerConnection` copies all of them through a buffer it
//! keeps, 4 KiB of an idle connection.)

use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::Ordering;

use oxicache_wire::io::FrameWriter;
use rustls::server::UnbufferedServerConnection;
use rustls::unbuffered::{ConnectionState, EncodeError, EncodeTlsData, EncryptError};
use rustls::{Error, ServerConfig};

#[cfg(test)]
use super::probe;
use super::{TLS_BUF, TLS_CHUNK};

/// Length of a record's header: type, version and payload length.
const RECORD_HEADER: usize = 5;
/// What a record adds to its plaintext: header, content type and tag.
const RECORD_OVERHEAD: usize = RECORD_HEADER + 1 + 16;
/// Most plaintext in one record.
const RECORD_MAX: usize = 16 << 10;
/// Input held back at most: a handshake message in as many records as the
/// peer likes, which rustls wants in one piece. Any record is shorter, and
/// so is a ClientHello by far; it is held before the peer is authenticated.
const MAX_PENDING: usize = 20 << 10;

pub(super) struct Tls {
    conn: UnbufferedServerConnection,
    /// Received but not taken by rustls yet: the start of a record, or the
    /// records of an unfinished handshake message.
    pending: Vec<u8>,
    /// Handshake messages and alerts, encoded but not sent yet.
    queued: Vec<u8>,
    /// Ciphertext being sent is `out[sent..end]`. The rest of `out` was
    /// written before and is written over: only new room is ever zeroed.
    out: Vec<u8>,
    sent: usize,
    end: usize,
    /// Send `close_notify` after the queued answers.
    notify: bool,
    /// The peer has sent `close_notify`.
    closed: bool,
    /// The connection failed: nothing more goes in, and of what is to go
    /// out only the alert.
    failed: bool,
}

impl Tls {
    pub(super) fn new(config: Arc<ServerConfig>) -> Result<Box<Self>, Error> {
        Ok(Box::new(Self {
            conn: UnbufferedServerConnection::new(config)?,
            pending: Vec::new(),
            queued: Vec::new(),
            out: Vec::new(),
            sent: 0,
            end: 0,
            notify: false,
            closed: false,
            failed: false,
        }))
    }

    /// Whether the peer's ClientHello is still to be answered: by far the most
    /// expensive thing a connection can ask for, with a key agreement and a
    /// signature. A resumed session of TLS 1.2, which an embedder's
    /// configuration may allow, is done without the former.
    pub(super) fn wants_hello(&self) -> bool {
        self.conn.is_handshaking()
            && self.conn.negotiated_key_exchange_group().is_none()
            && !self.failed
    }

    /// Keep `data` for [`take_held`](Self::take_held). `false` if there is
    /// too much of it.
    pub(super) fn hold(&mut self, data: &[u8]) -> bool {
        let fits = self.pending.len() + data.len() <= MAX_PENDING;
        if fits {
            self.pending.extend_from_slice(data);
        }
        fits
    }

    /// All that is received but not taken by rustls yet, to be given to
    /// [`read`](Self::read) (again).
    pub(super) fn take_held(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.pending)
    }

    /// Take received bytes, handing what they decrypt to, a record at a
    /// time, to `serve`. Returns whether the peer has closed its side, past
    /// which, as after an error, everything is dropped.
    pub(super) fn read(
        &mut self,
        mut data: &mut [u8],
        mut serve: impl FnMut(&[u8]),
    ) -> Result<bool, Error> {
        while !data.is_empty() && !self.failed && !self.closed {
            let taken = if self.pending.is_empty() {
                let taken = self.process(data, &mut serve)?;
                self.pending.extend_from_slice(&data[taken..]);
                data = &mut [];
                0
            } else {
                // Only what completes the record, so that those after it
                // are decrypted in place.
                let n = match self.conn.is_handshaking() {
                    true => data.len(),
                    false => missing(&self.pending).min(data.len()),
                };
                let (part, rest) = data.split_at_mut(n);
                self.pending.extend_from_slice(part);
                data = rest;
                let mut pending = std::mem::take(&mut self.pending);
                let r = self.process(&mut pending, &mut serve);
                self.pending = pending;
                r?
            };
            if self.closed || taken == self.pending.len() {
                self.pending = Vec::new();
            } else {
                self.pending.drain(..taken);
            }
            if self.pending.len() > MAX_PENDING {
                self.failed = true;
                return Err(Error::General("handshake message too long".into()));
            }
        }
        Ok(self.closed)
    }

    /// Have rustls take the records at the start of `buf`. Returns how many
    /// bytes it is done with.
    fn process(&mut self, buf: &mut [u8], serve: &mut impl FnMut(&[u8])) -> Result<usize, Error> {
        let mut at = 0;
        loop {
            let status = self.conn.process_tls_records(&mut buf[at..]);
            let mut done = status.discard;
            let mut more = true;
            match status.state {
                Ok(ConnectionState::ReadTraffic(mut t)) => {
                    while let Some(record) = t.next_record() {
                        let record = record.inspect_err(|_| self.failed = true)?;
                        done += record.discard;
                        serve(record.payload);
                    }
                }
                Ok(ConnectionState::EncodeTlsData(e)) => encode(e, &mut self.queued),
                // They are out as far as rustls cares once in `queued`.
                Ok(ConnectionState::TransmitTlsData(t)) => t.done(),
                Ok(ConnectionState::PeerClosed) => self.closed = true,
                // It wants more input, or has nothing left to say.
                Ok(_) => more = false,
                Err(e) => {
                    self.failed = true;
                    return Err(e);
                }
            }
            at += done;
            if !more {
                return Ok(at);
            }
        }
    }

    /// Whether an [`encrypt`](Self::encrypt) would start without a buffer.
    pub(super) fn wants_buffer(&self) -> bool {
        self.out.capacity() == 0
    }

    /// Encrypt into `buf` from now on.
    pub(super) fn lend(&mut self, buf: Vec<u8>) {
        self.out = buf;
    }

    /// Take the ciphertext buffer back. Not while a send reads it.
    pub(super) fn reclaim(&mut self) -> Vec<u8> {
        (self.sent, self.end) = (0, 0);
        std::mem::take(&mut self.out)
    }

    /// Ciphertext still to be sent.
    pub(super) fn rest(&self) -> &[u8] {
        &self.out[self.sent..self.end]
    }

    /// The first `n` bytes of [`rest`](Self::rest) are sent.
    pub(super) fn advance(&mut self, n: usize) {
        self.sent += n;
    }

    /// Have the next [`encrypt`](Self::encrypt) end with `close_notify`.
    /// Nothing is sent if the handshake is not done.
    pub(super) fn close_notify(&mut self) {
        self.notify = true;
    }

    /// Encrypt up to [`TLS_CHUNK`] of the queued `answers`, after whatever
    /// else rustls has to send (handshake, alert); [`rest`](Self::rest) is
    /// what to send then. Only once the last of it is sent.
    pub(super) fn encrypt(&mut self, answers: &mut FrameWriter) {
        self.fill(answers);
        #[cfg(test)]
        probe(|p| {
            p.tls_out_peak
                .fetch_max(self.out.capacity(), Ordering::Relaxed);
        });
    }

    fn fill(&mut self, answers: &mut FrameWriter) {
        debug_assert!(self.rest().is_empty());
        (self.sent, self.end) = (0, 0);
        if self.failed {
            // The answers are dropped, and only the alert goes out before
            // the close. rustls must not see the failed input again: an
            // error is an alert each time.
            answers.advance(answers.len());
            while self.conn.wants_write() {
                match self.conn.process_tls_records(&mut []).state {
                    Ok(ConnectionState::EncodeTlsData(e)) => encode(e, &mut self.queued),
                    _ => break,
                }
            }
        }
        if !self.queued.is_empty() {
            let queued = std::mem::take(&mut self.queued);
            put(&mut self.out, &mut self.end, &queued);
        }
        if self.failed || (answers.is_empty() && !self.notify) || self.conn.is_handshaking() {
            return;
        }
        loop {
            // The records in `pending` are not complete, so rustls stops
            // before them, once it has nothing of its own to send.
            let status = self.conn.process_tls_records(&mut self.pending);
            debug_assert_eq!(status.discard, 0);
            match status.state {
                Ok(ConnectionState::WriteTraffic(mut w)) => {
                    let mut taken = 0;
                    for s in answers.slices() {
                        let s = &s[..s.len().min(TLS_CHUNK - taken)];
                        let need = s.len() + s.len().div_ceil(RECORD_MAX) * RECORD_OVERHEAD;
                        if !seal(&mut self.out, &mut self.end, need, |to| w.encrypt(s, to)) {
                            self.failed = true;
                            break;
                        }
                        taken += s.len();
                        if taken == TLS_CHUNK {
                            break;
                        }
                    }
                    if self.failed {
                        taken = answers.len();
                    }
                    answers.advance(taken);
                    if self.notify && answers.is_empty() {
                        self.notify = false;
                        seal(&mut self.out, &mut self.end, 2 + RECORD_OVERHEAD, |to| {
                            w.queue_close_notify(to)
                        });
                    }
                    return;
                }
                Ok(ConnectionState::EncodeTlsData(e)) => {
                    let mut message = Vec::new();
                    encode(e, &mut message);
                    put(&mut self.out, &mut self.end, &message);
                }
                Ok(ConnectionState::TransmitTlsData(t)) => t.done(),
                _ => return,
            }
        }
    }
}

/// The `n` bytes of `out` from `end`, making room for them: at once for as
/// many as a full part takes if it comes to that, not more.
fn room(out: &mut Vec<u8>, end: usize, n: usize) -> &mut [u8] {
    if out.len() < end + n {
        if out.capacity() < end + n {
            let cap = (end + n).max((2 * out.capacity()).min(TLS_BUF));
            out.reserve_exact(cap - out.len());
        }
        out.resize(end + n, 0);
    }
    &mut out[end..end + n]
}

fn put(out: &mut Vec<u8>, end: &mut usize, bytes: &[u8]) {
    room(out, *end, bytes.len()).copy_from_slice(bytes);
    *end += bytes.len();
}

/// Append to `out` the records `write` makes, `need` bytes of them, or more
/// if rustls has a key update to send first. `false` if it refuses to.
fn seal(
    out: &mut Vec<u8>,
    end: &mut usize,
    mut need: usize,
    mut write: impl FnMut(&mut [u8]) -> Result<usize, EncryptError>,
) -> bool {
    loop {
        match write(room(out, *end, need)) {
            Ok(n) => {
                *end += n;
                return true;
            }
            Err(EncryptError::InsufficientSize(e)) if e.required_size > need => {
                need = e.required_size;
            }
            Err(_) => return false,
        }
    }
}

/// Append a handshake message or an alert to `to`.
fn encode<Data>(mut message: EncodeTlsData<'_, Data>, to: &mut Vec<u8>) {
    let start = to.len();
    if let Err(EncodeError::InsufficientSize(e)) = message.encode(&mut []) {
        to.resize(start + e.required_size, 0);
        let n = message.encode(&mut to[start..]);
        debug_assert_eq!(n.ok(), Some(e.required_size));
    }
}

/// Bytes until the last record of `buf` is complete, or its header; some
/// even if it ends with a complete one.
fn missing(buf: &[u8]) -> usize {
    let mut end = 0;
    loop {
        match buf.get(end..end + RECORD_HEADER) {
            None => return end + RECORD_HEADER - buf.len(),
            Some(h) => end += RECORD_HEADER + usize::from(u16::from_be_bytes([h[3], h[4]])),
        }
        if end > buf.len() {
            return end - buf.len();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};

    use bytes::Bytes;
    use rustls::ClientConnection;

    use super::*;

    /// A client and a server connected by hand: what each sends is given to
    /// the other in pieces of `step` bytes.
    struct Pair {
        client: ClientConnection,
        server: Box<Tls>,
        answers: FrameWriter,
        step: usize,
        /// What the server has decrypted.
        served: Vec<u8>,
    }

    impl Pair {
        fn new(step: usize) -> Self {
            let (connector, name) = crate::tls::testing::client();
            let config = connector.config().clone();
            let mut p = Self {
                client: ClientConnection::new(config, name).unwrap(),
                server: Tls::new(crate::tls::testing::server()).unwrap(),
                answers: FrameWriter::new(),
                step,
                served: Vec::new(),
            };
            while p.client.is_handshaking() || p.server.conn.is_handshaking() {
                p.feed_server().unwrap();
                p.feed_client().unwrap();
            }
            p
        }

        fn sent_by_client(&mut self) -> Vec<u8> {
            let mut raw = Vec::new();
            while self.client.wants_write() {
                self.client.write_tls(&mut raw).unwrap();
            }
            raw
        }

        fn feed_server(&mut self) -> Result<bool, Error> {
            let mut raw = self.sent_by_client();
            let mut closed = false;
            for part in raw.chunks_mut(self.step) {
                closed = self
                    .server
                    .read(part, |plain| self.served.extend_from_slice(plain))?;
            }
            Ok(closed)
        }

        fn feed_client(&mut self) -> Result<Vec<u8>, Error> {
            let mut plain = Vec::new();
            loop {
                self.server.encrypt(&mut self.answers);
                if self.server.rest().is_empty() {
                    drop(self.server.reclaim());
                    return Ok(plain);
                }
                while !self.server.rest().is_empty() {
                    let mut part = self.server.rest();
                    part = &part[..part.len().min(self.step)];
                    let n = self.client.read_tls(&mut part).unwrap();
                    self.server.advance(n);
                    self.client.process_new_packets()?;
                    let _ = self.client.reader().read_to_end(&mut plain);
                }
            }
        }

        /// `n` bytes each way.
        fn exchange(&mut self, n: usize) {
            let data: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
            // rustls buffers 64 KiB of plaintext at most.
            for part in data.chunks(60_000) {
                self.client.writer().write_all(part).unwrap();
                self.feed_server().unwrap();
            }
            assert!(std::mem::take(&mut self.served) == data);
            assert_eq!(self.server.pending.capacity(), 0, "an idle one holds none");
            self.answers.put_bytes(Bytes::from(data.clone()));
            assert!(self.feed_client().unwrap() == data);
        }
    }

    #[test]
    fn records_arrive_in_any_pieces() {
        for step in [1, 7, 4096, 32 << 10] {
            let mut p = Pair::new(step);
            for n in [1, 100, RECORD_MAX, 40_000, 200_000] {
                p.exchange(n);
            }
            // New keys, asked of the server too, which says so before its
            // next answers.
            p.client.refresh_traffic_keys().unwrap();
            p.exchange(100);
            p.exchange(100);
        }
    }

    #[test]
    fn either_side_closes() {
        let mut p = Pair::new(1000);
        p.client.writer().write_all(b"last").unwrap();
        p.client.send_close_notify();
        let mut raw = p.sent_by_client();
        raw.extend_from_slice(&[0x17; 5000]);
        let mut served = Vec::new();
        let mut read = |raw: &mut [u8]| p.server.read(raw, |b| served.extend_from_slice(b));
        assert!(read(&mut raw).unwrap());
        assert!(read(&mut [0x55; 100]).unwrap(), "and stays closed");
        assert_eq!(served, b"last");
        assert_eq!(p.server.pending.capacity(), 0);
        // The answer still goes out, then our own `close_notify`.
        p.answers.put_bytes(Bytes::from_static(b"answer"));
        p.server.close_notify();
        p.server.encrypt(&mut p.answers);
        p.client.read_tls(&mut p.server.rest()).unwrap();
        assert!(p.client.process_new_packets().unwrap().peer_has_closed());
        let mut plain = Vec::new();
        p.client.reader().read_to_end(&mut plain).unwrap();
        assert_eq!(plain, b"answer");
    }

    /// Past an error only the alert goes out, once.
    #[test]
    fn a_bad_record_is_answered_with_an_alert_alone() {
        let mut p = Pair::new(1000);
        p.answers.put_bytes(Bytes::from_static(b"dropped"));
        let mut bad = vec![0x55; 0x105];
        bad[..5].copy_from_slice(&[0x17, 0x03, 0x03, 0x01, 0x00]);
        assert!(p.server.read(&mut bad, |_| unreachable!()).is_err());
        assert!(p.server.read(&mut [0x55; 9], |_| unreachable!()).is_ok());
        let e = p.feed_client().unwrap_err();
        assert_eq!(
            e,
            Error::AlertReceived(rustls::AlertDescription::BadRecordMac)
        );
        p.server.reclaim();
        p.server.encrypt(&mut p.answers);
        assert!(p.server.rest().is_empty() && p.answers.is_empty());
    }

    /// A handshake message in pieces is held until it is whole, but not
    /// without end.
    #[test]
    fn an_endless_handshake_message_is_refused() {
        let mut t = Tls::new(crate::tls::testing::server()).unwrap();
        // A ClientHello of 65535 bytes, one byte a record.
        let hello = [1u8, 0, 0xff, 0xff].into_iter().chain(std::iter::repeat(0));
        for (i, b) in hello.enumerate() {
            let mut record = [0x16, 3, 1, 0, 1, b];
            if t.read(&mut record, |_| unreachable!()).is_err() {
                assert!((MAX_PENDING / 6..=MAX_PENDING / 6 + 1).contains(&i), "{i}");
                assert!(t.pending.len() <= MAX_PENDING + 6);
                return;
            }
        }
    }
}
