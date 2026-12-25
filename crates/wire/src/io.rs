//! Zero-copy frame I/O, shared by server and client.
//!
//! [`FrameReader`] accumulates socket reads in one buffer and hands out
//! frame bodies as slices of it. [`FrameWriter`] coalesces small frames into
//! one buffer, queues large bodies by reference, and flushes everything with
//! vectored writes, so a pipelined burst costs one syscall each way.
//!
//! The reads and writes themselves ([`FrameReader::fill`],
//! [`FrameWriter::flush`]) go through tokio's async I/O traits and need the
//! `tokio` feature (the client). Without it what is left does no I/O:
//! [`split_frame`] and [`FrameWriter::slices`] / [`FrameWriter::advance`]
//! serve a caller that owns its sockets (the server's io_uring loop).

#[cfg(feature = "tokio")]
use std::io::{self, IoSlice};

use bytes::{Buf, BufMut, Bytes, BytesMut};
#[cfg(feature = "tokio")]
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::{HEADER_LEN, decode_header, encode_header};

/// Read/write buffer size and the granularity of buffer growth.
pub const BUF: usize = 64 << 10;
/// Bodies at or above this size are written by reference instead of copied.
pub const INLINE_BODY: usize = 1024;
/// Most slices handed to one vectored write.
pub const MAX_IOV: usize = 64;

/// The frame at the start of `buf` as `(tag, body)` once all of it is
/// there; `Ok(None)` while more input is needed, and an error as soon as
/// the header announces a body over `max_frame`.
#[inline]
pub fn split_frame(buf: &[u8], max_frame: usize) -> Result<Option<(u8, &[u8])>, FrameTooLarge> {
    let Some((h, rest)) = buf.split_first_chunk::<HEADER_LEN>() else {
        return Ok(None);
    };
    let (tag, len) = decode_header(h);
    if len > max_frame {
        return Err(FrameTooLarge(len));
    }
    Ok(rest.get(..len).map(|body| (tag, body)))
}

pub struct FrameReader {
    buf: BytesMut,
    max_frame: usize,
    /// Bytes of the frame lent out by the last `next_buffered`, released on
    /// the next call.
    lent: usize,
}

impl FrameReader {
    /// `max_frame` bounds the body length accepted from the peer.
    pub fn new(max_frame: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(BUF),
            max_frame,
            lent: 0,
        }
    }

    /// Next complete frame already in the buffer, as `(tag, body)`. The body
    /// borrows the read buffer and is released by the next call on the reader.
    /// `Ok(None)` means more input is needed.
    pub fn next_buffered(&mut self) -> Result<Option<(u8, &[u8])>, FrameTooLarge> {
        self.release();
        let frame = split_frame(&self.buf, self.max_frame)?;
        if let Some((_, body)) = frame {
            self.lent = HEADER_LEN + body.len();
        }
        Ok(frame)
    }

    #[inline]
    fn release(&mut self) {
        self.buf.advance(self.lent);
        self.lent = 0;
    }

    /// Like [`next_buffered`](Self::next_buffered) but the body is copied into
    /// its own allocation, for bodies handed to other tasks.
    pub fn next_buffered_owned(&mut self) -> Result<Option<(u8, Bytes)>, FrameTooLarge> {
        Ok(self
            .next_buffered()?
            .map(|(tag, body)| (tag, Bytes::copy_from_slice(body))))
    }

    /// Read more input. Returns `false` at EOF.
    #[cfg(feature = "tokio")]
    pub async fn fill<R: AsyncRead + Unpin>(&mut self, r: &mut R) -> io::Result<bool> {
        self.release();
        // A buffer grown for one large frame would otherwise stay pinned to
        // an idle connection for its lifetime.
        if self.buf.is_empty() && self.buf.capacity() > 4 * BUF {
            self.buf = BytesMut::with_capacity(BUF);
        }
        // Grow towards a pending large frame geometrically rather than
        // reserving its claimed length up front: a peer that announces a
        // maximal frame and sends nothing must not pin that much memory.
        // Once half the frame has arrived, reserve the rest in one step: it
        // reads into place without more tail-copying growth, and the
        // reservation stays bounded by what the peer has already sent.
        let need = self
            .buf
            .first_chunk()
            .map_or(0, |h| HEADER_LEN + decode_header(h).1);
        let pending = need.saturating_sub(self.buf.len());
        let half_arrived = pending > 0 && self.buf.len() >= pending;
        let want = if half_arrived {
            pending
        } else {
            pending.min(self.buf.capacity().max(BUF)).max(BUF / 4)
        };
        if self.buf.capacity() - self.buf.len() < want {
            self.buf
                .reserve(if half_arrived { want } else { want.max(BUF) });
        }
        Ok(r.read_buf(&mut self.buf).await? != 0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("frame body of {0} bytes exceeds the limit")]
pub struct FrameTooLarge(pub usize);

pub struct FrameWriter {
    chunk: BytesMut,
    pieces: Vec<Piece>,
    inline_limit: usize,
    /// Bytes queued in `pieces` and `chunk` together.
    len: usize,
    /// What `chunk` is reclaimed to after a flush.
    cap: usize,
}

/// A spilled coalescing buffer stays mutable so a [`Mark`] inside it can
/// still be patched; a referenced body is shared and never touched.
enum Piece {
    Own(BytesMut),
    Shared(Bytes),
    Held(Held),
}

impl std::ops::Deref for Piece {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        match self {
            Self::Own(b) => b,
            Self::Shared(b) => b,
            Self::Held(h) => h,
        }
    }
}

/// A body in memory its owner keeps alive through a handle of its own (a
/// cache entry's reference), queued as the handle itself: no allocation
/// to wrap it, as `Bytes::from_owner` makes for every one. Released once
/// written or dropped.
struct Held {
    ptr: *const u8,
    len: usize,
    owner: *const (),
    release: unsafe fn(*const ()),
}

// SAFETY: `put_held`'s contract: the handle may be released from any thread.
unsafe impl Send for Held {}
// SAFETY: shared access only reads the bytes, which nothing changes.
unsafe impl Sync for Held {}

impl std::ops::Deref for Held {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        // SAFETY: valid until `release`, per `put_held`'s contract.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl AsRef<[u8]> for Held {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl Drop for Held {
    #[inline]
    fn drop(&mut self) {
        // SAFETY: the handle is released exactly once, here.
        unsafe { (self.release)(self.owner) }
    }
}

/// Where a frame whose length was not known up front begins; see
/// [`FrameWriter::begin`].
#[derive(Clone, Copy)]
pub struct Mark {
    piece: usize,
    offset: usize,
    len: usize,
}

impl Default for FrameWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameWriter {
    pub fn new() -> Self {
        Self::with_inline_limit(INLINE_BODY)
    }

    /// Bodies shorter than `limit` are copied into the coalescing buffer;
    /// longer ones are written by reference. Copying is cheaper for data that
    /// is already hot (a freshly encoded request); referencing is cheaper for
    /// data that is not (a cache entry).
    pub fn with_inline_limit(limit: usize) -> Self {
        Self::with_capacity(BUF, limit)
    }

    /// Like [`with_inline_limit`](Self::with_inline_limit), with a
    /// coalescing buffer that starts at `capacity` and grows towards
    /// [`BUF`] as needed: for a writer that queues one response and is then
    /// dropped, where a full-size buffer would be allocated for nothing.
    pub fn with_capacity(capacity: usize, limit: usize) -> Self {
        Self {
            chunk: BytesMut::with_capacity(capacity.min(BUF)),
            ..Self::unallocated(capacity, limit)
        }
    }

    /// Like [`with_capacity`](Self::with_capacity), but the coalescing
    /// buffer is only allocated by the first write, and given back by
    /// [`release`](Self::release): for a writer kept by every connection
    /// that is idle most of the time.
    pub fn unallocated(capacity: usize, limit: usize) -> Self {
        Self {
            chunk: BytesMut::new(),
            pieces: Vec::new(),
            inline_limit: limit,
            len: 0,
            cap: capacity.min(BUF),
        }
    }

    /// Give up the coalescing buffer if nothing is queued, handing it to
    /// the caller to pool (or drop, freeing it); the next write allocates a
    /// new one unless one is [`adopt`](Self::adopt)ed first. `None` if
    /// something is queued or no buffer was allocated.
    pub fn release(&mut self) -> Option<BytesMut> {
        if self.len != 0 || self.chunk.capacity() == 0 {
            return None;
        }
        self.pieces = Vec::new();
        // Nothing queued, so the chunk is empty.
        Some(std::mem::take(&mut self.chunk))
    }

    /// Whether the coalescing buffer is unallocated and nothing is queued:
    /// [`adopt`](Self::adopt) would be taken up.
    #[inline]
    pub fn wants_chunk(&self) -> bool {
        self.len == 0 && self.chunk.capacity() == 0
    }

    /// Take `chunk`, one [`release`](Self::release) handed back (from this
    /// writer or another), as the coalescing buffer, so that a caller who
    /// pools them spares the next write an allocation. Dropped unless
    /// [`wants_chunk`](Self::wants_chunk).
    #[inline]
    pub fn adopt(&mut self, mut chunk: BytesMut) {
        if self.wants_chunk() {
            chunk.clear();
            self.chunk = chunk;
        }
    }

    /// Start a frame whose body will total `len` bytes.
    #[inline]
    pub fn header(&mut self, tag: u8, len: usize) {
        self.put_slice(&encode_header(tag, len));
    }

    /// Start a frame whose body length is only known once it is written:
    /// the header goes out with a placeholder that [`end`](Self::end)
    /// patches, so the body can be written as it is produced.
    #[inline]
    pub fn begin(&mut self, tag: u8) -> Mark {
        // The header must not straddle a spill; make room first.
        if self.chunk.len() + HEADER_LEN > BUF {
            self.spill();
        }
        let mark = self.point();
        self.header(tag, 0);
        mark
    }

    /// Bytes written since `mark`'s header.
    #[inline]
    pub fn since(&self, mark: Mark) -> usize {
        self.len - mark.len - HEADER_LEN
    }

    /// Close the frame begun at `mark` with what has been written since.
    pub fn end(&mut self, mark: Mark) {
        let len = (self.since(mark) as u32).to_le_bytes();
        let at = mark.offset + 1;
        if mark.piece == self.pieces.len() {
            self.chunk[at..at + 4].copy_from_slice(&len);
        } else {
            let Piece::Own(b) = &mut self.pieces[mark.piece] else {
                unreachable!("a mark is always in an owned piece")
            };
            b[at..at + 4].copy_from_slice(&len);
        }
    }

    /// The writer's position, for [`rewind`](Self::rewind): no header, no
    /// frame, only where the next byte goes.
    #[inline]
    pub fn point(&self) -> Mark {
        Mark {
            piece: self.pieces.len(),
            offset: self.chunk.len(),
            len: self.len,
        }
    }

    /// Drop everything written since `point` (from [`point`](Self::point),
    /// and nothing rewound past it since): its held bodies are released.
    pub fn rewind(&mut self, point: Mark) {
        if point.piece < self.pieces.len() {
            self.pieces.truncate(point.piece + 1);
            match self.pieces.pop() {
                Some(Piece::Own(mut b)) => {
                    b.truncate(point.offset);
                    self.chunk = b;
                }
                // The chunk was empty at `point`, and what came next went
                // straight to the list.
                _ => {
                    debug_assert_eq!(point.offset, 0);
                    self.chunk.clear();
                }
            }
        } else {
            self.chunk.truncate(point.offset);
        }
        self.len = point.len;
    }

    #[inline]
    fn spill(&mut self) {
        self.pieces.push(Piece::Own(self.chunk.split()));
        self.chunk.reserve(BUF);
    }

    /// Append body bytes by copy into the coalescing buffer. The buffer is
    /// bounded at [`BUF`]: a full one is spilled to the piece list rather than
    /// grown, so the allocation stays small and warm.
    #[inline]
    pub fn put_slice(&mut self, b: &[u8]) {
        self.put_slices([b]);
    }

    /// Append a whole frame, its body by copy.
    #[inline]
    pub fn frame_slice(&mut self, tag: u8, body: &[u8]) {
        self.put_slices([&encode_header(tag, body.len()), body]);
    }

    /// Append the bytes of `parts`, one after another, by copy: as
    /// [`put_slice`](Self::put_slice) of them joined, with one look at the
    /// room there is.
    #[inline]
    pub fn put_slices<const N: usize>(&mut self, parts: [&[u8]; N]) {
        // Saturating: no sum may pass for less than the parts come to, which
        // the copy below goes by. No room can be made for that much.
        let n = parts.iter().fold(0usize, |n, p| n.saturating_add(p.len()));
        if n > self.chunk.capacity() - self.chunk.len() {
            self.make_room(n);
        }
        let mut to = self.chunk.spare_capacity_mut().as_mut_ptr().cast::<u8>();
        for p in parts {
            // SAFETY: the parts come to `n` bytes, which there is room for:
            // looked at above, or made. Nobody else has that memory.
            unsafe {
                std::ptr::copy_nonoverlapping(p.as_ptr(), to, p.len());
                to = to.add(p.len());
            }
        }
        // SAFETY: `n` more bytes were just written.
        unsafe { self.chunk.set_len(self.chunk.len() + n) };
        self.len += n;
    }

    /// `n` more bytes do not fit the chunk: spill it if they would take it
    /// past [`BUF`], else grow it (from nothing, to the writer's capacity).
    /// They fit after it.
    #[cold]
    fn make_room(&mut self, n: usize) {
        if self.chunk.len() + n > BUF && !self.chunk.is_empty() {
            self.spill();
            // More than `BUF` at once, which `spill` leaves room for.
            self.chunk.reserve(n);
        } else {
            self.chunk.reserve(n.max(self.cap));
        }
    }

    /// Append body bytes by reference; large ones are written straight from `b`.
    pub fn put_bytes(&mut self, b: Bytes) {
        if b.len() < self.inline_limit {
            self.put_slice(&b);
        } else {
            self.push_body(Piece::Shared(b));
        }
    }

    /// Append body bytes by reference to memory `owner` keeps alive, and
    /// take over that handle: `release(owner)` is called once the bytes
    /// are written, or the writer drops them. Unlike
    /// [`put_bytes`](Self::put_bytes) this allocates nothing; a body shorter
    /// than the inline limit is copied and released at once.
    ///
    /// `data` is a raw pointer, not a reference, because `release` may free
    /// it before this call returns (a short body is released at once).
    ///
    /// # Safety
    ///
    /// `data` must be valid for reads and unchanged until `release(owner)`
    /// is called, which may happen on any thread, and that call must
    /// release one handle the caller owns.
    pub unsafe fn put_held(
        &mut self,
        data: *const [u8],
        owner: *const (),
        release: unsafe fn(*const ()),
    ) {
        let held = Held {
            ptr: data.cast(),
            len: data.len(),
            owner,
            release,
        };
        if held.len < self.inline_limit {
            self.put_slice(&held);
        } else {
            self.push_body(Piece::Held(held));
        }
    }

    /// Queue a body that is written from where it is, after what the chunk
    /// holds.
    fn push_body(&mut self, body: Piece) {
        if !self.chunk.is_empty() {
            self.pieces.push(Piece::Own(self.chunk.split()));
        }
        self.len += body.len();
        self.pieces.push(body);
    }

    /// Append a whole frame with an owned body.
    pub fn frame(&mut self, tag: u8, body: Bytes) {
        self.header(tag, body.len());
        self.put_bytes(body);
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Bytes queued.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Write everything queued so far, and flush `w`: a writer that
    /// buffers may have taken the last bytes without passing them on. A
    /// TLS stream does that when the socket is full: it accepts the
    /// plaintext, keeps the records it could not send, and sends them only
    /// on its next write or flush, so without one a request's tail would
    /// wait for the next request.
    #[cfg(feature = "tokio")]
    pub async fn flush<W: AsyncWrite + Unpin>(&mut self, w: &mut W) -> io::Result<()> {
        while !self.is_empty() {
            let mut iov = [IoSlice::new(&[]); MAX_IOV];
            let mut n = 0;
            for (slot, s) in iov.iter_mut().zip(self.slices()) {
                *slot = IoSlice::new(s);
                n += 1;
            }
            let written = match &iov[..n] {
                // Everything is in the chunk: a plain write.
                [one] => w.write(one).await?,
                iov => w.write_vectored(iov).await?,
            };
            if written == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero));
            }
            self.advance(written);
        }
        w.flush().await
    }

    /// Everything queued, in order, for a caller that does its own writes
    /// (the server hands these to the kernel; [`flush`](Self::flush) to a
    /// tokio writer). Nothing may be queued, and the writer must not be
    /// dropped, until the write that reads them is done.
    pub fn slices(&self) -> impl Iterator<Item = &[u8]> {
        let chunk = (!self.chunk.is_empty()).then_some(&self.chunk[..]);
        self.pieces.iter().map(|p| &p[..]).chain(chunk)
    }

    /// Drop the first `n` queued bytes, which a write has taken. Once
    /// everything is written, the chunk is kept for the next writes.
    pub fn advance(&mut self, mut n: usize) {
        debug_assert!(n <= self.len);
        self.len -= n;
        if self.len == 0 {
            self.pieces.clear();
            self.chunk.clear();
            // Every piece is dropped now, so the chunk's allocation is
            // unique and `reserve` reclaims it in place.
            if self.chunk.capacity() < self.cap {
                self.chunk.reserve(self.cap);
            }
            return;
        }
        let done = self
            .pieces
            .iter()
            .take_while(|p| {
                let whole = n >= p.len();
                if whole {
                    n -= p.len();
                }
                whole
            })
            .count();
        self.pieces.drain(..done);
        match self.pieces.first_mut() {
            Some(Piece::Own(b)) => b.advance(n),
            Some(Piece::Shared(b)) => b.advance(n),
            Some(Piece::Held(h)) => {
                debug_assert!(n < h.len);
                // SAFETY: `n` is within the body, which is still held.
                h.ptr = unsafe { h.ptr.add(n) };
                h.len -= n;
            }
            None => self.chunk.advance(n),
        }
    }

    /// Drain queued output as one contiguous buffer, for tests.
    pub fn take(&mut self) -> Vec<u8> {
        let mut v: Vec<u8> = self.pieces.drain(..).flat_map(|p| p.to_vec()).collect();
        v.extend_from_slice(&self.chunk.split());
        self.len = 0;
        v
    }

    /// Drain the one frame queued as `(tag, body)`, header stripped, for
    /// callers that carry the body in a framing of their own (the HTTP
    /// front end). The body is handed over without a copy when it sits in
    /// one piece — a small frame in the chunk, or one referenced body such
    /// as a cache entry — and with one exact-size copy otherwise.
    ///
    /// # Panics
    ///
    /// If nothing is queued.
    pub fn take_frame(&mut self) -> (u8, Bytes) {
        let total = std::mem::take(&mut self.len);
        if !self.chunk.is_empty() {
            self.pieces.push(Piece::Own(self.chunk.split()));
        }
        // `put_slice` never splits a header across pieces, so the first
        // piece holds it whole.
        let (tag, len) = decode_header(self.pieces[0][..HEADER_LEN].try_into().expect("a frame"));
        debug_assert_eq!(total, HEADER_LEN + len, "exactly one frame queued");
        let mut pieces = std::mem::take(&mut self.pieces).into_iter();
        let body = match (pieces.next(), pieces.next(), pieces.len()) {
            (Some(Piece::Own(mut b)), None, _) => {
                b.advance(HEADER_LEN);
                b.freeze()
            }
            (Some(Piece::Own(h)), Some(Piece::Shared(b)), 0) if h.len() == HEADER_LEN => b,
            (Some(Piece::Own(h)), Some(Piece::Held(b)), 0) if h.len() == HEADER_LEN => {
                Bytes::from_owner(b)
            }
            (first, second, _) => {
                let mut out = BytesMut::with_capacity(len);
                out.put_slice(&first.expect("a frame")[HEADER_LEN..]);
                for p in second.into_iter().chain(pieces) {
                    out.put_slice(&p);
                }
                out.freeze()
            }
        };
        (tag, body)
    }
}

/// Keep freed memory in the process instead of returning it to the kernel.
/// Request/response buffers are allocated and freed in bursts; with glibc's
/// defaults the heap top is trimmed after each burst and page-faulted back
/// in on the next, which makes every copy into a fresh buffer run at
/// page-fault speed. No-op on non-glibc targets.
///
/// One knob this cannot reach: `glibc.malloc.tcache_count` has no `mallopt`
/// and is read from `GLIBC_TUNABLES` before `main`, so it is set in the
/// server's environment instead (Dockerfile, README); measured well worth
/// it on entry-churning loads (docs/performance.md, round 14).
pub fn tune_allocator() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: mallopt only adjusts allocator parameters.
    unsafe {
        libc::mallopt(libc::M_TRIM_THRESHOLD, TRIM_THRESHOLD);
        // glibc rejects thresholds above HEAP_MAX_SIZE / 2 (32 MiB on 64-bit)
        // and silently keeps its dynamic default.
        libc::mallopt(libc::M_MMAP_THRESHOLD, 32 << 20);
        libc::mallopt(libc::M_TOP_PAD, TOP_PAD);
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
const TRIM_THRESHOLD: i32 = 256 << 20;
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const TOP_PAD: i32 = 16 << 20;

/// Give the allocator's free pages back to the kernel, at most once a
/// second for the whole process. [`tune_allocator`] keeps what bursts free
/// so that the next one does not fault it back in, but then nothing is ever
/// given back: a burst of 64 connections sending 256 KiB batches left
/// 33 MiB free in glibc's heap for good, and values beyond the cache's slab
/// freed in eviction order left holes larger ones did not fit (36 MiB over
/// a 256 MiB budget). `malloc_trim` hands back the whole pages of every free
/// chunk in every arena, but not what lies free above an arena's last chunk,
/// up to 64 MiB: that goes for the calling thread's arena only, so each thread
/// with buffers of its own has to call this. Once a second, what it costs is
/// what the next second's bursts fault back in. `false` if it did nothing
/// because it is too soon after the last time: what was freed since is still
/// held. No-op on non-glibc targets.
pub fn trim_allocator() -> bool {
    #[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
    {
        use std::time::{Duration, Instant};

        use parking_lot::Mutex;
        static LAST: Mutex<Option<Instant>> = Mutex::new(None);
        let Some(mut last) = LAST.try_lock() else {
            return false;
        };
        let now = Instant::now();
        if last.is_some_and(|t| now.duration_since(t) < Duration::from_secs(1)) {
            return false;
        }
        *last = Some(now);
        // SAFETY: malloc_trim only hands free heap pages back, and mallopt only
        // adjusts parameters. A large chunk that is freed has glibc look at the
        // top of the thread's arena; another thread's that is freed meanwhile
        // may have it look at that one's, too.
        unsafe {
            libc::malloc_trim(0);
            libc::mallopt(libc::M_TRIM_THRESHOLD, 0);
            libc::mallopt(libc::M_TOP_PAD, 0);
            libc::free(std::hint::black_box(libc::malloc(128 << 10)));
            libc::mallopt(libc::M_TOP_PAD, TOP_PAD);
            libc::mallopt(libc::M_TRIM_THRESHOLD, TRIM_THRESHOLD);
        }
        drop(last);
    }
    true
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    use super::*;

    /// Queue `body` as held, by a handle whose release adds one to `released`.
    fn put_counted(w: &mut FrameWriter, body: Vec<u8>, released: &Arc<AtomicUsize>) {
        type Owner = (Vec<u8>, Arc<AtomicUsize>);
        unsafe fn release(p: *const ()) {
            // SAFETY: a `Box<Owner>` leaked below.
            let owner = unsafe { Box::from_raw(p as *mut Owner) };
            owner.1.fetch_add(1, Relaxed);
        }
        let owner: Box<Owner> = Box::new((body, released.clone()));
        let data: *const [u8] = owner.0.as_slice();
        let owner = Box::into_raw(owner) as *const ();
        // SAFETY: the box lives until `release` frees it.
        unsafe { w.put_held(data, owner, release) };
    }

    /// A held body is written in place, survives partial writes, and its
    /// handle is released once: when written, when dropped unwritten, and
    /// at once when it is short enough to be copied.
    #[test]
    fn held_bodies_are_released_once() {
        let released = Arc::new(AtomicUsize::new(0));
        let held = |w: &mut FrameWriter, n| put_counted(w, vec![7u8; n], &released);
        let mut w = FrameWriter::with_inline_limit(16);
        w.header(0, 100);
        held(&mut w, 100);
        held(&mut w, 8); // copied, released now
        assert_eq!(released.load(Relaxed), 1);
        assert_eq!(w.len(), HEADER_LEN + 108);
        w.advance(HEADER_LEN + 30);
        assert_eq!(w.slices().next().unwrap(), &[7u8; 70][..]);
        assert_eq!(released.load(Relaxed), 1);
        w.advance(78);
        assert!(w.is_empty());
        assert_eq!(released.load(Relaxed), 2);
        held(&mut w, 64);
        drop(w);
        assert_eq!(released.load(Relaxed), 3);
        let mut w = FrameWriter::with_inline_limit(16);
        w.header(0, 50);
        held(&mut w, 50);
        let (tag, body) = w.take_frame();
        assert_eq!((tag, &body[..]), (0, &[7u8; 50][..]));
        assert_eq!(released.load(Relaxed), 3);
        drop(body);
        assert_eq!(released.load(Relaxed), 4);
    }

    #[test]
    fn rewind_drops_what_followed_the_point() {
        let released = Arc::new(AtomicUsize::new(0));
        let held = |w: &mut FrameWriter, n| put_counted(w, vec![9u8; n], &released);
        // From the middle of the chunk, past held bodies and a spill.
        let mut w = FrameWriter::with_inline_limit(16);
        let mark = w.begin(0);
        w.put_slice(b"keep");
        let at = w.point();
        w.header(1, 100);
        held(&mut w, 100);
        w.put_slice(&[1u8; BUF + 10]);
        held(&mut w, 40);
        w.rewind(at);
        assert_eq!(released.load(Relaxed), 2);
        assert_eq!(w.since(mark), 4);
        w.put_slice(b"!");
        w.end(mark);
        assert_eq!(w.take_frame(), (0, Bytes::from_static(b"keep!")));
        // From an empty chunk, where a held body goes straight to the list.
        let mut w = FrameWriter::with_inline_limit(16);
        w.put_slice(b"ab");
        held(&mut w, 30);
        let at = w.point();
        held(&mut w, 30);
        w.put_slice(b"cd");
        w.rewind(at);
        assert_eq!(released.load(Relaxed), 3);
        assert_eq!(w.len(), 32);
        w.put_slice(b"ef");
        let mut want = b"ab".to_vec();
        want.extend_from_slice(&[9u8; 30]);
        want.extend_from_slice(b"ef");
        assert_eq!(w.take(), want);
        assert_eq!(released.load(Relaxed), 4);
    }

    #[cfg(feature = "tokio")]
    #[tokio::test]
    async fn roundtrip_through_duplex() {
        let (mut a, mut b) = tokio::io::duplex(1 << 20);
        let big = Bytes::from(vec![5u8; INLINE_BODY * 3]);
        let mut w = FrameWriter::new();
        w.frame(1, Bytes::from_static(b"small"));
        w.frame(2, big.clone());
        w.frame(3, Bytes::new());
        w.flush(&mut a).await.unwrap();

        let mut r = FrameReader::new(1 << 20);
        let mut got = Vec::new();
        while got.len() < 3 {
            while let Some((tag, body)) = r.next_buffered().unwrap() {
                got.push((tag, Bytes::copy_from_slice(body)));
            }
            if got.len() < 3 {
                assert!(r.fill(&mut b).await.unwrap());
            }
        }
        assert_eq!(got[0], (1, Bytes::from_static(b"small")));
        assert_eq!(got[1], (2, big));
        assert_eq!(got[2], (3, Bytes::new()));
    }

    /// A released writer hands its buffer back, and another writer takes it
    /// up in place of allocating one; one that has a buffer, or has
    /// something queued, gives none and takes none.
    #[test]
    fn chunks_pass_between_writers() {
        let mut a = FrameWriter::unallocated(256, INLINE_BODY);
        assert!(a.release().is_none(), "nothing allocated yet");
        a.header(1, 3);
        a.put_slice(b"abc");
        assert!(a.release().is_none(), "answers still queued");
        let n = a.len();
        a.advance(n);
        let chunk = a.release().expect("an empty writer gives its chunk");
        assert!(chunk.is_empty() && chunk.capacity() >= 256);
        assert!(a.wants_chunk());
        let ptr = chunk.as_ptr();

        let mut b = FrameWriter::unallocated(256, INLINE_BODY);
        assert!(b.wants_chunk());
        b.adopt(chunk);
        assert!(!b.wants_chunk());
        b.header(2, 1);
        b.put_slice(b"x");
        assert_eq!(b.slices().next().unwrap().as_ptr(), ptr, "written in place");
        assert_eq!(b.take(), [&encode_header(2, 1)[..], b"x"].concat());
    }

    #[cfg(feature = "tokio")]
    #[tokio::test]
    async fn writer_reuses_its_buffer() {
        let (mut a, mut b) = tokio::io::duplex(1 << 20);
        let mut w = FrameWriter::new();
        w.frame(1, Bytes::from_static(b"x"));
        w.flush(&mut a).await.unwrap();
        let ptr = w.chunk.as_ptr();
        for _ in 0..8 {
            w.frame(1, Bytes::from_static(b"y"));
            w.flush(&mut a).await.unwrap();
            assert_eq!(w.chunk.as_ptr(), ptr, "flush must not reallocate the chunk");
        }
        let mut sink = vec![0u8; 1024];
        let _ = tokio::io::AsyncReadExt::read(&mut b, &mut sink)
            .await
            .unwrap();
    }

    #[cfg(feature = "tokio")]
    #[tokio::test]
    async fn claimed_large_frame_reserves_incrementally() {
        let (mut a, mut b) = tokio::io::duplex(1 << 20);
        let mut r = FrameReader::new(64 << 20);
        tokio::io::AsyncWriteExt::write_all(&mut a, &encode_header(1, 64 << 20))
            .await
            .unwrap();
        assert!(r.fill(&mut b).await.unwrap());
        assert_eq!(r.next_buffered().unwrap(), None);
        tokio::io::AsyncWriteExt::write_all(&mut a, &[0u8; 16])
            .await
            .unwrap();
        assert!(r.fill(&mut b).await.unwrap());
        assert!(
            r.buf.capacity() <= 4 * BUF,
            "an unsent frame must not reserve its claimed size: {}",
            r.buf.capacity()
        );
    }

    #[test]
    fn rejects_oversized() {
        let mut r = FrameReader::new(10);
        r.buf.put_slice(&encode_header(1, 11));
        assert_eq!(r.next_buffered(), Err(FrameTooLarge(11)));
    }

    #[test]
    fn take_frame_strips_the_header_without_copying() {
        // Everything in the chunk: the body is a slice of it.
        let mut w = FrameWriter::with_capacity(64, INLINE_BODY);
        w.frame(1, Bytes::from_static(b"small"));
        assert_eq!(w.take_frame(), (1, Bytes::from_static(b"small")));
        assert!(w.is_empty());
        // A referenced body is handed over as it is.
        let big = Bytes::from(vec![7u8; INLINE_BODY * 2]);
        w.frame(2, big.clone());
        let (tag, body) = w.take_frame();
        assert_eq!((tag, body.as_ptr()), (2, big.as_ptr()), "no copy");
        // Anything else is gathered into one exact-size copy.
        let m = w.begin(3);
        w.put_slice(b"ab");
        w.put_bytes(big.clone());
        w.put_slice(b"cd");
        w.end(m);
        let (tag, body) = w.take_frame();
        assert_eq!(tag, 3);
        assert_eq!(body.len(), 4 + big.len());
        assert_eq!(
            (&body[..2], &body[body.len() - 2..]),
            (&b"ab"[..], &b"cd"[..])
        );
        w.header(4, 0);
        assert_eq!(w.take_frame(), (4, Bytes::new()));
        assert!(w.is_empty());
    }

    #[test]
    fn writer_spills_a_full_chunk() {
        let mut w = FrameWriter::default();
        assert!(w.is_empty());
        w.header(1, BUF + 8);
        w.put_slice(&vec![1u8; BUF]);
        assert!(!w.is_empty());
        assert_eq!(w.pieces.len(), 1, "a chunk that would overflow is spilled");
        w.put_slice(&[2u8; 8]);
        let out = w.take();
        assert_eq!(out.len(), HEADER_LEN + BUF + 8);
        assert_eq!(&out[HEADER_LEN + BUF..], &[2u8; 8]);
        assert!(w.is_empty());
    }

    /// A frame begun without a known length is patched when it ends, even
    /// when its header was spilled to the piece list or a referenced body
    /// split the chunk in between; aborting leaves no trace of it.
    #[test]
    fn marks_patch_and_abort_across_spills() {
        let mut w = FrameWriter::with_inline_limit(16);
        w.frame(9, Bytes::from_static(b"before"));
        let m = w.begin(1);
        w.put_slice(b"ab");
        w.put_bytes(Bytes::from(vec![7u8; 32])); // referenced: splits the chunk
        w.put_slice(&vec![3u8; BUF]); // spills
        w.put_slice(b"cd");
        assert_eq!(w.since(m), 2 + 32 + BUF + 2);
        w.end(m);
        let m2 = w.begin(2);
        w.put_slice(b"dropped");
        w.rewind(m2);
        w.frame(9, Bytes::from_static(b"after"));
        let out = w.take();
        let frames = |mut b: &[u8]| {
            let mut v = Vec::new();
            while !b.is_empty() {
                let (tag, len) = decode_header(b[..HEADER_LEN].try_into().unwrap());
                v.push((tag, b[HEADER_LEN..HEADER_LEN + len].to_vec()));
                b = &b[HEADER_LEN + len..];
            }
            v
        };
        let f = frames(&out);
        assert_eq!(f.len(), 3);
        assert_eq!((f[0].0, &f[0].1[..]), (9, &b"before"[..]));
        assert_eq!(f[1].0, 1);
        assert_eq!(f[1].1.len(), 2 + 32 + BUF + 2);
        assert_eq!(&f[1].1[..2], b"ab");
        assert_eq!(&f[1].1[f[1].1.len() - 2..], b"cd");
        assert_eq!((f[2].0, &f[2].1[..]), (9, &b"after"[..]));
        // Aborting a frame whose header is still in the chunk.
        let mut w = FrameWriter::new();
        let m = w.begin(1);
        w.put_slice(b"x");
        w.rewind(m);
        assert!(w.is_empty());
        assert!(w.take().is_empty());
    }

    /// What a buffering writer took is passed on before `flush` returns,
    /// as a TLS stream's records must be (see `flush`).
    #[cfg(feature = "tokio")]
    #[tokio::test]
    async fn flush_flushes_a_buffering_writer() {
        let mut w = FrameWriter::new();
        w.frame(1, Bytes::from_static(b"x"));
        let mut out = tokio::io::BufWriter::new(Vec::new());
        w.flush(&mut out).await.unwrap();
        assert_eq!(out.get_ref()[..], [&encode_header(1, 1)[..], b"x"].concat());
    }

    #[cfg(feature = "tokio")]
    #[tokio::test]
    async fn flush_reports_write_zero() {
        let mut w = FrameWriter::new();
        w.frame(1, Bytes::from_static(b"x"));
        // A full cursor accepts nothing: every write returns zero.
        let mut full = io::Cursor::new(&mut [][..]);
        let err = w.flush(&mut full).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WriteZero);
    }

    #[test]
    fn split_frame_waits_for_the_whole_frame() {
        let mut raw = encode_header(3, 4).to_vec();
        raw.extend_from_slice(b"bodyNEXT");
        for cut in 0..HEADER_LEN + 4 {
            assert_eq!(split_frame(&raw[..cut], 4), Ok(None), "{cut}");
        }
        assert_eq!(split_frame(&raw, 4), Ok(Some((3, &b"body"[..]))));
        assert_eq!(split_frame(&raw[..HEADER_LEN], 3), Err(FrameTooLarge(4)));
    }

    /// `put_slices` writes what one `put_slice` of all its parts would,
    /// however little room the chunk has left.
    #[test]
    fn put_slices_joins_its_parts() {
        let part = |b: u8, n: usize| vec![b; n];
        for sizes in [[0, 0, 0], [1, 0, 2], [15, 1, 0], [9, 9, 9], [BUF, 1, 40]] {
            let (mut w, mut want) = (FrameWriter::with_capacity(16, 16), Vec::new());
            for round in 0..5 {
                let parts = [0, 1, 2].map(|i| part(b'a' + round * 3 + i as u8, sizes[i]));
                w.put_slices([&parts[0], &parts[1], &parts[2]]);
                want.extend(parts.concat());
                assert_eq!(w.len(), want.len());
            }
            assert_eq!(w.slices().flatten().copied().collect::<Vec<_>>(), want);
        }
    }

    /// What `slices` hands out, `advance` takes back, piece by piece and
    /// across piece boundaries, and the chunk is reused once all is gone.
    #[test]
    fn slices_and_advance_walk_the_queue() {
        let mut w = FrameWriter::unallocated(256, 16);
        assert_eq!(w.chunk.capacity(), 0, "nothing allocated before a write");
        w.put_slice(b"ab");
        assert!(w.chunk.capacity() >= 256);
        w.put_bytes(Bytes::from(vec![7u8; 32]));
        w.put_slice(b"cd");
        let all = |w: &FrameWriter| w.slices().flatten().copied().collect::<Vec<u8>>();
        let mut want = b"ab".to_vec();
        want.extend_from_slice(&[7u8; 32]);
        want.extend_from_slice(b"cd");
        assert_eq!(all(&w), want);
        for step in [1, 2, 30, 1] {
            w.advance(step);
            want.drain(..step);
            assert_eq!(all(&w), want);
            assert_eq!(w.len(), want.len());
        }
        w.advance(2);
        assert!(w.is_empty());
        let ptr = w.chunk.as_ptr();
        w.put_slice(b"x");
        assert_eq!(w.chunk.as_ptr(), ptr, "the chunk is reused");
        w.advance(1);
        w.release();
        assert_eq!(w.chunk.capacity(), 0);
    }

    #[test]
    // `mallopt` is a foreign call Miri cannot run.
    #[cfg_attr(miri, ignore)]
    fn allocator_tuning_is_harmless() {
        tune_allocator();
        tune_allocator();
        let v = vec![7u8; 1 << 20];
        assert_eq!(v[v.len() - 1], 7);
    }
}
