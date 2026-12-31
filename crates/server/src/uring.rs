//! The io_uring parts the worker loop ([`crate::worker`]) is built on: a
//! ring set up for one thread, a ring of provided buffers that multishot
//! receives fill, and the input buffer a connection keeps a partial request
//! or a chunked body in. Everything `unsafe` about buffers the kernel writes
//! into lives here.

use std::io;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use bytes::{Buf, BytesMut};
use io_uring::{EnterFlags, IoUring, cqueue, squeue, types};

/// Submission queue entries; a full queue is submitted as it goes, so this
/// only bounds the batch. The completion queue gets [`CQ_PER_SQ`] times as
/// many, since every multishot receive posts many completions per entry;
/// past that the kernel keeps them on its overflow list rather than drop
/// them. Both are small on purpose: the kernel's pages for them count
/// against the process's RSS whether used or not.
const SQ_ENTRIES: u32 = 256;
const PAGE: usize = 4096;
const CQ_PER_SQ: u32 = 4;

/// One thread's ring. `SINGLE_ISSUER | DEFER_TASKRUN`: only the thread that
/// created it submits, and completion work (copying received data into
/// buffers, posting completions) runs when that thread enters the kernel to
/// wait, in one batch, instead of interrupting it whenever a packet lands.
pub(crate) struct Ring {
    ring: IoUring,
}

impl Ring {
    /// Must be called on the thread that will use the ring.
    pub fn new() -> io::Result<Self> {
        let ring = IoUring::builder()
            .setup_single_issuer()
            .setup_defer_taskrun()
            .setup_coop_taskrun()
            .setup_submit_all()
            .setup_cqsize(SQ_ENTRIES * CQ_PER_SQ)
            .build(SQ_ENTRIES)?;
        // Submits nothing: a seccomp profile that allows the setup but not
        // `io_uring_enter` is found out now, not once the server has started.
        ring.submit()?;
        Ok(Self { ring })
    }

    /// Queue `sqe`; it goes to the kernel with the next
    /// [`submit_and_wait`](Self::submit_and_wait), or now if the submission
    /// queue is full.
    ///
    /// # Safety
    ///
    /// Every buffer and file descriptor `sqe` names must stay valid, and a
    /// buffer the kernel writes must not be read or moved, until the
    /// request's last completion has been reaped.
    pub unsafe fn push(&mut self, sqe: &squeue::Entry) {
        loop {
            // SAFETY: forwarded to the caller.
            if unsafe { self.ring.submission().push(sqe) }.is_ok() {
                return;
            }
            // Full: hand what is queued to the kernel and try again.
            if let Err(e) = self.ring.submit() {
                assert!(retryable(&e), "io_uring submit: {e}");
            }
        }
    }

    /// Submit everything queued and wait for `want` completions, or until
    /// `timeout` passes. With none of either left, only take what is there.
    /// Deferred completion work runs either way.
    pub fn submit_and_wait(&mut self, want: u32, timeout: Option<Duration>) -> io::Result<()> {
        let want = if timeout == Some(Duration::ZERO) {
            0
        } else {
            want
        };
        let queued = self.ring.submission().len() as u32;
        let flags = EnterFlags::GETEVENTS.bits();
        let submitter = self.ring.submitter();
        let res = match timeout {
            Some(t) if want > 0 => {
                let ts = types::Timespec::from(t);
                let args = types::SubmitArgs::new().timespec(&ts);
                submitter.submit_with_args(want as usize, &args)
            }
            // SAFETY: that many entries are queued, and no argument goes
            // with these flags. Not the crate's `submit_and_wait`: for no
            // completions it would leave the deferred work undone.
            _ => unsafe { submitter.enter::<libc::sigset_t>(queued, want, flags, None) },
        };
        match res {
            Err(e) if !retryable(&e) => Err(e),
            _ => Ok(()),
        }
    }

    /// Move every completion posted so far into `out`, so the queue is
    /// released before they are handled (which pushes new submissions).
    /// Those that did not fit the queue too, which the kernel keeps on a
    /// list until it is entered again: [`sends_done`](Self::sends_done)
    /// must not miss one.
    pub fn completions(&mut self, out: &mut Vec<cqueue::Entry>) {
        loop {
            out.extend(self.ring.completion());
            if !self.ring.submission().cq_overflow() {
                return;
            }
            if let Err(e) = self.ring.submit() {
                assert!(retryable(&e), "io_uring_enter: {e}");
            }
        }
    }

    /// Whether the kernel has taken every entry queued so far. A
    /// [`quiet`] send among them is then over: out, or a completion of it
    /// posted that says how much is.
    pub fn sends_done(&mut self) -> bool {
        self.ring.submission().is_empty()
    }
}

/// `sqe`, posting a completion only if it fails.
pub(crate) fn quiet(sqe: squeue::Entry) -> squeue::Entry {
    sqe.flags(squeue::Flags::SKIP_SUCCESS)
}

/// `MSG_*` flags that make a [`quiet`] send end in the `io_uring_enter`
/// that submits it, and never later (`DONTWAIT`), and fail unless it sends
/// everything (`WAITALL`): its completion then has the bytes it did send,
/// `EAGAIN` for none, or its error. No news once the kernel is back from
/// that call means it is done, and the bytes it read are the caller's
/// again.
pub(crate) const QUIET: i32 = libc::MSG_DONTWAIT | libc::MSG_WAITALL;

/// What `io_uring_enter` may fail with that only means "look again": the
/// wait timed out, a signal came, or completions are waiting to be reaped.
fn retryable(e: &io::Error) -> bool {
    matches!(
        e.raw_os_error(),
        Some(libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN)
    )
}

/// Anonymous, private, page-aligned memory: pages cost resident memory
/// only once touched.
struct Mapping {
    ptr: NonNull<u8>,
    len: usize,
}

// SAFETY: the memory is this mapping's alone, as a `Box`'s is, and any thread
// may use it.
unsafe impl Send for Mapping {}

impl Mapping {
    fn new(len: usize) -> io::Result<Self> {
        // SAFETY: a fresh anonymous mapping; no existing memory is affected.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            ptr: NonNull::new(ptr.cast()).expect("mmap does not return null"),
            len,
        })
    }

    /// Grow to `len` bytes, keeping the contents; the pages move rather
    /// than being copied, so the mapping may move.
    fn grow(&mut self, len: usize) -> io::Result<()> {
        // SAFETY: `ptr` and `len` are what the last `mmap`/`mremap`
        // returned; the caller holds no pointer into the mapping across
        // this (`&mut self`).
        let ptr = unsafe {
            libc::mremap(
                self.ptr.as_ptr().cast(),
                self.len,
                len,
                libc::MREMAP_MAYMOVE,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        self.ptr = NonNull::new(ptr.cast()).expect("mremap does not return null");
        self.len = len;
        Ok(())
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `len` are exactly what `mmap` (or `mremap`)
        // returned, and nothing refers to the mapping any more (see
        // `BufRing::drop` and `InputBuf`).
        unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.len) };
    }
}

/// A connection's input buffer: received bytes not consumed yet, or what a
/// chunked body decodes to. On the heap while it is small. Once a large
/// request needs more than [`INPUT_MAP_MIN`], it moves to an anonymous
/// mapping of its own, grown with `mremap` and unmapped as soon as it is no
/// longer needed. A heap buffer grown step by step to a large request's size
/// leaves every step it outgrew resident in its thread's arena (the
/// allocator keeps freed memory, see `tune_allocator`), about the request's
/// size again; a mapping grows without copying and leaves nothing behind.
/// The kernel may refuse one, which costs this connection and no other.
pub(crate) struct InputBuf(Repr);

enum Repr {
    Heap(BytesMut),
    /// The bytes are `start..end` of the mapping. 32-bit offsets, as a
    /// mapping is kept under [`INPUT_MAP_MAX`]: the variant is then three
    /// words, and fits beside the niche of `Heap`'s pointer, so an
    /// `InputBuf` is four words, not five.
    Map {
        map: Mapping,
        start: u32,
        end: u32,
    },
}

/// The size past which an input buffer is a mapping of its own.
const INPUT_MAP_MIN: usize = 4 << 20;
/// The largest mapping an input buffer grows to. It holds one request
/// that has not arrived whole (frames are at most `MAX_FRAME`, 64 MiB)
/// and what came after it, so it never comes near this.
const INPUT_MAP_MAX: usize = u32::MAX as usize & !(PAGE - 1);

/// The length of an input mapping for `want` bytes, rounded to pages.
fn map_len(want: usize) -> usize {
    let len = want.next_multiple_of(PAGE);
    assert!(len <= INPUT_MAP_MAX, "input buffer of {want} bytes");
    len
}

/// `e`, naming the `len` bytes the kernel refused.
#[cold]
fn refused(len: usize, e: &io::Error) -> io::Error {
    io::Error::new(e.kind(), format!("a buffer of {len} bytes: {e}"))
}

impl Default for InputBuf {
    fn default() -> Self {
        Self(Repr::Heap(BytesMut::new()))
    }
}

impl std::ops::Deref for InputBuf {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match &self.0 {
            Repr::Heap(b) => b,
            // SAFETY: `start..end` of the mapping is initialised (written
            // by `extend_from_slice`, or by the kernel before `set_len`).
            Repr::Map { map, start, end } => unsafe {
                std::slice::from_raw_parts(
                    map.ptr.as_ptr().add(*start as usize),
                    (end - start) as usize,
                )
            },
        }
    }
}

impl InputBuf {
    /// Room after the bytes, without growing.
    pub fn spare(&self) -> usize {
        match &self.0 {
            Repr::Heap(b) => b.capacity() - b.len(),
            Repr::Map { map, end, .. } => map.len - *end as usize,
        }
    }

    /// Make room for at least `additional` more bytes, growing to at least
    /// twice the current size if it must grow. If the kernel refuses the
    /// memory of a mapping, the bytes are all still there.
    #[inline]
    pub fn reserve(&mut self, additional: usize) -> io::Result<()> {
        if self.spare() >= additional {
            return Ok(());
        }
        self.grow(additional)
    }

    fn grow(&mut self, additional: usize) -> io::Result<()> {
        let len = self.len();
        match &mut self.0 {
            Repr::Heap(b) if len + additional <= INPUT_MAP_MIN => b.reserve(additional),
            Repr::Heap(b) => {
                let cap = map_len((len + additional).max(2 * b.capacity()));
                let map = Mapping::new(cap).map_err(|e| refused(cap, &e))?;
                // SAFETY: a fresh mapping of at least `len` bytes, disjoint
                // from `b`.
                unsafe { std::ptr::copy_nonoverlapping(b.as_ptr(), map.ptr.as_ptr(), len) };
                self.0 = Repr::Map {
                    map,
                    start: 0,
                    end: len as u32,
                };
            }
            Repr::Map { map, start, end } => {
                // Consumed bytes at the front are reclaimed first.
                if *start > 0 {
                    // SAFETY: both ranges are inside the mapping; `copy`
                    // allows them to overlap.
                    unsafe {
                        let p = map.ptr.as_ptr();
                        std::ptr::copy(p.add(*start as usize), p, len);
                    }
                    (*start, *end) = (0, len as u32);
                }
                if map.len - len < additional {
                    let cap = map_len((len + additional).max(2 * map.len));
                    map.grow(cap).map_err(|e| refused(cap, &e))?;
                }
            }
        }
        Ok(())
    }

    /// Append `data`, or nothing if there is no memory for it (see
    /// [`reserve`](Self::reserve)).
    pub fn extend_from_slice(&mut self, data: &[u8]) -> io::Result<()> {
        self.reserve(data.len())?;
        match &mut self.0 {
            Repr::Heap(b) => b.extend_from_slice(data),
            Repr::Map { map, end, .. } => {
                // SAFETY: `reserve` made room for `data` after `end`; it is
                // not part of the mapping.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        data.as_ptr(),
                        map.ptr.as_ptr().add(*end as usize),
                        data.len(),
                    );
                }
                *end += data.len() as u32;
            }
        }
        Ok(())
    }

    /// Where the room after the bytes starts, for the kernel to write
    /// [`spare`](Self::spare) bytes at most; valid until the buffer is
    /// next touched.
    pub fn spare_ptr(&mut self) -> *mut u8 {
        match &mut self.0 {
            Repr::Heap(b) => b.spare_capacity_mut().as_mut_ptr().cast(),
            // SAFETY: `end` is within the mapping.
            Repr::Map { map, end, .. } => unsafe { map.ptr.as_ptr().add(*end as usize) },
        }
    }

    /// Count `n` more bytes after the current ones as received.
    ///
    /// # Safety
    ///
    /// The `n` bytes at [`spare_ptr`](Self::spare_ptr) must have been
    /// written, and `n` must be at most [`spare`](Self::spare).
    pub unsafe fn added(&mut self, n: usize) {
        debug_assert!(n <= self.spare());
        match &mut self.0 {
            // SAFETY: forwarded to the caller.
            Repr::Heap(b) => unsafe { b.set_len(b.len() + n) },
            Repr::Map { end, .. } => *end += n as u32,
        }
    }

    /// Drop the first `n` bytes. Once empty it gives back its memory, and
    /// a large one holding less than `small` is moved to a small one.
    pub fn consume(&mut self, n: usize, small: usize) {
        let large = match &mut self.0 {
            Repr::Heap(b) => {
                b.advance(n);
                b.capacity() > INPUT_MAP_MIN
            }
            Repr::Map { start, .. } => {
                *start += n as u32;
                true
            }
        };
        if self.is_empty() {
            *self = Self::default();
        } else if large && self.len() < small {
            self.0 = Repr::Heap(BytesMut::from(&self[..]));
        }
    }
}

/// One entry of a provided-buffer ring as the kernel lays it out (`struct
/// io_uring_buf`). The `resv` field of the first entry is the ring's tail,
/// which the kernel reads at any time: it is only ever stored to
/// atomically, and the entries are written field by field through raw
/// pointers, never through a reference that would cover it.
#[repr(C)]
struct RingBuf {
    addr: u64,
    len: u32,
    bid: u16,
    resv: u16,
}

const _: () = assert!(size_of::<RingBuf>() == size_of::<types::BufRingEntry>());

/// What a buffer of `size` bytes takes of memory if it is to be given back on
/// its own: the kernel's pages may be larger than a buffer (64 KiB on some ARM
/// systems).
pub(crate) fn whole_pages(size: usize) -> usize {
    // SAFETY: sysconf only reads a constant.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    size.next_multiple_of(usize::try_from(page).unwrap_or(PAGE))
}

/// A ring of provided buffers (`IORING_REGISTER_PBUF_RING`): the kernel
/// picks one when data arrives for a multishot receive, so a connection
/// waiting for input holds no buffer of its own. A buffer is the worker's
/// again once its completion is reaped, and goes back with
/// [`recycle`](Self::recycle) as soon as its bytes have been consumed or
/// copied.
///
/// The kernel takes buffers in ring order, so a ring holding every buffer
/// would cycle through all of them and make all of them resident. Instead
/// the ring holds only [`target`](Self::starved) of them, refilled from a
/// stack of free ones before each wait: the same few, recently used (and
/// still cached) buffers go round, and the rest are never touched unless
/// a burst needs them. After a burst, [`trim`](Self::trim) gives the
/// memory of buffers that have not been used for a while back to the
/// kernel, and lets the number queued shrink again.
pub(crate) struct BufRing {
    /// `count` ring entries; the shared tail is in the first one.
    entries: Mapping,
    bufs: Mapping,
    size: usize,
    /// How far apart the buffers are: [`whole_pages`] of `size`.
    stride: usize,
    mask: u16,
    /// Our copy of the tail; the kernel reads the shared one.
    tail: u16,
    group: u16,
    /// Buffers neither in the ring nor being handled; the last one
    /// recycled on top.
    free: Vec<u16>,
    /// Buffers in the ring that the kernel has not taken yet.
    queued: u16,
    /// How many to keep queued, and how many at least.
    target: u16,
    initial: u16,
    /// Per buffer: whether its pages may be resident, and whether it was
    /// taken since the last `trim`.
    heat: Vec<Heat>,
    /// A buffer was taken, and `target` grew, since the last `trim`.
    taken: bool,
    grew: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Heat {
    /// Never written, or given back with `MADV_DONTNEED`.
    Cold,
    /// Written, and taken since the last trim.
    Hot,
    /// Written, but not taken since the last trim.
    Warm,
}

impl BufRing {
    /// `count` (a power of two) buffers of `size` bytes, registered with
    /// `ring` as buffer group `group`, `initial` of them queued at first.
    pub fn new(ring: &Ring, group: u16, count: u16, size: usize, initial: u16) -> io::Result<Self> {
        assert!(count.is_power_of_two() && initial <= count);
        let entries_len = (usize::from(count) * size_of::<RingBuf>()).next_multiple_of(PAGE);
        let entries = Mapping::new(entries_len)?;
        let stride = whole_pages(size);
        let bufs = Mapping::new(usize::from(count) * stride)?;
        // SAFETY: `entries` is page aligned and holds `count` entries, and
        // stays mapped until `drop` has unregistered it.
        unsafe {
            ring.ring.submitter().register_buf_ring_with_flags(
                entries.ptr.as_ptr() as u64,
                count,
                group,
                0,
            )?;
        }
        let mut r = Self {
            entries,
            bufs,
            size,
            stride,
            mask: count - 1,
            tail: 0,
            group,
            free: (0..count).rev().collect(),
            queued: 0,
            target: initial,
            initial,
            heat: vec![Heat::Cold; usize::from(count)],
            taken: false,
            grew: false,
        };
        r.refill();
        Ok(r)
    }

    pub fn group(&self) -> u16 {
        self.group
    }

    /// The `len` bytes a completion says the kernel put in buffer `bid`,
    /// as a raw slice: the caller must not hold it past
    /// [`recycle`](Self::recycle)`(bid)`, until when it may write to it.
    pub fn take(&mut self, bid: u16, len: usize) -> *mut [u8] {
        self.queued -= 1;
        self.heat[usize::from(bid)] = Heat::Hot;
        self.taken = true;
        self.get(bid, len)
    }

    /// The `len` bytes a completion says the kernel put in buffer `bid`,
    /// read before [`take`](Self::take) is called for it: the caller must
    /// not hold the slice past that buffer's [`recycle`](Self::recycle).
    pub fn peek(&self, bid: u16, len: usize) -> *const [u8] {
        self.get(bid, len)
    }

    fn get(&self, bid: u16, len: usize) -> *mut [u8] {
        assert!(bid <= self.mask && len <= self.size);
        // SAFETY: in bounds of the mapping, checked above.
        let start = unsafe { self.bufs.ptr.as_ptr().add(usize::from(bid) * self.stride) };
        std::ptr::slice_from_raw_parts_mut(start, len)
    }

    /// Buffer `bid` is free again.
    pub fn recycle(&mut self, bid: u16) {
        self.free.push(bid);
    }

    /// Receives found the ring empty: keep more queued from now on, up to
    /// `most`.
    pub fn starved(&mut self, most: u16) {
        self.target = (self.target * 2).min(most.min(self.mask + 1));
        self.grew = true;
    }

    /// How many buffers are kept queued.
    pub fn target(&self) -> u16 {
        self.target
    }

    /// Call every second or so while [`busy`](Self::busy): give back the
    /// pages of free buffers not taken since the last call, and halve the
    /// number queued if that has not had to grow since.
    pub fn trim(&mut self) {
        let mut cold: Vec<u16> = self
            .free
            .iter()
            .copied()
            .filter(|&bid| self.heat[usize::from(bid)] == Heat::Warm)
            .collect();
        cold.sort_unstable();
        for run in cold.chunk_by(|a, b| a + 1 == *b) {
            let start = self.get(run[0], 0).cast::<u8>();
            let len = run.len() * self.stride;
            // SAFETY: whole buffers inside the mapping, which share no page
            // with others, all on the free stack: not in the ring for the
            // kernel to write, and not lent out by `take`. Their contents
            // are not needed; the next write faults in zeroed pages.
            let r = unsafe { libc::madvise(start.cast(), len, libc::MADV_DONTNEED) };
            if r == 0 {
                for &bid in run {
                    self.heat[usize::from(bid)] = Heat::Cold;
                }
            }
        }
        for h in &mut self.heat {
            if *h == Heat::Hot {
                *h = Heat::Warm;
            }
        }
        if !std::mem::take(&mut self.grew) {
            self.target = (self.target / 2).max(self.initial);
        }
        self.taken = false;
    }

    /// Whether a [`trim`](Self::trim) would still have something to do.
    pub fn busy(&self) -> bool {
        self.taken
            || self.grew
            || self.target > self.initial
            || self
                .free
                .iter()
                .any(|&bid| self.heat[usize::from(bid)] != Heat::Cold)
    }

    /// Queue free buffers until [`target`](Self::starved) are; call before
    /// waiting.
    pub fn refill(&mut self) {
        if self.queued >= self.target || self.free.is_empty() {
            return;
        }
        let entries = self.entries.ptr.as_ptr().cast::<RingBuf>();
        while self.queued < self.target
            && let Some(bid) = self.free.pop()
        {
            let addr = self.get(bid, 0).cast::<u8>() as u64;
            // SAFETY: the slot at `tail` is in the mapping, and is one the
            // kernel has consumed (there are as many slots as buffers, and
            // at most `queued` of them are unconsumed), so writing it races
            // nothing. Only its own fields are written, not the tail that
            // shares the first slot.
            unsafe {
                let e = entries.add(usize::from(self.tail & self.mask));
                (&raw mut (*e).addr).write(addr);
                (&raw mut (*e).len).write(self.size as u32);
                (&raw mut (*e).bid).write(bid);
            }
            self.tail = self.tail.wrapping_add(1);
            self.queued += 1;
        }
        // SAFETY: the tail is the aligned `u16` at `resv` of the first
        // entry, which the kernel only reads and this is the only access
        // to. Release: the entries are written before the kernel sees them.
        unsafe {
            AtomicU16::from_ptr(&raw mut (*entries).resv).store(self.tail, Ordering::Release)
        };
    }

    /// Unregister from `ring`. Call once no request that selects from this
    /// group is in flight; the memory is unmapped when `self` drops.
    pub fn unregister(&self, ring: &Ring) -> io::Result<()> {
        ring.ring.submitter().unregister_buf_ring(self.group)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An input buffer moves to a mapping of its own past
    /// [`INPUT_MAP_MIN`], keeps its bytes through growth (by `extend` and
    /// by writes into its spare room) and partial consumption, and goes
    /// back to the heap once what it holds is small.
    #[test]
    fn input_buffer_keeps_its_bytes_through_a_mapping() {
        let mut b = InputBuf::default();
        assert_eq!(b.spare(), 0);
        let data: Vec<u8> = (0..3 * INPUT_MAP_MIN as u32)
            .map(|i| (i % 251) as u8)
            .collect();
        let (head, tail) = data.split_at(1000);
        b.extend_from_slice(head).unwrap();
        assert!(matches!(b.0, Repr::Heap(_)));
        let mut off = 0;
        while off < tail.len() {
            let n = (tail.len() - off).min(INPUT_MAP_MIN / 3 + 7);
            b.reserve(n).unwrap();
            assert!(b.spare() >= n);
            // SAFETY: `reserve` made room for `n` bytes there.
            unsafe {
                std::ptr::copy_nonoverlapping(tail[off..].as_ptr(), b.spare_ptr(), n);
                b.added(n);
            }
            off += n;
        }
        assert!(matches!(b.0, Repr::Map { .. }));
        assert!(b[..] == data[..]);
        b.consume(INPUT_MAP_MIN, 32 << 10);
        assert!(b[..] == data[INPUT_MAP_MIN..]);
        // Growing again moves the bytes to the front first.
        b.extend_from_slice(&data).unwrap();
        assert_eq!(b.len(), 5 * INPUT_MAP_MIN);
        assert!(b[..2 * INPUT_MAP_MIN] == data[INPUT_MAP_MIN..]);
        assert!(b[2 * INPUT_MAP_MIN..] == data[..]);
        b.consume(b.len() - 100, 32 << 10);
        assert!(matches!(b.0, Repr::Heap(_)), "small again");
        assert!(b[..] == data[data.len() - 100..]);
        b.consume(100, 32 << 10);
        assert!(b.is_empty());
        assert_eq!(b.spare(), 0, "freed once empty");
    }

    /// What the worker relies on: a quiet send is over once the call that
    /// submits it returns, and posts a completion then only if some of it
    /// was not sent.
    #[test]
    fn quiet_sends_end_as_they_are_submitted() {
        use std::os::fd::AsRawFd;
        use std::os::unix::net::UnixStream;

        let mut ring = Ring::new().unwrap();
        let (a, b) = UnixStream::pair().unwrap();
        b.set_nonblocking(true).unwrap();
        let data = vec![7u8; 8 << 20];
        let mut send = |len: usize| {
            let sqe =
                io_uring::opcode::Send::new(types::Fd(a.as_raw_fd()), data.as_ptr(), len as u32)
                    .flags(libc::MSG_NOSIGNAL | QUIET)
                    .build();
            let mut cqes = Vec::new();
            // SAFETY: the send is over before `data` and `a` go, which is
            // what this tests.
            unsafe { ring.push(&quiet(sqe)) };
            assert!(!ring.sends_done());
            ring.submit_and_wait(0, None).unwrap();
            ring.completions(&mut cqes);
            assert!(ring.sends_done());
            cqes.iter().map(|c| c.result()).collect::<Vec<_>>()
        };
        assert!(send(1000).is_empty(), "sent whole");
        let short = send(data.len());
        assert!(matches!(short[..], [n] if n > 0 && (n as usize) < data.len()));
        assert_eq!(send(data.len()), [-libc::EAGAIN], "no room");

        let mut got = 0;
        let mut buf = vec![0; 1 << 20];
        while let Ok(n) = io::Read::read(&mut &b, &mut buf) {
            got += n;
        }
        assert_eq!(got, 1000 + short[0] as usize);
        drop(b);
        assert_eq!(send(1000), [-libc::EPIPE]);
    }

    /// Buffers taken in a burst stay resident through one trim and are
    /// given back by the next, if nothing took them in between; the
    /// number queued shrinks back too.
    #[test]
    fn trim_gives_back_buffers_left_unused() {
        let ring = Ring::new().unwrap();
        let size = whole_pages(1);
        let mut bufs = BufRing::new(&ring, 0, 8, size, 2).unwrap();
        assert!(!bufs.busy());
        bufs.starved(u16::MAX);
        // As the kernel would: fill the two queued buffers, which are then
        // read and recycled.
        for bid in [0, 1] {
            let p = bufs.take(bid, size).cast::<u8>();
            // SAFETY: the buffer is ours between `take` and `recycle`.
            unsafe { p.write_bytes(0xaa, size) };
            bufs.recycle(bid);
        }
        assert_eq!(bufs.target(), 4);
        bufs.trim();
        assert_eq!(bufs.target(), 4, "it grew since the last trim");
        assert!(bufs.busy());
        assert_eq!(
            // SAFETY: as above; read back, nothing written.
            unsafe { (*bufs.get(0, 1))[0] },
            0xaa,
            "taken since the last trim"
        );
        bufs.trim();
        assert_eq!(bufs.target(), 2);
        for bid in [0, 1] {
            // SAFETY: as above.
            assert_eq!(unsafe { (*bufs.get(bid, size)).iter().max() }, Some(&0));
        }
        assert!(!bufs.busy());
        bufs.unregister(&ring).unwrap();
    }

    /// Buffers smaller than a page are given back without what their
    /// neighbours hold, and all of them in the end.
    #[test]
    fn trim_leaves_the_neighbours_of_small_buffers_alone() {
        let ring = Ring::new().unwrap();
        let size = whole_pages(1) / 2;
        let mut bufs = BufRing::new(&ring, 0, 8, size, 2).unwrap();
        for bid in [0, 1] {
            let p = bufs.take(bid, size).cast::<u8>();
            // SAFETY: the buffer is ours between `take` and `recycle`.
            unsafe { p.write_bytes(0xaa, size) };
        }
        for (bid, held) in [(0, 0xaa), (1, 0)] {
            bufs.recycle(bid);
            bufs.trim();
            bufs.trim();
            // SAFETY: as above; read back, nothing written.
            let max = |bid| unsafe { (*bufs.get(bid, size)).iter().max().copied() };
            assert_eq!((max(bid), max(1)), (Some(0), Some(held)));
            assert!(!bufs.busy());
        }
        bufs.unregister(&ring).unwrap();
    }
}
