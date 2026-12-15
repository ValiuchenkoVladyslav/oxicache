//! The io_uring parts the worker loop ([`crate::worker`]) is built on: a
//! ring set up for one thread, and a ring of provided buffers that
//! multishot receives fill. Everything `unsafe` about buffers the kernel
//! writes into lives here.

use std::io;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use io_uring::{IoUring, cqueue, squeue, types};

/// Submission queue entries; a full queue is submitted as it goes, so this
/// only bounds the batch. The completion queue gets [`CQ_PER_SQ`] times as
/// many, since every multishot receive posts many completions per entry;
/// past that the kernel keeps them on its overflow list rather than drop
/// them. Both are small on purpose: the kernel's pages for them count
/// against the process's RSS whether used or not.
const SQ_ENTRIES: u32 = 256;
const CQ_PER_SQ: u32 = 4;

/// A completion, copied out of the ring so the queue can be released
/// before it is handled (handling it pushes new submissions).
#[derive(Clone, Copy)]
pub(crate) struct Cqe {
    pub user_data: u64,
    pub res: i32,
    pub flags: u32,
}

impl Cqe {
    /// Whether a multishot request stays armed after this completion.
    pub fn more(&self) -> bool {
        cqueue::more(self.flags)
    }

    /// The provided buffer this completion's data is in, if any.
    pub fn buffer(&self) -> Option<u16> {
        cqueue::buffer_select(self.flags)
    }
}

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

    /// Submit everything queued and wait for a completion, or until
    /// `timeout` passes.
    pub fn submit_and_wait(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        let res = match timeout {
            None => self.ring.submitter().submit_and_wait(1),
            Some(t) => {
                let ts = types::Timespec::from(t);
                let args = types::SubmitArgs::new().timespec(&ts);
                self.ring.submitter().submit_with_args(1, &args)
            }
        };
        match res {
            Err(e) if !retryable(&e) => Err(e),
            _ => Ok(()),
        }
    }

    /// Move every completion posted so far into `out`.
    pub fn completions(&mut self, out: &mut Vec<Cqe>) {
        out.extend(self.ring.completion().map(|c| Cqe {
            user_data: c.user_data(),
            res: c.result(),
            flags: c.flags(),
        }));
    }
}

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
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: `ptr` and `len` are exactly what `mmap` returned, and
        // nothing refers to the mapping any more (see `BufRing::drop`).
        unsafe { libc::munmap(self.ptr.as_ptr().cast(), self.len) };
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
/// a burst needs them.
pub(crate) struct BufRing {
    /// `count` ring entries; the shared tail is in the first one.
    entries: Mapping,
    bufs: Mapping,
    size: usize,
    mask: u16,
    /// Our copy of the tail; the kernel reads the shared one.
    tail: u16,
    group: u16,
    /// Buffers neither in the ring nor being handled; the last one
    /// recycled on top.
    free: Vec<u16>,
    /// Buffers in the ring that the kernel has not taken yet.
    queued: u16,
    /// How many to keep queued.
    target: u16,
}

impl BufRing {
    /// `count` (a power of two) buffers of `size` bytes, registered with
    /// `ring` as buffer group `group`, `initial` of them queued at first.
    pub fn new(ring: &Ring, group: u16, count: u16, size: usize, initial: u16) -> io::Result<Self> {
        assert!(count.is_power_of_two() && initial <= count);
        let page = 4096;
        let entries_len = (usize::from(count) * size_of::<RingBuf>()).next_multiple_of(page);
        let entries = Mapping::new(entries_len)?;
        let bufs = Mapping::new(usize::from(count) * size)?;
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
            mask: count - 1,
            tail: 0,
            group,
            free: (0..count).rev().collect(),
            queued: 0,
            target: initial,
        };
        r.refill();
        Ok(r)
    }

    pub fn group(&self) -> u16 {
        self.group
    }

    /// The `len` bytes a completion says the kernel put in buffer `bid`,
    /// as a raw slice: the caller must not hold it past
    /// [`recycle`](Self::recycle)`(bid)`.
    pub fn take(&mut self, bid: u16, len: usize) -> *const [u8] {
        self.queued -= 1;
        self.get(bid, len)
    }

    fn get(&self, bid: u16, len: usize) -> *const [u8] {
        assert!(bid <= self.mask && len <= self.size);
        // SAFETY: in bounds of the mapping, checked above.
        let start = unsafe { self.bufs.ptr.as_ptr().add(usize::from(bid) * self.size) };
        std::ptr::slice_from_raw_parts(start, len)
    }

    /// Buffer `bid` is free again.
    pub fn recycle(&mut self, bid: u16) {
        self.free.push(bid);
    }

    /// A receive found the ring empty: keep more queued from now on.
    pub fn starved(&mut self) {
        self.target = (self.target * 2).min(self.mask + 1);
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
