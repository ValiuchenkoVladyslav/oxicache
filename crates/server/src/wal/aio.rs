//! Asynchronous log writes for the flusher: io_uring where the kernel allows
//! it, a pool of blocking writer threads where it does not (seccomp profiles
//! of container runtimes commonly refuse `io_uring_setup`, and other systems
//! have no io_uring). Either way the flusher submits any number of writes,
//! each tagged, and collects their completions in whatever order the device
//! finishes them.
//!
//! [`Wake`] lets writers rouse a flusher that is asleep in [`Io::wait`].

use std::collections::VecDeque;
use std::fs::File;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::{Condvar, Mutex};

/// A finished write: its tag and the bytes written, or the error.
pub type Done = (u64, io::Result<usize>);

pub enum Io {
    #[cfg(target_os = "linux")]
    Uring(Box<uring::Uring>),
    Pool(Pool),
}

/// Rouses the flusher. `idle` is set by the flusher just before it sleeps
/// with room to start another write; the first writer to find it set clears
/// it and notifies, so a busy flusher costs writers nothing.
pub struct Wake {
    pub idle: AtomicBool,
    how: How,
}

enum How {
    #[cfg(target_os = "linux")]
    EventFd(std::os::fd::OwnedFd),
    Pool(Arc<PoolShared>),
}

impl Wake {
    #[inline]
    pub fn poke(&self) {
        if self.idle.load(Ordering::SeqCst) && self.idle.swap(false, Ordering::SeqCst) {
            self.notify();
        }
    }

    pub fn notify(&self) {
        match &self.how {
            #[cfg(target_os = "linux")]
            How::EventFd(fd) => {
                use std::os::fd::AsRawFd;
                let one = 1u64.to_ne_bytes();
                // SAFETY: writing 8 bytes from a live buffer to our eventfd;
                // it can only fail on counter overflow, which a wakeup does
                // not need to survive.
                unsafe { libc::write(fd.as_raw_fd(), one.as_ptr().cast(), 8) };
            }
            How::Pool(p) => {
                p.ev.lock().woken = true;
                p.ev_cv.notify_one();
            }
        }
    }
}

impl Io {
    /// io_uring if it can be set up, else a thread pool; the string says
    /// which, and why not io_uring.
    pub fn new(file: &File, pool: bool) -> io::Result<(Self, Wake, String)> {
        #[cfg(target_os = "linux")]
        let why = match uring::Uring::new(file) {
            _ if pool => "thread pool".to_string(),
            Ok((u, fd)) => {
                return Ok((
                    Io::Uring(Box::new(u)),
                    Wake {
                        idle: AtomicBool::new(false),
                        how: How::EventFd(fd),
                    },
                    "io_uring".into(),
                ));
            }
            Err(e) => format!("thread pool (io_uring unavailable: {e})"),
        };
        #[cfg(not(target_os = "linux"))]
        let why = {
            let _ = pool;
            "thread pool".to_string()
        };
        let pool = Pool::new(file)?;
        let wake = Wake {
            idle: AtomicBool::new(false),
            how: How::Pool(pool.shared.clone()),
        };
        Ok((Io::Pool(pool), wake, why))
    }

    /// Start writing `len` bytes at `ptr` to file offset `off`. The memory
    /// must stay valid and unchanged until the write's completion is
    /// returned by [`wait`](Self::wait).
    pub fn submit(&mut self, tag: u64, ptr: *const u8, len: usize, off: u64) {
        match self {
            #[cfg(target_os = "linux")]
            Io::Uring(u) => u.submit(tag, ptr, len, off),
            Io::Pool(p) => p.submit(tag, ptr, len, off),
        }
    }

    /// Collect finished writes into `out`. With `block`, first sleep until
    /// at least one finishes or [`Wake::notify`] is called.
    pub fn wait(&mut self, block: bool, out: &mut Vec<Done>) -> io::Result<()> {
        match self {
            #[cfg(target_os = "linux")]
            Io::Uring(u) => u.wait(block, out),
            Io::Pool(p) => {
                p.wait(block, out);
                Ok(())
            }
        }
    }
}

#[cfg(target_os = "linux")]
mod uring {
    use std::fs::File;
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

    use io_uring::{IoUring, opcode, types};

    use super::Done;

    /// Tag of the eventfd read that a [`super::Wake`] completes.
    const WAKE: u64 = u64::MAX;
    const ENTRIES: u32 = 256;

    pub struct Uring {
        ring: IoUring,
        file: RawFd,
        efd: RawFd,
        armed: bool,
        /// Where the eventfd read lands; boxed so its address is stable.
        sink: Box<u64>,
    }

    impl Uring {
        pub fn new(file: &File) -> io::Result<(Self, OwnedFd)> {
            let ring = IoUring::new(ENTRIES)?;
            // SAFETY: plain syscall; the result is checked.
            let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
            if efd < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `efd` is a fresh descriptor that nothing else owns.
            let owned = unsafe { OwnedFd::from_raw_fd(efd) };
            Ok((
                Self {
                    ring,
                    file: file.as_raw_fd(),
                    efd,
                    armed: false,
                    sink: Box::new(0),
                },
                owned,
            ))
        }

        fn push(&mut self, e: &io_uring::squeue::Entry) {
            loop {
                // SAFETY: every buffer an entry points at outlives its
                // completion (the caller's contract for writes, `sink` for
                // the eventfd read).
                if unsafe { self.ring.submission().push(e) }.is_ok() {
                    return;
                }
                // Full: hand what is queued to the kernel to make room.
                let _ = self.ring.submit();
            }
        }

        pub fn submit(&mut self, tag: u64, ptr: *const u8, len: usize, off: u64) {
            let e = opcode::Write::new(types::Fd(self.file), ptr, len as u32)
                .offset(off)
                .build()
                .user_data(tag);
            self.push(&e);
        }

        pub fn wait(&mut self, block: bool, out: &mut Vec<Done>) -> io::Result<()> {
            if block && !self.armed {
                let e =
                    opcode::Read::new(types::Fd(self.efd), (&mut *self.sink as *mut u64).cast(), 8)
                        .build()
                        .user_data(WAKE);
                self.push(&e);
                self.armed = true;
            }
            loop {
                let r = if block {
                    self.ring.submit_and_wait(1)
                } else {
                    self.ring.submit()
                };
                match r {
                    Ok(_) => break,
                    Err(e) if e.raw_os_error() == Some(libc::EINTR) => continue,
                    // The completion queue is full: drain it below first.
                    Err(e) if e.raw_os_error() == Some(libc::EBUSY) => break,
                    Err(e) => return Err(e),
                }
            }
            for cqe in self.ring.completion() {
                if cqe.user_data() == WAKE {
                    self.armed = false;
                    continue;
                }
                let res = cqe.result();
                out.push((
                    cqe.user_data(),
                    if res < 0 {
                        Err(io::Error::from_raw_os_error(-res))
                    } else {
                        Ok(res as usize)
                    },
                ));
            }
            Ok(())
        }
    }
}

/// Blocking writes on worker threads, started on demand: a write that finds
/// no idle worker gets a new one, so the pool is as large as the most
/// writes ever in flight at once.
pub struct Pool {
    shared: Arc<PoolShared>,
    workers: Vec<std::thread::JoinHandle<()>>,
    file: Arc<File>,
}

pub struct PoolShared {
    q: Mutex<Queue>,
    q_cv: Condvar,
    ev: Mutex<Events>,
    ev_cv: Condvar,
}

#[derive(Default)]
struct Queue {
    jobs: VecDeque<Job>,
    idle: usize,
    shutdown: bool,
}

#[derive(Default)]
struct Events {
    done: Vec<Done>,
    woken: bool,
}

struct Job {
    tag: u64,
    ptr: usize,
    len: usize,
    off: u64,
}

impl Pool {
    fn new(file: &File) -> io::Result<Self> {
        Ok(Self {
            shared: Arc::new(PoolShared {
                q: Mutex::new(Queue::default()),
                q_cv: Condvar::new(),
                ev: Mutex::new(Events::default()),
                ev_cv: Condvar::new(),
            }),
            workers: Vec::new(),
            file: Arc::new(file.try_clone()?),
        })
    }

    fn submit(&mut self, tag: u64, ptr: *const u8, len: usize, off: u64) {
        let mut q = self.shared.q.lock();
        q.jobs.push_back(Job {
            tag,
            ptr: ptr as usize,
            len,
            off,
        });
        if q.idle >= q.jobs.len() {
            drop(q);
            self.shared.q_cv.notify_one();
            return;
        }
        drop(q);
        let (shared, file) = (self.shared.clone(), self.file.clone());
        match std::thread::Builder::new()
            .name("oxicache-wal-io".into())
            .spawn(move || worker(&shared, &file))
        {
            Ok(t) => self.workers.push(t),
            // The job stays queued for the workers already running.
            Err(e) => tracing::warn!(error = %e, "starting a log writer thread failed"),
        }
    }

    fn wait(&mut self, block: bool, out: &mut Vec<Done>) {
        let mut ev = self.shared.ev.lock();
        if block {
            while ev.done.is_empty() && !ev.woken {
                self.shared.ev_cv.wait(&mut ev);
            }
        }
        ev.woken = false;
        out.append(&mut ev.done);
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.shared.q.lock().shutdown = true;
        self.shared.q_cv.notify_all();
        for t in self.workers.drain(..) {
            let _ = t.join();
        }
    }
}

fn worker(shared: &PoolShared, file: &File) {
    loop {
        let job = {
            let mut q = shared.q.lock();
            loop {
                if let Some(j) = q.jobs.pop_front() {
                    break j;
                }
                if q.shutdown {
                    return;
                }
                q.idle += 1;
                shared.q_cv.wait(&mut q);
                q.idle -= 1;
            }
        };
        // SAFETY: the submitter keeps the buffer alive and unchanged until
        // this write's completion is collected.
        let buf = unsafe { std::slice::from_raw_parts(job.ptr as *const u8, job.len) };
        let res = super::write_at(file, buf, job.off).map(|()| job.len);
        shared.ev.lock().done.push((job.tag, res));
        shared.ev_cv.notify_one();
    }
}
