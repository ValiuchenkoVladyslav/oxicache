//! Synchronous write-ahead log: every SET and DEL is in the log, durably,
//! before its reply leaves the server, and a restart replays the log into
//! the cache.
//!
//! The log is one file, written full of zeros once when it is created and
//! then used as a ring that is only ever overwritten in place. The file never
//! grows and its blocks are already allocated and written, so a synchronous
//! write to it changes no file-system metadata: an `O_DSYNC` write is one
//! device write (plus a cache flush or FUA), with no journal commit for a new
//! size or for converting unwritten extents as an appended or `fallocate`d
//! file needs. Writes are whole, aligned 4 KiB blocks with `O_DIRECT` where
//! the file system supports it.
//!
//! **Group commit.** Writers encode their records into one of several
//! striped in-memory buffers (one per cache shard) and return; the only
//! state they share is an atomic counter handing out LSNs, so appending
//! scales with the writer threads. One flusher thread seals everything
//! appended since its last commit, writes it as one write and publishes the
//! new durable LSN once it and every earlier commit are done. Writes go
//! through `io_uring` where the kernel allows it and through a pool of
//! threads calling `pwrite` otherwise (some container runtimes forbid
//! `io_uring`). More than one commit can be in flight; how many adapts to
//! the device with no fixed limit (see `flush`). A connection answers its
//! pipelined requests only once the log is durable past the last write
//! among them ([`Wal::wait_durable`]).
//!
//! **Tail block.** A commit rarely ends on a block boundary. The next commit
//! starts by rewriting that partial block with its committed prefix
//! unchanged. Devices write a sector atomically, and a torn multi-sector
//! write leaves each sector either old or new. Both versions hold the same
//! committed prefix, so a crash during the rewrite can only lose the part
//! not yet acknowledged.
//!
//! **Space.** The ring holds the records from the superblock's `start` LSN
//! to the end of the log. A checkpoint ([`Wal::run_checkpoints`]) re-logs
//! every live entry, waits for those records to be durable, then moves
//! `start` past everything older, which frees that space for reuse. Writers
//! reserve their records' space before they touch the cache. When the ring
//! is full they wait for a checkpoint. Writers stop two cache capacities
//! short of the end: one for a checkpoint in progress, which so never waits
//! on them, and one for the checkpoint after a restart, whose replay may
//! leave the ring that full. Hence the log must be at least four times the
//! cache's capacity.
//!
//! Records are logged under the owning shard's lock, so for any key the log
//! order is the order the cache applied its writes in, and replaying any
//! contiguous stretch of the log ending at its end leaves every key at its
//! last written value, or absent, which a cache may always be.
//!
//! A failed log write stops the process: the cache has already applied the
//! write and cannot take it back, and after a failed sync it is unknown what
//! reached the device.

mod aio;
mod flush;
mod format;

use std::cell::Cell;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use tracing::{error, info, warn};

pub use format::Record;
use format::{Aligned, BLOCK, DATA_OFFSET, HEADER, Header, Superblock};

/// Bytes a checkpoint lets the log run ahead of what is durable before it
/// waits for the flusher, so re-logging a large cache does not buffer all of
/// it in memory.
const DUMP_AHEAD: u64 = 32 << 20;
/// Entries a checkpoint re-logs per hold of a shard's lock.
const DUMP_CHUNK: usize = 256;
/// Buffers above this are dropped after use rather than kept for reuse.
const KEEP_BUFFER: usize = 16 << 20;
/// Zero-filling writes when creating the file.
const FILL_CHUNK: usize = 1 << 20;

/// Where the log lives and how large it is.
#[derive(Clone, Debug)]
pub struct Config {
    pub path: PathBuf,
    /// Size of the file created when none exists. An existing file keeps
    /// its own size.
    pub size: u64,
    /// Fewest commits the flusher lets be in flight, for tests that need
    /// overlapping commits regardless of how the device behaves.
    pub(crate) min_window: usize,
    /// Write through the thread pool even where io_uring works.
    pub(crate) pool: bool,
}

impl Config {
    pub fn new(path: impl Into<PathBuf>, size: u64) -> Self {
        Self {
            path: path.into(),
            size,
            min_window: 1,
            pool: false,
        }
    }
}

/// What [`Wal::open`] found in an existing log.
#[derive(Clone, Copy, Debug, Default)]
pub struct Recovered {
    pub records: u64,
    pub bytes: u64,
}

/// Running totals, for metrics.
#[derive(Default)]
pub struct WalStats {
    /// Group commits: one write each (two when it wraps the ring).
    pub commits: AtomicU64,
    /// Record bytes made durable.
    pub bytes: AtomicU64,
    /// Zero bytes that end overlapping commits on a block boundary.
    pub padding: AtomicU64,
    pub checkpoints: AtomicU64,
    /// Commits the flusher currently lets be in flight at once.
    pub window: AtomicU64,
}

pub struct Wal {
    shared: Arc<Shared>,
    flusher: Option<std::thread::JoinHandle<()>>,
    checkpointer: Mutex<Option<std::thread::JoinHandle<()>>>,
}

/// A stripe's buffer of encoded records, on its own cache lines.
#[repr(align(128))]
struct Stripe(Mutex<Vec<u8>>);

struct Shared {
    file: File,
    data_size: u64,
    epoch: u32,
    /// Bytes kept free for a checkpoint's records: the cache's capacity,
    /// which bounds the live entries a checkpoint re-logs.
    reserve: u64,
    /// LSN of the next record. Writers take theirs from it under their
    /// stripe's lock; the flusher may round it up to a block boundary.
    next: AtomicU64,
    /// `next` plus space reserved and not yet appended.
    claimed: AtomicU64,
    /// First LSN still needed; the superblock's `start`.
    start: AtomicU64,
    stripes: Box<[Stripe]>,
    /// When the first record after the last seal was appended, in
    /// nanoseconds after `t0` (never 0), or 0 for none yet.
    first_append: AtomicU64,
    t0: Instant,
    wake: aio::Wake,
    shutdown: AtomicBool,
    /// Writers wait here when the log is full.
    space_lock: Mutex<()>,
    space: Condvar,
    /// The checkpoint thread waits here until the log is long enough.
    due_lock: Mutex<()>,
    due: Condvar,
    durable: AtomicU64,
    durable_tx: tokio::sync::watch::Sender<u64>,
    durable_lock: Mutex<()>,
    durable_cv: Condvar,
    superblock: Mutex<Superblock>,
    stats: WalStats,
}

thread_local! {
    /// End LSN of the last record this thread appended.
    static LAST: Cell<u64> = const { Cell::new(0) };
}

/// The end of the last record the calling thread appended since the last
/// call, or 0 if it appended none.
pub fn take_last() -> u64 {
    LAST.with(|l| l.replace(0))
}

/// How long a writer waiting for log space sleeps between checks.
const SPACE_POLL: Duration = Duration::from_millis(1);

impl Wal {
    /// Open the log at `config.path`, creating and zero-filling it if it
    /// does not exist, and hand every record in it to `apply`, oldest first.
    /// `reserve` is the cache's capacity in bytes; the log must hold at
    /// least four times that. Appends name one of `stripes` buffers; each
    /// should have one writer at a time (a cache shard), so that appending
    /// never contends.
    pub fn open(
        config: &Config,
        reserve: u64,
        stripes: usize,
        apply: impl FnMut(Record<'_>),
    ) -> io::Result<(Self, Recovered)> {
        if !config.path.exists() {
            create(&config.path, config.size)?;
        }
        let file = open_direct(&config.path)?;
        lock(&file).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!(
                    "{} is in use by another process: {e}",
                    config.path.display()
                ),
            )
        })?;
        let sb = read_superblock(&file)?;
        if sb.data_size != data_size_for(config.size) {
            warn!(
                path = %config.path.display(),
                size = DATA_OFFSET + sb.data_size,
                "the log file exists with a different size than configured; using it as it is (delete it to resize)"
            );
        }
        let min = 4 * reserve + 2 * BLOCK as u64;
        if sb.data_size < min {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{}: the log holds {} bytes but needs at least {min} (four times the capacity)",
                    config.path.display(),
                    sb.data_size
                ),
            ));
        }

        let (end, recovered) = replay(&file, &sb, apply)?;
        // A run keeps the log short enough for this (see `writer_limit`);
        // more means the capacity grew since.
        if end - sb.start > sb.data_size - 2 * BLOCK as u64 - reserve {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{}: the log holds {} bytes of records, too many to leave room for a checkpoint at this capacity",
                    config.path.display(),
                    end - sb.start
                ),
            ));
        }
        let epoch = sb
            .epoch
            .checked_add(1)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "log epoch exhausted"))?;
        // The new epoch is durable before any record of it is written, so
        // a later recovery can tell this run's records from a crashed run's.
        let sb = Superblock {
            seq: sb.seq + 1,
            epoch,
            ..sb
        };
        write_superblock(&file, &sb)?;
        let tail = read_tail(&file, sb.data_size, end)?;
        let (io, wake, backend) = aio::Io::new(&file, config.pool)?;
        let min_window = config.min_window.max(1);
        info!(path = %config.path.display(), writes = backend, "write-ahead log open");

        let (durable_tx, _) = tokio::sync::watch::channel(end);
        let shared = Arc::new(Shared {
            file,
            data_size: sb.data_size,
            epoch,
            reserve,
            next: AtomicU64::new(end),
            claimed: AtomicU64::new(end),
            start: AtomicU64::new(sb.start),
            stripes: (0..stripes.max(1))
                .map(|_| Stripe(Mutex::new(Vec::new())))
                .collect(),
            first_append: AtomicU64::new(0),
            t0: Instant::now(),
            wake,
            shutdown: AtomicBool::new(false),
            space_lock: Mutex::new(()),
            space: Condvar::new(),
            due_lock: Mutex::new(()),
            due: Condvar::new(),
            durable: AtomicU64::new(end),
            durable_tx,
            durable_lock: Mutex::new(()),
            durable_cv: Condvar::new(),
            superblock: Mutex::new(sb),
            stats: WalStats::default(),
        });
        shared.stats.window.store(1, Ordering::Relaxed);
        let flusher = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("oxicache-wal".into())
                .spawn(move || flush::Flusher::new(&shared, io, tail, end, min_window).run())?
        };
        Ok((
            Self {
                shared,
                flusher: Some(flusher),
                checkpointer: Mutex::new(None),
            },
            recovered,
        ))
    }

    /// Reserve log space for records totalling `bytes`, waiting for a
    /// checkpoint to free some if the log is full. Must be called before
    /// taking any shard lock, and followed by appends of exactly that size.
    pub fn reserve(&self, bytes: u64) {
        let s = &*self.shared;
        if !s.try_claim(bytes, s.writer_limit()) {
            s.request_checkpoint();
            let mut g = s.space_lock.lock();
            while !s.try_claim(bytes, s.writer_limit()) && !s.shutdown.load(Ordering::Relaxed) {
                s.space.wait_for(&mut g, SPACE_POLL);
            }
        }
        if s.claimed.load(Ordering::Relaxed) - s.start.load(Ordering::Relaxed) >= s.trigger() {
            s.request_checkpoint();
        }
    }

    /// Append one record into space already reserved, to `stripe`'s buffer.
    /// Call under the lock that orders writes to the record's key.
    #[inline]
    pub fn append(&self, stripe: usize, rec: Record<'_>) {
        let end = self.shared.append(stripe, rec);
        LAST.with(|l| l.set(end));
    }

    /// Resolve once every record up to `lsn` is durable.
    pub async fn wait_durable(&self, lsn: u64) {
        if self.shared.durable.load(Ordering::Acquire) >= lsn {
            return;
        }
        let mut rx = self.shared.durable_tx.subscribe();
        // The sender lives as long as `self`.
        let _ = rx.wait_for(|&d| d >= lsn).await;
    }

    pub fn durable_lsn(&self) -> u64 {
        self.shared.durable.load(Ordering::Acquire)
    }

    pub fn stats(&self) -> &WalStats {
        &self.shared.stats
    }

    /// Bytes of the ring in use, from the replay start to the end of the
    /// log.
    pub fn used_bytes(&self) -> u64 {
        let s = &self.shared;
        s.next
            .load(Ordering::Relaxed)
            .saturating_sub(s.start.load(Ordering::Relaxed))
    }

    pub fn size(&self) -> u64 {
        DATA_OFFSET + self.shared.data_size
    }

    /// Run checkpoints on a new thread whenever the log grows long, until
    /// this log is dropped. `dump` re-logs every live entry through the
    /// [`Checkpoint`] it is given and returns `false` if the cache it would
    /// read is gone, which ends the thread.
    pub fn run_checkpoints(
        &self,
        mut dump: impl FnMut(&Checkpoint<'_>) -> bool + Send + 'static,
    ) -> io::Result<()> {
        let shared = self.shared.clone();
        let t = std::thread::Builder::new()
            .name("oxicache-checkpoint".into())
            .spawn(move || {
                while shared.wait_due() {
                    if !shared.checkpoint(&mut dump) {
                        return;
                    }
                }
            })?;
        *self.checkpointer.lock() = Some(t);
        Ok(())
    }

    /// Run one checkpoint now, on this thread.
    pub fn checkpoint(&self, dump: impl FnMut(&Checkpoint<'_>) -> bool) -> bool {
        self.shared.checkpoint(dump)
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        let s = &self.shared;
        s.shutdown.store(true, Ordering::SeqCst);
        s.wake.notify();
        s.space.notify_all();
        s.due.notify_all();
        s.durable_cv.notify_all();
        if let Some(t) = self.flusher.take() {
            let _ = t.join();
        }
        // The checkpoint thread may itself drop the last handle to the
        // cache, and with it this log; it cannot wait for itself.
        if let Some(t) = self.checkpointer.lock().take()
            && t.thread().id() != std::thread::current().id()
        {
            let _ = t.join();
        }
    }
}

/// A checkpoint in progress, handed to the dump callback.
pub struct Checkpoint<'a> {
    shared: &'a Shared,
}

impl Checkpoint<'_> {
    /// Claim space for records totalling `bytes` out of the checkpoint's
    /// reserve. Never waits: the reserve is the cache's capacity, and a
    /// record takes no more log space than its entry takes of the capacity,
    /// so a checkpoint cannot run out unless that accounting is broken. If
    /// it is, stopping beats blocking every writer forever.
    pub fn claim(&self, bytes: u64) {
        if !self.shared.claim_hard(bytes) {
            fatal(
                "a checkpoint",
                &io::Error::other("the checkpoint outgrew the log's reserve"),
            );
        }
    }

    /// Return claimed space that went unused because its entry was gone by
    /// the time the shard was locked.
    pub fn unclaim(&self, bytes: u64) {
        self.shared.unclaim(bytes);
    }

    /// Re-log one live entry into claimed space; called under its shard's
    /// lock.
    pub fn append(&self, stripe: usize, key: &[u8], value: &[u8]) {
        self.shared.append(stripe, Record::Set(key, value));
    }

    /// Wait for the flusher if the checkpoint has run far ahead of it.
    pub fn pace(&self) {
        let next = self.shared.next.load(Ordering::Relaxed);
        if next - self.shared.durable.load(Ordering::Acquire) > DUMP_AHEAD {
            self.shared.wait_durable_blocking(next - DUMP_AHEAD / 2);
        }
    }

    /// Entries to re-log per hold of a shard's lock.
    pub const CHUNK: usize = DUMP_CHUNK;
}

impl Shared {
    /// Encode `rec` at the end of the log; returns the LSN after it.
    #[inline]
    fn append(&self, stripe: usize, rec: Record<'_>) -> u64 {
        let size = rec.size();
        let mut buf = self.stripes[stripe % self.stripes.len()].0.lock();
        // Taken under the stripe's lock: once the flusher has read `next`
        // and then held every stripe's lock, each record below it is whole.
        let lsn = self.next.fetch_add(size, Ordering::SeqCst);
        debug_assert!(
            lsn + size <= self.claimed.load(Ordering::Relaxed),
            "append without a reservation"
        );
        rec.encode(lsn, self.epoch, &mut buf);
        drop(buf);
        // Only the first writer after a seal reads the clock.
        if self.first_append.load(Ordering::Relaxed) == 0 {
            let now = self.t0.elapsed().as_nanos() as u64 | 1;
            let _ =
                self.first_append
                    .compare_exchange(0, now, Ordering::Relaxed, Ordering::Relaxed);
        }
        self.wake.poke();
        lsn + size
    }

    /// The highest LSN any byte may reach: a ring's length after the block
    /// holding `start`, less the block the flusher may pad into.
    fn hard_limit(&self) -> u64 {
        let start = self.start.load(Ordering::Acquire);
        start - start % BLOCK as u64 + self.data_size - BLOCK as u64
    }

    /// Writers' limit: the hard limit less room for two checkpoints' worth
    /// of records. One is for the checkpoint running now. The other is for
    /// the first checkpoint after a restart, should the process stop while
    /// this one runs: replay then starts from the old start, and the next
    /// checkpoint needs room on top of a log that already holds the cut-off
    /// one's records.
    fn writer_limit(&self) -> u64 {
        self.hard_limit() - 2 * self.reserve
    }

    /// Add `bytes` to `claimed` if that stays within `limit`.
    fn try_claim(&self, bytes: u64, limit: u64) -> bool {
        let mut c = self.claimed.load(Ordering::Relaxed);
        loop {
            if c + bytes > limit {
                return false;
            }
            match self.claimed.compare_exchange_weak(
                c,
                c + bytes,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(now) => c = now,
            }
        }
    }

    /// Claim against the hard limit: for the checkpoint and the flusher's
    /// padding, which may use the writers' reserve.
    fn claim_hard(&self, bytes: u64) -> bool {
        self.try_claim(bytes, self.hard_limit())
    }

    fn unclaim(&self, bytes: u64) {
        if bytes > 0 {
            self.claimed.fetch_sub(bytes, Ordering::AcqRel);
            self.space.notify_all();
        }
    }

    /// Log length at which a checkpoint starts: a capacity's worth of
    /// writes before writers would have to wait for one, so they rarely do.
    fn trigger(&self) -> u64 {
        self.data_size - 2 * BLOCK as u64 - 3 * self.reserve
    }

    fn request_checkpoint(&self) {
        self.due.notify_one();
    }

    fn wait_due(&self) -> bool {
        let mut g = self.due_lock.lock();
        loop {
            if self.shutdown.load(Ordering::SeqCst) {
                return false;
            }
            let used = self.claimed.load(Ordering::Relaxed) - self.start.load(Ordering::Relaxed);
            if used >= self.trigger() {
                return true;
            }
            // Timed, so a request that lands between the check and the wait
            // is late by one period at most.
            self.due.wait_for(&mut g, Duration::from_millis(100));
        }
    }

    fn checkpoint(&self, mut dump: impl FnMut(&Checkpoint<'_>) -> bool) -> bool {
        // `next` is always the end of a record or of padding: a place
        // replay can start.
        let start = self.next.load(Ordering::SeqCst);
        if !dump(&Checkpoint { shared: self }) {
            return false;
        }
        let end = self.next.load(Ordering::SeqCst);
        self.wait_durable_blocking(end);
        if self.shutdown.load(Ordering::SeqCst) {
            return false;
        }
        let sb = {
            let mut sb = self.superblock.lock();
            *sb = Superblock {
                seq: sb.seq + 1,
                start,
                ..*sb
            };
            *sb
        };
        if let Err(e) = write_superblock(&self.file, &sb) {
            fatal("writing the log superblock", &e);
        }
        self.start.store(start, Ordering::Release);
        self.space.notify_all();
        self.stats.checkpoints.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// When the first record since the last call was appended.
    fn take_first_append(&self) -> Option<Instant> {
        match self.first_append.swap(0, Ordering::Relaxed) {
            0 => None,
            n => Some(self.t0 + Duration::from_nanos(n)),
        }
    }

    fn publish_durable(&self, lsn: u64) {
        self.durable.store(lsn, Ordering::Release);
        self.durable_tx.send_replace(lsn);
        let _g = self.durable_lock.lock();
        self.durable_cv.notify_all();
    }

    fn wait_durable_blocking(&self, lsn: u64) {
        let mut g = self.durable_lock.lock();
        while self.durable.load(Ordering::Acquire) < lsn {
            if self.shutdown.load(Ordering::SeqCst) {
                return;
            }
            self.durable_cv.wait_for(&mut g, Duration::from_millis(100));
        }
    }
}

fn fatal(what: &str, e: &io::Error) -> ! {
    error!(error = %e, "{what} failed; stopping, since acknowledged writes may not be durable");
    std::process::abort();
}

/// Data area size for a file of `size` bytes.
fn data_size_for(size: u64) -> u64 {
    size.saturating_sub(DATA_OFFSET) / BLOCK as u64 * BLOCK as u64
}

/// Create the log file: written full of zeros (allocated and initialised,
/// not sparse or merely `fallocate`d), synced, then renamed into place so a
/// crash midway leaves no half-made log behind.
fn create(path: &Path, size: u64) -> io::Result<()> {
    let data_size = data_size_for(size);
    if data_size == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the log size leaves no room for records",
        ));
    }
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    info!(path = %path.display(), size = DATA_OFFSET + data_size, "creating the write-ahead log");
    {
        let _ = std::fs::remove_file(&tmp);
        OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        let file = open_direct(&tmp)?;
        let mut zeros = Aligned::zeroed(FILL_CHUNK);
        let zeros = zeros.as_mut();
        let total = DATA_OFFSET + data_size;
        let mut at = 0;
        while at < total {
            let n = (total - at).min(FILL_CHUNK as u64) as usize;
            write_at(&file, &zeros[..n], at)?;
            at += n as u64;
        }
        write_superblock(
            &file,
            &Superblock {
                seq: 0,
                epoch: 0,
                start: 0,
                data_size,
            },
        )?;
        file.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    File::open(dir)?.sync_all()
}

/// Open for synchronous writes (`O_DSYNC`), bypassing the page cache
/// where the file system allows it (tmpfs, for one, does not).
#[cfg(unix)]
fn open_direct(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    let open = |flags| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(flags)
            .open(path)
    };
    #[cfg(target_os = "linux")]
    match open(libc::O_DSYNC | libc::O_DIRECT) {
        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
            warn!(path = %path.display(), "O_DIRECT is not supported here; the log goes through the page cache");
        }
        r => return r,
    }
    open(libc::O_DSYNC)
}

/// Take an exclusive lock on the log for as long as the file is open.
#[cfg(unix)]
fn lock(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: plain syscall on a valid descriptor.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(unix))]
fn lock(_: &File) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn write_at(file: &File, b: &[u8], off: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::write_all_at(file, b, off)
}

#[cfg(unix)]
fn read_at(file: &File, b: &mut [u8], off: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, b, off)
}

/// Elsewhere there is no `O_DSYNC`: every write is followed by a sync.
#[cfg(not(unix))]
fn open_direct(path: &Path) -> io::Result<File> {
    OpenOptions::new().read(true).write(true).open(path)
}

#[cfg(windows)]
fn write_at(file: &File, mut b: &[u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !b.is_empty() {
        let n = file.seek_write(b, off)?;
        b = &b[n..];
        off += n as u64;
    }
    file.sync_data()
}

#[cfg(windows)]
fn read_at(file: &File, mut b: &mut [u8], mut off: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !b.is_empty() {
        match file.seek_read(b, off)? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n => {
                b = &mut b[n..];
                off += n as u64;
            }
        }
    }
    Ok(())
}

fn read_superblock(file: &File) -> io::Result<Superblock> {
    let mut b = Aligned::zeroed(2 * BLOCK);
    read_at(file, b.as_mut(), 0)?;
    let b = b.as_mut();
    let sb = [&b[..BLOCK], &b[BLOCK..]]
        .into_iter()
        .filter_map(Superblock::decode)
        .max_by_key(|s| s.seq)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "not an oxicache log file (no valid superblock)",
            )
        })?;
    let len = file.metadata()?.len();
    if len < DATA_OFFSET + sb.data_size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "the log file is {len} bytes, shorter than its superblock says ({})",
                DATA_OFFSET + sb.data_size
            ),
        ));
    }
    Ok(sb)
}

fn write_superblock(file: &File, sb: &Superblock) -> io::Result<()> {
    let mut b = Aligned::zeroed(BLOCK);
    sb.encode(b.as_mut());
    write_at(file, b.as_mut(), sb.slot())
}

fn read_ring(file: &File, data_size: u64, lsn: u64, b: &mut [u8]) -> io::Result<()> {
    let pos = lsn % data_size;
    let first = (b.len() as u64).min(data_size - pos) as usize;
    read_at(file, &mut b[..first], DATA_OFFSET + pos)?;
    if first < b.len() {
        read_at(file, &mut b[first..], DATA_OFFSET)?;
    }
    Ok(())
}

/// The committed bytes of the block holding `end`, which the first write
/// will rewrite.
fn read_tail(file: &File, data_size: u64, end: u64) -> io::Result<Vec<u8>> {
    let keep = (end % BLOCK as u64) as usize;
    let mut b = Aligned::zeroed(BLOCK);
    read_ring(file, data_size, end - keep as u64, b.as_mut())?;
    Ok(b.as_mut()[..keep].to_vec())
}

/// Hand every valid record from the superblock's `start` on to `apply`,
/// and return the LSN after the last one.
fn replay(
    file: &File,
    sb: &Superblock,
    mut apply: impl FnMut(Record<'_>),
) -> io::Result<(u64, Recovered)> {
    // Read through a window much larger than a block. The file is opened
    // with O_DIRECT, so the window is aligned and starts on a block.
    const WINDOW: usize = 8 << 20;
    let max = sb.data_size - BLOCK as u64;
    let mut win = Aligned::default();
    let mut win_start = 0u64;
    let mut win_len = 0usize;
    let mut payload = Vec::new();
    let mut read = |lsn: u64, out: &mut [u8]| -> io::Result<()> {
        if lsn < win_start || lsn + out.len() as u64 > win_start + win_len as u64 {
            win_start = lsn - lsn % BLOCK as u64;
            let need = (lsn - win_start) as usize + out.len();
            win_len = need
                .max(WINDOW)
                .next_multiple_of(BLOCK)
                .min(sb.data_size as usize);
            win.reserve(win_len);
            read_ring(file, sb.data_size, win_start, &mut win.as_mut()[..win_len])?;
        }
        let at = (lsn - win_start) as usize;
        out.copy_from_slice(&win.as_mut()[at..at + out.len()]);
        Ok(())
    };

    // A record that is not valid where one could start ends the log if it
    // is on a block boundary. Mid-block, it may be the zeros that end an
    // overlapping commit on a block boundary (see `flush`), so the log may
    // go on at the next block. It may also be a commit that was torn and
    // never acknowledged, followed by commits that finished, also never
    // acknowledged (a write is acknowledged only once everything before it
    // is durable); replaying those is harmless, as each is newer than
    // every acknowledged write to its key.
    let mut pos = sb.start;
    let mut end = pos;
    let mut epoch = 0;
    let mut recovered = Recovered::default();
    while pos + HEADER as u64 - sb.start <= max {
        let mut raw = [0; HEADER];
        read(pos, &mut raw)?;
        let h = Header::parse(&raw);
        let size = HEADER as u64 + h.len as u64;
        // Records of an earlier lap name an LSN `data_size` lower; a crashed
        // run's leftovers an epoch lower than records written after them.
        let rec = if h.lsn == pos
            && (epoch..=sb.epoch).contains(&h.epoch)
            && pos + size - sb.start <= max
        {
            payload.resize(h.len as usize, 0);
            read(pos + HEADER as u64, &mut payload)?;
            h.decode(&raw, &payload)
        } else {
            None
        };
        let Some(rec) = rec else {
            if pos.is_multiple_of(BLOCK as u64) {
                break;
            }
            pos = pos.next_multiple_of(BLOCK as u64);
            continue;
        };
        apply(rec);
        epoch = h.epoch;
        pos += size;
        end = pos;
        recovered.records += 1;
        recovered.bytes += size;
    }
    Ok((end, recovered))
}

#[cfg(test)]
mod tests;
