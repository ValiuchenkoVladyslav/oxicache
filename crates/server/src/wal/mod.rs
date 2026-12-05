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
//! **Group commit.** Writers append encoded records to an in-memory buffer
//! under a mutex and return; one flusher thread takes everything appended
//! since its last write, writes it with one `pwrite` and publishes the new
//! durable LSN. Writes that arrive while a write is in flight go out
//! together in the next one, so the commit rate adapts to the device's sync
//! latency. A connection answers its pipelined requests only once the log
//! is durable past the last write among them ([`Wal::wait_durable`]).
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
//! is full they wait for a checkpoint, and the checkpoint always has a
//! reserve the size of the cache's capacity for itself, so it never waits on
//! them.
//!
//! Records are logged under the owning shard's lock, so for any key the log
//! order is the order the cache applied its writes in, and replaying any
//! contiguous stretch of the log ending at its end leaves every key at its
//! last written value, or absent, which a cache may always be.
//!
//! A failed log write stops the process: the cache has already applied the
//! write and cannot take it back, and after a failed sync it is unknown what
//! reached the device.

mod format;

use std::cell::Cell;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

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
    /// Group commits: one `pwrite` (two when it wraps the ring) each.
    pub commits: AtomicU64,
    /// Record bytes made durable.
    pub bytes: AtomicU64,
    pub checkpoints: AtomicU64,
}

pub struct Wal {
    shared: Arc<Shared>,
    flusher: Option<std::thread::JoinHandle<()>>,
    checkpointer: Mutex<Option<std::thread::JoinHandle<()>>>,
}

struct Shared {
    file: File,
    data_size: u64,
    epoch: u32,
    /// Bytes kept free for a checkpoint's records: the cache's capacity,
    /// which bounds the live entries a checkpoint re-logs.
    reserve: u64,
    log: Mutex<Log>,
    /// Flusher waits here for records.
    work: Condvar,
    /// Writers wait here for space.
    space: Condvar,
    /// The checkpoint thread waits here until the log is long enough.
    due: Condvar,
    durable: AtomicU64,
    durable_tx: tokio::sync::watch::Sender<u64>,
    durable_lock: Mutex<()>,
    durable_cv: Condvar,
    superblock: Mutex<Superblock>,
    stats: WalStats,
}

struct Log {
    /// LSN of the next record.
    next: u64,
    /// `next` plus space reserved by writers that have not appended yet.
    claimed: u64,
    /// First LSN still needed; the superblock's `start`.
    start: u64,
    /// Encoded records not yet handed to the flusher.
    pending: Vec<u8>,
    shutdown: bool,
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

impl Wal {
    /// Open the log at `config.path`, creating and zero-filling it if it
    /// does not exist, and hand every record in it to `apply`, oldest first.
    /// `reserve` is the cache's capacity in bytes; the log must hold at
    /// least three times that.
    pub fn open(
        config: &Config,
        reserve: u64,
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
        let min = 3 * reserve + BLOCK as u64;
        if sb.data_size < min {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{}: the log holds {} bytes but needs at least {min} (three times the capacity)",
                    config.path.display(),
                    sb.data_size
                ),
            ));
        }

        let (end, recovered) = replay(&file, &sb, apply)?;
        if end - sb.start > sb.data_size - BLOCK as u64 - reserve {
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

        let (durable_tx, _) = tokio::sync::watch::channel(end);
        let shared = Arc::new(Shared {
            file,
            data_size: sb.data_size,
            epoch,
            reserve,
            log: Mutex::new(Log {
                next: end,
                claimed: end,
                start: sb.start,
                pending: Vec::new(),
                shutdown: false,
            }),
            work: Condvar::new(),
            space: Condvar::new(),
            due: Condvar::new(),
            durable: AtomicU64::new(end),
            durable_tx,
            durable_lock: Mutex::new(()),
            durable_cv: Condvar::new(),
            superblock: Mutex::new(sb),
            stats: WalStats::default(),
        });
        let flusher = {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("oxicache-wal".into())
                .spawn(move || shared.flush_loop(tail, end))?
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
        let mut log = s.log.lock();
        while log.claimed + bytes > s.limit(&log) && !log.shutdown {
            s.due.notify_one();
            s.space.wait(&mut log);
        }
        log.claimed += bytes;
        if log.claimed - log.start >= s.trigger() {
            s.due.notify_one();
        }
    }

    /// Append one record into space already reserved.
    pub fn append(&self, rec: Record<'_>) {
        let end = self.shared.append(rec);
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
        let log = self.shared.log.lock();
        log.next - log.start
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
        self.shared.log.lock().shutdown = true;
        self.shared.work.notify_all();
        self.shared.space.notify_all();
        self.shared.due.notify_all();
        self.shared.durable_cv.notify_all();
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
        let s = self.shared;
        let mut log = s.log.lock();
        if log.claimed + bytes > log.start + s.data_size - BLOCK as u64 {
            drop(log);
            fatal(
                "a checkpoint",
                &io::Error::other("the checkpoint outgrew the log's reserve"),
            );
        }
        log.claimed += bytes;
    }

    /// Return claimed space that went unused because its entry was gone by
    /// the time the shard was locked.
    pub fn unclaim(&self, bytes: u64) {
        if bytes > 0 {
            self.shared.log.lock().claimed -= bytes;
        }
    }

    /// Re-log one live entry into claimed space; called under its shard's
    /// lock.
    pub fn append(&self, key: &[u8], value: &[u8]) {
        self.shared.append(Record::Set(key, value));
    }

    /// Wait for the flusher if the checkpoint has run far ahead of it.
    pub fn pace(&self) {
        let next = self.shared.log.lock().next;
        if next - self.shared.durable.load(Ordering::Acquire) > DUMP_AHEAD {
            self.shared.wait_durable_blocking(next - DUMP_AHEAD / 2);
        }
    }

    /// Entries to re-log per hold of a shard's lock.
    pub const CHUNK: usize = DUMP_CHUNK;
}

impl Shared {
    /// Encode `rec` at the end of the log; returns the LSN after it.
    fn append(&self, rec: Record<'_>) -> u64 {
        let mut log = self.log.lock();
        let lsn = log.next;
        let wake = log.pending.is_empty();
        rec.encode(lsn, self.epoch, &mut log.pending);
        log.next += rec.size();
        debug_assert!(log.next <= log.claimed, "append without a reservation");
        let end = log.next;
        drop(log);
        // The flusher only sleeps with nothing pending.
        if wake {
            self.work.notify_one();
        }
        end
    }

    /// Highest `claimed` writers may reach: the ring less one block (the
    /// flusher pads the last block it writes with zeros) and the
    /// checkpoint's reserve.
    fn limit(&self, log: &Log) -> u64 {
        log.start + self.data_size - BLOCK as u64 - self.reserve
    }

    /// Log length at which a checkpoint starts: early enough that the
    /// checkpoint's own records still fit under writers' limit afterwards.
    fn trigger(&self) -> u64 {
        self.data_size - BLOCK as u64 - 2 * self.reserve
    }

    fn wait_due(&self) -> bool {
        let mut log = self.log.lock();
        loop {
            if log.shutdown {
                return false;
            }
            if log.claimed - log.start >= self.trigger() {
                return true;
            }
            self.due.wait(&mut log);
        }
    }

    fn checkpoint(&self, mut dump: impl FnMut(&Checkpoint<'_>) -> bool) -> bool {
        let start = self.log.lock().next;
        if !dump(&Checkpoint { shared: self }) {
            return false;
        }
        let end = self.log.lock().next;
        self.wait_durable_blocking(end);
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
        self.log.lock().start = start;
        self.space.notify_all();
        self.stats.checkpoints.fetch_add(1, Ordering::Relaxed);
        true
    }

    fn wait_durable_blocking(&self, lsn: u64) {
        let mut g = self.durable_lock.lock();
        while self.durable.load(Ordering::Acquire) < lsn {
            if self.log.lock().shutdown {
                return;
            }
            self.durable_cv.wait(&mut g);
        }
    }

    /// The flusher: write whatever is pending, publish it as durable,
    /// repeat. `tail` holds the bytes of the partial block before
    /// `flushed`, which every write starts by rewriting.
    fn flush_loop(&self, mut tail: Vec<u8>, mut flushed: u64) {
        let mut batch = Vec::new();
        let mut buf = Aligned::default();
        loop {
            {
                let mut log = self.log.lock();
                while log.pending.is_empty() {
                    if log.shutdown {
                        return;
                    }
                    self.work.wait(&mut log);
                }
                std::mem::swap(&mut batch, &mut log.pending);
            }
            debug_assert_eq!(tail.len() as u64, flushed % BLOCK as u64);
            let first = flushed - tail.len() as u64;
            let len = tail.len() + batch.len();
            let padded = len.next_multiple_of(BLOCK);
            buf.reserve(padded);
            let b = &mut buf.as_mut()[..padded];
            b[..tail.len()].copy_from_slice(&tail);
            b[tail.len()..len].copy_from_slice(&batch);
            b[len..].fill(0);
            if let Err(e) = write_ring(&self.file, self.data_size, first, b) {
                fatal("writing the log", &e);
            }
            flushed += batch.len() as u64;
            tail.clear();
            tail.extend_from_slice(&b[len - (flushed % BLOCK as u64) as usize..len]);
            self.stats.commits.fetch_add(1, Ordering::Relaxed);
            self.stats
                .bytes
                .fetch_add(batch.len() as u64, Ordering::Relaxed);
            if batch.capacity() > KEEP_BUFFER {
                batch = Vec::new();
            } else {
                batch.clear();
            }
            if padded > KEEP_BUFFER {
                buf = Aligned::default();
            }

            self.durable.store(flushed, Ordering::Release);
            self.durable_tx.send_replace(flushed);
            let _g = self.durable_lock.lock();
            self.durable_cv.notify_all();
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

/// Write `b` (whole blocks) at ring position `lsn`, in two pieces if it
/// wraps past the end of the data area.
fn write_ring(file: &File, data_size: u64, lsn: u64, b: &[u8]) -> io::Result<()> {
    let pos = lsn % data_size;
    let first = (b.len() as u64).min(data_size - pos) as usize;
    write_at(file, &b[..first], DATA_OFFSET + pos)?;
    if first < b.len() {
        write_at(file, &b[first..], DATA_OFFSET)?;
    }
    Ok(())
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

    let mut pos = sb.start;
    let mut epoch = 0;
    let mut recovered = Recovered::default();
    loop {
        if pos + HEADER as u64 - sb.start > max {
            break;
        }
        let mut raw = [0; HEADER];
        read(pos, &mut raw)?;
        let h = Header::parse(&raw);
        let size = HEADER as u64 + h.len as u64;
        if h.lsn != pos || h.epoch < epoch || h.epoch > sb.epoch || pos + size - sb.start > max {
            break;
        }
        payload.resize(h.len as usize, 0);
        read(pos + HEADER as u64, &mut payload)?;
        let Some(rec) = h.decode(&raw, &payload) else {
            break;
        };
        apply(rec);
        epoch = h.epoch;
        pos += size;
        recovered.records += 1;
        recovered.bytes += size;
    }
    Ok((pos, recovered))
}

#[cfg(test)]
mod tests;
