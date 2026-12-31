//! Writing a cache to a file at shutdown and filling one from it at
//! startup: [`Cache::save`] and [`Cache::load`], at a [`Snapshot`]. Both
//! have the cache to themselves, so nothing here runs, or costs anything,
//! while one is serving.
//!
//! The file may be on tmpfs, where its pages are memory as the cache's
//! are, so each side gives memory up as fast as the other takes it.
//! Saving goes over the slab in address order, a unit at a time
//! ([`Sweep`]), and gives each back once its entries are written; in queue
//! order next to every unit would keep some entry until the end. Loading
//! punches out of the file what it has read. A record is smaller than its
//! entry, so neither ever takes more than the cache's capacity, but for a
//! unit and two [`CHUNK`]s per thread (of which there are few where the unit
//! counts, see [`Cache::save_to`]). That is a few MiB whatever the
//! capacity, which `tests/snapshot_memory.rs` holds both to: a server is
//! given little more memory than its cache.
//!
//! Address order loses the queues' order, so each record says how far from
//! its queue's front it was, and [`Shard::arrange`] sorts the queues by
//! that, to within a 64th of their length, once all is loaded.
//!
//! The file is a page with a [`FileHeader`], the time and a [note](Cache::save)
//! of the caller's, then chunks: a CRC-32 of the rest of the
//! chunk, a length, and that many bytes of records. A record is 16 bytes
//! (see [`Record`]), the key and the value. One longer than [`CHUNK`] has a
//! chunk to itself. Each starts on a [`PAGE`]. All in little endian. A chunk
//! that does not match its CRC is left out whole, before any of it is in the
//! cache.
//!
//! A chunk of several records is LZ4-compressed, but on tmpfs, if that makes
//! it [enough](WORTH) smaller; its length then has [`PACKED`] set. Records of
//! small values have a lot in common that no client could compress away one
//! value at a time.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, ErrorKind};
use std::ops::Range;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use crc32fast::Hasher as Crc;
use lz4_flex::block;

use super::*;
use crate::slab::sweep::Sweep;
use crate::{Cache, TTL_BITS, clock, epoch, heap};

const MAGIC: u64 = u64::from_le_bytes(*b"oxicach3");
/// Most bytes of records a chunk of several has, and what one read or
/// write of a longer record moves. Each thread that saves or loads has two
/// of them in memory besides the cache, so they are small.
const CHUNK: usize = 256 << 10;
/// Chunks start on a multiple of this: on tmpfs a page of the file is given
/// back once all of it is read, and chunks that share none (but where the
/// kernel's are larger, see [`Pages`]) need not wait for each other.
const PAGE: u64 = 4096;
/// Bytes before a chunk's records: the CRC of all after it, and their
/// length.
const HEAD: usize = CRC + 8;
const CRC: usize = 4;
/// Bytes of a record before its key.
const RECORD: usize = 16;
/// In a chunk's length: its records are compressed, and what they come to
/// is not said, but is at most [`CHUNK`].
const PACKED: u64 = 1 << 63;
/// A chunk is written compressed if that saves one byte in this many.
const WORTH: usize = 8;
/// Chunks a thread writes as they are after one that was not worth
/// compressing, before it tries again: the next are most likely alike.
const RETRY: usize = 7;
/// Threads that save or load, at most, for what each has in memory besides
/// the cache.
const MAX_THREADS: usize = 8;
/// One thread per this much capacity, so that small caches keep to theirs.
const PER_THREAD: usize = 64 << 20;

/// Added to the count of an entry that is being saved, which tells the
/// sweep the cache's entries from whatever else lives in the slab. Below
/// what [`Entry::clone`] takes for an overflow.
const SAVING: u32 = 1 << 30;
/// One save at a time in the process: the sweep takes every entry marked.
static SAVES: Mutex<()> = Mutex::new(());

/// Low bits of [`Record::when`] that take the place of a queue slot's: the
/// queue (0 or 1), the hit flags, and [`ADMITTED_ONCE`]. The rank is in the
/// rest of the slot's bits.
const IN_FREQUENT: u64 = 1;
const FLAGS_SHIFT: u32 = 1;
const ONCE: u64 = 8;
const RANK_MASK: u64 = SLOT_MASK & !15;

/// The longest note a snapshot is kept with: what is left of the first page.
pub const MAX_NOTE: usize = PAGE as usize - NOTE_AT - 4 - CRC;
/// Where that is: its length, the note, and the CRC of both.
const NOTE_AT: usize = FILE_HEADER + STAMP;

/// What [`Cache::save`] wrote.
#[derive(Clone, Copy, Debug)]
pub struct Saved {
    pub entries: u64,
    /// The file's length.
    pub bytes: u64,
}

/// What [`Cache::load`] read.
#[derive(Clone, Copy, Debug)]
pub struct Loaded {
    pub entries: usize,
    /// Entries in the file that there was no room for.
    pub left_out: usize,
    /// Parts of the file, of 256 KiB or one larger entry, that were damaged,
    /// and whose entries were left out besides.
    pub damaged: usize,
}

struct FileHeader {
    /// Where the last chunk ends.
    end: u64,
    /// Wall clock less the clock deadlines are kept on, in milliseconds: a
    /// deadline means the same moment after a reboot, or on another host,
    /// unless the wall clock was set back (see [`Cache::load`]).
    wall: i64,
    /// What the entries were charged.
    cost: u64,
    /// RECENT's target, in 65536ths of the capacity: what the policy had
    /// learned, without which it would evict the wrong queue at first.
    target: u64,
    /// How many entries there are.
    entries: u64,
}

/// The magic number, the fields, and the CRC of both.
const FILE_HEADER: usize = 6 * 8 + CRC;

/// Have the last [`CRC`] bytes of `b` be the CRC of those before.
fn seal(b: &mut [u8]) {
    let (data, crc) = b.split_at_mut(b.len() - CRC);
    crc.copy_from_slice(&crc32fast::hash(data).to_le_bytes());
}

/// Fail unless `ok`: what was read is as it was written.
fn sound(ok: bool) -> io::Result<()> {
    if ok { Ok(()) } else { Err(malformed()) }
}

const STAMP: usize = 8 + CRC;

/// The wall clock at the save, in milliseconds, and its CRC: behind the
/// header, in what is left of its page.
fn stamp(saved: i64) -> [u8; STAMP] {
    let mut b = [0; STAMP];
    b[..8].copy_from_slice(&saved.to_le_bytes());
    seal(&mut b);
    b
}

/// When `file` was saved, by the wall clock of the server that did: in
/// milliseconds.
fn saved_at(file: &File) -> io::Result<i64> {
    let mut b = [0; STAMP];
    file.read_exact_at(&mut b, FILE_HEADER as u64)?;
    let saved = i64::from_le_bytes(b[..8].try_into().unwrap());
    sound(b == stamp(saved))?;
    Ok(saved)
}

/// The note that the snapshot in `file` was [saved](Cache::save) with.
pub fn note(file: &File) -> io::Result<Vec<u8>> {
    let mut b = vec![0; PAGE as usize - NOTE_AT];
    file.read_exact_at(&mut b, NOTE_AT as u64)?;
    let len = u32::from_le_bytes(b[..4].try_into().unwrap()) as usize;
    sound(len <= MAX_NOTE)?;
    let crc = crc32fast::hash(&b[..4 + len]).to_le_bytes();
    sound(b[4 + len..][..CRC] == crc)?;
    b.truncate(4 + len);
    b.drain(..4);
    Ok(b)
}

impl FileHeader {
    fn encode(&self) -> [u8; FILE_HEADER] {
        let mut b = [0; FILE_HEADER];
        let words = [
            MAGIC,
            self.end,
            self.wall as u64,
            self.cost,
            self.target,
            self.entries,
        ];
        for (to, w) in b.as_chunks_mut::<8>().0.iter_mut().zip(words) {
            *to = w.to_le_bytes();
        }
        seal(&mut b);
        b
    }

    fn read(file: &File) -> io::Result<Self> {
        let mut b = [0; FILE_HEADER];
        file.read_exact_at(&mut b, 0)?;
        let (words, crc) = b.split_at(FILE_HEADER - CRC);
        let word = |i: usize| u64::from_le_bytes(words[i * 8..][..8].try_into().unwrap());
        sound(word(0) == MAGIC && crc32fast::hash(words).to_le_bytes() == crc)?;
        Ok(Self {
            end: word(1),
            wall: word(2) as i64,
            cost: word(3),
            target: word(4),
            entries: word(5),
        })
    }
}

/// The fixed part of an entry in the file.
struct Record {
    /// [`Header::when`]: the deadline, above the rank and the bits below it.
    when: u64,
    /// [`Header::klen`]: the early refresh code above the key's length.
    klen: u32,
    vlen: u32,
}

impl Record {
    /// Of `e`, whose value is `vlen` bytes long: a counter's is not of the
    /// length its header has.
    fn of(e: &Entry, vlen: usize) -> Self {
        let h = e.header();
        let mut low = u64::from(h.flags.load(Relaxed) & (REFERENCED | HALF)) << FLAGS_SHIFT;
        if e.queue() == FREQUENT {
            low |= IN_FREQUENT;
        }
        if e.stage() & ADMITTED_ONCE != 0 {
            low |= ONCE;
        }
        Self {
            when: e.deadline() << SLOT_BITS | e.slot() & RANK_MASK | low,
            klen: h.klen,
            vlen: vlen as u32,
        }
    }

    fn encode(&self) -> [u8; RECORD] {
        let mut b = [0; RECORD];
        b[..8].copy_from_slice(&self.when.to_le_bytes());
        b[8..12].copy_from_slice(&self.klen.to_le_bytes());
        b[12..].copy_from_slice(&self.vlen.to_le_bytes());
        b
    }

    fn decode(b: &[u8; RECORD]) -> Self {
        Self {
            when: u64::from_le_bytes(b[..8].try_into().unwrap()),
            klen: u32::from_le_bytes(b[8..12].try_into().unwrap()),
            vlen: u32::from_le_bytes(b[12..].try_into().unwrap()),
        }
    }

    fn key_len(&self) -> usize {
        self.klen as usize & MAX_KEY
    }

    fn early(&self) -> u8 {
        (self.klen >> KEY_BITS) as u8
    }

    fn rank(&self) -> u64 {
        self.when & RANK_MASK
    }

    /// The deadline on this process's clock, which is `shift` milliseconds
    /// from the saving one's. One that has passed stays a deadline: the
    /// entry is found expired like any other.
    fn deadline(&self, shift: i64) -> u64 {
        match self.when >> SLOT_BITS {
            0 => 0,
            d => (d as i64)
                .saturating_add(shift)
                .clamp(1, MAX_DEADLINE as i64) as u64,
        }
    }

    /// Give `e`, new and not shared yet, its place in the policy.
    fn restore(&self, e: &Entry) {
        let flags = (self.when >> FLAGS_SHIFT) as u8 & (REFERENCED | HALF);
        e.flags().store(flags, Relaxed);
        let once = self.when & ONCE != 0;
        e.set_stage(if once { ADMITTED_ONCE } else { 0 });
        let frequent = self.when & IN_FREQUENT != 0;
        e.set_queue(if frequent { FREQUENT } else { RECENT });
        e.set_slot(self.rank());
    }
}

#[cold]
fn malformed() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "the snapshot is damaged")
}

/// `t` in milliseconds since 1970.
fn millis(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn threads(capacity: usize) -> usize {
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    cpus.min(MAX_THREADS).min(capacity / PER_THREAD + 1)
}

/// Have the kernel read well ahead in `file`, which is read through, by
/// several threads a [`CHUNK`] each. A hint.
fn read_ahead(file: &File) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: plain syscall on a file we own.
        unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_SEQUENTIAL) };
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;
}

/// Whether what is written to `file` stays in memory: it is on tmpfs.
fn in_memory(file: &File) -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let mut s = MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: a file we own, and room for the struct, which is written
        // if the call succeeds.
        unsafe {
            libc::fstatfs(file.as_raw_fd(), s.as_mut_ptr()) == 0
                && s.assume_init().f_type == libc::TMPFS_MAGIC
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        false
    }
}

/// Run `work` on `n` threads and return what each did. They share what there is
/// to do, so where the system lets no more be started it is done by those there
/// are, or by this one.
fn on_threads<R: Send>(n: usize, work: impl Fn() -> R + Sync) -> Vec<R> {
    std::thread::scope(|s| {
        let start = |_| std::thread::Builder::new().spawn_scoped(s, &work).ok();
        let running: Vec<_> = (0..n).map_while(start).collect();
        if running.is_empty() {
            return vec![work()];
        }
        running
            .into_iter()
            .map(|t| t.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
            .collect()
    })
}

/// A place to keep a snapshot, held for this process alone until dropped:
/// a server holds it from before it loads until it has saved, so that one
/// started meanwhile neither misses nor breaks what this one is to leave.
pub struct Snapshot {
    path: PathBuf,
    /// Locked, and left in place when dropped: removed, two processes could
    /// each hold a lock on a file of this name.
    _lock: File,
}

impl Snapshot {
    /// Hold `path`, or `None` while another process does. An error also
    /// says that [`Cache::save`] could not write there, while there is
    /// time to mend it. It is one of the system's ([`io::Error::raw_os_error`]),
    /// unless something else is in the place of the lock.
    pub fn hold(path: &Path) -> io::Result<Option<Self>> {
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(beside(path, ".lock"))?;
        check_ours(&lock)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(e)) => return Err(e),
        }
        let held = Self {
            path: path.to_owned(),
            _lock: lock,
        };
        // What a save that was killed left goes too: on tmpfs it is memory.
        drop(held.create()?);
        std::fs::remove_file(held.partial())?;
        // Opens the directory, which takes leave to read it: without it a
        // snapshot could be written, but not kept.
        held.sync_dir()?;
        Ok(Some(held))
    }

    /// [`open`](Self::open) the snapshot here and [`remove`](Self::remove) it.
    pub fn take(&self) -> io::Result<Option<File>> {
        let file = self.open()?;
        if file.is_some() {
            self.remove()?;
        }
        Ok(file)
    }

    /// Open the snapshot here, if there is one: to look at its [`note`], and for
    /// [`Cache::load`] once it is [removed](Self::remove). A file that is no
    /// snapshot, not even a damaged one, or is another user's, is an error; one
    /// that another version of this crate wrote is [`ErrorKind::Unsupported`].
    pub fn open(&self) -> io::Result<Option<File>> {
        let open = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&self.path);
        let file = match open {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            r => r?,
        };
        check_ours(&file)?;
        let mut magic = [0; 8];
        match file.read_exact_at(&mut magic, 0) {
            Err(e) if e.kind() != ErrorKind::UnexpectedEof => Err(e),
            _ if u64::from_le_bytes(magic) == MAGIC => Ok(Some(file)),
            // All but the last byte is the same in each.
            _ if magic[..7] == MAGIC.to_le_bytes()[..7] => Err(io::Error::new(
                ErrorKind::Unsupported,
                "a snapshot of another version",
            )),
            _ => Err(io::Error::new(ErrorKind::InvalidData, "not a snapshot")),
        }
    }

    /// Remove the snapshot from its directory. To be done before any of it is
    /// loaded, for it to be loaded once at most, however the process ends: the
    /// cache moves on from it.
    pub fn remove(&self) -> io::Result<()> {
        std::fs::remove_file(&self.path)?;
        // A power cut must not bring it back.
        self.sync_dir()
    }

    /// Where the snapshot is written until it is whole.
    fn partial(&self) -> PathBuf {
        beside(&self.path, ".tmp")
    }

    /// The [`partial`](Self::partial) file, new, for this user alone: it
    /// holds what clients need a token for.
    fn create(&self) -> io::Result<File> {
        let path = self.partial();
        match std::fs::remove_file(&path) {
            Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let mut o = OpenOptions::new();
        o.write(true).create_new(true).mode(0o600).open(path)
    }

    /// Have the names in the directory survive a power cut as they are now.
    fn sync_dir(&self) -> io::Result<()> {
        let dir = match self.path.parent() {
            Some(d) if !d.as_os_str().is_empty() => d,
            _ => Path::new("."),
        };
        File::open(dir)?.sync_all()
    }
}

/// `path` with `suffix` added to its name.
fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut p = path.as_os_str().to_owned();
    p.push(suffix);
    p.into()
}

/// Fail unless `file` is a plain file of this user's: others may be able to
/// create files where a snapshot is kept.
fn check_ours(file: &File) -> io::Result<()> {
    let m = file.metadata()?;
    if !m.is_file() {
        return Err(io::Error::new(ErrorKind::InvalidInput, "not a plain file"));
    }
    // SAFETY: only returns the user's id.
    if m.uid() != unsafe { libc::geteuid() } {
        let e = "the file belongs to another user";
        return Err(io::Error::new(ErrorKind::PermissionDenied, e));
    }
    Ok(())
}

/// The file being written, shared by the threads that do.
struct Target<'a> {
    file: &'a File,
    /// Where the next chunk goes.
    at: AtomicU64,
    /// Whether to compress chunks: not on tmpfs, which takes them faster
    /// than they are compressed.
    pack: bool,
    /// The first error; nothing is written after it.
    failed: OnceLock<io::Error>,
    /// Added to the clock (tests).
    skew: u64,
}

impl Target<'_> {
    /// Room for a chunk of `len` bytes.
    fn place(&self, len: usize) -> u64 {
        let len = (len as u64).next_multiple_of(PAGE);
        self.at.fetch_add(len, Relaxed)
    }

    fn write(&self, bytes: &[u8], at: u64) {
        if self.failed.get().is_none()
            && let Err(e) = self.file.write_all_at(bytes, at)
        {
            let _ = self.failed.set(e);
        }
    }
}

/// One thread's side of the writing.
struct Out<'a> {
    to: &'a Target<'a>,
    /// The chunk being filled, its first [`HEAD`] bytes still to be set.
    buf: Vec<u8>,
    /// Where a chunk is compressed to, its first [`HEAD`] bytes as `buf`'s.
    packed: Vec<u8>,
    /// Chunks yet to be written without trying (see [`RETRY`]).
    skip: usize,
    entries: u64,
    cost: u64,
}

impl<'a> Out<'a> {
    fn new(to: &'a Target<'a>) -> Self {
        Self {
            to,
            buf: vec![0; HEAD],
            packed: Vec::new(),
            skip: 0,
            entries: 0,
            cost: 0,
        }
    }

    /// Write `e`, unless it has expired.
    fn put(&mut self, e: &Entry) {
        if e.expired_by(|| clock::now() + self.to.skew) {
            return;
        }
        self.entries += 1;
        self.cost += e.cost() as u64;
        let (key, value) = (e.key(), e.value());
        let record = Record::of(e, value.len()).encode();
        let len = RECORD + key.len() + value.len();
        if len > CHUNK {
            let mut head = Vec::with_capacity(HEAD + RECORD + key.len());
            head.extend_from_slice(&[0; CRC]);
            head.extend_from_slice(&(len as u64).to_le_bytes());
            head.extend_from_slice(&record);
            head.extend_from_slice(key);
            let mut crc = Crc::new();
            crc.update(&head[CRC..]);
            let at = self.to.place(HEAD + len);
            // No number, or its key would be far too long.
            self.long_value(e, at + head.len() as u64, &mut crc);
            head[..CRC].copy_from_slice(&crc.finalize().to_le_bytes());
            self.to.write(&head, at);
            return;
        }
        if self.buf.len() + len > HEAD + CHUNK {
            self.flush();
        }
        self.buf.extend_from_slice(&record);
        self.buf.extend_from_slice(key);
        self.buf.extend_from_slice(&value);
    }

    /// Write the value of `e` at `at` a part at a time, adding it to `crc`,
    /// and give back the pages of each part if nobody else holds the entry.
    fn long_value(&self, e: &Entry, mut at: u64, crc: &mut Crc) {
        let ours = e.class() == LARGE_CLASS && e.header().rc.load(Acquire) == 1;
        let (start, len) = (e.value_ptr(), e.value_len());
        let mut done = 0;
        while done < len {
            let n = CHUNK.min(len - done);
            // SAFETY: within the value. A slice of this part alone: the
            // parts before it may be discarded.
            let part = unsafe { std::slice::from_raw_parts(start.add(done), n) };
            crc.update(part);
            self.to.write(part, at);
            if ours {
                // SAFETY: the only handle is the caller's, which is
                // dropping the entry and reads its value no more; the
                // header and the key come before `part`.
                unsafe { large::discard_within(start.add(done), n) };
            }
            done += n;
            at += n as u64;
        }
    }

    fn flush(&mut self) {
        let len = self.buf.len() - HEAD;
        if len == 0 {
            return;
        }
        let (chunk, len) = match self.pack() {
            Some(n) => (&mut self.packed[..HEAD + n], n as u64 | PACKED),
            None => (&mut self.buf[..], len as u64),
        };
        chunk[CRC..HEAD].copy_from_slice(&len.to_le_bytes());
        let crc = crc32fast::hash(&chunk[CRC..]);
        chunk[..CRC].copy_from_slice(&crc.to_le_bytes());
        let at = self.to.place(chunk.len());
        self.to.write(chunk, at);
        self.buf.truncate(HEAD);
    }

    /// Compress the records in `buf` into `packed`: how many bytes they take
    /// there, unless that is not worth it.
    fn pack(&mut self) -> Option<usize> {
        if !self.to.pack || self.skip > 0 {
            self.skip = self.skip.saturating_sub(1);
            return None;
        }
        let from = &self.buf[HEAD..];
        self.packed
            .resize(HEAD + block::get_maximum_output_size(CHUNK), 0);
        let n = block::compress_into(from, &mut self.packed[HEAD..]).ok();
        let n = n.filter(|n| *n <= from.len() - from.len() / WORTH);
        if n.is_none() {
            self.skip = RETRY;
        }
        n
    }

    /// Write what is left; the entries written and their cost.
    fn finish(mut self) -> (u64, u64) {
        self.flush();
        (self.entries, self.cost)
    }
}

/// A chunk to be read.
struct Chunk {
    /// Where what is still to be read of it starts: its records at first.
    from: u64,
    /// The records' length in the file.
    len: usize,
    packed: bool,
    /// What `sum`, of the length and what was read, has to come to.
    crc: [u8; CRC],
    sum: Crc,
}

impl Chunk {
    /// Fill `buf` with what comes next.
    fn read(&mut self, file: &File, buf: &mut [u8]) -> io::Result<()> {
        file.read_exact_at(buf, self.from)?;
        self.sum.update(buf);
        self.from += buf.len() as u64;
        Ok(())
    }

    /// Fail unless all of the chunk was added to `sum`, and is as written.
    fn check(self) -> io::Result<()> {
        sound(self.sum.finalize().to_le_bytes() == self.crc)
    }
}

/// What was read of the pages that were not read whole: chunks start on a
/// [`PAGE`], of which the kernel's pages may have several (they are of 16 or
/// 64 KiB on some ARM systems), and a long record is read in parts that end
/// anywhere.
struct Pages {
    /// The kernel's page size.
    size: u64,
    /// By where the page starts, how much of it was read.
    partly: Mutex<BTreeMap<u64, u64>>,
}

impl Pages {
    fn new(size: usize) -> Self {
        Self {
            size: size as u64,
            partly: Mutex::default(),
        }
    }

    /// Now that `from` to `to` was read, once, the whole pages that this was
    /// the last to be read of.
    fn read(&self, from: u64, to: u64) -> Range<u64> {
        if from == to {
            // Nothing, as after a long record that ends where a chunk may start.
            return from..from;
        }
        let size = self.size;
        let (start, end) = (from - from % size, to - to % size);
        // Whether `n` more bytes are all that was left of the page at `at`.
        let completes = |at, n| {
            let mut partly = self.partly.lock();
            let read = partly.entry(at).or_insert(0);
            *read += n;
            *read == size && partly.remove(&at).is_some()
        };
        if start == end {
            return start..if completes(start, to - from) {
                start + size
            } else {
                start
            };
        }
        let whole = from == start || completes(start, start + size - from);
        let more = to > end && completes(end, to - end);
        (if whole { start } else { start + size })..(if more { end + size } else { end })
    }
}

/// The parts of the file still to be read, shared by the threads that do.
struct Source<'a> {
    file: &'a File,
    at: Mutex<u64>,
    end: u64,
    /// See [`in_memory`].
    in_memory: bool,
    pages: Pages,
    /// See [`Record::deadline`].
    shift: i64,
    /// Records ranked below are left out: the cache is smaller than the
    /// one that was saved, and these were the next to go.
    from_rank: u64,
    /// Records read, but for those of damaged chunks.
    entries: AtomicU64,
    /// Damaged chunks.
    damaged: AtomicU64,
}

impl Source<'_> {
    fn next(&self) -> io::Result<Option<Chunk>> {
        let mut at = self.at.lock();
        if *at >= self.end {
            return Ok(None);
        }
        let mut head = [0; HEAD];
        self.file.read_exact_at(&mut head, *at)?;
        let (&crc, len) = head.split_first_chunk().expect("longer");
        let mut sum = Crc::new();
        sum.update(len);
        let len = u64::from_le_bytes(len.try_into().unwrap());
        let (len, packed) = (len & !PACKED, len & PACKED != 0);
        let from = *at + HEAD as u64;
        // Without its length there is no telling where the next one is.
        let least = if packed { 1 } else { RECORD as u64 };
        if len < least || len > self.end.saturating_sub(from) {
            return Err(malformed());
        }
        *at = self.chunk_end(from + len);
        let len = len as usize;
        Ok(Some(Chunk {
            from,
            len,
            packed,
            crc,
            sum,
        }))
    }

    /// Read `chunk` into `cache`. `built` has a list per shard, empty
    /// between calls: the chunk's entries are stored a shard at a time.
    fn load(
        &self,
        cache: &Cache,
        mut chunk: Chunk,
        [buf, unpacked]: &mut [Vec<u8>; 2],
        built: &mut [Vec<Entry>],
    ) -> io::Result<()> {
        let Chunk {
            from, len, packed, ..
        } = chunk;
        if len > CHUNK {
            sound(!packed)?;
            return self.load_long(cache, chunk);
        }
        buf.resize(len, 0);
        chunk.read(self.file, buf)?;
        self.punch(from - HEAD as u64, self.chunk_end(chunk.from));
        chunk.check()?;
        let mut rest = &buf[..];
        if packed {
            unpacked.resize(CHUNK, 0);
            let n = block::decompress_into(rest, unpacked).map_err(|_| malformed())?;
            rest = &unpacked[..n];
        }
        let mut entries = 0;
        while let Some((head, data)) = rest.split_first_chunk() {
            let r = Record::decode(head);
            let (klen, vlen) = (r.key_len(), r.vlen as usize);
            if data.len() < klen + vlen {
                break;
            }
            let (key, data) = data.split_at(klen);
            let (value, data) = data.split_at(vlen);
            rest = data;
            entries += 1;
            if r.rank() < self.from_rank {
                continue;
            }
            let (_, hash) = cache.locate(key);
            let e = Entry::with_early(key, value, hash, r.deadline(self.shift), r.early());
            r.restore(&e);
            built[cache.shard_index(hash)].push(e);
        }
        self.entries.fetch_add(entries, Relaxed);
        // Each chunk from another shard on, so that the threads, which read
        // one after the other, seldom want the same one.
        let first = from as usize / CHUNK % built.len();
        let mut whole = rest.is_empty();
        let guard = epoch::pin();
        for i in (first..built.len()).chain(0..first) {
            whole &= cache.shards[i].restore(&mut built[i], &guard);
        }
        sound(whole)
    }

    /// Where the page ends that a chunk's last record ends in at `to`: up to
    /// there the file is this chunk's.
    fn chunk_end(&self, to: u64) -> u64 {
        // A header can put the end where no page ends any more.
        to.checked_next_multiple_of(PAGE).unwrap_or(u64::MAX)
    }

    /// The file was read from `from` to `to`: give back the storage of the
    /// pages of which nothing is left to read. On tmpfs only, where it is
    /// memory that nothing else would reclaim.
    fn punch(&self, from: u64, to: u64) {
        if !self.in_memory {
            return;
        }
        let Range { start, end } = self.pages.read(from, to);
        #[cfg(target_os = "linux")]
        if start < end {
            use std::os::fd::AsRawFd;
            // SAFETY: plain syscall on a file we own.
            unsafe {
                libc::fallocate(
                    self.file.as_raw_fd(),
                    libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                    start as libc::off_t,
                    (end - start) as libc::off_t,
                );
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (start, end);
    }

    /// Read the one record of a chunk longer than one of several, its value
    /// straight into its entry.
    fn load_long(&self, cache: &Cache, mut chunk: Chunk) -> io::Result<()> {
        let mut start = chunk.from - HEAD as u64;
        let mut head = [0; RECORD];
        chunk.read(self.file, &mut head)?;
        let r = Record::decode(&head);
        let vlen = r.vlen as usize;
        sound(chunk.len == RECORD + r.key_len() + vlen)?;
        let mut key = vec![0; r.key_len()];
        chunk.read(self.file, &mut key)?;
        let fits = check_fits(&key, vlen, cache.capacity / cache.shards.len());
        if r.rank() < self.from_rank || fits.is_err() {
            self.punch(start, self.chunk_end(chunk.from + vlen as u64));
            self.entries.fetch_add(1, Relaxed);
            return Ok(());
        }
        let mut v = Vacant::new(&key, vlen, Ttl(1 | u64::from(r.early()) << TTL_BITS));
        let mut part = vec![0; CHUNK];
        while v.remaining() > 0 {
            let part = &mut part[..CHUNK.min(v.remaining())];
            chunk.read(self.file, part)?;
            self.punch(start, chunk.from);
            start = chunk.from;
            v.extend(part);
        }
        self.punch(start, self.chunk_end(chunk.from));
        chunk.check()?;
        self.entries.fetch_add(1, Relaxed);
        let (shard, hash) = cache.locate(&key);
        let e = v.finish(hash, r.deadline(self.shift));
        r.restore(&e);
        sound(shard.restore(&mut vec![e], &epoch::pin()))
    }
}

impl Cache {
    /// Write the cache's entries, but for the expired, to a file at `to` for
    /// [`load`](Self::load), and drop the cache.
    ///
    /// Memory does not grow by the file, even where the file is memory
    /// (tmpfs): the entries' is given back as they are written. The file
    /// appears there once it is whole and on its device; until then,
    /// and if this fails, there is at most a `.tmp` beside it.
    ///
    /// The `note` is kept with it, for [`note`] to read before it is decided
    /// whether to load the snapshot: at most [`MAX_NOTE`] bytes.
    pub fn save(self, to: &Snapshot, note: &[u8]) -> io::Result<Saved> {
        if note.len() > MAX_NOTE {
            return Err(io::Error::new(ErrorKind::InvalidInput, "too long a note"));
        }
        let _alone = SAVES.lock();
        let file = to.create()?;
        let r = self.save_to(&file, note).and_then(|saved| {
            file.sync_all()?;
            std::fs::rename(to.partial(), &to.path)?;
            to.sync_dir()?;
            Ok(saved)
        });
        if r.is_err() {
            let _ = std::fs::remove_file(to.partial());
        }
        r
    }

    fn save_to(self, file: &File, note: &[u8]) -> io::Result<Saved> {
        // Both clocks at once: read when the header is written, the wall
        // clock would add the time the save took to every deadline.
        let now = self.now();
        let saved = millis(SystemTime::now());
        #[cfg(all(test, not(miri)))]
        std::thread::sleep(tests::SAVE_TAKES.get());
        let (target, capacity) = self.shards.iter().fold((0, 0), |(t, c), s| {
            let q = s.q.lock();
            (t + q.target as u64, c + q.capacity as u64)
        });
        let in_memory = in_memory(file);
        let to = Target {
            file,
            pack: !in_memory,
            at: AtomicU64::new(PAGE),
            failed: OnceLock::new(),
            skew: now.saturating_sub(clock::now()),
        };
        let mut n = threads(self.capacity);
        if in_memory {
            // Each thread has a slab unit in memory twice, there and in the
            // file, until all of it is written. On a disk it has not.
            n = n.min(2);
        }
        large::set_warm_limit(0);
        let shards = Mutex::new(self.shards.into_vec());
        let mut done = on_threads(n, || {
            let mut out = Out::new(&to);
            loop {
                let Some(shard) = shards.lock().pop() else {
                    return out.finish();
                };
                shard.unload(&mut out);
            }
        });
        // What was retired before the save is freed, so that it does not
        // keep units; so is the memory of the queues.
        for _ in 0..4 {
            epoch::pin().flush();
        }
        heap::trim();
        let sweep = Sweep::new();
        done.extend(on_threads(n, || {
            let mut out = Out::new(&to);
            while let Some(mut unit) = sweep.next() {
                let mut ours = Vec::new();
                unit.each_in_use(|p| {
                    // SAFETY: `p` starts a carved chunk of the slab.
                    if let Some(e) = unsafe { Entry::take_saving(p) } {
                        out.put(&e);
                        if let Some(p) = e.into_chunk() {
                            ours.push(p);
                        }
                    }
                });
                for p in ours {
                    unit.free(p);
                }
                sweep.finish(unit);
            }
            out.finish()
        }));
        drop(sweep);
        let (entries, cost) = done
            .into_iter()
            .fold((0, 0), |(e, c), (de, dc)| (e + de, c + dc));
        let end = to.at.into_inner();
        if let Some(e) = to.failed.into_inner() {
            return Err(e);
        }
        let header = FileHeader {
            end,
            wall: saved - now as i64,
            cost,
            target: (target << 16) / capacity.max(1),
            entries,
        };
        file.write_all_at(&header.encode(), 0)?;
        file.write_all_at(&stamp(saved), FILE_HEADER as u64)?;
        let mut b = Vec::with_capacity(4 + note.len() + CRC);
        b.extend_from_slice(&(note.len() as u32).to_le_bytes());
        b.extend_from_slice(note);
        b.extend_from_slice(&[0; CRC]);
        seal(&mut b);
        file.write_all_at(&b, NOTE_AT as u64)?;
        // The last chunk's page, whole.
        file.set_len(end)?;
        Ok(Saved {
            entries,
            bytes: end,
        })
    }

    /// Fill the cache, new and empty, from the `file` that
    /// [`Snapshot::take`] opened. The capacity and the number of shards may
    /// differ from the saved cache's. Keys fall into other shards than they
    /// did, so even at the same capacity some shards may be given more than
    /// they hold; those leave out the entries that were nearest to
    /// eviction, as a smaller cache does, and any too large for a shard.
    ///
    /// Entries are taken as they were written: those that have expired
    /// since are loaded and go as expired entries do. Where the wall clock is
    /// behind the time of the save, no time counts as passed since.
    /// Damaged parts of the file are left out. On an error, which is where
    /// the rest of it cannot be made out, the entries loaded before stay.
    pub fn load(&mut self, file: File) -> io::Result<Loaded> {
        let header = FileHeader::read(&file)?;
        let saved = saved_at(&file)?;
        let over = header.cost.saturating_sub(self.capacity as u64);
        let from_rank = (u128::from(over) << SLOT_BITS) / u128::from(header.cost.max(1));
        // The indexes at the size they come to: the last time they doubled
        // would be with the cache almost full, and take it over its
        // capacity. A little more than each one's share, as the shares
        // differ.
        let share = (1 << SLOT_BITS) - from_rank as u64;
        let entries = (u128::from(header.entries) * u128::from(share)) >> SLOT_BITS;
        // No more than fit, whatever the file says.
        let most = self.capacity / cost_of(0, 0);
        let entries = usize::try_from(entries).map_or(most, |n| n.min(most)) / self.shards.len();
        for shard in &mut self.shards {
            if shard.index.len() == 0 {
                shard.index = Index::with_room(entries + entries / 64);
            }
        }
        read_ahead(&file);
        // A clock behind the time of the save was set back since (or is a
        // machine's that has no battery for it, just started). How long ago
        // that was is unknown then, but no entry gets longer to live, nor a
        // rate limit longer to refuse for, than it had left.
        let wall = millis(SystemTime::now()).max(saved);
        let source = Source {
            file: &file,
            at: Mutex::new(PAGE),
            end: header.end,
            in_memory: in_memory(&file),
            pages: Pages::new(large::page()),
            shift: header.wall.saturating_sub(wall - self.now() as i64),
            from_rank: from_rank as u64,
            entries: AtomicU64::new(0),
            damaged: AtomicU64::new(0),
        };
        let (n, cache) = (threads(self.capacity), &*self);
        let read = on_threads(n, || {
            let mut buf = [const { Vec::new() }; 2];
            let mut built: Vec<Vec<Entry>> = cache.shards.iter().map(|_| Vec::new()).collect();
            while let Some(chunk) = source.next()? {
                match source.load(cache, chunk, &mut buf, &mut built) {
                    Err(e) if e.kind() == ErrorKind::InvalidData => {
                        source.damaged.fetch_add(1, Relaxed);
                    }
                    r => r?,
                }
            }
            Ok(())
        });
        // The buffers just freed, before more is taken.
        heap::trim();
        let left = Mutex::new(cache.shards.iter());
        // Quick work, but each thread has up to 4 MiB of queues half filled.
        on_threads(n.min(2), || {
            loop {
                let Some(shard) = left.lock().next() else {
                    return;
                };
                let guard = epoch::pin();
                shard.arrange(header.target, &guard);
                guard.flush();
            }
        });
        heap::trim();
        let (used, live) = self.usage();
        // Not short of the capacity, as a new cache's is: that would evict
        // what was just loaded.
        *self.budget.get_mut() = (*self.budget.get_mut()).max(used.min(self.capacity));
        self.loaded = used - live;
        // The peak `rebalance` first sees is not this one's.
        heap::peak();
        read.into_iter().collect::<io::Result<()>>()?;
        let entries = self.len();
        Ok(Loaded {
            entries,
            left_out: source.entries.into_inner() as usize - entries,
            damaged: source.damaged.into_inner() as usize,
        })
    }
}

impl Entry {
    /// The entry in the chunk at `p` if it is one being saved, with the
    /// handle its queue had.
    ///
    /// # Safety
    /// `p` must start a carved slab chunk, looked at by one thread.
    unsafe fn take_saving(p: usize) -> Option<Self> {
        let h = NonNull::new(p as *mut Header)?;
        // SAFETY: a carved chunk's count is only ever written atomically.
        let rc = unsafe { &*std::ptr::addr_of!((*h.as_ptr()).rc) };
        if rc.load(Acquire) & SAVING == 0 {
            return None;
        }
        rc.fetch_sub(SAVING, Relaxed);
        Some(Self(h))
    }

    /// Drop this handle of a slab entry; if it was the last, the chunk is
    /// the caller's to free.
    fn into_chunk(self) -> Option<usize> {
        let p = self.into_raw() as usize;
        // SAFETY: the handle just given up keeps the header alive.
        let rc = unsafe { &(*(p as *const Header)).rc };
        if rc.fetch_sub(1, Release) != 1 {
            return None;
        }
        std::sync::atomic::fence(Acquire);
        Some(p)
    }
}

impl Shard {
    /// Take the shard apart: its large entries are written and freed, the
    /// others marked for the sweep, with their rank in place of their slot.
    fn unload(self, out: &mut Out<'_>) {
        // The index first: each entry then has its queue's handle alone.
        drop(self.index);
        let mut q = self.q.into_inner();
        for mut fifo in std::mem::take(&mut q.fifo) {
            let len = fifo.len() as u64;
            for i in 0..len {
                if let Some(e) = fifo.get(AHEAD) {
                    e.prefetch_header();
                }
                let Some(e) = fifo.pop_front(&mut q.spare) else {
                    continue;
                };
                // The middle of its share of the queue: loading into a smaller
                // cache leaves out the shares that are mostly below its cut.
                // By their starts, it would the first of every queue, which
                // is all of a queue of one.
                e.set_slot(((2 * i + 1) << SLOT_BITS) / (2 * len));
                if e.class() == LARGE_CLASS {
                    out.put(&e);
                } else {
                    e.header().rc.fetch_add(SAVING, Release);
                    std::mem::forget(e);
                }
            }
        }
    }

    /// Append `entries`, from a snapshot, to their queues, keeping their
    /// ranks where their slots belong, until [`arrange`](Self::arrange)
    /// makes room for the best of them. Returns whether each key was new,
    /// as those of a snapshot are; the rest is dropped at one that was not.
    fn restore(&self, entries: &mut Vec<Entry>, guard: &Guard) -> bool {
        let mut fresh = true;
        if entries.is_empty() {
            return fresh;
        }
        let mut q = self.q.lock();
        for i in 0..entries.len() {
            if let Some(next) = entries.get(i + AHEAD) {
                self.prefetch(next.hash(), guard);
            }
            let e = entries[i].clone();
            let cost = e.cost();
            if cost > q.capacity {
                continue;
            }
            if e.deadline() != 0 {
                self.index.mark_ttl();
                q.soonest = q.soonest.min(e.deadline());
            }
            let rank = e.slot();
            q.enqueue(e.queue(), e.clone(), cost);
            e.set_slot(rank);
            let (mut old, new) = match self.index.insert(&mut q.w, e.hash(), e, guard) {
                Inserted::New(_) => (None, true),
                Inserted::Displaced(old) => (Some(old), true),
                Inserted::Replaced(old) => (Some(old), false),
            };
            while let Some(old) = old.take().or_else(|| q.w.stranded()) {
                // Rare, so a walk will do: `old` has no slot to be found by
                // yet.
                let fifo = &q.fifo[old.queue() as usize];
                let is_old = |&i: &usize| fifo.get(i).is_some_and(|x| Entry::ptr_eq(x, &old));
                let i = (0..fifo.len()).find(is_old).expect("in its queue");
                old.set_slot(fifo.popped + i as u64);
                q.mark_dead(old, guard);
            }
            if !new {
                fresh = false;
                break;
            }
        }
        self.take(&mut q);
        drop(q);
        entries.clear();
        fresh
    }

    /// Put the queues in the order of the ranks [`restore`](Self::restore)
    /// left, evict the lowest ranks of both if they are over the capacity,
    /// and set RECENT's target.
    fn arrange(&self, target: u64, guard: &Guard) {
        const BUCKETS: usize = 64;
        let mut q = self.q.lock();
        let q = &mut *q;
        q.target = ((q.capacity as u128 * u128::from(target.min(1 << 16))) >> 16) as usize;
        let mut ranked: [[Fifo; 2]; BUCKETS] = std::array::from_fn(|_| Default::default());
        for queue in [RECENT, FREQUENT] {
            while q.fifo[queue as usize].len() > 0 {
                if let Some(e) = q.fifo[queue as usize].get(AHEAD) {
                    e.prefetch_header();
                }
                if let Some(e) = q.pop(queue) {
                    let b = (e.slot() as usize * BUCKETS) >> SLOT_BITS;
                    ranked[b][queue as usize].push_back(e, &mut q.spare);
                }
            }
        }
        let cx = Cx {
            index: &self.index,
            guard,
            ms: 0,
        };
        for (queue, b) in ranked.iter_mut().flat_map(|b| (RECENT..).zip(b)) {
            while b.len() > 0 {
                if let Some(e) = b.get(AHEAD) {
                    e.prefetch_header();
                }
                let Some(e) = b.pop_front(&mut q.spare) else {
                    continue;
                };
                if q.used() > q.capacity {
                    q.drop_popped(e, None, &cx);
                    q.evicted += 1;
                } else {
                    q.push(queue, e);
                }
            }
        }
        self.take(q);
    }
}

#[cfg(all(test, not(miri)))]
mod tests;
