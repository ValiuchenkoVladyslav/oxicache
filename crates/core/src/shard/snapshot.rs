//! Writing a cache to a file at shutdown and filling one from it at
//! startup: [`Cache::save`], [`take_snapshot`] and [`Cache::load`]. Both
//! have the cache to themselves, so nothing here runs, or costs anything,
//! while one is serving.
//!
//! The file may be on tmpfs, where its pages are memory as the cache's
//! are, so each side gives memory up as fast as the other takes it.
//! Saving goes over the slab in address order, a unit at a time
//! ([`Sweep`]), and gives each back once its entries are written; in queue
//! order next to every unit would keep some entry until the end. Loading
//! punches out of the file what it has read. A record is smaller than its
//! entry, so neither is ever larger than the cache was, but for a unit and
//! a [`CHUNK`] per thread.
//!
//! Address order loses the queues' order, so each record says how far from
//! its queue's front it was, and [`Shard::arrange`] sorts the queues by
//! that, to within a 64th of their length, once all is loaded.
//!
//! The file is a [`FileHeader`], then chunks: a length, and that many bytes
//! of records. A record is 16 bytes (see [`Record`]), the key and the value.
//! One longer than [`CHUNK`] has a chunk to itself. All in little endian.

use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use super::*;
use crate::slab::sweep::Sweep;
use crate::{Cache, TTL_BITS, clock, epoch, heap};

const MAGIC: u64 = u64::from_le_bytes(*b"oxicach1");
/// Most bytes of records a chunk of several has, and what one read or
/// write of a longer record moves.
const CHUNK: usize = 1 << 20;
/// Bytes before a chunk's records: their length.
const LEN: usize = 8;
/// Bytes of a record before its key.
const RECORD: usize = 16;
/// Threads that save or load, at most: each may have a slab unit and a
/// chunk in memory twice.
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

/// What [`Cache::save`] wrote.
#[derive(Clone, Copy, Debug)]
pub struct Saved {
    pub entries: u64,
    /// The file's length.
    pub bytes: u64,
}

struct FileHeader {
    /// Where the last chunk ends.
    end: u64,
    /// Wall clock less the clock deadlines are kept on, in milliseconds: a
    /// deadline means the same moment after a reboot, or on another host.
    wall: i64,
    /// What the entries were charged.
    cost: u64,
    /// RECENT's target, in 65536ths of the capacity: what the policy had
    /// learned, without which it would evict the wrong queue at first.
    target: u64,
}

const FILE_HEADER: usize = 40;

impl FileHeader {
    fn encode(&self) -> [u8; FILE_HEADER] {
        let mut b = [0; FILE_HEADER];
        let words = [MAGIC, self.end, self.wall as u64, self.cost, self.target];
        for (to, w) in b.as_chunks_mut::<8>().0.iter_mut().zip(words) {
            *to = w.to_le_bytes();
        }
        b
    }

    fn read(file: &File) -> io::Result<Self> {
        let mut b = [0; FILE_HEADER];
        file.read_exact_at(&mut b, 0)?;
        let word = |i: usize| u64::from_le_bytes(b[i * 8..][..8].try_into().unwrap());
        if word(0) != MAGIC {
            return Err(malformed());
        }
        Ok(Self {
            end: word(1),
            wall: word(2) as i64,
            cost: word(3),
            target: word(4),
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
    fn of(e: &Entry) -> Self {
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
            vlen: h.len,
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
    io::Error::new(ErrorKind::InvalidData, "not a whole snapshot")
}

/// The wall clock less a reading of the deadlines' clock.
fn wall_less(now: u64) -> i64 {
    let wall = SystemTime::now().duration_since(UNIX_EPOCH);
    wall.map_or(0, |d| d.as_millis() as i64) - now as i64
}

fn threads(capacity: usize) -> usize {
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    cpus.min(MAX_THREADS).min(capacity / PER_THREAD + 1)
}

/// Run `work` on `n` threads and return what each did.
fn on_threads<R: Send>(n: usize, work: impl Fn() -> R + Sync) -> Vec<R> {
    std::thread::scope(|s| {
        let running: Vec<_> = (0..n).map(|_| s.spawn(&work)).collect();
        running
            .into_iter()
            .map(|t| t.join().unwrap_or_else(|p| std::panic::resume_unwind(p)))
            .collect()
    })
}

/// Where a snapshot is written until it is whole.
fn partial(path: &Path) -> PathBuf {
    let mut p = path.as_os_str().to_owned();
    p.push(".tmp");
    p.into()
}

/// A new file at `path`, in place of any there, for this user alone: it
/// holds what clients need a token for.
fn create(path: &Path) -> io::Result<File> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut o = OpenOptions::new();
    o.write(true).create_new(true).mode(0o600).open(path)
}

/// Open the snapshot at `path`, if there is one, for [`Cache::load`], and
/// remove it from its directory: it is loaded once at most, however the
/// process ends, since the cache moves on from it. An error also says that
/// [`Cache::save`] could not write there, while there is time to mend it.
pub fn take_snapshot(path: &Path) -> io::Result<Option<File>> {
    // What a save that was killed left goes too: on tmpfs it is memory.
    let probe = partial(path);
    drop(create(&probe)?);
    std::fs::remove_file(&probe)?;
    match OpenOptions::new().read(true).write(true).open(path) {
        Ok(f) => {
            std::fs::remove_file(path)?;
            Ok(Some(f))
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// The file being written, shared by the threads that do.
struct Target<'a> {
    file: &'a File,
    /// Where the next chunk goes.
    at: AtomicU64,
    /// The first error; nothing is written after it.
    failed: OnceLock<io::Error>,
    /// Added to the clock (tests).
    skew: u64,
}

impl Target<'_> {
    /// Room for a chunk of `len` bytes.
    fn place(&self, len: usize) -> u64 {
        self.at.fetch_add(len as u64, Relaxed)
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
    /// The chunk being filled, its length still to be set.
    buf: Vec<u8>,
    entries: u64,
    cost: u64,
}

impl<'a> Out<'a> {
    fn new(to: &'a Target<'a>) -> Self {
        Self {
            to,
            buf: vec![0; LEN],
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
        let record = Record::of(e).encode();
        let len = RECORD + key.len() + value.len();
        if len > CHUNK {
            let mut head = Vec::with_capacity(LEN + RECORD + key.len());
            head.extend_from_slice(&(len as u64).to_le_bytes());
            head.extend_from_slice(&record);
            head.extend_from_slice(key);
            let at = self.to.place(LEN + len);
            self.to.write(&head, at);
            self.long_value(e, at + head.len() as u64);
            return;
        }
        if self.buf.len() + len > LEN + CHUNK {
            self.flush();
        }
        self.buf.extend_from_slice(&record);
        self.buf.extend_from_slice(key);
        self.buf.extend_from_slice(value);
    }

    /// Write the value of `e` at `at` a part at a time, and give back the
    /// pages of each part if nobody else holds the entry.
    fn long_value(&self, e: &Entry, mut at: u64) {
        let ours = e.class() == LARGE_CLASS && e.header().rc.load(Acquire) == 1;
        let (start, len) = (e.value_ptr(), e.value().len());
        let mut done = 0;
        while done < len {
            let n = CHUNK.min(len - done);
            // SAFETY: within the value. A slice of this part alone: the
            // parts before it may be discarded.
            let part = unsafe { std::slice::from_raw_parts(start.add(done), n) };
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
        let len = self.buf.len() - LEN;
        if len > 0 {
            self.buf[..LEN].copy_from_slice(&(len as u64).to_le_bytes());
            let at = self.to.place(self.buf.len());
            self.to.write(&self.buf, at);
            self.buf.truncate(LEN);
        }
    }

    /// Write what is left; the entries written and their cost.
    fn finish(mut self) -> (u64, u64) {
        self.flush();
        (self.entries, self.cost)
    }
}

/// The parts of the file still to be read, shared by the threads that do.
struct Source<'a> {
    file: &'a File,
    at: Mutex<u64>,
    end: u64,
    /// See [`Record::deadline`].
    shift: i64,
    /// Records ranked below are left out: the cache is smaller than the
    /// one that was saved, and these were the next to go.
    from_rank: u64,
}

impl Source<'_> {
    /// Where the records of the next chunk start, and their length.
    fn next(&self) -> io::Result<Option<(u64, usize)>> {
        let mut at = self.at.lock();
        if *at >= self.end {
            return Ok(None);
        }
        let mut len = [0; LEN];
        self.file.read_exact_at(&mut len, *at)?;
        let len = u64::from_le_bytes(len);
        let from = *at + LEN as u64;
        if len < RECORD as u64 || len > self.end.saturating_sub(from) {
            return Err(malformed());
        }
        *at = from + len;
        Ok(Some((from, len as usize)))
    }

    /// Read a chunk into `cache`. `built` has a list per shard, empty
    /// between calls: the chunk's entries are stored a shard at a time.
    fn load(
        &self,
        cache: &Cache,
        from: u64,
        len: usize,
        buf: &mut Vec<u8>,
        built: &mut [Vec<Entry>],
    ) -> io::Result<()> {
        if len > CHUNK {
            return self.load_long(cache, from, len);
        }
        buf.resize(len, 0);
        self.file.read_exact_at(buf, from)?;
        punch(self.file, from, len);
        let mut rest = &buf[..];
        while let Some((head, data)) = rest.split_first_chunk() {
            let r = Record::decode(head);
            let (klen, vlen) = (r.key_len(), r.vlen as usize);
            if data.len() < klen + vlen {
                break;
            }
            let (key, data) = data.split_at(klen);
            let (value, data) = data.split_at(vlen);
            rest = data;
            if r.rank() < self.from_rank {
                continue;
            }
            let (_, hash) = cache.locate(key);
            let e = Entry::with_early(key, value, hash, r.deadline(self.shift), r.early());
            r.restore(&e);
            built[cache.shard_index(hash)].push(e);
        }
        // Each chunk from another shard on, so that the threads, which read
        // one after the other, seldom want the same one.
        let first = from as usize / CHUNK % built.len();
        let guard = epoch::pin();
        for i in (first..built.len()).chain(0..first) {
            cache.shards[i].restore(&mut built[i], &guard);
        }
        if rest.is_empty() {
            Ok(())
        } else {
            Err(malformed())
        }
    }

    /// Read the one record of a chunk longer than [`CHUNK`], its value
    /// straight into its entry.
    fn load_long(&self, cache: &Cache, mut from: u64, len: usize) -> io::Result<()> {
        let mut head = [0; RECORD];
        self.file.read_exact_at(&mut head, from)?;
        let r = Record::decode(&head);
        let vlen = r.vlen as usize;
        if len != RECORD + r.key_len() + vlen {
            return Err(malformed());
        }
        let mut key = vec![0; r.key_len()];
        from += RECORD as u64;
        self.file.read_exact_at(&mut key, from)?;
        from += key.len() as u64;
        let fits = check_fits(&key, vlen, cache.capacity / cache.shards.len());
        if r.rank() < self.from_rank || fits.is_err() {
            punch(self.file, from, vlen);
            return Ok(());
        }
        let mut v = Vacant::new(&key, vlen, Ttl(1 | u64::from(r.early()) << TTL_BITS));
        let mut part = vec![0; CHUNK];
        while v.remaining() > 0 {
            let part = &mut part[..CHUNK.min(v.remaining())];
            self.file.read_exact_at(part, from)?;
            punch(self.file, from, part.len());
            v.extend(part);
            from += part.len() as u64;
        }
        let (shard, hash) = cache.locate(&key);
        let e = v.finish(hash, r.deadline(self.shift));
        r.restore(&e);
        shard.restore(&mut vec![e], &epoch::pin());
        Ok(())
    }
}

/// Give back the storage of the whole blocks in `len` bytes at `from`. An
/// error (a file system that cannot) is no matter: only on tmpfs, which
/// can, are they memory that nothing else would reclaim.
fn punch(file: &File, from: u64, len: usize) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: plain syscall on a file we own.
        unsafe {
            libc::fallocate(
                file.as_raw_fd(),
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                from as libc::off_t,
                len as libc::off_t,
            );
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (file, from, len);
}

impl Cache {
    /// Write the cache's entries, but for the expired, to a file at `path`
    /// for [`load`](Self::load), and drop the cache.
    ///
    /// Memory does not grow by the file, even where the file is memory
    /// (tmpfs): the entries' is given back as they are written. The file
    /// appears at `path` once it is whole and on its device; until then,
    /// and if this fails, there is at most a `.tmp` beside it.
    pub fn save(self, path: &Path) -> io::Result<Saved> {
        let _alone = SAVES.lock();
        let tmp = partial(path);
        let file = create(&tmp)?;
        let r = self.save_to(&file).and_then(|saved| {
            file.sync_all()?;
            std::fs::rename(&tmp, path)?;
            Ok(saved)
        });
        if r.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        r
    }

    fn save_to(self, file: &File) -> io::Result<Saved> {
        let now = self.now();
        let (target, capacity) = self.shards.iter().fold((0, 0), |(t, c), s| {
            let q = s.q.lock();
            (t + q.target as u64, c + q.capacity as u64)
        });
        let to = Target {
            file,
            at: AtomicU64::new(FILE_HEADER as u64),
            failed: OnceLock::new(),
            skew: now.saturating_sub(clock::now()),
        };
        let n = threads(self.capacity);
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
            wall: wall_less(now),
            cost,
            target: (target << 16) / capacity.max(1),
        };
        file.write_all_at(&header.encode(), 0)?;
        Ok(Saved {
            entries,
            bytes: end,
        })
    }

    /// Fill the cache, new and empty, from the `file` that
    /// [`take_snapshot`] opened. The capacity and the number of shards may
    /// differ from the saved cache's; in a smaller one the entries that
    /// were nearest to eviction are left out.
    ///
    /// Entries are taken as they were written: those that have expired
    /// since are loaded and go as expired entries do. On an error the
    /// entries loaded before it stay.
    pub fn load(&mut self, file: File) -> io::Result<()> {
        let header = FileHeader::read(&file)?;
        let over = header.cost.saturating_sub(self.capacity as u64);
        let from_rank = (u128::from(over) << SLOT_BITS) / u128::from(header.cost.max(1));
        let source = Source {
            file: &file,
            at: Mutex::new(FILE_HEADER as u64),
            end: header.end,
            shift: header.wall - wall_less(self.now()),
            from_rank: from_rank as u64,
        };
        let (n, cache) = (threads(self.capacity), &*self);
        let read = on_threads(n, || {
            let mut buf = Vec::new();
            let mut built: Vec<Vec<Entry>> = cache.shards.iter().map(|_| Vec::new()).collect();
            while let Some((from, len)) = source.next()? {
                source.load(cache, from, len, &mut buf, &mut built)?;
            }
            crate::slab::flush_thread_cache();
            Ok(())
        });
        let left = Mutex::new(cache.shards.iter());
        on_threads(n, || {
            loop {
                let Some(shard) = left.lock().next() else {
                    return;
                };
                shard.arrange(header.target);
            }
        });
        let (used, live) = self.usage();
        // Not short of the capacity, as a new cache's is: that would evict
        // what was just loaded.
        *self.budget.get_mut() = (*self.budget.get_mut()).max(used.min(self.capacity));
        self.loaded = used - live;
        // The peak `rebalance` first sees is not this one's.
        heap::peak();
        read.into_iter().collect()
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
                e.set_slot((i << SLOT_BITS) / len);
                if e.class() == LARGE_CLASS {
                    out.put(&e);
                } else {
                    e.header().rc.fetch_add(SAVING, Release);
                    std::mem::forget(e);
                }
            }
        }
    }

    /// Append `entries`, from a snapshot, to their queues while there is
    /// room, keeping their ranks where their slots belong until
    /// [`arrange`](Self::arrange).
    fn restore(&self, entries: &mut Vec<Entry>, guard: &Guard) {
        if entries.is_empty() {
            return;
        }
        let mut q = self.q.lock();
        for i in 0..entries.len() {
            if let Some(next) = entries.get(i + AHEAD) {
                self.prefetch(next.hash(), guard);
            }
            let e = entries[i].clone();
            let cost = e.cost();
            if q.used() + cost > q.capacity {
                continue;
            }
            if e.deadline() != 0 {
                self.mark_ttl();
                q.soonest = q.soonest.min(e.deadline());
            }
            let rank = e.slot();
            q.enqueue(e.queue(), e.clone(), cost);
            e.set_slot(rank);
            if let Inserted::Replaced(old) | Inserted::Displaced(old) =
                self.index.insert(&mut q.w, e.hash(), e, guard)
            {
                // Hashes that collide, which is rare: `old` has no slot to
                // be found by yet.
                let fifo = &q.fifo[old.queue() as usize];
                let is_old = |&i: &usize| fifo.get(i).is_some_and(|x| Entry::ptr_eq(x, &old));
                let i = (0..fifo.len()).find(is_old).expect("in its queue");
                old.set_slot(fifo.popped + i as u64);
                q.mark_dead(old, guard);
            }
        }
        drop(q);
        entries.clear();
    }

    /// Put the queues in the order of the ranks [`restore`](Self::restore)
    /// left, and RECENT's target where it was.
    fn arrange(&self, target: u64) {
        const BUCKETS: usize = 64;
        let mut q = self.q.lock();
        q.target = ((q.capacity as u128 * u128::from(target.min(1 << 16))) >> 16) as usize;
        for queue in [RECENT, FREQUENT] {
            let mut buckets: [Fifo; BUCKETS] = std::array::from_fn(|_| Fifo::default());
            let Queues { fifo, spare, .. } = &mut *q;
            let fifo = &mut fifo[queue as usize];
            while fifo.len() > 0 {
                if let Some(e) = fifo.get(AHEAD) {
                    e.prefetch_header();
                }
                if let Some(e) = fifo.pop_front(spare) {
                    let b = (e.slot() as usize * BUCKETS) >> SLOT_BITS;
                    buckets[b].push_back(e, spare);
                }
            }
            for mut b in buckets {
                while b.len() > 0 {
                    if let Some(e) = b.get(AHEAD) {
                        e.prefetch_header();
                    }
                    if let Some(e) = b.pop_front(spare) {
                        fifo.push_back(e, spare);
                    }
                }
            }
        }
    }
}

#[cfg(all(test, not(miri)))]
mod tests;
