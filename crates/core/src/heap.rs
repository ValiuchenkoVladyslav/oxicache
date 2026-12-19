//! What the process holds outside the slab, for [`Cache::rebalance`]
//! (crate::Cache::rebalance): its resident memory, and the bytes glibc's
//! allocator has handed out. Entries too large for the slab live in glibc's
//! heap, and the free memory around them that glibc has not given back yet
//! is resident too.

/// The process's resident bytes.
pub(crate) fn resident() -> Option<usize> {
    #[cfg(all(target_os = "linux", not(miri)))]
    {
        let s = std::fs::read_to_string("/proc/self/statm").ok()?;
        let pages: usize = s.split_whitespace().nth(1)?.parse().ok()?;
        // SAFETY: sysconf only reads a constant.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        Some(pages * usize::try_from(page).ok()?)
    }
    #[cfg(not(all(target_os = "linux", not(miri))))]
    None
}

/// Bytes glibc's allocator has handed out and not had back (`mallinfo2`'s
/// `uordblks` and `hblkhd`), or `None` off glibc or before glibc 2.33,
/// which has no `mallinfo2`: it is looked up when first needed rather than
/// linked, so the binary still starts there.
pub(crate) fn heap_in_use() -> Option<usize> {
    #[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
    {
        use std::sync::OnceLock;
        type Mallinfo2 = unsafe extern "C" fn() -> libc::mallinfo2;
        static F: OnceLock<Option<Mallinfo2>> = OnceLock::new();
        let f = (*F.get_or_init(|| {
            // SAFETY: a symbol lookup; the name is NUL-terminated.
            let p = unsafe { libc::dlsym(libc::RTLD_DEFAULT, c"mallinfo2".as_ptr()) };
            // SAFETY: glibc's `mallinfo2` has this signature.
            (!p.is_null())
                .then(|| unsafe { std::mem::transmute::<*mut libc::c_void, Mallinfo2>(p) })
        }))?;
        // SAFETY: `mallinfo2` takes no arguments and only reads the heap's
        // bookkeeping, under its own locks.
        let m = unsafe { f() };
        Some(m.uordblks + m.hblkhd)
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu", not(miri))))]
    None
}

/// Give glibc's free pages back to the kernel.
pub(crate) fn trim() {
    #[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
    // SAFETY: malloc_trim only hands free heap pages back.
    unsafe {
        libc::malloc_trim(0);
    }
}
