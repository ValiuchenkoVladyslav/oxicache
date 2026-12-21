//! The process's resident memory at its highest since it was last asked,
//! for [`Cache::rebalance`](crate::Cache::rebalance) to hold the process to
//! the capacity at its peaks and not only when it happens to look.

/// The most bytes the process has had resident since the last call (since
/// it started, for the first), or its resident bytes now where the kernel
/// does not keep or reset that mark. Resets the mark: `VmHWM` in
/// `/proc/self/status` then counts from this call.
pub(crate) fn peak() -> Option<usize> {
    #[cfg(all(target_os = "linux", not(miri)))]
    {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let kb = |name: &str| -> Option<usize> {
            let line = status.lines().find(|l| l.starts_with(name))?;
            line.split_whitespace().nth(1)?.parse().ok()
        };
        // Writing 5 resets the peak to what is resident now.
        let reset = std::fs::write("/proc/self/clear_refs", "5").is_ok();
        let peak = if reset { kb("VmHWM:") } else { None };
        Some(peak.or_else(|| kb("VmRSS:"))? << 10)
    }
    #[cfg(not(all(target_os = "linux", not(miri))))]
    None
}

/// Give the allocator's free pages back to the kernel. No-op but on glibc.
#[cfg(unix)]
pub(crate) fn trim() {
    #[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
    // SAFETY: only releases memory the allocator holds free.
    unsafe {
        libc::malloc_trim(0);
    }
}
