//! Process memory and I/O counters for the current process.
//!
//! * Windows: `GetProcessMemoryInfo` and `GetProcessIoCounters`. The working set
//!   includes pages of memory-mapped files the process has touched; private
//!   bytes do not. Write bytes count every write request the process issued,
//!   including fsync'd WAL and page writes, but not dirty mmap pages the OS
//!   flushes on its own.
//! * Linux: `/proc/self/status` (VmRSS, VmHWM, RssAnon) and `/proc/self/io`
//!   (write_bytes, which counts bytes sent to the block layer).
//! * Elsewhere: not available; memory and I/O metrics are omitted.

#[derive(Debug, Clone, Copy)]
pub struct Sample {
    pub working_set: u64,
    pub peak_working_set: u64,
    pub private_bytes: u64,
    pub write_bytes: u64,
}

#[cfg(windows)]
pub const SOURCE: &str = "windows: GetProcessMemoryInfo, GetProcessIoCounters (WriteTransferCount)";
#[cfg(target_os = "linux")]
pub const SOURCE: &str = "linux: /proc/self/status, /proc/self/io (write_bytes)";
#[cfg(not(any(windows, target_os = "linux")))]
pub const SOURCE: &str = "unavailable on this platform";

#[cfg(windows)]
pub fn sample() -> Option<Sample> {
    use windows_sys::Win32::System::ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS};
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessIoCounters, IO_COUNTERS};
    // SAFETY: both calls only write into the zero-initialized, correctly sized
    // structs we pass; the pseudo-handle from GetCurrentProcess needs no closing.
    unsafe {
        let process = GetCurrentProcess();
        let mut mem: PROCESS_MEMORY_COUNTERS = std::mem::zeroed();
        mem.cb = std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
        if GetProcessMemoryInfo(process, &mut mem, mem.cb) == 0 {
            return None;
        }
        let mut io: IO_COUNTERS = std::mem::zeroed();
        if GetProcessIoCounters(process, &mut io) == 0 {
            return None;
        }
        Some(Sample {
            working_set: mem.WorkingSetSize as u64,
            peak_working_set: mem.PeakWorkingSetSize as u64,
            private_bytes: mem.PagefileUsage as u64,
            write_bytes: io.WriteTransferCount,
        })
    }
}

#[cfg(target_os = "linux")]
pub fn sample() -> Option<Sample> {
    fn field(text: &str, name: &str) -> Option<u64> {
        text.lines().find(|l| l.starts_with(name))?.split_whitespace().nth(1)?.parse().ok()
    }
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    Some(Sample {
        working_set: field(&status, "VmRSS:")? * 1024,
        peak_working_set: field(&status, "VmHWM:")? * 1024,
        private_bytes: field(&status, "RssAnon:").unwrap_or(0) * 1024,
        write_bytes: field(&io, "write_bytes:")?,
    })
}

#[cfg(not(any(windows, target_os = "linux")))]
pub fn sample() -> Option<Sample> {
    None
}
