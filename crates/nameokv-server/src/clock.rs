//! Conversions between monotonic deadlines and Unix wall-clock time.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

thread_local! {
    static NOW: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
    static IN_COMMAND: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The current time. Within a command ([`begin_command`]) the first call
/// reads the clock and later ones return the same time, so a command sees
/// one time throughout (as in Redis) and one that needs no time (a read
/// of a key without a TTL) reads no clock at all.
#[inline]
pub fn now() -> Instant {
    if let Some(at) = NOW.with(|n| n.get()) {
        return at;
    }
    let at = Instant::now();
    if IN_COMMAND.with(|c| c.get()) {
        NOW.with(|n| n.set(Some(at)));
    }
    at
}

/// Sets (or clears) the time [`now`] returns on this thread.
pub fn set_now(at: Option<Instant>) {
    NOW.with(|n| n.set(at));
}

/// Starts a command: [`now`] reads the clock on first use and keeps it.
pub fn begin_command() {
    NOW.with(|n| n.set(None));
    IN_COMMAND.with(|c| c.set(true));
}

pub fn end_command() {
    IN_COMMAND.with(|c| c.set(false));
    NOW.with(|n| n.set(None));
}

/// Nanoseconds on a monotonic clock, for timing commands: the time stamp
/// counter where it runs at a constant rate (two of these per command,
/// where `clock_gettime` cost ~10% of a pipelined GET/SET; Redis's
/// `monotonic.c` does the same), `Instant` elsewhere. Only differences
/// mean anything.
#[inline]
pub fn mono_ns() -> u64 {
    tsc::now_ns().unwrap_or_else(|| anchor().elapsed().as_nanos() as u64)
}

fn anchor() -> Instant {
    static ANCHOR: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    *ANCHOR.get_or_init(Instant::now)
}

#[cfg(all(target_arch = "x86_64", target_os = "linux"))]
mod tsc {
    use std::sync::OnceLock;
    use std::time::{Duration, Instant};

    struct Calibration {
        t0: u64,
        /// Nanoseconds per tick, as a 32.32 fixed-point number.
        ns_per_tick: u64,
    }

    fn calibration() -> Option<&'static Calibration> {
        static CAL: OnceLock<Option<Calibration>> = OnceLock::new();
        CAL.get_or_init(|| {
            let info = std::fs::read_to_string("/proc/cpuinfo").ok()?;
            let flags = info.lines().find(|l| l.starts_with("flags"))?;
            let has = |f: &str| flags.split_whitespace().any(|w| w == f);
            if !has("constant_tsc") || !has("nonstop_tsc") {
                return None;
            }
            // SAFETY: x86_64 always has RDTSC.
            let read = || unsafe { core::arch::x86_64::_rdtsc() };
            let (i0, t0) = (Instant::now(), read());
            while i0.elapsed() < Duration::from_millis(2) {
                std::hint::spin_loop();
            }
            let (ns, t1) = (i0.elapsed().as_nanos() as u64, read());
            let ticks = t1.checked_sub(t0).filter(|&t| t > 0)?;
            Some(Calibration {
                t0,
                ns_per_tick: ((u128::from(ns) << 32) / u128::from(ticks)) as u64,
            })
        })
        .as_ref()
    }

    #[inline]
    pub fn now_ns() -> Option<u64> {
        let cal = calibration()?;
        // SAFETY: x86_64 always has RDTSC.
        let t = unsafe { core::arch::x86_64::_rdtsc() };
        let ticks = t.saturating_sub(cal.t0);
        Some(((u128::from(ticks) * u128::from(cal.ns_per_tick)) >> 32) as u64)
    }
}

#[cfg(not(all(target_arch = "x86_64", target_os = "linux")))]
mod tsc {
    #[inline]
    pub fn now_ns() -> Option<u64> {
        None
    }
}

/// Milliseconds on a cheap monotonic clock, since about the first use:
/// for LRU/LFU stamps and idle times, which count in 100 ms and more.
/// The time stamp counter where [`mono_ns`] uses it (a key's access stamp
/// and the client's last-command time read this for every command, and
/// the vDSO's `CLOCK_MONOTONIC_COARSE` cost ~8% of a pipelined GET/SET);
/// else `CLOCK_MONOTONIC_COARSE` on Linux (a few ms of resolution). The
/// source never changes in a process, so differences stay meaningful.
#[inline]
pub fn coarse_ms() -> u64 {
    if let Some(ms) = BATCH_MS.with(|b| b.get()) {
        return ms;
    }
    read_coarse_ms()
}

thread_local! {
    static BATCH_MS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// While alive, [`coarse_ms`] on this thread returns the time read when
/// it was made: a connection holds one while it runs the commands of one
/// read, so a pipeline of them reads the clock once, not twice per
/// command (`RDTSC` was ~10% of the cycles of a pipelined GET/SET).
/// Redis likewise stamps keys with an LRU clock it updates periodically.
pub struct CoarseBatch(Option<u64>);

impl CoarseBatch {
    pub fn start() -> Self {
        let now = read_coarse_ms();
        CoarseBatch(BATCH_MS.with(|b| b.replace(Some(now))))
    }
}

impl Drop for CoarseBatch {
    fn drop(&mut self) {
        BATCH_MS.with(|b| b.set(self.0));
    }
}

#[inline]
fn read_coarse_ms() -> u64 {
    if let Some(ns) = tsc::now_ns() {
        return ns / 1_000_000;
    }
    #[cfg(target_os = "linux")]
    {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: a valid clock id and a valid pointer.
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_COARSE, &mut ts) };
        let ms = ts.tv_sec as u64 * 1000 + ts.tv_nsec as u64 / 1_000_000;
        static BASE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        ms.saturating_sub(*BASE.get_or_init(|| ms))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let d = anchor().elapsed();
        d.as_secs() * 1000 + u64::from(d.subsec_millis())
    }
}

const FAR_FUTURE: Duration = Duration::from_secs(100 * 365 * 24 * 3600);

pub fn unix_now() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

/// `now + d`, saturating at roughly a century from now.
pub fn deadline_in(d: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(d).unwrap_or_else(|| now + FAR_FUTURE)
}

/// The monotonic instant for a Unix timestamp. Past timestamps map to now.
pub fn instant_from_unix(at: Duration) -> Instant {
    match at.checked_sub(unix_now()) {
        Some(ahead) => deadline_in(ahead),
        None => Instant::now(),
    }
}

/// The Unix time in milliseconds of a monotonic instant. Rounded, not
/// truncated: deadlines are whole milliseconds, but going through two
/// clocks and back can come out some microseconds early.
pub fn instant_to_unix_ms(at: Instant) -> u64 {
    let now = Instant::now();
    let unix = unix_now();
    let unix_at = if at >= now {
        unix + (at - now)
    } else {
        unix.saturating_sub(now - at)
    };
    (unix_at + Duration::from_micros(500)).as_millis() as u64
}
