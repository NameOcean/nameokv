//! Conversions between monotonic deadlines and Unix wall-clock time.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

/// The Unix time in milliseconds of a monotonic instant.
pub fn instant_to_unix_ms(at: Instant) -> u64 {
    let now = Instant::now();
    let unix = unix_now();
    let unix_at = if at >= now {
        unix + (at - now)
    } else {
        unix.saturating_sub(now - at)
    };
    unix_at.as_millis() as u64
}
