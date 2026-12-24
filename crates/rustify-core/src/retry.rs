//! Shared retry timing: `Retry-After` parsing and exponential backoff.
//!
//! Spotify answers overload with HTTP 429 and sometimes a `Retry-After`
//! header (delta-seconds or an HTTP-date). Every caller that retries should
//! wait at least that long, back off exponentially when no header is given,
//! and add jitter so parallel callers do not retry in lockstep.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Longest `Retry-After` we honour as a wait. A larger value is still
/// reported to the caller, it just does not park a task for hours.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(600);
/// Cap for the exponential part of the backoff (without `Retry-After`).
pub const MAX_BACKOFF: Duration = Duration::from_secs(30);
const BASE_BACKOFF: Duration = Duration::from_millis(500);
const MAX_JITTER_MS: u64 = 250;

/// Parses a `Retry-After` header value: delta-seconds (`120`) or an
/// IMF-fixdate HTTP-date (`Wed, 21 Oct 2015 07:28:00 GMT`).
/// `now_unix` is the current time in Unix seconds, for the date form.
pub fn parse_retry_after(value: &str, now_unix: u64) -> Option<Duration> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds).min(MAX_RETRY_AFTER));
    }
    let target = parse_http_date(value)?;
    Some(
        Duration::from_secs(target.saturating_sub(now_unix)).min(MAX_RETRY_AFTER),
    )
}

/// Reads `Retry-After` from response headers, if present and parseable.
pub fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let value = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    parse_retry_after(value, now)
}

/// How long to wait before retry number `attempt` (0 = first retry).
///
/// Exponential from 500 ms, capped at [`MAX_BACKOFF`], plus up to 250 ms of
/// jitter. A server-provided `retry_after` is a floor: we never retry sooner
/// than the server asked, up to [`MAX_RETRY_AFTER`].
pub fn backoff_delay(attempt: u32, retry_after: Option<Duration>, jitter_ms: u64) -> Duration {
    let shift = attempt.min(10);
    let exponential = BASE_BACKOFF
        .saturating_mul(1u32 << shift)
        .min(MAX_BACKOFF);
    let jitter = Duration::from_millis(jitter_ms % (MAX_JITTER_MS + 1));
    let own = exponential.saturating_add(jitter);
    match retry_after {
        Some(server) => own.max(server.min(MAX_RETRY_AFTER)),
        None => own,
    }
}

/// Cheap jitter source: sub-second clock bits are plenty for spreading
/// retries, no RNG dependency needed.
pub fn jitter_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| (d.subsec_nanos() as u64) % (MAX_JITTER_MS + 1))
        .unwrap_or(0)
}

/// Whether an HTTP status is worth retrying after a backoff.
pub fn is_transient_status(status: u16) -> bool {
    matches!(status, 408 | 429) || (500..600).contains(&status)
}

/// Parses an IMF-fixdate (`Wed, 21 Oct 2015 07:28:00 GMT`) to Unix seconds.
/// The weekday name is not checked against the date, matching HTTP parsers.
fn parse_http_date(value: &str) -> Option<u64> {
    // "Wed, 21 Oct 2015 07:28:00 GMT"
    let rest = value.split_once(", ")?.1;
    let mut parts = rest.split_whitespace();
    let day: u64 = parts.next()?.parse().ok()?;
    let month = match parts.next()? {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts.next()?.parse().ok()?;
    let mut time = parts.next()?.split(':');
    let hour: u64 = time.next()?.parse().ok()?;
    let minute: u64 = time.next()?.parse().ok()?;
    let second: u64 = time.next()?.parse().ok()?;
    if parts.next() != Some("GMT") || day == 0 || day > 31 || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    // Days from civil date (Howard Hinnant's algorithm), epoch 1970-01-01.
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 } as i64;
    let doy = (153 * mp + 2) / 5 + day as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    if days < 0 {
        return None;
    }
    Some(days as u64 * 86_400 + hour * 3_600 + minute * 60 + second)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_delta_seconds() {
        assert_eq!(parse_retry_after("120", 0), Some(Duration::from_secs(120)));
        assert_eq!(parse_retry_after(" 5 ", 0), Some(Duration::from_secs(5)));
        assert_eq!(parse_retry_after("0", 0), Some(Duration::ZERO));
        // Absurd values are capped, not honoured literally.
        assert_eq!(parse_retry_after("999999", 0), Some(MAX_RETRY_AFTER));
        assert_eq!(parse_retry_after("", 0), None);
        assert_eq!(parse_retry_after("soon", 0), None);
        assert_eq!(parse_retry_after("-5", 0), None);
    }

    #[test]
    fn retry_after_http_date() {
        // Wed, 21 Oct 2015 07:28:00 GMT == 1445412480.
        let date = "Wed, 21 Oct 2015 07:28:00 GMT";
        assert_eq!(
            parse_retry_after(date, 1_445_412_480 - 90),
            Some(Duration::from_secs(90))
        );
        // A date in the past means retry now.
        assert_eq!(
            parse_retry_after(date, 1_445_412_480 + 10),
            Some(Duration::ZERO)
        );
        assert_eq!(parse_retry_after("Wed, 21 Foo 2015 07:28:00 GMT", 0), None);
        assert_eq!(parse_retry_after("21 Oct 2015 07:28:00 GMT", 0), None);
    }

    #[test]
    fn backoff_grows_caps_and_respects_the_server() {
        assert_eq!(backoff_delay(0, None, 0), Duration::from_millis(500));
        assert_eq!(backoff_delay(1, None, 0), Duration::from_secs(1));
        assert_eq!(backoff_delay(2, None, 100), Duration::from_millis(2_100));
        assert_eq!(backoff_delay(20, None, 0), MAX_BACKOFF);
        // Jitter is bounded.
        assert!(backoff_delay(0, None, u64::MAX) <= Duration::from_millis(750));
        // The server's word is a floor, even past our own cap.
        assert_eq!(
            backoff_delay(0, Some(Duration::from_secs(120)), 0),
            Duration::from_secs(120)
        );
        assert_eq!(
            backoff_delay(0, Some(Duration::from_secs(86_400)), 0),
            MAX_RETRY_AFTER
        );
        // A short Retry-After does not shorten our own backoff.
        assert_eq!(
            backoff_delay(3, Some(Duration::from_secs(1)), 0),
            Duration::from_secs(4)
        );
    }

    #[test]
    fn transient_statuses() {
        for status in [408, 429, 500, 502, 503, 599] {
            assert!(is_transient_status(status), "{status}");
        }
        for status in [200, 400, 401, 403, 404] {
            assert!(!is_transient_status(status), "{status}");
        }
    }
}
