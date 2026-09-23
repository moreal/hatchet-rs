//! The retry policy for REST calls, which follows the official Go SDK's
//! (`pkg/client/retry/rest.go`, `backoff.go`) rather than this workspace's
//! gRPC one: only a bodiless `GET` is retried, on a transport error or a
//! 429/502/503/504, at most five attempts in all, with a full-jitter delay
//! whose cap starts at 250 ms and doubles up to 5 s. A 429 that carries a
//! `Retry-After` of at most 5 s is waited out exactly instead — neither
//! supported engine was observed to send one, so the jitter is the path
//! that actually runs.
//!
//! A `POST`, `PATCH` or `DELETE` is sent once: creating a cron or cancelling
//! runs twice because the first answer was lost would be worse than the
//! error.

use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use crate::Method;

/// Attempts in total, the first included.
pub(crate) const MAX_ATTEMPTS: u32 = 5;
/// How long one attempt may take, answer included.
pub(crate) const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
const BASE_DELAY: Duration = Duration::from_millis(250);
const MAX_DELAY: Duration = Duration::from_secs(5);
const MAX_RETRY_AFTER: Duration = Duration::from_secs(5);

/// Whether a request may be sent more than once at all.
pub(crate) fn may_retry(method: Method, has_body: bool) -> bool {
    method == Method::Get && !has_body
}

/// Whether an answer with this status is worth asking again for.
pub(crate) fn is_retryable_status(status: u16) -> bool {
    matches!(status, 429 | 502 | 503 | 504)
}

/// Upper bound of the delay before retry number `retry` (0-based):
/// 250 ms, 500 ms, 1 s, 2 s, then 4 s, capped at 5 s.
pub(crate) fn backoff_cap(retry: u32) -> Duration {
    BASE_DELAY
        .saturating_mul(2_u32.saturating_pow(retry))
        .min(MAX_DELAY)
}

/// A delay in `[0, cap]` picked by `random`.
pub(crate) fn full_jitter(cap: Duration, random: u64) -> Duration {
    let cap_nanos = u64::try_from(cap.as_nanos()).unwrap_or(u64::MAX);
    Duration::from_nanos(random % cap_nanos.saturating_add(1).max(1))
}

/// The delay a `Retry-After` header asks for, if it is one this policy
/// honours: delta-seconds or an IMF-fixdate, at most 5 s away. A date in
/// the past means "now".
pub(crate) fn retry_after(header: Option<&str>, now: SystemTime) -> Option<Duration> {
    let header = header?.trim();
    let delay = match header.parse::<u64>() {
        Ok(seconds) => Duration::from_secs(seconds),
        Err(_) => crate::time::parse_http_date(header)?
            .duration_since(now)
            .unwrap_or(Duration::ZERO),
    };
    (delay <= MAX_RETRY_AFTER).then_some(delay)
}

/// How long to wait before retry number `retry` after `status` (or a
/// transport error, when `None`).
pub(crate) fn delay_before(
    retry: u32,
    status: Option<u16>,
    retry_after_header: Option<&str>,
) -> Duration {
    if status == Some(429)
        && let Some(delay) = retry_after(retry_after_header, SystemTime::now())
    {
        return delay;
    }
    full_jitter(backoff_cap(retry), random())
}

/// A fresh pseudo-random number. `RandomState` is seeded per process from
/// the OS and its keys advance per instance, so hashing a counter is enough
/// for jitter — no `rand` dependency.
fn random() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    RandomState::new().hash_one(COUNTER.fetch_add(1, Ordering::Relaxed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::UNIX_EPOCH;

    #[test]
    fn only_a_bodiless_get_may_be_retried() {
        assert!(may_retry(Method::Get, false));
        assert!(!may_retry(Method::Get, true));
        for method in [Method::Post, Method::Patch, Method::Delete] {
            assert!(!may_retry(method, false), "{method:?}");
        }
    }

    #[test]
    fn retryable_statuses_are_go_s_four_and_not_500() {
        for status in [429, 502, 503, 504] {
            assert!(is_retryable_status(status), "{status}");
        }
        for status in [200, 400, 401, 403, 404, 500, 501] {
            assert!(!is_retryable_status(status), "{status}");
        }
    }

    #[test]
    fn the_cap_doubles_from_a_quarter_second_up_to_five() {
        let caps: Vec<u128> = (0..7).map(|retry| backoff_cap(retry).as_millis()).collect();
        assert_eq!(caps, [250, 500, 1000, 2000, 4000, 5000, 5000]);
        assert_eq!(backoff_cap(u32::MAX), MAX_DELAY);
    }

    #[test]
    fn full_jitter_stays_within_the_cap() {
        let cap = Duration::from_millis(250);
        for random in [0, 1, 250_000_000, 250_000_001, u64::MAX] {
            assert!(full_jitter(cap, random) <= cap, "{random}");
        }
        assert_eq!(full_jitter(cap, 250_000_000), cap);
        assert_eq!(full_jitter(Duration::ZERO, 12345), Duration::ZERO);
    }

    #[test]
    fn random_numbers_differ() {
        let draws: std::collections::HashSet<u64> = (0..16).map(|_| random()).collect();
        assert!(draws.len() > 1);
    }

    #[test]
    fn retry_after_takes_seconds_or_a_near_date_and_nothing_past_five_seconds() {
        let now = UNIX_EPOCH + Duration::from_secs(784_111_777);
        assert_eq!(retry_after(Some("3"), now), Some(Duration::from_secs(3)));
        assert_eq!(retry_after(Some(" 0 "), now), Some(Duration::ZERO));
        assert_eq!(retry_after(Some("6"), now), None);
        assert_eq!(retry_after(Some("-1"), now), None);
        assert_eq!(retry_after(Some("soon"), now), None);
        assert_eq!(retry_after(None, now), None);
        assert_eq!(
            retry_after(Some("Sun, 06 Nov 1994 08:49:40 GMT"), now),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            retry_after(Some("Sun, 06 Nov 1994 08:49:30 GMT"), now),
            Some(Duration::ZERO)
        );
        assert_eq!(
            retry_after(Some("Sun, 06 Nov 1994 09:49:37 GMT"), now),
            None
        );
    }

    #[test]
    fn a_429_with_retry_after_waits_exactly_that_and_other_statuses_ignore_it() {
        assert_eq!(
            delay_before(3, Some(429), Some("2")),
            Duration::from_secs(2)
        );
        assert!(delay_before(0, Some(503), Some("2")) <= backoff_cap(0));
        assert!(delay_before(0, Some(429), Some("60")) <= backoff_cap(0));
        assert!(delay_before(1, None, None) <= backoff_cap(1));
    }
}
