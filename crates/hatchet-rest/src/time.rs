//! Timestamps on the wire: RFC 3339 for the API, IMF-fixdate for
//! `Retry-After`. No date crate: the conversions below are all this crate
//! needs. Date arithmetic uses Howard Hinnant's public `days_from_civil` /
//! `civil_from_days` formulas.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SECONDS_PER_DAY: i64 = 86_400;

/// `2026-09-26T08:30:00.25Z`. UTC; the fraction appears only when it is
/// non-zero and keeps no trailing zeros (Go's `RFC3339Nano` shape, which the
/// engine parses).
pub(crate) fn format_rfc3339(time: SystemTime) -> String {
    let (seconds, nanos) = to_unix(time);
    let days = seconds.div_euclid(SECONDS_PER_DAY);
    let in_day = seconds.rem_euclid(SECONDS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let mut out = format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}",
        in_day / 3600,
        in_day % 3600 / 60,
        in_day % 60
    );
    if nanos != 0 {
        let fraction = format!("{nanos:09}");
        out.push('.');
        out.push_str(fraction.trim_end_matches('0'));
    }
    out.push('Z');
    out
}

/// Parses `YYYY-MM-DDTHH:MM:SS[.fraction](Z|±HH:MM)`. `None` for anything
/// else, including an out-of-range field. More than nine fraction digits
/// are truncated to nanoseconds.
pub(crate) fn parse_rfc3339(text: &str) -> Option<SystemTime> {
    let bytes = text.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year = digits(text, 0, 4)?;
    let month = digits(text, 5, 7)?;
    let day = digits(text, 8, 10)?;
    let hour = digits(text, 11, 13)?;
    let minute = digits(text, 14, 16)?;
    let second = digits(text, 17, 19)?;
    if !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }

    let mut rest = text.get(19..)?;
    let mut nanos = 0_u32;
    if let Some(fraction) = rest.strip_prefix('.') {
        let count = fraction.bytes().take_while(u8::is_ascii_digit).count();
        if count == 0 {
            return None;
        }
        let kept = &fraction[..count.min(9)];
        let scale = 10_u32.pow(9 - u32::try_from(kept.len()).ok()?);
        nanos = kept.parse::<u32>().ok()? * scale;
        rest = &fraction[count..];
    }
    let offset = match rest {
        "Z" | "z" => 0,
        _ => {
            let sign = match rest.as_bytes().first()? {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            if rest.len() != 6 || rest.as_bytes()[3] != b':' {
                return None;
            }
            sign * (digits(rest, 1, 3)? * 3600 + digits(rest, 4, 6)? * 60)
        }
    };
    // A leap second is folded into the next one, as Go's time package does.
    let seconds = days_from_civil(year, month, day) * SECONDS_PER_DAY
        + hour * 3600
        + minute * 60
        + second.min(59)
        + i64::from(second == 60)
        - offset;
    from_unix(seconds, nanos)
}

/// Parses an IMF-fixdate, `Sun, 06 Nov 1994 08:49:37 GMT` — the one
/// HTTP-date form RFC 9110 requires senders to use.
pub(crate) fn parse_http_date(text: &str) -> Option<SystemTime> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let parts: Vec<&str> = text.split_ascii_whitespace().collect();
    let [_weekday, day, month, year, clock, "GMT"] = parts.as_slice() else {
        return None;
    };
    let month = i64::try_from(MONTHS.iter().position(|name| name == month)? + 1).ok()?;
    if day.len() != 2 || year.len() != 4 {
        return None;
    }
    let day = digits(day, 0, 2)?;
    let year = digits(year, 0, 4)?;
    let clock_bytes = clock.as_bytes();
    if clock_bytes.len() != 8 || clock_bytes[2] != b':' || clock_bytes[5] != b':' {
        return None;
    }
    let (hour, minute, second) = (
        digits(clock, 0, 2)?,
        digits(clock, 3, 5)?,
        digits(clock, 6, 8)?,
    );
    if day < 1 || day > days_in_month(year, month) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    from_unix(
        days_from_civil(year, month, day) * SECONDS_PER_DAY + hour * 3600 + minute * 60 + second,
        0,
    )
}

/// Deserializes a required RFC 3339 timestamp.
pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<SystemTime, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize as _;
    use serde::de::Error as _;
    let text = String::deserialize(deserializer)?;
    parse_rfc3339(&text)
        .ok_or_else(|| D::Error::custom(format!("not an RFC 3339 timestamp: {text:?}")))
}

/// Deserializes an optional RFC 3339 timestamp. Absent, `null`, `""` and
/// Go's zero time (`0001-01-01T00:00:00Z`, which the engine sends for a
/// timestamp nobody set — observed on both supported engines) all read as
/// `None`.
// Test-only until its first caller, the runs bundle, lands.
#[cfg(test)]
pub(crate) fn deserialize_option<'de, D>(deserializer: D) -> Result<Option<SystemTime>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize as _;
    use serde::de::Error as _;
    let Some(text) = Option::<String>::deserialize(deserializer)? else {
        return Ok(None);
    };
    if text.is_empty() || text.starts_with("0001-01-01T00:00:00") {
        return Ok(None);
    }
    parse_rfc3339(&text)
        .map(Some)
        .ok_or_else(|| D::Error::custom(format!("not an RFC 3339 timestamp: {text:?}")))
}

fn digits(text: &str, start: usize, end: usize) -> Option<i64> {
    let part = text.get(start..end)?;
    if !part.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    part.parse().ok()
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = (if year >= 0 { year } else { year - 399 }) / 400;
    let year_of_era = year - era * 400;
    let day_of_year = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The inverse of [`days_from_civil`].
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = (if days >= 0 { days } else { days - 146_096 }) / 146_097;
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn to_unix(time: SystemTime) -> (i64, u32) {
    match time.duration_since(UNIX_EPOCH) {
        Ok(after) => (
            i64::try_from(after.as_secs()).unwrap_or(i64::MAX),
            after.subsec_nanos(),
        ),
        Err(before) => {
            let before = before.duration();
            let seconds = i64::try_from(before.as_secs()).unwrap_or(i64::MAX);
            match before.subsec_nanos() {
                0 => (-seconds, 0),
                nanos => (-seconds - 1, 1_000_000_000 - nanos),
            }
        }
    }
}

fn from_unix(seconds: i64, nanos: u32) -> Option<SystemTime> {
    let whole = if seconds >= 0 {
        UNIX_EPOCH.checked_add(Duration::from_secs(seconds.unsigned_abs()))?
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_secs(seconds.unsigned_abs()))?
    };
    whole.checked_add(Duration::from_nanos(u64::from(nanos)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(seconds: i64, nanos: u32) -> SystemTime {
        from_unix(seconds, nanos).unwrap()
    }

    #[test]
    fn formats_utc_with_a_trimmed_fraction() {
        assert_eq!(format_rfc3339(UNIX_EPOCH), "1970-01-01T00:00:00Z");
        assert_eq!(format_rfc3339(at(1_790_411_400, 0)), "2026-09-26T08:30:00Z");
        assert_eq!(
            format_rfc3339(at(1_790_411_400, 250_000_000)),
            "2026-09-26T08:30:00.25Z"
        );
        assert_eq!(
            format_rfc3339(at(1_790_411_400, 1)),
            "2026-09-26T08:30:00.000000001Z"
        );
        assert_eq!(format_rfc3339(at(951_782_400, 0)), "2000-02-29T00:00:00Z");
        assert_eq!(
            format_rfc3339(at(-1, 500_000_000)),
            "1969-12-31T23:59:59.5Z"
        );
    }

    #[test]
    fn parses_what_it_formats() {
        for (seconds, nanos) in [
            (0, 0),
            (1_790_411_400, 250_000_000),
            (951_782_400, 7),
            (-86_401, 3),
        ] {
            let time = at(seconds, nanos);
            assert_eq!(
                parse_rfc3339(&format_rfc3339(time)),
                Some(time),
                "{seconds}.{nanos}"
            );
        }
    }

    #[test]
    fn parses_offsets_and_the_fractions_the_engine_writes() {
        assert_eq!(
            parse_rfc3339("2026-09-26T17:30:00+09:00"),
            Some(at(1_790_411_400, 0))
        );
        assert_eq!(
            parse_rfc3339("2026-09-26T08:30:00.123456789123Z"),
            Some(at(1_790_411_400, 123_456_789))
        );
        assert_eq!(
            parse_rfc3339("2026-09-26t08:30:00z"),
            Some(at(1_790_411_400, 0))
        );
        // Observed shapes (Task 0 (e)): 4 and 6 fraction digits.
        assert_eq!(
            parse_rfc3339("2026-09-26T08:30:00.8364Z"),
            Some(at(1_790_411_400, 836_400_000))
        );
        assert_eq!(
            parse_rfc3339("2026-09-26T08:30:00.171789Z"),
            Some(at(1_790_411_400, 171_789_000))
        );
    }

    #[test]
    fn rejects_malformed_or_out_of_range_timestamps() {
        for bad in [
            "",
            "2026-09-26",
            "2026-09-26T08:30:00",
            "2026-13-01T00:00:00Z",
            "2026-02-30T00:00:00Z",
            "2026-09-26T24:00:00Z",
            "2026-09-26T08:30:00.Z",
            "2026-09-26T08:30:00+0900",
            "2026-09-26 08:30:00Z",
            "２026-09-26T08:30:00Z",
        ] {
            assert_eq!(parse_rfc3339(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn parses_an_imf_fixdate() {
        assert_eq!(
            parse_http_date("Sun, 06 Nov 1994 08:49:37 GMT"),
            Some(at(784_111_777, 0))
        );
        assert_eq!(parse_http_date("Sunday, 06-Nov-94 08:49:37 GMT"), None);
        assert_eq!(parse_http_date("Sun, 06 Nov 1994 08:49:37 UTC"), None);
        assert_eq!(parse_http_date("Sun, +6 Nov 1994 08:49:37 GMT"), None);
    }

    #[test]
    fn an_optional_timestamp_reads_go_zero_and_empty_as_none() {
        #[derive(serde::Deserialize)]
        struct T {
            #[serde(default, deserialize_with = "deserialize_option")]
            at: Option<SystemTime>,
        }
        for json in [
            r#"{}"#,
            r#"{"at":null}"#,
            r#"{"at":""}"#,
            r#"{"at":"0001-01-01T00:00:00Z"}"#,
        ] {
            let t: T = serde_json::from_str(json).unwrap();
            assert_eq!(t.at, None, "{json}");
        }
        let t: T = serde_json::from_str(r#"{"at":"1970-01-01T00:00:01Z"}"#).unwrap();
        assert_eq!(t.at, Some(at(1, 0)));
        assert!(serde_json::from_str::<T>(r#"{"at":"yesterday"}"#).is_err());
    }
}
