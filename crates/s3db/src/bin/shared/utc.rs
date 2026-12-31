//! Times as this program shows and takes them. It shows them in UTC, and saying so, and takes none that doesn't say its
//! zone: that of the machine isn't looked at.

use anyhow::{Context, Result};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// `2026-12-31T23:59:59Z`.
pub fn format_ms(ms: u64) -> String {
    let seconds = ms / 1000;
    let (days, second) = (seconds / 86400, seconds % 86400);
    // From the first of March of the year 0, so that the day a leap year adds is the last of its year.
    let days = days + 719_468;
    let (era, day_of_era) = (days / 146_097, days % 146_097);
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1;
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    };
    let year = era * 400 + year_of_era + u64::from(month <= 2);
    let (hour, minute, second) = (second / 3600, second / 60 % 60, second % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

pub fn format(time: SystemTime) -> String {
    let since_epoch = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    format_ms(u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX))
}

/// `2026-12-31T23:59:59Z`, or with what its zone is from UTC, as in `2027-01-01T00:59:59+01:00`.
pub fn parse(text: &str) -> Result<SystemTime> {
    parse_seconds(text)
        .and_then(|seconds| UNIX_EPOCH.checked_add(Duration::from_secs(seconds)))
        .with_context(|| {
            format!(
                "{text:?} isn't a time with its zone: write it in UTC, as 2026-12-31T23:59:59Z, or with what the zone is \
                 from UTC, as 2027-01-01T00:59:59+01:00"
            )
        })
}

fn parse_seconds(text: &str) -> Option<u64> {
    let (time, zone) = text.split_at_checked(19)?;
    let zone_seconds = match zone.split_at_checked(1)? {
        ("Z", "") => 0,
        // By RFC 3339, the zone isn't known.
        ("-", "00:00") => return None,
        (sign @ ("+" | "-"), offset) => {
            let [hours, minutes] = numbers(offset, ':', [2, 2])?;
            if hours > 23 || minutes > 59 {
                return None;
            }
            let seconds = i64::try_from(hours * 3600 + minutes * 60).ok()?;
            if sign == "+" { seconds } else { -seconds }
        }
        _ => return None,
    };
    let (date, clock) = time.split_once('T')?;
    let [year, month, day] = numbers(date, '-', [4, 2, 2])?;
    let [hour, minute, second] = numbers(clock, ':', [2, 2, 2])?;
    if year < 1970 || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let is_leap = |year: u64| year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let days_in = |month: u64| match month {
        2 => 28 + u64::from(is_leap(year)),
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => 0,
    };
    if day == 0 || day > days_in(month) {
        return None;
    }
    let of_earlier_years: u64 = (1970..year).map(|year| 365 + u64::from(is_leap(year))).sum();
    let of_earlier_months: u64 = (1..month).map(days_in).sum();
    let days = of_earlier_years + of_earlier_months + day - 1;
    let seconds = days * 86400 + hour * 3600 + minute * 60 + second;
    seconds.checked_add_signed(-zone_seconds)
}

/// The numbers of `text`, which have exactly these digits each.
fn numbers<const N: usize>(text: &str, separator: char, digits: [usize; N]) -> Option<[u64; N]> {
    let mut parts = text.split(separator);
    let mut found = [0; N];
    for (number, digits) in found.iter_mut().zip(digits) {
        let part = parts.next()?;
        // `parse` would take a sign too.
        if part.len() != digits || !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        *number = part.parse().ok()?;
    }
    parts.next().is_none().then_some(found)
}
