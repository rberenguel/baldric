//! Pure-Rust 5-field cron expression evaluator with IANA timezone support.

use anyhow::{bail, Result};
use chrono::{DateTime, Datelike, Duration, LocalResult, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use std::collections::BTreeSet;

#[derive(Debug, Clone)]
pub struct ParsedCron {
    pub minutes: BTreeSet<u32>,
    pub hours: BTreeSet<u32>,
    pub doms: BTreeSet<u32>,
    pub months: BTreeSet<u32>,
    pub dows: BTreeSet<u32>,
    pub dom_wild: bool,
    pub dow_wild: bool,
}

fn parse_field(field: &str, min_val: u32, max_val: u32, sunday_seven: bool) -> Result<BTreeSet<u32>> {
    let mut values = BTreeSet::new();
    for raw_part in field.split(',') {
        let part = raw_part.trim();
        if part.is_empty() {
            bail!("Empty cron field segment in '{field}'");
        }
        let (base, step) = if let Some((b, s_str)) = part.split_once('/') {
            let st: u32 = s_str
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid cron step: '{part}'"))?;
            if st == 0 {
                bail!("Cron step must be positive: '{part}'");
            }
            (b, st)
        } else {
            (part, 1u32)
        };

        let (mut start, mut end) = if base == "*" {
            (min_val, max_val)
        } else if let Some((s_str, e_str)) = base.split_once('-') {
            let s: u32 = s_str
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid cron range start: '{part}'"))?;
            let e: u32 = e_str
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid cron range end: '{part}'"))?;
            (s, e)
        } else {
            let v: u32 = base
                .parse()
                .map_err(|_| anyhow::anyhow!("Invalid cron value: '{part}'"))?;
            (v, v)
        };

        if sunday_seven {
            if start == 7 {
                start = 0;
            }
            if end == 7 {
                end = 0;
            }
            if start > end && end == 0 {
                // e.g. 5-7 -> Fri, Sat, Sun
                let mut v = start;
                while v < 7 {
                    values.insert(v);
                    v += step;
                }
                values.insert(0);
                continue;
            }
        }

        if start < min_val || end > max_val || start > end {
            bail!("Cron value out of range [{min_val}..{max_val}]: '{part}'");
        }
        let mut v = start;
        while v <= end {
            values.insert(v);
            v += step;
        }
    }
    Ok(values)
}

pub fn parse_cron(expr: &str) -> Result<ParsedCron> {
    let parts: Vec<&str> = expr.split_whitespace().collect();
    if parts.len() != 5 {
        bail!(
            "Cron expression must have 5 fields, got {}: '{}'",
            parts.len(),
            expr
        );
    }
    let minutes = parse_field(parts[0], 0, 59, false)?;
    let hours = parse_field(parts[1], 0, 23, false)?;
    let doms = parse_field(parts[2], 1, 31, false)?;
    let months = parse_field(parts[3], 1, 12, false)?;
    let dows = parse_field(parts[4], 0, 6, true)?;
    Ok(ParsedCron {
        minutes,
        hours,
        doms,
        months,
        dows,
        dom_wild: parts[2].trim() == "*",
        dow_wild: parts[4].trim() == "*",
    })
}

fn resolve_local(tz: Tz, y: i32, m: u32, d: u32, h: u32, min: u32) -> Option<DateTime<Tz>> {
    match tz.with_ymd_and_hms(y, m, d, h, min, 0) {
        LocalResult::Single(dt) => Some(dt),
        LocalResult::Ambiguous(first, _) => Some(first),
        LocalResult::None => None,
    }
}

pub fn next_cron_time(expr: &str, after_utc: DateTime<Utc>, tz_name: &str) -> Result<DateTime<Utc>> {
    let parsed = parse_cron(expr)?;
    let tz: Tz = tz_name
        .parse()
        .map_err(|_| anyhow::anyhow!("Invalid timezone: '{tz_name}'"))?;

    let after_local = after_utc.with_timezone(&tz);
    // Truncate to minute and step +1 minute
    let mut current = (after_local
        - Duration::seconds(after_local.second() as i64)
        - Duration::nanoseconds(after_local.nanosecond() as i64))
        + Duration::minutes(1);

    let limit = current + Duration::days(366 * 4);
    while current <= limit {
        if !parsed.months.contains(&current.month()) {
            let (ny, nm) = if current.month() == 12 {
                (current.year() + 1, 1)
            } else {
                (current.year(), current.month() + 1)
            };
            if let Some(next_m) = resolve_local(tz, ny, nm, 1, 0, 0) {
                current = next_m;
            } else {
                current += Duration::days(1);
            }
            continue;
        }

        let dom_match = parsed.doms.contains(&current.day());
        let dow_match = parsed
            .dows
            .contains(&current.weekday().num_days_from_sunday());
        let day_ok = if parsed.dom_wild && parsed.dow_wild {
            true
        } else if parsed.dom_wild {
            dow_match
        } else if parsed.dow_wild {
            dom_match
        } else {
            dom_match || dow_match
        };

        if !day_ok {
            let next_day = current + Duration::days(1);
            if let Some(start_of_day) =
                resolve_local(tz, next_day.year(), next_day.month(), next_day.day(), 0, 0)
            {
                current = start_of_day;
            } else {
                current = next_day;
            }
            continue;
        }

        if !parsed.hours.contains(&current.hour()) {
            let next_h = current + Duration::hours(1);
            current = next_h - Duration::minutes(next_h.minute() as i64);
            continue;
        }

        if !parsed.minutes.contains(&current.minute()) {
            current += Duration::minutes(1);
            continue;
        }

        return Ok(current.with_timezone(&Utc));
    }

    bail!("Could not find next occurrence for cron '{expr}' within 4 years")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daily_with_timezone() {
        let after = Utc.with_ymd_and_hms(2026, 12, 11, 10, 0, 0).unwrap();
        let nxt = next_cron_time("0 3 * * *", after, "Europe/Zurich").unwrap();
        // Dec in Europe/Zurich is UTC+1 -> 03:00 CET = 02:00 UTC next day
        assert_eq!(nxt, Utc.with_ymd_and_hms(2026, 12, 12, 2, 0, 0).unwrap());
    }

    #[test]
    fn step_and_weekdays() {
        let after = Utc.with_ymd_and_hms(2026, 12, 11, 10, 2, 0).unwrap();
        let nxt = next_cron_time("*/15 9-17 * * 1-5", after, "UTC").unwrap();
        assert_eq!(nxt, Utc.with_ymd_and_hms(2026, 12, 11, 10, 15, 0).unwrap());
    }

    #[test]
    fn invalid_cron_errors() {
        assert!(parse_cron("0 3 * *").is_err());
        assert!(parse_cron("99 * * * *").is_err());
        assert!(parse_cron("*/0 * * * *").is_err());
    }
}
