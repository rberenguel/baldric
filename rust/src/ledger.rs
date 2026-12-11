//! Action Ledger rendering (`LEDGER.md`), Telegram formatting, duration parsing, and maintenance.

use anyhow::{bail, Result};
use chrono::{DateTime, Duration, Utc};
use regex::Regex;
use serde::Serialize;
use std::sync::OnceLock;
use std::time::Duration as StdDuration;

use crate::config::BaldricPaths;
use crate::db::{utc_now_iso, BaldricDB, LedgerItem};
use crate::locks::acquire_lock;
use crate::memory::atomic_write_text;

fn duration_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)^(\d+)([smhd])$").unwrap())
}

pub fn parse_duration(spec: &str) -> Result<Duration> {
    let cap = duration_re().captures(spec.trim()).ok_or_else(|| {
        anyhow::anyhow!("Invalid duration '{spec}'; expected e.g. 30m, 4h, 2d, 90s")
    })?;
    let qty: i64 = cap[1].parse()?;
    match cap[2].to_lowercase().as_str() {
        "s" => Ok(Duration::seconds(qty)),
        "m" => Ok(Duration::minutes(qty)),
        "h" => Ok(Duration::hours(qty)),
        "d" => Ok(Duration::days(qty)),
        _ => bail!("Invalid duration unit in '{spec}'"),
    }
}

fn priority_label(p: i64) -> &'static str {
    match p {
        0 => "P0 — Urgent / Today",
        1 => "P1 — High / Needs Attention",
        2 => "P2 — Normal",
        _ => "P3 — Low / Someday",
    }
}

fn fmt_ledger_item_md(it: &LedgerItem) -> String {
    let mut bits = vec![
        format!("`{}`", it.id),
        format!("[{}]", it.status),
        it.title.clone(),
    ];
    if let Some(d) = it.due_at.as_deref().filter(|s| !s.is_empty()) {
        bits.push(format!("(due: {d})"));
    }
    if !it.waiting_on.is_empty() {
        bits.push(format!("(waiting: {})", it.waiting_on));
    }
    if let Some(sn) = it.snooze_until.as_deref().filter(|s| !s.is_empty()) {
        bits.push(format!("(snoozed until: {sn})"));
    }
    if it.surface_count > 0 {
        bits.push(format!("[surfaced {}x]", it.surface_count));
    }
    bits.push(format!("— {}", it.provenance));
    format!("- {}", bits.join(" "))
}

pub fn render_ledger_markdown(paths: &BaldricPaths, db: &BaldricDB) -> Result<String> {
    let active = db.list_ledger_items(Some(&["open", "in_progress"]), false, 200)?;
    let waiting = db.list_ledger_items(Some(&["waiting"]), false, 100)?;
    let snoozed = db.list_ledger_items(Some(&["snoozed"]), false, 100)?;

    let mut lines = vec![
        "# Action Ledger".to_string(),
        format!(
            "<!-- Generated from baldric.db at {}. Mutate via `baldric ledger ...` or Telegram commands. -->",
            utc_now_iso()
        ),
        String::new(),
    ];

    let mut has_any = false;
    for prio in 0..=3 {
        let bucket: Vec<&LedgerItem> = active.iter().filter(|it| it.priority == prio).collect();
        if !bucket.is_empty() {
            has_any = true;
            lines.push(format!("## {}", priority_label(prio)));
            for it in bucket {
                lines.push(fmt_ledger_item_md(it));
            }
            lines.push(String::new());
        }
    }

    if !waiting.is_empty() {
        has_any = true;
        lines.push("## Waiting / Blocked".into());
        for it in &waiting {
            lines.push(fmt_ledger_item_md(it));
        }
        lines.push(String::new());
    }

    if !snoozed.is_empty() {
        has_any = true;
        lines.push("## Snoozed".into());
        for it in &snoozed {
            lines.push(fmt_ledger_item_md(it));
        }
        lines.push(String::new());
    }

    if !has_any {
        lines.push("_No active action items._".into());
        lines.push(String::new());
    }

    let content = lines.join("\n");
    let _guard = acquire_lock(&paths.locks_dir(), "LEDGER.md", StdDuration::from_secs(10))?;
    atomic_write_text(&paths.ledger_file(), &content)?;
    Ok(content)
}

pub fn format_ledger_telegram(db: &BaldricDB, limit: usize) -> Result<String> {
    let items = db.list_ledger_items(Some(&["open", "in_progress", "waiting"]), false, limit)?;
    if items.is_empty() {
        return Ok("Action ledger is clear — nothing pending.".into());
    }
    let mut lines = vec!["**Action Ledger**".to_string()];
    for it in items {
        let due = it
            .due_at
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|d| format!(" (due {})", &d[..10.min(d.len())]))
            .unwrap_or_default();
        let wait = if !it.waiting_on.is_empty() {
            format!(" _(waiting: {})_", it.waiting_on)
        } else {
            String::new()
        };
        lines.push(format!(
            "- `{}` **P{}** [{}] {}{}{}",
            it.id, it.priority, it.status, it.title, due, wait
        ));
    }
    lines.push("\n_Quick actions: `/done L-001`, `/snooze L-001 2d`, `/p0 L-001`_".into());
    Ok(lines.join("\n"))
}

#[derive(Debug, Clone, Serialize)]
pub struct MaintenanceResult {
    pub woken_snoozes: Vec<String>,
    pub escalated_overdue: Vec<String>,
}

pub fn ledger_maintenance(
    paths: &BaldricPaths,
    db: &BaldricDB,
    now_utc: Option<DateTime<Utc>>,
) -> Result<MaintenanceResult> {
    let woken = db.wake_expired_snoozes(now_utc)?;
    let escalated = db.escalate_overdue_items(now_utc)?;
    render_ledger_markdown(paths, db)?;
    Ok(MaintenanceResult {
        woken_snoozes: woken,
        escalated_overdue: escalated,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_durations() {
        assert_eq!(parse_duration("30m").unwrap(), Duration::minutes(30));
        assert_eq!(parse_duration("4h").unwrap(), Duration::hours(4));
        assert_eq!(parse_duration("2d").unwrap(), Duration::days(2));
        assert!(parse_duration("bad").is_err());
    }
}
