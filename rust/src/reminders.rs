//! Apple Reminders integration via native Swift EventKit helper (`baldric-reminders`).
//!
//! Phase 1:
//! - Inbound deterministic sync (0 LLM tokens): pulls reminders from configured list(s) into `ledger_items`.
//! - Completion write-back: when an Apple Reminders-sourced ledger item is marked `done` in Baldric
//!   (via Telegram `/done` or Overseer `baldric ledger update`), marks it completed in Apple Reminders.

use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::process::Command;

use crate::config::{expand_tilde, BaldricConfig};
use crate::db::{utc_now_iso, BaldricDB, LedgerUpdate, NewLedgerItem};
use crate::ledger::render_ledger_markdown;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthStatus {
    pub status: String,
    pub granted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReminderListInfo {
    pub id: String,
    pub title: String,
    pub source: String,
    pub allows_modifications: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppleReminder {
    pub external_id: String,
    #[serde(default)]
    pub calendar_item_id: String,
    pub list: String,
    pub title: String,
    #[serde(default)]
    pub notes: String,
    #[serde(default)]
    pub is_completed: bool,
    pub completion_date: Option<String>,
    pub due_at: Option<String>,
    #[serde(default)]
    pub priority: i64,
    pub last_modified_at: Option<String>,
    pub creation_date: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListRemindersResponse {
    #[serde(default)]
    pub lists_matched: Vec<String>,
    #[serde(default)]
    pub reminders: Vec<AppleReminder>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompleteResponse {
    pub ok: bool,
    pub external_id: String,
    #[serde(default)]
    pub title: String,
    pub is_completed: bool,
    pub last_modified_at: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct RemindersSyncResult {
    pub enabled: bool,
    pub lists_matched: Vec<String>,
    pub fetched: usize,
    pub created: usize,
    pub updated: usize,
    pub completed_inbound: usize,
    pub completed_outbound: usize,
    pub skipped_historical_completed: usize,
    pub errors: Vec<String>,
}

pub trait RemindersClient {
    fn auth_status(&self) -> Result<AuthStatus>;
    fn auth_request(&self) -> Result<AuthStatus>;
    fn list_calendars(&self) -> Result<Vec<ReminderListInfo>>;
    fn list_reminders(
        &self,
        lists: &[String],
        completed_since_days: Option<i64>,
    ) -> Result<ListRemindersResponse>;
    fn set_completed(&self, external_id: &str, completed: bool) -> Result<CompleteResponse>;
}

pub struct SwiftRemindersClient {
    pub bin_path: PathBuf,
}

impl SwiftRemindersClient {
    pub fn from_config(cfg: &BaldricConfig) -> Self {
        let raw = cfg.apple_reminders_bin.trim();
        let bin_path = if raw.is_empty() {
            cfg.repo_root.join("bin").join("baldric-reminders")
        } else {
            expand_tilde(raw)
        };
        Self { bin_path }
    }

    fn run_json<T: for<'de> Deserialize<'de>>(&self, args: &[String]) -> Result<T> {
        if !self.bin_path.exists() {
            bail!(
                "Apple Reminders helper not found at {} (build via swift/baldric-reminders/build.sh)",
                self.bin_path.display()
            );
        }
        let output = Command::new(&self.bin_path)
            .args(args)
            .output()
            .with_context(|| format!("failed to execute {}", self.bin_path.display()))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
            let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
            let detail = if !stderr.is_empty() { stderr } else { stdout };
            bail!(
                "baldric-reminders {:?} failed (exit {:?}): {}",
                args,
                output.status.code(),
                detail
            );
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        serde_json::from_str::<T>(stdout.trim())
            .with_context(|| format!("invalid JSON from baldric-reminders: {}", stdout.trim()))
    }
}

#[derive(Deserialize)]
struct ListsWrapper {
    lists: Vec<ReminderListInfo>,
}

impl RemindersClient for SwiftRemindersClient {
    fn auth_status(&self) -> Result<AuthStatus> {
        self.run_json(&["auth-status".to_string()])
    }

    fn auth_request(&self) -> Result<AuthStatus> {
        self.run_json(&["auth-request".to_string()])
    }

    fn list_calendars(&self) -> Result<Vec<ReminderListInfo>> {
        let w: ListsWrapper = self.run_json(&["lists".to_string()])?;
        Ok(w.lists)
    }

    fn list_reminders(
        &self,
        lists: &[String],
        completed_since_days: Option<i64>,
    ) -> Result<ListRemindersResponse> {
        let mut args = vec!["list".to_string()];
        for l in lists {
            let trimmed = l.trim();
            if !trimmed.is_empty() {
                args.push("--list".to_string());
                args.push(trimmed.to_string());
            }
        }
        if let Some(days) = completed_since_days {
            args.push("--completed-since-days".to_string());
            args.push(days.max(0).to_string());
        }
        self.run_json(&args)
    }

    fn set_completed(&self, external_id: &str, completed: bool) -> Result<CompleteResponse> {
        self.run_json(&[
            "complete".to_string(),
            "--external-id".to_string(),
            external_id.to_string(),
            "--completed".to_string(),
            if completed { "true" } else { "false" }.to_string(),
        ])
    }
}

/// Map Apple EventKit priority (0=none, 1..4=high, 5=medium, 6..9=low) to Baldric P0..P3.
pub fn map_eventkit_priority(ek_priority: i64) -> i64 {
    match ek_priority {
        1..=4 => 1,
        5 => 2,
        6..=9 => 3,
        _ => 2,
    }
}

fn reminder_fingerprint(r: &AppleReminder) -> String {
    let mut hasher = Sha256::new();
    hasher.update(r.title.trim().as_bytes());
    hasher.update(b"|");
    hasher.update(r.notes.trim().as_bytes());
    hasher.update(b"|");
    hasher.update(r.due_at.as_deref().unwrap_or("").as_bytes());
    hasher.update(b"|");
    hasher.update(r.priority.to_string().as_bytes());
    hasher.update(b"|");
    hasher.update(if r.is_completed { b"1" } else { b"0" });
    format!("{:x}", hasher.finalize())
}

/// Push any pending `done` statuses for Apple Reminders-sourced ledger items back to Apple Reminders.
pub fn flush_reminder_completions(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    client_override: Option<&dyn RemindersClient>,
) -> Result<(usize, Vec<String>)> {
    if !cfg.apple_reminders_enabled || !cfg.apple_reminders_complete_writeback {
        return Ok((0, Vec::new()));
    }
    let pending = db.list_pending_reminder_completions()?;
    if pending.is_empty() {
        return Ok((0, Vec::new()));
    }
    let default_client = SwiftRemindersClient::from_config(cfg);
    let client: &dyn RemindersClient = client_override.unwrap_or(&default_client);

    let mut completed = 0;
    let mut errors = Vec::new();
    for item in pending {
        match client.set_completed(&item.reminder_ext_id, true) {
            Ok(resp) => {
                db.mark_reminder_sync_completed(
                    &item.ledger_id,
                    resp.last_modified_at.as_deref(),
                )?;
                completed += 1;
            }
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("Reminder not found") {
                    // Already deleted in Apple Reminders; stop retrying.
                    db.mark_reminder_sync_completed(&item.ledger_id, None)?;
                } else {
                    errors.push(format!("{}: {}", item.ledger_id, msg));
                }
            }
        }
    }
    Ok((completed, errors))
}

/// Run Phase 1 Apple Reminders sync:
/// 1. Write back any Baldric `done` items to Apple Reminders first (prevents stale inbound overwrite).
/// 2. Pull configured Reminders list(s) and upsert open items / mark remotely-completed items `done`.
pub fn sync_apple_reminders(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    client_override: Option<&dyn RemindersClient>,
) -> Result<RemindersSyncResult> {
    if !cfg.apple_reminders_enabled {
        return Ok(RemindersSyncResult {
            enabled: false,
            ..Default::default()
        });
    }

    let default_client = SwiftRemindersClient::from_config(cfg);
    let client: &dyn RemindersClient = client_override.unwrap_or(&default_client);

    let mut summary = RemindersSyncResult {
        enabled: true,
        ..Default::default()
    };

    // Step 1: Write back local completions to Apple Reminders before pulling.
    let (outbound_done, outbound_errs) = flush_reminder_completions(cfg, db, Some(client))?;
    summary.completed_outbound = outbound_done;
    summary.errors.extend(outbound_errs);

    // Step 2: Pull reminders from configured list(s).
    let lookback = if cfg.apple_reminders_completed_lookback_days > 0 {
        Some(cfg.apple_reminders_completed_lookback_days)
    } else {
        None
    };
    let resp = client.list_reminders(&cfg.apple_reminders_lists, lookback)?;
    summary.lists_matched = resp.lists_matched;
    summary.fetched = resp.reminders.len();

    let today = utc_now_iso()[..10].to_string();
    let mut ledger_mutated = false;

    for r in &resp.reminders {
        let ext_id = r.external_id.trim();
        let title = r.title.trim();
        if ext_id.is_empty() || title.is_empty() {
            continue;
        }

        let fp = reminder_fingerprint(r);
        let mod_at = r.last_modified_at.as_deref().unwrap_or("");
        let existing_sync = db.get_reminder_sync_by_ext_id(ext_id)?;
        let existing_ledger = db.get_ledger_item_by_source_ref("apple_reminders", ext_id)?;

        if r.is_completed {
            // Only mark done if Baldric already tracks this reminder; skip historical completed items.
            let Some(ex) = existing_ledger else {
                summary.skipped_historical_completed += 1;
                continue;
            };
            if ex.status != "done" && ex.status != "dismissed" {
                db.update_ledger_item(
                    &ex.id,
                    &LedgerUpdate {
                        status: Some("done"),
                        actor: "apple_reminders",
                        reason: "completed in Apple Reminders",
                        ..Default::default()
                    },
                )?;
                summary.completed_inbound += 1;
                ledger_mutated = true;
            }
            db.upsert_reminder_sync(&ex.id, ext_id, &r.list, true, &fp, mod_at)?;
            continue;
        }

        // Reminder is incomplete in Apple Reminders.
        if let Some(ex) = existing_ledger {
            // Fast path: fingerprint unchanged and already tracked in reminders_sync.
            if let Some(ref sync_row) = existing_sync {
                if sync_row.last_synced_hash == fp && !sync_row.reminder_completed {
                    continue;
                }
            }
            // If user already marked it done in Baldric (and writeback was disabled or failed),
            // do NOT reopen it from Reminders.
            if ex.status == "done" {
                continue;
            }
            // Preserve local workflow states (in_progress, waiting, snoozed, dismissed).
            let preserved_status = ex.status.clone();
            let prio = if ex.priority == 0 {
                // Keep overdue P0 escalation if already escalated in Baldric.
                0
            } else {
                map_eventkit_priority(r.priority)
            };
            let prov = if ex.provenance.is_empty() {
                format!("#time:{today} (src: apple_reminders:{})", r.list)
            } else {
                ex.provenance.clone()
            };
            let reason = format!("updated from Apple Reminders list '{}'", r.list);
            db.upsert_ledger_item(&NewLedgerItem {
                title,
                details: r.notes.trim(),
                status: &preserved_status,
                priority: prio,
                category: "reminder",
                source: "apple_reminders",
                source_ref: Some(ext_id),
                provenance: &prov,
                due_at: r.due_at.as_deref(),
                snooze_until: ex.snooze_until.as_deref(),
                waiting_on: &ex.waiting_on,
                task_slug: ex.task_slug.as_deref(),
                actor: "apple_reminders",
                reason: &reason,
            })?;
            db.upsert_reminder_sync(&ex.id, ext_id, &r.list, false, &fp, mod_at)?;
            summary.updated += 1;
            ledger_mutated = true;
        } else {
            let created_day = r
                .creation_date
                .as_deref()
                .filter(|s| s.len() >= 10)
                .map(|s| &s[..10])
                .unwrap_or(&today);
            let prov = format!("#time:{created_day} (src: apple_reminders:{})", r.list);
            let reason = format!("imported from Apple Reminders list '{}'", r.list);
            let (item, created) = db.upsert_ledger_item(&NewLedgerItem {
                title,
                details: r.notes.trim(),
                status: "open",
                priority: map_eventkit_priority(r.priority),
                category: "reminder",
                source: "apple_reminders",
                source_ref: Some(ext_id),
                provenance: &prov,
                due_at: r.due_at.as_deref(),
                snooze_until: None,
                waiting_on: "",
                task_slug: None,
                actor: "apple_reminders",
                reason: &reason,
            })?;
            db.upsert_reminder_sync(&item.id, ext_id, &r.list, false, &fp, mod_at)?;
            if created {
                summary.created += 1;
            } else {
                summary.updated += 1;
            }
            ledger_mutated = true;
        }
    }

    if ledger_mutated {
        render_ledger_markdown(&cfg.paths(), db)?;
    }

    let _ = db.set_kv("last_apple_reminders_sync_at", &utc_now_iso());
    Ok(summary)
}

/// Helper to check whether `baldric-reminders` is reachable and authorized.
pub fn check_reminders_auth(cfg: &BaldricConfig) -> Result<AuthStatus> {
    let client = SwiftRemindersClient::from_config(cfg);
    client
        .auth_status()
        .map_err(|e| anyhow!("Apple Reminders auth check failed: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use tempfile::tempdir;

    struct MockRemindersClient {
        reminders: RefCell<Vec<AppleReminder>>,
        completed_calls: RefCell<Vec<(String, bool)>>,
    }

    impl MockRemindersClient {
        fn new(reminders: Vec<AppleReminder>) -> Self {
            Self {
                reminders: RefCell::new(reminders),
                completed_calls: RefCell::new(Vec::new()),
            }
        }
    }

    impl RemindersClient for MockRemindersClient {
        fn auth_status(&self) -> Result<AuthStatus> {
            Ok(AuthStatus {
                status: "full_access".into(),
                granted: true,
            })
        }

        fn auth_request(&self) -> Result<AuthStatus> {
            self.auth_status()
        }

        fn list_calendars(&self) -> Result<Vec<ReminderListInfo>> {
            Ok(vec![ReminderListInfo {
                id: "cal-1".into(),
                title: "Baldric".into(),
                source: "iCloud".into(),
                allows_modifications: true,
            }])
        }

        fn list_reminders(
            &self,
            _lists: &[String],
            _completed_since_days: Option<i64>,
        ) -> Result<ListRemindersResponse> {
            Ok(ListRemindersResponse {
                lists_matched: vec!["Baldric".into()],
                reminders: self.reminders.borrow().clone(),
            })
        }

        fn set_completed(&self, external_id: &str, completed: bool) -> Result<CompleteResponse> {
            self.completed_calls
                .borrow_mut()
                .push((external_id.to_string(), completed));
            let mut list = self.reminders.borrow_mut();
            for r in list.iter_mut() {
                if r.external_id == external_id {
                    r.is_completed = completed;
                    return Ok(CompleteResponse {
                        ok: true,
                        external_id: external_id.to_string(),
                        title: r.title.clone(),
                        is_completed: completed,
                        last_modified_at: Some("2026-12-14T08:00:00Z".into()),
                    });
                }
            }
            bail!("Reminder not found for external_id={external_id}")
        }
    }

    fn test_cfg(dir: &tempfile::TempDir) -> BaldricConfig {
        let mut cfg = BaldricConfig {
            home: dir.path().to_path_buf(),
            ..BaldricConfig::default()
        };
        cfg.apple_reminders_enabled = true;
        cfg.apple_reminders_lists = vec!["Baldric".into()];
        cfg.apple_reminders_complete_writeback = true;
        cfg.paths().ensure_dirs().unwrap();
        cfg
    }

    #[test]
    fn phase1_inbound_import_and_completion_writeback() {
        let dir = tempdir().unwrap();
        let cfg = test_cfg(&dir);
        let db = BaldricDB::open(cfg.paths().db_file()).unwrap();

        let client = MockRemindersClient::new(vec![
            AppleReminder {
                external_id: "EXT-1".into(),
                calendar_item_id: "CAL-1".into(),
                list: "Baldric".into(),
                title: "Call dentist".into(),
                notes: "Ask for morning slot".into(),
                is_completed: false,
                completion_date: None,
                due_at: Some("2026-12-15".into()),
                priority: 1, // High -> P1
                last_modified_at: Some("2026-12-14T07:00:00Z".into()),
                creation_date: Some("2026-12-14T06:50:00Z".into()),
            },
            AppleReminder {
                external_id: "EXT-OLD".into(),
                calendar_item_id: "CAL-OLD".into(),
                list: "Baldric".into(),
                title: "Already finished long ago".into(),
                notes: "".into(),
                is_completed: true,
                completion_date: Some("2026-12-10T10:00:00Z".into()),
                due_at: None,
                priority: 0,
                last_modified_at: Some("2026-12-10T10:00:00Z".into()),
                creation_date: Some("2026-12-09T10:00:00Z".into()),
            },
        ]);

        // 1. Initial sync imports EXT-1 and skips historical completed EXT-OLD.
        let r1 = sync_apple_reminders(&cfg, &db, Some(&client)).unwrap();
        assert_eq!(r1.created, 1);
        assert_eq!(r1.skipped_historical_completed, 1);
        let item = db
            .get_ledger_item_by_source_ref("apple_reminders", "EXT-1")
            .unwrap()
            .unwrap();
        assert_eq!(item.title, "Call dentist");
        assert_eq!(item.priority, 1);
        assert_eq!(item.status, "open");

        // 2. Second sync with no changes is a no-op.
        let r2 = sync_apple_reminders(&cfg, &db, Some(&client)).unwrap();
        assert_eq!(r2.created, 0);
        assert_eq!(r2.updated, 0);

        // 3. User tells Baldric "I called the dentist" -> ledger item marked done.
        db.update_ledger_item(
            &item.id,
            &LedgerUpdate {
                status: Some("done"),
                actor: "user",
                reason: "user said done",
                ..Default::default()
            },
        )
        .unwrap();

        // 4. Next sync writes back completion to Apple Reminders and does NOT reopen it.
        let r3 = sync_apple_reminders(&cfg, &db, Some(&client)).unwrap();
        assert_eq!(r3.completed_outbound, 1);
        assert_eq!(
            client.completed_calls.borrow().as_slice(),
            &[("EXT-1".to_string(), true)]
        );
        let after = db.get_ledger_item(&item.id).unwrap().unwrap();
        assert_eq!(after.status, "done");

        // 5. Subsequent sync doesn't re-send completion.
        let r4 = sync_apple_reminders(&cfg, &db, Some(&client)).unwrap();
        assert_eq!(r4.completed_outbound, 0);
        assert_eq!(client.completed_calls.borrow().len(), 1);
    }

    #[test]
    fn remote_completion_on_iphone_marks_ledger_done() {
        let dir = tempdir().unwrap();
        let cfg = test_cfg(&dir);
        let db = BaldricDB::open(cfg.paths().db_file()).unwrap();

        let client = MockRemindersClient::new(vec![AppleReminder {
            external_id: "EXT-2".into(),
            calendar_item_id: "CAL-2".into(),
            list: "Baldric".into(),
            title: "Buy espresso beans".into(),
            notes: "".into(),
            is_completed: false,
            completion_date: None,
            due_at: None,
            priority: 5, // Medium -> P2
            last_modified_at: Some("2026-12-14T07:00:00Z".into()),
            creation_date: Some("2026-12-14T07:00:00Z".into()),
        }]);

        sync_apple_reminders(&cfg, &db, Some(&client)).unwrap();
        let item = db
            .get_ledger_item_by_source_ref("apple_reminders", "EXT-2")
            .unwrap()
            .unwrap();
        assert_eq!(item.status, "open");

        // User checks it off in Apple Reminders on iPhone.
        client.reminders.borrow_mut()[0].is_completed = true;
        let r2 = sync_apple_reminders(&cfg, &db, Some(&client)).unwrap();
        assert_eq!(r2.completed_inbound, 1);
        let after = db.get_ledger_item(&item.id).unwrap().unwrap();
        assert_eq!(after.status, "done");
    }
}
