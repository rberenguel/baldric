//! Conversation hygiene: calendar-day helpers for daily ingest reuse and Dreamer cleanup
//! of stale automated & interactive Antigravity conversations.

use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;

use crate::agentapi::AgentDispatcher;
use crate::config::BaldricConfig;
use crate::db::{parse_iso, utc_now, utc_now_iso, BaldricDB};
use crate::memory::list_tasks;

pub const CLEANED_CONVS_KV: &str = "conv_hygiene_cleaned";

/// Compute the `YYYY-MM-DD` calendar day in `tz_name` (falling back to UTC).
pub fn current_calendar_day(tz_name: &str, now_utc: DateTime<Utc>) -> String {
    if let Ok(tz) = tz_name.parse::<chrono_tz::Tz>() {
        now_utc.with_timezone(&tz).format("%Y-%m-%d").to_string()
    } else {
        now_utc.format("%Y-%m-%d").to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConvCategory {
    Automated,
    Interactive,
}

#[derive(Debug, Clone)]
pub struct ConvCleanupOpts {
    pub automated_retention_days: i64,
    pub interactive_archive_days: i64,
    pub delete_automated: bool,
    pub dry_run: bool,
    pub now_utc: Option<DateTime<Utc>>,
    pub exclude_conv_ids: Vec<String>,
}

impl ConvCleanupOpts {
    pub fn from_config(cfg: &BaldricConfig) -> Self {
        Self {
            automated_retention_days: cfg.automated_conv_retention_days.max(1),
            interactive_archive_days: cfg.interactive_conv_archive_days.max(1),
            delete_automated: cfg.automated_conv_delete,
            dry_run: false,
            now_utc: None,
            exclude_conv_ids: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConvCleanupItem {
    pub conversation_id: String,
    pub category: String,
    pub action: String,
    pub last_activity_at: String,
    pub title: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConvCleanupSummary {
    pub scanned: usize,
    pub automated_archived: usize,
    pub automated_deleted: usize,
    pub interactive_archived: usize,
    pub skipped_protected: usize,
    pub skipped_recent: usize,
    pub failed: usize,
    pub dry_run: bool,
    pub items: Vec<ConvCleanupItem>,
    pub errors: Vec<String>,
}

fn classify_role(role: &str) -> Option<ConvCategory> {
    match role.trim().to_lowercase().as_str() {
        "ingest" | "brief" | "review" | "dreamer" => Some(ConvCategory::Automated),
        "intake" | "overseer" | "worker" | "repo_worker" => Some(ConvCategory::Interactive),
        _ => None,
    }
}

fn classify_conversation_json(conv: &Value) -> Option<ConvCategory> {
    let mut tags: Vec<String> = Vec::new();
    for ptr in ["/metadata/tags", "/annotations/tags"] {
        if let Some(arr) = conv.pointer(ptr).and_then(|v| v.as_array()) {
            for t in arr {
                if let Some(s) = t.as_str() {
                    tags.push(s.to_lowercase());
                }
            }
        }
    }
    let title = conv
        .pointer("/annotations/title")
        .and_then(|v| v.as_str())
        .or_else(|| conv.pointer("/state/summary").and_then(|v| v.as_str()))
        .unwrap_or("")
        .to_lowercase();

    let has_baldric_tag = tags.iter().any(|t| t == "baldric");
    if has_baldric_tag {
        if tags
            .iter()
            .any(|t| matches!(t.as_str(), "ingest" | "brief" | "review" | "dreamer" | "automated"))
        {
            return Some(ConvCategory::Automated);
        }
        if tags
            .iter()
            .any(|t| matches!(t.as_str(), "overseer" | "intake" | "worker" | "repo"))
        {
            return Some(ConvCategory::Interactive);
        }
    }

    if title.starts_with("baldric ingest")
        || title.starts_with("baldric daily brief")
        || title.starts_with("baldric weekly review")
        || title.starts_with("baldric dreamer")
    {
        return Some(ConvCategory::Automated);
    }
    if title.starts_with("baldric overseer")
        || title.starts_with("baldric worker")
        || title.starts_with("baldric task:")
        || title.starts_with("baldric repo:")
    {
        return Some(ConvCategory::Interactive);
    }
    None
}

struct Candidate {
    category: ConvCategory,
    last_activity: DateTime<Utc>,
    last_activity_iso: String,
    title: String,
}

fn load_cleaned_map(db: &BaldricDB) -> BTreeMap<String, String> {
    db.get_kv(CLEANED_CONVS_KV)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str::<BTreeMap<String, String>>(&raw).ok())
        .unwrap_or_default()
}

fn save_cleaned_map(db: &BaldricDB, mut map: BTreeMap<String, String>) -> Result<()> {
    // Bound growth to the most recent ~1000 cleaned conversation IDs.
    if map.len() > 1000 {
        let mut entries: Vec<(String, String)> = map.into_iter().collect();
        entries.sort_by(|a, b| b.1.cmp(&a.1));
        entries.truncate(1000);
        map = entries.into_iter().collect();
    }
    db.set_kv(CLEANED_CONVS_KV, &serde_json::to_string(&map)?)?;
    Ok(())
}

/// Archive or delete stale automated Baldric conversations (> `automated_retention_days`, default 1d)
/// and archive stale idle interactive Baldric conversations (> `interactive_archive_days`, default 14d).
///
/// Interactive conversations are NEVER deleted automatically, and active, pinned, starred,
/// route-bound, or open-task conversations are always protected.
pub fn cleanup_stale_conversations(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    dispatcher: &mut dyn AgentDispatcher,
    opts: &ConvCleanupOpts,
) -> Result<ConvCleanupSummary> {
    let now = opts.now_utc.unwrap_or_else(utc_now);
    let today = current_calendar_day(&cfg.timezone, now);
    let auto_cutoff = now - Duration::days(opts.automated_retention_days.max(1));
    let inter_cutoff = now - Duration::days(opts.interactive_archive_days.max(1));

    let mut summary = ConvCleanupSummary {
        dry_run: opts.dry_run,
        ..Default::default()
    };

    // 1. Build set of protected conversation IDs that must never be touched.
    let mut protected: HashSet<String> = HashSet::new();
    for cid in &opts.exclude_conv_ids {
        if !cid.trim().is_empty() {
            protected.insert(cid.trim().to_string());
        }
    }
    if let Ok(cur) = env::var("ANTIGRAVITY_CONVERSATION_ID") {
        if !cur.trim().is_empty() {
            protected.insert(cur.trim().to_string());
        }
    }
    // Active overseer session
    if let Ok(Some(raw)) = db.get_kv("overseer_session") {
        if let Ok(v) = serde_json::from_str::<Value>(&raw) {
            if let Some(cid) = v.get("conversation_id").and_then(|x| x.as_str()) {
                if !cid.trim().is_empty() {
                    protected.insert(cid.trim().to_string());
                }
            }
        }
    }
    // Current-day ingest session
    if let Ok(Some(raw)) = db.get_kv("ingest_session") {
        if let Ok(v) = serde_json::from_str::<Value>(&raw) {
            let day = v.get("day").and_then(|x| x.as_str()).unwrap_or("");
            if day == today {
                if let Some(cid) = v.get("conversation_id").and_then(|x| x.as_str()) {
                    if !cid.trim().is_empty() {
                        protected.insert(cid.trim().to_string());
                    }
                }
            }
        }
    }
    // Running runs
    for r in db.list_runs(Some("running"), None, 200).unwrap_or_default() {
        if let Some(cid) = r.conversation_id.filter(|s| !s.trim().is_empty()) {
            protected.insert(cid);
        }
    }
    // Active chat routes (Telegram/Discord threads bound to repos/topics/tasks)
    for route in db.list_chat_routes(None).unwrap_or_default() {
        if !route.conversation_id.trim().is_empty() {
            protected.insert(route.conversation_id);
        }
    }
    // Active tasks (open / in_progress / blocked)
    for task in list_tasks(&cfg.paths(), false).unwrap_or_default() {
        let cid = task.meta_str("conversation_id");
        if !cid.trim().is_empty() {
            protected.insert(cid.trim().to_string());
        }
    }

    let mut cleaned_map = load_cleaned_map(db);
    let mut candidates: HashMap<String, Candidate> = HashMap::new();

    // 2. Collect candidates from Baldric's runs table.
    for run in db.list_runs(None, None, 500).unwrap_or_default() {
        let Some(cid) = run.conversation_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        if cleaned_map.contains_key(cid) {
            continue;
        }
        let Some(cat) = classify_role(&run.role) else {
            continue;
        };
        let ts_str = run
            .finished_at
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(&run.started_at);
        let Ok(dt) = parse_iso(ts_str) else {
            continue;
        };
        let title = format!("baldric {}", run.role);
        candidates
            .entry(cid.to_string())
            .and_modify(|existing| {
                // If a conversation was ever used interactively, prefer Interactive (safer).
                if cat == ConvCategory::Interactive {
                    existing.category = ConvCategory::Interactive;
                }
                if dt > existing.last_activity {
                    existing.last_activity = dt;
                    existing.last_activity_iso = ts_str.to_string();
                }
            })
            .or_insert(Candidate {
                category: cat,
                last_activity: dt,
                last_activity_iso: ts_str.to_string(),
                title,
            });
    }

    // 3. Merge live metadata from ConversationService/ListConversations (catches tagged/titled convs
    //    and protects pinned, starred, already-archived, or currently-running conversations).
    for conv in dispatcher.list_conversations(100, false) {
        let Some(cid) = conv.get("id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let archived = conv
            .pointer("/annotations/archived")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let pinned = conv
            .pointer("/annotations/pinned")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let starred = conv
            .pointer("/annotations/starred")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let run_state = conv
            .pointer("/state/runState")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if archived {
            candidates.remove(cid);
            continue;
        }
        if pinned || starred || run_state == "RUN_STATE_RUNNING" {
            protected.insert(cid.to_string());
        }

        let title = conv
            .pointer("/annotations/title")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| conv.pointer("/state/summary").and_then(|v| v.as_str()))
            .unwrap_or("")
            .to_string();
        let ts_str = conv
            .pointer("/state/updateTime")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or_else(|| conv.pointer("/metadata/createTime").and_then(|v| v.as_str()))
            .unwrap_or("");
        let parsed_dt = parse_iso(ts_str).ok();

        if let Some(existing) = candidates.get_mut(cid) {
            if !title.is_empty() {
                existing.title = title;
            }
            if let Some(dt) = parsed_dt {
                if dt > existing.last_activity {
                    existing.last_activity = dt;
                    existing.last_activity_iso = ts_str.to_string();
                }
            }
        } else if !cleaned_map.contains_key(cid) {
            if let (Some(cat), Some(dt)) = (classify_conversation_json(&conv), parsed_dt) {
                candidates.insert(
                    cid.to_string(),
                    Candidate {
                        category: cat,
                        last_activity: dt,
                        last_activity_iso: ts_str.to_string(),
                        title,
                    },
                );
            }
        }
    }

    summary.scanned = candidates.len();

    // Sort deterministically by last_activity ascending (oldest first).
    let mut ordered: Vec<(String, Candidate)> = candidates.into_iter().collect();
    ordered.sort_by(|a, b| {
        a.1.last_activity
            .cmp(&b.1.last_activity)
            .then_with(|| a.0.cmp(&b.0))
    });

    let mut cleaned_changed = false;
    let now_iso = utc_now_iso();

    for (cid, cand) in ordered {
        if protected.contains(&cid) {
            summary.skipped_protected += 1;
            continue;
        }
        let cutoff = match cand.category {
            ConvCategory::Automated => auto_cutoff,
            ConvCategory::Interactive => inter_cutoff,
        };
        if cand.last_activity >= cutoff {
            summary.skipped_recent += 1;
            continue;
        }

        let do_delete = cand.category == ConvCategory::Automated && opts.delete_automated;
        let action_str = if do_delete { "delete" } else { "archive" };
        let cat_str = match cand.category {
            ConvCategory::Automated => "automated",
            ConvCategory::Interactive => "interactive",
        };

        if opts.dry_run {
            if do_delete {
                summary.automated_deleted += 1;
            } else if cand.category == ConvCategory::Automated {
                summary.automated_archived += 1;
            } else {
                summary.interactive_archived += 1;
            }
            summary.items.push(ConvCleanupItem {
                conversation_id: cid,
                category: cat_str.into(),
                action: format!("dry_run_{action_str}"),
                last_activity_at: cand.last_activity_iso,
                title: cand.title,
            });
            continue;
        }

        let res = if do_delete {
            dispatcher.delete_conversation(&cid)
        } else {
            dispatcher.archive_conversation(&cid)
        };
        match res {
            Ok(()) => {
                if do_delete {
                    summary.automated_deleted += 1;
                } else if cand.category == ConvCategory::Automated {
                    summary.automated_archived += 1;
                } else {
                    summary.interactive_archived += 1;
                }
                cleaned_map.insert(cid.clone(), format!("{action_str}:{now_iso}"));
                cleaned_changed = true;
                summary.items.push(ConvCleanupItem {
                    conversation_id: cid,
                    category: cat_str.into(),
                    action: action_str.into(),
                    last_activity_at: cand.last_activity_iso,
                    title: cand.title,
                });
            }
            Err(e) => {
                summary.failed += 1;
                summary.errors.push(format!("{cid} ({action_str}): {e}"));
            }
        }
    }

    if cleaned_changed && !opts.dry_run {
        let _ = save_cleaned_map(db, cleaned_map);
    }

    Ok(summary)
}
