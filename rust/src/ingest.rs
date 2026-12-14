//! Pluggable chief-of-staff ingestion sources, Tier-0 deterministic sync, and Tier-0.5 local pre-filter.

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;

use crate::agentapi::AgentDispatcher;
use crate::config::BaldricConfig;
use crate::db::{format_iso, utc_now, utc_now_iso, BaldricDB, NewLedgerItem, ProjectStateUpdate};
use crate::imap_mail::{sync_icloud_mail, ImapMailClient};
use crate::ledger::{ledger_maintenance, render_ledger_markdown, MaintenanceResult};
use crate::local_llm::{prefilter_candidates, LocalLlamaTransport};
use crate::memory::{list_tasks, write_topic};
use crate::projects::{
    compute_pulse_fingerprint, extract_conversation_window, render_active_projects_topic,
    render_projects_state_topic, scan_antigravity_conversations, scan_code_projects,
};
use crate::reminders::sync_apple_reminders;

#[derive(Debug, Clone, Default)]
pub struct SourceCollectResult {
    pub source: String,
    pub upserted: usize,
    pub raw_candidates: Vec<Value>,
}

pub trait IngestSource {
    fn name(&self) -> &'static str;
    fn collect(&self, cfg: &BaldricConfig, db: &BaldricDB, since_iso: &str) -> Result<SourceCollectResult>;
}

pub struct TaskSyncSource;

impl IngestSource for TaskSyncSource {
    fn name(&self) -> &'static str {
        "task"
    }

    fn collect(&self, cfg: &BaldricConfig, db: &BaldricDB, _since_iso: &str) -> Result<SourceCollectResult> {
        let mut count = 0;
        for doc in list_tasks(&cfg.paths(), false)? {
            let st = doc.status();
            let ledger_status = match st.as_str() {
                "open" => "open",
                "in_progress" => "in_progress",
                "blocked" => "waiting",
                "done" => "done",
                _ => "open",
            };
            let prio = if st == "blocked" || doc.complexity() == "complex" {
                1
            } else {
                2
            };
            let waiting_on = doc.meta_str("waiting_on");
            let next_check = doc.meta_str("next_check");
            let created_raw = doc.meta_str("created_at");
            let created_day = if created_raw.len() >= 10 {
                created_raw[..10].to_string()
            } else {
                utc_now_iso()[..10].to_string()
            };
            let fname = doc
                .path
                .file_name()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_default();
            let prov = format!("#time:{created_day} (src: tasks/{fname})");

            db.upsert_ledger_item(&NewLedgerItem {
                title: &doc.title(),
                details: "",
                status: ledger_status,
                priority: prio,
                category: "task",
                source: "task",
                source_ref: Some(&doc.slug),
                provenance: &prov,
                due_at: if next_check.is_empty() { None } else { Some(&next_check) },
                snooze_until: None,
                waiting_on: &waiting_on,
                task_slug: Some(&doc.slug),
                actor: "ingest",
                reason: "synced from tasks/*.md",
            })?;
            count += 1;
        }
        Ok(SourceCollectResult {
            source: self.name().into(),
            upserted: count,
            raw_candidates: Vec::new(),
        })
    }
}

pub struct IngestDropSource;

impl IngestSource for IngestDropSource {
    fn name(&self) -> &'static str {
        "ingest_drop"
    }

    fn collect(&self, cfg: &BaldricConfig, db: &BaldricDB, _since_iso: &str) -> Result<SourceCollectResult> {
        let ingest_dir = cfg.paths().ingest_dir();
        let processed_dir = cfg.paths().ingest_processed_dir();
        if !ingest_dir.exists() {
            return Ok(SourceCollectResult {
                source: self.name().into(),
                ..Default::default()
            });
        }
        fs::create_dir_all(&processed_dir)?;

        let mut files: Vec<_> = fs::read_dir(&ingest_dir)?
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.extension().and_then(|e| e.to_str()) == Some("json")
                    && !p
                        .file_name()
                        .map(|n| n.to_string_lossy().starts_with('.'))
                        .unwrap_or(true)
            })
            .collect();
        files.sort();

        let mut upserted = 0;
        let mut raw_candidates = Vec::new();
        for p in files {
            let fname = p
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();
            if let Ok(txt) = fs::read_to_string(&p) {
                if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                    let items: Vec<Value> = match val {
                        Value::Array(arr) => arr,
                        other => vec![other],
                    };
                    for item in items {
                        let Some(obj) = item.as_object() else {
                            continue;
                        };
                        if let Some(title) = obj.get("title").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
                            let src = obj.get("source").and_then(|v| v.as_str()).unwrap_or("external");
                            let fallback_ref = format!("{fname}:{upserted}");
                            let src_ref = obj
                                .get("source_ref")
                                .and_then(|v| v.as_str())
                                .unwrap_or(&fallback_ref);
                            let day = &utc_now_iso()[..10];
                            let default_prov = format!("#time:{day} (src: {src}:{src_ref})");
                            let prov = obj
                                .get("provenance")
                                .and_then(|v| v.as_str())
                                .unwrap_or(&default_prov);
                            let details = obj.get("details").and_then(|v| v.as_str()).unwrap_or("");
                            let status = obj.get("status").and_then(|v| v.as_str()).unwrap_or("open");
                            let priority = obj.get("priority").and_then(|v| v.as_i64()).unwrap_or(2);
                            let category = obj.get("category").and_then(|v| v.as_str()).unwrap_or("general");
                            let due_at = obj.get("due_at").and_then(|v| v.as_str());
                            let waiting_on = obj.get("waiting_on").and_then(|v| v.as_str()).unwrap_or("");
                            let reason = format!("ingested from {fname}");
                            db.upsert_ledger_item(&NewLedgerItem {
                                title,
                                details,
                                status,
                                priority,
                                category,
                                source: src,
                                source_ref: Some(src_ref),
                                provenance: prov,
                                due_at,
                                snooze_until: None,
                                waiting_on,
                                task_slug: None,
                                actor: "ingest",
                                reason: &reason,
                            })?;
                            upserted += 1;
                        } else {
                            let mut c = obj.clone();
                            c.entry("source").or_insert_with(|| Value::String("ingest_drop".into()));
                            c.insert("file".into(), Value::String(fname.clone()));
                            raw_candidates.push(Value::Object(c));
                        }
                    }
                    let dest = processed_dir.join(format!("{}-{fname}", utc_now_iso().replace(':', "")));
                    let _ = fs::rename(&p, &dest);
                }
            }
        }
        Ok(SourceCollectResult {
            source: self.name().into(),
            upserted,
            raw_candidates,
        })
    }
}

pub struct TelegramEventsSource;

impl IngestSource for TelegramEventsSource {
    fn name(&self) -> &'static str {
        "telegram"
    }

    fn collect(&self, _cfg: &BaldricConfig, db: &BaldricDB, since_iso: &str) -> Result<SourceCollectResult> {
        let events = db.list_events_since(
            since_iso,
            &["telegram", "queue"],
            &["user_message", "queue_trigger"],
            50,
        )?;
        let mut candidates = Vec::new();
        for ev in events {
            if ev.status == "done" {
                continue;
            }
            let text = ev
                .payload
                .get("text")
                .or_else(|| ev.payload.get("title"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            if text.is_empty() {
                continue;
            }
            let sref = ev
                .external_id
                .clone()
                .unwrap_or_else(|| format!("event:{}", ev.id));
            candidates.push(json!({
                "event_id": ev.id,
                "source": ev.source,
                "source_ref": sref,
                "created_at": ev.created_at,
                "text": text,
            }));
        }
        Ok(SourceCollectResult {
            source: self.name().into(),
            upserted: 0,
            raw_candidates: candidates,
        })
    }
}

pub fn sync_projects_state_topic(cfg: &BaldricConfig, db: &BaldricDB) -> Result<usize> {
    let rows = db.list_project_states(Some(&["active", "paused", "parked"]), false, 60)?;
    let md = render_projects_state_topic(&rows, cfg.max_topic_lines.saturating_sub(10));
    let mut ents: BTreeSet<String> = ["projects", "state", "leftovers", "side-projects"]
        .into_iter()
        .map(str::to_string)
        .collect();
    for r in rows.iter().take(15) {
        ents.insert(r.name.clone());
    }
    let ent_str = ents.into_iter().collect::<Vec<_>>().join(", ");
    write_topic(
        &cfg.paths(),
        db,
        "projects-state",
        &md,
        Some("Persistent global state and leftovers across tracked active and paused projects"),
        Some(&ent_str),
        cfg.max_topic_lines,
    )?;
    Ok(rows.len())
}

pub fn commit_pending_conv_watermarks(db: &BaldricDB) -> Result<usize> {
    let raw = db.get_kv_or("pending_conv_watermarks", "[]")?;
    let items: Vec<Value> = serde_json::from_str(&raw).unwrap_or_default();
    let mut committed = 0;
    for w in items {
        let Some(cid) = w.get("conversation_id").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) else {
            continue;
        };
        let title = w.get("title").and_then(|v| v.as_str()).unwrap_or("");
        let pid = w.get("project_id").and_then(|v| v.as_str()).unwrap_or("");
        let upd_fallback = utc_now_iso();
        let upd = w
            .get("last_seen_update_time")
            .and_then(|v| v.as_str())
            .unwrap_or(&upd_fallback);
        let step = w.get("last_ingested_step").and_then(|v| v.as_i64()).unwrap_or(-1);
        db.upsert_conversation_watermark(cid, title, pid, upd, step, "active")?;
        committed += 1;
    }
    db.set_kv("pending_conv_watermarks", "[]")?;
    Ok(committed)
}

pub fn commit_dropped_conv_watermarks(db: &BaldricDB, dropped_candidates: &[Value]) -> Result<usize> {
    let dropped_cids: HashSet<String> = dropped_candidates
        .iter()
        .filter(|c| c.get("source").and_then(|v| v.as_str()) == Some("antigravity"))
        .filter_map(|c| c.get("conversation_id").and_then(|v| v.as_str()))
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if dropped_cids.is_empty() {
        return Ok(0);
    }
    let raw = db.get_kv_or("pending_conv_watermarks", "[]")?;
    let items: Vec<Value> = serde_json::from_str(&raw).unwrap_or_default();
    let mut remaining = Vec::new();
    let mut committed = 0;
    for w in items {
        let Some(cid) = w.get("conversation_id").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) else {
            continue;
        };
        if dropped_cids.contains(cid) {
            let title = w.get("title").and_then(|v| v.as_str()).unwrap_or("");
            let pid = w.get("project_id").and_then(|v| v.as_str()).unwrap_or("");
            let upd_fallback = utc_now_iso();
            let upd = w
                .get("last_seen_update_time")
                .and_then(|v| v.as_str())
                .unwrap_or(&upd_fallback);
            let step = w.get("last_ingested_step").and_then(|v| v.as_i64()).unwrap_or(-1);
            db.upsert_conversation_watermark(cid, title, pid, upd, step, "active")?;
            committed += 1;
        } else {
            remaining.push(w);
        }
    }
    db.set_kv("pending_conv_watermarks", &serde_json::to_string(&remaining)?)?;
    Ok(committed)
}

pub struct ProjectsPulseSource<'a> {
    pub dispatcher: Option<&'a dyn AgentDispatcher>,
}

impl IngestSource for ProjectsPulseSource<'_> {
    fn name(&self) -> &'static str {
        "projects"
    }

    fn collect(&self, cfg: &BaldricConfig, db: &BaldricDB, _since_iso: &str) -> Result<SourceCollectResult> {
        let projects = scan_code_projects(
            &cfg.project_roots,
            cfg.project_lookback_days,
            cfg.project_max_items,
            &cfg.project_ignore_names,
            None,
        );
        let conversations = scan_antigravity_conversations(
            self.dispatcher,
            cfg.conversation_decay_days,
            cfg.project_max_items,
            None,
        );

        for p in &projects {
            db.upsert_project_state(&ProjectStateUpdate {
                name: &p.name,
                path: Some(&p.path),
                summary: Some(&p.readme_gist),
                last_activity_at: Some(&p.last_modified),
                ..Default::default()
            })?;
        }
        let paused = db.decay_stale_projects(cfg.project_decay_days, None)?;
        let decayed_convs = db.decay_old_conversations(cfg.conversation_decay_days, None)?;

        let fp = format!(
            "{}|{}|{}",
            compute_pulse_fingerprint(&projects, &conversations),
            paused.len(),
            decayed_convs.len()
        );
        let prev_fp = db.get_kv("projects_pulse_fingerprint")?;
        if prev_fp.as_deref() != Some(fp.as_str())
            && (!projects.is_empty() || !conversations.is_empty() || !paused.is_empty())
        {
            let md = render_active_projects_topic(
                &projects,
                &conversations,
                cfg.max_topic_lines.saturating_sub(10),
            );
            let mut ents: BTreeSet<String> = ["projects", "coding", "side-projects", "antigravity"]
                .into_iter()
                .map(str::to_string)
                .collect();
            for p in projects.iter().take(10) {
                ents.insert(p.name.clone());
            }
            let ent_str = ents.into_iter().collect::<Vec<_>>().join(", ");
            write_topic(
                &cfg.paths(),
                db,
                "active-projects",
                &md,
                Some("Recently active local code repositories and Antigravity project threads"),
                Some(&ent_str),
                cfg.max_topic_lines,
            )?;
            sync_projects_state_topic(cfg, db)?;
            db.set_kv("projects_pulse_fingerprint", &fp)?;
            db.set_kv("projects_pulse_at", &utc_now_iso())?;
            return Ok(SourceCollectResult {
                source: self.name().into(),
                upserted: projects.len() + conversations.len(),
                raw_candidates: Vec::new(),
            });
        }
        Ok(SourceCollectResult {
            source: self.name().into(),
            upserted: 0,
            raw_candidates: Vec::new(),
        })
    }
}

pub struct ConversationTailSource<'a> {
    pub dispatcher: Option<&'a dyn AgentDispatcher>,
}

impl IngestSource for ConversationTailSource<'_> {
    fn name(&self) -> &'static str {
        "antigravity"
    }

    fn collect(&self, cfg: &BaldricConfig, db: &BaldricDB, _since_iso: &str) -> Result<SourceCollectResult> {
        let convs = scan_antigravity_conversations(
            self.dispatcher,
            cfg.conversation_decay_days,
            cfg.project_max_items,
            None,
        );
        if convs.is_empty() {
            return Ok(SourceCollectResult {
                source: self.name().into(),
                ..Default::default()
            });
        }

        let mut candidates = Vec::new();
        let mut staged = Vec::new();
        for c in convs {
            if c.id.is_empty() || c.update_time.is_empty() {
                continue;
            }
            let after_step = if let Some(wm) = db.get_conversation_watermark(&c.id)? {
                if wm.status == "ignored" || wm.last_seen_update_time >= c.update_time {
                    continue;
                }
                wm.last_ingested_step
            } else {
                -1
            };

            let (max_step, turns, all_user_turns, final_replies) =
                extract_conversation_window(&cfg.brain_dir, &c.id, after_step);
            if turns.is_empty() && all_user_turns.is_empty() {
                if max_step >= 0 {
                    db.upsert_conversation_watermark(
                        &c.id,
                        &c.title,
                        &c.project_id,
                        &c.update_time,
                        max_step,
                        "active",
                    )?;
                }
                continue;
            }

            let mut cand = json!({
                "source": "antigravity",
                "conversation_id": c.id,
                "source_ref": format!("agy:{}", c.id),
                "title": c.title,
                "update_time": c.update_time,
                "turns": turns,
            });
            if cfg.local_prefilter_enabled && !all_user_turns.is_empty() {
                cand["all_user_turns"] = json!(all_user_turns);
                if !final_replies.is_empty() {
                    cand["final_assistant_replies"] = json!(final_replies);
                }
            }
            candidates.push(cand);
            staged.push(json!({
                "conversation_id": c.id,
                "title": c.title,
                "project_id": c.project_id,
                "last_seen_update_time": c.update_time,
                "last_ingested_step": max_step,
            }));
        }

        if !staged.is_empty() {
            db.set_kv("pending_conv_watermarks", &serde_json::to_string(&staged)?)?;
        }
        Ok(SourceCollectResult {
            source: self.name().into(),
            upserted: 0,
            raw_candidates: candidates,
        })
    }
}

pub struct ICloudImapSource<'a> {
    pub client: Option<&'a dyn ImapMailClient>,
}

impl IngestSource for ICloudImapSource<'_> {
    fn name(&self) -> &'static str {
        "icloud_mail"
    }

    fn collect(&self, cfg: &BaldricConfig, db: &BaldricDB, _since_iso: &str) -> Result<SourceCollectResult> {
        if !cfg.icloud_imap_enabled {
            return Ok(SourceCollectResult {
                source: self.name().into(),
                ..Default::default()
            });
        }
        let Ok(res) = sync_icloud_mail(cfg, db, self.client, None, 30) else {
            return Ok(SourceCollectResult {
                source: self.name().into(),
                ..Default::default()
            });
        };
        let candidates = res
            .new_messages
            .into_iter()
            .map(|m| {
                json!({
                    "source": "icloud_mail",
                    "source_ref": format!("icloud:{}", m.uid),
                    "uid": m.uid,
                    "sender": m.sender,
                    "subject": m.subject,
                    "date": m.date_iso,
                    "snippet": m.snippet,
                })
            })
            .collect();
        Ok(SourceCollectResult {
            source: self.name().into(),
            upserted: 0,
            raw_candidates: candidates,
        })
    }
}

pub struct AppleRemindersSource;

impl IngestSource for AppleRemindersSource {
    fn name(&self) -> &'static str {
        "apple_reminders"
    }

    fn collect(&self, cfg: &BaldricConfig, db: &BaldricDB, _since_iso: &str) -> Result<SourceCollectResult> {
        if !cfg.apple_reminders_enabled {
            return Ok(SourceCollectResult {
                source: self.name().into(),
                ..Default::default()
            });
        }
        match sync_apple_reminders(cfg, db, None) {
            Ok(res) => Ok(SourceCollectResult {
                source: self.name().into(),
                upserted: res.created + res.updated + res.completed_inbound + res.completed_outbound,
                raw_candidates: Vec::new(),
            }),
            Err(e) => {
                eprintln!("[baldric] apple_reminders ingest skipped: {e}");
                Ok(SourceCollectResult {
                    source: self.name().into(),
                    ..Default::default()
                })
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct IngestSummary {
    pub since_iso: String,
    pub maintenance: MaintenanceResult,
    pub upserted_by_source: BTreeMap<String, usize>,
    pub raw_candidates: Vec<Value>,
    pub prefilter: Value,
    pub needs_llm_triage: bool,
    pub gmail_due: bool,
    pub gcalendar_due: bool,
}

#[allow(clippy::too_many_arguments)]
pub fn run_deterministic_ingest(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    custom_sources: Option<&[&dyn IngestSource]>,
    dispatcher: Option<&dyn AgentDispatcher>,
    local_llm: Option<&dyn LocalLlamaTransport>,
    imap_client: Option<&dyn ImapMailClient>,
    now_utc: Option<DateTime<Utc>>,
) -> Result<IngestSummary> {
    let since_iso = db.get_kv_or("last_ingest_at", "1970-01-01T00:00:00Z")?;
    let maint = ledger_maintenance(&cfg.paths(), db, now_utc)?;

    let s_task = TaskSyncSource;
    let s_drop = IngestDropSource;
    let s_proj = ProjectsPulseSource { dispatcher };
    let s_conv = ConversationTailSource { dispatcher };
    let s_imap = ICloudImapSource { client: imap_client };
    let s_rem = AppleRemindersSource;
    let s_tg = TelegramEventsSource;
    let default_list: Vec<&dyn IngestSource> =
        vec![&s_task, &s_drop, &s_proj, &s_conv, &s_imap, &s_rem, &s_tg];
    let sources = custom_sources.unwrap_or(&default_list);

    let mut per_source = BTreeMap::new();
    let mut raw_candidates = Vec::new();
    for src in sources {
        let res = src.collect(cfg, db, &since_iso)?;
        per_source.insert(res.source, res.upserted);
        raw_candidates.extend(res.raw_candidates);
    }

    let mut prefilter_info = json!({
        "enabled": cfg.local_prefilter_enabled,
        "used_local_llm": false,
        "kept": raw_candidates.len(),
        "dropped": 0,
        "elapsed_sec": 0.0,
        "fallback_reason": "",
    });
    if !raw_candidates.is_empty() && cfg.local_prefilter_enabled {
        let pf = prefilter_candidates(cfg, db, &raw_candidates, local_llm);
        if !pf.dropped.is_empty() {
            commit_dropped_conv_watermarks(db, &pf.dropped)?;
        }
        raw_candidates = pf.kept;
        prefilter_info = json!({
            "enabled": true,
            "used_local_llm": pf.used_local_llm,
            "ephemeral_started": pf.ephemeral_started,
            "kept": raw_candidates.len(),
            "dropped": pf.dropped.len(),
            "elapsed_sec": pf.elapsed_sec,
            "fallback_reason": pf.fallback_reason,
        });
    }

    render_ledger_markdown(&cfg.paths(), db)?;
    let needs_llm_triage = !raw_candidates.is_empty();
    if !needs_llm_triage {
        let mark_ts = format_iso(now_utc.unwrap_or_else(utc_now));
        db.set_kv("last_ingest_at", &mark_ts)?;
    }

    Ok(IngestSummary {
        since_iso,
        maintenance: maint,
        upserted_by_source: per_source,
        raw_candidates,
        prefilter: prefilter_info,
        needs_llm_triage,
        gmail_due: false,
        gcalendar_due: false,
    })
}
