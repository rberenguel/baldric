//! `baldricd`: Always-on local router daemon (Telegram + queue/ + timers + single-worker dispatch + outbox).

use anyhow::Result;
use regex::Regex;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

use crate::agentapi::{AgentDispatcher, AntigravityDispatcher};
use crate::config::{expand_tilde, home_dir, BaldricConfig};
use crate::db::{format_iso, parse_iso, utc_now, utc_now_iso, BaldricDB, Event, LedgerUpdate, ProjectStateUpdate};
use crate::discord::{
    approval_components, spark_components, DiscordClient, DiscordEvent, DiscordTransport,
    NullDiscordTransport,
};
use crate::hygiene::{cleanup_stale_conversations, current_calendar_day, ConvCleanupOpts};
use crate::ingest::run_deterministic_ingest;
use crate::ledger::{format_ledger_telegram, ledger_maintenance, parse_duration, render_ledger_markdown};
use crate::locks::is_locked;
use crate::memory::{
    append_reported, audit_memory_health, create_task_with_route, ensure_topic_exists, init_state,
    list_tasks, parse_task_file, resolve_task_path, scan_dream_deltas, slugify, update_task,
    CreateTaskOpts, UpdateTaskOpts,
};
use crate::opencode::sync_and_filter_feeds;
use crate::projects::{
    extract_latest_assistant_reply, extract_token_usage, format_projects_telegram,
    format_tracked_projects_telegram, inspect_assistant_reply, inspect_transcript_liveness,
    scan_antigravity_conversations, scan_code_projects, HarvestedReply,
};
use crate::prompts::{
    build_brief_prompt, build_dreamer_prompt, build_ingest_followup_prompt, build_ingest_prompt,
    build_intake_followup_prompt, build_intake_prompt, build_repo_worker_prompt,
    build_scout_prompt, build_weekly_review_prompt, build_worker_followup_prompt,
    build_worker_prompt,
};
use crate::reminders::{flush_reminder_completions, sync_apple_reminders};
use crate::route::{
    extract_route_from_value, ChatSurface, InboundAction, InboundMessage, RouteId,
};
use crate::telegram::{approval_inline_keyboard, TelegramClient, TelegramTransport};
use crate::usage::{
    format_usage_one_liner, format_usage_telegram, record_run_usage, render_usage_html,
    spawn_dashboard_server, summarize_usage, sync_unrecorded_usage,
};

const HANDOFF_DIR_NAME: &str = ".baldric-handoff";
const HANDOFF_MAX_AGE_SECS: u64 = 24 * 3600;

/// Ensure `entry` (e.g. `.baldric-handoff/`) is listed in `<repo_path>/.git/info/exclude`
/// so both git and colocated jj ignore staged handoff files without touching tracked `.gitignore`.
pub fn ensure_git_info_exclude(repo_path: &Path, entry: &str) -> Result<()> {
    let git_entry = repo_path.join(".git");
    let git_dir = if git_entry.is_dir() {
        git_entry
    } else if git_entry.is_file() {
        let content = fs::read_to_string(&git_entry).unwrap_or_default();
        if let Some(rest) = content.trim().strip_prefix("gitdir:") {
            let rel = Path::new(rest.trim());
            if rel.is_absolute() {
                rel.to_path_buf()
            } else {
                repo_path.join(rel)
            }
        } else {
            return Ok(());
        }
    } else {
        return Ok(());
    };

    let info_dir = git_dir.join("info");
    fs::create_dir_all(&info_dir)?;
    let exclude_path = info_dir.join("exclude");
    let existing = fs::read_to_string(&exclude_path).unwrap_or_default();
    let trimmed_entry = entry.trim();
    let bare_entry = trimmed_entry.trim_end_matches('/');
    let already = existing.lines().any(|line| {
        let l = line.trim();
        l == trimmed_entry || l == bare_entry
    });
    if already {
        return Ok(());
    }
    let mut updated = existing;
    if !updated.is_empty() && !updated.ends_with('\n') {
        updated.push('\n');
    }
    updated.push_str(trimmed_entry);
    updated.push('\n');
    fs::write(&exclude_path, updated)?;
    Ok(())
}

/// Remove files/directories inside `handoff_dir` older than `max_age`.
pub fn prune_stale_handoffs(handoff_dir: &Path, max_age: Duration) -> usize {
    let Ok(entries) = fs::read_dir(handoff_dir) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let Ok(modified) = meta.modified() else {
            continue;
        };
        let Ok(elapsed) = modified.elapsed() else {
            continue;
        };
        if elapsed > max_age {
            let ok = if meta.is_dir() {
                fs::remove_dir_all(&path).is_ok()
            } else {
                fs::remove_file(&path).is_ok()
            };
            if ok {
                removed += 1;
            }
        }
    }
    removed
}

fn sanitize_handoff_filename(src: &Path) -> String {
    let raw = src
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file");
    let mut clean: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    clean = clean.trim_start_matches('.').to_string();
    if clean.is_empty() {
        "file".to_string()
    } else {
        clean
    }
}

/// Stage explicit `--file` attachments and any out-of-workspace `~/.gemini/antigravity/brain/...`
/// or `~/.baldric/...` paths referenced in `ask` into `<repo_path>/.baldric-handoff/`.
/// Rewrites occurrences of staged source paths in `ask` to their new in-workspace paths.
pub fn stage_repo_handoff(
    repo_path: &Path,
    ask: &str,
    explicit_files: &[String],
    brain_dir: &Path,
    baldric_home: &Path,
) -> (String, Vec<PathBuf>) {
    let handoff_dir = repo_path.join(HANDOFF_DIR_NAME);
    if handoff_dir.is_dir() {
        let _ = prune_stale_handoffs(&handoff_dir, Duration::from_secs(HANDOFF_MAX_AGE_SECS));
    }

    let canon_repo = fs::canonicalize(repo_path).unwrap_or_else(|_| repo_path.to_path_buf());
    let mut staged_map: HashMap<PathBuf, PathBuf> = HashMap::new();
    let mut staged_list: Vec<PathBuf> = Vec::new();
    let mut handoff_prepared = false;

    let mut stage_one = |src: &Path| -> Option<PathBuf> {
        if !src.is_file() {
            return None;
        }
        let canon_src = fs::canonicalize(src).unwrap_or_else(|_| src.to_path_buf());
        if canon_src.starts_with(&canon_repo) {
            if !staged_list.iter().any(|p| p == &canon_src) {
                staged_list.push(canon_src.clone());
            }
            return Some(canon_src);
        }
        if let Some(existing) = staged_map.get(&canon_src) {
            return Some(existing.clone());
        }
        if !handoff_prepared {
            if fs::create_dir_all(&handoff_dir).is_err() {
                return None;
            }
            let _ = ensure_git_info_exclude(repo_path, ".baldric-handoff/");
            handoff_prepared = true;
        }
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let short_id = &Uuid::new_v4().simple().to_string()[..6];
        let clean_name = sanitize_handoff_filename(&canon_src);
        let dest = handoff_dir.join(format!("{ts}-{short_id}-{clean_name}"));
        if fs::copy(&canon_src, &dest).is_err() {
            return None;
        }
        staged_map.insert(canon_src, dest.clone());
        staged_list.push(dest.clone());
        Some(dest)
    };

    let mut rewritten = ask.to_string();

    // 1. Stage explicit --file attachments
    for raw in explicit_files {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let expanded = expand_tilde(trimmed);
        if let Some(dest) = stage_one(&expanded) {
            let dest_str = dest.to_string_lossy().to_string();
            if rewritten.contains(trimmed) {
                rewritten = rewritten.replace(trimmed, &dest_str);
            }
            let exp_str = expanded.to_string_lossy().to_string();
            if exp_str != trimmed && rewritten.contains(&exp_str) {
                rewritten = rewritten.replace(&exp_str, &dest_str);
            }
        }
    }

    // 2. Fallback safety net: auto-detect any brain/ or ~/.baldric/ paths mentioned in ask text
    let mut prefixes: Vec<String> = vec![
        "~/.gemini/antigravity/brain/".to_string(),
        "~/.baldric/".to_string(),
    ];
    let hd = home_dir();
    let default_brain = hd.join(".gemini/antigravity/brain");
    let default_baldric = hd.join(".baldric");
    for base in [
        brain_dir.to_path_buf(),
        baldric_home.to_path_buf(),
        default_brain,
        default_baldric,
    ] {
        for cand in [Some(base.clone()), fs::canonicalize(&base).ok()]
            .into_iter()
            .flatten()
        {
            let mut s = cand.to_string_lossy().to_string();
            if !s.is_empty() {
                if !s.ends_with('/') {
                    s.push('/');
                }
                if !prefixes.iter().any(|p| p == &s) {
                    prefixes.push(s);
                }
            }
        }
    }
    prefixes.sort_by_key(|b| std::cmp::Reverse(b.len()));
    let alt = prefixes
        .iter()
        .map(|p| regex::escape(p))
        .collect::<Vec<_>>()
        .join("|");
    if let Ok(re) = Regex::new(&format!(r#"(?:{alt})[^\s'"`<>()\[\]]+"#)) {
        let mut matches: Vec<String> = re
            .find_iter(&rewritten)
            .map(|m| m.as_str().to_string())
            .collect();
        matches.sort_by_key(|b| std::cmp::Reverse(b.len()));
        matches.dedup();

        for raw_match in matches {
            let mut candidate = raw_match.as_str();
            let mut resolved_file: Option<(String, PathBuf)> = None;
            loop {
                let p = expand_tilde(candidate);
                if p.is_file() {
                    resolved_file = Some((candidate.to_string(), p));
                    break;
                }
                if let Some(stripped) =
                    candidate.strip_suffix(|c: char| matches!(c, '.' | ',' | ';' | ':' | '!' | '?'))
                {
                    if stripped.is_empty() {
                        break;
                    }
                    candidate = stripped;
                } else {
                    break;
                }
            }
            if let Some((matched_tok, src_path)) = resolved_file {
                if let Some(dest) = stage_one(&src_path) {
                    let dest_str = dest.to_string_lossy().to_string();
                    rewritten = rewritten.replace(&matched_tok, &dest_str);
                }
            }
        }
    }

    (rewritten, staged_list)
}

pub fn extract_forward_origin(msg: &Value) -> String {
    if let Some(origin) = msg.get("forward_origin").and_then(|v| v.as_object()) {
        let otype = origin.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if otype == "user" {
            if let Some(u) = origin.get("sender_user").and_then(|v| v.as_object()) {
                let first = u.get("first_name").and_then(|v| v.as_str()).unwrap_or("");
                let last = u.get("last_name").and_then(|v| v.as_str()).unwrap_or("");
                let full = format!("{first} {last}").trim().to_string();
                if !full.is_empty() {
                    return full;
                }
                return u
                    .get("username")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
            }
        } else if otype == "hidden_user" {
            return origin
                .get("sender_user_name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
        } else if otype == "chat" || otype == "channel" {
            if let Some(ch) = origin
                .get("sender_chat")
                .or_else(|| origin.get("chat"))
                .and_then(|v| v.as_object())
            {
                return ch
                    .get("title")
                    .or_else(|| ch.get("username"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim()
                    .to_string();
            }
        }
    }
    if let Some(name) = msg.get("forward_sender_name").and_then(|v| v.as_str()) {
        if !name.trim().is_empty() {
            return name.trim().to_string();
        }
    }
    if let Some(u) = msg.get("forward_from").and_then(|v| v.as_object()) {
        let first = u.get("first_name").and_then(|v| v.as_str()).unwrap_or("");
        let last = u.get("last_name").and_then(|v| v.as_str()).unwrap_or("");
        return format!("{first} {last}").trim().to_string();
    }
    String::new()
}

pub fn detect_complexity_hint(text: &str) -> Option<&'static str> {
    let lower = format!(" {} ", text.to_lowercase());
    if [" #high ", " @high ", " #complex ", " @pro ", " neon high "]
        .iter()
        .any(|tok| lower.contains(tok))
    {
        return Some("complex");
    }
    if [" #medium ", " @medium ", " #neon ", " @neon ", " neon medium "]
        .iter()
        .any(|tok| lower.contains(tok))
    {
        return Some("medium");
    }
    if [" #flash ", " @flash ", " #cheap "]
        .iter()
        .any(|tok| lower.contains(tok))
    {
        return Some("standard");
    }
    None
}

#[derive(Debug, Clone, Serialize)]
pub struct TickReport {
    pub telegram_ingested: usize,
    pub discord_ingested: usize,
    pub queue_ingested: usize,
    pub timers_fired: usize,
    pub runs_reconciled: usize,
    pub dispatched_run: Option<String>,
    pub outbox_sent: usize,
}

pub struct BaldricDaemon<T: TelegramTransport, D: AgentDispatcher> {
    pub cfg: BaldricConfig,
    pub db: BaldricDB,
    pub telegram: T,
    pub discord: Box<dyn DiscordTransport>,
    pub dispatcher: D,
    pub verbose: bool,
    last_reminders_poll: Option<Instant>,
}

impl BaldricDaemon<TelegramClient, AntigravityDispatcher> {
    pub fn from_config(cfg: BaldricConfig, verbose: bool) -> Result<Self> {
        let db = BaldricDB::open(cfg.paths().db_file())?;
        init_state(&cfg, &db)?;
        let telegram = TelegramClient::new(
            cfg.telegram_bot_token(),
            cfg.telegram_allowed_chat_id,
            cfg.telegram_poll_timeout_sec,
            cfg.rate_limit_max_messages,
            cfg.rate_limit_window_sec,
        );
        let discord = DiscordClient::new(
            cfg.discord_enabled,
            cfg.discord_bot_token(),
            cfg.discord_allowed_guild_id.clone(),
            cfg.discord_allowed_user_id.clone(),
            cfg.rate_limit_max_messages,
            cfg.rate_limit_window_sec,
        );
        let dispatcher = AntigravityDispatcher::new(cfg.agentapi_bin.clone(), cfg.project_id.clone());
        Ok(Self {
            cfg,
            db,
            telegram,
            discord: Box::new(discord),
            dispatcher,
            verbose,
            last_reminders_poll: None,
        })
    }
}

impl<T: TelegramTransport, D: AgentDispatcher> BaldricDaemon<T, D> {
    pub fn new(cfg: BaldricConfig, telegram: T, dispatcher: D, verbose: bool) -> Result<Self> {
        let db = BaldricDB::open(cfg.paths().db_file())?;
        init_state(&cfg, &db)?;
        Ok(Self {
            cfg,
            db,
            telegram,
            discord: Box::new(NullDiscordTransport),
            dispatcher,
            verbose,
            last_reminders_poll: None,
        })
    }

    pub fn with_discord(mut self, discord: impl DiscordTransport + 'static) -> Self {
        self.discord = Box::new(discord);
        self
    }

    fn log_info(&self, msg: &str) {
        if self.verbose {
            eprintln!("[baldricd] {msg}");
        }
    }

    fn enqueue_outbox_for_route(
        &self,
        route: &RouteId,
        text: &str,
        kind: &str,
        task_slug: Option<&str>,
        dedup_key: Option<&str>,
    ) -> Result<Option<i64>> {
        let mut meta = serde_json::Map::new();
        meta.insert("route_id".into(), Value::String(route.canonical()));
        let tv = route.to_thread_json();
        if !tv.is_null() {
            meta.insert("thread_id".into(), tv);
        }
        self.db.enqueue_outbox_on_channel(
            route.surface().as_str(),
            text,
            kind,
            task_slug,
            dedup_key,
            Some(&Value::Object(meta)),
        )
    }

    fn enqueue_outbox_in_thread(
        &self,
        text: &str,
        kind: &str,
        task_slug: Option<&str>,
        dedup_key: Option<&str>,
        thread_id: Option<i64>,
    ) -> Result<Option<i64>> {
        self.enqueue_outbox_for_route(
            &RouteId::telegram(thread_id),
            text,
            kind,
            task_slug,
            dedup_key,
        )
    }

    // --- Step 1: Telegram Intake + Tier-0 Commands ---

    pub fn poll_telegram(&mut self, timeout_override: Option<u64>) -> Result<usize> {
        if !self.telegram.enabled() {
            return Ok(0);
        }
        let offset: i64 = self
            .db
            .get_kv_or("telegram_offset", "0")?
            .parse()
            .unwrap_or(0);
        let updates = match self.telegram.get_updates(offset, timeout_override) {
            Ok(u) => u,
            Err(e) => {
                eprintln!("[baldricd] Telegram getUpdates error: {e}");
                return Ok(0);
            }
        };

        let mut ingested = 0;
        let mut max_uid = offset - 1;
        for upd in updates {
            let uid = upd.get("update_id").and_then(|v| v.as_i64()).unwrap_or(0);
            if uid > max_uid {
                max_uid = uid;
            }
            if let Some(cb) = upd.get("callback_query").filter(|v| !v.is_null()) {
                ingested += self.handle_callback_query(uid, cb)?;
                continue;
            }
            let Some(msg) = upd.get("message").filter(|v| !v.is_null()) else {
                continue;
            };
            let chat_id = msg.pointer("/chat/id").and_then(|v| v.as_i64()).unwrap_or(0);
            if chat_id != self.cfg.telegram_allowed_chat_id {
                continue;
            }
            let text = msg
                .get("text")
                .or_else(|| msg.get("caption"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            let attachments = self.download_telegram_attachments(msg);
            if text.is_empty() && attachments.is_empty() {
                continue;
            }
            let thread_id = msg.get("message_thread_id").and_then(|v| v.as_i64());
            let inbound = InboundMessage {
                surface: ChatSurface::Telegram,
                external_id: format!("tg:{uid}"),
                cmd_dedup: format!("cmd:{uid}"),
                route: RouteId::telegram(thread_id),
                parent_route: None,
                thread_name: None,
                message_id: msg.get("message_id").map(|v| {
                    v.as_i64()
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| v.to_string())
                }),
                text: text.to_string(),
                attachments,
                forwarded_from: extract_forward_origin(msg),
                timestamp: msg.get("date").cloned(),
            };
            ingested += self.handle_inbound_message(inbound)?;
        }

        if max_uid >= offset {
            self.db.set_kv("telegram_offset", &(max_uid + 1).to_string())?;
        }
        Ok(ingested)
    }

    // --- Step 1b: Discord Gateway Event Drain ---

    pub fn poll_discord(&mut self) -> Result<usize> {
        if !self.discord.enabled() {
            return Ok(0);
        }
        let events = self.discord.drain_events();
        let mut ingested = 0;
        let inbox_dir = self.cfg.paths().inbox_dir();

        for ev in events {
            match ev {
                DiscordEvent::Ready { session_id, resumed } => {
                    self.log_info(&format!(
                        "Discord Gateway {} (session={})",
                        if resumed { "resumed" } else { "ready" },
                        &session_id[..8.min(session_id.len())]
                    ));
                    if !resumed {
                        ingested += self.catchup_discord_routes().unwrap_or(0);
                    }
                }
                DiscordEvent::ThreadUpdate {
                    thread_id,
                    parent_id,
                    name,
                    ..
                } => {
                    let route = RouteId::discord(&thread_id);
                    if !name.trim().is_empty() {
                        let _ = self.db.update_chat_route_title(&route, name.trim());
                    }
                    // If this new/updated thread lives under a bound Space, eagerly materialize inheritance
                    if let Some(pid) = parent_id.as_deref() {
                        let parent = RouteId::discord(pid);
                        let _ = self.db.resolve_effective_chat_route(
                            &route,
                            Some(&parent),
                            Some(name.trim()),
                        );
                    }
                }
                DiscordEvent::InteractionButton {
                    interaction_id,
                    interaction_token,
                    channel_id,
                    custom_id,
                    message_content,
                    ..
                } => {
                    if let Some((action, raw_ref)) = custom_id.split_once(':') {
                        if matches!(action, "approve" | "reject" | "approve_ob" | "reject_ob") {
                            let (count, ack_text) = self.handle_inbound_action(InboundAction {
                                surface: ChatSurface::Discord,
                                external_id: format!("dc_int:{interaction_id}"),
                                route: RouteId::discord(&channel_id),
                                action: action.to_string(),
                                target_ref: raw_ref.trim().to_string(),
                            })?;
                            let updated = if message_content.trim().is_empty() {
                                format!("**{ack_text}**")
                            } else {
                                format!("{}\n\n— **{ack_text}**", message_content.trim())
                            };
                            self.discord.ack_interaction(
                                &interaction_id,
                                &interaction_token,
                                &updated,
                            );
                            ingested += count;
                        } else if matches!(action, "spark_like" | "spark_dismiss") {
                            let spark_id = raw_ref.trim();
                            let new_status = if action == "spark_like" {
                                "liked"
                            } else {
                                "dismissed"
                            };
                            let ack_line = match self
                                .db
                                .update_spark_feedback(spark_id, new_status, "")
                            {
                                Ok(Some(_)) if action == "spark_like" => {
                                    format!("👍 Marked `{spark_id}` as interesting (reply in a thread if you want me to spin up a worker).")
                                }
                                Ok(Some(_)) => {
                                    format!("👎 Passed on `{spark_id}` — noted for future scouting.")
                                }
                                _ => format!("Spark `{spark_id}` not found."),
                            };
                            let updated = if message_content.trim().is_empty() {
                                format!("_{ack_line}_")
                            } else {
                                format!("{}\n\n_{ack_line}_", message_content.trim())
                            };
                            self.discord.ack_interaction(
                                &interaction_id,
                                &interaction_token,
                                &updated,
                            );
                        }
                    }
                }
                DiscordEvent::MessageCreate {
                    message_id,
                    channel_id,
                    parent_id,
                    thread_name,
                    content,
                    attachments,
                    timestamp,
                    ..
                } => {
                    let mut downloaded = Vec::new();
                    for att in &attachments {
                        match self.discord.download_attachment(
                            &att.url,
                            &inbox_dir,
                            Some(&att.filename),
                        ) {
                            Ok(path) => downloaded.push(path.to_string_lossy().to_string()),
                            Err(e) => eprintln!("[baldricd] Discord attachment download error: {e}"),
                        }
                    }
                    let text = content.trim();
                    if text.is_empty() && downloaded.is_empty() {
                        continue;
                    }
                    let inbound = InboundMessage {
                        surface: ChatSurface::Discord,
                        external_id: format!("dc:{message_id}"),
                        cmd_dedup: format!("cmd:dc:{message_id}"),
                        route: RouteId::discord(&channel_id),
                        parent_route: parent_id.as_deref().map(RouteId::discord),
                        thread_name,
                        message_id: Some(message_id),
                        text: text.to_string(),
                        attachments: downloaded,
                        forwarded_from: String::new(),
                        timestamp: timestamp.map(Value::String),
                    };
                    ingested += self.handle_inbound_message(inbound)?;
                }
            }
        }
        Ok(ingested)
    }

    fn catchup_discord_routes(&mut self) -> Result<usize> {
        let routes = self.db.list_chat_routes(Some("discord"))?;
        let mut caught_up = 0;
        let inbox_dir = self.cfg.paths().inbox_dir();
        for rt in routes.into_iter().filter(|r| !r.last_message_id.is_empty()).take(15) {
            let Ok(mut msgs) = self
                .discord
                .fetch_messages_after(&rt.channel_id, &rt.last_message_id, 10)
            else {
                continue;
            };
            // Discord returns newest-first; sort ascending by snowflake ID so messages replay in order
            msgs.sort_by_key(|m| {
                m.get("id")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0)
            });
            for m in msgs {
                if m.pointer("/author/bot").and_then(|v| v.as_bool()) == Some(true) {
                    continue;
                }
                let author_id = m.pointer("/author/id").and_then(|v| v.as_str()).unwrap_or("");
                if !self.cfg.discord_allowed_user_id.is_empty()
                    && author_id != self.cfg.discord_allowed_user_id
                {
                    continue;
                }
                let Some(mid) = m.get("id").and_then(|v| v.as_str()) else {
                    continue;
                };
                let content = m.get("content").and_then(|v| v.as_str()).unwrap_or("").trim();
                let mut downloaded = Vec::new();
                if let Some(atts) = m.get("attachments").and_then(|v| v.as_array()) {
                    for a in atts {
                        if let Some(url) = a.get("url").and_then(|v| v.as_str()) {
                            let fname = a.get("filename").and_then(|v| v.as_str());
                            if let Ok(path) =
                                self.discord.download_attachment(url, &inbox_dir, fname)
                            {
                                downloaded.push(path.to_string_lossy().to_string());
                            }
                        }
                    }
                }
                if content.is_empty() && downloaded.is_empty() {
                    continue;
                }
                let inbound = InboundMessage {
                    surface: ChatSurface::Discord,
                    external_id: format!("dc:{mid}"),
                    cmd_dedup: format!("cmd:dc:{mid}"),
                    route: RouteId::discord(&rt.channel_id),
                    parent_route: if rt.parent_id.is_empty() {
                        None
                    } else {
                        Some(RouteId::discord(&rt.parent_id))
                    },
                    thread_name: if rt.title.is_empty() {
                        None
                    } else {
                        Some(rt.title.clone())
                    },
                    message_id: Some(mid.to_string()),
                    text: content.to_string(),
                    attachments: downloaded,
                    forwarded_from: String::new(),
                    timestamp: m.get("timestamp").cloned(),
                };
                caught_up += self.handle_inbound_message(inbound)?;
            }
        }
        Ok(caught_up)
    }

    fn download_telegram_attachments(&self, msg: &Value) -> Vec<String> {
        let mut downloaded = Vec::new();
        let inbox_dir = self.cfg.paths().inbox_dir();

        if let Some(photos) = msg.get("photo").and_then(|v| v.as_array()) {
            if let Some(file_id) = photos
                .last()
                .and_then(|p| p.get("file_id"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                match self
                    .telegram
                    .download_file(file_id, &inbox_dir, Some("photo.jpg"))
                {
                    Ok(path) => downloaded.push(path.to_string_lossy().to_string()),
                    Err(e) => eprintln!("[baldricd] Telegram photo download error: {e}"),
                }
            }
        }

        if let Some(doc) = msg.get("document").and_then(|v| v.as_object()) {
            if let Some(file_id) = doc
                .get("file_id")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                let suggested = doc.get("file_name").and_then(|v| v.as_str());
                match self.telegram.download_file(file_id, &inbox_dir, suggested) {
                    Ok(path) => downloaded.push(path.to_string_lossy().to_string()),
                    Err(e) => eprintln!("[baldricd] Telegram document download error: {e}"),
                }
            }
        }

        downloaded
    }

    pub fn handle_callback_query(&mut self, update_id: i64, cb: &Value) -> Result<usize> {
        let chat_id = cb
            .pointer("/message/chat/id")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        if chat_id != self.cfg.telegram_allowed_chat_id {
            return Ok(0);
        }
        let data = cb.get("data").and_then(|v| v.as_str()).unwrap_or("");
        let cb_id = cb.get("id").and_then(|v| v.as_str()).unwrap_or("");
        let thread_id = cb
            .pointer("/message/message_thread_id")
            .and_then(|v| v.as_i64());

        if let Some((action, raw_ref)) = data.split_once(':') {
            if matches!(action, "approve" | "reject" | "approve_ob" | "reject_ob") {
                let (count, ack_text) = self.handle_inbound_action(InboundAction {
                    surface: ChatSurface::Telegram,
                    external_id: format!("tg_cb:{update_id}"),
                    route: RouteId::telegram(thread_id),
                    action: action.to_string(),
                    target_ref: raw_ref.trim().to_string(),
                })?;
                self.telegram.answer_callback_query(cb_id, &ack_text);
                return Ok(count);
            }
        }
        Ok(0)
    }

    pub fn handle_inbound_action(&mut self, act: InboundAction) -> Result<(usize, String)> {
        let approved = matches!(act.action.as_str(), "approve" | "approve_ob");
        let slug = if matches!(act.action.as_str(), "approve_ob" | "reject_ob") {
            let ob_id = act.target_ref.trim().parse::<i64>().ok();
            let resolved = ob_id
                .and_then(|id| self.db.get_outbox_item(id).ok().flatten())
                .and_then(|ob| ob.task_slug);
            match resolved {
                Some(s) if !s.trim().is_empty() => s.trim().to_string(),
                _ => return Ok((0, "Approval item not found".to_string())),
            }
        } else {
            act.target_ref.trim().to_string()
        };
        let ack = format!("{} {slug}", if approved { "Approved" } else { "Rejected" });
        let count = self.enqueue_approval(
            &act.external_id,
            &slug,
            approved,
            "",
            Some(&act.route),
            act.surface.display_name(),
        )?;
        Ok((count, ack))
    }

    pub fn handle_inbound_message(&mut self, msg: InboundMessage) -> Result<usize> {
        let text = msg.text.as_str();
        let attachments = msg.attachments.as_slice();
        let lower = text.to_lowercase();
        let cmd_dedup = msg.cmd_dedup.as_str();
        let route = &msg.route;
        let thread_id = route.telegram_thread_id();
        let surface_name = msg.surface.display_name();
        let source_str = msg.surface.as_str();

        if let Some(mid) = msg.message_id.as_deref() {
            let _ = self.db.update_chat_route_last_message_id(route, mid);
        }

        let first_tok = text.split_whitespace().next().unwrap_or("");
        let cmd_word = first_tok
            .split('@')
            .next()
            .unwrap_or("")
            .to_lowercase();
        let has_args = text.split_whitespace().nth(1).is_some();

        if !has_args && (cmd_word == "/brief" || cmd_word == "/digest") {
            let brief = fs::read_to_string(self.cfg.paths().brief_file())
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|_| "No brief yet.".into());
            self.enqueue_outbox_for_route(route, &brief, "digest", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if !has_args && cmd_word == "/tasks" {
            let s = self.format_tasks_summary()?;
            self.enqueue_outbox_for_route(route, &s, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if !has_args && cmd_word == "/status" {
            let s = self.format_status_summary()?;
            self.enqueue_outbox_for_route(route, &s, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if !has_args && cmd_word == "/threads" {
            let routes = self.db.list_chat_routes(None)?;
            let reply = if routes.is_empty() {
                "No bound threads/spaces yet.\nCreate one with `/thread <repo|topic>` (Telegram) or bind any channel/thread with `/bind <repo|topic>`.".into()
            } else {
                let mut lines = vec!["**Bound Chat Routes**".to_string()];
                for th in routes {
                    let mut target = if th.kind == "repo" && !th.repo_name.is_empty() {
                        let cid_short: String = th.conversation_id.chars().take(8).collect();
                        if cid_short.is_empty() {
                            format!("repo `{}` (new conv)", th.repo_name)
                        } else {
                            format!("repo `{}` (conv `{cid_short}`)", th.repo_name)
                        }
                    } else if th.kind == "topic" && !th.topic_slug.is_empty() {
                        format!("topic `topics/{}.md`", th.topic_slug)
                    } else {
                        th.kind.clone()
                    };
                    if !th.active_task_slug.is_empty() {
                        target.push_str(&format!(" | patched worker `{}`", th.active_task_slug));
                    }
                    lines.push(format!(
                        "- **{}** (`{}`) → {}",
                        if th.title.is_empty() { &th.route_id } else { &th.title },
                        th.route_id,
                        target
                    ));
                }
                lines.join("\n")
            };
            self.enqueue_outbox_for_route(route, &reply, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if cmd_word == "/usage" {
            let arg = text
                .split_once(char::is_whitespace)
                .map(|x| x.1.trim().to_lowercase())
                .unwrap_or_default();
            let _ = sync_unrecorded_usage(&self.cfg, &self.db, 200);
            if arg == "html" || arg == "report" {
                match render_usage_html(&self.cfg, &self.db, None) {
                    Ok(html_path) => {
                        let d7 = summarize_usage(&self.db, Some(7), "Last 7 Days")?;
                        let cap = format!("Token usage dashboard (7d: {})", format_usage_one_liner(&d7));
                        let mut meta = serde_json::Map::new();
                        meta.insert(
                            "file_path".into(),
                            Value::String(html_path.to_string_lossy().to_string()),
                        );
                        meta.insert("route_id".into(), Value::String(route.canonical()));
                        let tv = route.to_thread_json();
                        if !tv.is_null() {
                            meta.insert("thread_id".into(), tv);
                        }
                        self.db.enqueue_outbox_on_channel(
                            source_str,
                            &cap,
                            "message",
                            None,
                            Some(cmd_dedup),
                            Some(&Value::Object(meta)),
                        )?;
                    }
                    Err(e) => {
                        self.enqueue_outbox_for_route(
                            route,
                            &format!("Failed to generate usage HTML report: {e}"),
                            "message",
                            None,
                            Some(cmd_dedup),
                        )?;
                    }
                }
            } else {
                let (days, label) = match arg.as_str() {
                    "today" | "1d" => (Some(1), "Today"),
                    "30d" | "month" => (Some(30), "Last 30 Days"),
                    "all" => (None, "All Time"),
                    _ => (Some(7), "Last 7 Days"),
                };
                let summary = summarize_usage(&self.db, days, label)?;
                let txt = format_usage_telegram(&summary);
                self.enqueue_outbox_for_route(route, &txt, "message", None, Some(cmd_dedup))?;
            }
            return Ok(0);
        }

        if !has_args && cmd_word == "/help" {
            let help = "**baldric commands**\n\
- `/brief` — latest cached daily brief (0 tokens)\n\
- `/brief-now` — generate & send a fresh daily brief\n\
- `/review` — generate a lightweight weekly project & memory review\n\
- `/usage [today|7d|30d|all|html]` — exact token usage & cache-hit stats (0 tokens)\n\
- `/ledger` — prioritized action ledger (0 tokens)\n\
- `/done <L-001> [note]` — mark ledger item done (0 tokens)\n\
- `/dismiss <L-001> [note]` — dismiss ledger item (0 tokens)\n\
- `/snooze <L-001> <2h|1d|3d> [reason]` — snooze item (0 tokens)\n\
- `/p0 <L-001>` .. `/p3 <L-001>` — reprioritize item (0 tokens)\n\
- `/projects` — active ~/code projects & Antigravity threads (0 tokens)\n\
- `/threads` — list bound Telegram/Discord routes (0 tokens)\n\
- `/thread <repo|topic:slug|name>` — create a Telegram thread or Discord thread in the current space\n\
- `/rename <new title>` — rename current Discord thread (0 tokens)\n\
- `/bind <repo|topic:slug|name>` / `/unbind` — bind or unbind current channel/thread (0 tokens)\n\
- `/reset` (or `/new`) — start a fresh conversation context for this thread (0 tokens)\n\
- `/repo <name> [--new] <ask>` — send an instruction to another repo's workspace\n\
- `/tasks` — active tasks (0 tokens)\n\
- `/status` — daemon, ledger, queue & memory health (0 tokens)\n\
- `/ingest` — run ingestion & prioritization pass\n\
- `/dream` — trigger a memory consolidation pass\n\
- `/medium <ask>` (or `/neon <ask>`) — dispatch directly to Neon Medium worker\n\
- `/high <ask>` — dispatch directly to Neon High worker\n\
- `/approve <slug> [note]` / `/reject <slug> [note]` — resolve blocked task\n\
- Repo threads auto-route to that repo; topic channels/threads preload & consolidate into `topics/<slug>.md`; any other message → Intake (`flash`)";
            self.enqueue_outbox_for_route(route, help, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if !has_args && cmd_word == "/ledger" {
            ledger_maintenance(&self.cfg.paths(), &self.db, None)?;
            let txt = format_ledger_telegram(&self.db, 20)?;
            self.enqueue_outbox_for_route(route, &txt, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if !has_args && cmd_word == "/projects" {
            let tracked = self
                .db
                .list_project_states(Some(&["active", "paused"]), false, 20)?;
            let text_out = if !tracked.is_empty() {
                format_tracked_projects_telegram(&tracked)
            } else {
                let projs = scan_code_projects(
                    &self.cfg.project_roots,
                    self.cfg.project_lookback_days,
                    self.cfg.project_max_items,
                    &self.cfg.project_ignore_names,
                    None,
                );
                let convs = scan_antigravity_conversations(
                    Some(&self.dispatcher),
                    self.cfg.conversation_decay_days,
                    self.cfg.project_max_items,
                    None,
                );
                format_projects_telegram(&projs, &convs)
            };
            self.enqueue_outbox_for_route(route, &text_out, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if cmd_word == "/thread" && has_args && msg.surface == ChatSurface::Telegram {
            let arg = text
                .split_once(char::is_whitespace)
                .map(|x| x.1.trim())
                .unwrap_or("");
            if !arg.is_empty() {
                let (force_topic, clean_arg) = if let Some(rest) = arg.strip_prefix("topic:") {
                    (true, rest.trim())
                } else {
                    (false, arg)
                };
                let resolved = if force_topic {
                    None
                } else {
                    self.db.resolve_repo_target(clean_arg)?
                };
                let (title, kind, repo_name, topic_slug, project_id, conv_id) = match resolved {
                    Some((cname, pid, cid)) => (
                        cname.clone(),
                        "repo",
                        cname,
                        String::new(),
                        pid,
                        cid,
                    ),
                    None => {
                        let slug = ensure_topic_exists(
                            &self.cfg.paths(),
                            &self.db,
                            clean_arg,
                            clean_arg,
                            self.cfg.max_topic_lines,
                        )?;
                        (
                            clean_arg.to_string(),
                            "topic",
                            String::new(),
                            slug,
                            String::new(),
                            String::new(),
                        )
                    }
                };
                match self.telegram.create_forum_topic(&title) {
                    Ok(new_tid) => {
                        self.db.upsert_telegram_thread(
                            new_tid,
                            &title,
                            kind,
                            &repo_name,
                            &topic_slug,
                            &project_id,
                            &conv_id,
                            "",
                        )?;
                        let greeting = if kind == "repo" {
                            let cid_note = if conv_id.is_empty() {
                                "will open a new workspace conversation".to_string()
                            } else {
                                format!("continuing conv `{}`", &conv_id[..8.min(conv_id.len())])
                            };
                            format!(
                                "Thread bound to repo **`{repo_name}`** ({cid_note}).\nSend messages here to work directly in `{repo_name}`, or `/unbind` to switch back to Baldric Intake."
                            )
                        } else {
                            format!(
                                "Thread bound to topic **`topics/{topic_slug}.md`** (`#{new_tid}`).\nMessages here preload this topic in Intake and consolidate into it during nightly dreaming."
                            )
                        };
                        self.enqueue_outbox_in_thread(
                            &greeting,
                            "message",
                            None,
                            Some(&format!("{cmd_dedup}:greet")),
                            Some(new_tid),
                        )?;
                        if thread_id != Some(new_tid) {
                            let confirm = if kind == "repo" {
                                format!("Created thread **{title}** (`#{new_tid}`) bound to repo `{repo_name}`.")
                            } else {
                                format!("Created thread **{title}** (`#{new_tid}`) bound to topic `topics/{topic_slug}.md`.")
                            };
                            self.enqueue_outbox_for_route(
                                route,
                                &confirm,
                                "message",
                                None,
                                Some(cmd_dedup),
                            )?;
                        }
                    }
                    Err(e) => {
                        let msg_err = format!(
                            "Could not create Telegram thread `{title}`: {e}\n_(Make sure Threaded Mode is enabled in @BotFather Mini App.)_"
                        );
                        self.enqueue_outbox_for_route(
                            route,
                            &msg_err,
                            "message",
                            None,
                            Some(cmd_dedup),
                        )?;
                    }
                }
                return Ok(0);
            }
        }

        if cmd_word == "/thread" && has_args && msg.surface == ChatSurface::Discord {
            let arg = text
                .split_once(char::is_whitespace)
                .map(|x| x.1.trim())
                .unwrap_or("");
            if !arg.is_empty() {
                let parent_channel = route.channel_id();
                let parent_route_row = self.db.get_chat_route(&route.canonical())?;
                let (kind, repo_name, topic_slug, project_id, model_override) =
                    if let Some(pr) = parent_route_row.as_ref().filter(|p| p.kind != "general") {
                        (
                            pr.kind.clone(),
                            pr.repo_name.clone(),
                            pr.topic_slug.clone(),
                            pr.project_id.clone(),
                            pr.model_override.clone(),
                        )
                    } else {
                        (
                            "general".to_string(),
                            String::new(),
                            String::new(),
                            String::new(),
                            String::new(),
                        )
                    };
                let greeting = if kind == "topic" && !topic_slug.is_empty() {
                    format!("Thread opened in **`topics/{topic_slug}.md`**.")
                } else if kind == "repo" && !repo_name.is_empty() {
                    format!("Thread opened for repo **`{repo_name}`**.")
                } else {
                    format!("Thread **{arg}** ready.")
                };
                match self
                    .discord
                    .create_thread(parent_channel, arg, Some(&greeting))
                {
                    Ok(new_tid) => {
                        let child_route = RouteId::discord(&new_tid);
                        self.db.upsert_chat_route(
                            &child_route,
                            parent_channel,
                            arg,
                            &kind,
                            &repo_name,
                            &topic_slug,
                            &project_id,
                            "",
                            &model_override,
                        )?;
                        let confirm = format!("Created Discord thread **{arg}** (`{child_route}`).");
                        self.enqueue_outbox_for_route(
                            route,
                            &confirm,
                            "message",
                            None,
                            Some(cmd_dedup),
                        )?;
                    }
                    Err(e) => {
                        self.enqueue_outbox_for_route(
                            route,
                            &format!("Could not create Discord thread `{arg}`: {e}"),
                            "message",
                            None,
                            Some(cmd_dedup),
                        )?;
                    }
                }
                return Ok(0);
            }
        }

        if cmd_word == "/rename" && has_args {
            let new_name = text
                .split_once(char::is_whitespace)
                .map(|x| x.1.trim())
                .unwrap_or("");
            if !new_name.is_empty() {
                let reply = match msg.surface {
                    ChatSurface::Discord => {
                        match self.discord.rename_thread(route.channel_id(), new_name) {
                            Ok(()) => {
                                let _ = self.db.update_chat_route_title(route, new_name);
                                format!("Renamed thread to **{new_name}**.")
                            }
                            Err(e) => format!("Could not rename Discord thread: {e}"),
                        }
                    }
                    ChatSurface::Telegram => {
                        let _ = self.db.update_chat_route_title(route, new_name);
                        format!("Updated local title for `{route}` to **{new_name}** (rename the Telegram topic in-app to update its UI header).")
                    }
                };
                self.enqueue_outbox_for_route(route, &reply, "message", None, Some(cmd_dedup))?;
                return Ok(0);
            }
        }

        if cmd_word == "/bind" && has_args {
            let raw_arg = text
                .split_once(char::is_whitespace)
                .map(|x| x.1.trim())
                .unwrap_or("");
            let reply = if route.is_telegram_general() {
                "Run `/bind <repo|topic>` inside a Telegram thread or Discord channel/thread, or use `/thread <repo|topic>` to create one.".into()
            } else {
                let mut bind_force_new = false;
                let mut tokens: Vec<&str> = raw_arg.split_whitespace().collect();
                tokens.retain(|t| {
                    if *t == "--new" {
                        bind_force_new = true;
                        false
                    } else {
                        true
                    }
                });
                let cleaned_raw = tokens.join(" ");
                let (force_topic, clean_arg) = if let Some(rest) = cleaned_raw.strip_prefix("topic:") {
                    (true, rest.trim())
                } else {
                    (false, cleaned_raw.as_str())
                };
                let repo_match = if force_topic {
                    None
                } else {
                    self.db.resolve_repo_target(clean_arg)?
                };
                let parent_id = msg
                    .parent_route
                    .as_ref()
                    .map(|p| p.channel_id())
                    .unwrap_or("");
                match repo_match {
                    Some((cname, pid, cid)) => {
                        let effective_cid = if bind_force_new { "" } else { cid.as_str() };
                        let bind_title = msg
                            .thread_name
                            .as_deref()
                            .filter(|s| !s.trim().is_empty())
                            .unwrap_or(&cname);
                        self.db.upsert_chat_route(
                            route,
                            parent_id,
                            bind_title,
                            "repo",
                            &cname,
                            "",
                            &pid,
                            effective_cid,
                            "",
                        )?;
                        let cid_note = if effective_cid.is_empty() {
                            "fresh conv on next message".to_string()
                        } else {
                            format!("conv `{}`", &effective_cid[..8.min(effective_cid.len())])
                        };
                        format!(
                            "Bound `{route}` to repo **`{cname}`** ({cid_note}). Messages here now auto-route to `{cname}`."
                        )
                    }
                    None => {
                        let slug = ensure_topic_exists(
                            &self.cfg.paths(),
                            &self.db,
                            clean_arg,
                            clean_arg,
                            self.cfg.max_topic_lines,
                        )?;
                        let bind_title = msg
                            .thread_name
                            .as_deref()
                            .filter(|s| !s.trim().is_empty())
                            .unwrap_or(clean_arg);
                        self.db.upsert_chat_route(
                            route,
                            parent_id,
                            bind_title,
                            "topic",
                            "",
                            &slug,
                            "",
                            "",
                            "",
                        )?;
                        format!(
                            "Bound `{route}` to memory topic **`topics/{slug}.md`**. Messages here (and child threads in Discord) preload this topic and consolidate into it during dreaming."
                        )
                    }
                }
            };
            self.enqueue_outbox_for_route(route, &reply, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if !has_args && cmd_word == "/unbind" {
            let reply = if route.is_telegram_general() {
                "Run `/unbind` inside a bound thread or Discord channel.".into()
            } else if self.db.delete_chat_route(route)? {
                format!("Unbound `{route}`. Messages here now go to normal Baldric Intake.")
            } else {
                format!("Route `{route}` was not bound.")
            };
            self.enqueue_outbox_for_route(route, &reply, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if cmd_word == "/reset" || cmd_word == "/new" {
            let arg_raw = text
                .split_once(char::is_whitespace)
                .map(|x| x.1.trim())
                .unwrap_or("");
            let arg = arg_raw.to_lowercase();
            let th_opt = if route.is_telegram_general() {
                None
            } else {
                self.db.resolve_effective_chat_route(
                    route,
                    msg.parent_route.as_ref(),
                    msg.thread_name.as_deref(),
                )?
            };
            if cmd_word == "/new" && !arg_raw.is_empty() && arg != "overseer" {
                if let Some(th) = th_opt.as_ref().filter(|t| t.kind == "repo" && !t.repo_name.is_empty()) {
                    let _ = self.db.clear_chat_route_conversation(route)?;
                    let model = if let Some(hint) = detect_complexity_hint(arg_raw) {
                        self.cfg.model_for_complexity(hint)
                    } else if !th.model_override.is_empty() {
                        th.model_override.clone()
                    } else {
                        self.cfg.model_for_complexity("medium")
                    };
                    let mut payload = json!({
                        "repo_name": th.repo_name,
                        "text": arg_raw,
                        "force_new": true,
                        "model": model,
                        "route_id": route.canonical(),
                        "message_id": msg.message_id,
                    });
                    let tv = route.to_thread_json();
                    if !tv.is_null() {
                        payload["thread_id"] = tv;
                    }
                    if !attachments.is_empty() {
                        payload["files"] = json!(attachments);
                    }
                    let eid = self.db.enqueue_event(
                        source_str,
                        "repo_dispatch",
                        &payload,
                        Some(&msg.external_id),
                        Some(&th.repo_name),
                        None,
                        6,
                    )?;
                    return Ok(usize::from(eid.is_some()));
                }
            }
            let reply = if arg == "overseer" {
                let _ = self.db.delete_kv("overseer_session")?;
                "Reset centralized **Baldric Overseer** session. Next message will start a fresh Overseer conversation.".into()
            } else if let Some(th) = th_opt.as_ref().filter(|t| t.kind == "repo") {
                let _ = self.db.clear_chat_route_conversation(route)?;
                format!("Reset repo conversation for `{}` (binding kept). Next message will open a fresh workspace conversation.", th.route_id)
            } else if let Some(th) = th_opt.as_ref().filter(|t| !t.active_task_slug.is_empty()) {
                let _ = self.db.clear_chat_route_active_task(route)?;
                format!("Detached worker `{}` from `{}`. Messages here now go back to the **Baldric Overseer**.", th.active_task_slug, th.route_id)
            } else {
                let _ = self.db.delete_kv("overseer_session")?;
                "Reset centralized **Baldric Overseer** session. Next message will start a fresh Overseer conversation.".into()
            };
            self.enqueue_outbox_for_route(route, &reply, "message", None, Some(cmd_dedup))?;
            return Ok(0);
        }

        if cmd_word == "/repo" && has_args {
            let rest = text
                .split_once(char::is_whitespace)
                .map(|x| x.1.trim())
                .unwrap_or("");
            let mut parts = rest.splitn(2, char::is_whitespace);
            let repo_arg = parts.next().unwrap_or("").trim();
            let mut ask_part = parts.next().unwrap_or("").trim();
            let mut force_new = false;
            if let Some(after_new) = ask_part.strip_prefix("--new") {
                if after_new.is_empty() || after_new.starts_with(char::is_whitespace) {
                    force_new = true;
                    ask_part = after_new.trim();
                }
            }
            if !repo_arg.is_empty() && !ask_part.is_empty() {
                let tier = detect_complexity_hint(ask_part).unwrap_or("medium");
                let model = self.cfg.model_for_complexity(tier);
                let mut payload = json!({
                    "repo_name": repo_arg,
                    "text": ask_part,
                    "force_new": force_new,
                    "model": model,
                    "route_id": route.canonical(),
                });
                let tv = route.to_thread_json();
                if !tv.is_null() {
                    payload["thread_id"] = tv;
                }
                if !attachments.is_empty() {
                    payload["files"] = json!(attachments);
                }
                let eid = self.db.enqueue_event(
                    source_str,
                    "repo_dispatch",
                    &payload,
                    Some(&msg.external_id),
                    Some(repo_arg),
                    None,
                    6,
                )?;
                if eid.is_some() {
                    let mode_txt = if force_new { "new conversation" } else { "active conversation" };
                    self.enqueue_outbox_for_route(
                        route,
                        &format!("Routing to **`{repo_arg}`** ({mode_txt}, `{model}`)..."),
                        "message",
                        None,
                        Some(cmd_dedup),
                    )?;
                    return Ok(1);
                }
                return Ok(0);
            } else {
                self.enqueue_outbox_for_route(
                    route,
                    "Usage: `/repo <name> [--new] <instruction>`",
                    "message",
                    None,
                    Some(cmd_dedup),
                )?;
                return Ok(0);
            }
        }

        if lower.starts_with("/done ") || lower.starts_with("/dismiss ") {
            let parts: Vec<&str> = text.splitn(3, char::is_whitespace).collect();
            let cmd_name = parts[0].to_lowercase();
            let lid = parts.get(1).map(|s| s.trim()).unwrap_or("");
            let note = parts.get(2).map(|s| s.trim()).unwrap_or("");
            let new_status = if cmd_name == "/done" {
                "done"
            } else {
                "dismissed"
            };
            if !lid.is_empty() {
                let reason = if note.is_empty() {
                    format!("user {cmd_name} via {surface_name}")
                } else {
                    note.to_string()
                };
                let reply = match self.db.update_ledger_item(
                    lid,
                    &LedgerUpdate {
                        status: Some(new_status),
                        reason: &reason,
                        actor: "user",
                        ..Default::default()
                    },
                ) {
                    Ok(upd) => {
                        render_ledger_markdown(&self.cfg.paths(), &self.db)?;
                        if new_status == "done" && self.cfg.apple_reminders_enabled {
                            if let Err(e) = flush_reminder_completions(&self.cfg, &self.db, None) {
                                eprintln!("[baldricd] reminders completion writeback error: {e}");
                            }
                        }
                        format!("Marked `{}` ({}) as **{new_status}**.", upd.id, upd.title)
                    }
                    Err(_) => format!("Ledger item `{lid}` not found."),
                };
                self.enqueue_outbox_for_route(route, &reply, "message", None, Some(cmd_dedup))?;
                return Ok(0);
            }
        }

        if lower.starts_with("/snooze ") {
            let parts: Vec<&str> = text.splitn(4, char::is_whitespace).collect();
            if parts.len() >= 3 {
                let lid = parts[1].trim();
                let dur_spec = parts[2].trim();
                let note = parts.get(3).map(|s| s.trim()).unwrap_or("");
                let reply = match parse_duration(dur_spec) {
                    Ok(delta) => {
                        let until = format_iso(utc_now() + delta);
                        let reason = if note.is_empty() {
                            format!("snoozed {dur_spec} via {surface_name}")
                        } else {
                            note.to_string()
                        };
                        match self.db.update_ledger_item(
                            lid,
                            &LedgerUpdate {
                                status: Some("snoozed"),
                                snooze_until: Some(&until),
                                reason: &reason,
                                actor: "user",
                                ..Default::default()
                            },
                        ) {
                            Ok(upd) => {
                                render_ledger_markdown(&self.cfg.paths(), &self.db)?;
                                format!("Snoozed `{}` ({}) until `{until}`.", upd.id, upd.title)
                            }
                            Err(e) => format!("Could not snooze `{lid}`: {e}"),
                        }
                    }
                    Err(e) => format!("Could not snooze `{lid}`: {e}"),
                };
                self.enqueue_outbox_for_route(route, &reply, "message", None, Some(cmd_dedup))?;
                return Ok(0);
            }
        }

        if ["/p0 ", "/p1 ", "/p2 ", "/p3 "]
            .iter()
            .any(|p| lower.starts_with(p))
        {
            let parts: Vec<&str> = text.splitn(3, char::is_whitespace).collect();
            let prio: i64 = parts[0][2..3].parse().unwrap_or(2);
            let lid = parts.get(1).map(|s| s.trim()).unwrap_or("");
            let note = parts.get(2).map(|s| s.trim()).unwrap_or("");
            if !lid.is_empty() {
                let reason = if note.is_empty() {
                    format!("reprioritized to P{prio} via {surface_name}")
                } else {
                    note.to_string()
                };
                let reply = match self.db.update_ledger_item(
                    lid,
                    &LedgerUpdate {
                        priority: Some(prio),
                        reason: &reason,
                        actor: "user",
                        ..Default::default()
                    },
                ) {
                    Ok(upd) => {
                        render_ledger_markdown(&self.cfg.paths(), &self.db)?;
                        format!("Set `{}` ({}) to **P{prio}**.", upd.id, upd.title)
                    }
                    Err(_) => format!("Ledger item `{lid}` not found."),
                };
                self.enqueue_outbox_for_route(route, &reply, "message", None, Some(cmd_dedup))?;
                return Ok(0);
            }
        }

        if !has_args && cmd_word == "/ingest" {
            let eid = self.db.enqueue_event(
                source_str,
                "ingest_trigger",
                &json!({"reason": "manual /ingest command", "manual": true}),
                Some(&msg.external_id),
                None,
                None,
                0,
            )?;
            if eid.is_some() {
                self.enqueue_outbox_for_route(
                    route,
                    "Queued an ingestion pass.",
                    "message",
                    None,
                    Some(cmd_dedup),
                )?;
                return Ok(1);
            }
            return Ok(0);
        }

        if !has_args && cmd_word == "/brief-now" {
            let eid = self.db.enqueue_event(
                source_str,
                "brief_trigger",
                &json!({"reason": "manual /brief-now command", "manual": true}),
                Some(&msg.external_id),
                None,
                None,
                0,
            )?;
            if eid.is_some() {
                self.enqueue_outbox_for_route(
                    route,
                    "Generating a fresh brief now...",
                    "message",
                    None,
                    Some(cmd_dedup),
                )?;
                return Ok(1);
            }
            return Ok(0);
        }

        if !has_args && cmd_word == "/scout" {
            let mut pl = json!({
                "reason": "manual /scout command",
                "manual": true,
                "route_id": route.canonical(),
            });
            let tv = route.to_thread_json();
            if !tv.is_null() {
                pl["thread_id"] = tv;
            }
            let eid = self.db.enqueue_event(
                source_str,
                "scout_trigger",
                &pl,
                Some(&msg.external_id),
                None,
                None,
                2,
            )?;
            if eid.is_some() {
                self.enqueue_outbox_for_route(
                    route,
                    "Running a Baldric Scout pass (`gemini-4-neon-medium`)...",
                    "message",
                    None,
                    Some(cmd_dedup),
                )?;
                return Ok(1);
            }
            return Ok(0);
        }

        if !has_args && cmd_word == "/review" {
            let mut pl = json!({
                "reason": "manual /review command",
                "manual": true,
                "route_id": route.canonical(),
            });
            let tv = route.to_thread_json();
            if !tv.is_null() {
                pl["thread_id"] = tv;
            }
            let eid = self.db.enqueue_event(
                source_str,
                "review_trigger",
                &pl,
                Some(&msg.external_id),
                None,
                None,
                0,
            )?;
            if eid.is_some() {
                self.enqueue_outbox_for_route(
                    route,
                    "Generating your weekly review now...",
                    "message",
                    None,
                    Some(cmd_dedup),
                )?;
                return Ok(1);
            }
            return Ok(0);
        }

        if !has_args && cmd_word == "/dream" {
            let eid = self.db.enqueue_event(
                source_str,
                "dream_trigger",
                &json!({"reason": "manual /dream command", "manual": true}),
                Some(&msg.external_id),
                None,
                None,
                0,
            )?;
            if eid.is_some() {
                self.enqueue_outbox_for_route(
                    route,
                    "Queued a consolidation/dream pass (will run once active workers are idle).",
                    "message",
                    None,
                    Some(cmd_dedup),
                )?;
                return Ok(1);
            }
            return Ok(0);
        }

        if lower.starts_with("/medium ") || lower.starts_with("/neon ") || lower.starts_with("/high ") {
            let parts: Vec<&str> = text.splitn(2, char::is_whitespace).collect();
            let cmd_w = parts[0].to_lowercase();
            let ask = parts.get(1).map(|s| s.trim()).unwrap_or("");
            if !ask.is_empty() {
                let complexity = if cmd_w == "/high" {
                    "complex"
                } else {
                    "medium"
                };
                let model_tier = self.cfg.model_for_complexity(complexity);
                let title: String = ask.lines().next().unwrap_or(ask).chars().take(80).collect();
                let body = format!("# {title}\n\n## Goal\n{ask}\n");
                let doc = create_task_with_route(
                    &self.cfg.paths(),
                    &CreateTaskOpts {
                        title: &title,
                        body: &body,
                        slug: None,
                        complexity,
                        model_tier: &model_tier,
                        thread_id,
                        waiting_on: "",
                        next_check: "",
                        verification_steps: Vec::new(),
                    },
                    if route.is_telegram_general() { None } else { Some(route) },
                )?;
                let mut dpayload = json!({
                    "task_slug": doc.slug,
                    "model": model_tier,
                    "direct_ask": true,
                    "route_id": route.canonical(),
                });
                let tv = route.to_thread_json();
                if !tv.is_null() {
                    dpayload["thread_id"] = tv;
                }
                let eid = self.db.enqueue_event(
                    source_str,
                    "task_dispatch",
                    &dpayload,
                    Some(&msg.external_id),
                    Some(&doc.slug),
                    None,
                    5,
                )?;
                if eid.is_some() {
                    self.enqueue_outbox_for_route(
                        route,
                        &format!(
                            "Dispatched `{}` directly to **{complexity}** (`{model_tier}`).",
                            doc.slug
                        ),
                        "message",
                        None,
                        Some(cmd_dedup),
                    )?;
                    return Ok(1);
                }
                return Ok(0);
            }
        }

        if lower.starts_with("/approve ") || lower.starts_with("/reject ") {
            let parts: Vec<&str> = text.splitn(3, char::is_whitespace).collect();
            let approved = parts[0].to_lowercase() == "/approve";
            let slug = parts.get(1).map(|s| s.trim()).unwrap_or("");
            let note = parts.get(2).map(|s| s.trim()).unwrap_or("");
            if !slug.is_empty() {
                return self.enqueue_approval(
                    &msg.external_id,
                    slug,
                    approved,
                    note,
                    Some(route),
                    surface_name,
                );
            }
        }

        // Optional escape hatch: `@overseer ...` or `/overseer ...` bypasses repo/worker patch-through
        let first_tok_clean = first_tok.trim_end_matches([':', ',']);
        let (bypass_patch, clean_text) = if cmd_word == "/overseer"
            || first_tok_clean.eq_ignore_ascii_case("@overseer")
        {
            let rest = text
                .split_once(char::is_whitespace)
                .map(|x| x.1.trim())
                .unwrap_or("");
            (true, if rest.is_empty() { text } else { rest })
        } else {
            (false, text)
        };

        // Resolve direct route or inherit from parent Space (e.g. Discord Forum/Text channel -> Thread)
        let mut bound_topic_slug: Option<String> = None;
        let mut space_repo_name: Option<String> = None;
        let mut current_conv_id: Option<String> = None;
        let mut thread_title: Option<String> = msg
            .thread_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        if !route.is_telegram_general() {
            if let Some(th) = self.db.resolve_effective_chat_route(
                route,
                msg.parent_route.as_ref(),
                msg.thread_name.as_deref(),
            )? {
                if let Some(mid) = msg.message_id.as_deref() {
                    let _ = self.db.update_chat_route_last_message_id(route, mid);
                }
                if !th.title.is_empty() {
                    thread_title = Some(th.title.clone());
                }
                if th.kind == "repo" && !th.repo_name.is_empty() {
                    // Direct patch-through ONLY when this thread already has a bound conversation_id
                    // (and the user didn't escalate via @overseer).
                    // New threads (including child threads in a repo Space) and post-/reset threads
                    // have conversation_id == "" and go to the Overseer first so it can decide
                    // whether to start a new conversation, bind to an existing one, or handle directly.
                    if !bypass_patch && !th.conversation_id.is_empty() {
                        let effective_text = if clean_text.is_empty() {
                            "See attached file(s)."
                        } else {
                            clean_text
                        };
                        let model = if let Some(hint) = detect_complexity_hint(effective_text) {
                            self.cfg.model_for_complexity(hint)
                        } else if !th.model_override.is_empty() {
                            th.model_override.clone()
                        } else {
                            self.cfg.model_for_complexity("medium")
                        };
                        let mut payload = json!({
                            "repo_name": th.repo_name,
                            "text": effective_text,
                            "force_new": false,
                            "model": model,
                            "route_id": route.canonical(),
                            "message_id": msg.message_id,
                        });
                        let tv = route.to_thread_json();
                        if !tv.is_null() {
                            payload["thread_id"] = tv;
                        }
                        if !attachments.is_empty() {
                            payload["files"] = json!(attachments);
                        }
                        let eid = self.db.enqueue_event(
                            source_str,
                            "repo_dispatch",
                            &payload,
                            Some(&msg.external_id),
                            Some(&th.repo_name),
                            None,
                            6,
                        )?;
                        return Ok(usize::from(eid.is_some()));
                    }
                    space_repo_name = Some(th.repo_name.clone());
                    if !th.conversation_id.is_empty() {
                        current_conv_id = Some(th.conversation_id.clone());
                    }
                }
                if !bypass_patch && !th.active_task_slug.is_empty() {
                    let task_file = self
                        .cfg
                        .paths()
                        .tasks_dir()
                        .join(format!("{}.md", th.active_task_slug));
                    let should_patch = if task_file.is_file() {
                        match parse_task_file(&task_file) {
                            Ok(doc) => !(th.kind == "topic" && doc.status() == "done"),
                            Err(_) => false,
                        }
                    } else {
                        false
                    };
                    if should_patch {
                        let effective_text = if clean_text.is_empty() {
                            format!("(attached file: {})", attachments.join(", "))
                        } else {
                            clean_text.to_string()
                        };
                        let mut payload = json!({
                            "task_slug": th.active_task_slug,
                            "followup": true,
                            "text": effective_text,
                            "route_id": route.canonical(),
                            "message_id": msg.message_id,
                        });
                        let tv = route.to_thread_json();
                        if !tv.is_null() {
                            payload["thread_id"] = tv;
                        }
                        if !attachments.is_empty() {
                            payload["attachments"] = json!(attachments);
                        }
                        if let Some(hint) = detect_complexity_hint(&effective_text) {
                            payload["model"] = Value::String(self.cfg.model_for_complexity(hint));
                        }
                        let eid = self.db.enqueue_event(
                            source_str,
                            "task_dispatch",
                            &payload,
                            Some(&msg.external_id),
                            Some(&th.active_task_slug),
                            None,
                            6,
                        )?;
                        return Ok(usize::from(eid.is_some()));
                    } else {
                        let _ = self.db.clear_chat_route_active_task(route)?;
                    }
                }
                if th.kind == "topic" && !th.topic_slug.is_empty() {
                    bound_topic_slug = Some(slugify(&th.topic_slug));
                }
            }
        }

        let effective_text = if clean_text.is_empty() {
            format!("(attached file: {})", attachments.join(", "))
        } else {
            clean_text.to_string()
        };
        let mut payload = json!({
            "text": effective_text,
            "surface": source_str,
            "route_id": route.canonical(),
            "message_id": msg.message_id,
            "date": msg.timestamp,
        });
        if !attachments.is_empty() {
            payload["attachments"] = json!(attachments);
        }
        let tv = route.to_thread_json();
        if !tv.is_null() {
            payload["thread_id"] = tv;
        }
        if let Some(ttitle) = thread_title {
            payload["thread_title"] = Value::String(ttitle);
        }
        if let Some(tslug) = bound_topic_slug {
            payload["topic_slug"] = Value::String(tslug);
        }
        if let Some(srepo) = space_repo_name {
            payload["space_repo"] = Value::String(srepo);
        }
        if let Some(ccid) = current_conv_id {
            payload["current_conv_id"] = Value::String(ccid);
        }
        if let Some(hint) = detect_complexity_hint(text) {
            payload["requested_complexity"] = Value::String(hint.to_string());
        }
        if !msg.forwarded_from.is_empty() {
            payload["forwarded_from"] = Value::String(msg.forwarded_from);
        }

        let eid = self.db.enqueue_event(
            source_str,
            "user_message",
            &payload,
            Some(&msg.external_id),
            None,
            None,
            0,
        )?;
        Ok(usize::from(eid.is_some()))
    }

    fn enqueue_approval(
        &mut self,
        external_id: &str,
        slug: &str,
        approved: bool,
        note: &str,
        route: Option<&RouteId>,
        surface_name: &str,
    ) -> Result<usize> {
        let task_path = resolve_task_path(&self.cfg.paths(), slug);
        let mut resolved_slug = slug.to_string();
        let mut conv_id: Option<String> = None;

        if task_path.exists() {
            let doc = parse_task_file(&task_path)?;
            resolved_slug = doc.slug.clone();
            let cid = doc.meta_str("conversation_id");
            if !cid.is_empty() {
                conv_id = Some(cid);
            }
            let decision = if approved { "APPROVED" } else { "REJECTED" };
            let waiting = if approved {
                String::new()
            } else {
                format!("rejected: {}", if note.is_empty() { "user rejected" } else { note })
            };
            let append = if note.is_empty() {
                format!("User {decision} via {surface_name}.")
            } else {
                format!("User {decision} via {surface_name}. Note: {note}")
            };
            let _ = update_task(
                &self.cfg.paths(),
                &resolved_slug,
                &UpdateTaskOpts {
                    status: Some(if approved { "in_progress" } else { "blocked" }),
                    waiting_on: Some(&waiting),
                    append_note: Some(&append),
                    ..Default::default()
                },
            );
        }

        let mut payload = json!({
            "task_slug": resolved_slug,
            "approved": approved,
            "note": note,
        });
        if let Some(r) = route {
            payload["route_id"] = Value::String(r.canonical());
            let tv = r.to_thread_json();
            if !tv.is_null() {
                payload["thread_id"] = tv;
            }
        }
        let eid = self.db.enqueue_event(
            "approval",
            "approval_reply",
            &payload,
            Some(external_id),
            Some(&resolved_slug),
            conv_id.as_deref(),
            10,
        )?;
        Ok(usize::from(eid.is_some()))
    }

    pub fn format_tasks_summary(&self) -> Result<String> {
        let tasks = list_tasks(&self.cfg.paths(), false)?;
        if tasks.is_empty() {
            return Ok("No active tasks.".into());
        }
        let mut lines = vec!["**Active tasks**".to_string()];
        for t in tasks.iter().take(20) {
            let w = t.meta_str("waiting_on");
            let extra = if w.is_empty() {
                String::new()
            } else {
                format!(" _(waiting: {w})_")
            };
            lines.push(format!(
                "- `{}` [{}/{}] {}{}",
                t.slug,
                t.status(),
                t.complexity(),
                t.title(),
                extra
            ));
        }
        Ok(lines.join("\n"))
    }

    pub fn format_status_summary(&self) -> Result<String> {
        let pending_in = self.db.list_events(Some("pending"), 100)?.len();
        let pending_out = self.db.list_pending_outbox(100)?.len();
        let failed_out = self.db.list_failed_outbox(100)?.len();
        let active = self.db.active_runs(None)?.len();
        let timers = self.db.list_timers(true)?.len();
        let open_ledger = self
            .db
            .list_ledger_items(Some(&["open", "in_progress", "waiting"]), false, 200)?
            .len();
        let health = audit_memory_health(&self.cfg.paths(), &self.cfg)?;
        let mut outbox_line = format!("- Pending inbox: {pending_in} | Pending outbox: {pending_out}");
        if failed_out > 0 {
            outbox_line.push_str(&format!(" (**{failed_out} failed**)"));
        }
        Ok([
            "**baldric status**".to_string(),
            format!(
                "- Action ledger: {open_ledger} active | Last ingest: `{}`",
                self.db.get_kv_or("last_ingest_at", "never")?
            ),
            outbox_line,
            format!("- Active runs: {active} | Active timers: {timers}"),
            format!(
                "- PREFERENCES.md: {}/{} lines",
                health.preferences_lines, self.cfg.max_preferences_lines
            ),
            format!(
                "- Indexed topics: {} | Over-cap: {}",
                health.indexed_topics,
                health.over_cap_topics.len()
            ),
            format!(
                "- Last brief: `{}` | Last dreamed: `{}`",
                self.db.get_kv_or("last_brief_at", "never")?,
                self.db.get_kv_or("last_dreamed_at", "never")?
            ),
        ]
        .join("\n"))
    }

    // --- Step 2: Queue Directory Ingestion ---

    pub fn ingest_queue_dir(&self) -> Result<usize> {
        let queue_dir = self.cfg.paths().queue_dir();
        let processed_dir = self.cfg.paths().queue_processed_dir();
        if !queue_dir.exists() {
            return Ok(0);
        }
        fs::create_dir_all(&processed_dir)?;

        let mut files: Vec<_> = fs::read_dir(&queue_dir)?
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && !p
                        .file_name()
                        .map(|n| n.to_string_lossy().starts_with('.'))
                        .unwrap_or(true)
                    && matches!(
                        p.extension().and_then(|e| e.to_str()),
                        Some("json" | "md" | "txt")
                    )
            })
            .collect();
        files.sort();

        let mut count = 0;
        for p in files {
            let fname = p
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();
            let raw = match fs::read_to_string(&p) {
                Ok(s) => s,
                Err(_) => continue,
            };
            let ext = p.extension().and_then(|e| e.to_str()).unwrap_or("");
            let (kind, payload, task_slug, priority) = if ext == "json" {
                match serde_json::from_str::<Value>(&raw) {
                    Ok(v) if v.is_object() => {
                        let k = v
                            .get("kind")
                            .and_then(|x| x.as_str())
                            .unwrap_or("queue_trigger")
                            .to_string();
                        let pl = v.get("payload").cloned().unwrap_or_else(|| v.clone());
                        let ts = v
                            .get("task_slug")
                            .and_then(|x| x.as_str())
                            .map(str::to_string);
                        let pr = v.get("priority").and_then(|x| x.as_i64()).unwrap_or(0);
                        (k, pl, ts, pr)
                    }
                    _ => (
                        "queue_trigger".into(),
                        json!({"text": raw.trim(), "file": fname}),
                        None,
                        0,
                    ),
                }
            } else {
                (
                    "queue_trigger".into(),
                    json!({"text": raw.trim(), "file": fname}),
                    None,
                    0,
                )
            };

            let eid = self.db.enqueue_event(
                "queue",
                &kind,
                &payload,
                Some(&format!("queue:{fname}")),
                task_slug.as_deref(),
                None,
                priority,
            )?;
            let dest = processed_dir.join(format!("{}-{fname}", utc_now_iso().replace(':', "")));
            let _ = fs::rename(&p, &dest);
            if eid.is_some() {
                count += 1;
            }
        }
        Ok(count)
    }

    // --- Step 3: Timers ---

    pub fn tick_timers(&self) -> Result<usize> {
        let fired = self.db.fire_due_timers(None)?;
        Ok(fired.len())
    }

    pub fn tick_apple_reminders(&mut self) -> Result<()> {
        if !self.cfg.apple_reminders_enabled {
            return Ok(());
        }
        let interval = Duration::from_secs(self.cfg.apple_reminders_poll_interval_sec.max(10) as u64);
        let full_due = self
            .last_reminders_poll
            .map(|t| t.elapsed() >= interval)
            .unwrap_or(true);
        if full_due {
            self.last_reminders_poll = Some(Instant::now());
            match sync_apple_reminders(&self.cfg, &self.db, None) {
                Ok(res) => {
                    if self.verbose
                        && (res.created > 0
                            || res.updated > 0
                            || res.completed_inbound > 0
                            || res.completed_outbound > 0)
                    {
                        eprintln!(
                            "[baldricd] apple_reminders sync: +{} ~{} done_in={} done_out={}",
                            res.created,
                            res.updated,
                            res.completed_inbound,
                            res.completed_outbound
                        );
                    }
                    for err in res.errors {
                        eprintln!("[baldricd] apple_reminders error: {err}");
                    }
                }
                Err(e) => {
                    eprintln!("[baldricd] apple_reminders sync failed: {e}");
                }
            }
        } else if let Err(e) = flush_reminder_completions(&self.cfg, &self.db, None) {
            eprintln!("[baldricd] apple_reminders writeback failed: {e}");
        }
        Ok(())
    }

    // --- Step 4: Run Reconciliation & 0-Token Subworker Watchdog ---

    pub fn reconcile_runs(&self) -> Result<usize> {
        let mut finished = 0;
        let active_before = self.db.active_runs(None)?;
        let now_dt = utc_now();

        for run in &active_before {
            let Some(cid) = run.conversation_id.as_deref().filter(|s| !s.is_empty()) else {
                continue;
            };
            let Some((run_state, update_time)) = self.dispatcher.get_conversation_status(cid) else {
                continue;
            };

            if run_state == "RUN_STATE_IDLE" {
                let is_repo_worker = run.role == "repo_worker";
                let is_silent_worker = run.role == "worker"
                    && !self.db.has_worker_report_for_run(
                        &run.id,
                        run.task_slug.as_deref(),
                        &run.started_at,
                    )?;

                if is_repo_worker || is_silent_worker {
                    let prev_step = self.run_prev_step(&run.id, is_repo_worker)?;
                    let max_chars = if is_repo_worker { 2000 } else { 1500 };
                    let harvest =
                        inspect_assistant_reply(&self.cfg.brain_dir, cid, prev_step, max_chars);
                    if !harvest.is_final_reply
                        && self.should_defer_idle_harvest(&run.id, now_dt)?
                    {
                        continue;
                    }
                    self.clear_idle_seen_at(&run.id)?;
                    self.db
                        .finish_run(&run.id, "done", "reconciled idle via ConversationService")?;
                    let _ = record_run_usage(&self.cfg, &self.db, run);
                    if is_repo_worker {
                        self.harvest_repo_worker_report(
                            &run.id,
                            cid,
                            run.task_slug.as_deref(),
                            prev_step,
                            &harvest,
                        )?;
                    } else {
                        self.harvest_silent_worker_idle(run, cid, prev_step, &harvest)?;
                    }
                } else {
                    self.db
                        .finish_run(&run.id, "done", "reconciled idle via ConversationService")?;
                    let _ = record_run_usage(&self.cfg, &self.db, run);
                }
                finished += 1;
            } else if run_state == "RUN_STATE_RUNNING" {
                self.clear_idle_seen_at(&run.id)?;
                if matches!(run.role.as_str(), "worker" | "repo_worker")
                    && self.cfg.worker_stall_sec > 0
                {
                    self.check_worker_stall(run, cid, &update_time, now_dt)?;
                }
            }
        }

        let expired_ids = self.db.expire_stale_runs(self.cfg.run_timeout_sec)?;
        for exp_id in &expired_ids {
            if let Some(run) = active_before.iter().find(|r| &r.id == exp_id) {
                let _ = record_run_usage(&self.cfg, &self.db, run);
                if matches!(run.role.as_str(), "worker" | "repo_worker") {
                    self.emit_worker_timeout_alert(run)?;
                }
            }
        }
        finished += expired_ids.len();
        if finished > 0 {
            let _ = render_usage_html(&self.cfg, &self.db, None);
        }
        Ok(finished)
    }

    fn resolve_run_route(&self, run: &crate::db::Run) -> Option<RouteId> {
        let kv_key = if run.role == "repo_worker" {
            format!("repo_run:{}", run.id)
        } else {
            format!("worker_run:{}", run.id)
        };
        if let Ok(Some(raw)) = self.db.get_kv(&kv_key) {
            if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                if let Some(r) = extract_route_from_value(&v) {
                    return Some(r);
                }
            }
        }
        if let Some(slug) = run.task_slug.as_deref() {
            let p = resolve_task_path(&self.cfg.paths(), slug);
            if p.exists() {
                if let Ok(doc) = parse_task_file(&p) {
                    if let Some(r) = doc.route_id() {
                        return Some(r);
                    }
                }
            }
        }
        None
    }

    fn check_worker_stall(
        &self,
        run: &crate::db::Run,
        conversation_id: &str,
        update_time: &str,
        now_dt: chrono::DateTime<chrono::Utc>,
    ) -> Result<()> {
        let liveness = inspect_transcript_liveness(&self.cfg.brain_dir, conversation_id);
        let api_age = parse_iso(update_time)
            .or_else(|_| parse_iso(&run.started_at))
            .map(|dt| (now_dt - dt).num_seconds().max(0))
            .unwrap_or(0);
        let stalled_sec = match liveness.mtime_age_sec {
            Some(m_age) => api_age.min(m_age),
            None => api_age,
        };
        if stalled_sec < self.cfg.worker_stall_sec {
            return Ok(());
        }

        let alert_key = format!("stall_alerted:{}", run.id);
        let marker = format!("step:{}", liveness.last_step);
        if self.db.get_kv(&alert_key)?.as_deref() == Some(marker.as_str()) {
            return Ok(());
        }
        self.db.set_kv(&alert_key, &marker)?;

        let slug = run.task_slug.as_deref().unwrap_or(&run.id);
        let route = self.resolve_run_route(run);
        let mins = stalled_sec / 60;
        let secs = stalled_sec % 60;
        let age_str = if mins > 0 {
            format!("{mins}m{secs:02}s")
        } else {
            format!("{secs}s")
        };
        let detail = if !liveness.pending_tool.is_empty() {
            format!(
                "{} `{slug}` has been stalled for {age_str} waiting on `{}` — likely waiting for a human permission/approval prompt in Antigravity.",
                run.role, liveness.pending_tool
            )
        } else {
            format!(
                "{} `{slug}` has shown no progress for {age_str} while still RUN_STATE_RUNNING (last step {}). It may be waiting on user input or hung.",
                run.role, liveness.last_step
            )
        };

        let mut payload = json!({
            "task_slug": slug,
            "worker_role": run.role,
            "worker_status": "stalled",
            "conversation_id": conversation_id,
            "stalled_sec": stalled_sec,
            "pending_tool": liveness.pending_tool,
            "text": detail,
        });
        if let Some(r) = &route {
            payload["route_id"] = Value::String(r.canonical());
            let tv = r.to_thread_json();
            if !tv.is_null() {
                payload["thread_id"] = tv;
            }
        }
        self.db.enqueue_event(
            "watchdog",
            "worker_report",
            &payload,
            Some(&format!("watchdog_stall:{}:{}", run.id, liveness.last_step)),
            Some(slug),
            Some(conversation_id),
            9,
        )?;
        Ok(())
    }

    fn run_prev_step(&self, run_id: &str, is_repo_worker: bool) -> Result<i64> {
        let meta_key = if is_repo_worker {
            format!("repo_run:{run_id}")
        } else {
            format!("worker_run:{run_id}")
        };
        let meta: Value = self
            .db
            .get_kv(&meta_key)?
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_else(|| json!({}));
        Ok(meta.get("prev_step").and_then(|v| v.as_i64()).unwrap_or(-1))
    }

    /// Defer finalizing a `RUN_STATE_IDLE` run for up to `idle_harvest_grace_sec` when
    /// `transcript.jsonl` has not yet flushed a definitive final assistant reply (protects against
    /// both post-dispatch premature-idle and post-completion transcript flush races).
    fn should_defer_idle_harvest(
        &self,
        run_id: &str,
        now_dt: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool> {
        if self.cfg.idle_harvest_grace_sec <= 0 {
            return Ok(false);
        }
        let key = format!("idle_seen_at:{run_id}");
        let existing = self.db.get_kv(&key)?.unwrap_or_default();
        if existing.trim().is_empty() {
            self.db.set_kv(&key, &utc_now_iso())?;
            return Ok(true);
        }
        let elapsed = parse_iso(&existing)
            .map(|first| (now_dt - first).num_seconds().max(0))
            .unwrap_or(self.cfg.idle_harvest_grace_sec);
        Ok(elapsed < self.cfg.idle_harvest_grace_sec)
    }

    fn clear_idle_seen_at(&self, run_id: &str) -> Result<()> {
        let key = format!("idle_seen_at:{run_id}");
        if self
            .db
            .get_kv(&key)?
            .map(|v| !v.is_empty())
            .unwrap_or(false)
        {
            self.db.set_kv(&key, "")?;
        }
        Ok(())
    }

    fn harvest_silent_worker_idle(
        &self,
        run: &crate::db::Run,
        conversation_id: &str,
        prev_step: i64,
        harvest: &HarvestedReply,
    ) -> Result<()> {
        let route = self.resolve_run_route(run);
        let slug = run.task_slug.as_deref().unwrap_or(&run.id);
        let short_cid = &conversation_id[..8.min(conversation_id.len())];

        let body = if !harvest.reply_text.trim().is_empty() {
            format!(
                "Worker `{slug}` went idle without calling `baldric report`. Last assistant output:\n{}",
                harvest.reply_text
            )
        } else if !harvest.pending_tool.is_empty() {
            format!(
                "Worker `{slug}` paused waiting on `{}` (conv `{short_cid}`, step {}) — likely needs permission/approval in Antigravity.",
                harvest.pending_tool, harvest.max_step
            )
        } else if !harvest.last_error.is_empty() {
            format!(
                "Worker `{slug}` went idle after a tool/step error (conv `{short_cid}`): {}",
                harvest.last_error
            )
        } else {
            format!(
                "Worker `{slug}` went idle without calling `baldric report` (conv `{short_cid}`, steps {prev_step}->{}). Check if it needs input or failed silently.",
                harvest.max_step
            )
        };
        let mut payload = json!({
            "task_slug": slug,
            "worker_status": "idle_no_report",
            "conversation_id": conversation_id,
            "text": body,
        });
        if let Some(r) = &route {
            payload["route_id"] = Value::String(r.canonical());
            let tv = r.to_thread_json();
            if !tv.is_null() {
                payload["thread_id"] = tv;
            }
        }
        self.db.enqueue_event(
            "watchdog",
            "worker_report",
            &payload,
            Some(&format!("watchdog_idle:{}", run.id)),
            Some(slug),
            Some(conversation_id),
            8,
        )?;
        Ok(())
    }

    fn emit_worker_timeout_alert(&self, run: &crate::db::Run) -> Result<()> {
        let slug = run.task_slug.as_deref().unwrap_or(&run.id);
        let route = self.resolve_run_route(run);
        let cid = run.conversation_id.as_deref().unwrap_or("");
        let mut payload = json!({
            "task_slug": slug,
            "worker_role": run.role,
            "worker_status": "timed_out",
            "conversation_id": cid,
            "text": format!(
                "{} `{slug}` exceeded the {}s run timeout and was marked timed_out.",
                run.role, self.cfg.run_timeout_sec
            ),
        });
        if let Some(r) = &route {
            payload["route_id"] = Value::String(r.canonical());
            let tv = r.to_thread_json();
            if !tv.is_null() {
                payload["thread_id"] = tv;
            }
        }
        self.db.enqueue_event(
            "watchdog",
            "worker_report",
            &payload,
            Some(&format!("watchdog_timeout:{}", run.id)),
            Some(slug),
            if cid.is_empty() { None } else { Some(cid) },
            9,
        )?;
        Ok(())
    }

    fn harvest_repo_worker_report(
        &self,
        run_id: &str,
        conversation_id: &str,
        fallback_repo: Option<&str>,
        prev_step: i64,
        harvest: &HarvestedReply,
    ) -> Result<()> {
        let meta_key = format!("repo_run:{run_id}");
        let meta: Value = self
            .db
            .get_kv(&meta_key)?
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_else(|| json!({}));

        let repo_name = meta
            .get("repo_name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .or(fallback_repo)
            .unwrap_or("repo");
        let route = extract_route_from_value(&meta);
        let ask = meta.get("ask").and_then(|v| v.as_str()).unwrap_or("");
        let short_cid = &conversation_id[..8.min(conversation_id.len())];

        let report_body = if !harvest.reply_text.trim().is_empty() {
            harvest.reply_text.clone()
        } else if !harvest.pending_tool.is_empty() {
            format!(
                "Conversation in `{repo_name}` (`{short_cid}`) paused waiting on `{}` (step {}) — likely needs permission/approval in Antigravity.",
                harvest.pending_tool, harvest.max_step
            )
        } else if !harvest.last_error.is_empty() {
            format!(
                "Conversation in `{repo_name}` (`{short_cid}`) went idle after a tool/step error: {}",
                harvest.last_error
            )
        } else {
            format!(
                "Conversation in `{repo_name}` (`{short_cid}`) reached idle, but no new assistant reply text was found in transcript.jsonl (steps {prev_step}->{}, model_steps={}).",
                harvest.max_step, harvest.model_steps
            )
        };

        let mut payload = json!({
            "repo_name": repo_name,
            "task_slug": repo_name,
            "worker_status": "done",
            "conversation_id": conversation_id,
            "ask": ask,
            "text": report_body,
        });
        if let Some(r) = &route {
            payload["route_id"] = Value::String(r.canonical());
            let tv = r.to_thread_json();
            if !tv.is_null() {
                payload["thread_id"] = tv;
            }
        }

        self.db.enqueue_event(
            "repo_worker",
            "worker_report",
            &payload,
            Some(&format!("repo_report:{run_id}")),
            Some(repo_name),
            Some(conversation_id),
            8,
        )?;
        Ok(())
    }

    // --- Step 5: Smart Single-Worker Dispatch ---

    pub fn dispatch_next(&mut self) -> Result<Option<String>> {
        let active = self.db.active_runs(None)?;
        let active_roles: HashSet<String> = active.iter().map(|r| r.role.clone()).collect();
        let active_slugs: HashSet<String> = active
            .iter()
            .filter_map(|r| r.task_slug.clone())
            .collect();

        if active_roles.contains("dreamer") || is_locked(&self.cfg.paths().locks_dir(), "dreamer") {
            return Ok(None);
        }

        let pending = self.db.list_events(Some("pending"), 20)?;

        // Priority A: Task-targeted worker dispatch / approval reply
        for ev in &pending {
            if !matches!(ev.kind.as_str(), "approval_reply" | "task_dispatch") {
                continue;
            }
            let slug = ev
                .task_slug
                .as_deref()
                .or_else(|| ev.payload.get("task_slug").and_then(|v| v.as_str()));
            let Some(s) = slug.filter(|x| !x.is_empty()) else {
                continue;
            };
            if active_slugs.contains(s) {
                continue;
            }
            return self.dispatch_worker_event(ev, s);
        }

        // Priority A2: Cross-repo workspace delegation (serialized per repo_name)
        for ev in &pending {
            if ev.kind != "repo_dispatch" {
                continue;
            }
            let repo = ev
                .task_slug
                .as_deref()
                .or_else(|| ev.payload.get("repo_name").and_then(|v| v.as_str()));
            let Some(r) = repo.filter(|x| !x.is_empty()) else {
                continue;
            };
            if active_slugs.contains(r) {
                continue;
            }
            return self.dispatch_repo_event(ev, r);
        }

        // Priority B: Batched Intake (includes user_message, timer_followup, queue_trigger, worker_report)
        let special = [
            "dream_trigger",
            "ingest_trigger",
            "brief_trigger",
            "review_trigger",
            "scout_trigger",
            "approval_reply",
            "task_dispatch",
            "repo_dispatch",
        ];
        if !active_roles.contains("intake") {
            let newest = self.db.pending_event_age_sec(true, &special)?;
            let oldest = self.db.pending_event_age_sec(false, &special)?;
            if let Some(n_age) = newest {
                let d = self.cfg.debounce_sec;
                if n_age >= d || oldest.map(|o| o >= (d * 3.0).max(1.0)).unwrap_or(false) {
                    return self.dispatch_intake_batch(&special);
                }
            }
        }

        // Priority C: Periodic Ingestion
        if !active_roles.contains("ingest") && pending.iter().any(|e| e.kind == "ingest_trigger") {
            return self.dispatch_ingest();
        }

        // Priority D: Daily Brief
        if !active_roles.contains("brief")
            && !active_roles.contains("ingest")
            && pending.iter().any(|e| e.kind == "brief_trigger")
        {
            return self.dispatch_brief();
        }

        // Priority D2: Weekly Review
        if !active_roles.contains("review")
            && !active_roles.contains("ingest")
            && pending.iter().any(|e| e.kind == "review_trigger")
        {
            return self.dispatch_weekly_review();
        }

        // Priority D3: Daily Proactive Scout / Sparks (Neon Medium)
        if !active_roles.contains("scout")
            && !active_roles.contains("ingest")
            && pending.iter().any(|e| e.kind == "scout_trigger")
        {
            return self.dispatch_scout();
        }

        // Priority E: Serialized Dreamer (only when ZERO runs active)
        if active.is_empty() && pending.iter().any(|e| e.kind == "dream_trigger") {
            return self.dispatch_dreamer();
        }

        Ok(None)
    }

    fn dispatch_worker_event(&mut self, ev: &Event, initial_slug: &str) -> Result<Option<String>> {
        let task_path = resolve_task_path(&self.cfg.paths(), initial_slug);
        let mut task_slug = initial_slug.to_string();
        let mut complexity = "standard".to_string();
        let mut conv_id = ev.conversation_id.clone().unwrap_or_default();
        let mut route = extract_route_from_value(&ev.payload);
        let mut model_override = ev
            .payload
            .get("model")
            .and_then(|v| v.as_str())
            .map(str::to_string);

        if task_path.exists() {
            let doc = parse_task_file(&task_path)?;
            task_slug = doc.slug.clone();
            complexity = doc.complexity();
            if conv_id.is_empty() {
                conv_id = doc.meta_str("conversation_id");
            }
            if route.is_none() {
                route = doc.route_id();
            }
            if model_override.is_none() {
                let mt = doc.meta_str("model_tier");
                if !mt.is_empty() {
                    model_override = Some(mt);
                }
            }
        }

        let model = model_override.unwrap_or_else(|| self.cfg.model_for_complexity(&complexity));
        let run_id = self.db.start_run(
            "worker",
            &model,
            Some(&task_slug),
            if conv_id.is_empty() { None } else { Some(&conv_id) },
            None,
        )?;
        let claimed = self
            .db
            .claim_pending_events(&run_id, Some(&[ev.kind.as_str()]), &[], 1)?;
        if claimed.is_empty() {
            self.db.finish_run(&run_id, "done", "no event claimed")?;
            return Ok(None);
        }

        let is_followup = claimed[0]
            .payload
            .get("followup")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let force_new = claimed[0]
            .payload
            .get("force_new_conversation")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let mut prev_step: i64 = -1;
        let mut res = if !conv_id.is_empty() && !force_new {
            let (cur_step, _) =
                extract_latest_assistant_reply(&self.cfg.brain_dir, &conv_id, -1, 100);
            prev_step = cur_step;
            let resume_prompt = if is_followup {
                build_worker_followup_prompt(
                    &self.cfg,
                    &run_id,
                    &task_slug,
                    &claimed[0],
                    route.as_ref(),
                )
            } else {
                build_worker_prompt(&self.cfg, &self.db, &run_id, &task_slug, Some(&claimed[0]))
            };
            Some(self.dispatcher.send_message_as_user(
                &conv_id,
                &resume_prompt,
                Some(&model),
                &format!("Resume task {task_slug}"),
            ))
        } else {
            None
        };
        if res.as_ref().map(|r| !r.ok).unwrap_or(true) {
            prev_step = -1;
            let full_prompt =
                build_worker_prompt(&self.cfg, &self.db, &run_id, &task_slug, Some(&claimed[0]));
            res = Some(self.dispatcher.new_conversation(
                &full_prompt,
                &model,
                &format!("baldric worker: {task_slug}"),
                &["baldric".into(), "worker".into(), task_slug.clone()],
            ));
        }

        let res = res.unwrap();
        if !res.ok {
            self.db.requeue_run_events(&run_id)?;
            let short_err: String = res.error.chars().take(240).collect();
            self.db.finish_run(&run_id, "failed", &short_err)?;
            return Ok(None);
        }

        if !res.conversation_id.is_empty() {
            self.db.attach_run_conversation(&run_id, &res.conversation_id)?;
            if task_path.exists() {
                let _ = update_task(
                    &self.cfg.paths(),
                    &task_slug,
                    &UpdateTaskOpts {
                        status: Some("in_progress"),
                        conversation_id: Some(&res.conversation_id),
                        model_tier: Some(&model),
                        ..Default::default()
                    },
                );
            }
        }
        if let Some(r) = &route {
            if !r.is_telegram_general() {
                let is_repo = self
                    .db
                    .get_chat_route(&r.canonical())?
                    .map(|th| th.kind == "repo")
                    .unwrap_or(false);
                if !is_repo {
                    let _ = self.db.set_chat_route_active_task(r, &task_slug);
                }
            }
        }
        self.auto_react_eyes_for_event(route.as_ref(), ev);
        let wmeta = json!({
            "task_slug": task_slug,
            "route_id": route.as_ref().map(|r| r.canonical()),
            "thread_id": route.as_ref().map(|r| r.to_thread_json()).unwrap_or(Value::Null),
            "conversation_id": res.conversation_id,
            "prev_step": prev_step,
        });
        let _ = self
            .db
            .set_kv(&format!("worker_run:{run_id}"), &wmeta.to_string());
        self.log_info(&format!(
            "Dispatched worker run={run_id} task={task_slug} model={model} route={route:?}"
        ));
        Ok(Some(run_id))
    }

    fn resolve_target_repo_path(&self, repo_name: &str) -> Option<PathBuf> {
        if let Ok(Some(ps)) = self.db.get_project_state(repo_name) {
            if !ps.path.trim().is_empty() {
                let p = expand_tilde(&ps.path);
                if p.is_dir() {
                    return Some(p);
                }
            }
        }
        for root in &self.cfg.project_roots {
            let cand = expand_tilde(root).join(repo_name);
            if cand.is_dir() {
                return Some(cand);
            }
        }
        None
    }

    fn dispatch_repo_event(&mut self, ev: &Event, initial_repo: &str) -> Result<Option<String>> {
        let ask = ev
            .payload
            .get("text")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let force_new = ev
            .payload
            .get("force_new")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let route = extract_route_from_value(&ev.payload);
        let model = ev
            .payload
            .get("model")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| self.cfg.model_for_complexity("medium"));

        let mut repo_name = initial_repo.to_string();
        let mut project_id = String::new();
        let mut conv_id = ev
            .payload
            .get("conversation_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| ev.conversation_id.clone())
            .unwrap_or_default();
        let mut bound_repo_route = false;
        let mut route_title = String::new();

        if let Some(r) = &route {
            if let Some(th) = self.db.get_chat_route(&r.canonical())? {
                if th.kind == "repo" && th.repo_name.eq_ignore_ascii_case(initial_repo) {
                    bound_repo_route = true;
                    route_title = th.title.clone();
                    repo_name = th.repo_name;
                    if !th.project_id.is_empty() {
                        project_id = th.project_id;
                    }
                    if conv_id.is_empty() && !th.conversation_id.is_empty() {
                        conv_id = th.conversation_id;
                    }
                }
            }
        }
        if let Some((cname, pid, cid)) = self.db.resolve_repo_target(&repo_name)? {
            repo_name = cname;
            if project_id.is_empty() {
                project_id = pid;
            }
            // Only fall back to project_state.last_conv_id for ad-hoc dispatches on unbound routes
            // (or as a last resort if no project_id exists to create a new conversation in).
            // On bound repo routes (including new Discord child threads and post-/reset routes),
            // an empty conversation_id intentionally starts a fresh conversation in project_id.
            if conv_id.is_empty() && (!bound_repo_route || project_id.is_empty()) {
                conv_id = cid;
            }
        }

        let run_id = self.db.start_run(
            "repo_worker",
            &model,
            Some(&repo_name),
            if conv_id.is_empty() { None } else { Some(&conv_id) },
            None,
        )?;
        let claimed = self
            .db
            .claim_pending_events(&run_id, Some(&["repo_dispatch"]), &[], 1)?;
        if claimed.is_empty() {
            self.db.finish_run(&run_id, "done", "no repo event claimed")?;
            return Ok(None);
        }

        if conv_id.is_empty() && project_id.is_empty() {
            self.db
                .finish_run(&run_id, "failed", "unknown repo target (no project_id or conv_id)")?;
            let msg = format!(
                "Could not dispatch to repo **`{repo_name}`** — no Antigravity workspace `project_id` or prior conversation found.\nOpen one conversation in `{repo_name}` and run `/ingest` so Baldric learns its workspace."
            );
            let reply_route = route.clone().unwrap_or_else(|| RouteId::telegram(None));
            self.enqueue_outbox_for_route(
                &reply_route,
                &msg,
                "message",
                None,
                Some(&format!("repo_err:{run_id}")),
            )?;
            return Ok(None);
        }

        let explicit_files: Vec<String> = ev
            .payload
            .get("files")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();

        let (final_ask, staged_files) =
            if let Some(repo_path) = self.resolve_target_repo_path(&repo_name) {
                stage_repo_handoff(
                    &repo_path,
                    &ask,
                    &explicit_files,
                    &expand_tilde(&self.cfg.brain_dir),
                    &self.cfg.home,
                )
            } else {
                (ask.clone(), Vec::new())
            };

        let prompt = build_repo_worker_prompt(&self.cfg, &final_ask, &staged_files, route.as_ref());

        let new_conv_title = if !route_title.is_empty() && !route_title.eq_ignore_ascii_case(&repo_name) {
            format!("baldric repo: {repo_name} — {route_title}")
        } else {
            format!("baldric repo: {repo_name}")
        };
        let mut prev_step: i64 = -1;
        let res = if !force_new && !conv_id.is_empty() {
            let (cur_step, _) =
                extract_latest_assistant_reply(&self.cfg.brain_dir, &conv_id, -1, 100);
            prev_step = cur_step;
            let first = self.dispatcher.send_message_as_user(
                &conv_id,
                &prompt,
                Some(&model),
                &format!("baldric -> {repo_name}"),
            );
            if first.ok {
                first
            } else if !project_id.is_empty() {
                prev_step = -1;
                self.dispatcher.new_conversation_in_project(
                    &prompt,
                    &model,
                    &new_conv_title,
                    &["baldric".into(), "repo".into(), repo_name.clone()],
                    Some(&project_id),
                )
            } else {
                first
            }
        } else if !project_id.is_empty() {
            self.dispatcher.new_conversation_in_project(
                &prompt,
                &model,
                &new_conv_title,
                &["baldric".into(), "repo".into(), repo_name.clone()],
                Some(&project_id),
            )
        } else {
            self.dispatcher.send_message_as_user(
                &conv_id,
                &prompt,
                Some(&model),
                &format!("baldric -> {repo_name}"),
            )
        };

        if !res.ok {
            let short_err: String = res.error.chars().take(240).collect();
            self.db.finish_run(&run_id, "failed", &short_err)?;
            let msg = format!("Failed to dispatch to **`{repo_name}`**: `{short_err}`");
            let reply_route = route.clone().unwrap_or_else(|| RouteId::telegram(None));
            self.enqueue_outbox_for_route(
                &reply_route,
                &msg,
                "message",
                None,
                Some(&format!("repo_err:{run_id}")),
            )?;
            return Ok(None);
        }

        self.auto_react_eyes_for_event(route.as_ref(), ev);
        let active_cid = if !res.conversation_id.is_empty() {
            res.conversation_id.clone()
        } else {
            conv_id.clone()
        };
        if !active_cid.is_empty() {
            self.db.attach_run_conversation(&run_id, &active_cid)?;
            if let Some(r) = &route {
                if !r.is_telegram_general() {
                    if let Some(th) = self.db.get_chat_route(&r.canonical())? {
                        if th.kind == "repo" && th.repo_name.eq_ignore_ascii_case(&repo_name) {
                            let _ = self.db.upsert_chat_route(
                                r,
                                &th.parent_id,
                                &th.title,
                                "repo",
                                &repo_name,
                                &th.topic_slug,
                                &project_id,
                                &active_cid,
                                &th.model_override,
                            );
                        } else if th.kind == "general" {
                            let title = if th.title.is_empty() { &repo_name } else { &th.title };
                            let _ = self.db.upsert_chat_route(
                                r,
                                &th.parent_id,
                                title,
                                "repo",
                                &repo_name,
                                "",
                                &project_id,
                                &active_cid,
                                &th.model_override,
                            );
                        }
                    } else {
                        // Brand-new unbound Discord/Telegram thread dispatched to a repo by the Overseer:
                        // automatically bind it to (repo_name, active_cid) so follow-ups patch straight through!
                        let _ = self.db.upsert_chat_route(
                            r,
                            "",
                            &repo_name,
                            "repo",
                            &repo_name,
                            "",
                            &project_id,
                            &active_cid,
                            "",
                        );
                    }
                }
            }
            if active_cid != conv_id {
                let _ = self.db.upsert_project_state(&ProjectStateUpdate {
                    name: &repo_name,
                    last_conv_id: Some(&active_cid),
                    last_conv_title: Some(&new_conv_title),
                    ..Default::default()
                });
                if !project_id.is_empty() {
                    let _ = self.db.upsert_conversation_watermark(
                        &active_cid,
                        &new_conv_title,
                        &project_id,
                        &utc_now_iso(),
                        -1,
                        "active",
                    );
                }
            }
        }

        let ask_preview: String = ask.chars().take(240).collect();
        let meta = json!({
            "repo_name": repo_name,
            "route_id": route.as_ref().map(|r| r.canonical()),
            "thread_id": route.as_ref().map(|r| r.to_thread_json()).unwrap_or(Value::Null),
            "conversation_id": active_cid,
            "prev_step": prev_step,
            "ask": ask_preview,
        });
        self.db
            .set_kv(&format!("repo_run:{run_id}"), &meta.to_string())?;
        self.log_info(&format!(
            "Dispatched repo_worker run={run_id} repo={repo_name} conv={active_cid} model={model}"
        ));
        Ok(Some(run_id))
    }

    fn dispatch_intake_batch(&mut self, exclude_kinds: &[&str]) -> Result<Option<String>> {
        let model = self
            .cfg
            .models
            .get("intake")
            .cloned()
            .unwrap_or_else(|| "flash".into());
        let run_id = self.db.start_run("intake", &model, None, None, None)?;
        let events = self
            .db
            .claim_pending_events(&run_id, None, exclude_kinds, 30)?;
        if events.is_empty() {
            self.db.finish_run(&run_id, "done", "empty batch")?;
            return Ok(None);
        }

        const OVERSEER_KEY: &str = "overseer_session";
        let dream_epoch = self.db.get_kv_or("last_dreamed_at", "never")?;

        // Collect unique topic slugs referenced by topic-bound threads in this batch
        let mut batch_topics: Vec<String> = Vec::new();
        for ev in &events {
            if let Some(ts) = ev
                .payload
                .get("topic_slug")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                if !batch_topics.iter().any(|t| t == ts) {
                    batch_topics.push(ts.to_string());
                }
            }
        }

        // Reuse the single centralized `baldric overseer` conversation across ALL Telegram threads,
        // repo completions, worker reports, and timers for maximum prompt-cache reuse and continuity.
        let existing_session: Option<Value> = self
            .db
            .get_kv(OVERSEER_KEY)?
            .and_then(|raw| serde_json::from_str(&raw).ok());
        let max_turns = self.cfg.intake_max_turns.max(1);
        let max_age_sec = self.cfg.intake_max_age_hours.max(1) * 3600;
        let now_dt = utc_now();
        let now_iso = format_iso(now_dt);

        let reusable: Option<(String, i64, String, Vec<String>)> = existing_session.and_then(|s| {
            let cid = s.get("conversation_id")?.as_str()?.trim().to_string();
            if cid.is_empty() {
                return None;
            }
            let turns = s.get("turns").and_then(|v| v.as_i64()).unwrap_or(0);
            if turns >= max_turns {
                return None;
            }
            let created_at = s.get("created_at").and_then(|v| v.as_str()).unwrap_or("");
            let age_ok = parse_iso(created_at)
                .map(|dt| (now_dt - dt).num_seconds() < max_age_sec)
                .unwrap_or(false);
            if !age_ok {
                return None;
            }
            let sess_dream = s.get("dream_epoch").and_then(|v| v.as_str()).unwrap_or("");
            if sess_dream != dream_epoch {
                return None;
            }
            let loaded: Vec<String> = s
                .get("loaded_topics")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            Some((cid, turns, created_at.to_string(), loaded))
        });

        let batch_thread_id: Option<i64> = {
            let tids: Vec<i64> = events
                .iter()
                .filter_map(|e| e.payload.get("thread_id").and_then(|v| v.as_i64()))
                .collect();
            if !tids.is_empty() && tids.iter().all(|t| *t == tids[0]) {
                Some(tids[0])
            } else {
                None
            }
        };

        let plural = if events.len() == 1 { "" } else { "s" };
        if let Some((cid, prev_turns, created_at, mut loaded_topics)) = reusable {
            let start_step = extract_token_usage(&self.cfg.brain_dir, &cid, -1, None).end_step;
            let newly_bound: Vec<String> = batch_topics
                .iter()
                .filter(|t| !loaded_topics.iter().any(|x| x == *t))
                .cloned()
                .collect();
            let followup = build_intake_followup_prompt(
                &self.cfg,
                &self.db,
                &run_id,
                &events,
                &newly_bound,
            );
            let res = self.dispatcher.send_message_as_user(
                &cid,
                &followup,
                Some(&model),
                &format!("baldric overseer ({} event{plural})", events.len()),
            );
            if res.ok {
                self.db.attach_run_conversation(&run_id, &cid)?;
                let _ = self.db.set_kv(
                    &format!("run_usage_meta:{run_id}"),
                    &json!({"start_step": start_step, "thread_id": batch_thread_id}).to_string(),
                );
                for t in newly_bound {
                    loaded_topics.push(t);
                }
                let updated = json!({
                    "conversation_id": cid,
                    "turns": prev_turns + 1,
                    "created_at": created_at,
                    "last_used_at": now_iso,
                    "dream_epoch": dream_epoch,
                    "loaded_topics": loaded_topics,
                });
                self.db.set_kv(OVERSEER_KEY, &updated.to_string())?;
                self.log_info(&format!(
                    "Continued overseer run={run_id} conv={cid} turn={} events={}",
                    prev_turns + 1,
                    events.len()
                ));
                return Ok(Some(run_id));
            }
            self.log_info(&format!(
                "Warm overseer conv={cid} rejected follow-up ({}); starting fresh overseer",
                res.error
            ));
        }

        // Fresh centralized Overseer bootstrap (Turn 1, rotated after max_turns/age/dreaming, or fallback)
        let prompt = build_intake_prompt(&self.cfg, &self.db, &run_id, &events);
        let tags = vec![
            "baldric".to_string(),
            "overseer".to_string(),
            "intake".to_string(),
        ];
        let res = self
            .dispatcher
            .new_conversation(&prompt, &model, "baldric overseer", &tags);
        if !res.ok {
            self.db.requeue_run_events(&run_id)?;
            let short_err: String = res.error.chars().take(240).collect();
            self.db.finish_run(&run_id, "failed", &short_err)?;
            return Ok(None);
        }
        if !res.conversation_id.is_empty() {
            self.db.attach_run_conversation(&run_id, &res.conversation_id)?;
            let _ = self.db.set_kv(
                &format!("run_usage_meta:{run_id}"),
                &json!({"start_step": -1, "thread_id": batch_thread_id}).to_string(),
            );
            let session = json!({
                "conversation_id": res.conversation_id,
                "turns": 1,
                "created_at": now_iso,
                "last_used_at": now_iso,
                "dream_epoch": dream_epoch,
                "loaded_topics": batch_topics,
            });
            self.db.set_kv(OVERSEER_KEY, &session.to_string())?;
        }
        self.log_info(&format!(
            "Started fresh overseer run={run_id} events={}",
            events.len()
        ));
        Ok(Some(run_id))
    }

    fn dispatch_dreamer(&mut self) -> Result<Option<String>> {
        let model = self
            .cfg
            .models
            .get("dreamer_merge")
            .cloned()
            .unwrap_or_else(|| "flash".into());
        let run_id = self.db.start_run("dreamer", "tier0", None, None, None)?;
        let events = self
            .db
            .claim_pending_events(&run_id, Some(&["dream_trigger"]), &[], 20)?;
        if events.is_empty() {
            self.db.finish_run(&run_id, "done", "no dream trigger")?;
            return Ok(None);
        }
        let manual = events
            .iter()
            .any(|e| e.payload.get("manual").and_then(|v| v.as_bool()).unwrap_or(false));

        // Tier-0 conversation hygiene: archive/delete stale automated conversations (>1d)
        // and archive old idle interactive threads (>14d) at 0 tokens every night.
        let cleanup_opts = ConvCleanupOpts::from_config(&self.cfg);
        let cleanup_note = match cleanup_stale_conversations(
            &self.cfg,
            &self.db,
            &mut self.dispatcher,
            &cleanup_opts,
        ) {
            Ok(c) => {
                let total = c.automated_archived + c.automated_deleted + c.interactive_archived;
                if total > 0 {
                    let msg = format!(
                        "conv hygiene: auto_archived={} auto_deleted={} interactive_archived={}",
                        c.automated_archived, c.automated_deleted, c.interactive_archived
                    );
                    self.log_info(&format!("Dreamer Tier-0 {msg}"));
                    Some(msg)
                } else {
                    None
                }
            }
            Err(e) => {
                self.log_info(&format!("Dreamer Tier-0 conv hygiene skipped: {e}"));
                None
            }
        };

        let deltas = scan_dream_deltas(&self.cfg.paths(), &self.db, &self.cfg)?;
        let has_work = !deltas.changed_tasks.is_empty()
            || !deltas.done_to_archive.is_empty()
            || !deltas.stalled_blocked.is_empty()
            || !deltas.ledger_history_deltas.is_empty()
            || !deltas.changed_projects.is_empty()
            || !deltas.topic_thread_messages.is_empty()
            || !deltas.spark_feedback_deltas.is_empty()
            || deltas.reported_changed
            || !deltas.health.over_cap_topics.is_empty()
            || !deltas.health.orphan_topics.is_empty()
            || !deltas.health.dangling_index_entries.is_empty()
            || deltas.health.preferences_over_cap;
        if !manual && !has_work {
            self.db.set_kv("last_dreamed_at", &utc_now_iso())?;
            let summary = match cleanup_note {
                Some(note) => format!("no dream deltas since last_dreamed_at (0 tokens; {note})"),
                None => "no dream deltas since last_dreamed_at (0 tokens)".to_string(),
            };
            self.db.finish_run(&run_id, "done", &summary)?;
            return Ok(Some(run_id));
        }

        let prompt = build_dreamer_prompt(&self.cfg, &self.db, &run_id);
        let res = self.dispatcher.new_conversation(
            &prompt,
            &model,
            "baldric dreamer consolidation",
            &["baldric".into(), "dreamer".into()],
        );
        if !res.ok {
            self.db.requeue_run_events(&run_id)?;
            let short_err: String = res.error.chars().take(240).collect();
            self.db.finish_run(&run_id, "failed", &short_err)?;
            return Ok(None);
        }
        if !res.conversation_id.is_empty() {
            self.db.attach_run_conversation(&run_id, &res.conversation_id)?;
        }
        Ok(Some(run_id))
    }

    fn dispatch_ingest(&mut self) -> Result<Option<String>> {
        let model = self
            .cfg
            .models
            .get("ingest")
            .cloned()
            .unwrap_or_else(|| "flash".into());
        let run_id = self.db.start_run("ingest", "tier0", None, None, None)?;
        let events = self
            .db
            .claim_pending_events(&run_id, Some(&["ingest_trigger"]), &[], 20)?;
        if events.is_empty() {
            self.db.finish_run(&run_id, "done", "no ingest trigger")?;
            return Ok(None);
        }

        let mut summary = run_deterministic_ingest(
            &self.cfg,
            &self.db,
            None,
            Some(&self.dispatcher),
            None,
            None,
            None,
        )?;
        let manual = events
            .iter()
            .any(|e| e.payload.get("manual").and_then(|v| v.as_bool()).unwrap_or(false));
        let now_ep = utc_now().timestamp();
        let gmail_due = if self.cfg.gmail_enabled {
            let last_ep: i64 = self
                .db
                .get_kv_or("last_gmail_ingest_epoch", "0")?
                .parse()
                .unwrap_or(0);
            manual || (now_ep - last_ep >= 60)
        } else {
            false
        };
        let gcalendar_due = if self.cfg.gcalendar_enabled {
            let last_ep: i64 = self
                .db
                .get_kv_or("last_gcalendar_ingest_epoch", "0")?
                .parse()
                .unwrap_or(0);
            manual || (now_ep - last_ep >= self.cfg.gcalendar_ingest_cooldown_sec)
        } else {
            false
        };

        if !summary.needs_llm_triage && !gmail_due && !gcalendar_due {
            self.db.finish_run(
                &run_id,
                "done",
                "tier-0 deterministic ingest only (0 tokens)",
            )?;
            return Ok(Some(run_id));
        }

        summary.gmail_due = gmail_due;
        summary.gcalendar_due = gcalendar_due;

        const INGEST_SESSION_KEY: &str = "ingest_session";
        let now_dt = utc_now();
        let now_iso = format_iso(now_dt);
        let today = current_calendar_day(&self.cfg.timezone, now_dt);
        let force_new = events.iter().any(|e| {
            e.payload
                .get("force_new_conversation")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
        });
        let title = format!("baldric ingest {today}");

        // Reuse a single automated ingest conversation per calendar day; rotate only when
        // a new calendar day starts (or if follow-up delivery fails).
        let existing_session: Option<Value> = if force_new {
            None
        } else {
            self.db
                .get_kv(INGEST_SESSION_KEY)?
                .and_then(|raw| serde_json::from_str(&raw).ok())
        };
        let reusable: Option<(String, i64, String)> = existing_session.and_then(|s| {
            let cid = s.get("conversation_id")?.as_str()?.trim().to_string();
            let day = s.get("day")?.as_str()?.trim().to_string();
            if cid.is_empty() || day != today {
                return None;
            }
            let turns = s.get("turns").and_then(|v| v.as_i64()).unwrap_or(1);
            let created_at = s
                .get("created_at")
                .and_then(|v| v.as_str())
                .unwrap_or(&now_iso)
                .to_string();
            Some((cid, turns, created_at))
        });

        if let Some((cid, prev_turns, created_at)) = reusable {
            let start_step = extract_token_usage(&self.cfg.brain_dir, &cid, -1, None).end_step;
            let followup = build_ingest_followup_prompt(&self.cfg, &self.db, &run_id, &summary);
            let res = self
                .dispatcher
                .send_message_as_user(&cid, &followup, Some(&model), &title);
            if res.ok {
                self.db.attach_run_conversation(&run_id, &cid)?;
                let _ = self.db.set_kv(
                    &format!("run_usage_meta:{run_id}"),
                    &json!({"start_step": start_step}).to_string(),
                );
                let updated = json!({
                    "conversation_id": cid,
                    "day": today,
                    "turns": prev_turns + 1,
                    "created_at": created_at,
                    "last_used_at": now_iso,
                });
                self.db.set_kv(INGEST_SESSION_KEY, &updated.to_string())?;
                self.log_info(&format!(
                    "Continued daily ingest run={run_id} conv={cid} day={today} turn={}",
                    prev_turns + 1
                ));
                return Ok(Some(run_id));
            }
            self.log_info(&format!(
                "Daily ingest conv={cid} rejected follow-up ({}); rotating to fresh conversation",
                res.error
            ));
        }

        let prompt = build_ingest_prompt(&self.cfg, &self.db, &run_id, &summary);
        let res = self.dispatcher.new_conversation(
            &prompt,
            &model,
            &title,
            &["baldric".into(), "ingest".into(), "automated".into()],
        );
        if !res.ok {
            self.db.requeue_run_events(&run_id)?;
            let short_err: String = res.error.chars().take(240).collect();
            self.db.finish_run(&run_id, "failed", &short_err)?;
            return Ok(None);
        }
        if !res.conversation_id.is_empty() {
            self.db.attach_run_conversation(&run_id, &res.conversation_id)?;
            let _ = self.db.set_kv(
                &format!("run_usage_meta:{run_id}"),
                &json!({"start_step": -1}).to_string(),
            );
            let session = json!({
                "conversation_id": res.conversation_id,
                "day": today,
                "turns": 1,
                "created_at": now_iso,
                "last_used_at": now_iso,
            });
            self.db.set_kv(INGEST_SESSION_KEY, &session.to_string())?;
        }
        self.log_info(&format!(
            "Started fresh daily ingest run={run_id} conv={} day={today}",
            res.conversation_id
        ));
        Ok(Some(run_id))
    }

    fn dispatch_brief(&mut self) -> Result<Option<String>> {
        let model = self
            .cfg
            .models
            .get("brief")
            .cloned()
            .unwrap_or_else(|| "flash".into());
        let run_id = self.db.start_run("brief", &model, None, None, None)?;
        let events = self
            .db
            .claim_pending_events(&run_id, Some(&["brief_trigger"]), &[], 20)?;
        if events.is_empty() {
            self.db.finish_run(&run_id, "done", "no brief trigger")?;
            return Ok(None);
        }

        let _ = run_deterministic_ingest(
            &self.cfg,
            &self.db,
            None,
            Some(&self.dispatcher),
            None,
            None,
            None,
        )?;
        let manual = events
            .iter()
            .any(|e| e.payload.get("manual").and_then(|v| v.as_bool()).unwrap_or(false));
        let prompt = build_brief_prompt(&self.cfg, &self.db, &run_id, manual);
        let res = self.dispatcher.new_conversation(
            &prompt,
            &model,
            "baldric daily brief",
            &["baldric".into(), "brief".into()],
        );
        if !res.ok {
            self.db.requeue_run_events(&run_id)?;
            let short_err: String = res.error.chars().take(240).collect();
            self.db.finish_run(&run_id, "failed", &short_err)?;
            return Ok(None);
        }
        if !res.conversation_id.is_empty() {
            self.db.attach_run_conversation(&run_id, &res.conversation_id)?;
        }
        Ok(Some(run_id))
    }

    fn dispatch_weekly_review(&mut self) -> Result<Option<String>> {
        let model = self
            .cfg
            .models
            .get("review")
            .or_else(|| self.cfg.models.get("brief"))
            .cloned()
            .unwrap_or_else(|| "flash".into());
        let run_id = self.db.start_run("review", &model, None, None, None)?;
        let events = self
            .db
            .claim_pending_events(&run_id, Some(&["review_trigger"]), &[], 20)?;
        if events.is_empty() {
            self.db.finish_run(&run_id, "done", "no review trigger")?;
            return Ok(None);
        }
        let manual = events
            .iter()
            .any(|e| e.payload.get("manual").and_then(|v| v.as_bool()).unwrap_or(false));
        let route = events
            .iter()
            .rev()
            .find_map(|e| extract_route_from_value(&e.payload));
        let prompt = build_weekly_review_prompt(&self.cfg, &self.db, &run_id, manual, route.as_ref());
        let res = self.dispatcher.new_conversation(
            &prompt,
            &model,
            "baldric weekly review",
            &["baldric".into(), "review".into()],
        );
        if !res.ok {
            self.db.requeue_run_events(&run_id)?;
            let short_err: String = res.error.chars().take(240).collect();
            self.db.finish_run(&run_id, "failed", &short_err)?;
            return Ok(None);
        }
        if !res.conversation_id.is_empty() {
            self.db.attach_run_conversation(&run_id, &res.conversation_id)?;
        }
        Ok(Some(run_id))
    }

    fn resolve_sparks_route(&self, explicit: Option<&RouteId>) -> Option<RouteId> {
        if let Some(r) = explicit {
            if r.surface() == ChatSurface::Discord {
                return Some(r.clone());
            }
        }
        if !self.cfg.sparks_route_id.trim().is_empty() {
            if let Ok(r) = RouteId::parse(&self.cfg.sparks_route_id) {
                return Some(r);
            }
        }
        if let Ok(routes) = self.db.list_chat_routes(Some("discord")) {
            // Prefer any Discord channel/thread bound to topic `sparks` or `radar` (or named sparks/radar)
            if let Some(found) = routes.iter().find(|rt| {
                matches!(rt.topic_slug.to_lowercase().as_str(), "sparks" | "radar")
                    || matches!(rt.title.to_lowercase().as_str(), "sparks" | "radar")
            }) {
                if let Ok(r) = RouteId::parse(&found.route_id) {
                    return Some(r);
                }
            }
            if !self.cfg.discord_default_channel_id.trim().is_empty() {
                return Some(RouteId::discord(&self.cfg.discord_default_channel_id));
            }
            if let Some(first) = routes.iter().find(|rt| rt.kind == "general") {
                if let Ok(r) = RouteId::parse(&first.route_id) {
                    return Some(r);
                }
            }
        } else if !self.cfg.discord_default_channel_id.trim().is_empty() {
            return Some(RouteId::discord(&self.cfg.discord_default_channel_id));
        }
        explicit.cloned()
    }

    fn dispatch_scout(&mut self) -> Result<Option<String>> {
        let model = self
            .cfg
            .models
            .get("scout")
            .cloned()
            .unwrap_or_else(|| "gemini-4-neon-medium".into());
        let run_id = self.db.start_run("scout", &model, None, None, None)?;
        let events = self
            .db
            .claim_pending_events(&run_id, Some(&["scout_trigger"]), &[], 20)?;
        if events.is_empty() {
            self.db.finish_run(&run_id, "done", "no scout trigger")?;
            return Ok(None);
        }
        let manual = events
            .iter()
            .any(|e| e.payload.get("manual").and_then(|v| v.as_bool()).unwrap_or(false));
        let explicit_route = events
            .iter()
            .rev()
            .find_map(|e| extract_route_from_value(&e.payload));
        if self.cfg.opencode_enabled {
            let _ = sync_and_filter_feeds(&self.cfg, &self.db, true, None, None);
        }
        let target_route = self.resolve_sparks_route(explicit_route.as_ref());
        let prompt = build_scout_prompt(&self.cfg, &self.db, &run_id, manual, target_route.as_ref());
        let res = self.dispatcher.new_conversation(
            &prompt,
            &model,
            "baldric daily scout",
            &["baldric".into(), "scout".into()],
        );
        if !res.ok {
            self.db.requeue_run_events(&run_id)?;
            let short_err: String = res.error.chars().take(240).collect();
            self.db.finish_run(&run_id, "failed", &short_err)?;
            return Ok(None);
        }
        if !res.conversation_id.is_empty() {
            self.db.attach_run_conversation(&run_id, &res.conversation_id)?;
        }
        Ok(Some(run_id))
    }

    fn enqueue_discord_reaction(
        &self,
        route: &RouteId,
        message_id: &str,
        emoji: &str,
        dedup_key: Option<&str>,
    ) -> Result<()> {
        if route.surface() != ChatSurface::Discord || message_id.trim().is_empty() {
            return Ok(());
        }
        let mut meta = serde_json::Map::new();
        meta.insert("route_id".into(), Value::String(route.canonical()));
        meta.insert("thread_id".into(), route.to_thread_json());
        meta.insert(
            "message_id".into(),
            Value::String(message_id.trim().to_string()),
        );
        let _ = self.db.enqueue_outbox_on_channel(
            "discord",
            emoji.trim(),
            "reaction",
            None,
            dedup_key,
            Some(&Value::Object(meta)),
        )?;
        Ok(())
    }

    fn auto_react_eyes_for_event(&self, route: Option<&RouteId>, ev: &Event) {
        let Some(r) = route else {
            return;
        };
        if r.surface() != ChatSurface::Discord {
            return;
        }
        let mid = ev
            .payload
            .get("message_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| self.db.latest_message_id_for_route(r).ok().flatten());
        if let Some(mid) = mid {
            let dedup = format!("react:eyes:{}:{mid}", r.channel_id());
            let _ = self.enqueue_discord_reaction(r, &mid, "👀", Some(&dedup));
        }
    }

    // --- Step 6: Outbox Delivery ---

    pub fn drain_outbox(&mut self) -> Result<usize> {
        let pending = self.db.list_pending_outbox(20)?;
        let mut sent_count = 0;
        for item in pending {
            let file_path = item
                .meta
                .get("file_path")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            let report_text = if let Some(fp) = file_path {
                let fname = Path::new(fp)
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_else(|| fp.to_string());
                if item.text.trim().is_empty() {
                    format!("Sent file {fname}")
                } else {
                    format!("Sent file {fname} — {}", item.text)
                }
            } else {
                item.text.clone()
            };

            let route = extract_route_from_value(&item.meta);
            let target_channel = if item.channel == "discord"
                || route.as_ref().map(|r| r.surface()) == Some(ChatSurface::Discord)
            {
                ChatSurface::Discord
            } else {
                ChatSurface::Telegram
            };

            if target_channel == ChatSurface::Discord {
                let is_reaction = matches!(item.kind.as_str(), "reaction" | "reaction_remove");
                if !self.discord.enabled() {
                    self.log_info(&format!("[OUTBOX:discord:{}] {report_text}", item.kind));
                    self.db.mark_outbox_sent(item.id, Some("local-discord"))?;
                    if !is_reaction {
                        append_reported(
                            &self.cfg.paths(),
                            &report_text,
                            &item.kind,
                            item.task_slug.as_deref(),
                            self.cfg.reported_max_entries,
                        )?;
                    }
                    sent_count += 1;
                    continue;
                }
                if !self.discord.allow_send() {
                    break;
                }
                let channel_id = route
                    .as_ref()
                    .and_then(|r| r.discord_channel_id())
                    .map(str::to_string)
                    .unwrap_or_else(|| self.cfg.discord_default_channel_id.clone());
                if channel_id.trim().is_empty() {
                    self.db.mark_outbox_failed(
                        item.id,
                        "Discord outbox item missing channel_id and discord_default_channel_id is empty",
                        5,
                    )?;
                    continue;
                }
                if is_reaction {
                    let emoji = item.text.trim();
                    let target_msg_id = item
                        .meta
                        .get("message_id")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .or_else(|| {
                            route
                                .as_ref()
                                .and_then(|r| self.db.latest_message_id_for_route(r).ok().flatten())
                        });
                    let Some(mid) = target_msg_id else {
                        self.db.mark_outbox_failed(
                            item.id,
                            "Discord reaction outbox item missing target message_id",
                            5,
                        )?;
                        continue;
                    };
                    if emoji.is_empty() {
                        self.db.mark_outbox_failed(
                            item.id,
                            "Discord reaction outbox item missing emoji",
                            5,
                        )?;
                        continue;
                    }
                    let react_res = if item.kind == "reaction_remove" {
                        self.discord.remove_reaction(&channel_id, &mid, emoji)
                    } else {
                        self.discord.add_reaction(&channel_id, &mid, emoji)
                    };
                    match react_res {
                        Ok(()) => {
                            let ext = format!("{}:{mid}:{emoji}", item.kind);
                            self.db.mark_outbox_sent(item.id, Some(&ext))?;
                            sent_count += 1;
                        }
                        Err(e) => {
                            eprintln!(
                                "[baldricd] Discord reaction delivery failed for #{}: {e}",
                                item.id
                            );
                            self.db.mark_outbox_failed(item.id, &e.to_string(), 5)?;
                        }
                    }
                    continue;
                }
                let components = if item.kind == "approval" {
                    item.task_slug
                        .as_deref()
                        .map(|slug| approval_components(slug, Some(item.id)))
                } else if item.kind == "spark" {
                    item.meta
                        .get("spark_id")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .map(spark_components)
                } else {
                    None
                };
                let send_res = if let Some(fp) = file_path {
                    self.discord.send_file(
                        &channel_id,
                        Path::new(fp),
                        &item.text,
                        components.as_ref(),
                    )
                } else {
                    self.discord
                        .send_message(&channel_id, &item.text, components.as_ref())
                };
                match send_res {
                    Ok(msg_id) => {
                        self.db.mark_outbox_sent(item.id, msg_id.as_deref())?;
                        append_reported(
                            &self.cfg.paths(),
                            &report_text,
                            &item.kind,
                            item.task_slug.as_deref(),
                            self.cfg.reported_max_entries,
                        )?;
                        sent_count += 1;
                    }
                    Err(e) => {
                        eprintln!("[baldricd] Discord outbox delivery failed for #{}: {e}", item.id);
                        self.db.mark_outbox_failed(item.id, &e.to_string(), 5)?;
                    }
                }
                continue;
            }

            if !self.telegram.enabled() {
                self.log_info(&format!("[OUTBOX:{}] {report_text}", item.kind));
                self.db.mark_outbox_sent(item.id, Some("local"))?;
                append_reported(
                    &self.cfg.paths(),
                    &report_text,
                    &item.kind,
                    item.task_slug.as_deref(),
                    self.cfg.reported_max_entries,
                )?;
                sent_count += 1;
                continue;
            }

            if !self.telegram.allow_send() {
                break;
            }

            let markup = if item.kind == "approval" {
                item.task_slug
                    .as_deref()
                    .map(|slug| approval_inline_keyboard(slug, Some(item.id)))
            } else {
                None
            };

            let thread_id = route
                .as_ref()
                .and_then(|r| r.telegram_thread_id())
                .or_else(|| item.meta.get("thread_id").and_then(|v| v.as_i64()));
            let send_res = if let Some(fp) = file_path {
                self.telegram.send_document(
                    Path::new(fp),
                    &item.text,
                    true,
                    markup.as_ref(),
                    thread_id,
                )
            } else {
                self.telegram
                    .send_message(&item.text, true, markup.as_ref(), thread_id)
            };

            match send_res {
                Ok(msg_id) => {
                    self.db.mark_outbox_sent(item.id, msg_id.as_deref())?;
                    append_reported(
                        &self.cfg.paths(),
                        &report_text,
                        &item.kind,
                        item.task_slug.as_deref(),
                        self.cfg.reported_max_entries,
                    )?;
                    sent_count += 1;
                }
                Err(e) => {
                    eprintln!("[baldricd] Outbox delivery failed for #{}: {e}", item.id);
                    self.db.mark_outbox_failed(item.id, &e.to_string(), 5)?;
                }
            }
        }
        Ok(sent_count)
    }

    pub fn tick(&mut self, telegram_timeout: Option<u64>) -> Result<TickReport> {
        let tg = self.poll_telegram(telegram_timeout)?;
        let dc = self.poll_discord()?;
        let q = self.ingest_queue_dir()?;
        let tmr = self.tick_timers()?;
        let _ = self.tick_apple_reminders();
        let rec = self.reconcile_runs()?;
        let dispatched = self.dispatch_next()?;
        let out = self.drain_outbox()?;
        Ok(TickReport {
            telegram_ingested: tg,
            discord_ingested: dc,
            queue_ingested: q,
            timers_fired: tmr,
            runs_reconciled: rec,
            dispatched_run: dispatched,
            outbox_sent: out,
        })
    }

    pub fn run_forever(&mut self, stop_flag: Arc<AtomicBool>) {
        let dashboard_handle = spawn_dashboard_server(self.cfg.clone(), None, stop_flag.clone());
        let dash_info = match &dashboard_handle {
            Some((p, _)) => format!("http://127.0.0.1:{p}"),
            None => "disabled".into(),
        };
        if self.discord.enabled() {
            self.discord.start_gateway(stop_flag.clone());
        }
        eprintln!(
            "[baldricd] started (home={}, telegram={}, discord={}, dashboard={}, rust)",
            self.cfg.paths().home.display(),
            if self.telegram.enabled() {
                "enabled"
            } else {
                "local-only"
            },
            if self.discord.enabled() {
                "enabled"
            } else {
                "disabled"
            },
            dash_info
        );
        let poll_timeout = if self.telegram.enabled() { Some(2) } else { Some(0) };
        let sleep_dur = Duration::from_secs_f64(self.cfg.loop_interval_sec.max(0.1));
        while !stop_flag.load(Ordering::Relaxed) {
            if let Err(e) = self.tick(poll_timeout) {
                eprintln!("[baldricd] tick error: {e}");
            }
            thread::sleep(sleep_dur);
        }
        self.discord.stop_gateway();
        if let Some((_, handle)) = dashboard_handle {
            let _ = handle.join();
        }
        eprintln!("[baldricd] stopped cleanly.");
    }
}
