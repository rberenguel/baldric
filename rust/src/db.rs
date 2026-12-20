//! SQLite WAL backing store for Event Inbox, Timers, Outbox, Runs, KV, FTS5, Ledger, Projects, and Mail Cache.
//! Byte-compatible with the existing `~/.baldric/baldric.db` schema.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use uuid::Uuid;

use crate::cron::next_cron_time;

pub fn utc_now() -> DateTime<Utc> {
    Utc::now()
}

pub fn utc_now_iso() -> String {
    utc_now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

pub fn format_iso(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

pub fn parse_iso(ts: &str) -> Result<DateTime<Utc>> {
    let s = ts.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S") {
        return Ok(DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc));
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        let naive = date
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| anyhow::anyhow!("invalid date: {ts}"))?;
        return Ok(DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc));
    }
    bail!("Invalid ISO timestamp: '{ts}'")
}

pub const SCHEMA_SQL: &str = r#"
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    external_id TEXT,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    task_slug TEXT,
    conversation_id TEXT,
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    run_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(source, external_id)
);

CREATE INDEX IF NOT EXISTS idx_events_status_priority
    ON events(status, priority DESC, id ASC);

CREATE TABLE IF NOT EXISTS timers (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    due_at TEXT NOT NULL,
    cron_expr TEXT,
    tz TEXT NOT NULL DEFAULT 'UTC',
    title TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    task_slug TEXT,
    status TEXT NOT NULL DEFAULT 'active',
    last_fired_at TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_timers_active_due
    ON timers(status, due_at ASC);

CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    channel TEXT NOT NULL DEFAULT 'telegram',
    kind TEXT NOT NULL DEFAULT 'message',
    task_slug TEXT,
    text TEXT NOT NULL,
    dedup_key TEXT UNIQUE,
    meta_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    external_message_id TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    sent_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_outbox_status
    ON outbox(status, id ASC);

CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    role TEXT NOT NULL,
    model TEXT NOT NULL,
    task_slug TEXT,
    conversation_id TEXT,
    status TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    summary TEXT
);

CREATE INDEX IF NOT EXISTS idx_runs_status_role
    ON runs(status, role);

CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS topic_fts USING fts5(
    path UNINDEXED,
    description,
    entities,
    tokenize = 'porter unicode61'
);

CREATE TABLE IF NOT EXISTS ledger_items (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    details TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'open',
    priority INTEGER NOT NULL DEFAULT 2,
    category TEXT NOT NULL DEFAULT 'general',
    source TEXT NOT NULL,
    source_ref TEXT,
    provenance TEXT NOT NULL,
    due_at TEXT,
    snooze_until TEXT,
    waiting_on TEXT NOT NULL DEFAULT '',
    task_slug TEXT,
    last_surfaced_at TEXT,
    surface_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(source, source_ref)
);

CREATE INDEX IF NOT EXISTS idx_ledger_status_priority
    ON ledger_items(status, priority ASC, due_at ASC, id ASC);

CREATE TABLE IF NOT EXISTS ledger_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id TEXT NOT NULL REFERENCES ledger_items(id) ON DELETE CASCADE,
    changed_at TEXT NOT NULL,
    event_type TEXT NOT NULL,
    old_value TEXT,
    new_value TEXT,
    reason TEXT NOT NULL DEFAULT '',
    actor TEXT NOT NULL DEFAULT 'baldric'
);

CREATE INDEX IF NOT EXISTS idx_ledger_history_item
    ON ledger_history(item_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_ledger_history_time
    ON ledger_history(changed_at DESC);

CREATE TABLE IF NOT EXISTS conversation_watermarks (
    conversation_id TEXT PRIMARY KEY,
    title TEXT NOT NULL DEFAULT '',
    project_id TEXT NOT NULL DEFAULT '',
    last_seen_update_time TEXT NOT NULL,
    last_ingested_step INTEGER NOT NULL DEFAULT -1,
    last_ingested_at TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active'
);

CREATE TABLE IF NOT EXISTS project_state (
    name TEXT PRIMARY KEY,
    path TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active',
    summary TEXT NOT NULL DEFAULT '',
    current_state TEXT NOT NULL DEFAULT '',
    leftovers TEXT NOT NULL DEFAULT '',
    last_activity_at TEXT NOT NULL,
    last_conv_id TEXT NOT NULL DEFAULT '',
    last_conv_title TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_project_state_status_activity
    ON project_state(status, last_activity_at DESC);

CREATE TABLE IF NOT EXISTS mail_cache (
    account TEXT NOT NULL,
    mailbox TEXT NOT NULL,
    uid INTEGER NOT NULL,
    message_id TEXT NOT NULL DEFAULT '',
    sender TEXT NOT NULL DEFAULT '',
    subject TEXT NOT NULL DEFAULT '',
    date_iso TEXT NOT NULL DEFAULT '',
    snippet TEXT NOT NULL DEFAULT '',
    body TEXT NOT NULL DEFAULT '',
    fetched_at TEXT NOT NULL,
    PRIMARY KEY (account, mailbox, uid)
);

CREATE INDEX IF NOT EXISTS idx_mail_cache_date
    ON mail_cache(account, date_iso DESC, uid DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS mail_fts USING fts5(
    account UNINDEXED,
    mailbox UNINDEXED,
    uid UNINDEXED,
    sender,
    subject,
    body,
    tokenize = 'porter unicode61'
);

CREATE TABLE IF NOT EXISTS telegram_threads (
    thread_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'general',
    repo_name TEXT NOT NULL DEFAULT '',
    topic_slug TEXT NOT NULL DEFAULT '',
    active_task_slug TEXT NOT NULL DEFAULT '',
    project_id TEXT NOT NULL DEFAULT '',
    conversation_id TEXT NOT NULL DEFAULT '',
    model_override TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS run_token_usage (
    run_id TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL DEFAULT '',
    role TEXT NOT NULL,
    model TEXT NOT NULL,
    task_slug TEXT NOT NULL DEFAULT '',
    thread_id INTEGER,
    day TEXT NOT NULL,
    started_at TEXT NOT NULL,
    start_step INTEGER NOT NULL DEFAULT -1,
    end_step INTEGER NOT NULL DEFAULT -1,
    llm_steps INTEGER NOT NULL DEFAULT 0,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    cache_read_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    recorded_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_run_token_usage_day_role
    ON run_token_usage(day DESC, role, model);

CREATE TABLE IF NOT EXISTS reminders_sync (
    ledger_id TEXT PRIMARY KEY REFERENCES ledger_items(id) ON DELETE CASCADE,
    reminder_ext_id TEXT NOT NULL UNIQUE,
    list_name TEXT NOT NULL DEFAULT '',
    reminder_completed INTEGER NOT NULL DEFAULT 0,
    last_synced_hash TEXT NOT NULL DEFAULT '',
    reminder_modified_at TEXT NOT NULL DEFAULT '',
    last_synced_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_reminders_sync_ext_id
    ON reminders_sync(reminder_ext_id);

CREATE TABLE IF NOT EXISTS chat_routes (
    route_id TEXT PRIMARY KEY,
    surface TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    parent_id TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'general',
    repo_name TEXT NOT NULL DEFAULT '',
    topic_slug TEXT NOT NULL DEFAULT '',
    active_task_slug TEXT NOT NULL DEFAULT '',
    project_id TEXT NOT NULL DEFAULT '',
    conversation_id TEXT NOT NULL DEFAULT '',
    model_override TEXT NOT NULL DEFAULT '',
    last_message_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_chat_routes_surface_parent
    ON chat_routes(surface, parent_id);

CREATE TABLE IF NOT EXISTS sparks (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    category TEXT NOT NULL DEFAULT 'connection',
    body TEXT NOT NULL,
    sources TEXT NOT NULL DEFAULT '',
    dedup_key TEXT UNIQUE,
    status TEXT NOT NULL DEFAULT 'proposed',
    feedback TEXT NOT NULL DEFAULT '',
    route_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sparks_status_created
    ON sparks(status, created_at DESC);

CREATE TABLE IF NOT EXISTS feeds (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    url TEXT NOT NULL UNIQUE,
    category TEXT NOT NULL DEFAULT 'general',
    enabled INTEGER NOT NULL DEFAULT 1,
    last_fetched_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS feed_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    feed_id INTEGER NOT NULL REFERENCES feeds(id) ON DELETE CASCADE,
    guid TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    link TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL DEFAULT '',
    published_at TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'new',
    filter_reason TEXT NOT NULL DEFAULT '',
    fetched_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_feed_items_status_fetched
    ON feed_items(status, fetched_at DESC);
"#;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Feed {
    pub id: i64,
    pub name: String,
    pub url: String,
    pub category: String,
    pub enabled: bool,
    pub last_fetched_at: String,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeedItem {
    pub id: i64,
    pub feed_id: i64,
    pub feed_name: String,
    pub guid: String,
    pub title: String,
    pub link: String,
    pub summary: String,
    pub published_at: String,
    pub status: String,
    pub filter_reason: String,
    pub fetched_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Spark {
    pub id: String,
    pub title: String,
    pub category: String,
    pub body: String,
    pub sources: String,
    pub dedup_key: Option<String>,
    pub status: String,
    pub feedback: String,
    pub route_id: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Event {
    pub id: i64,
    pub source: String,
    pub external_id: Option<String>,
    pub kind: String,
    pub payload: Value,
    pub task_slug: Option<String>,
    pub conversation_id: Option<String>,
    pub priority: i64,
    pub status: String,
    pub run_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Timer {
    pub id: String,
    pub kind: String,
    pub due_at: String,
    pub cron_expr: Option<String>,
    pub tz: String,
    pub title: String,
    pub payload: Value,
    pub task_slug: Option<String>,
    pub status: String,
    pub last_fired_at: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FiredTimer {
    pub id: String,
    pub kind: String,
    pub title: String,
    pub due_at: String,
    pub task_slug: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxItem {
    pub id: i64,
    pub channel: String,
    pub kind: String,
    pub task_slug: Option<String>,
    pub text: String,
    pub dedup_key: Option<String>,
    pub meta: Value,
    pub status: String,
    pub attempts: i64,
    pub external_message_id: Option<String>,
    pub last_error: Option<String>,
    pub created_at: String,
    pub sent_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Run {
    pub id: String,
    pub role: String,
    pub model: String,
    pub task_slug: Option<String>,
    pub conversation_id: Option<String>,
    pub status: String,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub summary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicHit {
    pub path: String,
    pub description: String,
    pub entities: String,
    pub score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReminderSyncRow {
    pub ledger_id: String,
    pub reminder_ext_id: String,
    pub list_name: String,
    pub reminder_completed: bool,
    pub last_synced_hash: String,
    pub reminder_modified_at: String,
    pub last_synced_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingReminderCompletion {
    pub ledger_id: String,
    pub reminder_ext_id: String,
    pub list_name: String,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerItem {
    pub id: String,
    pub title: String,
    pub details: String,
    pub status: String,
    pub priority: i64,
    pub category: String,
    pub source: String,
    pub source_ref: Option<String>,
    pub provenance: String,
    pub due_at: Option<String>,
    pub snooze_until: Option<String>,
    pub waiting_on: String,
    pub task_slug: Option<String>,
    pub last_surfaced_at: Option<String>,
    pub surface_count: i64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LedgerHistoryEntry {
    pub id: i64,
    pub item_id: String,
    pub changed_at: String,
    pub event_type: String,
    pub old_value: Option<String>,
    pub new_value: Option<String>,
    pub reason: String,
    pub actor: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConversationWatermark {
    pub conversation_id: String,
    pub title: String,
    pub project_id: String,
    pub last_seen_update_time: String,
    pub last_ingested_step: i64,
    pub last_ingested_at: String,
    pub status: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectState {
    pub name: String,
    pub path: String,
    pub status: String,
    pub summary: String,
    pub current_state: String,
    pub leftovers: String,
    pub last_activity_at: String,
    pub last_conv_id: String,
    pub last_conv_title: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedMail {
    pub account: String,
    pub mailbox: String,
    pub uid: i64,
    pub message_id: String,
    pub sender: String,
    pub subject: String,
    pub date_iso: String,
    pub snippet: String,
    pub body: String,
    pub fetched_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelegramThread {
    pub thread_id: i64,
    pub title: String,
    pub kind: String,
    pub repo_name: String,
    pub topic_slug: String,
    pub active_task_slug: String,
    pub project_id: String,
    pub conversation_id: String,
    pub model_override: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatRoute {
    pub route_id: String,
    pub surface: String,
    pub channel_id: String,
    pub parent_id: String,
    pub title: String,
    pub kind: String,
    pub repo_name: String,
    pub topic_slug: String,
    pub active_task_slug: String,
    pub project_id: String,
    pub conversation_id: String,
    pub model_override: String,
    pub last_message_id: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunTokenUsage {
    pub run_id: String,
    pub conversation_id: String,
    pub role: String,
    pub model: String,
    pub task_slug: String,
    pub thread_id: Option<i64>,
    pub day: String,
    pub started_at: String,
    pub start_step: i64,
    pub end_step: i64,
    pub llm_steps: i64,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub output_tokens: i64,
    pub recorded_at: String,
}

#[derive(Debug, Clone)]
pub struct NewLedgerItem<'a> {
    pub title: &'a str,
    pub details: &'a str,
    pub status: &'a str,
    pub priority: i64,
    pub category: &'a str,
    pub source: &'a str,
    pub source_ref: Option<&'a str>,
    pub provenance: &'a str,
    pub due_at: Option<&'a str>,
    pub snooze_until: Option<&'a str>,
    pub waiting_on: &'a str,
    pub task_slug: Option<&'a str>,
    pub actor: &'a str,
    pub reason: &'a str,
}

#[derive(Debug, Clone, Default)]
pub struct LedgerUpdate<'a> {
    pub title: Option<&'a str>,
    pub details: Option<&'a str>,
    pub status: Option<&'a str>,
    pub priority: Option<i64>,
    pub category: Option<&'a str>,
    pub due_at: Option<&'a str>,
    pub snooze_until: Option<&'a str>,
    pub waiting_on: Option<&'a str>,
    pub task_slug: Option<&'a str>,
    pub reason: &'a str,
    pub actor: &'a str,
}

#[derive(Debug, Clone, Default)]
pub struct ProjectStateUpdate<'a> {
    pub name: &'a str,
    pub path: Option<&'a str>,
    pub status: Option<&'a str>,
    pub summary: Option<&'a str>,
    pub current_state: Option<&'a str>,
    pub leftovers: Option<&'a str>,
    pub last_activity_at: Option<&'a str>,
    pub last_conv_id: Option<&'a str>,
    pub last_conv_title: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct BaldricDB {
    db_path: PathBuf,
}

impl BaldricDB {
    pub fn open(db_path: impl AsRef<Path>) -> Result<Self> {
        let path = db_path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let db = Self { db_path: path };
        db.init_schema()?;
        Ok(db)
    }

    pub fn path(&self) -> &Path {
        &self.db_path
    }

    fn connect(&self) -> Result<Connection> {
        let conn = Connection::open(&self.db_path)
            .with_context(|| format!("failed to open SQLite DB {}", self.db_path.display()))?;
        conn.busy_timeout(std::time::Duration::from_millis(5000))?;
        conn.execute_batch("PRAGMA foreign_keys = ON;")?;
        Ok(conn)
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self.connect()?;
        conn.execute_batch(SCHEMA_SQL)?;
        // Safe idempotent migrations for telegram_threads columns on existing DBs
        let existing_cols: HashSet<String> = {
            let mut stmt = conn.prepare("PRAGMA table_info(telegram_threads)")?;
            let cols: HashSet<String> = stmt
                .query_map([], |r| r.get::<_, String>(1))?
                .flatten()
                .collect();
            cols
        };
        if !existing_cols.contains("topic_slug") {
            conn.execute(
                "ALTER TABLE telegram_threads ADD COLUMN topic_slug TEXT NOT NULL DEFAULT ''",
                [],
            )?;
        }
        if !existing_cols.contains("active_task_slug") {
            conn.execute(
                "ALTER TABLE telegram_threads ADD COLUMN active_task_slug TEXT NOT NULL DEFAULT ''",
                [],
            )?;
        }
        // Idempotent backfill from legacy telegram_threads into surface-agnostic chat_routes
        conn.execute(
            "INSERT OR IGNORE INTO chat_routes(
                route_id, surface, channel_id, parent_id, title, kind,
                repo_name, topic_slug, active_task_slug, project_id,
                conversation_id, model_override, last_message_id, created_at, updated_at
             )
             SELECT 'tg:' || CAST(thread_id AS TEXT), 'telegram', CAST(thread_id AS TEXT), '',
                    title, kind, repo_name, topic_slug, active_task_slug, project_id,
                    conversation_id, model_override, '', created_at, updated_at
             FROM telegram_threads",
            [],
        )?;
        Ok(())
    }

    // --- KV ---

    pub fn get_kv(&self, key: &str) -> Result<Option<String>> {
        let conn = self.connect()?;
        let val = conn
            .query_row("SELECT value FROM kv WHERE key = ?1", params![key], |r| {
                r.get::<_, String>(0)
            })
            .optional()?;
        Ok(val)
    }

    pub fn get_kv_or(&self, key: &str, default: &str) -> Result<String> {
        Ok(self.get_kv(key)?.unwrap_or_else(|| default.to_string()))
    }

    pub fn set_kv(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.connect()?;
        let now = utc_now_iso();
        conn.execute(
            "INSERT INTO kv(key, value, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            params![key, value, now],
        )?;
        Ok(())
    }

    pub fn delete_kv(&self, key: &str) -> Result<bool> {
        let conn = self.connect()?;
        let n = conn.execute("DELETE FROM kv WHERE key = ?1", params![key])?;
        Ok(n > 0)
    }

    // --- Events ---

    #[allow(clippy::too_many_arguments)]
    pub fn enqueue_event(
        &self,
        source: &str,
        kind: &str,
        payload: &Value,
        external_id: Option<&str>,
        task_slug: Option<&str>,
        conversation_id: Option<&str>,
        priority: i64,
    ) -> Result<Option<i64>> {
        let conn = self.connect()?;
        let now = utc_now_iso();
        let payload_json = serde_json::to_string(payload)?;
        let res = conn.execute(
            "INSERT INTO events(source, external_id, kind, payload_json, task_slug, conversation_id, priority, status, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8, ?9)",
            params![
                source,
                external_id,
                kind,
                payload_json,
                task_slug,
                conversation_id,
                priority,
                now,
                now
            ],
        );
        match res {
            Ok(_) => Ok(Some(conn.last_insert_rowid())),
            Err(rusqlite::Error::SqliteFailure(err, _))
                if err.code == rusqlite::ErrorCode::ConstraintViolation =>
            {
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn list_events(&self, status: Option<&str>, limit: usize) -> Result<Vec<Event>> {
        let conn = self.connect()?;
        let mut out = Vec::new();
        if let Some(st) = status {
            let mut stmt = conn.prepare(
                "SELECT id, source, external_id, kind, payload_json, task_slug, conversation_id, priority, status, run_id, created_at, updated_at
                 FROM events WHERE status = ?1 ORDER BY priority DESC, id ASC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![st, limit as i64], row_to_event)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT id, source, external_id, kind, payload_json, task_slug, conversation_id, priority, status, run_id, created_at, updated_at
                 FROM events ORDER BY id DESC LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], row_to_event)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn list_events_since(
        &self,
        since_iso: &str,
        sources: &[&str],
        kinds: &[&str],
        limit: usize,
    ) -> Result<Vec<Event>> {
        if sources.is_empty() || kinds.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.connect()?;
        let src_ph = placeholders(sources.len());
        let knd_ph = placeholders(kinds.len());
        let sql = format!(
            "SELECT id, source, external_id, kind, payload_json, task_slug, conversation_id, priority, status, run_id, created_at, updated_at
             FROM events
             WHERE created_at > ? AND source IN ({src_ph}) AND kind IN ({knd_ph})
             ORDER BY id ASC LIMIT ?"
        );
        let mut vals: Vec<rusqlite::types::Value> = Vec::new();
        vals.push(since_iso.to_string().into());
        for s in sources {
            vals.push((*s).to_string().into());
        }
        for k in kinds {
            vals.push((*k).to_string().into());
        }
        vals.push((limit as i64).into());

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(vals), row_to_event)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn pending_event_age_sec(
        &self,
        newest: bool,
        exclude_kinds: &[&str],
    ) -> Result<Option<f64>> {
        let conn = self.connect()?;
        let agg = if newest { "MAX" } else { "MIN" };
        let (sql, vals): (String, Vec<rusqlite::types::Value>) = if exclude_kinds.is_empty() {
            (
                format!("SELECT {agg}(created_at) FROM events WHERE status = 'pending'"),
                Vec::new(),
            )
        } else {
            let ph = placeholders(exclude_kinds.len());
            (
                format!(
                    "SELECT {agg}(created_at) FROM events WHERE status = 'pending' AND kind NOT IN ({ph})"
                ),
                exclude_kinds
                    .iter()
                    .map(|k| rusqlite::types::Value::from((*k).to_string()))
                    .collect(),
            )
        };
        let ts: Option<String> = conn
            .query_row(&sql, rusqlite::params_from_iter(vals), |r| r.get(0))
            .optional()?
            .flatten();
        if let Some(t) = ts {
            let dt = parse_iso(&t)?;
            let age = (utc_now() - dt).num_milliseconds() as f64 / 1000.0;
            Ok(Some(age.max(0.0)))
        } else {
            Ok(None)
        }
    }

    pub fn claim_pending_events(
        &self,
        run_id: &str,
        kinds: Option<&[&str]>,
        exclude_kinds: &[&str],
        limit: usize,
    ) -> Result<Vec<Event>> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let mut clauses = vec!["status = 'pending'".to_string()];
        let mut vals: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(ks) = kinds {
            if !ks.is_empty() {
                clauses.push(format!("kind IN ({})", placeholders(ks.len())));
                for k in ks {
                    vals.push((*k).to_string().into());
                }
            }
        }
        if !exclude_kinds.is_empty() {
            clauses.push(format!("kind NOT IN ({})", placeholders(exclude_kinds.len())));
            for k in exclude_kinds {
                vals.push((*k).to_string().into());
            }
        }
        vals.push((limit as i64).into());
        let sql = format!(
            "SELECT id, source, external_id, kind, payload_json, task_slug, conversation_id, priority, status, run_id, created_at, updated_at
             FROM events WHERE {} ORDER BY priority DESC, id ASC LIMIT ?",
            clauses.join(" AND ")
        );
        let events: Vec<Event> = {
            let mut stmt = tx.prepare(&sql)?;
            let rows = stmt.query_map(rusqlite::params_from_iter(vals), row_to_event)?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };
        if events.is_empty() {
            tx.commit()?;
            return Ok(events);
        }
        let now = utc_now_iso();
        let ids_ph = placeholders(events.len());
        let upd_sql = format!(
            "UPDATE events SET status = 'in_progress', run_id = ?, updated_at = ? WHERE id IN ({ids_ph})"
        );
        let mut upd_vals: Vec<rusqlite::types::Value> = Vec::with_capacity(events.len() + 2);
        upd_vals.push(run_id.to_string().into());
        upd_vals.push(now.into());
        for ev in &events {
            upd_vals.push(ev.id.into());
        }
        tx.execute(&upd_sql, rusqlite::params_from_iter(upd_vals))?;
        tx.commit()?;
        Ok(events)
    }

    /// Claim pending Intake events scoped to a single Telegram `thread_id` (or `None` for General).
    /// Prevents cross-thread contamination so each Telegram thread (and the master General brain)
    /// reuses its own warm, cached Antigravity conversation.
    pub fn claim_pending_intake_batch(
        &self,
        run_id: &str,
        exclude_kinds: &[&str],
        limit: usize,
    ) -> Result<(Option<i64>, Vec<Event>)> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let mut clauses = vec!["status = 'pending'".to_string()];
        let mut vals: Vec<rusqlite::types::Value> = Vec::new();
        if !exclude_kinds.is_empty() {
            clauses.push(format!("kind NOT IN ({})", placeholders(exclude_kinds.len())));
            for k in exclude_kinds {
                vals.push((*k).to_string().into());
            }
        }
        let scan_limit = limit.max(60) as i64;
        vals.push(scan_limit.into());
        let sql = format!(
            "SELECT id, source, external_id, kind, payload_json, task_slug, conversation_id, priority, status, run_id, created_at, updated_at
             FROM events WHERE {} ORDER BY priority DESC, id ASC LIMIT ?",
            clauses.join(" AND ")
        );
        let candidates: Vec<Event> = {
            let mut stmt = tx.prepare(&sql)?;
            let rows = stmt.query_map(rusqlite::params_from_iter(vals), row_to_event)?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };
        if candidates.is_empty() {
            tx.commit()?;
            return Ok((None, Vec::new()));
        }
        let target_tid = candidates[0]
            .payload
            .get("thread_id")
            .and_then(|v| v.as_i64());
        let events: Vec<Event> = candidates
            .into_iter()
            .filter(|ev| ev.payload.get("thread_id").and_then(|v| v.as_i64()) == target_tid)
            .take(limit)
            .collect();
        let now = utc_now_iso();
        let ids_ph = placeholders(events.len());
        let upd_sql = format!(
            "UPDATE events SET status = 'in_progress', run_id = ?, updated_at = ? WHERE id IN ({ids_ph})"
        );
        let mut upd_vals: Vec<rusqlite::types::Value> = vec![run_id.to_string().into(), now.into()];
        for ev in &events {
            upd_vals.push(ev.id.into());
        }
        tx.execute(&upd_sql, rusqlite::params_from_iter(upd_vals))?;
        tx.commit()?;
        Ok((target_tid, events))
    }

    pub fn requeue_run_events(&self, run_id: &str) -> Result<usize> {
        let conn = self.connect()?;
        let now = utc_now_iso();
        let n = conn.execute(
            "UPDATE events SET status = 'pending', run_id = NULL, updated_at = ?1 WHERE run_id = ?2 AND status = 'in_progress'",
            params![now, run_id],
        )?;
        Ok(n)
    }

    // --- Timers ---

    pub fn add_followup_timer(
        &self,
        due_at: DateTime<Utc>,
        title: &str,
        payload: &Value,
        task_slug: Option<&str>,
        timer_id: Option<&str>,
    ) -> Result<String> {
        let conn = self.connect()?;
        let tid = timer_id
            .map(str::to_string)
            .unwrap_or_else(|| format!("tmr-{}", &Uuid::new_v4().simple().to_string()[..8]));
        let now = utc_now_iso();
        let due_iso = format_iso(due_at);
        let pjson = serde_json::to_string(payload)?;
        conn.execute(
            "INSERT INTO timers(id, kind, due_at, cron_expr, tz, title, payload_json, task_slug, status, created_at)
             VALUES (?1, 'followup', ?2, NULL, 'UTC', ?3, ?4, ?5, 'active', ?6)",
            params![tid, due_iso, title, pjson, task_slug, now],
        )?;
        Ok(tid)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_schedule_timer(
        &self,
        cron_expr: &str,
        tz: &str,
        title: &str,
        payload: &Value,
        task_slug: Option<&str>,
        timer_id: Option<&str>,
        now_utc: Option<DateTime<Utc>>,
    ) -> Result<(String, String)> {
        let conn = self.connect()?;
        let tid = timer_id
            .map(str::to_string)
            .unwrap_or_else(|| format!("sch-{}", &Uuid::new_v4().simple().to_string()[..8]));
        let ref_dt = now_utc.unwrap_or_else(utc_now);
        let next_due = next_cron_time(cron_expr, ref_dt, tz)?;
        let due_iso = format_iso(next_due);
        let now_iso = format_iso(ref_dt);
        let pjson = serde_json::to_string(payload)?;
        conn.execute(
            "INSERT INTO timers(id, kind, due_at, cron_expr, tz, title, payload_json, task_slug, status, created_at)
             VALUES (?1, 'schedule', ?2, ?3, ?4, ?5, ?6, ?7, 'active', ?8)
             ON CONFLICT(id) DO UPDATE SET
                 due_at = excluded.due_at,
                 cron_expr = excluded.cron_expr,
                 tz = excluded.tz,
                 title = excluded.title,
                 payload_json = excluded.payload_json,
                 task_slug = excluded.task_slug,
                 status = 'active'",
            params![tid, due_iso, cron_expr, tz, title, pjson, task_slug, now_iso],
        )?;
        Ok((tid, due_iso))
    }

    pub fn list_timers(&self, active_only: bool) -> Result<Vec<Timer>> {
        let conn = self.connect()?;
        let sql = if active_only {
            "SELECT id, kind, due_at, cron_expr, tz, title, payload_json, task_slug, status, last_fired_at, created_at
             FROM timers WHERE status = 'active' ORDER BY due_at ASC"
        } else {
            "SELECT id, kind, due_at, cron_expr, tz, title, payload_json, task_slug, status, last_fired_at, created_at
             FROM timers ORDER BY due_at ASC"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map([], row_to_timer)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn cancel_timer(&self, timer_id: &str) -> Result<bool> {
        let conn = self.connect()?;
        let n = conn.execute(
            "UPDATE timers SET status = 'cancelled' WHERE id = ?1 AND status = 'active'",
            params![timer_id],
        )?;
        Ok(n > 0)
    }

    pub fn fire_due_timers(&self, now_utc: Option<DateTime<Utc>>) -> Result<Vec<FiredTimer>> {
        let ref_dt = now_utc.unwrap_or_else(utc_now);
        let ref_iso = format_iso(ref_dt);
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        let due_timers: Vec<Timer> = {
            let mut stmt = tx.prepare(
                "SELECT id, kind, due_at, cron_expr, tz, title, payload_json, task_slug, status, last_fired_at, created_at
                 FROM timers WHERE status = 'active' AND due_at <= ?1 ORDER BY due_at ASC",
            )?;
            let rows = stmt.query_map(params![ref_iso], row_to_timer)?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };

        let mut fired = Vec::new();
        for t in due_timers {
            if t.kind == "followup" {
                tx.execute(
                    "UPDATE timers SET status = 'done', last_fired_at = ?1 WHERE id = ?2",
                    params![ref_iso, t.id],
                )?;
            } else if t.kind == "schedule" {
                if let Some(expr) = t.cron_expr.as_deref() {
                    let next_due = next_cron_time(expr, ref_dt, &t.tz)?;
                    let next_iso = format_iso(next_due);
                    tx.execute(
                        "UPDATE timers SET due_at = ?1, last_fired_at = ?2 WHERE id = ?3",
                        params![next_iso, ref_iso, t.id],
                    )?;
                }
            }

            let event_kind = t
                .payload
                .get("event_kind")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| {
                    if t.kind == "schedule" {
                        "timer_schedule".to_string()
                    } else {
                        "timer_followup".to_string()
                    }
                });

            let (event_source, ext_id) =
                if t.kind == "schedule" && matches!(event_kind.as_str(), "brief_trigger" | "dream_trigger") {
                    let day = &t.due_at[..10.min(t.due_at.len())];
                    ("schedule", format!("{event_kind}:{day}"))
                } else {
                    ("timer", format!("{}:{}", t.id, t.due_at))
                };

            let mut ev_map = serde_json::Map::new();
            ev_map.insert("timer_id".into(), Value::String(t.id.clone()));
            ev_map.insert("timer_kind".into(), Value::String(t.kind.clone()));
            ev_map.insert("title".into(), Value::String(t.title.clone()));
            ev_map.insert("due_at".into(), Value::String(t.due_at.clone()));
            if let Some(obj) = t.payload.as_object() {
                for (k, v) in obj {
                    ev_map.insert(k.clone(), v.clone());
                }
            }
            let prio = t
                .payload
                .get("priority")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let ev_payload_json = serde_json::to_string(&Value::Object(ev_map))?;

            let _ = tx.execute(
                "INSERT INTO events(source, external_id, kind, payload_json, task_slug, priority, status, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?8)",
                params![
                    event_source,
                    ext_id,
                    event_kind,
                    ev_payload_json,
                    t.task_slug,
                    prio,
                    ref_iso,
                    ref_iso
                ],
            );

            fired.push(FiredTimer {
                id: t.id,
                kind: t.kind,
                title: t.title,
                due_at: t.due_at,
                task_slug: t.task_slug,
            });
        }
        tx.commit()?;
        Ok(fired)
    }

    // --- Outbox ---

    pub fn enqueue_outbox(
        &self,
        text: &str,
        kind: &str,
        task_slug: Option<&str>,
        dedup_key: Option<&str>,
        meta: Option<&Value>,
    ) -> Result<Option<i64>> {
        let inferred_channel = meta
            .and_then(crate::route::extract_route_from_value)
            .map(|r| r.surface().as_str())
            .unwrap_or("telegram");
        self.enqueue_outbox_on_channel(inferred_channel, text, kind, task_slug, dedup_key, meta)
    }

    pub fn enqueue_outbox_on_channel(
        &self,
        channel: &str,
        text: &str,
        kind: &str,
        task_slug: Option<&str>,
        dedup_key: Option<&str>,
        meta: Option<&Value>,
    ) -> Result<Option<i64>> {
        let conn = self.connect()?;
        let now = utc_now_iso();
        let ch = if channel.trim().is_empty() {
            "telegram"
        } else {
            channel.trim()
        };
        let meta_json = serde_json::to_string(meta.unwrap_or(&serde_json::json!({})))?;
        let res = conn.execute(
            "INSERT INTO outbox(channel, kind, task_slug, text, dedup_key, meta_json, status, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7)",
            params![ch, kind, task_slug, text, dedup_key, meta_json, now],
        );
        match res {
            Ok(_) => Ok(Some(conn.last_insert_rowid())),
            Err(rusqlite::Error::SqliteFailure(err, _))
                if err.code == rusqlite::ErrorCode::ConstraintViolation =>
            {
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    pub fn list_pending_outbox(&self, limit: usize) -> Result<Vec<OutboxItem>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT id, channel, kind, task_slug, text, dedup_key, meta_json, status, attempts, external_message_id, last_error, created_at, sent_at
             FROM outbox WHERE status = 'pending' ORDER BY id ASC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], row_to_outbox)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn get_outbox_item(&self, outbox_id: i64) -> Result<Option<OutboxItem>> {
        let conn = self.connect()?;
        let item = conn
            .query_row(
                "SELECT id, channel, kind, task_slug, text, dedup_key, meta_json, status, attempts, external_message_id, last_error, created_at, sent_at
                 FROM outbox WHERE id = ?1",
                params![outbox_id],
                row_to_outbox,
            )
            .optional()?;
        Ok(item)
    }

    pub fn list_failed_outbox(&self, limit: usize) -> Result<Vec<OutboxItem>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT id, channel, kind, task_slug, text, dedup_key, meta_json, status, attempts, external_message_id, last_error, created_at, sent_at
             FROM outbox WHERE status = 'failed' ORDER BY id DESC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], row_to_outbox)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn retry_failed_outbox(&self, outbox_id: Option<i64>) -> Result<usize> {
        let conn = self.connect()?;
        let n = if let Some(id) = outbox_id {
            conn.execute(
                "UPDATE outbox SET status = 'pending', attempts = 0, last_error = NULL WHERE id = ?1 AND status = 'failed'",
                params![id],
            )?
        } else {
            conn.execute(
                "UPDATE outbox SET status = 'pending', attempts = 0, last_error = NULL WHERE status = 'failed'",
                [],
            )?
        };
        Ok(n)
    }

    pub fn mark_outbox_sent(&self, outbox_id: i64, external_message_id: Option<&str>) -> Result<()> {
        let conn = self.connect()?;
        let now = utc_now_iso();
        conn.execute(
            "UPDATE outbox SET status = 'sent', attempts = attempts + 1, external_message_id = ?1, sent_at = ?2, last_error = NULL WHERE id = ?3",
            params![external_message_id, now, outbox_id],
        )?;
        Ok(())
    }

    pub fn mark_outbox_failed(&self, outbox_id: i64, error: &str, max_attempts: i64) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let prev: i64 = tx
            .query_row(
                "SELECT attempts FROM outbox WHERE id = ?1",
                params![outbox_id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0);
        let attempts = prev + 1;
        let new_status = if attempts >= max_attempts {
            "failed"
        } else {
            "pending"
        };
        let trunc: String = error.chars().take(500).collect();
        tx.execute(
            "UPDATE outbox SET status = ?1, attempts = ?2, last_error = ?3 WHERE id = ?4",
            params![new_status, attempts, trunc, outbox_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    // --- Runs ---

    pub fn start_run(
        &self,
        role: &str,
        model: &str,
        task_slug: Option<&str>,
        conversation_id: Option<&str>,
        run_id: Option<&str>,
    ) -> Result<String> {
        let conn = self.connect()?;
        let rid = run_id
            .map(str::to_string)
            .unwrap_or_else(|| format!("run-{}", &Uuid::new_v4().simple().to_string()[..10]));
        let now = utc_now_iso();
        conn.execute(
            "INSERT INTO runs(id, role, model, task_slug, conversation_id, status, started_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'running', ?6)",
            params![rid, role, model, task_slug, conversation_id, now],
        )?;
        Ok(rid)
    }

    pub fn attach_run_conversation(&self, run_id: &str, conversation_id: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "UPDATE runs SET conversation_id = ?1 WHERE id = ?2",
            params![conversation_id, run_id],
        )?;
        Ok(())
    }

    pub fn finish_run(&self, run_id: &str, status: &str, summary: &str) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let now = utc_now_iso();
        tx.execute(
            "UPDATE runs SET status = ?1, finished_at = ?2, summary = ?3 WHERE id = ?4",
            params![status, now, summary, run_id],
        )?;
        if status == "done" {
            tx.execute(
                "UPDATE events SET status = 'done', updated_at = ?1 WHERE run_id = ?2 AND status = 'in_progress'",
                params![now, run_id],
            )?;
        } else if matches!(status, "failed" | "timed_out") {
            tx.execute(
                "UPDATE events SET status = 'failed', updated_at = ?1 WHERE run_id = ?2 AND status = 'in_progress'",
                params![now, run_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_runs(&self, status: Option<&str>, role: Option<&str>, limit: usize) -> Result<Vec<Run>> {
        let conn = self.connect()?;
        let mut clauses = Vec::new();
        let mut vals: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(st) = status {
            clauses.push("status = ?");
            vals.push(st.to_string().into());
        }
        if let Some(r) = role {
            clauses.push("role = ?");
            vals.push(r.to_string().into());
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        vals.push((limit as i64).into());
        let sql = format!(
            "SELECT id, role, model, task_slug, conversation_id, status, started_at, finished_at, summary
             FROM runs {where_sql} ORDER BY started_at DESC LIMIT ?"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(vals), row_to_run)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn get_run(&self, run_id: &str) -> Result<Option<Run>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT id, role, model, task_slug, conversation_id, status, started_at, finished_at, summary
                 FROM runs WHERE id = ?1",
                params![run_id],
                row_to_run,
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_runs_for_conversation(&self, conversation_id: &str) -> Result<Vec<Run>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT id, role, model, task_slug, conversation_id, status, started_at, finished_at, summary
             FROM runs WHERE conversation_id = ?1 ORDER BY started_at ASC, id ASC",
        )?;
        let rows = stmt.query_map(params![conversation_id], row_to_run)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_unrecorded_finished_runs(&self, limit: usize) -> Result<Vec<Run>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT r.id, r.role, r.model, r.task_slug, r.conversation_id, r.status, r.started_at, r.finished_at, r.summary
             FROM runs r
             LEFT JOIN run_token_usage u ON u.run_id = r.id
             WHERE r.status != 'running'
               AND r.conversation_id IS NOT NULL
               AND r.conversation_id != ''
               AND (u.run_id IS NULL OR u.llm_steps = 0)
             ORDER BY r.started_at ASC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], row_to_run)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_finished_runs(&self, limit: usize) -> Result<Vec<Run>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT id, role, model, task_slug, conversation_id, status, started_at, finished_at, summary
             FROM runs WHERE status != 'running' ORDER BY started_at ASC LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], row_to_run)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn delete_run_token_usage(&self, run_id: &str) -> Result<bool> {
        let conn = self.connect()?;
        let n = conn.execute(
            "DELETE FROM run_token_usage WHERE run_id = ?1",
            params![run_id],
        )?;
        Ok(n > 0)
    }

    pub fn upsert_run_token_usage(&self, u: &RunTokenUsage) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO run_token_usage(
                run_id, conversation_id, role, model, task_slug, thread_id, day, started_at,
                start_step, end_step, llm_steps, input_tokens, cache_read_tokens, output_tokens, recorded_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
             ON CONFLICT(run_id) DO UPDATE SET
                conversation_id = excluded.conversation_id,
                role = excluded.role,
                model = excluded.model,
                task_slug = excluded.task_slug,
                thread_id = COALESCE(excluded.thread_id, run_token_usage.thread_id),
                day = excluded.day,
                start_step = excluded.start_step,
                end_step = excluded.end_step,
                llm_steps = excluded.llm_steps,
                input_tokens = excluded.input_tokens,
                cache_read_tokens = excluded.cache_read_tokens,
                output_tokens = excluded.output_tokens,
                recorded_at = excluded.recorded_at",
            params![
                u.run_id,
                u.conversation_id,
                u.role,
                u.model,
                u.task_slug,
                u.thread_id,
                u.day,
                u.started_at,
                u.start_step,
                u.end_step,
                u.llm_steps,
                u.input_tokens,
                u.cache_read_tokens,
                u.output_tokens,
                u.recorded_at,
            ],
        )?;
        Ok(())
    }

    pub fn list_run_token_usage(
        &self,
        since_day: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RunTokenUsage>> {
        let conn = self.connect()?;
        let mut out = Vec::new();
        if let Some(day) = since_day {
            let mut stmt = conn.prepare(
                "SELECT run_id, conversation_id, role, model, task_slug, thread_id, day, started_at,
                        start_step, end_step, llm_steps, input_tokens, cache_read_tokens, output_tokens, recorded_at
                 FROM run_token_usage
                 WHERE day >= ?1
                 ORDER BY started_at DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![day, limit as i64], row_to_run_token_usage)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT run_id, conversation_id, role, model, task_slug, thread_id, day, started_at,
                        start_step, end_step, llm_steps, input_tokens, cache_read_tokens, output_tokens, recorded_at
                 FROM run_token_usage
                 ORDER BY started_at DESC
                 LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], row_to_run_token_usage)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn active_runs(&self, role: Option<&str>) -> Result<Vec<Run>> {
        self.list_runs(Some("running"), role, 100)
    }

    pub fn expire_stale_runs(&self, timeout_sec: i64) -> Result<Vec<String>> {
        let cutoff = format_iso(utc_now() - Duration::seconds(timeout_sec));
        let now = utc_now_iso();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let expired: Vec<String> = {
            let mut stmt =
                tx.prepare("SELECT id FROM runs WHERE status = 'running' AND started_at <= ?1")?;
            let rows = stmt.query_map(params![cutoff], |r| r.get::<_, String>(0))?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };
        for rid in &expired {
            tx.execute(
                "UPDATE runs SET status = 'timed_out', finished_at = ?1, summary = 'expired by daemon timeout' WHERE id = ?2",
                params![now, rid],
            )?;
            tx.execute(
                "UPDATE events SET status = 'done', updated_at = ?1 WHERE run_id = ?2 AND status = 'in_progress'",
                params![now, rid],
            )?;
        }
        tx.commit()?;
        Ok(expired)
    }

    // --- Topic FTS5 ---

    pub fn rebuild_topic_fts(&self, entries: &[(String, String, String)]) -> Result<()> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM topic_fts", [])?;
        {
            let mut stmt =
                tx.prepare("INSERT INTO topic_fts(path, description, entities) VALUES (?1, ?2, ?3)")?;
            for (path, desc, ent) in entries {
                stmt.execute(params![path, desc, ent])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn search_topics_fts(&self, query: &str, limit: usize) -> Result<Vec<TopicHit>> {
        let tokens = fts_tokens(query);
        if tokens.is_empty() {
            return Ok(Vec::new());
        }
        let fts_query = tokens
            .iter()
            .take(12)
            .map(|t| format!("\"{t}\"*"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT path, description, entities, bm25(topic_fts) AS score
             FROM topic_fts WHERE topic_fts MATCH ?1 ORDER BY score ASC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![fts_query, limit as i64], |r| {
            Ok(TopicHit {
                path: r.get(0)?,
                description: r.get(1)?,
                entities: r.get(2)?,
                score: r.get(3)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // --- Action Ledger ---

    pub fn normalize_ledger_id(raw: &str) -> String {
        let s = raw.trim().to_uppercase();
        let num = s
            .strip_prefix("L-")
            .or_else(|| s.strip_prefix('L'))
            .unwrap_or(&s);
        if !num.is_empty() && num.chars().all(|c| c.is_ascii_digit()) {
            if let Ok(n) = num.parse::<u64>() {
                return format!("L-{n:03}");
            }
        }
        s
    }

    fn next_ledger_id(tx: &Connection, now_iso: &str) -> Result<String> {
        let seq: u64 = tx
            .query_row("SELECT value FROM kv WHERE key = 'ledger_seq'", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()?
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
            + 1;
        tx.execute(
            "INSERT INTO kv(key, value, updated_at) VALUES ('ledger_seq', ?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            params![seq.to_string(), now_iso],
        )?;
        Ok(format!("L-{seq:03}"))
    }

    #[allow(clippy::too_many_arguments)]
    fn log_ledger_history(
        tx: &Connection,
        item_id: &str,
        changed_at: &str,
        event_type: &str,
        old_value: Option<&str>,
        new_value: Option<&str>,
        reason: &str,
        actor: &str,
    ) -> Result<()> {
        tx.execute(
            "INSERT INTO ledger_history(item_id, changed_at, event_type, old_value, new_value, reason, actor)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![item_id, changed_at, event_type, old_value, new_value, reason, actor],
        )?;
        Ok(())
    }

    pub fn get_ledger_item(&self, item_id: &str) -> Result<Option<LedgerItem>> {
        let norm = Self::normalize_ledger_id(item_id);
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
                 FROM ledger_items WHERE id = ?1",
                params![norm],
                row_to_ledger_item,
            )
            .optional()?;
        Ok(row)
    }

    pub fn upsert_ledger_item(&self, item: &NewLedgerItem<'_>) -> Result<(LedgerItem, bool)> {
        if !(0..=3).contains(&item.priority) {
            bail!("Priority must be 0..3, got {}", item.priority);
        }
        if !matches!(
            item.status,
            "open" | "in_progress" | "waiting" | "snoozed" | "done" | "dismissed"
        ) {
            bail!("Invalid ledger status '{}'", item.status);
        }

        let now = utc_now_iso();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        let existing: Option<LedgerItem> = if let Some(sref) = item.source_ref.filter(|s| !s.is_empty()) {
            tx.query_row(
                "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
                 FROM ledger_items WHERE source = ?1 AND source_ref = ?2",
                params![item.source, sref],
                row_to_ledger_item,
            )
            .optional()?
        } else {
            None
        };

        if let Some(ex) = existing {
            let lid = ex.id.clone();
            let clean_title = item.title.trim();
            let clean_details = item.details.trim();
            let clean_waiting = item.waiting_on.trim();
            let clean_due = item.due_at.filter(|s| !s.is_empty());

            let mut changes: Vec<(&str, String, String)> = Vec::new();
            if ex.status != item.status {
                changes.push(("status_changed", ex.status.clone(), item.status.to_string()));
            }
            if ex.priority != item.priority {
                changes.push((
                    "priority_changed",
                    format!("P{}", ex.priority),
                    format!("P{}", item.priority),
                ));
            }
            if ex.title != clean_title {
                changes.push(("updated", ex.title.clone(), clean_title.to_string()));
            }
            if ex.waiting_on != clean_waiting {
                changes.push((
                    "updated",
                    format!("waiting_on={}", ex.waiting_on),
                    format!("waiting_on={clean_waiting}"),
                ));
            }
            if ex.due_at.as_deref() != clean_due {
                changes.push((
                    "updated",
                    format!("due_at={:?}", ex.due_at),
                    format!("due_at={clean_due:?}"),
                ));
            }

            if !changes.is_empty() || (!clean_details.is_empty() && ex.details != clean_details) {
                let final_details = if clean_details.is_empty() {
                    ex.details.as_str()
                } else {
                    clean_details
                };
                let final_cat = if item.category.trim().is_empty() {
                    ex.category.as_str()
                } else {
                    item.category.trim()
                };
                let final_prov = if item.provenance.trim().is_empty() {
                    ex.provenance.as_str()
                } else {
                    item.provenance.trim()
                };
                let final_due = item.due_at.or(ex.due_at.as_deref());
                let final_snooze = item.snooze_until.or(ex.snooze_until.as_deref());
                tx.execute(
                    "UPDATE ledger_items
                     SET title = ?1, details = ?2, status = ?3, priority = ?4, category = ?5,
                         provenance = ?6, due_at = ?7, snooze_until = ?8, waiting_on = ?9,
                         task_slug = COALESCE(?10, task_slug), updated_at = ?11
                     WHERE id = ?12",
                    params![
                        clean_title,
                        final_details,
                        item.status,
                        item.priority,
                        final_cat,
                        final_prov,
                        final_due,
                        final_snooze,
                        clean_waiting,
                        item.task_slug,
                        now,
                        lid
                    ],
                )?;
                let reason = if item.reason.is_empty() {
                    format!("synced from {}", item.source)
                } else {
                    item.reason.to_string()
                };
                for (ev_type, old_v, new_v) in changes {
                    Self::log_ledger_history(
                        &tx,
                        &lid,
                        &now,
                        ev_type,
                        Some(&old_v),
                        Some(&new_v),
                        &reason,
                        item.actor,
                    )?;
                }
            }
            let updated = tx.query_row(
                "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
                 FROM ledger_items WHERE id = ?1",
                params![lid],
                row_to_ledger_item,
            )?;
            tx.commit()?;
            return Ok((updated, false));
        }

        let lid = Self::next_ledger_id(&tx, &now)?;
        let cat = if item.category.trim().is_empty() {
            "general"
        } else {
            item.category.trim()
        };
        tx.execute(
            "INSERT INTO ledger_items(id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            params![
                lid,
                item.title.trim(),
                item.details.trim(),
                item.status,
                item.priority,
                cat,
                item.source.trim(),
                item.source_ref,
                item.provenance.trim(),
                item.due_at.filter(|s| !s.is_empty()),
                item.snooze_until.filter(|s| !s.is_empty()),
                item.waiting_on.trim(),
                item.task_slug.filter(|s| !s.is_empty()),
                now,
                now
            ],
        )?;
        let reason = if item.reason.is_empty() {
            format!("ingested from {}", item.source)
        } else {
            item.reason.to_string()
        };
        Self::log_ledger_history(
            &tx,
            &lid,
            &now,
            "created",
            None,
            Some(&format!("status={}, priority=P{}", item.status, item.priority)),
            &reason,
            item.actor,
        )?;
        let created = tx.query_row(
            "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
             FROM ledger_items WHERE id = ?1",
            params![lid],
            row_to_ledger_item,
        )?;
        tx.commit()?;
        Ok((created, true))
    }

    pub fn update_ledger_item(&self, item_id: &str, upd: &LedgerUpdate<'_>) -> Result<LedgerItem> {
        let norm = Self::normalize_ledger_id(item_id);
        let now = utc_now_iso();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        let ex: LedgerItem = tx
            .query_row(
                "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
                 FROM ledger_items WHERE id = ?1",
                params![norm],
                row_to_ledger_item,
            )
            .optional()?
            .ok_or_else(|| anyhow::anyhow!("Ledger item not found: {norm}"))?;

        let new_status = upd.status.unwrap_or(&ex.status);
        if !matches!(
            new_status,
            "open" | "in_progress" | "waiting" | "snoozed" | "done" | "dismissed"
        ) {
            bail!("Invalid ledger status '{new_status}'");
        }
        let new_prio = upd.priority.unwrap_or(ex.priority);
        if !(0..=3).contains(&new_prio) {
            bail!("Priority must be 0..3, got {new_prio}");
        }
        let new_title = upd.title.map(str::trim).unwrap_or(&ex.title);
        let new_details = upd.details.map(str::trim).unwrap_or(&ex.details);
        let new_cat = upd.category.map(str::trim).unwrap_or(&ex.category);
        let new_due = match upd.due_at {
            Some("") => None,
            Some(s) => Some(s),
            None => ex.due_at.as_deref(),
        };
        let mut new_snooze = match upd.snooze_until {
            Some("") => None,
            Some(s) => Some(s),
            None => ex.snooze_until.as_deref(),
        };
        let mut new_waiting = upd.waiting_on.map(str::trim).unwrap_or(&ex.waiting_on);
        let new_task = match upd.task_slug {
            Some("") => None,
            Some(s) => Some(s),
            None => ex.task_slug.as_deref(),
        };
        if matches!(new_status, "done" | "dismissed") {
            new_snooze = None;
            new_waiting = "";
        }

        tx.execute(
            "UPDATE ledger_items
             SET title = ?1, details = ?2, status = ?3, priority = ?4, category = ?5,
                 due_at = ?6, snooze_until = ?7, waiting_on = ?8, task_slug = ?9, updated_at = ?10
             WHERE id = ?11",
            params![
                new_title,
                new_details,
                new_status,
                new_prio,
                new_cat,
                new_due,
                new_snooze,
                new_waiting,
                new_task,
                now,
                norm
            ],
        )?;

        let actor = if upd.actor.is_empty() { "baldric" } else { upd.actor };
        if ex.status != new_status {
            let ev_type = if new_status == "snoozed" {
                "snoozed"
            } else {
                "status_changed"
            };
            let new_val = if new_status == "snoozed" {
                if let Some(sn) = new_snooze {
                    format!("{new_status} until {sn}")
                } else {
                    new_status.to_string()
                }
            } else {
                new_status.to_string()
            };
            Self::log_ledger_history(
                &tx,
                &norm,
                &now,
                ev_type,
                Some(&ex.status),
                Some(&new_val),
                upd.reason,
                actor,
            )?;
        }
        if ex.priority != new_prio {
            Self::log_ledger_history(
                &tx,
                &norm,
                &now,
                "priority_changed",
                Some(&format!("P{}", ex.priority)),
                Some(&format!("P{new_prio}")),
                upd.reason,
                actor,
            )?;
        }
        if ex.status == new_status && ex.priority == new_prio && !upd.reason.is_empty() {
            Self::log_ledger_history(
                &tx,
                &norm,
                &now,
                "updated",
                None,
                Some(new_title),
                upd.reason,
                actor,
            )?;
        }

        let updated = tx.query_row(
            "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
             FROM ledger_items WHERE id = ?1",
            params![norm],
            row_to_ledger_item,
        )?;
        tx.commit()?;
        Ok(updated)
    }

    pub fn list_ledger_items(
        &self,
        statuses: Option<&[&str]>,
        include_all: bool,
        limit: usize,
    ) -> Result<Vec<LedgerItem>> {
        let conn = self.connect()?;
        let mut out = Vec::new();
        if include_all || statuses.map(|s| s.is_empty()).unwrap_or(true) {
            let mut stmt = conn.prepare(
                "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
                 FROM ledger_items
                 ORDER BY
                     CASE status WHEN 'open' THEN 0 WHEN 'in_progress' THEN 1 WHEN 'waiting' THEN 2 WHEN 'snoozed' THEN 3 WHEN 'done' THEN 4 ELSE 5 END,
                     priority ASC,
                     CASE WHEN due_at IS NULL OR due_at = '' THEN 1 ELSE 0 END,
                     due_at ASC, id ASC
                 LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], row_to_ledger_item)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let sts = statuses.unwrap();
            let ph = placeholders(sts.len());
            let sql = format!(
                "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
                 FROM ledger_items
                 WHERE status IN ({ph})
                 ORDER BY priority ASC, CASE WHEN due_at IS NULL OR due_at = '' THEN 1 ELSE 0 END, due_at ASC, id ASC
                 LIMIT ?"
            );
            let mut vals: Vec<rusqlite::types::Value> = sts
                .iter()
                .map(|s| rusqlite::types::Value::from((*s).to_string()))
                .collect();
            vals.push((limit as i64).into());
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(rusqlite::params_from_iter(vals), row_to_ledger_item)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn get_ledger_history(
        &self,
        item_id: Option<&str>,
        since_iso: Option<&str>,
        limit: usize,
    ) -> Result<Vec<LedgerHistoryEntry>> {
        let conn = self.connect()?;
        let mut clauses = Vec::new();
        let mut vals: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(id) = item_id {
            clauses.push("item_id = ?");
            vals.push(Self::normalize_ledger_id(id).into());
        }
        if let Some(since) = since_iso {
            clauses.push("changed_at > ?");
            vals.push(since.to_string().into());
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        vals.push((limit as i64).into());
        let sql = format!(
            "SELECT id, item_id, changed_at, event_type, old_value, new_value, reason, actor
             FROM ledger_history {where_sql} ORDER BY id DESC LIMIT ?"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(vals), |r| {
            Ok(LedgerHistoryEntry {
                id: r.get(0)?,
                item_id: r.get(1)?,
                changed_at: r.get(2)?,
                event_type: r.get(3)?,
                old_value: r.get(4)?,
                new_value: r.get(5)?,
                reason: r.get(6)?,
                actor: r.get(7)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn wake_expired_snoozes(&self, now_utc: Option<DateTime<Utc>>) -> Result<Vec<String>> {
        let ref_iso = format_iso(now_utc.unwrap_or_else(utc_now));
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let ids: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT id FROM ledger_items WHERE status = 'snoozed' AND snooze_until IS NOT NULL AND snooze_until <= ?1",
            )?;
            let rows = stmt.query_map(params![ref_iso], |r| r.get::<_, String>(0))?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };
        for lid in &ids {
            tx.execute(
                "UPDATE ledger_items SET status = 'open', snooze_until = NULL, updated_at = ?1 WHERE id = ?2",
                params![ref_iso, lid],
            )?;
            Self::log_ledger_history(
                &tx,
                lid,
                &ref_iso,
                "reopened",
                Some("snoozed"),
                Some("open"),
                "snooze expired",
                "ingest",
            )?;
        }
        tx.commit()?;
        Ok(ids)
    }

    pub fn escalate_overdue_items(&self, now_utc: Option<DateTime<Utc>>) -> Result<Vec<String>> {
        let ref_dt = now_utc.unwrap_or_else(utc_now);
        let ref_iso = format_iso(ref_dt);
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let rows_data: Vec<(String, i64, String)> = {
            let mut stmt = tx.prepare(
                "SELECT id, priority, due_at FROM ledger_items
                 WHERE status IN ('open', 'in_progress', 'waiting') AND due_at IS NOT NULL AND due_at != ''",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };

        let mut escalated = Vec::new();
        for (lid, old_p, due_str) in rows_data {
            let Ok(due_dt) = parse_iso(&due_str) else {
                continue;
            };
            if due_dt > ref_dt {
                continue;
            }
            let target_p = if (ref_dt - due_dt) >= Duration::hours(24) {
                0
            } else {
                old_p.min(1)
            };
            if target_p < old_p {
                tx.execute(
                    "UPDATE ledger_items SET priority = ?1, updated_at = ?2 WHERE id = ?3",
                    params![target_p, ref_iso, lid],
                )?;
                Self::log_ledger_history(
                    &tx,
                    &lid,
                    &ref_iso,
                    "priority_changed",
                    Some(&format!("P{old_p}")),
                    Some(&format!("P{target_p}")),
                    &format!("overdue (due_at={due_str})"),
                    "ingest",
                )?;
                escalated.push(lid);
            }
        }
        tx.commit()?;
        Ok(escalated)
    }

    pub fn mark_ledger_surfaced(&self, item_ids: &[String], actor: &str) -> Result<Vec<String>> {
        let now = utc_now_iso();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let mut marked = Vec::new();
        for raw_id in item_ids {
            let lid = Self::normalize_ledger_id(raw_id);
            let prev: Option<i64> = tx
                .query_row(
                    "SELECT surface_count FROM ledger_items WHERE id = ?1",
                    params![lid],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(cnt) = prev {
                let new_cnt = cnt + 1;
                tx.execute(
                    "UPDATE ledger_items SET last_surfaced_at = ?1, surface_count = ?2 WHERE id = ?3",
                    params![now, new_cnt, lid],
                )?;
                Self::log_ledger_history(
                    &tx,
                    &lid,
                    &now,
                    "surfaced",
                    None,
                    Some(&format!("count={new_cnt}")),
                    "included in brief",
                    actor,
                )?;
                marked.push(lid);
            }
        }
        tx.commit()?;
        Ok(marked)
    }

    // --- Conversation Watermarks ---

    pub fn get_conversation_watermark(&self, cid: &str) -> Result<Option<ConversationWatermark>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT conversation_id, title, project_id, last_seen_update_time, last_ingested_step, last_ingested_at, status
                 FROM conversation_watermarks WHERE conversation_id = ?1",
                params![cid],
                row_to_conv_wm,
            )
            .optional()?;
        Ok(row)
    }

    pub fn upsert_conversation_watermark(
        &self,
        cid: &str,
        title: &str,
        project_id: &str,
        last_seen_update_time: &str,
        last_ingested_step: i64,
        status: &str,
    ) -> Result<()> {
        let conn = self.connect()?;
        let now = utc_now_iso();
        conn.execute(
            "INSERT INTO conversation_watermarks(conversation_id, title, project_id, last_seen_update_time, last_ingested_step, last_ingested_at, status)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(conversation_id) DO UPDATE SET
                 title = CASE WHEN excluded.title != '' THEN excluded.title ELSE conversation_watermarks.title END,
                 project_id = CASE WHEN excluded.project_id != '' THEN excluded.project_id ELSE conversation_watermarks.project_id END,
                 last_seen_update_time = excluded.last_seen_update_time,
                 last_ingested_step = MAX(conversation_watermarks.last_ingested_step, excluded.last_ingested_step),
                 last_ingested_at = excluded.last_ingested_at,
                 status = excluded.status",
            params![cid, title, project_id, last_seen_update_time, last_ingested_step, now, status],
        )?;
        Ok(())
    }

    pub fn decay_old_conversations(
        &self,
        decay_days: i64,
        now_utc: Option<DateTime<Utc>>,
    ) -> Result<Vec<String>> {
        let cutoff = format_iso(now_utc.unwrap_or_else(utc_now) - Duration::days(decay_days));
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let ids: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT conversation_id FROM conversation_watermarks WHERE status = 'active' AND last_seen_update_time < ?1",
            )?;
            let rows = stmt.query_map(params![cutoff], |r| r.get(0))?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };
        for cid in &ids {
            tx.execute(
                "UPDATE conversation_watermarks SET status = 'decayed' WHERE conversation_id = ?1",
                params![cid],
            )?;
        }
        tx.commit()?;
        Ok(ids)
    }

    // --- Tracked Project State ---

    pub fn get_project_state(&self, name: &str) -> Result<Option<ProjectState>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT name, path, status, summary, current_state, leftovers, last_activity_at, last_conv_id, last_conv_title, updated_at
                 FROM project_state WHERE name = ?1",
                params![name.trim()],
                row_to_project_state,
            )
            .optional()?;
        Ok(row)
    }

    pub fn upsert_project_state(&self, upd: &ProjectStateUpdate<'_>) -> Result<ProjectState> {
        if let Some(st) = upd.status {
            if !matches!(st, "active" | "paused" | "parked" | "done") {
                bail!("Invalid project status '{st}'");
            }
        }
        let clean_name = upd.name.trim();
        let now = utc_now_iso();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        let existing: Option<ProjectState> = tx
            .query_row(
                "SELECT name, path, status, summary, current_state, leftovers, last_activity_at, last_conv_id, last_conv_title, updated_at
                 FROM project_state WHERE name = ?1",
                params![clean_name],
                row_to_project_state,
            )
            .optional()?;

        if let Some(ex) = existing {
            let mut new_status = upd.status.unwrap_or(&ex.status).to_string();
            let mut new_act = ex.last_activity_at.clone();
            if let Some(act) = upd.last_activity_at {
                if act > new_act.as_str() {
                    new_act = act.to_string();
                    if upd.status.is_none() && ex.status == "paused" {
                        new_status = "active".into();
                    }
                }
            }
            let new_path = upd
                .path
                .filter(|s| !s.is_empty())
                .map(str::trim)
                .unwrap_or(&ex.path);
            let new_summary = upd
                .summary
                .filter(|s| !s.is_empty())
                .map(str::trim)
                .unwrap_or(&ex.summary);
            let new_state = upd.current_state.map(str::trim).unwrap_or(&ex.current_state);
            let new_leftovers = upd.leftovers.map(str::trim).unwrap_or(&ex.leftovers);
            let new_cid = upd
                .last_conv_id
                .filter(|s| !s.is_empty())
                .map(str::trim)
                .unwrap_or(&ex.last_conv_id);
            let new_ctitle = upd
                .last_conv_title
                .filter(|s| !s.is_empty())
                .map(str::trim)
                .unwrap_or(&ex.last_conv_title);

            tx.execute(
                "UPDATE project_state
                 SET path = ?1, status = ?2, summary = ?3, current_state = ?4, leftovers = ?5,
                     last_activity_at = ?6, last_conv_id = ?7, last_conv_title = ?8, updated_at = ?9
                 WHERE name = ?10",
                params![
                    new_path,
                    new_status,
                    new_summary,
                    new_state,
                    new_leftovers,
                    new_act,
                    new_cid,
                    new_ctitle,
                    now,
                    clean_name
                ],
            )?;
        } else {
            tx.execute(
                "INSERT INTO project_state(name, path, status, summary, current_state, leftovers, last_activity_at, last_conv_id, last_conv_title, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    clean_name,
                    upd.path.unwrap_or("").trim(),
                    upd.status.unwrap_or("active"),
                    upd.summary.unwrap_or("").trim(),
                    upd.current_state.unwrap_or("").trim(),
                    upd.leftovers.unwrap_or("").trim(),
                    upd.last_activity_at.unwrap_or(&now).trim(),
                    upd.last_conv_id.unwrap_or("").trim(),
                    upd.last_conv_title.unwrap_or("").trim(),
                    now
                ],
            )?;
        }

        let row = tx.query_row(
            "SELECT name, path, status, summary, current_state, leftovers, last_activity_at, last_conv_id, last_conv_title, updated_at
             FROM project_state WHERE name = ?1",
            params![clean_name],
            row_to_project_state,
        )?;
        tx.commit()?;
        Ok(row)
    }

    pub fn decay_stale_projects(
        &self,
        decay_days: i64,
        now_utc: Option<DateTime<Utc>>,
    ) -> Result<Vec<String>> {
        let ref_dt = now_utc.unwrap_or_else(utc_now);
        let cutoff = format_iso(ref_dt - Duration::days(decay_days));
        let now_iso = format_iso(ref_dt);
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let names: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT name FROM project_state WHERE status = 'active' AND last_activity_at < ?1",
            )?;
            let rows = stmt.query_map(params![cutoff], |r| r.get(0))?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };
        for nm in &names {
            tx.execute(
                "UPDATE project_state SET status = 'paused', updated_at = ?1 WHERE name = ?2",
                params![now_iso, nm],
            )?;
        }
        tx.commit()?;
        Ok(names)
    }

    pub fn list_project_states(
        &self,
        statuses: Option<&[&str]>,
        include_all: bool,
        limit: usize,
    ) -> Result<Vec<ProjectState>> {
        let conn = self.connect()?;
        let mut out = Vec::new();
        if include_all || statuses.map(|s| s.is_empty()).unwrap_or(true) {
            let mut stmt = conn.prepare(
                "SELECT name, path, status, summary, current_state, leftovers, last_activity_at, last_conv_id, last_conv_title, updated_at
                 FROM project_state
                 ORDER BY CASE status WHEN 'active' THEN 0 WHEN 'paused' THEN 1 WHEN 'parked' THEN 2 ELSE 3 END, last_activity_at DESC
                 LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], row_to_project_state)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let sts = statuses.unwrap();
            let ph = placeholders(sts.len());
            let sql = format!(
                "SELECT name, path, status, summary, current_state, leftovers, last_activity_at, last_conv_id, last_conv_title, updated_at
                 FROM project_state
                 WHERE status IN ({ph})
                 ORDER BY CASE status WHEN 'active' THEN 0 WHEN 'paused' THEN 1 ELSE 2 END, last_activity_at DESC
                 LIMIT ?"
            );
            let mut vals: Vec<rusqlite::types::Value> = sts
                .iter()
                .map(|s| rusqlite::types::Value::from((*s).to_string()))
                .collect();
            vals.push((limit as i64).into());
            let mut stmt = conn.prepare(&sql)?;
            let rows = stmt.query_map(rusqlite::params_from_iter(vals), row_to_project_state)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    // --- Mail Cache + FTS5 ---

    #[allow(clippy::too_many_arguments)]
    pub fn upsert_mail_cache(
        &self,
        account: &str,
        mailbox: &str,
        uid: i64,
        message_id: &str,
        sender: &str,
        subject: &str,
        date_iso: &str,
        snippet: &str,
        body: &str,
    ) -> Result<()> {
        let now = utc_now_iso();
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO mail_cache(account, mailbox, uid, message_id, sender, subject, date_iso, snippet, body, fetched_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(account, mailbox, uid) DO UPDATE SET
                 message_id = excluded.message_id,
                 sender = excluded.sender,
                 subject = excluded.subject,
                 date_iso = excluded.date_iso,
                 snippet = excluded.snippet,
                 body = excluded.body,
                 fetched_at = excluded.fetched_at",
            params![account, mailbox, uid, message_id, sender, subject, date_iso, snippet, body, now],
        )?;
        tx.execute(
            "DELETE FROM mail_fts WHERE account = ?1 AND mailbox = ?2 AND uid = ?3",
            params![account, mailbox, uid],
        )?;
        let fts_body = if body.is_empty() { snippet } else { body };
        tx.execute(
            "INSERT INTO mail_fts(account, mailbox, uid, sender, subject, body) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![account, mailbox, uid, sender, subject, fts_body],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn get_cached_mail(
        &self,
        account: &str,
        mailbox: &str,
        uid: i64,
    ) -> Result<Option<CachedMail>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT account, mailbox, uid, message_id, sender, subject, date_iso, snippet, body, fetched_at
                 FROM mail_cache WHERE account = ?1 AND mailbox = ?2 AND uid = ?3",
                params![account, mailbox, uid],
                row_to_cached_mail,
            )
            .optional()?;
        Ok(row)
    }

    pub fn search_cached_mail(
        &self,
        query: &str,
        account: Option<&str>,
        limit: usize,
    ) -> Result<Vec<CachedMail>> {
        let tokens = fts_tokens(query);
        let conn = self.connect()?;
        let mut out = Vec::new();
        if tokens.is_empty() {
            if let Some(acc) = account {
                let mut stmt = conn.prepare(
                    "SELECT account, mailbox, uid, message_id, sender, subject, date_iso, snippet, '' AS body, fetched_at
                     FROM mail_cache WHERE account = ?1 ORDER BY date_iso DESC, uid DESC LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![acc, limit as i64], row_to_cached_mail)?;
                for r in rows {
                    out.push(r?);
                }
            } else {
                let mut stmt = conn.prepare(
                    "SELECT account, mailbox, uid, message_id, sender, subject, date_iso, snippet, '' AS body, fetched_at
                     FROM mail_cache ORDER BY date_iso DESC, uid DESC LIMIT ?1",
                )?;
                let rows = stmt.query_map(params![limit as i64], row_to_cached_mail)?;
                for r in rows {
                    out.push(r?);
                }
            }
            return Ok(out);
        }

        let fts_q = tokens
            .iter()
            .take(8)
            .map(|t| format!("\"{t}\"*"))
            .collect::<Vec<_>>()
            .join(" AND ");

        if let Some(acc) = account {
            let mut stmt = conn.prepare(
                "SELECT m.account, m.mailbox, m.uid, m.message_id, m.sender, m.subject, m.date_iso, m.snippet, '' AS body, m.fetched_at
                 FROM mail_fts f
                 JOIN mail_cache m ON m.account = f.account AND m.mailbox = f.mailbox AND m.uid = f.uid
                 WHERE mail_fts MATCH ?1 AND m.account = ?2
                 ORDER BY bm25(mail_fts) ASC, m.date_iso DESC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![fts_q, acc, limit as i64], row_to_cached_mail)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT m.account, m.mailbox, m.uid, m.message_id, m.sender, m.subject, m.date_iso, m.snippet, '' AS body, m.fetched_at
                 FROM mail_fts f
                 JOIN mail_cache m ON m.account = f.account AND m.mailbox = f.mailbox AND m.uid = f.uid
                 WHERE mail_fts MATCH ?1
                 ORDER BY bm25(mail_fts) ASC, m.date_iso DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![fts_q, limit as i64], row_to_cached_mail)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn prune_mail_cache(&self, keep_latest: usize) -> Result<usize> {
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;
        let doomed: Vec<(String, String, i64)> = {
            let mut stmt = tx.prepare(
                "SELECT account, mailbox, uid FROM mail_cache ORDER BY date_iso DESC, uid DESC LIMIT -1 OFFSET ?1",
            )?;
            let rows = stmt.query_map(params![keep_latest as i64], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?;
            let mut acc = Vec::new();
            for r in rows {
                acc.push(r?);
            }
            acc
        };
        for (acc, mb, uid) in &doomed {
            tx.execute(
                "DELETE FROM mail_cache WHERE account = ?1 AND mailbox = ?2 AND uid = ?3",
                params![acc, mb, uid],
            )?;
            tx.execute(
                "DELETE FROM mail_fts WHERE account = ?1 AND mailbox = ?2 AND uid = ?3",
                params![acc, mb, uid],
            )?;
        }
        tx.commit()?;
        Ok(doomed.len())
    }

    // --- Surface-Agnostic Chat Routes (Telegram & Discord Spaces/Threads) ---

    #[allow(clippy::too_many_arguments)]
    pub fn upsert_chat_route(
        &self,
        route: &crate::route::RouteId,
        parent_id: &str,
        title: &str,
        kind: &str,
        repo_name: &str,
        topic_slug: &str,
        project_id: &str,
        conversation_id: &str,
        model_override: &str,
    ) -> Result<ChatRoute> {
        let now = utc_now_iso();
        let route_id = route.canonical();
        let surface = route.surface().as_str();
        let channel_id = route.channel_id();
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO chat_routes(
                route_id, surface, channel_id, parent_id, title, kind,
                repo_name, topic_slug, project_id, conversation_id, model_override,
                created_at, updated_at
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
             ON CONFLICT(route_id) DO UPDATE SET
                 parent_id = CASE WHEN excluded.parent_id != '' THEN excluded.parent_id ELSE chat_routes.parent_id END,
                 title = CASE WHEN excluded.title != '' THEN excluded.title ELSE chat_routes.title END,
                 kind = excluded.kind,
                 repo_name = excluded.repo_name,
                 topic_slug = excluded.topic_slug,
                 project_id = CASE WHEN excluded.project_id != '' THEN excluded.project_id ELSE chat_routes.project_id END,
                 conversation_id = CASE WHEN excluded.conversation_id != '' THEN excluded.conversation_id ELSE chat_routes.conversation_id END,
                 model_override = CASE WHEN excluded.model_override != '' THEN excluded.model_override ELSE chat_routes.model_override END,
                 updated_at = excluded.updated_at",
            params![
                route_id,
                surface,
                channel_id,
                parent_id,
                title,
                kind,
                repo_name,
                topic_slug,
                project_id,
                conversation_id,
                model_override,
                now,
                now
            ],
        )?;
        // Mirror Telegram forum threads into legacy telegram_threads for backward compatibility
        if let Some(tid) = route.telegram_thread_id() {
            let _ = conn.execute(
                "INSERT INTO telegram_threads(thread_id, title, kind, repo_name, topic_slug, project_id, conversation_id, model_override, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(thread_id) DO UPDATE SET
                     title = CASE WHEN excluded.title != '' THEN excluded.title ELSE telegram_threads.title END,
                     kind = excluded.kind,
                     repo_name = excluded.repo_name,
                     topic_slug = excluded.topic_slug,
                     project_id = CASE WHEN excluded.project_id != '' THEN excluded.project_id ELSE telegram_threads.project_id END,
                     conversation_id = CASE WHEN excluded.conversation_id != '' THEN excluded.conversation_id ELSE telegram_threads.conversation_id END,
                     model_override = CASE WHEN excluded.model_override != '' THEN excluded.model_override ELSE telegram_threads.model_override END,
                     updated_at = excluded.updated_at",
                params![tid, title, kind, repo_name, topic_slug, project_id, conversation_id, model_override, now, now],
            );
        }
        Ok(self.get_chat_route(&route_id)?.unwrap())
    }

    pub fn get_chat_route(&self, route_id: &str) -> Result<Option<ChatRoute>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT route_id, surface, channel_id, parent_id, title, kind, repo_name, topic_slug,
                        active_task_slug, project_id, conversation_id, model_override, last_message_id,
                        created_at, updated_at
                 FROM chat_routes WHERE route_id = ?1",
                params![route_id],
                row_to_chat_route,
            )
            .optional()?;
        Ok(row)
    }

    /// Resolve effective route for an incoming message:
    /// 1) Direct route entry in `chat_routes` (if present and bound or has active_task_slug).
    /// 2) If missing (or unbound `general`), inherit `kind`/`topic_slug`/`repo_name`/`project_id`/`model_override`
    ///    from `parent_route` (e.g. Discord Forum/Text channel -> child Thread).
    pub fn resolve_effective_chat_route(
        &self,
        route: &crate::route::RouteId,
        parent_route: Option<&crate::route::RouteId>,
        thread_title: Option<&str>,
    ) -> Result<Option<ChatRoute>> {
        let direct = self.get_chat_route(&route.canonical())?;
        let parent = match parent_route {
            Some(pr) => self.get_chat_route(&pr.canonical())?,
            None => None,
        };
        match (direct, parent) {
            (Some(mut d), Some(p)) if d.kind == "general" && p.kind != "general" => {
                // Inherit parent Space binding while preserving thread's own active_task_slug/title/conversation_id
                d.parent_id = p.channel_id.clone();
                d.kind = p.kind;
                d.repo_name = p.repo_name;
                d.topic_slug = p.topic_slug;
                if d.project_id.is_empty() {
                    d.project_id = p.project_id;
                }
                if d.model_override.is_empty() {
                    d.model_override = p.model_override;
                }
                if d.title.is_empty() {
                    if let Some(t) = thread_title.filter(|s| !s.trim().is_empty()) {
                        d.title = t.trim().to_string();
                    }
                }
                Ok(Some(d))
            }
            (Some(mut d), _) => {
                if d.title.is_empty() {
                    if let Some(t) = thread_title.filter(|s| !s.trim().is_empty()) {
                        d.title = t.trim().to_string();
                    }
                }
                Ok(Some(d))
            }
            (None, Some(p)) if p.kind != "general" => {
                // Materialize child route inheriting from bound parent Space
                let title = thread_title
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&p.title);
                let created = self.upsert_chat_route(
                    route,
                    &p.channel_id,
                    title,
                    &p.kind,
                    &p.repo_name,
                    &p.topic_slug,
                    &p.project_id,
                    "",
                    &p.model_override,
                )?;
                Ok(Some(created))
            }
            (None, _) => Ok(None),
        }
    }

    pub fn list_chat_routes(&self, surface: Option<&str>) -> Result<Vec<ChatRoute>> {
        let conn = self.connect()?;
        let mut out = Vec::new();
        if let Some(surf) = surface {
            let mut stmt = conn.prepare(
                "SELECT route_id, surface, channel_id, parent_id, title, kind, repo_name, topic_slug,
                        active_task_slug, project_id, conversation_id, model_override, last_message_id,
                        created_at, updated_at
                 FROM chat_routes WHERE surface = ?1 ORDER BY updated_at DESC",
            )?;
            let rows = stmt.query_map(params![surf], row_to_chat_route)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT route_id, surface, channel_id, parent_id, title, kind, repo_name, topic_slug,
                        active_task_slug, project_id, conversation_id, model_override, last_message_id,
                        created_at, updated_at
                 FROM chat_routes ORDER BY updated_at DESC",
            )?;
            let rows = stmt.query_map([], row_to_chat_route)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn delete_chat_route(&self, route: &crate::route::RouteId) -> Result<bool> {
        let conn = self.connect()?;
        let n = conn.execute(
            "DELETE FROM chat_routes WHERE route_id = ?1",
            params![route.canonical()],
        )?;
        if let Some(tid) = route.telegram_thread_id() {
            let _ = conn.execute(
                "DELETE FROM telegram_threads WHERE thread_id = ?1",
                params![tid],
            );
        }
        Ok(n > 0)
    }

    pub fn set_chat_route_active_task(
        &self,
        route: &crate::route::RouteId,
        task_slug: &str,
    ) -> Result<()> {
        let now = utc_now_iso();
        let route_id = route.canonical();
        let surface = route.surface().as_str();
        let channel_id = route.channel_id();
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO chat_routes(
                route_id, surface, channel_id, parent_id, title, kind,
                repo_name, topic_slug, active_task_slug, project_id,
                conversation_id, model_override, last_message_id, created_at, updated_at
             )
             VALUES (?1, ?2, ?3, '', '', 'general', '', '', ?4, '', '', '', '', ?5, ?6)
             ON CONFLICT(route_id) DO UPDATE SET
                 active_task_slug = excluded.active_task_slug,
                 updated_at = excluded.updated_at",
            params![route_id, surface, channel_id, task_slug, now, now],
        )?;
        if let Some(tid) = route.telegram_thread_id() {
            let _ = self.set_telegram_thread_active_task(tid, task_slug);
        }
        Ok(())
    }

    pub fn clear_chat_route_active_task(&self, route: &crate::route::RouteId) -> Result<bool> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        let n = conn.execute(
            "UPDATE chat_routes SET active_task_slug = '', updated_at = ?1 WHERE route_id = ?2 AND active_task_slug != ''",
            params![now, route.canonical()],
        )?;
        if let Some(tid) = route.telegram_thread_id() {
            let _ = self.clear_telegram_thread_active_task(tid);
        }
        Ok(n > 0)
    }

    pub fn clear_chat_route_conversation(&self, route: &crate::route::RouteId) -> Result<bool> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        let n = conn.execute(
            "UPDATE chat_routes SET conversation_id = '', updated_at = ?1 WHERE route_id = ?2",
            params![now, route.canonical()],
        )?;
        if let Some(tid) = route.telegram_thread_id() {
            let _ = self.clear_telegram_thread_conversation(tid);
        }
        Ok(n > 0)
    }

    pub fn update_chat_route_title(
        &self,
        route: &crate::route::RouteId,
        title: &str,
    ) -> Result<bool> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        let n = conn.execute(
            "UPDATE chat_routes SET title = ?1, updated_at = ?2 WHERE route_id = ?3",
            params![title, now, route.canonical()],
        )?;
        if let Some(tid) = route.telegram_thread_id() {
            let _ = conn.execute(
                "UPDATE telegram_threads SET title = ?1, updated_at = ?2 WHERE thread_id = ?3",
                params![title, now, tid],
            );
        }
        Ok(n > 0)
    }

    pub fn update_chat_route_last_message_id(
        &self,
        route: &crate::route::RouteId,
        last_message_id: &str,
    ) -> Result<()> {
        if last_message_id.trim().is_empty() {
            return Ok(());
        }
        let now = utc_now_iso();
        let conn = self.connect()?;
        conn.execute(
            "UPDATE chat_routes SET last_message_id = ?1, updated_at = ?2 WHERE route_id = ?3",
            params![last_message_id.trim(), now, route.canonical()],
        )?;
        Ok(())
    }

    /// Resolve the latest known inbound `message_id` for a chat route.
    /// Checks `chat_routes.last_message_id` first, then falls back to the most recent
    /// event in `events` matching `route_id` (covering unbound Discord channels/threads).
    pub fn latest_message_id_for_route(
        &self,
        route: &crate::route::RouteId,
    ) -> Result<Option<String>> {
        let canonical = route.canonical();
        let conn = self.connect()?;
        let from_route: Option<String> = conn
            .query_row(
                "SELECT last_message_id FROM chat_routes WHERE route_id = ?1",
                params![canonical],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if from_route.is_some() {
            return Ok(from_route);
        }
        let from_events: Option<String> = conn
            .query_row(
                "SELECT CAST(json_extract(payload_json, '$.message_id') AS TEXT)
                 FROM events
                 WHERE json_extract(payload_json, '$.route_id') = ?1
                   AND json_extract(payload_json, '$.message_id') IS NOT NULL
                   AND CAST(json_extract(payload_json, '$.message_id') AS TEXT) != ''
                 ORDER BY id DESC
                 LIMIT 1",
                params![canonical],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Ok(from_events)
    }

    // --- Telegram Threads (Legacy Wrapper — Mirrored to chat_routes) ---

    #[allow(clippy::too_many_arguments)]
    pub fn upsert_telegram_thread(
        &self,
        thread_id: i64,
        title: &str,
        kind: &str,
        repo_name: &str,
        topic_slug: &str,
        project_id: &str,
        conversation_id: &str,
        model_override: &str,
    ) -> Result<TelegramThread> {
        let route = crate::route::RouteId::telegram(Some(thread_id));
        let _ = self.upsert_chat_route(
            &route,
            "",
            title,
            kind,
            repo_name,
            topic_slug,
            project_id,
            conversation_id,
            model_override,
        )?;
        Ok(self.get_telegram_thread(thread_id)?.unwrap())
    }

    pub fn get_telegram_thread(&self, thread_id: i64) -> Result<Option<TelegramThread>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT thread_id, title, kind, repo_name, topic_slug, active_task_slug, project_id, conversation_id, model_override, created_at, updated_at
                 FROM telegram_threads WHERE thread_id = ?1",
                params![thread_id],
                row_to_telegram_thread,
            )
            .optional()?;
        Ok(row)
    }

    pub fn get_telegram_thread_by_repo(&self, repo_name: &str) -> Result<Option<TelegramThread>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT thread_id, title, kind, repo_name, topic_slug, active_task_slug, project_id, conversation_id, model_override, created_at, updated_at
                 FROM telegram_threads WHERE LOWER(repo_name) = LOWER(?1) ORDER BY updated_at DESC LIMIT 1",
                params![repo_name.trim()],
                row_to_telegram_thread,
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_telegram_threads(&self) -> Result<Vec<TelegramThread>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT thread_id, title, kind, repo_name, topic_slug, active_task_slug, project_id, conversation_id, model_override, created_at, updated_at
             FROM telegram_threads ORDER BY updated_at DESC",
        )?;
        let rows = stmt.query_map([], row_to_telegram_thread)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn delete_telegram_thread(&self, thread_id: i64) -> Result<bool> {
        let conn = self.connect()?;
        let n = conn.execute(
            "DELETE FROM telegram_threads WHERE thread_id = ?1",
            params![thread_id],
        )?;
        Ok(n > 0)
    }

    pub fn clear_telegram_thread_conversation(&self, thread_id: i64) -> Result<bool> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        let n = conn.execute(
            "UPDATE telegram_threads SET conversation_id = '', updated_at = ?1 WHERE thread_id = ?2",
            params![now, thread_id],
        )?;
        Ok(n > 0)
    }

    pub fn set_telegram_thread_active_task(&self, thread_id: i64, task_slug: &str) -> Result<()> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO telegram_threads(thread_id, title, kind, repo_name, topic_slug, active_task_slug, project_id, conversation_id, model_override, created_at, updated_at)
             VALUES (?1, '', 'general', '', '', ?2, '', '', '', ?3, ?4)
             ON CONFLICT(thread_id) DO UPDATE SET
                 active_task_slug = excluded.active_task_slug,
                 updated_at = excluded.updated_at",
            params![thread_id, task_slug, now, now],
        )?;
        Ok(())
    }

    pub fn clear_telegram_thread_active_task(&self, thread_id: i64) -> Result<bool> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        let n = conn.execute(
            "UPDATE telegram_threads SET active_task_slug = '', updated_at = ?1 WHERE thread_id = ?2 AND active_task_slug != ''",
            params![now, thread_id],
        )?;
        Ok(n > 0)
    }

    pub fn has_worker_report_for_run(
        &self,
        run_id: &str,
        task_slug: Option<&str>,
        since_iso: &str,
    ) -> Result<bool> {
        let conn = self.connect()?;
        let by_run: i64 = conn.query_row(
            "SELECT COUNT(1) FROM events
             WHERE kind = 'worker_report'
               AND (external_id LIKE ?1 OR payload_json LIKE ?2)",
            params![format!("worker_report:{run_id}%"), format!("%\"{run_id}\"%")],
            |r| r.get(0),
        )?;
        if by_run > 0 {
            return Ok(true);
        }
        if let Some(slug) = task_slug.filter(|s| !s.is_empty()) {
            let by_slug: i64 = conn.query_row(
                "SELECT COUNT(1) FROM events
                 WHERE kind = 'worker_report' AND task_slug = ?1 AND created_at >= ?2",
                params![slug, since_iso],
                |r| r.get(0),
            )?;
            return Ok(by_slug > 0);
        }
        Ok(false)
    }

    pub fn list_projects_updated_since(
        &self,
        since_iso: &str,
        limit: usize,
    ) -> Result<Vec<ProjectState>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT name, path, status, summary, current_state, leftovers, last_activity_at, last_conv_id, last_conv_title, updated_at
             FROM project_state
             WHERE updated_at > ?1
             ORDER BY updated_at DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![since_iso, limit as i64], row_to_project_state)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn list_topic_thread_messages_since(
        &self,
        since_iso: &str,
        limit: usize,
    ) -> Result<Vec<Value>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT id, created_at, payload_json
             FROM events
             WHERE kind = 'user_message' AND created_at > ?1
             ORDER BY created_at DESC
             LIMIT 200",
        )?;
        let rows = stmt.query_map(params![since_iso], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        let mut out = Vec::new();
        for r in rows {
            let (id, created_at, raw) = r?;
            let Ok(v) = serde_json::from_str::<Value>(&raw) else {
                continue;
            };
            let topic = v
                .get("topic_slug")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .trim();
            if topic.is_empty() {
                continue;
            }
            let text = v
                .get("text")
                .and_then(|x| x.as_str())
                .unwrap_or("")
                .trim();
            if text.is_empty() {
                continue;
            }
            let snippet: String = text.chars().take(280).collect();
            out.push(serde_json::json!({
                "event_id": id,
                "created_at": created_at,
                "thread_id": v.get("thread_id"),
                "topic_slug": topic,
                "text": snippet,
            }));
            if out.len() >= limit {
                break;
            }
        }
        out.reverse();
        Ok(out)
    }

    pub fn resolve_repo_target(&self, repo_name: &str) -> Result<Option<(String, String, String)>> {
        // Returns (canonical_name, project_id, last_conv_id) by joining project_state + conversation_watermarks
        let clean = repo_name.trim();
        let conn = self.connect()?;
        let proj: Option<(String, String)> = conn
            .query_row(
                "SELECT name, last_conv_id FROM project_state WHERE LOWER(name) = LOWER(?1) LIMIT 1",
                params![clean],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((name, last_conv_id)) = proj else {
            return Ok(None);
        };
        let mut project_id = String::new();
        if !last_conv_id.is_empty() {
            if let Some(pid) = conn
                .query_row(
                    "SELECT project_id FROM conversation_watermarks WHERE conversation_id = ?1",
                    params![last_conv_id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                project_id = pid;
            }
        }
        if project_id.is_empty() {
            if let Some(pid) = conn
                .query_row(
                    "SELECT project_id FROM chat_routes WHERE LOWER(repo_name) = LOWER(?1) AND project_id != '' ORDER BY updated_at DESC LIMIT 1",
                    params![name],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                project_id = pid;
            }
        }
        Ok(Some((name, project_id, last_conv_id)))
    }

    /// List recent Antigravity conversations belonging to a tracked repository:
    /// returns `(conversation_id, title, last_seen_update_time)` ordered most-recent first.
    pub fn list_repo_conversations(
        &self,
        repo_name: &str,
        limit: usize,
    ) -> Result<Vec<(String, String, String)>> {
        let Some((cname, project_id, last_conv_id)) = self.resolve_repo_target(repo_name)? else {
            return Ok(Vec::new());
        };
        let conn = self.connect()?;
        let mut out: Vec<(String, String, String)> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();

        if !project_id.is_empty() {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, title, last_seen_update_time
                 FROM conversation_watermarks
                 WHERE project_id = ?1
                 ORDER BY last_seen_update_time DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![project_id, limit as i64], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?;
            for r in rows {
                let (cid, title, upd) = r?;
                if !cid.is_empty() && seen.insert(cid.clone()) {
                    out.push((cid, title, upd));
                }
            }
        }

        if !last_conv_id.is_empty() && !seen.contains(&last_conv_id) && out.len() < limit {
            let fallback: Option<(String, String)> = conn
                .query_row(
                    "SELECT last_conv_title, last_activity_at FROM project_state WHERE name = ?1",
                    params![cname],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            let (title, upd) = fallback.unwrap_or_default();
            out.push((last_conv_id, title, upd));
        }
        Ok(out)
    }

    // --- Proactive Sparks (Scout) ---

    #[allow(clippy::too_many_arguments)]
    pub fn create_spark(
        &self,
        title: &str,
        category: &str,
        body: &str,
        sources: &str,
        dedup_key: Option<&str>,
        route_id: &str,
    ) -> Result<Option<Spark>> {
        let now = utc_now_iso();
        let clean_cat = match category.trim().to_lowercase().as_str() {
            "project" | "prep" | "discovery" | "connection" | "calibration" => {
                category.trim().to_lowercase()
            }
            _ => "connection".to_string(),
        };
        let clean_dedup = dedup_key.map(str::trim).filter(|s| !s.is_empty());
        let mut conn = self.connect()?;
        let tx = conn.transaction()?;

        if let Some(dk) = clean_dedup {
            let exists: Option<String> = tx
                .query_row(
                    "SELECT id FROM sparks WHERE dedup_key = ?1",
                    params![dk],
                    |r| r.get(0),
                )
                .optional()?;
            if exists.is_some() {
                tx.commit()?;
                return Ok(None);
            }
        }

        let max_num: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(CAST(SUBSTR(id, 3) AS INTEGER)), 0) FROM sparks WHERE id LIKE 'S-%'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let new_id = format!("S-{:03}", max_num + 1);

        tx.execute(
            "INSERT INTO sparks(id, title, category, body, sources, dedup_key, status, feedback, route_id, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'proposed', '', ?7, ?8, ?9)",
            params![
                new_id,
                title.trim(),
                clean_cat,
                body.trim(),
                sources.trim(),
                clean_dedup,
                route_id.trim(),
                now,
                now
            ],
        )?;
        let row = tx.query_row(
            "SELECT id, title, category, body, sources, dedup_key, status, feedback, route_id, created_at, updated_at
             FROM sparks WHERE id = ?1",
            params![new_id],
            row_to_spark,
        )?;
        tx.commit()?;
        Ok(Some(row))
    }

    pub fn get_spark(&self, id: &str) -> Result<Option<Spark>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT id, title, category, body, sources, dedup_key, status, feedback, route_id, created_at, updated_at
                 FROM sparks WHERE id = ?1",
                params![id.trim()],
                row_to_spark,
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_sparks(&self, status: Option<&str>, limit: usize) -> Result<Vec<Spark>> {
        let conn = self.connect()?;
        let mut out = Vec::new();
        if let Some(st) = status.filter(|s| !s.trim().is_empty()) {
            let mut stmt = conn.prepare(
                "SELECT id, title, category, body, sources, dedup_key, status, feedback, route_id, created_at, updated_at
                 FROM sparks WHERE status = ?1 ORDER BY created_at DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![st.trim(), limit as i64], row_to_spark)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT id, title, category, body, sources, dedup_key, status, feedback, route_id, created_at, updated_at
                 FROM sparks ORDER BY created_at DESC LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], row_to_spark)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn update_spark_feedback(
        &self,
        id: &str,
        status: &str,
        feedback: &str,
    ) -> Result<Option<Spark>> {
        let clean_status = match status.trim().to_lowercase().as_str() {
            "proposed" | "liked" | "dismissed" | "acted" => status.trim().to_lowercase(),
            other => bail!("Invalid spark status '{other}'"),
        };
        let now = utc_now_iso();
        let conn = self.connect()?;
        let n = conn.execute(
            "UPDATE sparks SET status = ?1, feedback = CASE WHEN ?2 != '' THEN ?2 ELSE feedback END, updated_at = ?3 WHERE id = ?4",
            params![clean_status, feedback.trim(), now, id.trim()],
        )?;
        if n == 0 {
            return Ok(None);
        }
        self.get_spark(id)
    }

    pub fn list_spark_feedback_since(&self, since_iso: &str, limit: usize) -> Result<Vec<Spark>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT id, title, category, body, sources, dedup_key, status, feedback, route_id, created_at, updated_at
             FROM sparks
             WHERE status IN ('liked', 'dismissed', 'acted') AND updated_at > ?1
             ORDER BY updated_at DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![since_iso, limit as i64], row_to_spark)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    // --- Optional RSS/Atom Feeds (OpenCode Go Pre-Filter -> Scout) ---

    pub fn add_feed(&self, name: &str, url: &str, category: &str) -> Result<Feed> {
        let now = utc_now_iso();
        let clean_name = name.trim();
        let clean_url = url.trim();
        let clean_cat = if category.trim().is_empty() {
            "general"
        } else {
            category.trim()
        };
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO feeds(name, url, category, enabled, last_fetched_at, created_at)
             VALUES (?1, ?2, ?3, 1, '', ?4)
             ON CONFLICT(url) DO UPDATE SET
                 name = excluded.name,
                 category = excluded.category,
                 enabled = 1",
            params![clean_name, clean_url, clean_cat, now],
        )?;
        let row = conn.query_row(
            "SELECT id, name, url, category, enabled, last_fetched_at, created_at
             FROM feeds WHERE url = ?1",
            params![clean_url],
            row_to_feed,
        )?;
        Ok(row)
    }

    pub fn list_feeds(&self, enabled_only: bool) -> Result<Vec<Feed>> {
        let conn = self.connect()?;
        let sql = if enabled_only {
            "SELECT id, name, url, category, enabled, last_fetched_at, created_at
             FROM feeds WHERE enabled = 1 ORDER BY id ASC"
        } else {
            "SELECT id, name, url, category, enabled, last_fetched_at, created_at
             FROM feeds ORDER BY id ASC"
        };
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map([], row_to_feed)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn remove_feed(&self, name_or_id: &str) -> Result<bool> {
        let conn = self.connect()?;
        let n = if let Ok(id) = name_or_id.trim().parse::<i64>() {
            conn.execute("DELETE FROM feeds WHERE id = ?1", params![id])?
        } else {
            conn.execute(
                "DELETE FROM feeds WHERE LOWER(name) = LOWER(?1) OR url = ?1",
                params![name_or_id.trim()],
            )?
        };
        Ok(n > 0)
    }

    pub fn mark_feed_fetched(&self, feed_id: i64) -> Result<()> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        conn.execute(
            "UPDATE feeds SET last_fetched_at = ?1 WHERE id = ?2",
            params![now, feed_id],
        )?;
        Ok(())
    }

    pub fn upsert_feed_item(
        &self,
        feed_id: i64,
        guid: &str,
        title: &str,
        link: &str,
        summary: &str,
        published_at: &str,
    ) -> Result<Option<i64>> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        let inserted = conn.execute(
            "INSERT OR IGNORE INTO feed_items(feed_id, guid, title, link, summary, published_at, status, filter_reason, fetched_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'new', '', ?7)",
            params![feed_id, guid.trim(), title.trim(), link.trim(), summary.trim(), published_at.trim(), now],
        )?;
        if inserted == 0 {
            Ok(None)
        } else {
            Ok(Some(conn.last_insert_rowid()))
        }
    }

    pub fn list_feed_items_by_status(&self, status: &str, limit: usize) -> Result<Vec<FeedItem>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT fi.id, fi.feed_id, f.name, fi.guid, fi.title, fi.link, fi.summary,
                    fi.published_at, fi.status, fi.filter_reason, fi.fetched_at
             FROM feed_items fi
             JOIN feeds f ON f.id = fi.feed_id
             WHERE fi.status = ?1
             ORDER BY fi.fetched_at DESC, fi.id DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![status.trim(), limit as i64], row_to_feed_item)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn update_feed_item_status(&self, id: i64, status: &str, reason: &str) -> Result<()> {
        let conn = self.connect()?;
        conn.execute(
            "UPDATE feed_items SET status = ?1, filter_reason = ?2 WHERE id = ?3",
            params![status.trim(), reason.trim(), id],
        )?;
        Ok(())
    }
}

fn row_to_feed(r: &Row<'_>) -> rusqlite::Result<Feed> {
    Ok(Feed {
        id: r.get(0)?,
        name: r.get(1)?,
        url: r.get(2)?,
        category: r.get(3)?,
        enabled: r.get::<_, i64>(4)? != 0,
        last_fetched_at: r.get(5)?,
        created_at: r.get(6)?,
    })
}

fn row_to_feed_item(r: &Row<'_>) -> rusqlite::Result<FeedItem> {
    Ok(FeedItem {
        id: r.get(0)?,
        feed_id: r.get(1)?,
        feed_name: r.get(2)?,
        guid: r.get(3)?,
        title: r.get(4)?,
        link: r.get(5)?,
        summary: r.get(6)?,
        published_at: r.get(7)?,
        status: r.get(8)?,
        filter_reason: r.get(9)?,
        fetched_at: r.get(10)?,
    })
}

fn row_to_spark(r: &Row<'_>) -> rusqlite::Result<Spark> {
    Ok(Spark {
        id: r.get(0)?,
        title: r.get(1)?,
        category: r.get(2)?,
        body: r.get(3)?,
        sources: r.get(4)?,
        dedup_key: r.get(5)?,
        status: r.get(6)?,
        feedback: r.get(7)?,
        route_id: r.get(8)?,
        created_at: r.get(9)?,
        updated_at: r.get(10)?,
    })
}

fn placeholders(n: usize) -> String {
    vec!["?"; n].join(",")
}

pub fn fts_tokens(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut buf = String::new();
    for ch in text.to_lowercase().chars() {
        if ch.is_alphanumeric() || ch == '_' || ch == '-' {
            buf.push(ch);
        } else if !buf.is_empty() {
            let tok = buf.trim_matches(|c| c == '-' || c == '_');
            if tok.chars().count() >= 2 && seen.insert(tok.to_string()) {
                out.push(tok.to_string());
            }
            buf.clear();
        }
    }
    if !buf.is_empty() {
        let tok = buf.trim_matches(|c| c == '-' || c == '_');
        if tok.chars().count() >= 2 && seen.insert(tok.to_string()) {
            out.push(tok.to_string());
        }
    }
    out
}

fn row_to_event(r: &Row<'_>) -> rusqlite::Result<Event> {
    let raw: String = r.get(4)?;
    let payload = serde_json::from_str(&raw).unwrap_or(Value::Null);
    Ok(Event {
        id: r.get(0)?,
        source: r.get(1)?,
        external_id: r.get(2)?,
        kind: r.get(3)?,
        payload,
        task_slug: r.get(5)?,
        conversation_id: r.get(6)?,
        priority: r.get(7)?,
        status: r.get(8)?,
        run_id: r.get(9)?,
        created_at: r.get(10)?,
        updated_at: r.get(11)?,
    })
}

fn row_to_timer(r: &Row<'_>) -> rusqlite::Result<Timer> {
    let raw: String = r.get(6)?;
    let payload = serde_json::from_str(&raw).unwrap_or(Value::Null);
    Ok(Timer {
        id: r.get(0)?,
        kind: r.get(1)?,
        due_at: r.get(2)?,
        cron_expr: r.get(3)?,
        tz: r.get(4)?,
        title: r.get(5)?,
        payload,
        task_slug: r.get(7)?,
        status: r.get(8)?,
        last_fired_at: r.get(9)?,
        created_at: r.get(10)?,
    })
}

fn row_to_outbox(r: &Row<'_>) -> rusqlite::Result<OutboxItem> {
    let raw: String = r.get(6)?;
    let meta = serde_json::from_str(&raw).unwrap_or_else(|_| serde_json::json!({}));
    Ok(OutboxItem {
        id: r.get(0)?,
        channel: r.get(1)?,
        kind: r.get(2)?,
        task_slug: r.get(3)?,
        text: r.get(4)?,
        dedup_key: r.get(5)?,
        meta,
        status: r.get(7)?,
        attempts: r.get(8)?,
        external_message_id: r.get(9)?,
        last_error: r.get(10)?,
        created_at: r.get(11)?,
        sent_at: r.get(12)?,
    })
}

fn row_to_run(r: &Row<'_>) -> rusqlite::Result<Run> {
    Ok(Run {
        id: r.get(0)?,
        role: r.get(1)?,
        model: r.get(2)?,
        task_slug: r.get(3)?,
        conversation_id: r.get(4)?,
        status: r.get(5)?,
        started_at: r.get(6)?,
        finished_at: r.get(7)?,
        summary: r.get(8)?,
    })
}

fn row_to_ledger_item(r: &Row<'_>) -> rusqlite::Result<LedgerItem> {
    Ok(LedgerItem {
        id: r.get(0)?,
        title: r.get(1)?,
        details: r.get(2)?,
        status: r.get(3)?,
        priority: r.get(4)?,
        category: r.get(5)?,
        source: r.get(6)?,
        source_ref: r.get(7)?,
        provenance: r.get(8)?,
        due_at: r.get(9)?,
        snooze_until: r.get(10)?,
        waiting_on: r.get(11)?,
        task_slug: r.get(12)?,
        last_surfaced_at: r.get(13)?,
        surface_count: r.get(14)?,
        created_at: r.get(15)?,
        updated_at: r.get(16)?,
    })
}

fn row_to_conv_wm(r: &Row<'_>) -> rusqlite::Result<ConversationWatermark> {
    Ok(ConversationWatermark {
        conversation_id: r.get(0)?,
        title: r.get(1)?,
        project_id: r.get(2)?,
        last_seen_update_time: r.get(3)?,
        last_ingested_step: r.get(4)?,
        last_ingested_at: r.get(5)?,
        status: r.get(6)?,
    })
}

fn row_to_project_state(r: &Row<'_>) -> rusqlite::Result<ProjectState> {
    Ok(ProjectState {
        name: r.get(0)?,
        path: r.get(1)?,
        status: r.get(2)?,
        summary: r.get(3)?,
        current_state: r.get(4)?,
        leftovers: r.get(5)?,
        last_activity_at: r.get(6)?,
        last_conv_id: r.get(7)?,
        last_conv_title: r.get(8)?,
        updated_at: r.get(9)?,
    })
}

fn row_to_cached_mail(r: &Row<'_>) -> rusqlite::Result<CachedMail> {
    Ok(CachedMail {
        account: r.get(0)?,
        mailbox: r.get(1)?,
        uid: r.get(2)?,
        message_id: r.get(3)?,
        sender: r.get(4)?,
        subject: r.get(5)?,
        date_iso: r.get(6)?,
        snippet: r.get(7)?,
        body: r.get(8)?,
        fetched_at: r.get(9)?,
    })
}

fn row_to_telegram_thread(r: &Row<'_>) -> rusqlite::Result<TelegramThread> {
    Ok(TelegramThread {
        thread_id: r.get(0)?,
        title: r.get(1)?,
        kind: r.get(2)?,
        repo_name: r.get(3)?,
        topic_slug: r.get(4)?,
        active_task_slug: r.get(5)?,
        project_id: r.get(6)?,
        conversation_id: r.get(7)?,
        model_override: r.get(8)?,
        created_at: r.get(9)?,
        updated_at: r.get(10)?,
    })
}

fn row_to_chat_route(r: &Row<'_>) -> rusqlite::Result<ChatRoute> {
    Ok(ChatRoute {
        route_id: r.get(0)?,
        surface: r.get(1)?,
        channel_id: r.get(2)?,
        parent_id: r.get(3)?,
        title: r.get(4)?,
        kind: r.get(5)?,
        repo_name: r.get(6)?,
        topic_slug: r.get(7)?,
        active_task_slug: r.get(8)?,
        project_id: r.get(9)?,
        conversation_id: r.get(10)?,
        model_override: r.get(11)?,
        last_message_id: r.get(12)?,
        created_at: r.get(13)?,
        updated_at: r.get(14)?,
    })
}

fn row_to_run_token_usage(r: &Row<'_>) -> rusqlite::Result<RunTokenUsage> {
    Ok(RunTokenUsage {
        run_id: r.get(0)?,
        conversation_id: r.get(1)?,
        role: r.get(2)?,
        model: r.get(3)?,
        task_slug: r.get(4)?,
        thread_id: r.get(5)?,
        day: r.get(6)?,
        started_at: r.get(7)?,
        start_step: r.get(8)?,
        end_step: r.get(9)?,
        llm_steps: r.get(10)?,
        input_tokens: r.get(11)?,
        cache_read_tokens: r.get(12)?,
        output_tokens: r.get(13)?,
        recorded_at: r.get(14)?,
    })
}

impl BaldricDB {
    pub fn get_ledger_item_by_source_ref(
        &self,
        source: &str,
        source_ref: &str,
    ) -> Result<Option<LedgerItem>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT id, title, details, status, priority, category, source, source_ref, provenance, due_at, snooze_until, waiting_on, task_slug, last_surfaced_at, surface_count, created_at, updated_at
                 FROM ledger_items WHERE source = ?1 AND source_ref = ?2",
                params![source, source_ref],
                row_to_ledger_item,
            )
            .optional()?;
        Ok(row)
    }

    pub fn upsert_reminder_sync(
        &self,
        ledger_id: &str,
        reminder_ext_id: &str,
        list_name: &str,
        reminder_completed: bool,
        last_synced_hash: &str,
        reminder_modified_at: &str,
    ) -> Result<()> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO reminders_sync
                (ledger_id, reminder_ext_id, list_name, reminder_completed, last_synced_hash, reminder_modified_at, last_synced_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(ledger_id) DO UPDATE SET
                reminder_ext_id = excluded.reminder_ext_id,
                list_name = excluded.list_name,
                reminder_completed = excluded.reminder_completed,
                last_synced_hash = excluded.last_synced_hash,
                reminder_modified_at = excluded.reminder_modified_at,
                last_synced_at = excluded.last_synced_at",
            params![
                ledger_id,
                reminder_ext_id,
                list_name,
                if reminder_completed { 1 } else { 0 },
                last_synced_hash,
                reminder_modified_at,
                now
            ],
        )?;
        Ok(())
    }

    pub fn get_reminder_sync_by_ext_id(&self, ext_id: &str) -> Result<Option<ReminderSyncRow>> {
        let conn = self.connect()?;
        let row = conn
            .query_row(
                "SELECT ledger_id, reminder_ext_id, list_name, reminder_completed, last_synced_hash, reminder_modified_at, last_synced_at
                 FROM reminders_sync WHERE reminder_ext_id = ?1",
                params![ext_id],
                |r| {
                    Ok(ReminderSyncRow {
                        ledger_id: r.get(0)?,
                        reminder_ext_id: r.get(1)?,
                        list_name: r.get(2)?,
                        reminder_completed: r.get::<_, i64>(3)? != 0,
                        last_synced_hash: r.get(4)?,
                        reminder_modified_at: r.get(5)?,
                        last_synced_at: r.get(6)?,
                    })
                },
            )
            .optional()?;
        Ok(row)
    }

    pub fn list_pending_reminder_completions(&self) -> Result<Vec<PendingReminderCompletion>> {
        let conn = self.connect()?;
        let mut stmt = conn.prepare(
            "SELECT rs.ledger_id, rs.reminder_ext_id, rs.list_name, li.title
             FROM reminders_sync rs
             JOIN ledger_items li ON li.id = rs.ledger_id
             WHERE li.status = 'done' AND rs.reminder_completed = 0
             ORDER BY li.updated_at ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(PendingReminderCompletion {
                ledger_id: r.get(0)?,
                reminder_ext_id: r.get(1)?,
                list_name: r.get(2)?,
                title: r.get(3)?,
            })
        })?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    pub fn mark_reminder_sync_completed(
        &self,
        ledger_id: &str,
        reminder_modified_at: Option<&str>,
    ) -> Result<()> {
        let now = utc_now_iso();
        let conn = self.connect()?;
        if let Some(rm) = reminder_modified_at {
            conn.execute(
                "UPDATE reminders_sync
                 SET reminder_completed = 1, reminder_modified_at = ?1, last_synced_at = ?2
                 WHERE ledger_id = ?3",
                params![rm, now, ledger_id],
            )?;
        } else {
            conn.execute(
                "UPDATE reminders_sync
                 SET reminder_completed = 1, last_synced_at = ?1
                 WHERE ledger_id = ?2",
                params![now, ledger_id],
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use tempfile::tempdir;

    #[test]
    fn events_timers_outbox_fts_and_ledger() {
        let dir = tempdir().unwrap();
        let db = BaldricDB::open(dir.path().join("baldric.db")).unwrap();

        let id1 = db
            .enqueue_event("telegram", "user_message", &serde_json::json!({"text": "hi"}), Some("tg:1"), None, None, 0)
            .unwrap();
        assert!(id1.is_some());
        let dup = db
            .enqueue_event("telegram", "user_message", &serde_json::json!({"text": "hi"}), Some("tg:1"), None, None, 0)
            .unwrap();
        assert!(dup.is_none());

        db.rebuild_topic_fts(&[
            ("topics/homelab.md".into(), "NAS backups".into(), "truenas, nas".into()),
            ("topics/coffee.md".into(), "Espresso beans".into(), "roasters, grind".into()),
        ])
        .unwrap();
        let hits = db.search_topics_fts("truenas", 5).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].path, "topics/homelab.md");

        let (item, created) = db
            .upsert_ledger_item(&NewLedgerItem {
                title: "Pay phone bill",
                details: "CHF 59",
                status: "open",
                priority: 2,
                category: "billing",
                source: "gmail",
                source_ref: Some("gmail:123"),
                provenance: "#time:2026-12-12 (src: gmail:123)",
                due_at: Some("2026-12-10T09:00:00Z"),
                snooze_until: None,
                waiting_on: "",
                task_slug: None,
                actor: "ingest",
                reason: "found invoice",
            })
            .unwrap();
        assert!(created);
        assert_eq!(item.id, "L-001");

        let now = Utc.with_ymd_and_hms(2026, 12, 12, 12, 0, 0).unwrap();
        let esc = db.escalate_overdue_items(Some(now)).unwrap();
        assert_eq!(esc, vec!["L-001"]);
        assert_eq!(db.get_ledger_item("L-001").unwrap().unwrap().priority, 0);

        let oid = db
            .enqueue_outbox("hello", "message", None, Some("k1"), None)
            .unwrap()
            .unwrap();
        for _ in 0..5 {
            db.mark_outbox_failed(oid, "err", 5).unwrap();
        }
        assert_eq!(db.list_failed_outbox(10).unwrap().len(), 1);
        assert_eq!(db.retry_failed_outbox(Some(oid)).unwrap(), 1);
        assert_eq!(db.list_pending_outbox(10).unwrap().len(), 1);
    }
}
