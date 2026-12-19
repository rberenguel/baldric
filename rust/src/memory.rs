//! Local-first Markdown memory, two-tier FTS5 topic index, YAML frontmatter tasks, and dreaming helpers.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration as StdDuration, UNIX_EPOCH};

use crate::config::{BaldricConfig, BaldricPaths};
use crate::db::{parse_iso, utc_now, utc_now_iso, BaldricDB, TopicHit};
use crate::locks::acquire_lock;

pub const VALID_TASK_STATUSES: &[&str] = &["open", "in_progress", "blocked", "done"];
pub const VALID_COMPLEXITIES: &[&str] = &["simple", "standard", "medium", "complex"];

pub const DEFAULT_PREFERENCES: &str = r#"# Preferences & Direct Rules
<!-- Keep under 50 lines. Always loaded at the start of every run. -->
<!-- Tag explicit user rules with #direct and dated observations with #time:YYYY-MM-DD. -->

## Communication
- Start quiet: only send a message when there is an outcome, an approval request, or something genuinely useful. #direct
- Keep Telegram messages concise and scannable (use short bullets, not raw tool logs). #direct

## Routing & Autonomy
- Route routine triage, Q&A, and simple tasks to cheap models (`flash` / `flash_lite`). #direct
- Reserve heavy models (`pro` / Neon) for complex reasoning, coding, or escalated tasks. #direct
- Ask for approval before external side effects (emails, purchases, destructive changes). #direct

## Environment
- State directory: `~/.baldric/` #direct
"#;

pub const DEFAULT_INDEX: &str = r#"# Topic Index
<!-- One line per file in topics/*.md. Format: -->
<!-- - topics/<name>.md | description: <one-sentence summary> | entities: <comma-separated entities> -->
"#;

pub const DEFAULT_REPORTED: &str = r#"# Recently Reported to User
<!-- Rolling log of recent outbox messages so runs do not repeat themselves. -->
"#;

pub const DEFAULT_BRIEF: &str = "# Brief\n_No consolidation run yet._\n";

fn index_line_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^\s*-\s+(?P<path>topics/[^\s|]+)\s*\|\s*description:\s*(?P<desc>[^|]+?)\s*\|\s*entities:\s*(?P<entities>.*)$")
            .unwrap()
    })
}

fn provenance_tag_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(#direct\b|#time:\d{4}-\d{2}-\d{2}\b)").unwrap())
}

fn unchecked_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\s*-\s*\[\s\]\s+").unwrap())
}

fn bullet_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\s*[-*]\s+\S").unwrap())
}

pub fn atomic_write_text(path: &Path, content: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".into());
    let tmp = path.with_file_name(format!(".{name}.tmp"));
    fs::write(&tmp, content)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

pub fn init_state(cfg: &BaldricConfig, db: &BaldricDB) -> Result<Vec<String>> {
    let paths = cfg.paths();
    paths.ensure_dirs()?;
    let mut created = Vec::new();

    if !paths.config_file().exists() {
        cfg.save()?;
        created.push(paths.config_file().to_string_lossy().to_string());
    }

    let starters = [
        (paths.preferences_file(), DEFAULT_PREFERENCES),
        (paths.index_file(), DEFAULT_INDEX),
        (paths.reported_file(), DEFAULT_REPORTED),
        (paths.brief_file(), DEFAULT_BRIEF),
    ];
    for (p, content) in starters {
        if !p.exists() {
            atomic_write_text(&p, content)?;
            created.push(p.to_string_lossy().to_string());
        }
    }

    sync_index_fts(&paths, db)?;
    Ok(created)
}

// --- Topic Index & FTS5 ---

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicIndexEntry {
    pub path: String,
    pub description: String,
    pub entities: String,
}

impl TopicIndexEntry {
    pub fn format_line(&self) -> String {
        format!(
            "- {} | description: {} | entities: {}",
            self.path.trim(),
            self.description.trim(),
            self.entities.trim()
        )
    }
}

pub fn parse_index(paths: &BaldricPaths) -> Result<Vec<TopicIndexEntry>> {
    let idx = paths.index_file();
    if !idx.exists() {
        return Ok(Vec::new());
    }
    let text = fs::read_to_string(&idx)?;
    let re = index_line_re();
    let mut entries = Vec::new();
    for line in text.lines() {
        if let Some(cap) = re.captures(line) {
            entries.push(TopicIndexEntry {
                path: cap["path"].trim().to_string(),
                description: cap["desc"].trim().to_string(),
                entities: cap["entities"].trim().to_string(),
            });
        }
    }
    Ok(entries)
}

fn file_mtime_ns(path: &Path) -> Option<u128> {
    fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
}

fn file_mtime_utc(path: &Path) -> DateTime<Utc> {
    fs::metadata(path)
        .ok()
        .and_then(|m| m.modified().ok())
        .map(DateTime::<Utc>::from)
        .unwrap_or_else(utc_now)
}

pub fn sync_index_fts(paths: &BaldricPaths, db: &BaldricDB) -> Result<usize> {
    let entries = parse_index(paths)?;
    let tuples: Vec<(String, String, String)> = entries
        .iter()
        .map(|e| (e.path.clone(), e.description.clone(), e.entities.clone()))
        .collect();
    db.rebuild_topic_fts(&tuples)?;
    if let Some(ns) = file_mtime_ns(&paths.index_file()) {
        db.set_kv("index_mtime_ns", &ns.to_string())?;
    }
    Ok(entries.len())
}

pub fn ensure_index_synced(paths: &BaldricPaths, db: &BaldricDB) -> Result<()> {
    let idx = paths.index_file();
    if !idx.exists() {
        return Ok(());
    }
    if let Some(ns) = file_mtime_ns(&idx) {
        let cur = ns.to_string();
        if db.get_kv("index_mtime_ns")?.as_deref() != Some(cur.as_str()) {
            sync_index_fts(paths, db)?;
        }
    }
    Ok(())
}

pub fn upsert_index_entry(
    paths: &BaldricPaths,
    db: &BaldricDB,
    topic_path: &str,
    description: &str,
    entities: &str,
) -> Result<TopicIndexEntry> {
    let mut norm = if topic_path.starts_with("topics/") {
        topic_path.to_string()
    } else {
        format!("topics/{topic_path}")
    };
    if !norm.ends_with(".md") {
        norm.push_str(".md");
    }
    let entry = TopicIndexEntry {
        path: norm.clone(),
        description: description.trim().to_string(),
        entities: entities.trim().to_string(),
    };

    let _guard = acquire_lock(&paths.locks_dir(), "INDEX.md", StdDuration::from_secs(10))?;
    let idx = paths.index_file();
    let lines: Vec<String> = if idx.exists() {
        fs::read_to_string(&idx)?
            .lines()
            .map(str::to_string)
            .collect()
    } else {
        DEFAULT_INDEX.lines().map(str::to_string).collect()
    };

    let re = index_line_re();
    let mut replaced = false;
    let mut out_lines = Vec::new();
    for line in lines {
        if let Some(cap) = re.captures(&line) {
            if cap["path"].trim() == norm {
                out_lines.push(entry.format_line());
                replaced = true;
                continue;
            }
        }
        out_lines.push(line);
    }
    if !replaced {
        out_lines.push(entry.format_line());
    }

    let content = out_lines.join("\n").trim_end().to_string() + "\n";
    atomic_write_text(&idx, &content)?;
    sync_index_fts(paths, db)?;
    Ok(entry)
}

pub fn surface_relevant_topics(
    paths: &BaldricPaths,
    db: &BaldricDB,
    query: &str,
    top_k: usize,
) -> Result<Vec<TopicHit>> {
    ensure_index_synced(paths, db)?;
    let hits = db.search_topics_fts(query, top_k)?;
    if !hits.is_empty() {
        return Ok(hits);
    }
    let q_lower = query.to_lowercase();
    let words: Vec<&str> = q_lower
        .split_whitespace()
        .filter(|w| w.chars().count() >= 2)
        .collect();
    if words.is_empty() {
        return Ok(Vec::new());
    }
    let mut fallback = Vec::new();
    for e in parse_index(paths)? {
        let hay = format!("{} {} {}", e.path, e.description, e.entities).to_lowercase();
        if words.iter().any(|w| hay.contains(w)) {
            fallback.push(TopicHit {
                path: e.path,
                description: e.description,
                entities: e.entities,
                score: 0.0,
            });
        }
    }
    fallback.truncate(top_k);
    Ok(fallback)
}

#[derive(Debug, Clone, Serialize)]
pub struct TopicWriteResult {
    pub path: String,
    pub full_path: String,
    pub lines: usize,
    pub over_cap: bool,
    pub max_lines: usize,
}

#[allow(clippy::too_many_arguments)]
pub fn write_topic(
    paths: &BaldricPaths,
    db: &BaldricDB,
    slug: &str,
    content: &str,
    description: Option<&str>,
    entities: Option<&str>,
    max_lines: usize,
) -> Result<TopicWriteResult> {
    let clean = slug
        .trim()
        .trim_start_matches("topics/")
        .trim_end_matches(".md");
    let rel_path = format!("topics/{clean}.md");
    let full_path = paths.topics_dir().join(format!("{clean}.md"));
    let normalized = content.trim_end().to_string() + "\n";
    let line_count = normalized.lines().count();

    {
        let _guard = acquire_lock(
            &paths.locks_dir(),
            &format!("topic:{clean}"),
            StdDuration::from_secs(10),
        )?;
        atomic_write_text(&full_path, &normalized)?;
    }

    if description.is_some() || entities.is_some() {
        let existing = parse_index(paths)?
            .into_iter()
            .find(|e| e.path == rel_path);
        let desc = description
            .map(str::to_string)
            .or_else(|| existing.as_ref().map(|e| e.description.clone()))
            .unwrap_or_else(|| format!("Notes on {clean}"));
        let ent = entities
            .map(str::to_string)
            .or_else(|| existing.as_ref().map(|e| e.entities.clone()))
            .unwrap_or_else(|| clean.to_string());
        upsert_index_entry(paths, db, &rel_path, &desc, &ent)?;
    }

    Ok(TopicWriteResult {
        path: rel_path,
        full_path: full_path.to_string_lossy().to_string(),
        lines: line_count,
        over_cap: line_count > max_lines,
        max_lines,
    })
}

// --- Task Frontmatter Management ---

pub fn slugify(text: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = true;
    for ch in text.trim().to_lowercase().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    let trimmed = out.trim_matches('-');
    let capped: String = trimmed.chars().take(42).collect();
    let final_s = capped.trim_end_matches('-');
    if final_s.is_empty() {
        "task".to_string()
    } else {
        final_s.to_string()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskDoc {
    pub path: PathBuf,
    pub slug: String,
    pub meta: BTreeMap<String, Value>,
    pub body: String,
}

impl TaskDoc {
    pub fn meta_str(&self, key: &str) -> String {
        self.meta
            .get(key)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string()
    }

    pub fn status(&self) -> String {
        let s = self.meta_str("status");
        if s.is_empty() { "open".into() } else { s }
    }

    pub fn title(&self) -> String {
        let t = self.meta_str("title");
        if t.is_empty() { self.slug.clone() } else { t }
    }

    pub fn complexity(&self) -> String {
        let c = self.meta_str("complexity");
        if c.is_empty() { "standard".into() } else { c }
    }

    pub fn thread_id(&self) -> Option<i64> {
        match self.meta.get("thread_id") {
            Some(Value::Number(n)) => n.as_i64(),
            Some(Value::String(s)) => s.trim().parse::<i64>().ok(),
            _ => None,
        }
    }

    pub fn route_id(&self) -> Option<crate::route::RouteId> {
        if let Some(raw) = self.meta.get("route_id").and_then(|v| v.as_str()) {
            if let Some(r) = crate::route::RouteId::parse_opt(raw) {
                return Some(r);
            }
        }
        match self.meta.get("thread_id") {
            Some(Value::Number(n)) => n
                .as_i64()
                .filter(|&id| id > 0)
                .map(|id| crate::route::RouteId::telegram(Some(id))),
            Some(Value::String(s)) => crate::route::RouteId::parse_opt(s),
            _ => None,
        }
    }

    pub fn artifacts(&self) -> Vec<String> {
        self.meta
            .get("artifacts")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn unchecked_verifications(&self) -> Vec<String> {
        let re = unchecked_re();
        self.body
            .lines()
            .filter(|l| re.is_match(l))
            .map(|l| l.trim().to_string())
            .collect()
    }

    pub fn render(&self) -> String {
        let order = [
            "slug",
            "title",
            "status",
            "complexity",
            "model_tier",
            "conversation_id",
            "thread_id",
            "waiting_on",
            "next_check",
            "created_at",
            "updated_at",
            "artifacts",
        ];
        let mut lines = vec!["---".to_string()];
        let mut seen = BTreeSet::new();
        for key in order {
            if let Some(val) = self.meta.get(key) {
                lines.push(format_yaml_kv(key, val));
                seen.insert(key.to_string());
            }
        }
        for (k, v) in &self.meta {
            if !seen.contains(k) {
                lines.push(format_yaml_kv(k, v));
            }
        }
        lines.push("---".to_string());
        let clean_body = self.body.trim_start_matches('\n').trim_end();
        if clean_body.is_empty() {
            lines.join("\n") + "\n\n"
        } else {
            lines.join("\n") + "\n\n" + clean_body + "\n"
        }
    }
}

fn format_yaml_kv(key: &str, val: &Value) -> String {
    match val {
        Value::Array(_) => format!("{key}: {}", serde_json::to_string(val).unwrap_or_else(|_| "[]".into())),
        Value::Bool(b) => format!("{key}: {}", if *b { "true" } else { "false" }),
        Value::Null => format!("{key}: \"\""),
        Value::String(s) => {
            if s.is_empty()
                || s.chars()
                    .any(|ch| matches!(ch, ':' | '#' | '\n' | '"' | '\'' | '[' | ']' | '{' | '}'))
            {
                format!("{key}: {}", serde_json::to_string(s).unwrap())
            } else {
                format!("{key}: {s}")
            }
        }
        other => format!("{key}: {other}"),
    }
}

fn parse_yaml_scalar(raw: &str) -> Value {
    let s = raw.trim();
    if s.is_empty() {
        return Value::String(String::new());
    }
    if s == "true" || s == "True" {
        return Value::Bool(true);
    }
    if s == "false" || s == "False" {
        return Value::Bool(false);
    }
    if s.starts_with('[') || s.starts_with('{') || s.starts_with('"') {
        if let Ok(v) = serde_json::from_str::<Value>(s) {
            return v;
        }
    }
    if s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2 {
        return Value::String(s[1..s.len() - 1].to_string());
    }
    Value::String(s.to_string())
}

pub fn parse_task_file(path: &Path) -> Result<TaskDoc> {
    let text = fs::read_to_string(path)
        .with_context(|| format!("failed to read task file {}", path.display()))?;
    let mut meta = BTreeMap::new();
    let mut body = text.clone();
    if let Some(rest) = text.strip_prefix("---\n").or_else(|| text.strip_prefix("---\r\n")) {
        let sep = Regex::new(r"\r?\n---\r?\n?").unwrap();
        if let Some(m) = sep.find(rest) {
            let fm = &rest[..m.start()];
            body = rest[m.end()..].to_string();
            for line in fm.lines() {
                let stripped = line.trim();
                if stripped.is_empty() || stripped.starts_with('#') {
                    continue;
                }
                if let Some((k, v)) = stripped.split_once(':') {
                    meta.insert(k.trim().to_string(), parse_yaml_scalar(v));
                }
            }
        }
    }
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let slug = meta
        .get("slug")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or(stem);
    meta.entry("slug".into())
        .or_insert_with(|| Value::String(slug.clone()));
    Ok(TaskDoc {
        path: path.to_path_buf(),
        slug,
        meta,
        body: body.trim_start_matches('\n').to_string(),
    })
}

pub fn resolve_task_path(paths: &BaldricPaths, slug_or_path: &str) -> PathBuf {
    let p = PathBuf::from(slug_or_path);
    if p.is_absolute() && p.exists() {
        return p;
    }
    let clean = slug_or_path
        .trim_start_matches("tasks/")
        .trim_start_matches("archive/")
        .trim_end_matches(".md");
    let candidate = paths.tasks_dir().join(format!("{clean}.md"));
    if candidate.exists() {
        return candidate;
    }
    let archived = paths.archive_dir().join(format!("{clean}.md"));
    if archived.exists() {
        return archived;
    }
    if let Ok(rd) = fs::read_dir(paths.tasks_dir()) {
        let mut matches: Vec<PathBuf> = rd
            .flatten()
            .map(|e| e.path())
            .filter(|fp| {
                fp.extension().and_then(|e| e.to_str()) == Some("md")
                    && fp
                        .file_name()
                        .map(|n| n.to_string_lossy().contains(clean))
                        .unwrap_or(false)
            })
            .collect();
        matches.sort();
        if matches.len() == 1 {
            return matches.remove(0);
        }
    }
    candidate
}

#[derive(Debug, Clone)]
pub struct CreateTaskOpts<'a> {
    pub title: &'a str,
    pub body: &'a str,
    pub slug: Option<&'a str>,
    pub complexity: &'a str,
    pub model_tier: &'a str,
    pub thread_id: Option<i64>,
    pub waiting_on: &'a str,
    pub next_check: &'a str,
    pub verification_steps: Vec<String>,
}

pub fn create_task(paths: &BaldricPaths, opts: &CreateTaskOpts<'_>) -> Result<TaskDoc> {
    let route = opts
        .thread_id
        .filter(|&id| id > 0)
        .map(|id| crate::route::RouteId::telegram(Some(id)));
    create_task_with_route(paths, opts, route.as_ref())
}

pub fn create_task_with_route(
    paths: &BaldricPaths,
    opts: &CreateTaskOpts<'_>,
    route: Option<&crate::route::RouteId>,
) -> Result<TaskDoc> {
    if !VALID_COMPLEXITIES.contains(&opts.complexity) {
        bail!("Invalid complexity '{}'", opts.complexity);
    }
    let date_prefix = utc_now().format("%Y%m%d").to_string();
    let date_re = Regex::new(r"^\d{8}-").unwrap();
    let task_slug = match opts.slug {
        Some(s) if !s.trim().is_empty() => {
            if date_re.is_match(s.trim()) {
                s.trim().to_string()
            } else {
                format!("{date_prefix}-{}", slugify(s))
            }
        }
        _ => format!("{date_prefix}-{}", slugify(opts.title)),
    };
    let path = paths.tasks_dir().join(format!("{task_slug}.md"));
    let now = utc_now_iso();
    let checks = if opts.verification_steps.is_empty() {
        vec!["Verify expected outcome or artifact exists before marking done.".to_string()]
    } else {
        opts.verification_steps.clone()
    };
    let checks_md = checks
        .iter()
        .map(|s| format!("- [ ] {s}"))
        .collect::<Vec<_>>()
        .join("\n");
    let mut default_body = if opts.body.trim().is_empty() {
        format!("# {}\n\n## Goal\n{}\n", opts.title, opts.title)
    } else {
        opts.body.trim().to_string()
    };
    if !default_body.contains("## Verification") {
        default_body.push_str(&format!("\n\n## Verification\n{checks_md}\n"));
    }
    if !default_body.contains("## Progress") {
        default_body.push_str(&format!("\n## Progress\n- [{now}] Task created.\n"));
    }

    let mut meta = BTreeMap::new();
    meta.insert("slug".into(), Value::String(task_slug.clone()));
    meta.insert("title".into(), Value::String(opts.title.to_string()));
    meta.insert("status".into(), Value::String("open".into()));
    meta.insert("complexity".into(), Value::String(opts.complexity.to_string()));
    meta.insert("model_tier".into(), Value::String(opts.model_tier.to_string()));
    meta.insert("conversation_id".into(), Value::String(String::new()));
    if let Some(r) = route {
        let tv = r.to_thread_json();
        if !tv.is_null() {
            meta.insert("thread_id".into(), tv);
        }
    } else if let Some(tid) = opts.thread_id {
        meta.insert("thread_id".into(), Value::Number(tid.into()));
    }
    meta.insert("waiting_on".into(), Value::String(opts.waiting_on.to_string()));
    meta.insert("next_check".into(), Value::String(opts.next_check.to_string()));
    meta.insert("created_at".into(), Value::String(now.clone()));
    meta.insert("updated_at".into(), Value::String(now));
    meta.insert("artifacts".into(), Value::Array(Vec::new()));

    let doc = TaskDoc {
        path: path.clone(),
        slug: task_slug.clone(),
        meta,
        body: default_body,
    };
    let _guard = acquire_lock(
        &paths.locks_dir(),
        &format!("task:{task_slug}"),
        StdDuration::from_secs(10),
    )?;
    atomic_write_text(&path, &doc.render())?;
    Ok(doc)
}

#[derive(Debug, Clone, Default)]
pub struct UpdateTaskOpts<'a> {
    pub status: Option<&'a str>,
    pub complexity: Option<&'a str>,
    pub model_tier: Option<&'a str>,
    pub conversation_id: Option<&'a str>,
    pub waiting_on: Option<&'a str>,
    pub next_check: Option<&'a str>,
    pub add_artifact: Option<&'a str>,
    pub append_note: Option<&'a str>,
    pub check_all_verifications: bool,
    pub force: bool,
}

pub fn update_task(
    paths: &BaldricPaths,
    slug_or_path: &str,
    opts: &UpdateTaskOpts<'_>,
) -> Result<TaskDoc> {
    let path = resolve_task_path(paths, slug_or_path);
    if !path.exists() {
        bail!("Task file not found: {}", path.display());
    }
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let _guard = acquire_lock(
        &paths.locks_dir(),
        &format!("task:{stem}"),
        StdDuration::from_secs(10),
    )?;

    let mut doc = parse_task_file(&path)?;
    if opts.check_all_verifications {
        let re = Regex::new(r"(?m)^(\s*-\s*)\[\s\](\s+)").unwrap();
        doc.body = re.replace_all(&doc.body, "${1}[x]${2}").to_string();
    }

    if let Some(st) = opts.status {
        if !VALID_TASK_STATUSES.contains(&st) {
            bail!("Invalid status '{st}'");
        }
        if st == "done" && !opts.force {
            let unchecked = doc.unchecked_verifications();
            if !unchecked.is_empty() {
                bail!(
                    "Verify-before-done invariant failed: {} unchecked verification item(s) remain. Complete checks (or pass --verified) before marking done.",
                    unchecked.len()
                );
            }
        }
        doc.meta.insert("status".into(), Value::String(st.to_string()));
        if st == "done" {
            doc.meta.insert("waiting_on".into(), Value::String(String::new()));
            doc.meta.insert("next_check".into(), Value::String(String::new()));
        }
    }

    if let Some(c) = opts.complexity {
        if !VALID_COMPLEXITIES.contains(&c) {
            bail!("Invalid complexity '{c}'");
        }
        doc.meta.insert("complexity".into(), Value::String(c.to_string()));
    }
    if let Some(m) = opts.model_tier {
        doc.meta.insert("model_tier".into(), Value::String(m.to_string()));
    }
    if let Some(cid) = opts.conversation_id {
        doc.meta
            .insert("conversation_id".into(), Value::String(cid.to_string()));
    }
    if let Some(w) = opts.waiting_on {
        doc.meta.insert("waiting_on".into(), Value::String(w.to_string()));
    }
    if let Some(n) = opts.next_check {
        doc.meta.insert("next_check".into(), Value::String(n.to_string()));
    }
    if let Some(art) = opts.add_artifact.filter(|s| !s.is_empty()) {
        let mut arts = doc.artifacts();
        if !arts.iter().any(|a| a == art) {
            arts.push(art.to_string());
        }
        doc.meta.insert(
            "artifacts".into(),
            Value::Array(arts.into_iter().map(Value::String).collect()),
        );
    }
    if let Some(note) = opts.append_note.filter(|s| !s.trim().is_empty()) {
        let now = utc_now_iso();
        doc.body = format!("{}\n- [{now}] {}\n", doc.body.trim_end(), note.trim());
    }

    doc.meta
        .insert("updated_at".into(), Value::String(utc_now_iso()));
    atomic_write_text(&path, &doc.render())?;
    Ok(doc)
}

pub fn list_tasks(paths: &BaldricPaths, include_archived: bool) -> Result<Vec<TaskDoc>> {
    let mut docs = Vec::new();
    let collect_dir = |dir: PathBuf, out: &mut Vec<TaskDoc>| -> Result<()> {
        if !dir.exists() {
            return Ok(());
        }
        let mut files: Vec<PathBuf> = fs::read_dir(&dir)?
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("md"))
            .collect();
        files.sort();
        for p in files {
            out.push(parse_task_file(&p)?);
        }
        Ok(())
    };
    collect_dir(paths.tasks_dir(), &mut docs)?;
    if include_archived {
        collect_dir(paths.archive_dir(), &mut docs)?;
    }
    Ok(docs)
}

pub fn archive_done_tasks(paths: &BaldricPaths) -> Result<Vec<String>> {
    let mut archived = Vec::new();
    fs::create_dir_all(paths.archive_dir())?;
    for doc in list_tasks(paths, false)? {
        if doc.status() == "done" {
            let _guard = acquire_lock(
                &paths.locks_dir(),
                &format!("task:{}", doc.slug),
                StdDuration::from_secs(10),
            )?;
            let fname = doc.path.file_name().unwrap();
            let dest = paths.archive_dir().join(fname);
            fs::rename(&doc.path, &dest)?;
            archived.push(doc.slug);
        }
    }
    Ok(archived)
}

pub fn find_stalled_blocked_tasks(paths: &BaldricPaths, hours: i64) -> Result<Vec<TaskDoc>> {
    let cutoff = utc_now() - Duration::hours(hours);
    let mut stalled = Vec::new();
    for doc in list_tasks(paths, false)? {
        if doc.status() != "blocked" {
            continue;
        }
        let updated_dt = parse_iso(&doc.meta_str("updated_at"))
            .unwrap_or_else(|_| file_mtime_utc(&doc.path));
        if updated_dt <= cutoff {
            stalled.push(doc);
        }
    }
    Ok(stalled)
}

// --- Rolling reported.md ---

pub fn append_reported(
    paths: &BaldricPaths,
    text: &str,
    kind: &str,
    task_slug: Option<&str>,
    max_entries: usize,
) -> Result<()> {
    let now = utc_now_iso();
    let compact_full = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let compact = if compact_full.chars().count() > 220 {
        let cut: String = compact_full.chars().take(217).collect();
        format!("{cut}...")
    } else {
        compact_full
    };
    let tag = match task_slug {
        Some(s) if !s.is_empty() => format!("[{kind}] ({s})"),
        _ => format!("[{kind}]"),
    };
    let entry = format!("- {now} {tag}: {compact}");

    let _guard = acquire_lock(&paths.locks_dir(), "reported.md", StdDuration::from_secs(10))?;
    let mut existing = Vec::new();
    if paths.reported_file().exists() {
        for line in fs::read_to_string(paths.reported_file())?.lines() {
            if line.starts_with("- ") {
                existing.push(line.to_string());
            }
        }
    }
    existing.push(entry);
    let start = existing.len().saturating_sub(max_entries);
    let kept = &existing[start..];
    let content = format!("{}\n\n{}\n", DEFAULT_REPORTED.trim_end(), kept.join("\n"));
    atomic_write_text(&paths.reported_file(), &content)?;
    Ok(())
}

// --- Memory Health & Dream Deltas ---

#[derive(Debug, Clone, Serialize)]
pub struct MemoryHealth {
    pub preferences_lines: usize,
    pub preferences_over_cap: bool,
    pub indexed_topics: usize,
    pub orphan_topics: Vec<String>,
    pub dangling_index_entries: Vec<String>,
    pub over_cap_topics: Vec<Value>,
    pub untagged_topic_bullets: Vec<Value>,
}

pub fn audit_memory_health(paths: &BaldricPaths, cfg: &BaldricConfig) -> Result<MemoryHealth> {
    let pref_lines = if paths.preferences_file().exists() {
        fs::read_to_string(paths.preferences_file())?.lines().count()
    } else {
        0
    };
    let entries = parse_index(paths)?;
    let indexed_paths: BTreeSet<String> = entries.iter().map(|e| e.path.clone()).collect();
    let mut disk_topics = BTreeSet::new();
    if paths.topics_dir().exists() {
        for entry in fs::read_dir(paths.topics_dir())?.flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("md") {
                if let Some(name) = p.file_name() {
                    disk_topics.insert(format!("topics/{}", name.to_string_lossy()));
                }
            }
        }
    }

    let mut over_cap = Vec::new();
    let mut untagged = Vec::new();
    let bre = bullet_re();
    let pre = provenance_tag_re();
    for rel in &disk_topics {
        let full = paths.home.join(rel);
        let text = fs::read_to_string(&full)?;
        let lines: Vec<&str> = text.lines().collect();
        if lines.len() > cfg.max_topic_lines {
            over_cap.push(serde_json::json!({
                "path": rel,
                "lines": lines.len(),
                "cap": cfg.max_topic_lines,
            }));
        }
        let missing = lines
            .iter()
            .filter(|ln| bre.is_match(ln) && !pre.is_match(ln))
            .count();
        if missing > 0 {
            untagged.push(serde_json::json!({
                "path": rel,
                "untagged_bullets": missing,
            }));
        }
    }

    Ok(MemoryHealth {
        preferences_lines: pref_lines,
        preferences_over_cap: pref_lines > cfg.max_preferences_lines,
        indexed_topics: entries.len(),
        orphan_topics: disk_topics.difference(&indexed_paths).cloned().collect(),
        dangling_index_entries: indexed_paths.difference(&disk_topics).cloned().collect(),
        over_cap_topics: over_cap,
        untagged_topic_bullets: untagged,
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct DreamDeltas {
    pub last_dreamed_at: String,
    pub changed_tasks: Vec<Value>,
    pub done_to_archive: Vec<String>,
    pub stalled_blocked: Vec<Value>,
    pub ledger_history_deltas: Vec<Value>,
    pub changed_projects: Vec<Value>,
    pub topic_thread_messages: Vec<Value>,
    pub spark_feedback_deltas: Vec<Value>,
    pub reported_changed: bool,
    pub health: MemoryHealth,
}

pub fn ensure_topic_exists(
    paths: &BaldricPaths,
    db: &BaldricDB,
    raw_slug: &str,
    title: &str,
    max_lines: usize,
) -> Result<String> {
    let clean_slug = slugify(raw_slug);
    let path = paths.topics_dir().join(format!("{clean_slug}.md"));
    if !path.exists() {
        let heading = if title.trim().is_empty() {
            clean_slug.clone()
        } else {
            title.trim().to_string()
        };
        let desc = format!("Notes and durable facts for {heading}");
        let body = format!(
            "# {heading}\n<!-- Topic file for {heading}. Keep <= {max_lines} lines; update in place. -->\n"
        );
        let _ = write_topic(paths, db, &clean_slug, &body, Some(&desc), Some(&clean_slug), max_lines)?;
    }
    Ok(clean_slug)
}

pub fn scan_dream_deltas(
    paths: &BaldricPaths,
    db: &BaldricDB,
    cfg: &BaldricConfig,
) -> Result<DreamDeltas> {
    let last_raw = db.get_kv("last_dreamed_at")?;
    let since_iso = last_raw
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("1970-01-01T00:00:00Z");
    let last_dt = parse_iso(since_iso)
        .unwrap_or_else(|_| DateTime::<Utc>::from_timestamp(0, 0).unwrap());

    let mut changed_tasks = Vec::new();
    let mut done_to_archive = Vec::new();
    for doc in list_tasks(paths, false)? {
        let mtime = file_mtime_utc(&doc.path);
        if mtime > last_dt {
            changed_tasks.push(serde_json::json!({
                "slug": doc.slug,
                "path": format!("tasks/{}", doc.path.file_name().unwrap().to_string_lossy()),
                "status": doc.status(),
                "title": doc.title(),
                "updated_at": doc.meta_str("updated_at"),
            }));
        }
        if doc.status() == "done" {
            done_to_archive.push(doc.slug);
        }
    }

    let stalled_blocked = find_stalled_blocked_tasks(paths, cfg.stalled_blocked_hours)?
        .into_iter()
        .map(|d| {
            serde_json::json!({
                "slug": d.slug,
                "title": d.title(),
                "waiting_on": d.meta_str("waiting_on"),
                "updated_at": d.meta_str("updated_at"),
            })
        })
        .collect();

    let ledger_history_deltas: Vec<Value> = db
        .get_ledger_history(None, Some(since_iso), 50)?
        .into_iter()
        .filter(|h| h.event_type != "surfaced")
        .map(|h| {
            let item = db.get_ledger_item(&h.item_id).ok().flatten();
            serde_json::json!({
                "item_id": h.item_id,
                "title": item.as_ref().map(|i| i.title.as_str()).unwrap_or(""),
                "category": item.as_ref().map(|i| i.category.as_str()).unwrap_or(""),
                "source": item.as_ref().map(|i| i.source.as_str()).unwrap_or(""),
                "event_type": h.event_type,
                "old_value": h.old_value,
                "new_value": h.new_value,
                "reason": h.reason,
                "actor": h.actor,
                "changed_at": h.changed_at,
            })
        })
        .collect();

    let changed_projects: Vec<Value> = db
        .list_projects_updated_since(since_iso, 25)?
        .into_iter()
        .map(|p| {
            serde_json::json!({
                "name": p.name,
                "status": p.status,
                "summary": p.summary,
                "current_state": p.current_state,
                "leftovers": p.leftovers,
                "last_activity_at": p.last_activity_at,
                "updated_at": p.updated_at,
            })
        })
        .collect();

    let topic_thread_messages = db.list_topic_thread_messages_since(since_iso, 40)?;
    let spark_feedback_deltas: Vec<Value> = db
        .list_spark_feedback_since(since_iso, 30)?
        .into_iter()
        .map(|s| {
            serde_json::json!({
                "id": s.id,
                "title": s.title,
                "category": s.category,
                "sources": s.sources,
                "status": s.status,
                "feedback": s.feedback,
                "updated_at": s.updated_at,
            })
        })
        .collect();

    let reported_changed = paths.reported_file().exists()
        && file_mtime_utc(&paths.reported_file()) > last_dt;

    let health = audit_memory_health(paths, cfg)?;
    Ok(DreamDeltas {
        last_dreamed_at: last_raw.unwrap_or_else(|| "never".into()),
        changed_tasks,
        done_to_archive,
        stalled_blocked,
        ledger_history_deltas,
        changed_projects,
        topic_thread_messages,
        spark_feedback_deltas,
        reported_changed,
        health,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::load_config;
    use tempfile::tempdir;

    #[test]
    fn verify_before_done_and_topic_index() {
        let dir = tempdir().unwrap();
        let cfg = load_config(Some(dir.path())).unwrap();
        let db = BaldricDB::open(cfg.paths().db_file()).unwrap();
        init_state(&cfg, &db).unwrap();

        let wr = write_topic(
            &cfg.paths(),
            &db,
            "coffee",
            "# Coffee\n- Prefers light roast #direct\n",
            Some("Espresso roasters"),
            Some("coffee, espresso"),
            150,
        )
        .unwrap();
        assert!(!wr.over_cap);
        let hits = surface_relevant_topics(&cfg.paths(), &db, "espresso", 5).unwrap();
        assert_eq!(hits[0].path, "topics/coffee.md");

        let task = create_task(
            &cfg.paths(),
            &CreateTaskOpts {
                title: "Ship Rust port",
                body: "",
                slug: None,
                complexity: "medium",
                model_tier: "gemini-4-neon-medium",
                thread_id: None,
                waiting_on: "",
                next_check: "",
                verification_steps: vec!["cargo test passes".into()],
            },
        )
        .unwrap();
        // Verify-before-done blocks marking done with unchecked boxes
        assert!(update_task(
            &cfg.paths(),
            &task.slug,
            &UpdateTaskOpts {
                status: Some("done"),
                ..Default::default()
            }
        )
        .is_err());

        let done = update_task(
            &cfg.paths(),
            &task.slug,
            &UpdateTaskOpts {
                status: Some("done"),
                check_all_verifications: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(done.status(), "done");
        assert_eq!(archive_done_tasks(&cfg.paths()).unwrap(), vec![task.slug]);
    }
}
