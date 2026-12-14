//! Recent local code projects & Antigravity conversations pulse scanner (Tier-0, 0 tokens).

use chrono::{DateTime, Duration, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::UNIX_EPOCH;

use crate::agentapi::AgentDispatcher;
use crate::config::expand_tilde;
use crate::db::{format_iso, parse_iso, utc_now, ProjectState};

const SKIP_DIRS: &[&str] = &[
    ".git",
    ".jj",
    ".hg",
    ".svn",
    ".venv",
    "venv",
    "node_modules",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    ".next",
    ".nuxt",
    ".cache",
    "dist",
    "build",
    "target",
    "vendor",
    ".idea",
    ".vscode",
    "Pods",
    ".build",
    ".swiftpm",
];

const TODO_FILENAMES: &[&str] = &[
    "TODO.md",
    "PLAN.md",
    "ROADMAP.md",
    "NOTES.md",
    "next.md",
    "README.md",
];

fn unchecked_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\s*[-*]\s*\[\s\]\s+(.+)$").unwrap())
}

fn html_tag_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"<[^>]+>").unwrap())
}

fn md_badge_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"!\[[^\]]*\]\([^)]+\)").unwrap())
}

fn user_request_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?s)<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>").unwrap())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScannedProject {
    pub name: String,
    pub path: String,
    pub last_modified: String,
    pub last_day: String,
    pub days_ago: i64,
    pub vcs: String,
    pub latest_note: String,
    pub readme_gist: String,
    pub recent_files: Vec<String>,
    pub open_todo_count: usize,
    pub open_todos: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScannedConversation {
    pub id: String,
    pub title: String,
    pub summary: String,
    pub update_time: String,
    pub update_day: String,
    pub pinned: bool,
    pub starred: bool,
    pub project_id: String,
    pub run_state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConversationTurn {
    pub role: String,
    pub text: String,
}

fn trunc_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        let cut: String = s.chars().take(max_chars.saturating_sub(3)).collect();
        format!("{cut}...")
    }
}

fn extract_readme_gist(project_dir: &Path) -> String {
    for name in ["README.md", "readme.md", "README.rst", "README.txt"] {
        let p = project_dir.join(name);
        if !p.is_file() {
            continue;
        }
        let Ok(text) = fs::read_to_string(&p) else {
            continue;
        };
        let mut heading = String::new();
        let mut blurb = String::new();
        let mut in_code = false;
        for raw in text.lines().take(40) {
            let s = raw.trim();
            if s.starts_with("```") {
                in_code = !in_code;
                continue;
            }
            if in_code || s.is_empty() {
                continue;
            }
            let no_html = html_tag_re().replace_all(s, "");
            let cleaned = md_badge_re().replace_all(&no_html, "").trim().to_string();
            if cleaned.is_empty()
                || cleaned.starts_with("http")
                || cleaned.chars().all(|c| matches!(c, '-' | '=' | '_' | '*'))
            {
                continue;
            }
            if cleaned.starts_with('#') {
                if heading.is_empty() {
                    heading = cleaned.trim_start_matches('#').trim().to_string();
                }
                continue;
            }
            if blurb.is_empty() {
                blurb = cleaned.trim_matches(|c| c == '_' || c == '*').to_string();
                break;
            }
        }
        let combined = if !heading.is_empty()
            && !blurb.is_empty()
            && !blurb.to_lowercase().contains(&heading.to_lowercase())
        {
            format!("{heading}: {blurb}")
        } else if !blurb.is_empty() {
            blurb
        } else {
            heading
        };
        let compact = combined.split_whitespace().collect::<Vec<_>>().join(" ");
        return trunc_chars(&compact, 140);
    }
    String::new()
}

fn extract_open_todos(project_dir: &Path, max_todos: usize) -> (usize, Vec<String>) {
    let mut total = 0;
    let mut sample = Vec::new();
    let re = unchecked_re();
    for name in TODO_FILENAMES {
        let p = project_dir.join(name);
        if !p.is_file() {
            continue;
        }
        let Ok(text) = fs::read_to_string(&p) else {
            continue;
        };
        for line in text.lines().take(250) {
            if let Some(cap) = re.captures(line) {
                total += 1;
                if sample.len() < max_todos {
                    let item = cap[1].split_whitespace().collect::<Vec<_>>().join(" ");
                    sample.push(trunc_chars(&item, 90));
                }
            }
        }
    }
    (total, sample)
}

fn extract_vcs_info(project_dir: &Path) -> (String, String) {
    if project_dir.join(".jj").exists() {
        let mut note = String::new();
        // Run jj from inside repo cwd (never -R)
        if let Ok(out) = Command::new("jj")
            .args([
                "--no-pager",
                "log",
                "-r",
                "@",
                "--no-graph",
                "-T",
                "description.first_line() ++ \"\\n\"",
            ])
            .current_dir(project_dir)
            .output()
        {
            if out.status.success() {
                let s = String::from_utf8_lossy(&out.stdout);
                if let Some(first) = s.trim().lines().next() {
                    note = first.chars().take(120).collect();
                }
            }
        }
        return ("jj".into(), note);
    }

    let git_dir = project_dir.join(".git");
    if git_dir.exists() {
        let mut note = String::new();
        let msg_file = git_dir.join("COMMIT_EDITMSG");
        if msg_file.is_file() {
            if let Ok(text) = fs::read_to_string(&msg_file) {
                for line in text.lines() {
                    let s = line.trim();
                    if !s.is_empty() && !s.starts_with('#') {
                        note = s.chars().take(120).collect();
                        break;
                    }
                }
            }
        }
        return ("git".into(), note);
    }

    ("none".into(), String::new())
}

fn mtime_secs(path: &Path) -> Option<f64> {
    fs::metadata(path)
        .ok()?
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs_f64())
}

fn walk_activity(
    root: &Path,
    dir: &Path,
    depth: usize,
    max_depth: usize,
    latest: &mut f64,
    recent: &mut Vec<(f64, String)>,
) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().to_string();
        if path.is_dir() {
            if depth >= max_depth || name.starts_with('.') || SKIP_DIRS.contains(&name.as_str()) {
                continue;
            }
            walk_activity(root, &path, depth + 1, max_depth, latest, recent);
        } else {
            if name.starts_with('.') && name != ".env.example" {
                continue;
            }
            if let Some(ts) = mtime_secs(&path) {
                if ts > *latest {
                    *latest = ts;
                }
                if let Ok(rel) = path.strip_prefix(root) {
                    recent.push((ts, rel.to_string_lossy().to_string()));
                }
            }
        }
    }
}

fn latest_project_activity(project_dir: &Path, max_depth: usize) -> (f64, Vec<String>) {
    let mut latest = mtime_secs(project_dir).unwrap_or(0.0);
    let mut recent = Vec::new();
    walk_activity(project_dir, project_dir, 0, max_depth, &mut latest, &mut recent);
    recent.sort_by(|a, b| b.0.partial_cmp(&a.0).unwrap_or(std::cmp::Ordering::Equal));
    let files = recent.into_iter().take(3).map(|(_, p)| p).collect();
    (latest, files)
}

pub fn scan_code_projects(
    roots: &[String],
    lookback_days: i64,
    max_items: usize,
    ignore_names: &[String],
    now_utc: Option<DateTime<Utc>>,
) -> Vec<ScannedProject> {
    let ref_dt = now_utc.unwrap_or_else(utc_now);
    let cutoff_ts = (ref_dt - Duration::days(lookback_days)).timestamp() as f64;
    let ignored: HashSet<String> = ignore_names
        .iter()
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();

    let mut results = Vec::new();
    for root_raw in roots {
        let root = expand_tilde(root_raw);
        let Ok(rd) = fs::read_dir(&root) else {
            continue;
        };
        let mut children: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
        children.sort();
        for child in children {
            if !child.is_dir() {
                continue;
            }
            let Some(name_os) = child.file_name() else {
                continue;
            };
            let name = name_os.to_string_lossy().to_string();
            if name.starts_with('.') || ignored.contains(&name.to_lowercase()) {
                continue;
            }
            let (latest_ts, recent_files) = latest_project_activity(&child, 3);
            if latest_ts < cutoff_ts {
                continue;
            }
            let dt = DateTime::<Utc>::from_timestamp(latest_ts as i64, 0).unwrap_or(ref_dt);
            let days_ago = ((ref_dt - dt).num_seconds() / 86400).max(0);
            let (vcs, latest_note) = extract_vcs_info(&child);
            let (todo_count, todo_sample) = extract_open_todos(&child, 3);
            let gist = extract_readme_gist(&child);
            results.push(ScannedProject {
                name,
                path: child.to_string_lossy().to_string(),
                last_modified: format_iso(dt),
                last_day: dt.format("%Y-%m-%d").to_string(),
                days_ago,
                vcs,
                latest_note,
                readme_gist: gist,
                recent_files,
                open_todo_count: todo_count,
                open_todos: todo_sample,
            });
        }
    }
    results.sort_by(|a, b| b.last_modified.cmp(&a.last_modified));
    results.truncate(max_items);
    results
}

pub fn scan_antigravity_conversations(
    dispatcher: Option<&dyn AgentDispatcher>,
    lookback_days: i64,
    max_items: usize,
    now_utc: Option<DateTime<Utc>>,
) -> Vec<ScannedConversation> {
    let Some(disp) = dispatcher else {
        return Vec::new();
    };
    let raw = disp.list_conversations(40, false);
    if raw.is_empty() {
        return Vec::new();
    }
    let ref_dt = now_utc.unwrap_or_else(utc_now);
    let cutoff = ref_dt - Duration::days(lookback_days);
    let mut out = Vec::new();

    for conv in raw {
        let mut tags = Vec::new();
        for ptr in ["/metadata/tags", "/annotations/tags"] {
            if let Some(arr) = conv.pointer(ptr).and_then(|v| v.as_array()) {
                for t in arr {
                    if let Some(s) = t.as_str() {
                        tags.push(s.to_lowercase());
                    }
                }
            }
        }
        if tags.iter().any(|t| t == "baldric" || t == "autag") {
            continue;
        }
        let title = conv
            .pointer("/annotations/title")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let summary = conv
            .pointer("/state/summary")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let display = if !title.is_empty() {
            title
        } else if !summary.is_empty() {
            summary.clone()
        } else {
            "(untitled conversation)".to_string()
        };
        let lower_d = display.to_lowercase();
        if lower_d.starts_with("baldric ") || lower_d.starts_with("autag ") {
            continue;
        }
        let upd_raw = conv
            .pointer("/state/updateTime")
            .or_else(|| conv.pointer("/metadata/createTime"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if !upd_raw.is_empty() {
            if let Ok(dt) = parse_iso(&upd_raw) {
                if dt < cutoff {
                    continue;
                }
            }
        }
        let upd_day = if upd_raw.len() >= 10 {
            upd_raw[..10].to_string()
        } else {
            ref_dt.format("%Y-%m-%d").to_string()
        };
        out.push(ScannedConversation {
            id: conv
                .get("id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            title: display.chars().take(110).collect(),
            summary: summary.chars().take(160).collect(),
            update_time: upd_raw,
            update_day: upd_day,
            pinned: conv
                .pointer("/annotations/pinned")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            starred: conv
                .pointer("/annotations/starred")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            project_id: conv
                .pointer("/metadata/projectId")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            run_state: conv
                .pointer("/state/runState")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
        });
    }
    out.sort_by(|a, b| b.update_time.cmp(&a.update_time));
    out.truncate(max_items);
    out
}

pub fn compute_pulse_fingerprint(
    projects: &[ScannedProject],
    conversations: &[ScannedConversation],
) -> String {
    let canonical = json!({
        "projects": projects.iter().map(|p| json!({
            "name": p.name,
            "last_day": p.last_day,
            "latest_note": p.latest_note,
            "open_todo_count": p.open_todo_count,
            "readme_gist": p.readme_gist,
        })).collect::<Vec<_>>(),
        "conversations": conversations.iter().map(|c| json!({
            "id": c.id,
            "title": c.title,
            "update_day": c.update_day,
        })).collect::<Vec<_>>(),
    });
    let raw = serde_json::to_string(&canonical).unwrap_or_default();
    let hex = format!("{:x}", Sha256::digest(raw.as_bytes()));
    hex[..16].to_string()
}

pub fn render_active_projects_topic(
    projects: &[ScannedProject],
    conversations: &[ScannedConversation],
    max_lines: usize,
) -> String {
    let mut lines = vec![
        "# Active Side Projects & Recent Threads".to_string(),
        "<!-- Auto-refreshed in place by baldric ProjectsPulseSource. Kept <= 150 lines. -->".into(),
        String::new(),
        "## Recent Local Code Projects".into(),
    ];
    if projects.is_empty() {
        lines.push("- No recently modified local projects found.".into());
    } else {
        for p in projects {
            let mut bits = vec![format!("**{}**", p.name)];
            if !p.readme_gist.is_empty() {
                bits.push(format!("— {}", p.readme_gist));
            }
            let mut details = Vec::new();
            if !p.latest_note.is_empty() {
                details.push(format!("last note: \"{}\"", p.latest_note));
            }
            if p.open_todo_count > 0 {
                details.push(format!("{} open TODO(s)", p.open_todo_count));
            } else if !p.recent_files.is_empty() {
                let f: Vec<&str> = p.recent_files.iter().take(2).map(String::as_str).collect();
                details.push(format!("touched: {}", f.join(", ")));
            }
            let detail_str = if details.is_empty() {
                String::new()
            } else {
                format!(" ({})", details.join("; "))
            };
            lines.push(format!(
                "- {}{} #time:{} (src: {})",
                bits.join(" "),
                detail_str,
                p.last_day,
                p.path
            ));
        }
    }
    if !conversations.is_empty() {
        lines.push(String::new());
        lines.push("## Recent Antigravity Conversations".into());
        for c in conversations {
            let mut badges = Vec::new();
            if c.pinned {
                badges.push("pinned");
            }
            if c.starred {
                badges.push("starred");
            }
            let bstr = if badges.is_empty() {
                String::new()
            } else {
                format!(" [{}]", badges.join(", "))
            };
            let short_id: String = c.id.chars().take(8).collect();
            lines.push(format!(
                "- **{}**{} #time:{} (src: agy:{})",
                c.title, bstr, c.update_day, short_id
            ));
        }
    }
    if lines.len() > max_lines && max_lines > 1 {
        lines.truncate(max_lines - 1);
        lines.push("- _(truncated to stay under 150-line topic cap)_".into());
    }
    lines.join("\n").trim_end().to_string() + "\n"
}

pub fn format_projects_telegram(
    projects: &[ScannedProject],
    conversations: &[ScannedConversation],
) -> String {
    let mut lines = vec!["**Active Side Projects & Recent Threads**".to_string()];
    if projects.is_empty() {
        lines.push("- No recent local projects in configured roots.".into());
    } else {
        for p in projects.iter().take(8) {
            let age = if p.days_ago == 0 {
                "today".into()
            } else {
                format!("{}d ago", p.days_ago)
            };
            let gist = if p.readme_gist.is_empty() {
                String::new()
            } else {
                format!(" — {}", p.readme_gist.chars().take(75).collect::<String>())
            };
            let todos = if p.open_todo_count > 0 {
                format!(" _({} TODOs)_", p.open_todo_count)
            } else {
                String::new()
            };
            lines.push(format!("- `{}` ({}){}{}", p.name, age, gist, todos));
        }
    }
    if !conversations.is_empty() {
        lines.push(String::new());
        lines.push("**Recent Antigravity Threads**".into());
        for c in conversations.iter().take(6) {
            lines.push(format!("- {} ({})", c.title, c.update_day));
        }
    }
    lines.join("\n")
}

pub fn extract_conversation_window(
    brain_dir: &str,
    conversation_id: &str,
    after_step: i64,
) -> (i64, Vec<ConversationTurn>, Vec<String>, Vec<String>) {
    let transcript = expand_tilde(brain_dir)
        .join(conversation_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript.jsonl");
    if !transcript.is_file() {
        return (after_step, Vec::new(), Vec::new(), Vec::new());
    }
    let Ok(raw) = fs::read_to_string(&transcript) else {
        return (after_step, Vec::new(), Vec::new(), Vec::new());
    };

    let mut max_step = after_step;
    let mut user_turns: Vec<(i64, String)> = Vec::new();
    let mut assistant_turns: Vec<(i64, String)> = Vec::new();
    let ureq_re = user_request_re();

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let step = obj.get("step_index").and_then(|v| v.as_i64()).unwrap_or(-1);
        if step <= after_step {
            continue;
        }
        if step > max_step {
            max_step = step;
        }
        let source = obj.get("source").and_then(|v| v.as_str()).unwrap_or("");
        let typ = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let content = obj.get("content").and_then(|v| v.as_str()).unwrap_or("").trim();
        if content.is_empty() {
            continue;
        }

        if source == "USER_EXPLICIT" || typ == "USER_INPUT" {
            let extracted: Vec<String> = ureq_re
                .captures_iter(content)
                .map(|c| c[1].trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            let joined = if extracted.is_empty() {
                content.to_string()
            } else {
                extracted.join("\n")
            };
            let clean = joined.split_whitespace().collect::<Vec<_>>().join(" ");
            if !clean.is_empty() {
                user_turns.push((step, clean.chars().take(450).collect()));
            }
        } else if source == "MODEL"
            && typ == "PLANNER_RESPONSE"
            && obj
                .get("tool_calls")
                .and_then(|v| v.as_array())
                .map(|a| a.is_empty())
                .unwrap_or(true)
        {
            let clean = content.split_whitespace().collect::<Vec<_>>().join(" ");
            if !clean.is_empty() {
                assistant_turns.push((step, clean.chars().take(600).collect()));
            }
        }
    }

    let u_tail_start = user_turns.len().saturating_sub(4);
    let a_tail_start = assistant_turns.len().saturating_sub(2);
    let mut selected: Vec<(i64, &str, String)> = Vec::new();
    for (s, t) in &user_turns[u_tail_start..] {
        selected.push((*s, "user", t.clone()));
    }
    for (s, t) in &assistant_turns[a_tail_start..] {
        selected.push((*s, "assistant", t.clone()));
    }
    selected.sort_by_key(|item| item.0);

    let mut tail_out = Vec::new();
    let mut used = 0usize;
    for (_step, role, text) in selected {
        if used + text.len() > 2000 && !tail_out.is_empty() {
            break;
        }
        used += text.len();
        tail_out.push(ConversationTurn {
            role: role.to_string(),
            text,
        });
    }

    let wide_start = user_turns.len().saturating_sub(40);
    let mut wide_users = Vec::new();
    let mut used_u = 0usize;
    for (_step, text) in &user_turns[wide_start..] {
        if used_u + text.len() > 4500 && !wide_users.is_empty() {
            break;
        }
        used_u += text.len();
        wide_users.push(text.clone());
    }

    let final_replies: Vec<String> = assistant_turns[a_tail_start..]
        .iter()
        .map(|(_, t)| t.clone())
        .collect();

    (max_step, tail_out, wide_users, final_replies)
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HarvestedReply {
    pub max_step: i64,
    pub reply_text: String,
    pub is_final_reply: bool,
    pub model_steps: usize,
    pub pending_tool: String,
    pub ends_on_tool_result: bool,
    pub last_error: String,
}

fn unwrap_tool_arg_str(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            if let Ok(Value::String(inner)) = serde_json::from_str::<Value>(trimmed) {
                let inner_trimmed = inner.trim();
                if !inner_trimmed.is_empty() {
                    return Some(inner_trimmed.to_string());
                }
            }
            Some(trimmed.to_string())
        }
        _ => None,
    }
}

fn tool_arg_is_true(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => {
            let t = s.trim().trim_matches('"');
            t.eq_ignore_ascii_case("true")
        }
        _ => false,
    }
}

fn format_tool_call_names(calls: &[Value]) -> String {
    let names: Vec<String> = calls
        .iter()
        .filter_map(|tc| {
            let name = tc
                .get("name")
                .or_else(|| tc.pointer("/function/name"))
                .and_then(|v| v.as_str())?;
            let args = tc.get("args").or_else(|| tc.pointer("/function/arguments"));
            if name == "run_command"
                && tool_arg_is_true(args.and_then(|a| a.get("BypassSandbox")))
            {
                Some("run_command (BypassSandbox)".to_string())
            } else {
                Some(name.to_string())
            }
        })
        .collect();
    if names.is_empty() {
        "tool_call".into()
    } else {
        names.join(", ")
    }
}

fn extract_user_facing_tool_reply(calls: &[Value]) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    for tc in calls {
        let name = tc
            .get("name")
            .or_else(|| tc.pointer("/function/name"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let args = tc.get("args").or_else(|| tc.pointer("/function/arguments"));
        match name {
            "notify_user" => {
                if let Some(msg) = args
                    .and_then(|a| a.get("Message").or_else(|| a.get("message")))
                    .and_then(unwrap_tool_arg_str)
                {
                    parts.push(msg);
                }
            }
            "ask_question" => {
                if let Some(qval) = args.and_then(|a| a.get("questions")) {
                    let parsed_arr: Option<Vec<Value>> = match qval {
                        Value::Array(arr) => Some(arr.clone()),
                        Value::String(s) => serde_json::from_str::<Value>(s)
                            .ok()
                            .and_then(|v| match v {
                                Value::Array(arr) => Some(arr),
                                Value::String(inner) => serde_json::from_str::<Vec<Value>>(&inner).ok(),
                                _ => None,
                            }),
                        _ => None,
                    };
                    if let Some(qs) = parsed_arr {
                        for q in qs {
                            let qtext = q.get("question").and_then(|v| v.as_str()).unwrap_or("").trim();
                            if qtext.is_empty() {
                                continue;
                            }
                            let opts: Vec<&str> = q
                                .get("options")
                                .and_then(|v| v.as_array())
                                .map(|arr| arr.iter().filter_map(|o| o.as_str()).collect())
                                .unwrap_or_default();
                            if opts.is_empty() {
                                parts.push(format!("Question: {qtext}"));
                            } else {
                                parts.push(format!("Question: {qtext}\nOptions: {}", opts.join(" | ")));
                            }
                        }
                    }
                }
            }
            "ask_custom_permission" => {
                if let Some(grant) = args
                    .and_then(|a| a.get("Grant").or_else(|| a.get("grant")))
                    .and_then(unwrap_tool_arg_str)
                {
                    parts.push(format!("Permission requested: {grant}"));
                }
            }
            _ => {}
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n\n"))
    }
}

/// Inspect a conversation's transcript strictly after `after_step` and extract the latest
/// assistant reply along with liveness/finality metadata so `baldricd` can distinguish
/// transcript flush lag and pending tool approvals from truly silent idle conversations.
pub fn inspect_assistant_reply(
    brain_dir: &str,
    conversation_id: &str,
    after_step: i64,
    max_chars: usize,
) -> HarvestedReply {
    let logs_dir = expand_tilde(brain_dir)
        .join(conversation_id)
        .join(".system_generated")
        .join("logs");
    let primary = logs_dir.join("transcript.jsonl");
    let transcript = if primary.is_file() {
        primary
    } else {
        let full = logs_dir.join("transcript_full.jsonl");
        if full.is_file() {
            full
        } else {
            return HarvestedReply {
                max_step: after_step,
                ..Default::default()
            };
        }
    };
    let Ok(raw) = fs::read_to_string(&transcript) else {
        return HarvestedReply {
            max_step: after_step,
            ..Default::default()
        };
    };

    let mut max_step = after_step;
    let mut final_reply = String::new();
    let mut any_model_reply = String::new();
    let mut is_final_reply = false;
    let mut model_steps: usize = 0;
    let mut pending_tool = String::new();
    let mut ends_on_tool_result = false;
    let mut last_error = String::new();

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let step = obj.get("step_index").and_then(|v| v.as_i64()).unwrap_or(-1);
        if step <= after_step {
            continue;
        }
        if step > max_step {
            max_step = step;
        }
        let source = obj.get("source").and_then(|v| v.as_str()).unwrap_or("");
        let typ = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let status = obj.get("status").and_then(|v| v.as_str()).unwrap_or("");
        if status == "ERROR" {
            if let Some(err) = obj.get("error").and_then(|v| v.as_str()) {
                let t = err.trim();
                if !t.is_empty() {
                    last_error = trunc_chars(t, 300);
                }
            }
        }

        if typ == "PLANNER_RESPONSE" && (source.is_empty() || source == "MODEL") {
            model_steps += 1;
            ends_on_tool_result = false;
            let content = obj
                .get("content")
                .or_else(|| obj.get("text"))
                .or_else(|| obj.get("response"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            let calls = obj.get("tool_calls").and_then(|v| v.as_array());
            let no_tools = calls.map(|a| a.is_empty()).unwrap_or(true);

            if !content.is_empty() {
                any_model_reply = content.to_string();
                last_error.clear();
                if no_tools {
                    final_reply = content.to_string();
                    is_final_reply = true;
                }
            }

            if let Some(arr) = calls.filter(|a| !a.is_empty()) {
                if let Some(user_msg) = extract_user_facing_tool_reply(arr) {
                    final_reply = user_msg;
                    is_final_reply = true;
                    pending_tool.clear();
                    last_error.clear();
                } else {
                    pending_tool = format_tool_call_names(arr);
                }
            } else {
                pending_tool.clear();
            }
        } else if typ == "GENERIC" || typ.contains("TOOL") || source == "TOOL" {
            pending_tool.clear();
            ends_on_tool_result = true;
        } else if typ == "USER_INPUT" || source == "USER_EXPLICIT" {
            pending_tool.clear();
            ends_on_tool_result = false;
        }
    }

    let chosen = if !final_reply.is_empty() {
        final_reply
    } else {
        any_model_reply
    };

    HarvestedReply {
        max_step,
        reply_text: trunc_chars(&chosen, max_chars),
        is_final_reply,
        model_steps,
        pending_tool,
        ends_on_tool_result,
        last_error,
    }
}

/// Harvest the latest assistant reply from a conversation's transcript after `after_step`.
/// Used when a delegated cross-repo worker reaches `RUN_STATE_IDLE` so Baldric can report back
/// without requiring cross-sandbox permissions inside the target repo workspace.
pub fn extract_latest_assistant_reply(
    brain_dir: &str,
    conversation_id: &str,
    after_step: i64,
    max_chars: usize,
) -> (i64, String) {
    let h = inspect_assistant_reply(brain_dir, conversation_id, after_step, max_chars);
    (h.max_step, h.reply_text)
}

#[derive(Debug, Clone, Default)]
pub struct TranscriptLiveness {
    pub last_step: i64,
    pub mtime_age_sec: Option<i64>,
    pub pending_tool: String,
    pub last_model_text: String,
}

/// Inspect a running conversation's transcript.jsonl for stall/permission-wait detection (0 tokens).
/// Identifies whether the most recent step is an unanswered tool call (e.g. waiting on human approval).
pub fn inspect_transcript_liveness(
    brain_dir: &str,
    conversation_id: &str,
) -> TranscriptLiveness {
    let transcript = expand_tilde(brain_dir)
        .join(conversation_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript.jsonl");
    if !transcript.is_file() {
        return TranscriptLiveness::default();
    }
    let mtime_age_sec = mtime_secs(&transcript).map(|mt| {
        let now_s = utc_now().timestamp() as f64;
        (now_s - mt).max(0.0) as i64
    });
    let Ok(raw) = fs::read_to_string(&transcript) else {
        return TranscriptLiveness {
            mtime_age_sec,
            ..Default::default()
        };
    };

    let mut last_step = -1;
    let mut pending_tool = String::new();
    let mut last_model_text = String::new();

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let step = obj.get("step_index").and_then(|v| v.as_i64()).unwrap_or(-1);
        if step > last_step {
            last_step = step;
        }
        let source = obj.get("source").and_then(|v| v.as_str()).unwrap_or("");
        let typ = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if source == "MODEL" && typ == "PLANNER_RESPONSE" {
            if let Some(c) = obj.get("content").and_then(|v| v.as_str()) {
                let t = c.trim();
                if !t.is_empty() {
                    last_model_text = trunc_chars(t, 240);
                }
            }
            if let Some(calls) = obj.get("tool_calls").and_then(|v| v.as_array()) {
                if !calls.is_empty() {
                    let names: Vec<String> = calls
                        .iter()
                        .filter_map(|tc| {
                            tc.get("name")
                                .or_else(|| tc.pointer("/function/name"))
                                .and_then(|v| v.as_str())
                                .map(str::to_string)
                        })
                        .collect();
                    pending_tool = if names.is_empty() {
                        "tool_call".into()
                    } else {
                        names.join(", ")
                    };
                } else {
                    pending_tool.clear();
                }
            } else {
                pending_tool.clear();
            }
        } else if typ.contains("TOOL") || source == "TOOL" || typ == "USER_INPUT" {
            pending_tool.clear();
        }
    }

    TranscriptLiveness {
        last_step,
        mtime_age_sec,
        pending_tool,
        last_model_text,
    }
}

#[derive(Debug, Clone, Default)]
pub struct TranscriptTokenUsage {
    pub model: String,
    pub end_step: i64,
    pub llm_steps: i64,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub output_tokens: i64,
}

/// Sum exact `input_tokens`, `cache_read_tokens`, and `output_tokens` from `PLANNER_RESPONSE`
/// lines in `transcript.jsonl` strictly after `after_step` (and optionally `<= up_to_step`).
pub fn extract_token_usage(
    brain_dir: &str,
    conversation_id: &str,
    after_step: i64,
    up_to_step: Option<i64>,
) -> TranscriptTokenUsage {
    let transcript = expand_tilde(brain_dir)
        .join(conversation_id)
        .join(".system_generated")
        .join("logs")
        .join("transcript.jsonl");
    if !transcript.is_file() {
        return TranscriptTokenUsage {
            end_step: after_step,
            ..Default::default()
        };
    }
    let Ok(raw) = fs::read_to_string(&transcript) else {
        return TranscriptTokenUsage {
            end_step: after_step,
            ..Default::default()
        };
    };

    let mut out = TranscriptTokenUsage {
        end_step: after_step,
        ..Default::default()
    };

    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(obj) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let step = obj.get("step_index").and_then(|v| v.as_i64()).unwrap_or(-1);
        if step <= after_step {
            continue;
        }
        if let Some(cap) = up_to_step {
            if step > cap {
                continue;
            }
        }
        if step > out.end_step {
            out.end_step = step;
        }
        let typ = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if typ != "PLANNER_RESPONSE" {
            continue;
        }
        let inp = obj.get("input_tokens").and_then(|v| v.as_i64()).unwrap_or(0);
        let cache = obj
            .get("cache_read_tokens")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let out_t = obj
            .get("output_tokens")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        if inp == 0 && cache == 0 && out_t == 0 {
            continue;
        }
        out.llm_steps += 1;
        out.input_tokens += inp;
        out.cache_read_tokens += cache;
        out.output_tokens += out_t;
        if let Some(m) = obj.get("model").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            out.model = m.to_string();
        }
    }

    out
}

pub fn render_projects_state_topic(rows: &[ProjectState], max_lines: usize) -> String {
    let mut lines = vec![
        "# Tracked Projects State".to_string(),
        "<!-- Persistent global state across active & paused projects. Auto-synced from baldric.db. -->".into(),
        String::new(),
    ];
    let groups = [
        ("Active Projects", "active"),
        ("Paused (With Leftovers / History)", "paused"),
        ("Parked", "parked"),
    ];
    let mut any_rows = false;
    for (heading, st) in groups {
        let bucket: Vec<&ProjectState> = rows.iter().filter(|p| p.status == st).collect();
        if bucket.is_empty() {
            continue;
        }
        any_rows = true;
        lines.push(format!("## {heading}"));
        for p in bucket {
            let day = if p.last_activity_at.len() >= 10 {
                &p.last_activity_at[..10]
            } else {
                "unknown"
            };
            let mut bits = vec![format!("**{}**", p.name)];
            if !p.summary.is_empty() {
                bits.push(format!("— {}", p.summary));
            }
            let mut details = Vec::new();
            if !p.current_state.is_empty() {
                details.push(format!("state: {}", p.current_state));
            }
            if !p.leftovers.is_empty() {
                details.push(format!("leftovers: {}", p.leftovers));
            }
            if !p.last_conv_title.is_empty() {
                details.push(format!("thread: \"{}\"", p.last_conv_title));
            }
            let detail_str = if details.is_empty() {
                String::new()
            } else {
                format!(" ({})", details.join("; "))
            };
            let src = if !p.path.is_empty() {
                p.path.clone()
            } else if !p.last_conv_id.is_empty() {
                format!("agy:{}", p.last_conv_id.chars().take(8).collect::<String>())
            } else {
                "tracked".into()
            };
            lines.push(format!(
                "- {}{} #time:{} (src: {})",
                bits.join(" "),
                detail_str,
                day,
                src
            ));
        }
        lines.push(String::new());
    }
    if !any_rows {
        lines.push("_No tracked projects yet._".into());
    }
    if lines.len() > max_lines && max_lines > 1 {
        lines.truncate(max_lines - 1);
        lines.push("- _(truncated to stay under 150-line topic cap)_".into());
    }
    lines.join("\n").trim_end().to_string() + "\n"
}

pub fn format_tracked_projects_telegram(rows: &[ProjectState]) -> String {
    if rows.is_empty() {
        return "No tracked projects yet.".into();
    }
    let mut lines = vec!["**Tracked Projects State**".to_string()];
    for p in rows.iter().take(12) {
        let day = &p.last_activity_at[..10.min(p.last_activity_at.len())];
        let mut extra = Vec::new();
        if !p.current_state.is_empty() {
            extra.push(p.current_state.chars().take(90).collect::<String>());
        }
        if !p.leftovers.is_empty() {
            extra.push(format!(
                "Leftovers: {}",
                p.leftovers.chars().take(100).collect::<String>()
            ));
        } else if extra.is_empty() && !p.summary.is_empty() {
            extra.push(p.summary.chars().take(80).collect::<String>());
        }
        let detail = if extra.is_empty() {
            String::new()
        } else {
            format!(" — {}", extra.join(" | "))
        };
        lines.push(format!("- `{}` [{}] ({}){}", p.name, p.status, day, detail));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    fn write_transcript(dir: &Path, cid: &str, lines: &[Value]) {
        let log_dir = dir.join(cid).join(".system_generated").join("logs");
        fs::create_dir_all(&log_dir).unwrap();
        let body = lines
            .iter()
            .map(|v| v.to_string())
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        fs::write(log_dir.join("transcript.jsonl"), body).unwrap();
    }

    #[test]
    fn inspect_reply_distinguishes_flushed_final_reply_from_tool_tail() {
        let dir = tempdir().unwrap();
        let brain = dir.path().to_string_lossy().to_string();
        let cid = "conv-flush";

        // Only tool call + GENERIC result flushed so far (final PLANNER_RESPONSE not yet on disk)
        write_transcript(
            dir.path(),
            cid,
            &[
                json!({"step_index": 10, "source": "MODEL", "type": "PLANNER_RESPONSE", "content": "Old reply"}),
                json!({"step_index": 11, "source": "USER_EXPLICIT", "type": "USER_INPUT", "content": "Run the binary"}),
                json!({"step_index": 12, "source": "MODEL", "type": "PLANNER_RESPONSE", "tool_calls": [{"name": "run_command", "args": {"CommandLine": "\"bin/baldric-reminders\""}}]}),
                json!({"step_index": 13, "source": "MODEL", "type": "GENERIC", "status": "DONE", "content": "Command exited with code 0."}),
            ],
        );
        let mid = inspect_assistant_reply(&brain, cid, 10, 2000);
        assert_eq!(mid.max_step, 13);
        assert!(!mid.is_final_reply);
        assert!(mid.reply_text.is_empty());
        assert!(mid.ends_on_tool_result);
        assert!(mid.pending_tool.is_empty());
        assert_eq!(mid.model_steps, 1);

        // Now final PLANNER_RESPONSE flushes at step 14
        write_transcript(
            dir.path(),
            cid,
            &[
                json!({"step_index": 10, "source": "MODEL", "type": "PLANNER_RESPONSE", "content": "Old reply"}),
                json!({"step_index": 11, "source": "USER_EXPLICIT", "type": "USER_INPUT", "content": "Run the binary"}),
                json!({"step_index": 12, "source": "MODEL", "type": "PLANNER_RESPONSE", "tool_calls": [{"name": "run_command", "args": {"CommandLine": "\"bin/baldric-reminders\""}}]}),
                json!({"step_index": 13, "source": "MODEL", "type": "GENERIC", "status": "DONE", "content": "Command exited with code 0."}),
                json!({"step_index": 14, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Triggered baldric-reminders — macOS prompt is up."}),
            ],
        );
        let done = inspect_assistant_reply(&brain, cid, 10, 2000);
        assert_eq!(done.max_step, 14);
        assert!(done.is_final_reply);
        assert_eq!(done.reply_text, "Triggered baldric-reminders — macOS prompt is up.");
        assert!(!done.ends_on_tool_result);
        assert_eq!(done.model_steps, 2);
    }

    #[test]
    fn inspect_reply_extracts_user_facing_tools_and_pending_bypass_sandbox() {
        let dir = tempdir().unwrap();
        let brain = dir.path().to_string_lossy().to_string();

        // 1) notify_user with double-encoded JSON string arg
        write_transcript(
            dir.path(),
            "conv-notify",
            &[json!({
                "step_index": 2,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "tool_calls": [{"name": "notify_user", "args": {"Message": "\"Please approve the macOS prompt.\""}}]
            })],
        );
        let h_notify = inspect_assistant_reply(&brain, "conv-notify", 1, 2000);
        assert!(h_notify.is_final_reply);
        assert_eq!(h_notify.reply_text, "Please approve the macOS prompt.");

        // 2) ask_question with JSON-encoded questions array
        write_transcript(
            dir.path(),
            "conv-ask",
            &[json!({
                "step_index": 2,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "tool_calls": [{"name": "ask_question", "args": {"questions": "[{\"question\":\"Which list?\",\"options\":[\"Foo\",\"Payments\"]}]"}}]
            })],
        );
        let h_ask = inspect_assistant_reply(&brain, "conv-ask", 1, 2000);
        assert!(h_ask.is_final_reply);
        assert!(h_ask.reply_text.contains("Which list?"));
        assert!(h_ask.reply_text.contains("Foo | Payments"));

        // 3) Unanswered run_command with BypassSandbox: true
        write_transcript(
            dir.path(),
            "conv-pending",
            &[json!({
                "step_index": 4,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "tool_calls": [{"name": "run_command", "args": {"CommandLine": "\"bin/baldric-reminders auth-request\"", "BypassSandbox": "true"}}]
            })],
        );
        let h_pend = inspect_assistant_reply(&brain, "conv-pending", 1, 2000);
        assert!(!h_pend.is_final_reply);
        assert!(h_pend.reply_text.is_empty());
        assert_eq!(h_pend.pending_tool, "run_command (BypassSandbox)");
    }
}
