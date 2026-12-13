//! Exact zero-token usage harvesting from Antigravity `transcript.jsonl` + local HTML dashboard.

use anyhow::Result;
use chrono::{Datelike, Duration};
use regex::Regex;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::Duration as StdDuration;

use crate::config::{expand_tilde, BaldricConfig};
use crate::db::{parse_iso, utc_now, utc_now_iso, BaldricDB, Run, RunTokenUsage};
use crate::memory::{parse_task_file, resolve_task_path};
use crate::projects::extract_token_usage;

const BALDRIC_AVATAR_JPG: &[u8] = include_bytes!("../assets/baldric-avatar.jpg");

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn baldric_avatar_data_uri() -> &'static str {
    static URI: OnceLock<String> = OnceLock::new();
    URI.get_or_init(|| format!("data:image/jpeg;base64,{}", encode_base64(BALDRIC_AVATAR_JPG)))
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct TokenBucket {
    pub key: String,
    pub runs: i64,
    pub llm_steps: i64,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub output_tokens: i64,
    pub cache_hit_pct: f64,
}

impl TokenBucket {
    fn add(&mut self, u: &RunTokenUsage) {
        self.runs += 1;
        self.llm_steps += u.llm_steps;
        self.input_tokens += u.input_tokens;
        self.cache_read_tokens += u.cache_read_tokens;
        self.output_tokens += u.output_tokens;
    }

    fn finalize(&mut self) {
        let total_in = self.input_tokens + self.cache_read_tokens;
        self.cache_hit_pct = if total_in > 0 {
            (self.cache_read_tokens as f64 * 100.0) / (total_in as f64)
        } else {
            0.0
        };
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct UsageSummary {
    pub window_label: String,
    pub since_day: Option<String>,
    pub totals: TokenBucket,
    pub by_role: Vec<TokenBucket>,
    pub by_model: Vec<TokenBucket>,
    pub by_day: Vec<TokenBucket>,
    pub by_week: Vec<TokenBucket>,
    pub by_task: Vec<TokenBucket>,
    pub by_thread: Vec<TokenBucket>,
    pub series: Vec<RunTokenUsage>,
    pub recent_runs: Vec<RunTokenUsage>,
}

fn run_id_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\brun-[0-9a-f]{10}\b").unwrap())
}

/// Scan `brain_dir/*/.system_generated/logs/transcript.jsonl` for Baldric-originated `USER_INPUT`
/// prompts and repair any finished runs in `baldric.db` whose `conversation_id` was misattributed
/// (e.g. when a ledger provenance UUID inside the prompt was mistakenly matched).
pub fn repair_misattributed_runs(cfg: &BaldricConfig, db: &BaldricDB) -> Result<usize> {
    let brain = expand_tilde(&cfg.brain_dir);
    let mut run_to_cid: HashMap<String, String> = HashMap::new();
    let mut baldric_cids: std::collections::HashSet<String> = std::collections::HashSet::new();

    if let Ok(rd) = fs::read_dir(&brain) {
        for entry in rd.flatten() {
            let dir = entry.path();
            if !dir.is_dir() {
                continue;
            }
            let Some(cid) = dir.file_name().map(|n| n.to_string_lossy().to_string()) else {
                continue;
            };
            let transcript = dir
                .join(".system_generated")
                .join("logs")
                .join("transcript.jsonl");
            if !transcript.is_file() {
                continue;
            }
            let Ok(raw) = fs::read_to_string(&transcript) else {
                continue;
            };
            for line in raw.lines() {
                if !line.contains("\"USER_INPUT\"") && !line.contains("\"USER_EXPLICIT\"") {
                    continue;
                }
                let Ok(obj) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                let content = obj.get("content").and_then(|v| v.as_str()).unwrap_or("");
                let is_baldric_prompt = content.contains("You are **baldric ")
                    || content.contains("[Baldric Overseer")
                    || content.contains("[Baldric Intake")
                    || content.contains("[Patched-through Telegram");
                if !is_baldric_prompt {
                    continue;
                }
                baldric_cids.insert(cid.clone());
                for m in run_id_re().find_iter(content) {
                    run_to_cid
                        .entry(m.as_str().to_string())
                        .or_insert_with(|| cid.clone());
                }
            }
        }
    }

    let finished = db.list_finished_runs(5000)?;
    let mut repaired = 0;
    for run in &finished {
        if run.role == "repo_worker" {
            continue;
        }
        let current = run.conversation_id.as_deref().unwrap_or("");
        if let Some(real_cid) = run_to_cid.get(&run.id) {
            if real_cid != current {
                db.attach_run_conversation(&run.id, real_cid)?;
                let _ = db.delete_run_token_usage(&run.id)?;
                repaired += 1;
            }
        } else if !current.is_empty() && !baldric_cids.contains(current) {
            // Conversation ID points to a non-Baldric interactive user chat (e.g. a leaked UUID).
            // Clear the bogus token usage entry so it cannot inflate Baldric's stats.
            if db.delete_run_token_usage(&run.id)? {
                let _ = db.attach_run_conversation(&run.id, "");
                repaired += 1;
            }
        }
    }
    Ok(repaired)
}

pub fn default_usage_html_path(cfg: &BaldricConfig) -> PathBuf {
    cfg.paths().home.join("reports").join("usage.html")
}

fn display_role(raw: &str) -> String {
    if raw == "intake" {
        "overseer".into()
    } else {
        raw.to_string()
    }
}

fn resolve_run_start_step_and_thread(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run: &Run,
) -> (Option<i64>, Option<i64>) {
    let mut start_step: Option<i64> = None;
    let mut thread_id: Option<i64> = None;

    if let Ok(Some(raw)) = db.get_kv(&format!("run_usage_meta:{}", run.id)) {
        if let Ok(v) = serde_json::from_str::<Value>(&raw) {
            start_step = v.get("start_step").and_then(|x| x.as_i64());
            thread_id = v.get("thread_id").and_then(|x| x.as_i64());
        }
    }

    for prefix in ["repo_run:", "worker_run:"] {
        if start_step.is_some() && thread_id.is_some() {
            break;
        }
        if let Ok(Some(raw)) = db.get_kv(&format!("{prefix}{}", run.id)) {
            if let Ok(v) = serde_json::from_str::<Value>(&raw) {
                if start_step.is_none() {
                    start_step = v.get("prev_step").and_then(|x| x.as_i64());
                }
                if thread_id.is_none() {
                    thread_id = v.get("thread_id").and_then(|x| x.as_i64());
                }
            }
        }
    }

    if thread_id.is_none() {
        if let Some(slug) = run.task_slug.as_deref().filter(|s| !s.is_empty()) {
            let p = resolve_task_path(&cfg.paths(), slug);
            if p.exists() {
                if let Ok(doc) = parse_task_file(&p) {
                    thread_id = doc.thread_id();
                }
            }
        }
    }

    (start_step, thread_id)
}

/// Record exact token usage for a single finished run by reading its `transcript.jsonl` step window.
pub fn record_run_usage(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run: &Run,
) -> Result<Option<RunTokenUsage>> {
    let Some(cid) = run.conversation_id.as_deref().filter(|s| !s.is_empty()) else {
        return Ok(None);
    };

    let (saved_start, thread_id) = resolve_run_start_step_and_thread(cfg, db, run);

    // If multiple runs share one conversation_id, avoid double counting by bounding step windows
    // against neighboring runs on the same conversation.
    let sibling_runs = db.list_runs_for_conversation(cid)?;
    let my_idx = sibling_runs.iter().position(|r| r.id == run.id);

    let mut after_step = saved_start.unwrap_or(-1);
    let mut up_to_step: Option<i64> = None;

    if let Some(idx) = my_idx {
        if saved_start.is_none() && idx > 0 {
            // Check prior sibling's recorded end_step if available
            let prev_id = &sibling_runs[idx - 1].id;
            if let Ok(existing) = db.list_run_token_usage(None, 5000) {
                if let Some(prev_u) = existing.iter().find(|u| &u.run_id == prev_id) {
                    after_step = prev_u.end_step;
                }
            }
        }
        if idx + 1 < sibling_runs.len() {
            let next_run = &sibling_runs[idx + 1];
            let (next_start, _) = resolve_run_start_step_and_thread(cfg, db, next_run);
            if let Some(ns) = next_start.filter(|s| *s >= 0) {
                up_to_step = Some(ns);
            }
        }
    }

    let extracted = extract_token_usage(&cfg.brain_dir, cid, after_step, up_to_step);
    let model = if !extracted.model.is_empty() {
        extracted.model
    } else {
        run.model.clone()
    };
    let day = if run.started_at.len() >= 10 {
        run.started_at[..10].to_string()
    } else {
        utc_now().format("%Y-%m-%d").to_string()
    };

    let usage = RunTokenUsage {
        run_id: run.id.clone(),
        conversation_id: cid.to_string(),
        role: display_role(&run.role),
        model,
        task_slug: run.task_slug.clone().unwrap_or_default(),
        thread_id,
        day,
        started_at: run.started_at.clone(),
        start_step: after_step,
        end_step: extracted.end_step,
        llm_steps: extracted.llm_steps,
        input_tokens: extracted.input_tokens,
        cache_read_tokens: extracted.cache_read_tokens,
        output_tokens: extracted.output_tokens,
        recorded_at: utc_now_iso(),
    };
    db.upsert_run_token_usage(&usage)?;
    Ok(Some(usage))
}

/// Harvest token usage for all finished runs not yet recorded in `run_token_usage`.
pub fn sync_unrecorded_usage(cfg: &BaldricConfig, db: &BaldricDB, limit: usize) -> Result<usize> {
    let runs = db.list_unrecorded_finished_runs(limit)?;
    let mut recorded = 0;
    for r in &runs {
        if let Some(u) = record_run_usage(cfg, db, r)? {
            if u.llm_steps > 0 {
                recorded += 1;
            }
        }
    }
    Ok(recorded)
}

fn iso_week_label(day: &str, started_at: &str) -> String {
    if let Ok(dt) = parse_iso(started_at) {
        let iw = dt.iso_week();
        return format!("{}-W{:02}", iw.year(), iw.week());
    }
    if let Ok(d) = chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d") {
        let iw = d.iso_week();
        return format!("{}-W{:02}", iw.year(), iw.week());
    }
    day.to_string()
}

pub fn summarize_usage(
    db: &BaldricDB,
    days: Option<i64>,
    window_label: &str,
) -> Result<UsageSummary> {
    let since_day = days.map(|d| {
        let cutoff = if d <= 1 {
            utc_now()
        } else {
            utc_now() - Duration::days(d - 1)
        };
        cutoff.format("%Y-%m-%d").to_string()
    });
    let rows = db.list_run_token_usage(since_day.as_deref(), 5000)?;
    let threads_map: HashMap<i64, String> = db
        .list_telegram_threads()
        .unwrap_or_default()
        .into_iter()
        .map(|th| {
            let label = if !th.title.is_empty() {
                format!("#{} ({})", th.thread_id, th.title)
            } else if !th.repo_name.is_empty() {
                format!("#{} ({})", th.thread_id, th.repo_name)
            } else if !th.topic_slug.is_empty() {
                format!("#{} ({})", th.thread_id, th.topic_slug)
            } else {
                format!("#{}", th.thread_id)
            };
            (th.thread_id, label)
        })
        .collect();

    let mut totals = TokenBucket {
        key: "total".into(),
        ..Default::default()
    };
    let mut role_map: BTreeMap<String, TokenBucket> = BTreeMap::new();
    let mut model_map: BTreeMap<String, TokenBucket> = BTreeMap::new();
    let mut day_map: BTreeMap<String, TokenBucket> = BTreeMap::new();
    let mut week_map: BTreeMap<String, TokenBucket> = BTreeMap::new();
    let mut task_map: BTreeMap<String, TokenBucket> = BTreeMap::new();
    let mut thread_map: BTreeMap<String, TokenBucket> = BTreeMap::new();

    for u in &rows {
        if u.llm_steps == 0 && u.input_tokens == 0 && u.cache_read_tokens == 0 && u.output_tokens == 0
        {
            continue;
        }
        totals.add(u);

        let role_key = display_role(&u.role);
        role_map
            .entry(role_key.clone())
            .or_insert_with(|| TokenBucket {
                key: role_key,
                ..Default::default()
            })
            .add(u);

        let model_key = if u.model.is_empty() {
            "unknown".into()
        } else {
            u.model.clone()
        };
        model_map
            .entry(model_key.clone())
            .or_insert_with(|| TokenBucket {
                key: model_key,
                ..Default::default()
            })
            .add(u);

        day_map
            .entry(u.day.clone())
            .or_insert_with(|| TokenBucket {
                key: u.day.clone(),
                ..Default::default()
            })
            .add(u);

        let wk = iso_week_label(&u.day, &u.started_at);
        week_map
            .entry(wk.clone())
            .or_insert_with(|| TokenBucket {
                key: wk,
                ..Default::default()
            })
            .add(u);

        if !u.task_slug.is_empty() {
            task_map
                .entry(u.task_slug.clone())
                .or_insert_with(|| TokenBucket {
                    key: u.task_slug.clone(),
                    ..Default::default()
                })
                .add(u);
        }

        if let Some(tid) = u.thread_id {
            let tlabel = threads_map
                .get(&tid)
                .cloned()
                .unwrap_or_else(|| format!("#{tid}"));
            thread_map
                .entry(tlabel.clone())
                .or_insert_with(|| TokenBucket {
                    key: tlabel,
                    ..Default::default()
                })
                .add(u);
        }
    }

    totals.finalize();
    let finalize_sorted = |map: BTreeMap<String, TokenBucket>, by_key_asc: bool| -> Vec<TokenBucket> {
        let mut v: Vec<TokenBucket> = map
            .into_values()
            .map(|mut b| {
                b.finalize();
                b
            })
            .collect();
        if !by_key_asc {
            v.sort_by(|a, b| {
                (b.input_tokens + b.output_tokens)
                    .cmp(&(a.input_tokens + a.output_tokens))
                    .then_with(|| b.cache_read_tokens.cmp(&a.cache_read_tokens))
            });
        }
        v
    };

    let non_empty_runs: Vec<RunTokenUsage> = rows
        .into_iter()
        .filter(|u| u.llm_steps > 0 || u.input_tokens > 0 || u.output_tokens > 0)
        .collect();
    let recent_runs: Vec<RunTokenUsage> = non_empty_runs.iter().take(50).cloned().collect();
    let mut series: Vec<RunTokenUsage> = non_empty_runs.into_iter().take(500).collect();
    series.reverse();

    Ok(UsageSummary {
        window_label: window_label.to_string(),
        since_day,
        totals,
        by_role: finalize_sorted(role_map, false),
        by_model: finalize_sorted(model_map, false),
        by_day: finalize_sorted(day_map, true),
        by_week: finalize_sorted(week_map, true),
        by_task: finalize_sorted(task_map, false),
        by_thread: finalize_sorted(thread_map, false),
        series,
        recent_runs,
    })
}

pub fn fmt_tok(n: i64) -> String {
    if n >= 1_000_000 {
        format!("{:.2}M", n as f64 / 1_000_000.0)
    } else if n >= 1_000 {
        format!("{:.1}k", n as f64 / 1_000.0)
    } else {
        n.to_string()
    }
}

pub fn format_usage_telegram(summary: &UsageSummary) -> String {
    let t = &summary.totals;
    if t.runs == 0 {
        return format!(
            "**Baldric Token Usage ({})**\nNo LLM token usage recorded in this window yet.",
            summary.window_label
        );
    }

    let mut lines = vec![
        format!("**Baldric Token Usage ({})**", summary.window_label),
        format!(
            "- **Total:** `{}` uncached in | `{}` cached (**{:.0}%** hit) | `{}` out ({} runs, {} steps)",
            fmt_tok(t.input_tokens),
            fmt_tok(t.cache_read_tokens),
            t.cache_hit_pct,
            fmt_tok(t.output_tokens),
            t.runs,
            t.llm_steps
        ),
    ];

    if !summary.by_role.is_empty() {
        lines.push(String::new());
        lines.push("**By Role**".into());
        for b in summary.by_role.iter().take(7) {
            lines.push(format!(
                "- `{}`: {} in / {} cached ({:.0}%) / {} out ({}x)",
                b.key,
                fmt_tok(b.input_tokens),
                fmt_tok(b.cache_read_tokens),
                b.cache_hit_pct,
                fmt_tok(b.output_tokens),
                b.runs
            ));
        }
    }

    if !summary.by_model.is_empty() {
        lines.push(String::new());
        lines.push("**By Model**".into());
        for b in summary.by_model.iter().take(6) {
            lines.push(format!(
                "- `{}`: {} in / {} cached ({:.0}%) / {} out ({}x)",
                b.key,
                fmt_tok(b.input_tokens),
                fmt_tok(b.cache_read_tokens),
                b.cache_hit_pct,
                fmt_tok(b.output_tokens),
                b.runs
            ));
        }
    }

    if !summary.by_task.is_empty() {
        lines.push(String::new());
        lines.push("**Top Tasks / Repos**".into());
        for b in summary.by_task.iter().take(5) {
            lines.push(format!(
                "- `{}`: {} in / {} cached / {} out ({}x)",
                b.key,
                fmt_tok(b.input_tokens),
                fmt_tok(b.cache_read_tokens),
                fmt_tok(b.output_tokens),
                b.runs
            ));
        }
    }

    lines.push(String::new());
    lines.push("_(Use `/usage today`, `/usage 7d`, `/usage 30d`, `/usage all`, or `/usage html` for the visual dashboard.)_".into());
    lines.join("\n")
}

pub fn format_usage_one_liner(summary: &UsageSummary) -> String {
    let t = &summary.totals;
    if t.runs == 0 {
        return "No recorded cloud LLM runs in the last 7 days.".into();
    }
    let top_role = summary
        .by_role
        .first()
        .map(|b| format!("; top role: `{}`", b.key))
        .unwrap_or_default();
    format!(
        "{} runs: {} uncached in, {} cached ({:.0}% cache hit), {} out{}",
        t.runs,
        fmt_tok(t.input_tokens),
        fmt_tok(t.cache_read_tokens),
        t.cache_hit_pct,
        fmt_tok(t.output_tokens),
        top_role
    )
}

/// Render the self-contained offline HTML usage dashboard as a String.
pub fn render_usage_html_string(db: &BaldricDB) -> Result<String> {
    let today = summarize_usage(db, Some(1), "Today")?;
    let d7 = summarize_usage(db, Some(7), "Last 7 Days")?;
    let d30 = summarize_usage(db, Some(30), "Last 30 Days")?;
    let all = summarize_usage(db, None, "All Time")?;
    let generated_at = utc_now_iso();

    let payload = json!({
        "generated_at": generated_at,
        "windows": {
            "today": today,
            "d7": d7,
            "d30": d30,
            "all": all,
        }
    });
    let data_json = serde_json::to_string(&payload)?.replace("</", "<\\/");
    let avatar_uri = baldric_avatar_data_uri();

    Ok(format!(
        r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Baldric Token Usage — A Cunning Ledger</title>
<link rel="icon" type="image/jpeg" href="{avatar_uri}">
<style>
  :root {{
    --bg: #f4eee1;
    --card: #fbf8f1;
    --border: #dfd5c0;
    --text: #1f1c16;
    --muted: #6e6554;
    --accent: #2c5e34;
    --accent-soft: #e6efe6;
    --brass: #9c7235;
    --brass-soft: rgba(156, 114, 53, 0.12);
    --uncached: #b45309;
    --cached: #2c5e34;
    --output: #2b547e;
    --bar-bg: #ebe3d2;
  }}
  @media (prefers-color-scheme: dark) {{
    :root {{
      --bg: #111310;
      --card: #181c17;
      --border: #2c3329;
      --text: #ece5d5;
      --muted: #9a9382;
      --accent: #6db375;
      --accent-soft: #1a2c1e;
      --brass: #c99b52;
      --brass-soft: rgba(201, 155, 82, 0.14);
      --uncached: #e59a3c;
      --cached: #5cb86b;
      --output: #6fa3d8;
      --bar-bg: #242a22;
    }}
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    padding: 28px 20px 64px;
    background: var(--bg);
    color: var(--text);
    font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    font-size: 14px;
    line-height: 1.5;
  }}
  .wrap {{ max-width: 1080px; margin: 0 auto; }}
  header {{
    display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
    gap: 14px; margin-bottom: 16px; padding-bottom: 16px;
    border-bottom: 1px solid var(--border);
  }}
  .brand {{ display: flex; align-items: center; gap: 14px; }}
  .avatar {{
    width: 68px; height: 68px; border-radius: 50%; object-fit: cover; flex-shrink: 0;
    border: 2px solid var(--brass);
    box-shadow: 0 0 0 3px var(--card), 0 0 0 4px var(--border), 0 4px 12px rgba(0, 0, 0, 0.14);
    cursor: pointer; transition: transform 0.18s ease;
  }}
  .avatar:hover {{ transform: rotate(-4deg) scale(1.04); }}
  .title-row {{ display: flex; align-items: center; gap: 9px; flex-wrap: wrap; }}
  h1 {{
    margin: 0; font-size: 24px; letter-spacing: -0.015em;
    font-family: Georgia, "Iowan Old Style", "Palatino Linotype", serif;
    font-weight: 700;
  }}
  .brass-tag {{
    font-size: 10px; font-weight: 700; letter-spacing: 0.08em; text-transform: uppercase;
    padding: 2px 7px; border-radius: 999px;
    color: var(--brass); background: var(--brass-soft); border: 1px solid var(--brass);
  }}
  .sub {{ color: var(--muted); font-size: 12px; margin-top: 3px; }}
  .sub em {{ font-family: Georgia, "Iowan Old Style", serif; color: var(--text); opacity: 0.85; }}
  .aide-note {{
    display: flex; align-items: baseline; gap: 10px;
    background: var(--card); border: 1px solid var(--border); border-left: 3px solid var(--brass);
    border-radius: 10px; padding: 10px 14px; margin-bottom: 16px;
    font-family: Georgia, "Iowan Old Style", serif; font-size: 13.5px; color: var(--text);
    cursor: pointer;
  }}
  .aide-note .aide-lbl {{
    font-family: Inter, -apple-system, sans-serif; font-size: 10px; font-weight: 700;
    text-transform: uppercase; letter-spacing: 0.08em; color: var(--brass); white-space: nowrap;
  }}
  .aide-note .aide-hint {{
    margin-left: auto; font-family: Inter, -apple-system, sans-serif;
    font-size: 11px; color: var(--muted); white-space: nowrap;
  }}
  .tabs {{ display: flex; gap: 6px; background: var(--card); border: 1px solid var(--border); padding: 4px; border-radius: 10px; }}
  .tab {{
    border: 0; background: transparent; color: var(--muted); padding: 6px 12px;
    border-radius: 7px; font-weight: 600; font-size: 13px; cursor: pointer;
  }}
  .tab.active {{ background: var(--accent-soft); color: var(--accent); }}
  .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 12px; margin-bottom: 18px; }}
  .card {{
    background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 16px;
  }}
  .kpi-label {{ color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: 0.04em; }}
  .kpi-val {{ font-size: 26px; font-weight: 700; margin-top: 4px; letter-spacing: -0.02em; }}
  .kpi-sub {{ color: var(--muted); font-size: 12px; margin-top: 2px; }}
  .grid2 {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 14px; margin-bottom: 14px; }}
  h2 {{ margin: 0 0 12px; font-size: 13px; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); }}
  .legend {{ display: flex; gap: 14px; font-size: 12px; color: var(--muted); margin-bottom: 8px; flex-wrap: wrap; }}
  .dot {{ display: inline-block; width: 10px; height: 10px; border-radius: 2px; margin-right: 5px; vertical-align: -1px; }}
  .bar-row {{ margin-bottom: 10px; }}
  .bar-head {{ display: flex; justify-content: space-between; font-size: 13px; margin-bottom: 4px; gap: 8px; }}
  .bar-key {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }}
  .bar-num {{ color: var(--muted); white-space: nowrap; font-size: 12px; }}
  .bar-track {{ height: 9px; background: var(--bar-bg); border-radius: 6px; overflow: hidden; display: flex; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ text-align: left; padding: 8px 6px; border-bottom: 1px solid var(--border); }}
  th {{ color: var(--muted); font-weight: 600; font-size: 11px; text-transform: uppercase; letter-spacing: 0.04em; }}
  td.num, th.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  code {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }}
  .pill {{ display: inline-block; padding: 2px 7px; border-radius: 999px; font-size: 11px; font-weight: 600; background: var(--accent-soft); color: var(--accent); }}
  .controls {{ display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 10px; }}
  .pills {{ display: flex; flex-wrap: wrap; gap: 5px; }}
  .fpill {{
    border: 1px solid var(--border); background: transparent; color: var(--muted);
    padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; cursor: pointer;
  }}
  .fpill.active {{ background: var(--accent-soft); color: var(--accent); border-color: var(--accent); }}
  .empty {{ color: var(--muted); font-style: italic; padding: 12px 0; }}
  svg.chart {{ width: 100%; height: 200px; display: block; }}
  svg.tschart {{ width: 100%; height: 240px; display: block; }}
  .hover-col {{ fill: transparent; cursor: crosshair; }}
  .hover-col:hover {{ fill: var(--accent); fill-opacity: 0.09; }}
  .bar-row {{ cursor: default; }}
  .bar-row:hover .bar-track {{ outline: 1px solid var(--accent); }}
  footer {{
    margin-top: 24px; padding-top: 14px; border-top: 1px solid var(--border);
    display: flex; justify-content: space-between; flex-wrap: wrap; gap: 8px;
    font-size: 12px; color: var(--muted);
    font-family: Georgia, "Iowan Old Style", serif;
  }}
  #tooltip {{
    position: fixed;
    pointer-events: none;
    z-index: 9999;
    display: none;
    background: var(--card);
    color: var(--text);
    border: 1px solid var(--brass);
    border-radius: 9px;
    padding: 9px 11px;
    font-size: 12px;
    line-height: 1.45;
    box-shadow: 0 8px 24px rgba(0, 0, 0, 0.22);
    min-width: 195px;
    max-width: 310px;
  }}
  #tooltip .tt-title {{ font-weight: 700; margin-bottom: 3px; }}
  #tooltip .tt-sub {{ color: var(--muted); font-size: 11px; margin-bottom: 6px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; word-break: break-all; }}
  #tooltip .tt-grid {{ display: grid; grid-template-columns: auto auto; gap: 2px 14px; font-variant-numeric: tabular-nums; }}
  #tooltip .tt-k {{ color: var(--muted); }}
  #tooltip .tt-v {{ text-align: right; font-weight: 600; }}
</style>
</head>
<body>
<div id="tooltip"></div>
<div class="wrap">
  <header>
    <div class="brand">
      <img class="avatar" id="baldric-avatar" src="{avatar_uri}" alt="Baldric" title="Click for another observation from Baldric">
      <div>
        <div class="title-row">
          <h1>Baldric&rsquo;s Token Ledger</h1>
          <span class="brass-tag" id="mode-badge">Live Ledger</span>
        </div>
        <div class="sub"><em>&ldquo;I have a cunning plan&rdquo;</em> &bull; Exact tally from Antigravity transcripts &bull; Updated <span id="gen"></span></div>
      </div>
    </div>
    <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
      <div class="tabs">
        <button class="tab" data-w="today">Today</button>
        <button class="tab active" data-w="d7">7 Days</button>
        <button class="tab" data-w="d30">30 Days</button>
        <button class="tab" data-w="all">All Time</button>
      </div>
      <button class="fpill" id="refresh-btn" title="Fetch live /api/usage">&#x21bb; Refresh</button>
    </div>
  </header>

  <div class="aide-note" id="aide-note" title="Click for another note from Baldric">
    <span class="aide-lbl">Baldric&rsquo;s Note</span>
    <span id="aide-text"></span>
    <span class="aide-hint">click to cycle</span>
  </div>

  <section class="kpis" id="kpis"></section>

  <section class="card" style="margin-bottom:14px;">
    <h2>Token Spend &amp; Cache Hit Time Series</h2>
    <div class="controls">
      <div class="pills" id="ts-role-pills"></div>
      <div class="pills">
        <button class="fpill active" data-tsmode="run">Per Run</button>
        <button class="fpill" data-tsmode="hour">Hourly</button>
        <button class="fpill" id="ts-cached-toggle">Include Cached</button>
      </div>
    </div>
    <div class="legend">
      <span><i class="dot" style="background:var(--uncached)"></i>Uncached Input</span>
      <span><i class="dot" style="background:var(--output)"></i>Output</span>
      <span id="ts-leg-cached" style="display:none"><i class="dot" style="background:var(--cached);opacity:0.45"></i>Cache Read</span>
      <span><i class="dot" style="background:var(--cached);height:3px;vertical-align:3px"></i>Cache Hit % (right axis)</span>
    </div>
    <div id="ts-chart"></div>
  </section>

  <section class="card" style="margin-bottom:14px;">
    <h2>Daily Ledger Volume</h2>
    <div class="legend">
      <span><i class="dot" style="background:var(--uncached)"></i>Uncached Input</span>
      <span><i class="dot" style="background:var(--cached)"></i>Cache Read</span>
      <span><i class="dot" style="background:var(--output)"></i>Output</span>
    </div>
    <div id="daily-chart"></div>
  </section>

  <section class="grid2">
    <div class="card"><h2>By Role</h2><div id="by-role"></div></div>
    <div class="card"><h2>By Model</h2><div id="by-model"></div></div>
  </section>

  <section class="grid2">
    <div class="card"><h2>Top Tasks &amp; Repos</h2><div id="by-task"></div></div>
    <div class="card"><h2>Weekly Rollup</h2><div id="by-week"></div></div>
  </section>

  <section class="card" style="margin-bottom:14px;">
    <h2>By Telegram Thread</h2>
    <div id="by-thread"></div>
  </section>

  <section class="card">
    <h2>Recent Dispatches</h2>
    <div id="recent-runs" style="overflow-x:auto;"></div>
  </section>

  <footer>
    <span>Audited by Baldric &mdash; brass, rivets &amp; Rust.</span>
    <span>Zero LLM tokens were harmed in the rendering of this ledger.</span>
  </footer>
</div>
<script>
let DATA = {data_json};
const fmt = n => n >= 1e6 ? (n/1e6).toFixed(2)+'M' : n >= 1e3 ? (n/1e3).toFixed(1)+'k' : String(n);
const fmtExact = n => Number(n || 0).toLocaleString('en-US');
const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}}[c]));

const TT = document.getElementById('tooltip');
const TT_ITEMS = new Map();
let TT_SEQ = 0;

function regTip(obj) {{
  const id = 't' + (++TT_SEQ);
  TT_ITEMS.set(id, obj);
  return id;
}}

function positionTip(e) {{
  const pad = 14;
  const rect = TT.getBoundingClientRect();
  let x = e.clientX + pad;
  let y = e.clientY + pad;
  if (x + rect.width > window.innerWidth - 8) x = Math.max(8, e.clientX - rect.width - pad);
  if (y + rect.height > window.innerHeight - 8) y = Math.max(8, e.clientY - rect.height - pad);
  TT.style.left = x + 'px';
  TT.style.top = y + 'px';
}}

function showTip(id, e) {{
  const d = TT_ITEMS.get(id);
  if (!d) return;
  const tot = d.input_tokens + d.cache_read_tokens + d.output_tokens;
  TT.innerHTML = `<div class="tt-title">${{esc(d.title)}}</div>` +
    (d.sub ? `<div class="tt-sub">${{esc(d.sub)}}</div>` : '') +
    `<div class="tt-grid">
      <span class="tt-k" style="color:var(--uncached)">Uncached in</span><span class="tt-v">${{fmtExact(d.input_tokens)}}</span>
      <span class="tt-k" style="color:var(--cached)">Cache read</span><span class="tt-v">${{fmtExact(d.cache_read_tokens)}} (${{d.cache_hit_pct.toFixed(1)}}%)</span>
      <span class="tt-k" style="color:var(--output)">Output</span><span class="tt-v">${{fmtExact(d.output_tokens)}}</span>
      <span class="tt-k">Total</span><span class="tt-v">${{fmtExact(tot)}}</span>
      <span class="tt-k">Runs</span><span class="tt-v">${{d.runs}}</span>
    </div>`;
  TT.style.display = 'block';
  positionTip(e);
}}

document.addEventListener('mousemove', e => {{
  const target = e.target && e.target.closest ? e.target.closest('[data-tip]') : null;
  if (target) {{
    showTip(target.getAttribute('data-tip'), e);
  }} else if (TT.style.display !== 'none') {{
    TT.style.display = 'none';
  }}
}});

function renderBars(el, items) {{
  if (!items || !items.length) {{ el.innerHTML = '<div class="empty">No data in this window.</div>'; return; }}
  const maxTot = Math.max(...items.map(b => b.input_tokens + b.cache_read_tokens + b.output_tokens), 1);
  el.innerHTML = items.slice(0, 12).map(b => {{
    const tid = regTip({{ title: b.key, sub: `${{b.llm_steps || 0}} LLM steps`, ...b }});
    const wIn = (b.input_tokens / maxTot * 100).toFixed(2);
    const wCa = (b.cache_read_tokens / maxTot * 100).toFixed(2);
    const wOut = (b.output_tokens / maxTot * 100).toFixed(2);
    return `<div class="bar-row" data-tip="${{tid}}">
      <div class="bar-head">
        <span class="bar-key">${{esc(b.key)}}</span>
        <span class="bar-num">${{fmt(b.input_tokens)}} in &middot; ${{fmt(b.cache_read_tokens)}} cached (${{b.cache_hit_pct.toFixed(0)}}%) &middot; ${{fmt(b.output_tokens)}} out &middot; ${{b.runs}}x</span>
      </div>
      <div class="bar-track">
        <div style="width:${{wIn}}%;background:var(--uncached)"></div>
        <div style="width:${{wCa}}%;background:var(--cached)"></div>
        <div style="width:${{wOut}}%;background:var(--output)"></div>
      </div>
    </div>`;
  }}).join('');
}}

function renderDailySvg(el, days) {{
  if (!days || !days.length) {{ el.innerHTML = '<div class="empty">No daily data in this window.</div>'; return; }}
  const slice = days.slice(-30);
  const W = 980, H = 190, padB = 26, padT = 12, padL = 6, padR = 6;
  const plotH = H - padB - padT;
  const maxTot = Math.max(...slice.map(d => d.input_tokens + d.cache_read_tokens + d.output_tokens), 1);
  const slot = (W - padL - padR) / slice.length;
  const bw = Math.max(8, Math.min(34, slot * 0.68));
  let rects = '';
  slice.forEach((d, i) => {{
    const colX = padL + i * slot;
    const x = colX + (slot - bw) / 2;
    const hIn = (d.input_tokens / maxTot) * plotH;
    const hCa = (d.cache_read_tokens / maxTot) * plotH;
    const hOut = (d.output_tokens / maxTot) * plotH;
    const yBase = H - padB;
    const yIn = yBase - hIn;
    const yCa = yIn - hCa;
    const yOut = yCa - hOut;
    const tid = regTip({{ title: d.key, sub: `${{d.llm_steps || 0}} LLM steps`, ...d }});
    rects += `<g>
      <rect x="${{x.toFixed(1)}}" y="${{yIn.toFixed(1)}}" width="${{bw.toFixed(1)}}" height="${{hIn.toFixed(1)}}" fill="var(--uncached)" rx="1"/>
      <rect x="${{x.toFixed(1)}}" y="${{yCa.toFixed(1)}}" width="${{bw.toFixed(1)}}" height="${{hCa.toFixed(1)}}" fill="var(--cached)" rx="1"/>
      <rect x="${{x.toFixed(1)}}" y="${{yOut.toFixed(1)}}" width="${{bw.toFixed(1)}}" height="${{hOut.toFixed(1)}}" fill="var(--output)" rx="1"/>
      <rect class="hover-col" data-tip="${{tid}}" x="${{colX.toFixed(1)}}" y="${{padT}}" width="${{slot.toFixed(1)}}" height="${{plotH}}"/>
    </g>`;
    if (slice.length <= 14 || i % Math.ceil(slice.length / 10) === 0 || i === slice.length - 1) {{
      rects += `<text x="${{(x + bw/2).toFixed(1)}}" y="${{H - 8}}" text-anchor="middle" fill="var(--muted)" font-size="10">${{d.key.slice(5)}}</text>`;
    }}
  }});
  el.innerHTML = `<svg class="chart" viewBox="0 0 ${{W}} ${{H}}" preserveAspectRatio="none">
    <line x1="0" y1="${{H - padB}}" x2="${{W}}" y2="${{H - padB}}" stroke="var(--border)" stroke-width="1"/>
    ${{rects}}
  </svg>`;
}}

function renderWeeks(el, weeks) {{
  if (!weeks || !weeks.length) {{ el.innerHTML = '<div class="empty">No weekly data.</div>'; return; }}
  el.innerHTML = `<table><thead><tr><th>Week</th><th class="num">Runs</th><th class="num">Uncached</th><th class="num">Cached</th><th class="num">Hit %</th><th class="num">Output</th></tr></thead><tbody>` +
    weeks.slice(-12).reverse().map(w => `<tr>
      <td><code>${{esc(w.key)}}</code></td>
      <td class="num">${{w.runs}}</td>
      <td class="num">${{fmt(w.input_tokens)}}</td>
      <td class="num">${{fmt(w.cache_read_tokens)}}</td>
      <td class="num">${{w.cache_hit_pct.toFixed(0)}}%</td>
      <td class="num">${{fmt(w.output_tokens)}}</td>
    </tr>`).join('') + `</tbody></table>`;
}}

function renderRuns(el, runs) {{
  if (!runs || !runs.length) {{ el.innerHTML = '<div class="empty">No runs recorded yet.</div>'; return; }}
  el.innerHTML = `<table><thead><tr><th>Time</th><th>Role</th><th>Model</th><th>Task / Repo</th><th>Thread</th><th class="num">Uncached</th><th class="num">Cached</th><th class="num">Output</th></tr></thead><tbody>` +
    runs.map(r => `<tr>
      <td><code>${{esc(r.started_at.slice(0, 16).replace('T',' '))}}</code></td>
      <td><span class="pill">${{esc(r.role)}}</span></td>
      <td><code>${{esc(r.model)}}</code></td>
      <td><code>${{esc(r.task_slug || '-')}}</code></td>
      <td><code>${{r.thread_id != null ? '#' + r.thread_id : '-'}}</code></td>
      <td class="num">${{fmt(r.input_tokens)}}</td>
      <td class="num">${{fmt(r.cache_read_tokens)}}</td>
      <td class="num">${{fmt(r.output_tokens)}}</td>
    </tr>`).join('') + `</tbody></table>`;
}}

let CUR_WIN = 'd7';
let TS_ROLE = 'all';
let TS_MODE = 'run';
let TS_INC_CACHED = false;
let NOTE_IDX = 0;

function baldricNotesFor(s) {{
  const t = s.totals;
  if (!t.runs) {{
    return [
      'All quiet on the switchboard, sir. Not a single token — nor turnip — spent in this window.',
      'The fountain pen is capped and the ledger sits spotless. Ready whenever you ring.'
    ];
  }}
  const topRole = (s.by_role && s.by_role[0]) ? s.by_role[0].key : 'the switchboard';
  const hit = t.cache_hit_pct.toFixed(1);
  const turnips = Math.max(1, Math.round(t.cache_read_tokens / 500000));
  const primary = t.cache_hit_pct >= 85
    ? `Splendid thrift, sir: ${{hit}}% served warm from the pantry cache. The switchboard is earning its keep.`
    : t.cache_hit_pct >= 60
      ? `Steady footing at ${{hit}}% cache hit. '${{topRole}}' takes the lion’s share of the ink; worth keeping an eye on cold reloads.`
      : `A spot of cold-start extravagance (${{hit}}% cache hit), sir — '${{topRole}}' is burning fresh ink. Time for a cunning plan.`;
  return [
    primary,
    `By my pocket watch and fountain pen: ${{fmtExact(t.runs)}} dispatches tallied across ${{fmtExact(t.llm_steps)}} steps — roughly ${{fmtExact(turnips)}} turnip${{turnips === 1 ? '' : 's'}} saved by prompt caching.`,
    `Top desk on the board is '${{topRole}}' (${{s.by_role && s.by_role[0] ? fmt(s.by_role[0].input_tokens) : '0'}} uncached in). Everything else is neatly filed in SQLite.`
  ];
}}

function renderAideNote(s) {{
  const notes = baldricNotesFor(s);
  document.getElementById('aide-text').textContent = notes[NOTE_IDX % notes.length];
}}

function buildTimeSeriesPoints(series) {{
  const filtered = TS_ROLE === 'all' ? series : series.filter(r => r.role === TS_ROLE);
  if (TS_MODE === 'run') {{
    return filtered.slice(-80).map(r => {{
      const tin = r.input_tokens + r.cache_read_tokens;
      return {{
        label: r.started_at.slice(5, 16).replace('T', ' '),
        sub: `${{r.role}} / ${{r.model}}${{r.task_slug ? ' / ' + r.task_slug : ''}}`,
        input_tokens: r.input_tokens,
        cache_read_tokens: r.cache_read_tokens,
        output_tokens: r.output_tokens,
        runs: 1,
        cache_hit_pct: tin > 0 ? (r.cache_read_tokens * 100 / tin) : 0,
      }};
    }});
  }}
  const map = new Map();
  filtered.forEach(r => {{
    const hr = r.started_at.slice(0, 13) + ':00';
    let b = map.get(hr);
    if (!b) {{
      b = {{ label: hr.slice(5).replace('T', ' '), sub: hr, input_tokens: 0, cache_read_tokens: 0, output_tokens: 0, runs: 0 }};
      map.set(hr, b);
    }}
    b.input_tokens += r.input_tokens;
    b.cache_read_tokens += r.cache_read_tokens;
    b.output_tokens += r.output_tokens;
    b.runs += 1;
  }});
  return Array.from(map.values()).slice(-72).map(b => {{
    const tin = b.input_tokens + b.cache_read_tokens;
    b.cache_hit_pct = tin > 0 ? (b.cache_read_tokens * 100 / tin) : 0;
    return b;
  }});
}}

function renderTimeSeries(el, series) {{
  const pts = buildTimeSeriesPoints(series || []);
  document.getElementById('ts-leg-cached').style.display = TS_INC_CACHED ? '' : 'none';
  if (!pts.length) {{ el.innerHTML = '<div class="empty">No runs match this filter.</div>'; return; }}
  const W = 980, H = 230, padL = 50, padR = 40, padT = 14, padB = 34;
  const plotW = W - padL - padR, plotH = H - padT - padB;
  const valOf = p => p.input_tokens + p.output_tokens + (TS_INC_CACHED ? p.cache_read_tokens : 0);
  const maxVal = Math.max(...pts.map(valOf), 1);
  const slot = plotW / pts.length;
  const bw = Math.max(4, Math.min(24, slot * 0.65));

  let grid = '';
  [0, 0.5, 1].forEach(f => {{
    const y = padT + plotH * (1 - f);
    grid += `<line x1="${{padL}}" y1="${{y.toFixed(1)}}" x2="${{W - padR}}" y2="${{y.toFixed(1)}}" stroke="var(--border)" stroke-width="1" stroke-dasharray="${{f === 0 ? '' : '3,3'}}"/>`;
    grid += `<text x="${{padL - 6}}" y="${{(y + 3).toFixed(1)}}" text-anchor="end" fill="var(--muted)" font-size="10">${{fmt(Math.round(maxVal * f))}}</text>`;
    grid += `<text x="${{W - padR + 6}}" y="${{(y + 3).toFixed(1)}}" text-anchor="start" fill="var(--cached)" font-size="10">${{Math.round(f * 100)}}%</text>`;
  }});

  let bars = '';
  let linePts = [];
  let dots = '';
  let hits = '';
  pts.forEach((p, i) => {{
    const colX = padL + i * slot;
    const cx = colX + slot / 2;
    const x = cx - bw / 2;
    const hIn = (p.input_tokens / maxVal) * plotH;
    const hOut = (p.output_tokens / maxVal) * plotH;
    const hCa = TS_INC_CACHED ? (p.cache_read_tokens / maxVal) * plotH : 0;
    const yBase = padT + plotH;
    const yIn = yBase - hIn;
    const yOut = yIn - hOut;
    const yCa = yOut - hCa;
    const yHit = padT + plotH * (1 - p.cache_hit_pct / 100);
    linePts.push(`${{cx.toFixed(1)}},${{yHit.toFixed(1)}}`);
    const tid = regTip({{ title: p.label, sub: p.sub, ...p }});
    bars += `<g>
      <rect x="${{x.toFixed(1)}}" y="${{yIn.toFixed(1)}}" width="${{bw.toFixed(1)}}" height="${{hIn.toFixed(1)}}" fill="var(--uncached)" rx="1"/>
      <rect x="${{x.toFixed(1)}}" y="${{yOut.toFixed(1)}}" width="${{bw.toFixed(1)}}" height="${{hOut.toFixed(1)}}" fill="var(--output)" rx="1"/>
      ${{TS_INC_CACHED ? `<rect x="${{x.toFixed(1)}}" y="${{yCa.toFixed(1)}}" width="${{bw.toFixed(1)}}" height="${{hCa.toFixed(1)}}" fill="var(--cached)" opacity="0.38" rx="1"/>` : ''}}
    </g>`;
    dots += `<circle cx="${{cx.toFixed(1)}}" cy="${{yHit.toFixed(1)}}" r="3" fill="var(--cached)"/>`;
    hits += `<rect class="hover-col" data-tip="${{tid}}" x="${{colX.toFixed(1)}}" y="${{padT}}" width="${{slot.toFixed(1)}}" height="${{plotH}}"/>`;
    const step = Math.max(1, Math.ceil(pts.length / 8));
    if (i % step === 0 || i === pts.length - 1) {{
      bars += `<text x="${{cx.toFixed(1)}}" y="${{H - 10}}" text-anchor="middle" fill="var(--muted)" font-size="10">${{esc(p.label)}}</text>`;
    }}
  }});
  const poly = linePts.length > 1
    ? `<polyline fill="none" stroke="var(--cached)" stroke-width="1.8" points="${{linePts.join(' ')}}"/>`
    : '';
  el.innerHTML = `<svg class="tschart" viewBox="0 0 ${{W}} ${{H}}">${{grid}}${{bars}}${{poly}}${{dots}}${{hits}}</svg>`;
}}

function renderRolePills(series) {{
  const roles = ['all', ...Array.from(new Set((series || []).map(r => r.role)))];
  if (!roles.includes(TS_ROLE)) TS_ROLE = 'all';
  const el = document.getElementById('ts-role-pills');
  el.innerHTML = roles.map(r => `<button class="fpill${{r === TS_ROLE ? ' active' : ''}}" data-role="${{esc(r)}}">${{r === 'all' ? 'All Roles' : esc(r)}}</button>`).join('');
  el.querySelectorAll('button').forEach(b => b.addEventListener('click', () => {{
    TS_ROLE = b.dataset.role;
    renderRolePills(DATA.windows[CUR_WIN].series);
    renderTimeSeries(document.getElementById('ts-chart'), DATA.windows[CUR_WIN].series);
  }}));
}}

function show(winKey) {{
  CUR_WIN = winKey;
  TT_ITEMS.clear();
  TT_SEQ = 0;
  TT.style.display = 'none';
  const s = DATA.windows[winKey];
  const t = s.totals;
  document.querySelectorAll('.tab').forEach(b => b.classList.toggle('active', b.dataset.w === winKey));
  document.getElementById('kpis').innerHTML = `
    <div class="card"><div class="kpi-label">Uncached Input</div><div class="kpi-val" style="color:var(--uncached)">${{fmt(t.input_tokens)}}</div><div class="kpi-sub">${{t.runs}} runs &bull; ${{t.llm_steps}} LLM steps</div></div>
    <div class="card"><div class="kpi-label">Cache Read</div><div class="kpi-val" style="color:var(--cached)">${{fmt(t.cache_read_tokens)}}</div><div class="kpi-sub"><b>${{t.cache_hit_pct.toFixed(1)}}%</b> prompt cache hit rate</div></div>
    <div class="card"><div class="kpi-label">Output Tokens</div><div class="kpi-val" style="color:var(--output)">${{fmt(t.output_tokens)}}</div><div class="kpi-sub">Across ${{s.by_model.length}} model(s)</div></div>
    <div class="card"><div class="kpi-label">Total Processed</div><div class="kpi-val">${{fmt(t.input_tokens + t.cache_read_tokens + t.output_tokens)}}</div><div class="kpi-sub">${{esc(s.window_label)}}</div></div>
  `;
  renderAideNote(s);
  renderRolePills(s.series);
  renderTimeSeries(document.getElementById('ts-chart'), s.series);
  renderDailySvg(document.getElementById('daily-chart'), s.by_day);
  renderBars(document.getElementById('by-role'), s.by_role);
  renderBars(document.getElementById('by-model'), s.by_model);
  renderBars(document.getElementById('by-task'), s.by_task);
  renderWeeks(document.getElementById('by-week'), s.by_week);
  renderBars(document.getElementById('by-thread'), s.by_thread);
  renderRuns(document.getElementById('recent-runs'), s.recent_runs);
}}

document.getElementById('gen').textContent = DATA.generated_at.slice(0, 19).replace('T', ' ') + ' UTC';
document.getElementById('mode-badge').textContent = location.protocol === 'file:' ? 'Offline Ledger' : (location.port ? 'Port ' + location.port : 'Live Ledger');
const cycleNote = () => {{ NOTE_IDX += 1; renderAideNote(DATA.windows[CUR_WIN]); }};
document.getElementById('baldric-avatar').addEventListener('click', cycleNote);
document.getElementById('aide-note').addEventListener('click', cycleNote);
document.querySelectorAll('.tab').forEach(b => b.addEventListener('click', () => show(b.dataset.w)));
document.querySelectorAll('[data-tsmode]').forEach(b => b.addEventListener('click', () => {{
  TS_MODE = b.dataset.tsmode;
  document.querySelectorAll('[data-tsmode]').forEach(x => x.classList.toggle('active', x.dataset.tsmode === TS_MODE));
  renderTimeSeries(document.getElementById('ts-chart'), DATA.windows[CUR_WIN].series);
}}));
document.getElementById('ts-cached-toggle').addEventListener('click', e => {{
  TS_INC_CACHED = !TS_INC_CACHED;
  e.currentTarget.classList.toggle('active', TS_INC_CACHED);
  renderTimeSeries(document.getElementById('ts-chart'), DATA.windows[CUR_WIN].series);
}});
document.getElementById('refresh-btn').addEventListener('click', async e => {{
  const btn = e.currentTarget;
  if (location.protocol === 'file:') {{ location.reload(); return; }}
  btn.textContent = 'Refreshing...';
  try {{
    const r = await fetch('/api/usage', {{ cache: 'no-store' }});
    if (r.ok) {{
      DATA = await r.json();
      document.getElementById('gen').textContent = DATA.generated_at.slice(0, 19).replace('T', ' ') + ' UTC';
      show(CUR_WIN);
    }}
  }} finally {{
    btn.innerHTML = '&#x21bb; Refresh';
  }}
}});
show('d7');
</script>
</body>
</html>
"##
    ))
}

/// Write the self-contained local HTML usage dashboard to disk.
pub fn render_usage_html(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    out_path: Option<&Path>,
) -> Result<PathBuf> {
    let dest = out_path
        .map(Path::to_path_buf)
        .unwrap_or_else(|| default_usage_html_path(cfg));
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let html = render_usage_html_string(db)?;
    let tmp = dest.with_extension("html.tmp");
    fs::write(&tmp, html)?;
    fs::rename(&tmp, &dest)?;
    Ok(dest)
}

fn write_http_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
) {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

fn handle_dashboard_conn(mut stream: TcpStream, cfg: &BaldricConfig) {
    let _ = stream.set_read_timeout(Some(StdDuration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(StdDuration::from_secs(5)));
    let mut buf = [0u8; 4096];
    let n = match stream.read(&mut buf) {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_path = parts.next().unwrap_or("/");
    let path = raw_path.split('?').next().unwrap_or("/");

    if method != "GET" && method != "HEAD" {
        write_http_response(&mut stream, "405 Method Not Allowed", "text/plain", b"Method Not Allowed");
        return;
    }

    if path == "/health" {
        let body = json!({"ok": true, "port": cfg.dashboard_port}).to_string();
        write_http_response(&mut stream, "200 OK", "application/json; charset=utf-8", body.as_bytes());
        return;
    }

    if path == "/baldric.jpg" || path == "/favicon.ico" {
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: {}\r\nCache-Control: public, max-age=86400\r\nConnection: close\r\n\r\n",
            BALDRIC_AVATAR_JPG.len()
        );
        let _ = stream.write_all(header.as_bytes());
        if method != "HEAD" {
            let _ = stream.write_all(BALDRIC_AVATAR_JPG);
        }
        let _ = stream.flush();
        return;
    }

    let Ok(db) = BaldricDB::open(cfg.paths().db_file()) else {
        write_http_response(
            &mut stream,
            "500 Internal Server Error",
            "text/plain",
            b"Failed to open baldric.db",
        );
        return;
    };
    let _ = sync_unrecorded_usage(cfg, &db, 100);

    match path {
        "/" | "/usage" | "/usage.html" => match render_usage_html_string(&db) {
            Ok(html) => {
                let bytes = if method == "HEAD" { &[][..] } else { html.as_bytes() };
                write_http_response(&mut stream, "200 OK", "text/html; charset=utf-8", bytes);
            }
            Err(e) => {
                let msg = format!("Render error: {e}");
                write_http_response(&mut stream, "500 Internal Server Error", "text/plain", msg.as_bytes());
            }
        },
        "/api/usage" => {
            let body = (|| -> Result<String> {
                let payload = json!({
                    "generated_at": utc_now_iso(),
                    "windows": {
                        "today": summarize_usage(&db, Some(1), "Today")?,
                        "d7": summarize_usage(&db, Some(7), "Last 7 Days")?,
                        "d30": summarize_usage(&db, Some(30), "Last 30 Days")?,
                        "all": summarize_usage(&db, None, "All Time")?,
                    }
                });
                Ok(serde_json::to_string(&payload)?)
            })();
            match body {
                Ok(json_str) => write_http_response(
                    &mut stream,
                    "200 OK",
                    "application/json; charset=utf-8",
                    json_str.as_bytes(),
                ),
                Err(e) => {
                    let msg = format!("Usage error: {e}");
                    write_http_response(&mut stream, "500 Internal Server Error", "text/plain", msg.as_bytes());
                }
            }
        }
        _ => write_http_response(&mut stream, "404 Not Found", "text/plain", b"Not Found"),
    }
}

/// Bind a loopback-only HTTP dashboard server on `127.0.0.1:<port>` (0 = disabled).
/// Returns `(bound_port, thread_handle)` if successfully started; fails non-fatally if port is busy.
pub fn spawn_dashboard_server(
    cfg: BaldricConfig,
    port_override: Option<u16>,
    stop_flag: Arc<AtomicBool>,
) -> Option<(u16, JoinHandle<()>)> {
    let port = port_override.unwrap_or(cfg.dashboard_port);
    if port == 0 && port_override.is_none() {
        return None;
    }
    let listener = match TcpListener::bind(("127.0.0.1", port)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("[baldricd] usage dashboard could not bind 127.0.0.1:{port}: {e}");
            return None;
        }
    };
    let bound_port = listener.local_addr().map(|a| a.port()).unwrap_or(port);
    if listener.set_nonblocking(true).is_err() {
        return None;
    }
    let handle = thread::spawn(move || {
        while !stop_flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _addr)) => handle_dashboard_conn(stream, &cfg),
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(StdDuration::from_millis(120));
                }
                Err(_) => {
                    thread::sleep(StdDuration::from_millis(250));
                }
            }
        }
    });
    Some((bound_port, handle))
}
