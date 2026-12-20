//! Compact prompt builders for Intake, Worker, Ingest, Daily Brief, and two-pass Dreamer runs.

use chrono::Duration;
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};

use crate::config::BaldricConfig;
use crate::db::{format_iso, parse_iso, utc_now, utc_now_iso, BaldricDB, Event, LedgerItem, TopicHit};
use crate::ingest::IngestSummary;
use crate::memory::{find_stalled_blocked_tasks, list_tasks, scan_dream_deltas, surface_relevant_topics};
use crate::usage::{format_usage_one_liner, summarize_usage, sync_unrecorded_usage};

/// Distinct Baldric agent roles used to tailor prompt instructions and filter PREFERENCES.md.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptRole {
    Overseer,
    Ingest,
    Brief,
    Review,
    Scout,
    Dreamer,
    Worker,
    RepoWorker,
}

impl PromptRole {
    fn tag_names(self) -> &'static [&'static str] {
        match self {
            PromptRole::Overseer => &["overseer", "intake"],
            PromptRole::Ingest => &["ingest"],
            PromptRole::Brief => &["brief", "daily-brief"],
            PromptRole::Review => &["review", "weekly-review"],
            PromptRole::Scout => &["scout", "sparks", "radar"],
            PromptRole::Dreamer => &["dreamer"],
            PromptRole::Worker => &["worker", "task"],
            PromptRole::RepoWorker => &["repo_worker", "repo-worker", "repo", "coding"],
        }
    }
}

fn line_explicit_role_match(lower: &str, role: PromptRole) -> Option<bool> {
    let mut found_tag = false;
    let mut matched = false;
    for tok in lower.split_whitespace() {
        let clean = tok.trim_matches(|c: char| matches!(c, ',' | '.' | ';' | ')' | '(' | '`' | ']'));
        let tag_val = clean
            .strip_prefix("#role:")
            .or_else(|| clean.strip_prefix("#scope:"))
            .or_else(|| clean.strip_prefix("#only:"));
        if let Some(val) = tag_val {
            found_tag = true;
            for part in val.split(',') {
                let p = part.trim();
                if p == "all" || p == "global" || role.tag_names().contains(&p) {
                    matched = true;
                }
            }
        }
    }
    if found_tag {
        Some(matched)
    } else {
        None
    }
}

fn bullet_allowed_for_role(section_lower: &str, bullet_lower: &str, role: PromptRole) -> bool {
    if role == PromptRole::Dreamer {
        return true;
    }
    if let Some(explicit) = line_explicit_role_match(bullet_lower, role) {
        return explicit;
    }
    if let Some(explicit) = line_explicit_role_match(section_lower, role) {
        return explicit;
    }

    // 1. Daily brief formatting rules -> Brief only (Dreamer already returned true).
    if section_lower.contains("daily brief")
        || section_lower.contains("briefs")
        || bullet_lower.contains("daily brief")
        || bullet_lower.contains("changed since last brief")
        || bullet_lower.contains("pad briefs")
    {
        return role == PromptRole::Brief;
    }

    // 2. Weekly review rules -> Review only.
    if section_lower.contains("weekly review") || bullet_lower.contains("weekly review") {
        return role == PromptRole::Review;
    }

    // 3. Cross-repo / repo-dispatch delegation rules -> Overseer only
    //    (RepoWorker gets its concise-reply instruction directly in build_repo_worker_prompt).
    if section_lower.contains("repo-dispatch")
        || section_lower.contains("repo dispatch")
        || bullet_lower.contains("repo-dispatch")
        || bullet_lower.contains("cross-repo")
        || bullet_lower.contains("separate agent delegation")
    {
        return role == PromptRole::Overseer;
    }

    // 4. Model routing rules -> Overseer only.
    if bullet_lower.contains("route routine triage")
        || bullet_lower.contains("cheap models")
        || bullet_lower.contains("reserve heavy models")
        || bullet_lower.contains("flash_lite")
    {
        return role == PromptRole::Overseer;
    }

    // 5. Timer semantics -> Overseer and Worker.
    if bullet_lower.contains("timers:")
        || bullet_lower.contains("mode=remind")
        || bullet_lower.contains("mode=execute")
    {
        return matches!(role, PromptRole::Overseer | PromptRole::Worker);
    }

    // 6. Calendar / on-call interpretation rules -> Overseer, Ingest, Brief, Review.
    if section_lower.contains("calendar")
        || bullet_lower.contains("calendar:")
        || bullet_lower.contains("rb oncall")
        || bullet_lower.contains("on-call")
        || bullet_lower.contains("gcalendar")
    {
        return matches!(
            role,
            PromptRole::Overseer | PromptRole::Ingest | PromptRole::Brief | PromptRole::Review
        );
    }

    // 7. Coding / development rules -> Worker & RepoWorker.
    if section_lower.contains("coding")
        || section_lower.contains("development")
        || section_lower.contains("engineering")
    {
        return matches!(role, PromptRole::Worker | PromptRole::RepoWorker);
    }

    // 8. State directory & schedule/Mac access -> internal Baldric roles, not external RepoWorker.
    if bullet_lower.contains("state directory")
        || bullet_lower.contains("~/.baldric")
        || bullet_lower.contains("schedule / mac access")
        || bullet_lower.contains("on my mac")
        || bullet_lower.contains("at the office")
    {
        return role != PromptRole::RepoWorker;
    }

    // 9. Telegram / Discord / start-quiet rules -> internal Baldric roles, not external RepoWorker.
    if bullet_lower.contains("start quiet")
        || bullet_lower.contains("telegram")
        || bullet_lower.contains("discord")
        || bullet_lower.contains("reaction")
    {
        return role != PromptRole::RepoWorker;
    }

    // 10. Approval / external side effects -> Overseer, Worker, RepoWorker.
    if bullet_lower.contains("ask for approval") || bullet_lower.contains("external side effects") {
        return matches!(
            role,
            PromptRole::Overseer | PromptRole::Worker | PromptRole::RepoWorker
        );
    }

    // 11. Any other user-defined global rule stays intact across all roles.
    true
}

/// Filter `PREFERENCES.md` content so each role only receives its relevant sections and shared global rules.
/// `PromptRole::Dreamer` receives the full raw file so it can audit and maintain `PREFERENCES.md`.
pub fn filter_preferences_for_role(raw: &str, role: PromptRole) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "(missing)" {
        return String::new();
    }
    if role == PromptRole::Dreamer {
        return trimmed.to_string();
    }

    let mut sections: Vec<(Option<String>, Vec<String>)> = Vec::new();
    let mut cur_heading: Option<String> = None;
    let mut cur_lines: Vec<String> = Vec::new();

    for line in trimmed.lines() {
        let t = line.trim();
        if t.is_empty() || (t.starts_with("<!--") && t.ends_with("-->")) {
            continue;
        }
        if t.starts_with("# ") && !t.starts_with("## ") {
            // Skip top-level `# Preferences & Direct Rules` header to keep prompts lean.
            continue;
        }
        if t.starts_with("## ") || t.starts_with("### ") {
            if !cur_lines.is_empty() {
                sections.push((cur_heading.take(), std::mem::take(&mut cur_lines)));
            }
            cur_heading = Some(t.to_string());
            continue;
        }
        let sec_lower = cur_heading
            .as_deref()
            .unwrap_or("")
            .to_lowercase();
        let line_lower = t.to_lowercase();
        if bullet_allowed_for_role(&sec_lower, &line_lower, role) {
            cur_lines.push(line.to_string());
        }
    }
    if !cur_lines.is_empty() {
        sections.push((cur_heading, cur_lines));
    }

    let mut out = Vec::new();
    for (heading, lines) in sections {
        if lines.is_empty() {
            continue;
        }
        if let Some(h) = heading {
            out.push(h);
        }
        out.extend(lines);
    }
    out.join("\n")
}

pub fn read_preferences_for_role(cfg: &BaldricConfig, role: PromptRole) -> String {
    let raw = read_capped(&cfg.paths().preferences_file(), cfg.max_preferences_lines + 10);
    filter_preferences_for_role(&raw, role)
}

fn format_preferences_section(title: &str, prefs: &str) -> String {
    if prefs.trim().is_empty() {
        String::new()
    } else {
        format!("## {title}\n{prefs}\n\n")
    }
}

fn read_capped(path: &Path, max_lines: usize) -> String {
    let Ok(text) = fs::read_to_string(path) else {
        return "(missing)".into();
    };
    let lines: Vec<&str> = text.lines().collect();
    if lines.len() <= max_lines {
        return lines.join("\n").trim().to_string();
    }
    format!(
        "{}\n... (truncated, {} total lines)",
        lines[..max_lines].join("\n").trim(),
        lines.len()
    )
}

fn summarize_active_tasks(cfg: &BaldricConfig) -> String {
    let tasks = list_tasks(&cfg.paths(), false).unwrap_or_default();
    if tasks.is_empty() {
        return "(none)".into();
    }
    tasks
        .iter()
        .take(20)
        .map(|t| {
            let w = t.meta_str("waiting_on");
            let n = t.meta_str("next_check");
            let waiting = if w.is_empty() {
                String::new()
            } else {
                format!(" | waiting_on={w}")
            };
            let nxt = if n.is_empty() {
                String::new()
            } else {
                format!(" | next_check={n}")
            };
            format!(
                "- `{}` [{}, {}] {}{}{}",
                t.slug,
                t.status(),
                t.complexity(),
                t.title(),
                waiting,
                nxt
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_topic_pointers(hits: &[TopicHit]) -> String {
    if hits.is_empty() {
        return "(no matching topics in INDEX.md — check INDEX.md if needed)".into();
    }
    hits.iter()
        .map(|h| format!("- `{}` — {} (entities: {})", h.path, h.description, h.entities))
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_ledger_for_prompt(items: &[LedgerItem]) -> String {
    if items.is_empty() {
        return "(no active ledger items)".into();
    }
    items
        .iter()
        .take(40)
        .map(|it| {
            let due = it
                .due_at
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|d| format!(" | due={d}"))
                .unwrap_or_default();
            let wait = if it.waiting_on.is_empty() {
                String::new()
            } else {
                format!(" | waiting={}", it.waiting_on)
            };
            let surf = if it.surface_count > 0 {
                format!(" | surfaced={}x", it.surface_count)
            } else {
                String::new()
            };
            format!(
                "- `{}` [P{} | {} | {}] {}{}{}{} — {}",
                it.id, it.priority, it.status, it.category, it.title, due, wait, surf, it.provenance
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn baldric_bin_str(cfg: &BaldricConfig) -> String {
    cfg.repo_root
        .join("bin")
        .join("baldric")
        .to_string_lossy()
        .to_string()
}

fn format_intake_events(events: &[Event]) -> (Vec<String>, Vec<String>, Vec<String>, Vec<String>) {
    let mut query_parts = Vec::new();
    let mut formatted_events = Vec::new();
    let mut bound_topics: Vec<String> = Vec::new();
    let mut space_repos: Vec<String> = Vec::new();

    for ev in events {
        let text = ev
            .payload
            .get("text")
            .or_else(|| ev.payload.get("title"))
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| serde_json::to_string(&ev.payload).unwrap_or_default());

        let mut extra = String::new();
        if let Some(tid_tag) = crate::route::extract_route_from_value(&ev.payload)
            .and_then(|r| r.cli_thread_arg())
        {
            let ttitle = ev
                .payload
                .get("thread_title")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            if let Some(t) = ttitle {
                extra.push_str(&format!(" | thread_id={tid_tag} ({t})"));
            } else {
                extra.push_str(&format!(" | thread_id={tid_tag}"));
            }
        }
        if let Some(mid) = ev
            .payload
            .get("message_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            extra.push_str(&format!(" | message_id={mid}"));
        }
        if let Some(tslug) = ev
            .payload
            .get("topic_slug")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            extra.push_str(&format!(" | topic=topics/{tslug}.md"));
            if !bound_topics.iter().any(|t| t == tslug) {
                bound_topics.push(tslug.to_string());
            }
        }
        if let Some(srepo) = ev
            .payload
            .get("space_repo")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            extra.push_str(&format!(" | space_repo={srepo}"));
            if !space_repos.iter().any(|r| r.eq_ignore_ascii_case(srepo)) {
                space_repos.push(srepo.to_string());
            }
        }
        if let Some(ccid) = ev
            .payload
            .get("current_conv_id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            extra.push_str(&format!(" | current_conv={ccid}"));
        }
        if let Some(hint) = ev.payload.get("requested_complexity").and_then(|v| v.as_str()) {
            extra.push_str(&format!(" | user_tier_hint={hint}"));
        }
        if let Some(fwd) = ev.payload.get("forwarded_from").and_then(|v| v.as_str()) {
            extra.push_str(&format!(" | forwarded_from={fwd}"));
        }
        if let Some(atts) = ev
            .payload
            .get("attachments")
            .and_then(|v| v.as_array())
            .filter(|a| !a.is_empty())
        {
            extra.push_str(&format!(
                " | attachments={}",
                serde_json::to_string(atts).unwrap_or_default()
            ));
        }
        if ev.kind == "timer_followup" {
            let tmode = ev
                .payload
                .get("mode")
                .and_then(|v| v.as_str())
                .unwrap_or("remind");
            extra.push_str(&format!(" | timer_mode={tmode}"));
        } else if ev.kind == "worker_report" {
            let wstatus = ev
                .payload
                .get("worker_status")
                .and_then(|v| v.as_str())
                .unwrap_or("done");
            let wslug = ev
                .task_slug
                .as_deref()
                .or_else(|| ev.payload.get("task_slug").and_then(|v| v.as_str()))
                .unwrap_or("");
            if let Some(repo) = ev.payload.get("repo_name").and_then(|v| v.as_str()) {
                extra.push_str(&format!(" | repo={repo}"));
            }
            extra.push_str(&format!(" | task={wslug} | worker_status={wstatus}"));
            if let Some(q) = ev.payload.get("question").and_then(|v| v.as_str()) {
                extra.push_str(&format!(" | approval_question={q}"));
            }
            if let Some(arts) = ev.payload.get("artifacts") {
                extra.push_str(&format!(
                    " | artifacts={}",
                    serde_json::to_string(arts).unwrap_or_default()
                ));
            }
        }
        query_parts.push(text.clone());
        formatted_events.push(format!(
            "- [event #{} | {}/{} | {}{}] {}",
            ev.id, ev.source, ev.kind, ev.created_at, extra, text
        ));
    }

    (query_parts, formatted_events, bound_topics, space_repos)
}

fn format_space_repo_convs(db: &BaldricDB, space_repos: &[String]) -> String {
    if space_repos.is_empty() {
        return String::new();
    }
    let mut blocks = Vec::new();
    for repo in space_repos {
        let convs = db.list_repo_conversations(repo, 8).unwrap_or_default();
        if convs.is_empty() {
            blocks.push(format!("### `{repo}`\n- (no known existing conversations)"));
        } else {
            let lines: Vec<String> = convs
                .into_iter()
                .map(|(cid, title, upd)| {
                    let day = &upd[..10.min(upd.len())];
                    let t = if title.is_empty() { "(untitled)" } else { title.as_str() };
                    format!("- `{cid}` ({day}) {t}")
                })
                .collect();
            blocks.push(format!("### `{repo}`\n{}", lines.join("\n")));
        }
    }
    format!(
        "\n## Recent Conversations in Space Repo(s) (for smart binding if requested)\n{}\n",
        blocks.join("\n\n")
    )
}

/// Slim delta prompt for Turns 2..N on the warm, cached centralized Overseer conversation.
/// Omits PREFERENCES.md, SKILL rubric, tracked repos, and reported.md since they are already
/// in the Overseer's cached prefix; only injects newly-referenced bound topic files once.
pub fn build_intake_followup_prompt(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_id: &str,
    events: &[Event],
    newly_bound_topics: &[String],
) -> String {
    let (query_parts, formatted_events, _bound_topics, space_repos) = format_intake_events(events);
    let paths = cfg.paths();
    let hits = surface_relevant_topics(&paths, db, &query_parts.join(" "), cfg.top_k_topics)
        .unwrap_or_default();
    let new_topics_section = if newly_bound_topics.is_empty() {
        String::new()
    } else {
        let mut blocks = Vec::new();
        for slug in newly_bound_topics {
            let p = paths.topics_dir().join(format!("{slug}.md"));
            let body = read_capped(&p, cfg.max_topic_lines);
            blocks.push(format!("### topics/{slug}.md\n{body}"));
        }
        format!(
            "\n## Newly Entered Thread Topic(s)\n{}\n",
            blocks.join("\n\n")
        )
    };
    let space_convs_section = format_space_repo_convs(db, &space_repos);
    let pointers_section = if hits.is_empty() {
        String::new()
    } else {
        format!(
            "\n## Relevant Topic Pointers\n{}\n",
            format_topic_pointers(&hits)
        )
    };
    let baldric_bin = baldric_bin_str(cfg);

    format!(
        "[Baldric Overseer turn | run `{run_id}`]\n\
## New Events\n\
{batch}\n\
{new_topics_section}{space_convs_section}{pointers_section}\n\
Handle using your established Baldric Intake rules (always match each reply's `--thread <tid>` to the event's `thread_id`; for new threads with `space_repo=<repo>`, default to a fresh conversation via `{baldric_bin} repo-dispatch <repo> --new --thread <tid> \"<ask>\"` unless the user asks to bind/continue an existing conversation via `thread bind --conv <cid>` / `repo-dispatch --conv <cid>`; on Discord `dc:...`, prefer `{baldric_bin} react --thread <dc:...> [--message-id <mid>] 👍` for simple acks and `👀` when investigating; stay quiet if nothing needs reporting) and close cleanly with:\n\
`{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n",
        batch = formatted_events.join("\n"),
    )
}

pub fn build_intake_prompt(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_id: &str,
    events: &[Event],
) -> String {
    let (query_parts, formatted_events, bound_topics, space_repos) = format_intake_events(events);

    let paths = cfg.paths();
    let hits = surface_relevant_topics(&paths, db, &query_parts.join(" "), cfg.top_k_topics)
        .unwrap_or_default();
    let prefs = read_preferences_for_role(cfg, PromptRole::Overseer);
    let prefs_section = format_preferences_section("PREFERENCES.md (Relevant Rules)", &prefs);
    let reported = read_capped(&paths.reported_file(), 20);
    let active_tasks = summarize_active_tasks(cfg);
    let tracked_repos = db
        .list_project_states(Some(&["active", "paused"]), false, 15)
        .unwrap_or_default()
        .into_iter()
        .map(|p| format!("`{}`", p.name))
        .collect::<Vec<_>>()
        .join(", ");
    let tracked_repos_str = if tracked_repos.is_empty() {
        "(none)".into()
    } else {
        tracked_repos
    };
    let bound_topics_section = if bound_topics.is_empty() {
        String::new()
    } else {
        let mut blocks = Vec::new();
        for slug in &bound_topics {
            let p = paths.topics_dir().join(format!("{slug}.md"));
            let body = read_capped(&p, cfg.max_topic_lines);
            blocks.push(format!("### topics/{slug}.md\n{body}"));
        }
        format!("\n## Bound Thread Topic(s) (Preloaded)\n{}\n", blocks.join("\n\n"))
    };
    let space_convs_section = format_space_repo_convs(db, &space_repos);
    let baldric_bin = baldric_bin_str(cfg);

    format!(
        "You are **baldric Overseer** (central Intake & Chief-of-Staff brain, run `{run_id}`). Follow the `baldric-intake` skill in `{repo}/.agents/skills/baldric-intake/SKILL.md`.\n\
You stay in the loop across ALL Telegram threads, delegated repo completions, background workers, and timers in this persistent conversation.\n\n\
State home: `{home}`\n\
CLI helper: `{baldric_bin}`\n\n\
{prefs_section}{bound_topics_section}{space_convs_section}## Top Relevant Topic Pointers (read_file only if needed)\n\
{pointers}\n\n\
## Active Tasks\n\
{active_tasks}\n\n\
## Tracked Repos (for cross-repo delegation)\n\
{tracked_repos_str}\n\n\
## Recently Reported (do not repeat)\n\
{reported}\n\n\
## Incoming Event Batch\n\
{batch}\n\n\
## Your Job (Switchboard Operator — Stay Thin, Delegate Real Work!)
1. Triage the batch — keep this persistent Overseer clean and free of minutiae:
   - **Threaded Mode:** Always match each reply's `--thread <tid>` (and every `task create --thread <tid>` / `dispatch --thread <tid>` / `repo-dispatch --thread <tid>`) to the incoming event's `thread_id=<tid>`. If an event carries `topic=topics/<slug>.md`, treat that topic as context and file `#direct` updates into `<slug>` via `{baldric_bin} topic write <slug> ...`.
   - **Discord Reactions (`dc:...` threads):** For simple acknowledgements on Discord where a text reply would be noisy, react with `{baldric_bin} react --thread <dc:...> [--message-id <mid>] 👍` instead of sending a verbose message. When work is dispatched or being investigated, use `👀` (note: `baldricd` automatically adds `👀` when dispatching a Discord Worker or repo task, so skip redundant \"Sent to `<repo>`...\" text acks on Discord).
   - **Handle directly ONLY instant, zero-bloat actions:** quick conversational replies from already-loaded context, direct preference updates (`#direct`), Action Ledger adds/updates (`{baldric_bin} ledger add|done|snooze ...`), and reminder timers (`{baldric_bin} timer followup --in <dur> --mode remind ...`).
   - **Delegate ALL real work to isolated Workers (do NOT bloat this Overseer with raw Gmail/iCloud reads, Calendar dumps, file/code reading, Pandoc builds, or diagram scripts):**
     - **Tracked repos (`tsuba`, `bonsai`, `mondrian`, etc.) & Smart Thread Binding:** A brand-new thread (including child threads in a repo Space tagged `space_repo=<repo>`) ALWAYS lands with you first. **Default to a brand-new conversation** (`{baldric_bin} repo-dispatch <repo> --new --thread <tid> \"<clear, self-contained ask>\" [--file <path>]...`) unless the user explicitly asks to bind/attach/continue an existing conversation!
       - **Bind to an existing conversation:** Match from `Recent Conversations in Space Repo(s)` above (or inspect any repo via `{baldric_bin} project convs <repo>`), then run `{baldric_bin} thread bind <tid> <repo> --conv <cid>`. If the message also includes a task/question, dispatch it via `{baldric_bin} repo-dispatch <repo> --conv <cid> --thread <tid> \"<ask>\"`; if it's purely a binding request, confirm cleanly.
       - Once dispatched or bound, `baldricd` automatically attaches that `conversation_id` to `<tid>` so subsequent follow-ups patch straight through without waking you (until the user escalates via `@overseer`).
       - Always pass local files/attachments via `--file <path>` so Baldric stages them into `.baldric-handoff/`. On Telegram, send a 1-line ack (`{baldric_bin} send [--thread <tid>] \"Sent to <repo>...\"`); on Discord (`dc:...`), `baldricd` auto-reacts with `👀` so skip redundant text acks.
     - **Any other lookup, email/calendar search, research, report, diagram (`baldric render`), or multi-step task:** Create a task with `--thread <tid>` (`{baldric_bin} task create \"<title>\" --complexity <simple|standard|medium|complex> [--thread <tid>] --body \"<full user ask + attachments>\"`), then `{baldric_bin} dispatch <slug> [--thread <tid>]`. Once dispatched, `baldricd` automatically patches that Telegram thread directly through to the Worker so follow-ups go straight to the Worker!
   - **Worker, Repo & Watchdog Reports (`worker_report`):** You are the **single Chief-of-Staff voice** to the user and keep tabs on all subworkers. Sync the Action Ledger immediately (if `worker_status=done`, close matching ledger items via `{baldric_bin} ledger done <L-xxx>`; if `blocked`/`approval`, keep `waiting`). Relay concisely via `{baldric_bin} send [--thread <tid>]`:
     - `worker_status=approval`: send with `--kind approval --task <slug>` so Telegram renders Approve/Reject buttons.
     - `worker_status=stalled` or `timed_out`: **alert the user immediately** in `--thread <tid>` (e.g. which worker is stuck, for how long, and which pending tool/permission prompt needs their attention in Antigravity!).
     - `worker_status=idle_no_report`: review the harvested final reply and either summarize it to the user or nudge/re-dispatch if incomplete.
     - `worker_status=escalate`: a patched-through Worker escalated an out-of-scope issue back up to you (e.g. daemon/intake bug, another repo, or a new task) — handle or re-dispatch it cleanly and update the user in `--thread <tid>`.
     - `worker_status=done` or `failed`: send a crisp outcome; attach report/diagram artifacts via `--file \"<path>\"`.
     - `worker_status=progress`: stay quiet unless the user needs to know.
   - **Timers (`timer_followup`):** If `timer_mode=remind` (the default), ONLY send a concise Telegram reminder — **NEVER auto-dispatch a Worker**. Only auto-dispatch on a timer when `timer_mode=execute`.
   - If nothing needs to be communicated to the user, stay quiet.
2. When done, ALWAYS mark this run complete:
   `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n",
        repo = cfg.repo_root.display(),
        home = paths.home.display(),
        pointers = format_topic_pointers(&hits),
        batch = formatted_events.join("\n"),
    )
}

/// Slim follow-up prompt when a Telegram thread patched through to an active Worker receives a new user reply.
pub fn build_worker_followup_prompt(
    cfg: &BaldricConfig,
    run_id: &str,
    task_slug: &str,
    ev: &Event,
    route: Option<&crate::route::RouteId>,
) -> String {
    let baldric_bin = baldric_bin_str(cfg);
    let text = ev
        .payload
        .get("text")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    let att_str = ev
        .payload
        .get("attachments")
        .and_then(|v| v.as_array())
        .filter(|a| !a.is_empty())
        .map(|a| {
            let items: Vec<&str> = a.iter().filter_map(|v| v.as_str()).collect();
            format!("\nAttached files: {}", items.join(", "))
        })
        .unwrap_or_default();
    let surface_name = route
        .map(|r| r.surface().display_name())
        .unwrap_or("Chat");
    let tid_note = route
        .map(|r| format!(" ({})", r.display_label()))
        .unwrap_or_default();
    let mid_note = ev
        .payload
        .get("message_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|mid| format!(" | message_id={mid}"))
        .unwrap_or_default();

    format!(
        "[Patched-through {surface_name} follow-up for task `{task_slug}`{tid_note}{mid_note} | run `{run_id}`]\n\n\
User message:\n{text}{att_str}\n\n\
If this is a follow-up within your task scope, handle it and report back via `{baldric_bin} report {task_slug} --status <done|approval|blocked> --run-id {run_id} \"<concise summary>\"`.\n\
If this is OUTSIDE your task scope (e.g. a baldric/intake bug, another repo, or a separate request needing the Overseer), escalate up to the Overseer immediately:\n\
`{baldric_bin} report {task_slug} --status escalate --detach --run-id {run_id} \"<clear summary + what the user asked>\"`\n\
Always finish with: `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n"
    )
}

pub fn build_worker_prompt(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_id: &str,
    task_slug: &str,
    trigger_event: Option<&Event>,
) -> String {
    let paths = cfg.paths();
    let task_path = paths.tasks_dir().join(format!("{task_slug}.md"));
    let task_text = read_capped(&task_path, 160);
    let query = format!(
        "{task_slug} {}",
        task_text.chars().take(500).collect::<String>()
    );
    let hits = surface_relevant_topics(&paths, db, &query, cfg.top_k_topics).unwrap_or_default();
    let prefs = read_preferences_for_role(cfg, PromptRole::Worker);
    let prefs_section = format_preferences_section("PREFERENCES.md (Relevant Rules)", &prefs);
    let baldric_bin = baldric_bin_str(cfg);

    let trigger_section = if let Some(ev) = trigger_event {
        format!(
            "\n## Trigger Event\n- [{}/{}] {}\n",
            ev.source,
            ev.kind,
            serde_json::to_string(&ev.payload).unwrap_or_default()
        )
    } else {
        String::new()
    };

    format!(
        "You are **baldric Worker** for task `{task_slug}` (run `{run_id}`). Follow the `baldric-worker` skill in `{repo}/.agents/skills/baldric-worker/SKILL.md`.\n\n\
State home: `{home}`\n\
Task file: `{tpath}`\n\
CLI helper: `{baldric_bin}`\n\n\
{prefs_section}## Top Relevant Topic Pointers (read_file only if needed)\n\
{pointers}\n\n\
## Task File\n\
{task_text}\n\
{trigger_section}\n\
## Your Job\n\
1. You are an isolated Worker inside Baldric's larger switchboard architecture (this Telegram thread is patched directly to you while your task is active). Work in small, verified increments and keep `{tpath}` updated on disk (`{baldric_bin} task update {task_slug} ...`).\n\
2. **Verify before done:** never mark `done` until verification checkboxes pass and artifacts exist.\n\
3. **Report through the Overseer (do NOT call `{baldric_bin} send` directly):** `{baldric_bin} report` automatically routes back to the Overseer with this task's `thread_id` so the Overseer keeps the Action Ledger in sync and relays a crisp Telegram update:\n\
   - **Out-of-scope user message / escalation to Overseer:** If the user asks about something outside this task (e.g. an Intake/daemon bug, a different repo, or a new unrelated task), escalate immediately:\n\
     - `{baldric_bin} report {task_slug} --status escalate --detach --run-id {run_id} \"<what needs the Overseer's attention + context>\"`\n\
     - `{baldric_bin} run-finish {run_id} --summary \"Escalated to Overseer\"`\n\
   - **Need user approval or external input:**\n\
     - `{baldric_bin} task update {task_slug} --status blocked --waiting-on \"approval: <reason>\"`\n\
     - `{baldric_bin} report {task_slug} --status approval --run-id {run_id} --question \"<clear approval question + proposed action>\" \"<concise context + key findings>\"`\n\
     - Stop cleanly; when the user replies or taps Approve/Reject in Telegram, `baldricd` resumes this task.\n\
   - **Blocked on external event / time:**\n\
     - `{baldric_bin} timer followup --in 4h --task {task_slug} \"<what to re-check>\"`\n\
     - `{baldric_bin} task update {task_slug} --status blocked --waiting-on \"<what>\" --next-check \"<ISO>\"`\n\
     - `{baldric_bin} report {task_slug} --status blocked --run-id {run_id} \"<what is blocked and next check>\"`\n\
4. If the task is too complex for your model tier, escalate one tier (`standard` → `medium` → `complex`):\n\
   - `{baldric_bin} task update {task_slug} --complexity <medium|complex> --note \"Escalated: <reason>\"`\n\
   - `{baldric_bin} dispatch {task_slug} --new-conversation`\n\
5. When done (all verification checkboxes pass), report back to Intake and ALWAYS close the run:\n\
   - `{baldric_bin} task update {task_slug} --verified --status done --note \"<verified outcome>\"`\n\
   - `{baldric_bin} report {task_slug} --status done --run-id {run_id} [--artifact \"<path>\"] \"<concise verified outcome>\"`\n\
   - `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n",
        repo = cfg.repo_root.display(),
        home = paths.home.display(),
        tpath = task_path.display(),
        pointers = format_topic_pointers(&hits),
    )
}

pub fn build_dreamer_prompt(cfg: &BaldricConfig, db: &BaldricDB, run_id: &str) -> String {
    let paths = cfg.paths();
    let deltas = scan_dream_deltas(&paths, db, cfg).ok();
    let last_dreamed = deltas
        .as_ref()
        .map(|d| d.last_dreamed_at.clone())
        .unwrap_or_else(|| "never".into());
    let deltas_json = deltas
        .as_ref()
        .and_then(|d| serde_json::to_string_pretty(d).ok())
        .unwrap_or_else(|| "{}".into());
    let prefs = read_preferences_for_role(cfg, PromptRole::Dreamer);
    let index_text = read_capped(&paths.index_file(), 120);
    let baldric_bin = baldric_bin_str(cfg);

    format!(
        "You are **baldric Consolidator / Dreamer** (run `{run_id}`). Follow the `baldric-dreamer` skill in `{repo}/.agents/skills/baldric-dreamer/SKILL.md`.\n\n\
State home: `{home}`\n\
CLI helper: `{baldric_bin}`\n\n\
## PREFERENCES.md (keep < {max_pref} lines)\n\
{prefs}\n\n\
## Current INDEX.md\n\
{index_text}\n\n\
## Delta Manifest (since last_dreamed_at = {last_dreamed})\n\
```json\n\
{deltas_json}\n\
```\n\n\
## Two-Pass Dreaming Procedure\n\
1. **Pass 1 — Extract candidate deltas:** Inspect ONLY the deltas listed above (`changed_tasks`, `ledger_history_deltas`, `changed_projects`, `topic_thread_messages`, `spark_feedback_deltas`, and `reported.md` if changed). Apply the strict promotion bar:\n\
   - Promote ONLY facts that are **verified** (observed or `#direct`), **durable** (still useful in 6 weeks), and **non-obvious** — including recurring household/home patterns (e.g. into `topics/home.md`), side-project/hobby interests and taste signals from `spark_feedback_deltas` (`liked` vs `dismissed` sparks into `topics/interests.md`), and durable nuggets from topic-bound chat threads (into their matching `topics/<topic_slug>.md`).\n\
   - Tag every promoted fact with `#direct` or `#time:YYYY-MM-DD` plus a source pointer `(src: ...)`.\n\
   - Leave transient status, guesses, one-off errands, and debug steps out of `topics/*.md`.\n\
2. **Pass 2 — Merge in place:** For each affected topic, read `topics/<name>.md`, merge/deduplicate/prune superseded bullets in place (`#direct` overrides older inferred notes), cap each topic at <= {max_top} lines (split into two files if over cap), write via `{baldric_bin} topic write <slug> --description \"...\" --entities \"...\"`, and keep `PREFERENCES.md` under {max_pref} lines.\n\
3. **Housekeeping:**\n\
   - Run `{baldric_bin} task archive-done` to move closed tasks to `archive/`.\n\
   - Run `{baldric_bin} conv-cleanup` (if not already run by Tier-0) to archive stale automated ingest/brief/dreamer conversations (>1d) and old idle interactive threads per policy.\n\
   - Refresh `{brief}` with open tasks, stalled blocked items, and notable updates.\n\
   - Only send a Telegram digest if there are stalled items or meaningful updates (`start quiet`).\n\
4. **Finish:**\n\
   - Run `{baldric_bin} dream-mark` to advance `last_dreamed_at` and resync FTS5.\n\
   - ALWAYS run `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`.\n",
        repo = cfg.repo_root.display(),
        home = paths.home.display(),
        max_pref = cfg.max_preferences_lines,
        max_top = cfg.max_topic_lines,
        brief = paths.brief_file().display(),
    )
}

fn build_ingest_external_sections(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    summary: &IngestSummary,
    baldric_bin: &str,
    today: &str,
) -> (String, String) {
    let mut gmail_section = String::new();
    if summary.gmail_due && cfg.gmail_enabled {
        let last_ep = db.get_kv("last_gmail_ingest_epoch").ok().flatten();
        let time_filter = match last_ep.as_deref().filter(|s| !s.is_empty()) {
            Some(ep) => format!("after:{ep}"),
            None => "newer_than:7d".into(),
        };
        let gmail_q = format!("{} {time_filter}", cfg.gmail_query).trim().to_string();
        gmail_section = format!(
            "\n## Gmail Read-Only Delta Check (STRICTLY `gmail readonly` ONLY — NEVER `gmail mutate`)\n\
1. Run ONE cheap header search first:\n   `gmail readonly search \"{gmail_q}\" --max 15`\n\
2. If it returns 0 messages, skip straight to `{baldric_bin} gmail-mark` (do not read any emails).\n\
3. If messages exist, ignore newsletters, promotions, shipping ads, and automated receipts. Run `gmail readonly read` ONLY on threads that look like real obligations.\n\
4. For each genuine obligation, add/update in the Action Ledger with `source=gmail` and `source_ref=gmail:<thread_or_msg_id>`:\n   `{baldric_bin} ledger add \"<concise action title>\" --priority <0|1|2|3> --source gmail --source-ref \"gmail:<id>\" --provenance \"#time:{today} (src: gmail:<id>)\" [--due \"<ISO>\"] --actor ingest`\n\
5. Always advance the Gmail watermark when done:\n   `{baldric_bin} gmail-mark`\n"
        );
    }

    let mut calendar_section = String::new();
    if summary.gcalendar_due && cfg.gcalendar_enabled {
        let end_day = (utc_now() + Duration::days(cfg.gcalendar_lookahead_days))
            .format("%Y-%m-%d")
            .to_string();
        calendar_section = format!(
            "\n## Google Calendar Read-Only Check (STRICTLY `gcalendar readonly` ONLY — NEVER `gcalendar mutate`)\n\
1. Check `topics/calendar.md` (if present) for secondary calendar IDs (such as `RB oncall calendar`) and interpretation rules.\n\
2. Run `gcalendar readonly events --start {today}T00:00:00Z --end {end_day}T23:59:59Z --max 25 --json` on the primary calendar AND any secondary calendars (`--cal <id>`).\n\
3. For any upcoming event requiring prep, travel, or a deadline, add/update in the Action Ledger (`source=gcalendar`, `source_ref=gcal:<event_id>`).\n\
4. Always advance the Calendar watermark when done:\n   `{baldric_bin} gcalendar-mark`\n"
        );
    }

    (gmail_section, calendar_section)
}

pub fn build_ingest_prompt(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_id: &str,
    summary: &IngestSummary,
) -> String {
    let paths = cfg.paths();
    let prefs = read_preferences_for_role(cfg, PromptRole::Ingest);
    let prefs_section = format_preferences_section("PREFERENCES.md (Relevant Rules)", &prefs);
    let open_items = db
        .list_ledger_items(Some(&["open", "in_progress", "waiting", "snoozed"]), false, 60)
        .unwrap_or_default();
    let baldric_bin = baldric_bin_str(cfg);
    let today = utc_now_iso()[..10].to_string();
    let (gmail_section, calendar_section) =
        build_ingest_external_sections(cfg, db, summary, &baldric_bin, &today);

    let sync_meta = json!({
        "since_iso": summary.since_iso,
        "maintenance": summary.maintenance,
        "upserted_by_source": summary.upserted_by_source,
        "prefilter": summary.prefilter,
        "needs_llm_triage": summary.needs_llm_triage,
        "gmail_due": summary.gmail_due,
        "gcalendar_due": summary.gcalendar_due,
    });
    let sync_json = serde_json::to_string_pretty(&sync_meta).unwrap_or_else(|_| "{}".into());
    let cands_json =
        serde_json::to_string_pretty(&summary.raw_candidates).unwrap_or_else(|_| "[]".into());
    let proj_state = read_capped(&paths.topics_dir().join("projects-state.md"), 40);

    format!(
        "You are **baldric Ingest** (run `{run_id}`). Follow the `baldric-ingest` skill in `{repo}/.agents/skills/baldric-ingest/SKILL.md`.\n\n\
State home: `{home}`\n\
CLI helper: `{baldric_bin}`\n\n\
{prefs_section}## Existing Active/Snoozed Ledger Items (deduplicate against these!)\n\
{ledger}\n\n\
## Tracked Projects State\n\
{proj_state}\n\n\
## Tier-0 / Tier-0.5 Sync Summary\n\
```json\n\
{sync_json}\n\
```\n\n\
## New Raw Intake Candidates (since {since})\n\
```json\n\
{cands_json}\n\
```\n\
{gmail_section}{calendar_section}\n\
## Your Job\n\
1. Review any Gmail delta, Calendar lookahead, and raw candidates above. Ignore casual chat, newsletters, or already-resolved Q&A.\n\
2. For any `source: \"antigravity\"` conversation candidate:\n\
   - If `local_extracted_claims` is present, it was extracted locally by Tier-0.5 across ALL unseen user turns — verify each claim against the ledger and `turns`.\n\
   - Update global tracked project state via `{baldric_bin} project update \"<project_name>\" --state \"...\" --leftovers \"...\" --conv-id \"<cid>\" --conv-title \"<title>\"`.\n\
   - Promote ONLY concrete leftovers or deferred actions into the Action Ledger.\n\
3. Add/update any other genuine obligation, bill, commitment, or follow-up with clear provenance.\n\
4. Stay quiet during routine ingestion unless an urgent P0 deadline is imminent within 2 hours.\n\
5. ALWAYS finish cleanly:\n\
   - `{baldric_bin} ingest-mark`\n\
   - `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n",
        repo = cfg.repo_root.display(),
        home = paths.home.display(),
        ledger = format_ledger_for_prompt(&open_items),
        since = summary.since_iso,
    )
}

/// Slim delta prompt for Turns 2..N on the same-day daily ingest conversation.
/// Omits PREFERENCES.md, SKILL preamble, and Tracked Projects State since they are already in Turn 1.
pub fn build_ingest_followup_prompt(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_id: &str,
    summary: &IngestSummary,
) -> String {
    let open_items = db
        .list_ledger_items(Some(&["open", "in_progress", "waiting", "snoozed"]), false, 60)
        .unwrap_or_default();
    let baldric_bin = baldric_bin_str(cfg);
    let today = utc_now_iso()[..10].to_string();
    let (gmail_section, calendar_section) =
        build_ingest_external_sections(cfg, db, summary, &baldric_bin, &today);

    let sync_meta = json!({
        "since_iso": summary.since_iso,
        "upserted_by_source": summary.upserted_by_source,
        "prefilter": summary.prefilter,
        "needs_llm_triage": summary.needs_llm_triage,
        "gmail_due": summary.gmail_due,
        "gcalendar_due": summary.gcalendar_due,
    });
    let sync_json = serde_json::to_string_pretty(&sync_meta).unwrap_or_else(|_| "{}".into());
    let cands_json =
        serde_json::to_string_pretty(&summary.raw_candidates).unwrap_or_else(|_| "[]".into());

    format!(
        "[Baldric Ingest turn | run `{run_id}`]\n\
## Existing Active/Snoozed Ledger Items\n\
{ledger}\n\n\
## Tier-0 / Tier-0.5 Sync Summary\n\
```json\n\
{sync_json}\n\
```\n\n\
## New Raw Intake Candidates (since {since})\n\
```json\n\
{cands_json}\n\
```\n\
{gmail_section}{calendar_section}\n\
Apply your established Baldric Ingest rules (deduplicate against ledger, stay quiet unless urgent P0 <2h), then finish cleanly:\n\
- `{baldric_bin} ingest-mark`\n\
- `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n",
        ledger = format_ledger_for_prompt(&open_items),
        since = summary.since_iso,
    )
}

/// Tailored prompt for cross-repo `repo_worker` delegations.
/// Only injects the ask, staged workspace files, concise-bullets instruction, and any
/// `RepoWorker`-relevant global/coding rules from PREFERENCES.md (never brief/calendar/timer/routing rules).
pub fn build_repo_worker_prompt(
    cfg: &BaldricConfig,
    final_ask: &str,
    staged_files: &[PathBuf],
    route: Option<&crate::route::RouteId>,
) -> String {
    let surface_name = route
        .map(|r| r.surface().display_name())
        .unwrap_or("Telegram");
    let files_section = if staged_files.is_empty() {
        String::new()
    } else {
        let lines: Vec<String> = staged_files
            .iter()
            .map(|p| format!("- `{}`", p.display()))
            .collect();
        format!(
            "\n\nAttached files (staged inside this workspace — read directly with read_file):\n{}",
            lines.join("\n")
        )
    };
    let prefs = read_preferences_for_role(cfg, PromptRole::RepoWorker);
    let prefs_section = if prefs.trim().is_empty() {
        String::new()
    } else {
        format!("\n\nRelevant preferences:\n{prefs}")
    };

    format!(
        "[Forwarded via Baldric from Ruben on {surface_name}]\n\n{final_ask}{files_section}{prefs_section}\n\n\
        (Work directly in this repository workspace and end with a short, concise summary — brief bullets only, no long write-ups — so Baldric can report back on {surface_name}.)"
    )
}

pub fn build_brief_prompt(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_id: &str,
    manual: bool,
) -> String {
    let paths = cfg.paths();
    let today = utc_now_iso()[..10].to_string();
    let last_brief = db
        .get_kv_or("last_brief_at", "1970-01-01T00:00:00Z")
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into());
    let prefs = read_preferences_for_role(cfg, PromptRole::Brief);
    let prefs_section = format_preferences_section("PREFERENCES.md (Relevant Rules)", &prefs);
    let reported = read_capped(&paths.reported_file(), 15);
    let active_ledger = db
        .list_ledger_items(Some(&["open", "in_progress", "waiting"]), false, 50)
        .unwrap_or_default();
    let recent_history = db
        .get_ledger_history(None, Some(&last_brief), 40)
        .unwrap_or_default();
    let active_tasks = summarize_active_tasks(cfg);
    let stalled = find_stalled_blocked_tasks(&paths, cfg.stalled_blocked_hours).unwrap_or_default();
    let stalled_lines = if stalled.is_empty() {
        "(none)".into()
    } else {
        stalled
            .iter()
            .map(|t| format!("- `{}` {} (waiting_on={})", t.slug, t.title(), t.meta_str("waiting_on")))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let timers = db.list_timers(true).unwrap_or_default();
    let timers_lines = if timers.is_empty() {
        "(none)".into()
    } else {
        timers
            .iter()
            .take(15)
            .map(|t| format!("- `{}` [{}] due {}: {}", t.id, t.kind, t.due_at, t.title))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let baldric_bin = baldric_bin_str(cfg);

    let calendar_section = if cfg.gcalendar_enabled {
        let end_day = (utc_now() + Duration::days(cfg.gcalendar_lookahead_days))
            .format("%Y-%m-%d")
            .to_string();
        format!(
            "\n## Google Calendar Check (STRICTLY `gcalendar readonly` ONLY — NEVER `gcalendar mutate`)\n\
- Check `topics/calendar.md` (if present) for secondary calendar IDs (such as `RB oncall calendar`).\n\
- Run `gcalendar readonly today --json` and `gcalendar readonly events --start {today}T00:00:00Z --end {end_day}T23:59:59Z --max 25 --json` on primary and relevant secondary calendars (`--cal <id>`).\n"
        )
    } else {
        String::new()
    };

    let dedup_key = if manual {
        format!("brief:{run_id}")
    } else {
        format!("brief:{today}")
    };
    let deliver_cmds = {
        let targets: Vec<&str> = if cfg.brief_targets.is_empty() {
            vec!["telegram"]
        } else {
            cfg.brief_targets.iter().map(String::as_str).collect()
        };
        let mut lines = Vec::new();
        for (i, t) in targets.iter().enumerate() {
            let trimmed = t.trim();
            let dk = if i == 0 {
                dedup_key.clone()
            } else {
                format!("{dedup_key}:t{i}")
            };
            if trimmed.eq_ignore_ascii_case("telegram") || trimmed.eq_ignore_ascii_case("tg:general") {
                lines.push(format!(
                    "`{baldric_bin} send --kind digest --dedup-key \"{dk}\" \"<brief text>\"`"
                ));
            } else {
                lines.push(format!(
                    "`{baldric_bin} send --thread {trimmed} --kind digest --dedup-key \"{dk}\" \"<brief text>\"`"
                ));
            }
        }
        lines.join(" and ")
    };
    let hist_json = serde_json::to_string_pretty(&recent_history).unwrap_or_else(|_| "[]".into());

    format!(
        "You are **baldric Chief of Staff — Daily Brief** (run `{run_id}`, date `{today}`). Follow the `baldric-brief` skill in `{repo}/.agents/skills/baldric-brief/SKILL.md`.\n\n\
State home: `{home}`\n\
Brief file: `{brief}`\n\
CLI helper: `{baldric_bin}`\n\n\
{prefs_section}## Prioritized Action Ledger (open / in_progress / waiting)\n\
{ledger}\n\n\
## Ledger State Changes Since Last Brief ({last_brief})\n\
```json\n\
{hist_json}\n\
```\n\n\
## Active Tasks\n\
{active_tasks}\n\n\
## Stalled Blocked Tasks (>{stalled_h}h)\n\
{stalled_lines}\n\n\
## Active Timers\n\
{timers_lines}\n\n\
## Recently Reported\n\
{reported}\n\
{calendar_section}\n\
## Your Job\n\
1. Re-evaluate priorities if any ledger item has been surfaced 3+ times without action, became overdue, or changed state.\n\
2. Write a tight, high-signal daily brief to `{brief}` and deliver the same clean text to Telegram:\n\
   - **No `L-xxx` IDs** — use a single continuous **numbered list** (`1.`, `2.`, `3.`, ...).\n\
   - **Mention each item ONCE** — zero duplication across sections or calendar.\n\
   - **No \"Changed Since Last Brief\" section** and **no boilerplate**.\n\
   - **Do NOT pad** by listing coding projects.\n\
   - **Structure** (omit empty sections, keep under ~15 lines): Date header + 1-line Calendar/On-call summary (if any), **Today**, **Coming up**, and optional 1–2 line **conversational nudge** at the end.\n\
3. Mark surfaced ledger items: `{baldric_bin} ledger mark-surfaced <L-001> ...`\n\
4. Deliver brief: {deliver_cmds}\n\
5. ALWAYS finish cleanly:\n\
   - `{baldric_bin} brief-mark`\n\
   - `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n",
        repo = cfg.repo_root.display(),
        home = paths.home.display(),
        brief = paths.brief_file().display(),
        ledger = format_ledger_for_prompt(&active_ledger),
        stalled_h = cfg.stalled_blocked_hours,
    )
}

pub fn build_weekly_review_prompt(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_id: &str,
    manual: bool,
    route: Option<&crate::route::RouteId>,
) -> String {
    let paths = cfg.paths();
    let now = utc_now();
    let today = now.format("%Y-%m-%d").to_string();
    let week_ago = format_iso(now - Duration::days(7));
    let stale_cutoff = now - Duration::days(14);

    let prefs = read_preferences_for_role(cfg, PromptRole::Review);
    let prefs_section = format_preferences_section("PREFERENCES.md (Relevant Rules)", &prefs);
    let index_text = read_capped(&paths.index_file(), 80);
    let week_history = db
        .get_ledger_history(None, Some(&week_ago), 60)
        .unwrap_or_default();
    let week_hist_compact: Vec<serde_json::Value> = week_history
        .into_iter()
        .filter(|h| h.event_type != "surfaced")
        .map(|h| {
            let item = db.get_ledger_item(&h.item_id).ok().flatten();
            json!({
                "title": item.as_ref().map(|i| i.title.as_str()).unwrap_or(""),
                "category": item.as_ref().map(|i| i.category.as_str()).unwrap_or(""),
                "event_type": h.event_type,
                "new_value": h.new_value,
                "reason": h.reason,
                "changed_at": h.changed_at,
            })
        })
        .collect();

    let all_projects = db
        .list_project_states(Some(&["active", "paused"]), false, 30)
        .unwrap_or_default();
    let mut moved_projects = Vec::new();
    let mut stale_projects = Vec::new();
    for p in &all_projects {
        let act_dt = parse_iso(&p.last_activity_at).ok();
        let line = format!(
            "- **{}** [{}] (last: {}) — state: {} | leftovers: {}",
            p.name,
            p.status,
            &p.last_activity_at[..10.min(p.last_activity_at.len())],
            if p.current_state.is_empty() { "-" } else { &p.current_state },
            if p.leftovers.is_empty() { "none" } else { &p.leftovers },
        );
        if act_dt.map(|d| d >= now - Duration::days(7)).unwrap_or(false) {
            moved_projects.push(line.clone());
        }
        if act_dt.map(|d| d < stale_cutoff).unwrap_or(false) && !p.leftovers.is_empty() {
            stale_projects.push(line);
        }
    }

    let moved_str = if moved_projects.is_empty() {
        "(none)".into()
    } else {
        moved_projects.join("\n")
    };
    let stale_str = if stale_projects.is_empty() {
        "(none)".into()
    } else {
        stale_projects.join("\n")
    };
    let _ = sync_unrecorded_usage(cfg, db, 100);
    let usage_line = summarize_usage(db, Some(7), "Last 7 Days")
        .map(|s| format_usage_one_liner(&s))
        .unwrap_or_else(|_| "(unavailable)".into());
    let hist_json = serde_json::to_string_pretty(&week_hist_compact).unwrap_or_else(|_| "[]".into());
    let baldric_bin = baldric_bin_str(cfg);
    let dedup_key = if manual {
        format!("review:{run_id}")
    } else {
        format!("review:{today}")
    };
    let thread_flag = route
        .and_then(|r| r.cli_thread_arg())
        .map(|tid| format!("--thread {tid} "))
        .unwrap_or_default();

    format!(
        "You are **baldric Chief of Staff — Weekly Review** (run `{run_id}`, week ending `{today}`). Follow `.agents/skills/baldric-review/SKILL.md`.\n\n\
State home: `{home}`\n\
CLI helper: `{baldric_bin}`\n\n\
{prefs_section}## Projects Active This Week\n\
{moved_str}\n\n\
## Projects Idle >14 Days With Open Leftovers\n\
{stale_str}\n\n\
## Weekly Token Usage (Last 7 Days)\n\
{usage_line}\n\n\
## Ledger Activity (Last 7 Days)\n\
```json\n\
{hist_json}\n\
```\n\n\
## Current Memory Index (INDEX.md)\n\
{index_text}\n\n\
## Your Job\n\
1. Synthesize a crisp, 6–12 line **Weekly Review** for Telegram (no `L-xxx` IDs, no boilerplate, omit empty sections):\n\
   - **Moved this week:** brief recap of fun/side projects and home/life items that moved or closed.\n\
   - **Idle >14d with leftovers:** list any stale projects above and ask whether to keep active, pause, or park.\n\
   - **Memory check:** mention 1–2 notable durable facts recently captured (or ask if anything in `topics/home.md` / `topics/interests.md` needs correcting).\n\
   - **Token pulse:** include a compact 1-line summary of the week's token spend & cache-hit rate above.\n\
2. Deliver to Telegram:\n\
   `{baldric_bin} send {thread_flag}--kind digest --dedup-key \"{dedup_key}\" \"<weekly review text>\"`\n\
3. ALWAYS finish cleanly:\n\
   - `{baldric_bin} review-mark`\n\
   - `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n",
        home = paths.home.display(),
    )
}

pub fn build_scout_prompt(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_id: &str,
    manual: bool,
    target_route: Option<&crate::route::RouteId>,
) -> String {
    let paths = cfg.paths();
    let now = utc_now();
    let today = now.format("%Y-%m-%d").to_string();
    let end_day = (now + Duration::days(7)).format("%Y-%m-%d").to_string();

    let prefs = read_preferences_for_role(cfg, PromptRole::Scout);
    let prefs_section = format_preferences_section("PREFERENCES.md (Relevant Rules)", &prefs);
    let interests = read_capped(&paths.topics_dir().join("interests.md"), cfg.max_topic_lines);
    let home_topic = read_capped(&paths.topics_dir().join("home.md"), cfg.max_topic_lines);
    let projects_state = read_capped(&paths.topics_dir().join("projects-state.md"), 90);
    let index_text = read_capped(&paths.index_file(), 80);

    let active_ledger = db
        .list_ledger_items(Some(&["open", "in_progress", "waiting"]), false, 35)
        .unwrap_or_default();
    let active_tasks = summarize_active_tasks(cfg);

    let recent_sparks = db.list_sparks(None, 30).unwrap_or_default();
    let kept_feeds = db.list_feed_items_by_status("kept", 8).unwrap_or_default();
    let feed_hits_section = if kept_feeds.is_empty() {
        String::new()
    } else {
        let lines: Vec<String> = kept_feeds
            .iter()
            .map(|it| {
                let why = if it.filter_reason.is_empty() {
                    String::new()
                } else {
                    format!(" — *{}*", it.filter_reason)
                };
                format!("- [{}] **{}** ({}){why}", it.feed_name, it.title, it.link)
            })
            .collect();
        format!(
            "## Distilled Feed Hits (Pre-Filtered by OpenCode Go `{}`)\n{}\n\n",
            cfg.opencode_filter_model,
            lines.join("\n")
        )
    };
    let sparks_history = if recent_sparks.is_empty() {
        "(none yet — this is your first scout pass!)".to_string()
    } else {
        recent_sparks
            .iter()
            .map(|s| {
                let fb = if s.feedback.is_empty() {
                    String::new()
                } else {
                    format!(" — note: {}", s.feedback)
                };
                format!(
                    "- `{}` [{} | {}] {} (sources: {}; key: `{}`){fb}",
                    s.id,
                    s.status,
                    s.category,
                    s.title,
                    s.sources,
                    s.dedup_key.as_deref().unwrap_or("-")
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    let calendar_hint = if cfg.gcalendar_enabled {
        format!(
            "- **Calendar RO:** run `gcalendar readonly events --start {today}T00:00:00Z --end {end_day}T23:59:59Z --max 25 --json` (check `topics/calendar.md` for secondary calendars like `RB oncall calendar`) to spot upcoming prep needs OR open evening/weekend windows.\n"
        )
    } else {
        String::new()
    };
    let mail_hint = if cfg.gmail_enabled || cfg.icloud_imap_enabled {
        "- **Mail RO (optional):** run a quick `gmail readonly search \"newer_than:3d\" --max 10` or `baldric mail search \"<interest keyword>\"` ONLY if looking for an interesting link/event/thread that intersects with `topics/interests.md` or upcoming prep.\n"
    } else {
        ""
    };

    let thread_flag = target_route
        .and_then(|r| r.cli_thread_arg())
        .map(|tid| format!("--thread {tid} "))
        .unwrap_or_default();
    let route_note = target_route
        .map(|r| format!("Target Discord route: `{}` (pass `--thread {}` on `baldric spark add`)", r.canonical(), r.canonical()))
        .unwrap_or_else(|| "Target Discord route: default Discord channel (or pass `--thread dc:<id>`)".into());
    let baldric_bin = baldric_bin_str(cfg);
    let mode_note = if manual {
        "Manual `/scout` trigger — try to surface 1–2 genuinely great sparks if warranted, but still skip fluff."
    } else {
        "Scheduled daily Scout pass — silence is better than filler! Post 0–2 sparks max."
    };

    format!(
        "You are **baldric Scout** (proactive \"tickle your fancy\" analyst, run `{run_id}`, date `{today}`). Follow `.agents/skills/baldric-scout/SKILL.md`.\n\
{mode_note}\n\n\
State home: `{home}`\n\
CLI helper: `{baldric_bin}`\n\
{route_note}\n\n\
{prefs_section}## Who Ruben Is — Interests & Tastes (`topics/interests.md`)\n\
{interests}\n\n\
## Home & Life Context (`topics/home.md`)\n\
{home_topic}\n\n\
## Tracked Projects & Leftovers (`topics/projects-state.md`)\n\
{projects_state}\n\n\
## Active Action Ledger (open / in_progress / waiting)\n\
{ledger}\n\n\
## Active Tasks\n\
{active_tasks}\n\n\
## All Memory Topics (`INDEX.md` — read_file any relevant topic)\n\
{index_text}\n\n\
{feed_hits_section}## Past Sparks & Feedback (NEVER repeat these; learn from `liked` vs `dismissed`!)\n\
{sparks_history}\n\n\
## Optional Read-Only Signals You May Check\n\
{calendar_hint}{mail_hint}\
- **Web Discovery (optional, max 1–2 targeted queries):** you may use `search_web` to spot a genuinely neat recent paper, tool, release, or rabbit hole tightly aligned with `topics/interests.md` or active projects (skip generic SEO fluff).\n\n\
## Your Job (High-Signal, Zero-Spam Proactivity)\n\
1. Look across Ruben's interests, home life, projects/leftovers, upcoming calendar/tasks, and (optionally) recent mail/web for **0 to 2 genuinely delightful or high-leverage sparks** across:\n\
   - `project`: a fun side-project nudge, paused leftover matching an upcoming free window, or cross-repo idea.\n\
   - `prep`: a proactive shortcut or ahead-of-time prep offer for something coming up in the ledger/calendar.\n\
   - `discovery`: a specific paper, tool, article, or hardware/math/coding rabbit hole that genuinely matches `topics/interests.md`.\n\
   - `connection`: a non-obvious link between two things in Ruben's world.\n\
   - `calibration` (optional, **max 1 per day**): if you notice a recurring or emerging theme across projects, tasks, mail, or threads that is NOT yet confirmed `#direct` in `topics/interests.md`, you may post a crisp 1-line check-in asking whether it's an ongoing interest to scout for or just a one-off (Ruben can answer with one tap on `👍 Interesting` / `👎 Pass` or reply in a thread).\n\
2. **Hard quality bar:**\n\
   - Every spark MUST intersect **at least 2 concrete signals** (cite them in `--sources`).\n\
   - Keep each spark tight (2–4 crisp lines: the hook, *why* it connects to Ruben, and an optional 1-line offer like *\"Reply in a thread if you want me to spin up a worker...\"*).\n\
   - NEVER repeat anything in Past Sparks above. Respect `dismissed` patterns and lean into `liked` patterns.\n\
   - If nothing truly crosses the bar today, post **0 sparks** and exit quietly.\n\
3. For each spark you decide to surface (at most 2, plus at most 1 `calibration` check-in), post it to Discord via:\n\
   `{baldric_bin} spark add \"<crisp title>\" --category <project|prep|discovery|connection|calibration> --sources \"<sig1 + sig2>\" --dedup-key \"<stable-slug>\" {thread_flag}--body \"<1-4 crisp lines>\"`\n\
   (This saves the spark in SQLite and delivers it to Discord with `👍 Interesting` / `👎 Pass` feedback buttons.)\n\
4. ALWAYS finish cleanly:\n\
   - `{baldric_bin} scout-mark`\n\
   - `{baldric_bin} run-finish {run_id} --summary \"<1-line summary>\"`\n",
        home = paths.home.display(),
        ledger = format_ledger_for_prompt(&active_ledger),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::load_config;
    use crate::route::RouteId;
    use tempfile::tempdir;

    const SAMPLE_PREFS: &str = "\
# Preferences & Direct Rules
<!-- Keep under 50 lines. Always loaded at the start of every run. -->

## Communication
- Start quiet: only send a message when there is an outcome. #direct
- Keep Telegram messages concise and scannable. #direct
- Cross-repo / separate agent delegations (`repo-dispatch`): always explicitly instruct the target agent to keep its response short. #direct
- Daily briefs: tight, zero-duplication format using numbered lists (no `L-xxx` IDs). Do NOT pad briefs by listing coding projects. #direct
- Always use metric units and 24h time. #direct

## Routing & Autonomy
- Route routine triage, Q&A, and simple tasks to cheap models (`flash` / `flash_lite`). #direct
- Reserve heavy models (`pro` / Neon) for complex reasoning, coding, or escalated tasks. #direct
- Ask for approval before external side effects (emails, purchases, destructive changes). #direct
- Timers: \"remind me\" MUST default to `mode=remind`. #direct

## Environment
- State directory: `~/.baldric/` #direct
- Schedule / Mac access: on weekdays, assume Ruben is at the office (WFO). #direct
- Calendar: on `RB oncall calendar`, only 12h timed blocks are on-call shifts. #direct
- Custom brief-only note. #role:brief
- Custom coding-only note. #role:worker,repo_worker
";

    #[test]
    fn preferences_filtered_cleanly_per_role() {
        let worker = filter_preferences_for_role(SAMPLE_PREFS, PromptRole::Worker);
        assert!(!worker.contains("Daily briefs:"));
        assert!(!worker.contains("repo-dispatch"));
        assert!(!worker.contains("Route routine triage"));
        assert!(!worker.contains("RB oncall calendar"));
        assert!(!worker.contains("Custom brief-only note"));
        assert!(worker.contains("Ask for approval before external side effects"));
        assert!(worker.contains("Timers:"));
        assert!(worker.contains("Always use metric units"));
        assert!(worker.contains("Custom coding-only note"));

        let repo = filter_preferences_for_role(SAMPLE_PREFS, PromptRole::RepoWorker);
        assert!(!repo.contains("Daily briefs:"));
        assert!(!repo.contains("repo-dispatch"));
        assert!(!repo.contains("Route routine triage"));
        assert!(!repo.contains("Timers:"));
        assert!(!repo.contains("RB oncall calendar"));
        assert!(!repo.contains("~/.baldric/"));
        assert!(!repo.contains("Start quiet"));
        assert!(repo.contains("Ask for approval before external side effects"));
        assert!(repo.contains("Always use metric units"));
        assert!(repo.contains("Custom coding-only note"));

        let ingest = filter_preferences_for_role(SAMPLE_PREFS, PromptRole::Ingest);
        assert!(!ingest.contains("Daily briefs:"));
        assert!(!ingest.contains("repo-dispatch"));
        assert!(!ingest.contains("Route routine triage"));
        assert!(!ingest.contains("Timers:"));
        assert!(!ingest.contains("Custom coding-only note"));
        assert!(ingest.contains("RB oncall calendar"));
        assert!(ingest.contains("Start quiet"));
        assert!(ingest.contains("Always use metric units"));

        let brief = filter_preferences_for_role(SAMPLE_PREFS, PromptRole::Brief);
        assert!(brief.contains("Daily briefs:"));
        assert!(brief.contains("Custom brief-only note"));
        assert!(brief.contains("RB oncall calendar"));
        assert!(brief.contains("Always use metric units"));
        assert!(!brief.contains("repo-dispatch"));
        assert!(!brief.contains("Route routine triage"));
        assert!(!brief.contains("Timers:"));
        assert!(!brief.contains("Custom coding-only note"));

        let overseer = filter_preferences_for_role(SAMPLE_PREFS, PromptRole::Overseer);
        assert!(overseer.contains("repo-dispatch"));
        assert!(overseer.contains("Route routine triage"));
        assert!(overseer.contains("Timers:"));
        assert!(overseer.contains("RB oncall calendar"));
        assert!(!overseer.contains("Daily briefs:"));
        assert!(!overseer.contains("Custom brief-only note"));

        // Dreamer keeps full raw PREFERENCES.md so it can audit/prune it.
        let dreamer = filter_preferences_for_role(SAMPLE_PREFS, PromptRole::Dreamer);
        assert!(dreamer.contains("Daily briefs:"));
        assert!(dreamer.contains("repo-dispatch"));
        assert!(dreamer.contains("# Preferences & Direct Rules"));
    }

    #[test]
    fn repo_worker_prompt_is_tailored_and_surface_aware() {
        let dir = tempdir().unwrap();
        let cfg = load_config(Some(dir.path())).unwrap();
        fs::create_dir_all(cfg.paths().home.clone()).unwrap();
        fs::write(cfg.paths().preferences_file(), SAMPLE_PREFS).unwrap();

        let route = RouteId::discord("123456");
        let prompt = build_repo_worker_prompt(
            &cfg,
            "Fix failing parser test",
            &[PathBuf::from(".baldric-handoff/spec.md")],
            Some(&route),
        );
        assert!(prompt.contains("from Ruben on Discord"));
        assert!(prompt.contains("brief bullets only, no long write-ups"));
        assert!(prompt.contains(".baldric-handoff/spec.md"));
        assert!(prompt.contains("Always use metric units"));
        assert!(prompt.contains("Custom coding-only note"));
        assert!(!prompt.contains("Daily briefs:"));
        assert!(!prompt.contains("RB oncall calendar"));
        assert!(!prompt.contains("~/.baldric/"));
    }
}
