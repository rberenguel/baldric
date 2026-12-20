//! `baldric` CLI — 100% parity with the Python CLI over `~/.baldric/`.

use anyhow::{bail, Result};
use clap::{Parser, Subcommand};
use serde_json::{json, Value};
use std::fs;
use std::io::{self, Read};
use std::path::PathBuf;

use baldric::agentapi::AntigravityDispatcher;
use baldric::config::{expand_tilde, load_config, BaldricConfig};
use baldric::db::{
    format_iso, parse_iso, utc_now, utc_now_iso, BaldricDB, LedgerUpdate, NewLedgerItem,
    ProjectStateUpdate,
};
use baldric::discord::{encode_discord_emoji, DiscordClient, DiscordTransport};
use baldric::imap_mail::{build_icloud_client, sync_icloud_mail, ImapMailClient};
use baldric::hygiene::{cleanup_stale_conversations, ConvCleanupOpts};
use baldric::ingest::{
    commit_pending_conv_watermarks, run_deterministic_ingest, sync_projects_state_topic,
};
use baldric::ledger::{ledger_maintenance, parse_duration, render_ledger_markdown};
use baldric::memory::{
    archive_done_tasks, audit_memory_health, create_task_with_route, ensure_topic_exists,
    init_state, list_tasks, parse_task_file, resolve_task_path, scan_dream_deltas,
    surface_relevant_topics, sync_index_fts, update_task, write_topic, CreateTaskOpts,
    UpdateTaskOpts,
};
use baldric::opencode::{digest_material, extract_material, sync_and_filter_feeds};
use baldric::projects::{scan_antigravity_conversations, scan_code_projects};
use baldric::render::{render_dot, render_gnuplot, render_svg, RenderOpts};
use baldric::route::RouteId;
use baldric::telegram::{TelegramClient, TelegramTransport};
use baldric::usage::{
    fmt_tok, record_run_usage, render_usage_html, repair_misattributed_runs, summarize_usage,
    sync_unrecorded_usage, TokenBucket,
};

#[derive(Parser)]
#[command(name = "baldric", about = "Baldric autonomous agent & chief-of-staff CLI (Rust)")]
struct Cli {
    /// Override BALDRIC_HOME (default: ~/.baldric)
    #[arg(long)]
    home: Option<PathBuf>,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Initialize ~/.baldric state directory
    Init {
        #[arg(long)]
        chat_id: Option<i64>,
        #[arg(long)]
        project_id: Option<String>,
        #[arg(long)]
        timezone: Option<String>,
    },
    /// Show exact token usage by role, model, day, week, task/repo, and thread (0 LLM tokens)
    Usage {
        /// Number of days to include (default: 7; ignored if --all is set)
        #[arg(long, default_value_t = 7)]
        days: i64,
        /// Include all recorded history
        #[arg(long)]
        all: bool,
        /// Dimension to display: all | role | model | day | week | task | thread
        #[arg(long, default_value = "all")]
        by: String,
        /// Backfill all historical finished runs from Antigravity transcript.jsonl files
        #[arg(long)]
        backfill: bool,
        /// Generate self-contained local HTML usage dashboard (default: ~/.baldric/reports/usage.html)
        #[arg(long, num_args = 0..=1, default_missing_value = "__DEFAULT__")]
        html: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Show baldric queue, runs, timers, and memory health
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Print latest BRIEF.md
    Brief,
    /// Enqueue a message or file to the outbox (delivered by baldricd)
    Send {
        /// Message/caption text (or '-' for stdin; optional with --file)
        text: Option<String>,
        /// Attach a local file and deliver via Telegram sendDocument
        #[arg(long, short = 'f')]
        file: Option<PathBuf>,
        #[arg(long, default_value = "message")]
        kind: String,
        #[arg(long)]
        task: Option<String>,
        #[arg(long)]
        dedup_key: Option<String>,
        /// Target route / thread (`<tid>`, `tg:<tid>`, or `dc:<channel_or_thread_id>`)
        #[arg(long)]
        thread: Option<String>,
    },
    /// React to a Discord message with an emoji (delivered via baldricd outbox)
    React {
        /// Emoji to react with (Unicode like 👍 or 👀, or custom name:id)
        emoji: String,
        /// Target Discord route / thread (`dc:<channel_or_thread_id>`)
        #[arg(long)]
        thread: String,
        /// Specific Discord message_id to react to (defaults to latest inbound message in that route)
        #[arg(long)]
        message_id: Option<String>,
        /// Remove our bot's reaction instead of adding it
        #[arg(long)]
        remove: bool,
        #[arg(long)]
        dedup_key: Option<String>,
    },
    /// Re-queue failed outbox messages for delivery
    OutboxRetry {
        outbox_id: Option<i64>,
    },
    /// Enqueue a synthetic event into the inbox
    Enqueue {
        text: String,
        #[arg(long, default_value = "cli")]
        source: String,
        #[arg(long, default_value = "user_message")]
        kind: String,
        #[arg(long)]
        task: Option<String>,
        #[arg(long)]
        external_id: Option<String>,
        #[arg(long, default_value_t = 0)]
        priority: i64,
    },
    /// Dispatch a task to a Worker via baldricd
    Dispatch {
        slug: String,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        new_conversation: bool,
        /// Route / thread (`<tid>`, `tg:<tid>`, or `dc:<id>`) to patch through to this Worker
        #[arg(long)]
        thread: Option<String>,
    },
    /// Dispatch an instruction to another repository's Antigravity workspace
    RepoDispatch {
        repo: String,
        ask: String,
        /// Start a fresh conversation in the target repo workspace instead of continuing an existing one
        #[arg(long)]
        new: bool,
        /// Target a specific existing Antigravity conversation UUID in that repo
        #[arg(long)]
        conv: Option<String>,
        #[arg(long)]
        model: Option<String>,
        /// Reply back into this route / thread (`<tid>`, `tg:<tid>`, or `dc:<id>`) when finished
        #[arg(long)]
        thread: Option<String>,
        /// Stage one or more local files into the target repo's `.baldric-handoff/` directory
        #[arg(long = "file")]
        files: Vec<String>,
    },
    /// Manage Telegram Threaded Mode topics and repo bindings
    Thread {
        #[command(subcommand)]
        sub: ThreadCmd,
    },
    /// Report Worker outcome/blocker/approval/escalation back to Overseer
    Report {
        slug: String,
        summary: String,
        /// done | approval | blocked | progress | failed | escalate
        #[arg(long, default_value = "done")]
        status: String,
        #[arg(long)]
        question: Option<String>,
        #[arg(long)]
        artifact: Vec<String>,
        #[arg(long)]
        run_id: Option<String>,
        /// Override target route / thread (auto-read from tasks/<slug>.md if omitted)
        #[arg(long)]
        thread: Option<String>,
        /// Detach this Worker from the Telegram thread so future messages return to the Overseer
        #[arg(long)]
        detach: bool,
    },
    /// Mark an active run as completed
    RunFinish {
        run_id: String,
        #[arg(long, default_value = "done")]
        status: String,
        #[arg(long, default_value = "")]
        summary: String,
    },
    /// Manage tasks/*.md files
    Task {
        #[command(subcommand)]
        sub: TaskCmd,
    },
    /// Search, write, sync, and audit topics/*.md + INDEX.md
    Topic {
        #[command(subcommand)]
        sub: TopicCmd,
    },
    /// Manage follow-up and recurring schedule timers
    Timer {
        #[command(subcommand)]
        sub: TimerCmd,
    },
    /// Manage prioritized chief-of-staff Action Ledger
    Ledger {
        #[command(subcommand)]
        sub: LedgerCmd,
    },
    /// Manage tracked global project state & leftovers
    Project {
        #[command(subcommand)]
        sub: ProjectCmd,
    },
    /// Scan active ~/code projects & recent Antigravity conversations (0 tokens)
    Projects {
        #[arg(long)]
        json: bool,
    },
    /// Strictly read-only iCloud Mail IMAP setup, sync, search, and read
    Mail {
        #[command(subcommand)]
        sub: MailCmd,
    },
    /// Run Tier-0 deterministic ingestion (or --trigger full pass)
    IngestRun {
        #[arg(long)]
        trigger: bool,
        #[arg(long, default_value = "")]
        reason: String,
    },
    /// Record last_ingest_at = now, commit staged watermarks, and refresh LEDGER.md
    IngestMark,
    /// Set last_gmail_ingest_epoch watermark (now, or --rewind 7d)
    GmailMark {
        #[arg(long)]
        rewind: Option<String>,
    },
    /// Advance last_gcalendar_ingest_epoch watermark to now
    GcalendarMark,
    /// Enqueue a Daily Brief generation run
    BriefTrigger {
        #[arg(long, default_value = "")]
        reason: String,
        #[arg(long)]
        manual: bool,
        #[arg(long)]
        dedup_day: bool,
    },
    /// Record last_brief_at = now
    BriefMark,
    /// Enqueue a Weekly Review generation run
    ReviewTrigger {
        #[arg(long, default_value = "")]
        reason: String,
        #[arg(long)]
        manual: bool,
        #[arg(long)]
        dedup_day: bool,
        #[arg(long)]
        thread: Option<String>,
    },
    /// Record last_review_at = now
    ReviewMark,
    /// Manage proactive Scout sparks (create, list, record 👍/👎 feedback)
    Spark {
        #[command(subcommand)]
        sub: SparkCmd,
    },
    /// Enqueue a daily proactive Scout ("tickle your fancy") run
    ScoutTrigger {
        #[arg(long, default_value = "")]
        reason: String,
        #[arg(long)]
        manual: bool,
        #[arg(long)]
        dedup_day: bool,
        #[arg(long)]
        thread: Option<String>,
    },
    /// Record last_scout_at = now
    ScoutMark,
    /// Deep-read & digest a URL, PDF, file, or stdin ('-') via optional OpenCode Go (kimi-k3.1-pro)
    Digest {
        /// URL (http/https), local file/PDF path, or '-' for stdin
        source: String,
        /// Optional focus question or angle
        #[arg(long)]
        focus: Option<String>,
        /// Override OpenCode Go model ID (default: opencode_digest_model)
        #[arg(long)]
        model: Option<String>,
        /// Optional output Markdown file path
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Manage optional RSS/Atom feeds pre-filtered by OpenCode Go (glm-5.3) for daily Scout
    Feed {
        #[command(subcommand)]
        sub: FeedCmd,
    },
    /// Render deterministic plots & diagrams (gnuplot, svg, dot) to PNG/PDF/SVG
    Render {
        #[command(subcommand)]
        sub: RenderCmd,
    },
    /// Output JSON delta manifest for two-pass dreaming
    DreamPlan,
    /// Enqueue a serialized dreamer pass via baldricd
    DreamTrigger {
        #[arg(long, default_value = "")]
        reason: String,
        #[arg(long)]
        manual: bool,
        #[arg(long)]
        dedup_day: bool,
    },
    /// Record last_dreamed_at = now and resync FTS5
    DreamMark,
    /// Archive or delete stale automated conversations (>1d) and old idle interactive threads
    ConvCleanup {
        /// Retention in days for automated conversations (ingest/brief/review/dreamer)
        #[arg(long)]
        automated_days: Option<i64>,
        /// Archive threshold in days for idle interactive conversations (overseer/worker/repo)
        #[arg(long)]
        interactive_days: Option<i64>,
        /// Permanently delete stale automated conversations instead of archiving them
        #[arg(long)]
        delete_automated: bool,
        /// Preview candidates without mutating Antigravity conversations
        #[arg(long)]
        dry_run: bool,
    },
    /// Seed default recurring schedules (periodic-ingest, daily-brief, weekly-review, nightly-dreamer)
    SchedulesInit,
    /// Detect Telegram chat_id from recent bot updates
    TelegramDetectChat {
        #[arg(long)]
        save: bool,
    },
    /// Apple Reminders integration (auth status/request, list calendars, manual sync)
    Reminders {
        #[command(subcommand)]
        sub: RemindersCmd,
    },
}

#[derive(Subcommand)]
enum RemindersCmd {
    /// Check macOS EventKit Reminders authorization status (does not trigger prompt)
    AuthStatus,
    /// Request macOS EventKit Reminders full access (triggers TCC prompt if not determined)
    AuthRequest,
    /// List available Apple Reminders lists
    Lists,
    /// Run a Phase 1 Apple Reminders sync now (inbound pull + completion write-back)
    Sync {
        /// Force sync even if apple_reminders_enabled is false in config.json
        #[arg(long)]
        force: bool,
    },
}

#[derive(Subcommand)]
enum TaskCmd {
    Create {
        title: String,
        #[arg(long)]
        slug: Option<String>,
        #[arg(long, default_value = "standard")]
        complexity: String,
        #[arg(long)]
        model: Option<String>,
        /// Route / thread (`<tid>`, `tg:<tid>`, or `dc:<id>`) that originated this task
        #[arg(long)]
        thread: Option<String>,
        #[arg(long, default_value = "")]
        waiting_on: String,
        #[arg(long, default_value = "")]
        next_check: String,
        #[arg(long)]
        check: Vec<String>,
        #[arg(long, default_value = "")]
        body: String,
    },
    Update {
        slug: String,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        complexity: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        conversation_id: Option<String>,
        #[arg(long)]
        waiting_on: Option<String>,
        #[arg(long)]
        next_check: Option<String>,
        #[arg(long)]
        artifact: Option<String>,
        #[arg(long)]
        note: Option<String>,
        #[arg(long)]
        verified: bool,
        #[arg(long)]
        force: bool,
    },
    List {
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
    },
    ArchiveDone,
}

#[derive(Subcommand)]
enum TopicCmd {
    Search {
        query: String,
        #[arg(long, default_value_t = 5)]
        top_k: usize,
        #[arg(long)]
        json: bool,
    },
    Write {
        slug: String,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        entities: Option<String>,
        #[arg(long)]
        content: Option<String>,
        #[arg(long)]
        file: Option<PathBuf>,
    },
    Sync,
    Audit,
}

#[derive(Subcommand)]
enum TimerCmd {
    Followup {
        title: String,
        #[arg(long = "in")]
        in_duration: Option<String>,
        #[arg(long)]
        at: Option<String>,
        #[arg(long)]
        task: Option<String>,
        #[arg(long, default_value = "remind")]
        mode: String,
        #[arg(long)]
        note: Option<String>,
    },
    Schedule {
        title: String,
        #[arg(long)]
        cron: String,
        #[arg(long)]
        tz: Option<String>,
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        event_kind: Option<String>,
        #[arg(long)]
        task: Option<String>,
    },
    List {
        #[arg(long)]
        all: bool,
    },
    Cancel {
        timer_id: String,
    },
}

#[derive(Subcommand)]
enum LedgerCmd {
    Add {
        title: String,
        #[arg(long, default_value_t = 2)]
        priority: i64,
        #[arg(long, default_value = "open")]
        status: String,
        #[arg(long, default_value = "general")]
        category: String,
        #[arg(long, default_value = "manual")]
        source: String,
        #[arg(long)]
        source_ref: Option<String>,
        #[arg(long)]
        provenance: Option<String>,
        #[arg(long, default_value = "")]
        details: String,
        #[arg(long)]
        due: Option<String>,
        #[arg(long, default_value = "")]
        waiting_on: String,
        #[arg(long)]
        task: Option<String>,
        #[arg(long, default_value = "baldric")]
        actor: String,
        #[arg(long, default_value = "")]
        reason: String,
    },
    Update {
        item_id: String,
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        details: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        priority: Option<i64>,
        #[arg(long)]
        category: Option<String>,
        #[arg(long)]
        due: Option<String>,
        #[arg(long)]
        waiting_on: Option<String>,
        #[arg(long)]
        task: Option<String>,
        #[arg(long, default_value = "")]
        reason: String,
        #[arg(long, default_value = "baldric")]
        actor: String,
    },
    Done {
        item_id: String,
        #[arg(long, default_value = "")]
        reason: String,
        #[arg(long, default_value = "user")]
        actor: String,
    },
    Dismiss {
        item_id: String,
        #[arg(long, default_value = "")]
        reason: String,
        #[arg(long, default_value = "user")]
        actor: String,
    },
    Snooze {
        item_id: String,
        #[arg(long = "for")]
        for_duration: Option<String>,
        #[arg(long)]
        until: Option<String>,
        #[arg(long, default_value = "")]
        reason: String,
        #[arg(long, default_value = "user")]
        actor: String,
    },
    List {
        #[arg(long)]
        all: bool,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    History {
        item_id: Option<String>,
        #[arg(long)]
        since: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    MarkSurfaced {
        item_ids: Vec<String>,
        #[arg(long, default_value = "brief")]
        actor: String,
    },
    Maintain,
}

#[derive(Subcommand)]
enum FeedCmd {
    /// Subscribe to an RSS or Atom feed
    Add {
        name: String,
        url: String,
        #[arg(long, default_value = "general")]
        category: String,
    },
    /// List configured RSS/Atom feeds
    List {
        #[arg(long)]
        json: bool,
    },
    /// Remove a feed by name, URL, or ID
    Remove {
        name_or_id: String,
    },
    /// Fetch all enabled feeds locally and pre-filter new items via OpenCode Go (glm-5.3)
    Sync {
        /// Fetch and store items only without calling OpenCode Go filter
        #[arg(long)]
        no_filter: bool,
    },
}

#[derive(Subcommand)]
enum SparkCmd {
    /// Save a proactive spark (deduped) and enqueue it to Discord with 👍/👎 feedback buttons
    Add {
        title: String,
        /// project | prep | discovery | connection | calibration
        #[arg(long, default_value = "connection")]
        category: String,
        #[arg(long, default_value = "")]
        sources: String,
        #[arg(long)]
        dedup_key: Option<String>,
        /// Target Discord route (`dc:<channel_id>`)
        #[arg(long)]
        thread: Option<String>,
        /// Spark body text (or '-' for stdin)
        #[arg(long)]
        body: String,
        /// Save to SQLite only without enqueueing to Discord outbox
        #[arg(long)]
        no_send: bool,
    },
    List {
        #[arg(long)]
        status: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    Feedback {
        id: String,
        /// liked | dismissed | acted | proposed
        #[arg(long)]
        status: String,
        #[arg(long, default_value = "")]
        note: String,
    },
}

#[derive(Subcommand)]
enum ProjectCmd {
    Update {
        name: String,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        path: Option<String>,
        #[arg(long)]
        summary: Option<String>,
        #[arg(long)]
        state: Option<String>,
        #[arg(long)]
        leftovers: Option<String>,
        #[arg(long)]
        conv_id: Option<String>,
        #[arg(long)]
        conv_title: Option<String>,
    },
    List {
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
    },
    /// List recent Antigravity conversations in a tracked repo (for smart thread binding)
    Convs {
        name: String,
        #[arg(long, default_value_t = 10)]
        limit: usize,
        #[arg(long)]
        json: bool,
    },
    Decay,
}

#[derive(Subcommand)]
enum ThreadCmd {
    /// List bound Telegram threads
    List {
        #[arg(long)]
        json: bool,
    },
    /// Create a new Telegram forum topic or Discord thread (with --parent dc:<channel_id>)
    Create {
        title: String,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        topic: Option<String>,
        #[arg(long)]
        model: Option<String>,
        /// Discord parent Text/Forum channel route (`dc:<channel_id>`) to create a Discord thread inside
        #[arg(long)]
        parent: Option<String>,
    },
    /// Rename a Discord thread (via PATCH /channels/{id}) and update its title in chat_routes
    Rename {
        thread_id: String,
        name: String,
    },
    /// Bind an existing chat route (`<tid>`, `tg:<tid>`, or `dc:<channel_id>`) to a repo or memory topic
    Bind {
        thread_id: String,
        /// Target repo name or topic slug (or pass --topic <slug>)
        target: Option<String>,
        #[arg(long)]
        topic: Option<String>,
        /// Bind explicitly to a specific Antigravity conversation UUID
        #[arg(long)]
        conv: Option<String>,
        /// Bind to the repo without attaching to an existing conversation (next message starts fresh)
        #[arg(long)]
        new: bool,
        #[arg(long)]
        title: Option<String>,
        #[arg(long)]
        model: Option<String>,
    },
    /// Unbind a chat route so messages return to Baldric Intake
    Unbind {
        thread_id: String,
    },
    /// Reset the cached conversation context for a route/thread (or General brain if omitted)
    Reset {
        thread_id: Option<String>,
    },
}

#[derive(Subcommand)]
enum RenderCmd {
    /// Render a gnuplot script file (or '-' for stdin) to PNG, PDF, or SVG
    Gnuplot {
        /// Path to .gp script or '-' for stdin
        input: String,
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        #[arg(long, short = 'f')]
        format: Option<String>,
        #[arg(long, default_value_t = 1200)]
        width: u32,
        #[arg(long, default_value_t = 720)]
        height: u32,
        /// Skip default publication preamble (Inter font, clean grid/palette)
        #[arg(long)]
        raw: bool,
    },
    /// Render an SVG file (or '-' for stdin) to crisp PNG/PDF via rsvg-convert
    Svg {
        /// Path to .svg file or '-' for stdin
        input: String,
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        #[arg(long, short = 'f')]
        format: Option<String>,
        #[arg(long, default_value_t = 1600)]
        width: u32,
        #[arg(long, default_value_t = 300)]
        dpi: u32,
        /// Keep transparent background instead of white for PNG
        #[arg(long)]
        transparent: bool,
    },
    /// Render a Graphviz DOT file (or '-' for stdin) to PNG, PDF, or SVG
    Dot {
        /// Path to .dot file or '-' for stdin
        input: String,
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        #[arg(long, short = 'f')]
        format: Option<String>,
        #[arg(long, default_value_t = 220)]
        dpi: u32,
        /// Skip default Inter font / white background flags
        #[arg(long)]
        raw: bool,
    },
}

#[derive(Subcommand)]
enum MailCmd {
    Setup {
        #[arg(long)]
        user: String,
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        mailbox: Option<String>,
        #[arg(long)]
        disable: bool,
    },
    Sync {
        #[arg(long)]
        days: Option<i64>,
        #[arg(long, default_value_t = 30)]
        max: usize,
    },
    Search {
        query: String,
        #[arg(long)]
        live: bool,
        #[arg(long, default_value_t = 90)]
        days: i64,
        #[arg(long, default_value_t = 15)]
        max: usize,
        #[arg(long)]
        json: bool,
    },
    Read {
        uid: i64,
        #[arg(long)]
        live: bool,
        #[arg(long)]
        json: bool,
    },
}

fn print_json<T: serde::Serialize>(val: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(val)?);
    Ok(())
}

fn read_stdin_trimmed() -> Result<String> {
    let mut s = String::new();
    io::stdin().read_to_string(&mut s)?;
    Ok(s.trim().to_string())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let mut cfg: BaldricConfig = load_config(cli.home.as_deref())?;
    let db = BaldricDB::open(cfg.paths().db_file())?;

    match cli.cmd {
        Cmd::Init {
            chat_id,
            project_id,
            timezone,
        } => {
            if let Some(c) = chat_id {
                cfg.telegram_allowed_chat_id = c;
            }
            if let Some(p) = project_id {
                cfg.project_id = p;
            }
            if let Some(t) = timezone {
                cfg.timezone = t;
            }
            let created = init_state(&cfg, &db)?;
            cfg.save()?;
            let (tok, tok_src) = cfg.telegram_token_with_source();
            print_json(&json!({
                "home": cfg.paths().home,
                "created": created,
                "telegram_allowed_chat_id": cfg.telegram_allowed_chat_id,
                "telegram_token_detected": !tok.is_empty(),
                "telegram_token_source": tok_src,
                "timezone": cfg.timezone,
                "models": cfg.models,
            }))?;
        }

        Cmd::Usage {
            days,
            all,
            by,
            backfill,
            html,
            json: as_json,
        } => {
            init_state(&cfg, &db)?;
            let repaired = if backfill {
                repair_misattributed_runs(&cfg, &db)?
            } else {
                0
            };
            let synced = sync_unrecorded_usage(&cfg, &db, if backfill { 5000 } else { 200 })?;
            let (win_days, label) = if all {
                (None, "All Time".to_string())
            } else if days <= 1 {
                (Some(1), "Today".to_string())
            } else {
                (Some(days), format!("Last {days} Days"))
            };
            let summary = summarize_usage(&db, win_days, &label)?;
            let html_written = if let Some(ref raw_path) = html {
                let target = if raw_path == "__DEFAULT__" || raw_path.trim().is_empty() {
                    None
                } else {
                    Some(expand_tilde(raw_path))
                };
                Some(render_usage_html(&cfg, &db, target.as_deref())?)
            } else {
                None
            };

            if as_json {
                print_json(&json!({
                    "repaired_runs": repaired,
                    "synced_runs": synced,
                    "html_path": html_written.as_ref().map(|p| p.to_string_lossy().to_string()),
                    "summary": summary,
                }))?;
            } else {
                if repaired > 0 {
                    println!("Repaired {repaired} misattributed run conversation_id(s) from transcripts.");
                }
                let t = &summary.totals;
                println!("Baldric Token Usage — {} ({} runs, {} LLM steps)", summary.window_label, t.runs, t.llm_steps);
                println!(
                    "Total: {} uncached in | {} cached ({:.1}% hit) | {} out",
                    fmt_tok(t.input_tokens),
                    fmt_tok(t.cache_read_tokens),
                    t.cache_hit_pct,
                    fmt_tok(t.output_tokens),
                );
                let print_section = |title: &str, rows: &[TokenBucket]| {
                    if rows.is_empty() {
                        return;
                    }
                    println!("\n{title}:");
                    for b in rows {
                        println!(
                            "  {:<28} {:>8} in | {:>8} cached ({:>4.0}%) | {:>7} out ({}x)",
                            b.key,
                            fmt_tok(b.input_tokens),
                            fmt_tok(b.cache_read_tokens),
                            b.cache_hit_pct,
                            fmt_tok(b.output_tokens),
                            b.runs,
                        );
                    }
                };
                let dim = by.to_lowercase();
                if dim == "all" || dim == "role" {
                    print_section("By Role", &summary.by_role);
                }
                if dim == "all" || dim == "model" {
                    print_section("By Model", &summary.by_model);
                }
                if dim == "all" || dim == "day" {
                    print_section("By Day", &summary.by_day);
                }
                if dim == "all" || dim == "week" {
                    print_section("By Week", &summary.by_week);
                }
                if dim == "all" || dim == "task" || dim == "repo" {
                    print_section("By Task / Repo", &summary.by_task);
                }
                if dim == "all" || dim == "thread" {
                    print_section("By Telegram Thread", &summary.by_thread);
                }
                if let Some(hp) = html_written {
                    println!("\nHTML dashboard written to: {}", hp.display());
                }
            }
        }

        Cmd::Status { json: as_json } => {
            init_state(&cfg, &db)?;
            let (tok, tok_src) = cfg.telegram_token_with_source();
            let (dc_tok, dc_tok_src) = cfg.discord_token_with_source();
            let (icloud_pw, icloud_src) = cfg.icloud_imap_password_with_source();
            let open_ledger = db
                .list_ledger_items(Some(&["open", "in_progress", "waiting"]), false, 500)?
                .len();
            let pending_in = db.list_events(Some("pending"), 500)?.len();
            let in_prog = db.list_events(Some("in_progress"), 500)?.len();
            let pending_out = db.list_pending_outbox(500)?.len();
            let failed_out = db.list_failed_outbox(500)?.len();
            let active_runs = db.active_runs(None)?;
            let active_timers = db.list_timers(true)?.len();
            let active_tasks = list_tasks(&cfg.paths(), false)?.len();
            let last_ingest = db.get_kv_or("last_ingest_at", "never")?;
            let last_brief = db.get_kv_or("last_brief_at", "never")?;
            let last_dreamed = db.get_kv_or("last_dreamed_at", "never")?;
            let tg_ok = !tok.is_empty() && cfg.telegram_allowed_chat_id != 0;
            let dc_ok = cfg.discord_enabled && !dc_tok.is_empty();
            let ic_ok = cfg.icloud_imap_enabled && !cfg.icloud_imap_user.is_empty() && !icloud_pw.is_empty();
            let health = audit_memory_health(&cfg.paths(), &cfg)?;

            if as_json {
                print_json(&json!({
                    "home": cfg.paths().home,
                    "active_ledger_items": open_ledger,
                    "pending_inbox": pending_in,
                    "in_progress_inbox": in_prog,
                    "pending_outbox": pending_out,
                    "failed_outbox": failed_out,
                    "active_runs": active_runs,
                    "active_timers": active_timers,
                    "active_tasks": active_tasks,
                    "last_ingest_at": last_ingest,
                    "last_brief_at": last_brief,
                    "last_dreamed_at": last_dreamed,
                    "telegram_configured": tg_ok,
                    "telegram_token_source": tok_src,
                    "discord_enabled": cfg.discord_enabled,
                    "discord_configured": dc_ok,
                    "discord_token_source": dc_tok_src,
                    "discord_allowed_guild_id": cfg.discord_allowed_guild_id,
                    "icloud_mail_configured": ic_ok,
                    "icloud_mail_password_source": icloud_src,
                    "local_prefilter_enabled": cfg.local_prefilter_enabled,
                    "memory_health": health,
                }))?;
            } else {
                println!("baldric home: {}", cfg.paths().home.display());
                println!(
                    "Action ledger: {open_ledger} active | Last ingest: {last_ingest} | Last brief: {last_brief}"
                );
                println!(
                    "Inbox: {pending_in} pending, {in_prog} in_progress | Outbox: {pending_out} pending, {failed_out} failed"
                );
                println!(
                    "Active runs: {} | Active tasks: {active_tasks} | Active timers: {active_timers}",
                    active_runs.len()
                );
                println!(
                    "PREFERENCES.md: {}/{} lines | Topics: {} (over cap: {})",
                    health.preferences_lines,
                    cfg.max_preferences_lines,
                    health.indexed_topics,
                    health.over_cap_topics.len()
                );
                println!(
                    "Last dreamed: {last_dreamed} | Telegram: configured={tg_ok} (token={tok_src}) | iCloud Mail: configured={ic_ok} (password={icloud_src}) | Local prefilter: {}",
                    cfg.local_prefilter_enabled
                );
            }
        }

        Cmd::Brief => {
            let p = cfg.paths().brief_file();
            if p.exists() {
                println!("{}", fs::read_to_string(&p)?.trim_end());
            } else {
                println!("No brief yet. Run `baldric init`.");
            }
        }

        Cmd::Send {
            text,
            file,
            kind,
            task,
            dedup_key,
            thread,
        } => {
            init_state(&cfg, &db)?;
            let body = match text.as_deref() {
                Some("-") => read_stdin_trimmed()?,
                Some(s) => s.to_string(),
                None => String::new(),
            };
            let mut file_str: Option<String> = None;
            let mut meta_map = serde_json::Map::new();
            if let Some(fp) = file {
                let expanded = expand_tilde(&fp.to_string_lossy());
                if !expanded.is_file() {
                    bail!("File not found for --file: {}", expanded.display());
                }
                let abs = fs::canonicalize(&expanded).unwrap_or(expanded);
                let s = abs.to_string_lossy().to_string();
                file_str = Some(s.clone());
                meta_map.insert("file_path".into(), Value::String(s));
            }
            let parsed_route = match thread.as_deref() {
                Some(raw) => Some(RouteId::parse(raw)?),
                None => None,
            };
            if let Some(r) = &parsed_route {
                meta_map.insert("route_id".into(), Value::String(r.canonical()));
                let tv = r.to_thread_json();
                if !tv.is_null() {
                    meta_map.insert("thread_id".into(), tv);
                }
            }
            let meta = if meta_map.is_empty() {
                None
            } else {
                Some(Value::Object(meta_map))
            };
            if body.trim().is_empty() && file_str.is_none() {
                bail!("baldric send requires message text and/or --file <path>");
            }
            let channel = parsed_route
                .as_ref()
                .map(|r| r.surface().as_str())
                .unwrap_or("telegram");
            let oid = db.enqueue_outbox_on_channel(
                channel,
                &body,
                &kind,
                task.as_deref(),
                dedup_key.as_deref(),
                meta.as_ref(),
            )?;
            print_json(&json!({
                "outbox_id": oid,
                "deduplicated": oid.is_none(),
                "channel": channel,
                "kind": kind,
                "task_slug": task,
                "file_path": file_str,
                "thread_id": parsed_route.as_ref().map(|r| r.to_thread_json()).unwrap_or(Value::Null),
                "route_id": parsed_route.as_ref().map(|r| r.canonical()),
            }))?;
        }

        Cmd::React {
            emoji,
            thread,
            message_id,
            remove,
            dedup_key,
        } => {
            init_state(&cfg, &db)?;
            let parsed_route = RouteId::parse(&thread)?;
            if parsed_route.surface() != baldric::route::ChatSurface::Discord {
                bail!("baldric react currently only supports Discord routes (dc:<channel_or_thread_id>)");
            }
            let clean_emoji = emoji.trim();
            let _ = encode_discord_emoji(clean_emoji)?;
            let resolved_mid = match message_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(mid) => mid.to_string(),
                None => db
                    .latest_message_id_for_route(&parsed_route)?
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "No recent Discord message_id found for {}; pass --message-id <id>",
                            parsed_route.canonical()
                        )
                    })?,
            };
            let mut meta_map = serde_json::Map::new();
            meta_map.insert("route_id".into(), Value::String(parsed_route.canonical()));
            meta_map.insert("thread_id".into(), parsed_route.to_thread_json());
            meta_map.insert("message_id".into(), Value::String(resolved_mid.clone()));
            let kind = if remove { "reaction_remove" } else { "reaction" };
            let oid = db.enqueue_outbox_on_channel(
                "discord",
                clean_emoji,
                kind,
                None,
                dedup_key.as_deref(),
                Some(&Value::Object(meta_map)),
            )?;
            print_json(&json!({
                "outbox_id": oid,
                "deduplicated": oid.is_none(),
                "channel": "discord",
                "kind": kind,
                "route_id": parsed_route.canonical(),
                "message_id": resolved_mid,
                "emoji": clean_emoji,
            }))?;
        }

        Cmd::OutboxRetry { outbox_id } => {
            init_state(&cfg, &db)?;
            let n = db.retry_failed_outbox(outbox_id)?;
            print_json(&json!({"requeued": n, "outbox_id": outbox_id}))?;
        }

        Cmd::Enqueue {
            text,
            source,
            kind,
            task,
            external_id,
            priority,
        } => {
            init_state(&cfg, &db)?;
            let eid = db.enqueue_event(
                &source,
                &kind,
                &json!({"text": text}),
                external_id.as_deref(),
                task.as_deref(),
                None,
                priority,
            )?;
            print_json(&json!({"event_id": eid, "deduplicated": eid.is_none()}))?;
        }

        Cmd::Dispatch {
            slug,
            model,
            new_conversation,
            thread,
        } => {
            init_state(&cfg, &db)?;
            let mut payload = json!({"task_slug": slug});
            if let Some(m) = &model {
                payload["model"] = Value::String(m.clone());
            }
            if new_conversation {
                payload["force_new_conversation"] = Value::Bool(true);
            }
            let resolved_route = match thread.as_deref() {
                Some(raw) => Some(RouteId::parse(raw)?),
                None => {
                    let p = resolve_task_path(&cfg.paths(), &slug);
                    parse_task_file(&p).ok().and_then(|d| d.route_id())
                }
            };
            if let Some(r) = &resolved_route {
                payload["route_id"] = Value::String(r.canonical());
                let tv = r.to_thread_json();
                if !tv.is_null() {
                    payload["thread_id"] = tv;
                }
            }
            let eid = db.enqueue_event(
                "cli",
                "task_dispatch",
                &payload,
                None,
                Some(&slug),
                None,
                5,
            )?;
            print_json(&json!({
                "event_id": eid,
                "task_slug": slug,
                "model": model.unwrap_or_else(|| "from-task".into()),
                "thread_id": resolved_route.as_ref().map(|r| r.to_thread_json()).unwrap_or(Value::Null),
                "route_id": resolved_route.as_ref().map(|r| r.canonical()),
            }))?;
        }

        Cmd::RepoDispatch {
            repo,
            ask,
            new,
            conv,
            model,
            thread,
            files,
        } => {
            init_state(&cfg, &db)?;
            let mut resolved_files: Vec<String> = Vec::new();
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            for raw in &files {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let mut p = expand_tilde(trimmed);
                if p.is_relative() {
                    p = cwd.join(p);
                }
                if !p.is_file() {
                    bail!("--file not found or not a regular file: {}", p.display());
                }
                let canonical = fs::canonicalize(&p).unwrap_or(p);
                resolved_files.push(canonical.to_string_lossy().to_string());
            }
            let resolved = db.resolve_repo_target(&repo)?;
            let (canonical_repo, project_id, last_conv_id) = resolved
                .unwrap_or_else(|| (repo.clone(), String::new(), String::new()));
            let explicit_conv = conv
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let model_str = model.unwrap_or_else(|| cfg.model_for_complexity("medium"));
            let mut payload = json!({
                "repo_name": canonical_repo,
                "text": ask,
                "force_new": new,
                "model": model_str,
            });
            if let Some(ref c) = explicit_conv {
                payload["conversation_id"] = Value::String(c.clone());
            }
            let parsed_route = match thread.as_deref() {
                Some(raw) => Some(RouteId::parse(raw)?),
                None => None,
            };
            if let Some(r) = &parsed_route {
                payload["route_id"] = Value::String(r.canonical());
                let tv = r.to_thread_json();
                if !tv.is_null() {
                    payload["thread_id"] = tv;
                }
            }
            if !resolved_files.is_empty() {
                payload["files"] = json!(resolved_files);
            }
            let event_conv = if new {
                None
            } else if let Some(ref c) = explicit_conv {
                Some(c.as_str())
            } else if !last_conv_id.is_empty() && parsed_route.is_none() {
                Some(last_conv_id.as_str())
            } else {
                None
            };
            let eid = db.enqueue_event(
                "cli",
                "repo_dispatch",
                &payload,
                None,
                Some(&canonical_repo),
                event_conv,
                6,
            )?;
            print_json(&json!({
                "event_id": eid,
                "repo": canonical_repo,
                "project_id": project_id,
                "conversation_id": explicit_conv.as_deref().unwrap_or(if new { "" } else { &last_conv_id }),
                "force_new": new,
                "model": model_str,
                "thread_id": parsed_route.as_ref().map(|r| r.to_thread_json()).unwrap_or(Value::Null),
                "route_id": parsed_route.as_ref().map(|r| r.canonical()),
                "files": resolved_files,
            }))?;
        }

        Cmd::Thread { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                ThreadCmd::List { json: as_json } => {
                    let rows = db.list_chat_routes(None)?;
                    if as_json {
                        print_json(&rows)?;
                    } else if rows.is_empty() {
                        println!("No bound chat routes.");
                    } else {
                        for th in rows {
                            let target = if th.kind == "repo" && !th.repo_name.is_empty() {
                                format!(
                                    "repo={} conv={} project={}",
                                    th.repo_name,
                                    if th.conversation_id.is_empty() {
                                        "-"
                                    } else {
                                        &th.conversation_id[..8.min(th.conversation_id.len())]
                                    },
                                    if th.project_id.is_empty() {
                                        "-"
                                    } else {
                                        &th.project_id[..8.min(th.project_id.len())]
                                    },
                                )
                            } else if th.kind == "topic" && !th.topic_slug.is_empty() {
                                format!("topic=topics/{}.md", th.topic_slug)
                            } else {
                                "-".into()
                            };
                            println!("{:<24} [{}] {} -> {}", th.route_id, th.kind, th.title, target);
                        }
                    }
                }
                ThreadCmd::Create {
                    title,
                    repo,
                    topic,
                    model,
                    parent,
                } => {
                    if let Some(parent_raw) = parent.as_deref() {
                        let parent_route = RouteId::parse(parent_raw)?;
                        let Some(parent_cid) = parent_route.discord_channel_id() else {
                            bail!("--parent must be a Discord channel route (dc:<channel_id>)");
                        };
                        let dc = DiscordClient::new(
                            cfg.discord_enabled,
                            cfg.discord_bot_token(),
                            cfg.discord_allowed_guild_id.clone(),
                            cfg.discord_allowed_user_id.clone(),
                            cfg.rate_limit_max_messages,
                            cfg.rate_limit_window_sec,
                        );
                        if !dc.enabled() {
                            bail!("Discord is not enabled or bot token is not configured");
                        }
                        let inherited = db.get_chat_route(&parent_route.canonical())?;
                        let (kind, repo_name, topic_slug, project_id, conv_id) =
                            if let Some(ts) = topic.as_deref() {
                                let slug = ensure_topic_exists(
                                    &cfg.paths(),
                                    &db,
                                    ts,
                                    &title,
                                    cfg.max_topic_lines,
                                )?;
                                ("topic".to_string(), String::new(), slug, String::new(), String::new())
                            } else if let Some(rp) = repo.as_deref() {
                                let Some((cname, pid, cid)) = db.resolve_repo_target(rp)? else {
                                    bail!("Tracked repo '{rp}' not found in project_state");
                                };
                                ("repo".to_string(), cname, String::new(), pid, cid)
                            } else if let Some(p) = inherited.filter(|r| r.kind != "general") {
                                (p.kind, p.repo_name, p.topic_slug, p.project_id, String::new())
                            } else {
                                ("general".to_string(), String::new(), String::new(), String::new(), String::new())
                            };
                        let new_tid = dc.create_thread(parent_cid, &title, Some(&format!("Thread **{title}** created.")))?;
                        let child_route = RouteId::discord(&new_tid);
                        let saved = db.upsert_chat_route(
                            &child_route,
                            parent_cid,
                            &title,
                            &kind,
                            &repo_name,
                            &topic_slug,
                            &project_id,
                            &conv_id,
                            model.as_deref().unwrap_or(""),
                        )?;
                        print_json(&saved)?;
                    } else {
                        let tok = cfg.telegram_bot_token();
                        if tok.is_empty() || cfg.telegram_allowed_chat_id == 0 {
                            bail!("Telegram bot token or chat_id not configured");
                        }
                        let tg = TelegramClient::new(
                            tok,
                            cfg.telegram_allowed_chat_id,
                            cfg.telegram_poll_timeout_sec,
                            cfg.rate_limit_max_messages,
                            cfg.rate_limit_window_sec,
                        );
                        let (kind, repo_name, topic_slug, project_id, conv_id) =
                            if let Some(ts) = topic.as_deref() {
                                let slug = ensure_topic_exists(
                                    &cfg.paths(),
                                    &db,
                                    ts,
                                    &title,
                                    cfg.max_topic_lines,
                                )?;
                                ("topic", String::new(), slug, String::new(), String::new())
                            } else {
                                let target_repo = repo.as_deref().unwrap_or(&title);
                                let resolved = db.resolve_repo_target(target_repo)?;
                                match resolved {
                                    Some((cname, pid, cid)) => {
                                        ("repo", cname, String::new(), pid, cid)
                                    }
                                    None if repo.is_some() => {
                                        bail!("Tracked repo '{}' not found in project_state", target_repo);
                                    }
                                    None => {
                                        let slug = ensure_topic_exists(
                                            &cfg.paths(),
                                            &db,
                                            &title,
                                            &title,
                                            cfg.max_topic_lines,
                                        )?;
                                        ("topic", String::new(), slug, String::new(), String::new())
                                    }
                                }
                            };
                        let tid = tg.create_forum_topic(&title)?;
                        let saved = db.upsert_telegram_thread(
                            tid,
                            &title,
                            kind,
                            &repo_name,
                            &topic_slug,
                            &project_id,
                            &conv_id,
                            model.as_deref().unwrap_or(""),
                        )?;
                        print_json(&saved)?;
                    }
                }
                ThreadCmd::Rename { thread_id, name } => {
                    let route = RouteId::parse(&thread_id)?;
                    let mut remote_renamed = false;
                    if let Some(dc_cid) = route.discord_channel_id() {
                        let dc = DiscordClient::new(
                            cfg.discord_enabled,
                            cfg.discord_bot_token(),
                            cfg.discord_allowed_guild_id.clone(),
                            cfg.discord_allowed_user_id.clone(),
                            cfg.rate_limit_max_messages,
                            cfg.rate_limit_window_sec,
                        );
                        if dc.enabled() {
                            dc.rename_thread(dc_cid, &name)?;
                            remote_renamed = true;
                        }
                    }
                    let updated = db.update_chat_route_title(&route, &name)?;
                    print_json(&json!({
                        "route_id": route.canonical(),
                        "title": name,
                        "db_updated": updated,
                        "remote_renamed": remote_renamed,
                    }))?;
                }
                ThreadCmd::Bind {
                    thread_id,
                    target,
                    topic,
                    conv,
                    new,
                    title,
                    model,
                } => {
                    let route = RouteId::parse(&thread_id)?;
                    let existing = db.get_chat_route(&route.canonical())?;
                    let parent_id = existing
                        .as_ref()
                        .map(|e| e.parent_id.clone())
                        .unwrap_or_default();
                    let existing_title = existing
                        .as_ref()
                        .map(|e| e.title.clone())
                        .filter(|s| !s.is_empty());
                    let saved = if let Some(ts) = topic.as_deref() {
                        let t = title
                            .or(existing_title)
                            .unwrap_or_else(|| ts.to_string());
                        let slug = ensure_topic_exists(
                            &cfg.paths(),
                            &db,
                            ts,
                            &t,
                            cfg.max_topic_lines,
                        )?;
                        db.upsert_chat_route(
                            &route,
                            &parent_id,
                            &t,
                            "topic",
                            "",
                            &slug,
                            "",
                            "",
                            model.as_deref().unwrap_or(""),
                        )?
                    } else if let Some(raw) = target.as_deref() {
                        if let Some((cname, pid, default_cid)) = db.resolve_repo_target(raw)? {
                            let t = title
                                .or(existing_title)
                                .unwrap_or_else(|| cname.clone());
                            let effective_cid = if new {
                                String::new()
                            } else if let Some(c) = conv.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                                c.to_string()
                            } else {
                                default_cid
                            };
                            if new {
                                let _ = db.clear_chat_route_conversation(&route);
                            }
                            db.upsert_chat_route(
                                &route,
                                &parent_id,
                                &t,
                                "repo",
                                &cname,
                                "",
                                &pid,
                                &effective_cid,
                                model.as_deref().unwrap_or(""),
                            )?
                        } else {
                            let t = title
                                .or(existing_title)
                                .unwrap_or_else(|| raw.to_string());
                            let slug = ensure_topic_exists(
                                &cfg.paths(),
                                &db,
                                raw,
                                &t,
                                cfg.max_topic_lines,
                            )?;
                            db.upsert_chat_route(
                                &route,
                                &parent_id,
                                &t,
                                "topic",
                                "",
                                &slug,
                                "",
                                "",
                                model.as_deref().unwrap_or(""),
                            )?
                        }
                    } else {
                        bail!("Provide either <target> or --topic <slug>");
                    };
                    print_json(&saved)?;
                }
                ThreadCmd::Unbind { thread_id } => {
                    let route = RouteId::parse(&thread_id)?;
                    let removed = db.delete_chat_route(&route)?;
                    print_json(&json!({"route_id": route.canonical(), "thread_id": route.to_thread_json(), "unbound": removed}))?;
                }
                ThreadCmd::Reset { thread_id } => {
                    match thread_id {
                        Some(raw) => {
                            let route = RouteId::parse(&raw)?;
                            let cleared = db.clear_chat_route_conversation(&route)?;
                            print_json(&json!({
                                "scope": format!("route:{}", route.canonical()),
                                "session_cleared": cleared,
                            }))?;
                        }
                        None => {
                            let cleared = db.delete_kv("overseer_session")?;
                            print_json(&json!({
                                "scope": "overseer_session",
                                "session_cleared": cleared,
                            }))?;
                        }
                    }
                }
            }
        }

        Cmd::Report {
            slug,
            summary,
            status,
            question,
            artifact,
            run_id,
            thread,
            detach,
        } => {
            init_state(&cfg, &db)?;
            let text = if summary == "-" {
                read_stdin_trimmed()?
            } else {
                summary
            };
            let resolved_route = match thread.as_deref() {
                Some(raw) => Some(RouteId::parse(raw)?),
                None => {
                    let p = resolve_task_path(&cfg.paths(), &slug);
                    parse_task_file(&p).ok().and_then(|d| d.route_id())
                }
            };
            let mut payload = json!({
                "task_slug": slug,
                "worker_status": status,
                "text": text,
            });
            if let Some(r) = &resolved_route {
                payload["route_id"] = Value::String(r.canonical());
                let tv = r.to_thread_json();
                if !tv.is_null() {
                    payload["thread_id"] = tv;
                }
                if detach {
                    let _ = db.clear_chat_route_active_task(r);
                }
            }
            if let Some(q) = &question {
                payload["question"] = Value::String(q.clone());
            }
            if !artifact.is_empty() {
                payload["artifacts"] = json!(artifact);
            }
            if let Some(rid) = &run_id {
                payload["worker_run_id"] = Value::String(rid.clone());
            }
            let ext_id = run_id.as_deref().map(|rid| format!("worker_report:{rid}:{status}"));
            let prio = if status == "escalate" { 9 } else { 8 };
            let eid = db.enqueue_event(
                "worker",
                "worker_report",
                &payload,
                ext_id.as_deref(),
                Some(&slug),
                None,
                prio,
            )?;
            print_json(&json!({
                "event_id": eid,
                "deduplicated": eid.is_none(),
                "task_slug": slug,
                "status": status,
                "thread_id": resolved_route.as_ref().map(|r| r.to_thread_json()).unwrap_or(Value::Null),
                "route_id": resolved_route.as_ref().map(|r| r.canonical()),
                "detached": detach,
            }))?;
        }

        Cmd::RunFinish {
            run_id,
            status,
            summary,
        } => {
            init_state(&cfg, &db)?;
            if let Ok(env_cid) = std::env::var("ANTIGRAVITY_CONVERSATION_ID") {
                let trimmed = env_cid.trim();
                if !trimmed.is_empty() {
                    let _ = db.attach_run_conversation(&run_id, trimmed);
                }
            }
            db.finish_run(&run_id, &status, &summary)?;
            if let Ok(Some(run)) = db.get_run(&run_id) {
                let _ = record_run_usage(&cfg, &db, &run);
            }
            print_json(&json!({"run_id": run_id, "status": status}))?;
        }

        Cmd::Task { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                TaskCmd::Create {
                    title,
                    slug,
                    complexity,
                    model,
                    thread,
                    waiting_on,
                    next_check,
                    check,
                    body,
                } => {
                    let mt = model.unwrap_or_else(|| cfg.model_for_complexity(&complexity));
                    let parsed_route = match thread.as_deref() {
                        Some(raw) => Some(RouteId::parse(raw)?),
                        None => None,
                    };
                    let doc = create_task_with_route(
                        &cfg.paths(),
                        &CreateTaskOpts {
                            title: &title,
                            body: &body,
                            slug: slug.as_deref(),
                            complexity: &complexity,
                            model_tier: &mt,
                            thread_id: parsed_route.as_ref().and_then(|r| r.telegram_thread_id()),
                            waiting_on: &waiting_on,
                            next_check: &next_check,
                            verification_steps: check,
                        },
                        parsed_route.as_ref(),
                    )?;
                    print_json(&json!({
                        "slug": doc.slug,
                        "path": doc.path,
                        "status": doc.status(),
                        "complexity": doc.complexity(),
                        "model_tier": mt,
                        "thread_id": doc.route_id().as_ref().map(|r| r.to_thread_json()).unwrap_or(Value::Null),
                        "route_id": doc.route_id().as_ref().map(|r| r.canonical()),
                    }))?;
                }
                TaskCmd::Update {
                    slug,
                    status,
                    complexity,
                    model,
                    conversation_id,
                    waiting_on,
                    next_check,
                    artifact,
                    note,
                    verified,
                    force,
                } => {
                    let mt = match (&model, &complexity) {
                        (Some(m), _) => Some(m.clone()),
                        (None, Some(c)) => Some(cfg.model_for_complexity(c)),
                        _ => None,
                    };
                    let doc = update_task(
                        &cfg.paths(),
                        &slug,
                        &UpdateTaskOpts {
                            status: status.as_deref(),
                            complexity: complexity.as_deref(),
                            model_tier: mt.as_deref(),
                            conversation_id: conversation_id.as_deref(),
                            waiting_on: waiting_on.as_deref(),
                            next_check: next_check.as_deref(),
                            add_artifact: artifact.as_deref(),
                            append_note: note.as_deref(),
                            check_all_verifications: verified,
                            force,
                        },
                    )?;
                    print_json(&json!({
                        "slug": doc.slug,
                        "status": doc.status(),
                        "complexity": doc.complexity(),
                        "path": doc.path,
                    }))?;
                }
                TaskCmd::List { all, json: as_json } => {
                    let docs = list_tasks(&cfg.paths(), all)?;
                    if as_json {
                        let items: Vec<Value> = docs
                            .iter()
                            .map(|d| {
                                json!({
                                    "slug": d.slug,
                                    "title": d.title(),
                                    "status": d.status(),
                                    "complexity": d.complexity(),
                                    "waiting_on": d.meta_str("waiting_on"),
                                    "path": d.path,
                                })
                            })
                            .collect();
                        print_json(&items)?;
                    } else if docs.is_empty() {
                        println!("(no tasks)");
                    } else {
                        for d in docs {
                            println!(
                                "- {} [{} / {}] {}",
                                d.slug,
                                d.status(),
                                d.complexity(),
                                d.title()
                            );
                        }
                    }
                }
                TaskCmd::ArchiveDone => {
                    let archived = archive_done_tasks(&cfg.paths())?;
                    print_json(&json!({"archived": archived}))?;
                }
            }
        }

        Cmd::Topic { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                TopicCmd::Search {
                    query,
                    top_k,
                    json: as_json,
                } => {
                    let hits = surface_relevant_topics(&cfg.paths(), &db, &query, top_k)?;
                    if as_json {
                        print_json(&hits)?;
                    } else if hits.is_empty() {
                        println!("(no matching topics)");
                    } else {
                        for h in hits {
                            println!("- {} | {} (entities: {})", h.path, h.description, h.entities);
                        }
                    }
                }
                TopicCmd::Write {
                    slug,
                    description,
                    entities,
                    content,
                    file,
                } => {
                    let body = if let Some(fp) = file {
                        fs::read_to_string(expand_tilde(&fp.to_string_lossy()))?
                    } else if let Some(c) = content {
                        if c == "-" {
                            read_stdin_trimmed()?
                        } else {
                            c
                        }
                    } else {
                        read_stdin_trimmed()?
                    };
                    let res = write_topic(
                        &cfg.paths(),
                        &db,
                        &slug,
                        &body,
                        description.as_deref(),
                        entities.as_deref(),
                        cfg.max_topic_lines,
                    )?;
                    print_json(&res)?;
                }
                TopicCmd::Sync => {
                    let n = sync_index_fts(&cfg.paths(), &db)?;
                    print_json(&json!({"indexed_topics": n}))?;
                }
                TopicCmd::Audit => {
                    let health = audit_memory_health(&cfg.paths(), &cfg)?;
                    print_json(&health)?;
                }
            }
        }

        Cmd::Timer { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                TimerCmd::Followup {
                    title,
                    in_duration,
                    at,
                    task,
                    mode,
                    note,
                } => {
                    let due_at = if let Some(at_s) = at {
                        parse_iso(&at_s)?
                    } else if let Some(dur) = in_duration {
                        utc_now() + parse_duration(&dur)?
                    } else {
                        bail!("Provide either --in <duration> or --at <ISO timestamp>");
                    };
                    let mut payload = json!({"mode": mode});
                    if let Some(n) = note {
                        payload["note"] = Value::String(n);
                    }
                    let tid = db.add_followup_timer(
                        due_at,
                        &title,
                        &payload,
                        task.as_deref(),
                        None,
                    )?;
                    print_json(&json!({
                        "timer_id": tid,
                        "due_at": format_iso(due_at),
                        "title": title,
                        "mode": mode,
                        "task_slug": task,
                    }))?;
                }
                TimerCmd::Schedule {
                    title,
                    cron,
                    tz,
                    id,
                    event_kind,
                    task,
                } => {
                    let zone = tz.unwrap_or_else(|| cfg.timezone.clone());
                    let mut payload = json!({});
                    if let Some(ek) = event_kind {
                        payload["event_kind"] = Value::String(ek);
                    }
                    let (tid, next_due) = db.add_schedule_timer(
                        &cron,
                        &zone,
                        &title,
                        &payload,
                        task.as_deref(),
                        id.as_deref(),
                        None,
                    )?;
                    print_json(&json!({
                        "timer_id": tid,
                        "cron": cron,
                        "tz": zone,
                        "next_due_at": next_due,
                    }))?;
                }
                TimerCmd::List { all } => {
                    let timers = db.list_timers(!all)?;
                    print_json(&timers)?;
                }
                TimerCmd::Cancel { timer_id } => {
                    let ok = db.cancel_timer(&timer_id)?;
                    print_json(&json!({"timer_id": timer_id, "cancelled": ok}))?;
                }
            }
        }

        Cmd::Ledger { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                LedgerCmd::Add {
                    title,
                    priority,
                    status,
                    category,
                    source,
                    source_ref,
                    provenance,
                    details,
                    due,
                    waiting_on,
                    task,
                    actor,
                    reason,
                } => {
                    let day = &utc_now_iso()[..10];
                    let default_prov = format!("#time:{day} (src: {source})");
                    let prov = provenance.as_deref().unwrap_or(&default_prov);
                    let (item, created) = db.upsert_ledger_item(&NewLedgerItem {
                        title: &title,
                        details: &details,
                        status: &status,
                        priority,
                        category: &category,
                        source: &source,
                        source_ref: source_ref.as_deref(),
                        provenance: prov,
                        due_at: due.as_deref(),
                        snooze_until: None,
                        waiting_on: &waiting_on,
                        task_slug: task.as_deref(),
                        actor: &actor,
                        reason: &reason,
                    })?;
                    render_ledger_markdown(&cfg.paths(), &db)?;
                    print_json(&json!({"created": created, "item": item}))?;
                }
                LedgerCmd::Update {
                    item_id,
                    title,
                    details,
                    status,
                    priority,
                    category,
                    due,
                    waiting_on,
                    task,
                    reason,
                    actor,
                } => {
                    let upd = db.update_ledger_item(
                        &item_id,
                        &LedgerUpdate {
                            title: title.as_deref(),
                            details: details.as_deref(),
                            status: status.as_deref(),
                            priority,
                            category: category.as_deref(),
                            due_at: due.as_deref(),
                            snooze_until: None,
                            waiting_on: waiting_on.as_deref(),
                            task_slug: task.as_deref(),
                            reason: &reason,
                            actor: &actor,
                        },
                    )?;
                    render_ledger_markdown(&cfg.paths(), &db)?;
                    print_json(&upd)?;
                }
                LedgerCmd::Done {
                    item_id,
                    reason,
                    actor,
                } => {
                    let upd = db.update_ledger_item(
                        &item_id,
                        &LedgerUpdate {
                            status: Some("done"),
                            reason: if reason.is_empty() { "marked done" } else { &reason },
                            actor: &actor,
                            ..Default::default()
                        },
                    )?;
                    render_ledger_markdown(&cfg.paths(), &db)?;
                    print_json(&upd)?;
                }
                LedgerCmd::Dismiss {
                    item_id,
                    reason,
                    actor,
                } => {
                    let upd = db.update_ledger_item(
                        &item_id,
                        &LedgerUpdate {
                            status: Some("dismissed"),
                            reason: if reason.is_empty() { "dismissed" } else { &reason },
                            actor: &actor,
                            ..Default::default()
                        },
                    )?;
                    render_ledger_markdown(&cfg.paths(), &db)?;
                    print_json(&upd)?;
                }
                LedgerCmd::Snooze {
                    item_id,
                    for_duration,
                    until,
                    reason,
                    actor,
                } => {
                    let until_iso = if let Some(u) = until {
                        format_iso(parse_iso(&u)?)
                    } else if let Some(dur) = for_duration {
                        format_iso(utc_now() + parse_duration(&dur)?)
                    } else {
                        bail!("Provide --for <duration> or --until <ISO>");
                    };
                    let upd = db.update_ledger_item(
                        &item_id,
                        &LedgerUpdate {
                            status: Some("snoozed"),
                            snooze_until: Some(&until_iso),
                            reason: if reason.is_empty() { "snoozed" } else { &reason },
                            actor: &actor,
                            ..Default::default()
                        },
                    )?;
                    render_ledger_markdown(&cfg.paths(), &db)?;
                    print_json(&upd)?;
                }
                LedgerCmd::List {
                    all,
                    limit,
                    json: as_json,
                } => {
                    let items = if all {
                        db.list_ledger_items(None, true, limit)?
                    } else {
                        db.list_ledger_items(Some(&["open", "in_progress", "waiting", "snoozed"]), false, limit)?
                    };
                    if as_json {
                        print_json(&items)?;
                    } else if items.is_empty() {
                        println!("(no ledger items)");
                    } else {
                        for it in items {
                            let due = it
                                .due_at
                                .as_deref()
                                .map(|d| format!(" (due {d})"))
                                .unwrap_or_default();
                            println!(
                                "- {} [P{} | {}] {}{} — {}",
                                it.id, it.priority, it.status, it.title, due, it.provenance
                            );
                        }
                    }
                }
                LedgerCmd::History {
                    item_id,
                    since,
                    limit,
                } => {
                    let hist = db.get_ledger_history(item_id.as_deref(), since.as_deref(), limit)?;
                    print_json(&hist)?;
                }
                LedgerCmd::MarkSurfaced { item_ids, actor } => {
                    let marked = db.mark_ledger_surfaced(&item_ids, &actor)?;
                    render_ledger_markdown(&cfg.paths(), &db)?;
                    print_json(&json!({"surfaced": marked}))?;
                }
                LedgerCmd::Maintain => {
                    let res = ledger_maintenance(&cfg.paths(), &db, None)?;
                    print_json(&res)?;
                }
            }
        }

        Cmd::Project { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                ProjectCmd::Update {
                    name,
                    status,
                    path,
                    summary,
                    state,
                    leftovers,
                    conv_id,
                    conv_title,
                } => {
                    let now = utc_now_iso();
                    let row = db.upsert_project_state(&ProjectStateUpdate {
                        name: &name,
                        path: path.as_deref(),
                        status: status.as_deref(),
                        summary: summary.as_deref(),
                        current_state: state.as_deref(),
                        leftovers: leftovers.as_deref(),
                        last_activity_at: Some(&now),
                        last_conv_id: conv_id.as_deref(),
                        last_conv_title: conv_title.as_deref(),
                    })?;
                    sync_projects_state_topic(&cfg, &db)?;
                    print_json(&row)?;
                }
                ProjectCmd::List { all, json: as_json } => {
                    let rows = if all {
                        db.list_project_states(None, true, 100)?
                    } else {
                        db.list_project_states(Some(&["active", "paused"]), false, 100)?
                    };
                    if as_json {
                        print_json(&rows)?;
                    } else if rows.is_empty() {
                        println!("(no tracked projects)");
                    } else {
                        for r in rows {
                            println!("- {} [{}] ({}) state={} | leftovers={}", r.name, r.status, &r.last_activity_at[..10.min(r.last_activity_at.len())], r.current_state, r.leftovers);
                        }
                    }
                }
                ProjectCmd::Convs {
                    name,
                    limit,
                    json: as_json,
                } => {
                    let rows = db.list_repo_conversations(&name, limit)?;
                    if as_json {
                        let out: Vec<Value> = rows
                            .into_iter()
                            .map(|(cid, title, updated_at)| {
                                json!({
                                    "conversation_id": cid,
                                    "title": title,
                                    "updated_at": updated_at,
                                })
                            })
                            .collect();
                        print_json(&out)?;
                    } else if rows.is_empty() {
                        println!("(no known conversations for '{name}')");
                    } else {
                        for (cid, title, upd) in rows {
                            let day = &upd[..10.min(upd.len())];
                            println!(
                                "- `{}` ({day}) {}",
                                cid,
                                if title.is_empty() { "(untitled)" } else { &title }
                            );
                        }
                    }
                }
                ProjectCmd::Decay => {
                    let paused = db.decay_stale_projects(cfg.project_decay_days, None)?;
                    let decayed = db.decay_old_conversations(cfg.conversation_decay_days, None)?;
                    sync_projects_state_topic(&cfg, &db)?;
                    print_json(&json!({"paused_projects": paused, "decayed_conversations": decayed}))?;
                }
            }
        }

        Cmd::Projects { json: as_json } => {
            let disp = AntigravityDispatcher::new(cfg.agentapi_bin.clone(), cfg.project_id.clone());
            let projs = scan_code_projects(
                &cfg.project_roots,
                cfg.project_lookback_days,
                cfg.project_max_items,
                &cfg.project_ignore_names,
                None,
            );
            let convs = scan_antigravity_conversations(
                Some(&disp),
                cfg.conversation_decay_days,
                cfg.project_max_items,
                None,
            );
            if as_json {
                print_json(&json!({"projects": projs, "conversations": convs}))?;
            } else {
                for p in projs {
                    println!("- {} ({}) — {}", p.name, p.last_day, p.readme_gist);
                }
                for c in convs {
                    println!("- [thread] {} ({})", c.title, c.update_day);
                }
            }
        }

        Cmd::Mail { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                MailCmd::Setup {
                    user,
                    host,
                    port,
                    mailbox,
                    disable,
                } => {
                    cfg.icloud_imap_user = user;
                    if let Some(h) = host {
                        cfg.icloud_imap_host = h;
                    }
                    if let Some(p) = port {
                        cfg.icloud_imap_port = p;
                    }
                    if let Some(m) = mailbox {
                        cfg.icloud_imap_mailbox = m;
                    }
                    cfg.icloud_imap_enabled = !disable;
                    cfg.save()?;
                    let (pw, src) = cfg.icloud_imap_password_with_source();
                    print_json(&json!({
                        "icloud_imap_enabled": cfg.icloud_imap_enabled,
                        "icloud_imap_user": cfg.icloud_imap_user,
                        "icloud_imap_host": cfg.icloud_imap_host,
                        "icloud_imap_port": cfg.icloud_imap_port,
                        "icloud_imap_mailbox": cfg.icloud_imap_mailbox,
                        "password_detected": !pw.is_empty(),
                        "password_source": src,
                    }))?;
                }
                MailCmd::Sync { days, max } => {
                    let res = sync_icloud_mail(&cfg, &db, None, days, max)?;
                    print_json(&json!({
                        "enabled": res.enabled,
                        "account": res.account,
                        "uidvalidity": res.uidvalidity,
                        "max_uid": res.max_uid,
                        "new_count": res.new_messages.len(),
                    }))?;
                }
                MailCmd::Search {
                    query,
                    live,
                    days,
                    max,
                    json: as_json,
                } => {
                    let (mode, results) = if live {
                        let client = build_icloud_client(&cfg)
                            .ok_or_else(|| anyhow::anyhow!("iCloud IMAP not configured"))?;
                        let msgs = client.search_messages(&query, days, max)?;
                        for m in &msgs {
                            db.upsert_mail_cache(
                                &cfg.icloud_imap_user,
                                &cfg.icloud_imap_mailbox,
                                m.uid,
                                &m.message_id,
                                &m.sender,
                                &m.subject,
                                &m.date_iso,
                                &m.snippet,
                                &m.body,
                            )?;
                        }
                        ("live_imap", serde_json::to_value(&msgs)?)
                    } else {
                        let acc = if cfg.icloud_imap_user.is_empty() {
                            None
                        } else {
                            Some(cfg.icloud_imap_user.as_str())
                        };
                        let hits = db.search_cached_mail(&query, acc, max)?;
                        ("cache_fts5", serde_json::to_value(&hits)?)
                    };
                    if as_json {
                        print_json(&json!({"mode": mode, "results": results}))?;
                    } else if let Some(arr) = results.as_array() {
                        if arr.is_empty() {
                            println!("(no matching emails in {mode})");
                        } else {
                            for m in arr {
                                println!(
                                    "- UID {} | {} | {} | {}",
                                    m["uid"], m["date_iso"], m["sender"], m["subject"]
                                );
                            }
                        }
                    }
                }
                MailCmd::Read {
                    uid,
                    live,
                    json: as_json,
                } => {
                    let mut mode = "cache";
                    let mut found = if !live {
                        db.get_cached_mail(&cfg.icloud_imap_user, &cfg.icloud_imap_mailbox, uid)?
                    } else {
                        None
                    };
                    if found.is_none() {
                        if let Some(client) = build_icloud_client(&cfg) {
                            if let Some(live_msg) = client.read_message(uid)? {
                                mode = "live_imap";
                                db.upsert_mail_cache(
                                    &cfg.icloud_imap_user,
                                    &cfg.icloud_imap_mailbox,
                                    live_msg.uid,
                                    &live_msg.message_id,
                                    &live_msg.sender,
                                    &live_msg.subject,
                                    &live_msg.date_iso,
                                    &live_msg.snippet,
                                    &live_msg.body,
                                )?;
                                found = db.get_cached_mail(
                                    &cfg.icloud_imap_user,
                                    &cfg.icloud_imap_mailbox,
                                    uid,
                                )?;
                            }
                        }
                    }
                    let msg = found
                        .ok_or_else(|| anyhow::anyhow!("iCloud Mail message UID {uid} not found"))?;
                    if as_json {
                        print_json(&json!({"mode": mode, "message": msg}))?;
                    } else {
                        println!("UID: {} ({mode})", msg.uid);
                        println!("From: {}", msg.sender);
                        println!("Date: {}", msg.date_iso);
                        println!("Subject: {}\n", msg.subject);
                        println!(
                            "{}",
                            if !msg.body.is_empty() {
                                &msg.body
                            } else {
                                &msg.snippet
                            }
                        );
                    }
                }
            }
        }

        Cmd::IngestRun { trigger, reason } => {
            init_state(&cfg, &db)?;
            if trigger {
                let eid = db.enqueue_event(
                    "cli",
                    "ingest_trigger",
                    &json!({"reason": reason, "manual": true}),
                    None,
                    None,
                    None,
                    4,
                )?;
                print_json(&json!({"event_id": eid, "triggered": true}))?;
            } else {
                let disp = AntigravityDispatcher::new(cfg.agentapi_bin.clone(), cfg.project_id.clone());
                let summary =
                    run_deterministic_ingest(&cfg, &db, None, Some(&disp), None, None, None)?;
                print_json(&summary)?;
            }
        }

        Cmd::IngestMark => {
            init_state(&cfg, &db)?;
            let committed = commit_pending_conv_watermarks(&db)?;
            let now = utc_now_iso();
            db.set_kv("last_ingest_at", &now)?;
            render_ledger_markdown(&cfg.paths(), &db)?;
            print_json(&json!({
                "last_ingest_at": now,
                "committed_conv_watermarks": committed,
            }))?;
        }

        Cmd::GmailMark { rewind } => {
            init_state(&cfg, &db)?;
            let target = if let Some(rw) = rewind {
                utc_now() - parse_duration(&rw)?
            } else {
                utc_now()
            };
            let ep = target.timestamp().to_string();
            db.set_kv("last_gmail_ingest_epoch", &ep)?;
            print_json(&json!({
                "last_gmail_ingest_epoch": target.timestamp(),
                "iso": format_iso(target),
            }))?;
        }

        Cmd::GcalendarMark => {
            init_state(&cfg, &db)?;
            let now = utc_now();
            db.set_kv("last_gcalendar_ingest_epoch", &now.timestamp().to_string())?;
            print_json(&json!({
                "last_gcalendar_ingest_epoch": now.timestamp(),
                "iso": format_iso(now),
            }))?;
        }

        Cmd::BriefTrigger {
            reason,
            manual,
            dedup_day,
        } => {
            init_state(&cfg, &db)?;
            let today = &utc_now_iso()[..10];
            let (src, ext) = if dedup_day {
                ("schedule", Some(format!("brief_trigger:{today}")))
            } else {
                ("cli", None)
            };
            let eid = db.enqueue_event(
                src,
                "brief_trigger",
                &json!({"reason": reason, "manual": manual}),
                ext.as_deref(),
                None,
                None,
                3,
            )?;
            print_json(&json!({"event_id": eid, "deduplicated": eid.is_none()}))?;
        }

        Cmd::BriefMark => {
            init_state(&cfg, &db)?;
            let now = utc_now_iso();
            db.set_kv("last_brief_at", &now)?;
            print_json(&json!({"last_brief_at": now}))?;
        }

        Cmd::ReviewTrigger {
            reason,
            manual,
            dedup_day,
            thread,
        } => {
            init_state(&cfg, &db)?;
            let today = &utc_now_iso()[..10];
            let (src, ext) = if dedup_day {
                ("schedule", Some(format!("review_trigger:{today}")))
            } else {
                ("cli", None)
            };
            let mut pl = json!({"reason": reason, "manual": manual});
            if let Some(raw) = thread.as_deref() {
                let r = RouteId::parse(raw)?;
                pl["route_id"] = Value::String(r.canonical());
                let tv = r.to_thread_json();
                if !tv.is_null() {
                    pl["thread_id"] = tv;
                }
            }
            let eid = db.enqueue_event(src, "review_trigger", &pl, ext.as_deref(), None, None, 2)?;
            print_json(&json!({"event_id": eid, "deduplicated": eid.is_none()}))?;
        }

        Cmd::ReviewMark => {
            init_state(&cfg, &db)?;
            let now = utc_now_iso();
            db.set_kv("last_review_at", &now)?;
            print_json(&json!({"last_review_at": now}))?;
        }

        Cmd::Spark { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                SparkCmd::Add {
                    title,
                    category,
                    sources,
                    dedup_key,
                    thread,
                    body,
                    no_send,
                } => {
                    let body_txt = if body == "-" {
                        read_stdin_trimmed()?
                    } else {
                        body
                    };
                    let target_route = if let Some(raw) = thread.as_deref() {
                        Some(RouteId::parse(raw)?)
                    } else if !cfg.sparks_route_id.trim().is_empty() {
                        RouteId::parse(&cfg.sparks_route_id).ok()
                    } else if !cfg.discord_default_channel_id.trim().is_empty() {
                        Some(RouteId::discord(&cfg.discord_default_channel_id))
                    } else {
                        db.list_chat_routes(Some("discord"))?
                            .into_iter()
                            .find(|rt| {
                                matches!(rt.topic_slug.to_lowercase().as_str(), "sparks" | "radar")
                                    || matches!(rt.title.to_lowercase().as_str(), "sparks" | "radar")
                            })
                            .and_then(|rt| RouteId::parse(&rt.route_id).ok())
                    };
                    let route_str = target_route
                        .as_ref()
                        .map(|r| r.canonical())
                        .unwrap_or_default();
                    let created = db.create_spark(
                        &title,
                        &category,
                        &body_txt,
                        &sources,
                        dedup_key.as_deref(),
                        &route_str,
                    )?;
                    let Some(spark) = created else {
                        print_json(&json!({"deduplicated": true, "dedup_key": dedup_key}))?;
                        return Ok(());
                    };
                    let mut outbox_id = None;
                    if !no_send {
                        let cat_tag = match spark.category.as_str() {
                            "project" => "🛠️ Project",
                            "prep" => "📋 Prep",
                            "discovery" => "🔎 Discovery",
                            "calibration" => "🧭 Taste Check",
                            _ => "✨ Spark",
                        };
                        let src_line = if spark.sources.is_empty() {
                            String::new()
                        } else {
                            format!("\n_Signals: {}_", spark.sources)
                        };
                        let msg = format!(
                            "**{cat_tag} — {}**\n{}{src_line}",
                            spark.title, spark.body
                        );
                        let mut meta = serde_json::Map::new();
                        meta.insert("spark_id".into(), Value::String(spark.id.clone()));
                        if let Some(r) = &target_route {
                            meta.insert("route_id".into(), Value::String(r.canonical()));
                            let tv = r.to_thread_json();
                            if !tv.is_null() {
                                meta.insert("thread_id".into(), tv);
                            }
                        }
                        let ch = target_route
                            .as_ref()
                            .map(|r| r.surface().as_str())
                            .unwrap_or("discord");
                        outbox_id = db.enqueue_outbox_on_channel(
                            ch,
                            &msg,
                            "spark",
                            None,
                            Some(&format!("spark:{}", spark.id)),
                            Some(&Value::Object(meta)),
                        )?;
                    }
                    print_json(&json!({
                        "spark": spark,
                        "deduplicated": false,
                        "outbox_id": outbox_id,
                    }))?;
                }
                SparkCmd::List {
                    status,
                    limit,
                    json: as_json,
                } => {
                    let rows = db.list_sparks(status.as_deref(), limit)?;
                    if as_json {
                        print_json(&rows)?;
                    } else if rows.is_empty() {
                        println!("(no sparks yet)");
                    } else {
                        for s in rows {
                            println!(
                                "- {} [{} | {}] {} ({})",
                                s.id, s.status, s.category, s.title, s.sources
                            );
                        }
                    }
                }
                SparkCmd::Feedback { id, status, note } => {
                    let updated = db.update_spark_feedback(&id, &status, &note)?;
                    print_json(&json!({"updated": updated}))?;
                }
            }
        }

        Cmd::ScoutTrigger {
            reason,
            manual,
            dedup_day,
            thread,
        } => {
            init_state(&cfg, &db)?;
            let today = &utc_now_iso()[..10];
            let (src, ext) = if dedup_day {
                ("schedule", Some(format!("scout_trigger:{today}")))
            } else {
                ("cli", None)
            };
            let mut pl = json!({"reason": reason, "manual": manual});
            if let Some(raw) = thread.as_deref() {
                let r = RouteId::parse(raw)?;
                pl["route_id"] = Value::String(r.canonical());
                let tv = r.to_thread_json();
                if !tv.is_null() {
                    pl["thread_id"] = tv;
                }
            }
            let eid = db.enqueue_event(src, "scout_trigger", &pl, ext.as_deref(), None, None, 2)?;
            print_json(&json!({"event_id": eid, "deduplicated": eid.is_none()}))?;
        }

        Cmd::ScoutMark => {
            init_state(&cfg, &db)?;
            let now = utc_now_iso();
            db.set_kv("last_scout_at", &now)?;
            print_json(&json!({"last_scout_at": now}))?;
        }

        Cmd::Digest {
            source,
            focus,
            model,
            out,
            json: as_json,
        } => {
            init_state(&cfg, &db)?;
            let raw_text = if source.trim() == "-" {
                read_stdin_trimmed()?
            } else {
                extract_material(&source)?
            };
            if raw_text.trim().is_empty() {
                bail!("No text extracted from '{source}'");
            }
            let res = digest_material(
                &cfg,
                &db,
                &source,
                &raw_text,
                focus.as_deref(),
                model.as_deref(),
                None,
            )?;
            if let Some(out_path) = out {
                let dest = expand_tilde(&out_path.to_string_lossy());
                if let Some(parent) = dest.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::write(&dest, format!("{}\n", res.digest))?;
            }
            if as_json {
                print_json(&res)?;
            } else {
                println!("{}", res.digest);
            }
        }

        Cmd::Feed { sub } => {
            init_state(&cfg, &db)?;
            match sub {
                FeedCmd::Add {
                    name,
                    url,
                    category,
                } => {
                    let row = db.add_feed(&name, &url, &category)?;
                    print_json(&row)?;
                }
                FeedCmd::List { json: as_json } => {
                    let rows = db.list_feeds(false)?;
                    if as_json {
                        print_json(&rows)?;
                    } else if rows.is_empty() {
                        println!("(no feeds configured)");
                    } else {
                        for f in rows {
                            println!("- #{} [{}] {} — {}", f.id, f.category, f.name, f.url);
                        }
                    }
                }
                FeedCmd::Remove { name_or_id } => {
                    let removed = db.remove_feed(&name_or_id)?;
                    print_json(&json!({"removed": removed, "target": name_or_id}))?;
                }
                FeedCmd::Sync { no_filter } => {
                    let res = sync_and_filter_feeds(&cfg, &db, !no_filter, None, None)?;
                    print_json(&res)?;
                }
            }
        }

        Cmd::Render { sub } => {
            init_state(&cfg, &db)?;
            let load_src = |input: &str| -> Result<String> {
                if input == "-" {
                    let mut s = String::new();
                    io::stdin().read_to_string(&mut s)?;
                    Ok(s)
                } else {
                    let p = expand_tilde(input);
                    Ok(fs::read_to_string(&p)?)
                }
            };
            let res = match sub {
                RenderCmd::Gnuplot {
                    input,
                    out,
                    format,
                    width,
                    height,
                    raw,
                } => {
                    let src = load_src(&input)?;
                    render_gnuplot(
                        &cfg.paths(),
                        &src,
                        &RenderOpts {
                            format,
                            out_path: out.map(|p| expand_tilde(&p.to_string_lossy())),
                            width,
                            height,
                            raw,
                            ..Default::default()
                        },
                    )?
                }
                RenderCmd::Svg {
                    input,
                    out,
                    format,
                    width,
                    dpi,
                    transparent,
                } => {
                    let src = load_src(&input)?;
                    render_svg(
                        &cfg.paths(),
                        &src,
                        &RenderOpts {
                            format,
                            out_path: out.map(|p| expand_tilde(&p.to_string_lossy())),
                            width,
                            dpi,
                            transparent,
                            ..Default::default()
                        },
                    )?
                }
                RenderCmd::Dot {
                    input,
                    out,
                    format,
                    dpi,
                    raw,
                } => {
                    let src = load_src(&input)?;
                    render_dot(
                        &cfg.paths(),
                        &src,
                        &RenderOpts {
                            format,
                            out_path: out.map(|p| expand_tilde(&p.to_string_lossy())),
                            dpi,
                            raw,
                            ..Default::default()
                        },
                    )?
                }
            };
            print_json(&res)?;
        }

        Cmd::DreamPlan => {
            init_state(&cfg, &db)?;
            let plan = scan_dream_deltas(&cfg.paths(), &db, &cfg)?;
            print_json(&plan)?;
        }

        Cmd::DreamTrigger {
            reason,
            manual,
            dedup_day,
        } => {
            init_state(&cfg, &db)?;
            let today = &utc_now_iso()[..10];
            let (src, ext) = if dedup_day {
                ("schedule", Some(format!("dream_trigger:{today}")))
            } else {
                ("cli", None)
            };
            let eid = db.enqueue_event(
                src,
                "dream_trigger",
                &json!({"reason": reason, "manual": manual}),
                ext.as_deref(),
                None,
                None,
                -1,
            )?;
            print_json(&json!({"event_id": eid, "deduplicated": eid.is_none()}))?;
        }

        Cmd::DreamMark => {
            init_state(&cfg, &db)?;
            let now = utc_now_iso();
            db.set_kv("last_dreamed_at", &now)?;
            let n = sync_index_fts(&cfg.paths(), &db)?;
            print_json(&json!({"last_dreamed_at": now, "indexed_topics": n}))?;
        }

        Cmd::ConvCleanup {
            automated_days,
            interactive_days,
            delete_automated,
            dry_run,
        } => {
            init_state(&cfg, &db)?;
            let mut opts = ConvCleanupOpts::from_config(&cfg);
            if let Some(d) = automated_days {
                opts.automated_retention_days = d.max(1);
            }
            if let Some(d) = interactive_days {
                opts.interactive_archive_days = d.max(1);
            }
            if delete_automated {
                opts.delete_automated = true;
            }
            opts.dry_run = dry_run;
            let mut disp = AntigravityDispatcher::new(
                cfg.agentapi_bin.clone(),
                cfg.project_id.clone(),
            );
            let res = cleanup_stale_conversations(&cfg, &db, &mut disp, &opts)?;
            print_json(&res)?;
        }

        Cmd::SchedulesInit => {
            init_state(&cfg, &db)?;
            let (i_id, i_due) = db.add_schedule_timer(
                &cfg.ingest_cron,
                &cfg.timezone,
                "Periodic chief-of-staff ingestion & ledger sync",
                &json!({"event_kind": "ingest_trigger"}),
                None,
                Some("periodic-ingest"),
                None,
            )?;
            let (b_id, b_due) = db.add_schedule_timer(
                &cfg.daily_brief_cron,
                &cfg.timezone,
                "Daily chief-of-staff brief",
                &json!({"event_kind": "brief_trigger"}),
                None,
                Some("daily-brief"),
                None,
            )?;
            let (r_id, r_due) = db.add_schedule_timer(
                &cfg.weekly_review_cron,
                &cfg.timezone,
                "Weekly project, home & memory review",
                &json!({"event_kind": "review_trigger"}),
                None,
                Some("weekly-review"),
                None,
            )?;
            let (s_id, s_due) = db.add_schedule_timer(
                &cfg.scout_cron,
                &cfg.timezone,
                "Daily proactive Scout (sparks & connections)",
                &json!({"event_kind": "scout_trigger"}),
                None,
                Some("daily-scout"),
                None,
            )?;
            let (d_id, d_due) = db.add_schedule_timer(
                &cfg.dreamer_cron,
                &cfg.timezone,
                "Nightly memory consolidation & dreaming",
                &json!({"event_kind": "dream_trigger"}),
                None,
                Some("nightly-dreamer"),
                None,
            )?;
            print_json(&json!({
                "timezone": cfg.timezone,
                "schedules": [
                    {"id": i_id, "cron": cfg.ingest_cron, "next_due_at": i_due},
                    {"id": b_id, "cron": cfg.daily_brief_cron, "next_due_at": b_due},
                    {"id": r_id, "cron": cfg.weekly_review_cron, "next_due_at": r_due},
                    {"id": s_id, "cron": cfg.scout_cron, "next_due_at": s_due},
                    {"id": d_id, "cron": cfg.dreamer_cron, "next_due_at": d_due},
                ]
            }))?;
        }

        Cmd::TelegramDetectChat { save } => {
            let tok = cfg.telegram_bot_token();
            if tok.is_empty() {
                bail!("No Telegram bot token found (env/keychain/file)");
            }
            let tg = TelegramClient::new(tok, 0, 1, 3, 10.0);
            let detected = tg.detect_recent_chat_id()?;
            if save {
                if let Some(cid) = detected {
                    cfg.telegram_allowed_chat_id = cid;
                    cfg.save()?;
                }
            }
            print_json(&json!({"chat_id": detected, "saved": save && detected.is_some()}))?;
        }
        Cmd::Reminders { sub } => {
            use baldric::reminders::{
                sync_apple_reminders, RemindersClient, SwiftRemindersClient,
            };
            let client = SwiftRemindersClient::from_config(&cfg);
            match sub {
                RemindersCmd::AuthStatus => {
                    let st = client.auth_status()?;
                    print_json(&st)?;
                }
                RemindersCmd::AuthRequest => {
                    let st = client.auth_request()?;
                    print_json(&st)?;
                }
                RemindersCmd::Lists => {
                    let lists = client.list_calendars()?;
                    print_json(&json!({"lists": lists}))?;
                }
                RemindersCmd::Sync { force } => {
                    let mut sync_cfg = cfg.clone();
                    if force {
                        sync_cfg.apple_reminders_enabled = true;
                    }
                    let res = sync_apple_reminders(&sync_cfg, &db, Some(&client))?;
                    print_json(&res)?;
                }
            }
        }
    }
    Ok(())
}
