# Baldric Architecture

Baldric is a local-first, file-backed always-on personal chief-of-staff and autonomous agent harness for **Antigravity**, written in native **Rust** ([rust/](rust/), bundled SQLite + FTS5, ~14 MB RSS idle).

Its design pairs Anthropic's five always-on agent primitives (**Event Inbox**, **Timers**, **Memory**, **Permissions**, **Outbox**) with a **phone-central switchboard** runtime: one thin, persistent **Overseer** stays in the loop across all Telegram threads and dispatches real work out to isolated **Workers** and **Repo Agents**, while a 0-token **Watchdog** monitors subworkers for stalls, permission blocks, and silent idles.

## System Topology

```mermaid
flowchart TD
    TG["Telegram (Threaded Mode)<br/>All chats are threads (#tid)"]
    Sources["Passive Sources<br/>Gmail RO • GCal RO • iCloud IMAP RO<br/>Local ~/code repos • Antigravity transcripts • queue/"]

    subgraph Daemon["baldricd (Native Rust Sidecar — 0 LLM tokens)"]
        T0["Tier-0 Command Router<br/>/brief /ledger /done /snooze /p0..p3 /projects<br/>/threads /thread /bind /unbind /reset /review /usage"]
        Inbox["Event Inbox & Timers<br/>SQLite WAL • Dedup • Debounce • 5-field Cron"]
        Patch["Thread Patch-Through Table<br/>telegram_threads: repo | topic | active_task_slug"]
        Watchdog["0-Token Subworker Watchdog<br/>GetConversation + transcript.jsonl liveness"]
        Outbox["Outbox Dispatcher<br/>Keychain token • Markdown→HTML • --thread routing<br/>sendDocument attachments • rate limit • reported.md"]
    end

    subgraph Agents["Antigravity Agent Conversations"]
        Overseer["Baldric Overseer (flash)<br/>Single persistent switchboard brain<br/>Prompt-cached delta turns • Stays thin"]
        Worker["Isolated Task Worker<br/>flash_lite / flash / Neon Medium / High<br/>Patched directly into its Telegram thread"]
        Repo["Cross-Repo Agent<br/>Runs inside target repo workspace (projectId)<br/>Staged files in .baldric-handoff/"]
        Ingest["Ingest & Brief / Review (flash)<br/>Tier-0 → Tier-0.5 Qwen3.5-4B → flash"]
        Dreamer["Nightly Dreamer (flash)<br/>Serialized when 0 runs active<br/>2-pass delta → in-place topic merge"]
    end

    subgraph State["Durable State on Disk (~/.baldric/)"]
        DB["baldric.db (SQLite WAL + FTS5)<br/>events • timers • outbox • runs • kv<br/>ledger_items • ledger_history • project_state<br/>telegram_threads • topic_fts • mail_cache"]
        Files["Markdown Files (flock single-writer)<br/>PREFERENCES.md (&lt;50L) • INDEX.md • LEDGER.md<br/>topics/*.md (&lt;=150L) • tasks/*.md • BRIEF.md"]
        Render["Deterministic Renderers<br/>gnuplot • rsvg-convert (SVG) • Graphviz dot<br/>Pandoc + XeLaTeX (Inter font)"]
    end

    TG <-->|"long-poll / sendMessage / sendDocument"| Daemon
    Sources -->|"hourly / on-demand"| Ingest
    TG --> T0
    T0 --> Outbox
    TG --> Patch

    Patch -->|"repo-bound thread"| Repo
    Patch -->|"active worker thread (unless @overseer)"| Worker
    Patch -->|"unpatched / topic thread"| Inbox

    Inbox -->|"warm send-message --as-user"| Overseer
    Overseer -->|"task create/dispatch (--thread)"| Worker
    Overseer -->|"repo-dispatch (--thread --file)"| Repo
    Overseer -->|"baldric send --thread"| Outbox

    Worker -->|"baldric report (done|approval|blocked|escalate)"| Inbox
    Repo -->|"RUN_STATE_IDLE transcript harvest"| Inbox
    Watchdog -->|"stalled / idle_no_report / timed_out"| Inbox
    Watchdog -.->|"monitors"| Worker
    Watchdog -.->|"monitors"| Repo

    Overseer & Worker & Ingest & Dreamer <--> State
    Worker --> Render
```

## Core Design Principles

### 1. Switchboard Overseer + Patched-Through Extensions
- **Single persistent `baldric overseer` conversation:** Rather than spawning a cold, uncached conversation on every Telegram message (which wastes prompt tokens and fragments context), all non-patched Telegram threads, `worker_report`s, `repo_worker` completions, watchdog alerts, and timers flow into **one warm Overseer conversation** via `agentapi send-message --as-user`.
  - Turn 1 loads `PREFERENCES.md`, `INDEX.md` pointers, tracked repos, and the switchboard rubric.
  - Turns 2..N send only a slim delta prompt (`build_intake_followup_prompt`) carrying the new events tagged with `thread_id=<tid> (<title>)` and lazily injecting any newly entered topic file (`topics/<slug>.md`) **once** per session.
  - Sessions auto-rotate after `intake_max_turns` (default `40`), `intake_max_age_hours` (default `24h`), after nightly Dreaming refreshes memory, or on demand via `/reset overseer` (`baldric thread reset`).
- **Keep the Overseer thin:** The Overseer handles only instant, zero-bloat work (conversational replies from loaded context, Action Ledger updates, reminder timers, preference updates, and concise relays to Telegram). Any real data retrieval or multi-step work (Gmail/iCloud searches, Calendar lookups, file analysis, `baldric render` diagrams, Pandoc PDFs, or coding) is delegated to an isolated **Worker** or **Repo Agent**.
- **Direct thread patch-through:** When a Worker is spawned from a Telegram thread (`--thread <tid>`), `baldricd` records `active_task_slug` on that thread in `telegram_threads`. Follow-up messages in that thread patch **directly through** to the Worker's warm conversation (`send_message_as_user` + slim follow-up prompt) without cluttering the Overseer.
  - **Escalation back to Overseer:** Workers know they are extensions in a larger system; if the user brings up something out of scope (e.g. a daemon/intake bug, another repo, or a separate request), the Worker runs `baldric report <slug> --status escalate --detach` to hand the thread straight back to the Overseer.
  - **User escape hatches:** Prefix any message with `@overseer` / `/overseer` to reach the Overseer directly, or run `/reset` to detach the active worker (or reset a repo thread's conversation).
  - Topic-bound threads (e.g. `/thread home`) automatically detach finished workers once marked `done`, keeping long-lived topic drawers clean.

### 2. Cross-Repo Workspace Delegation & File Handoff
- `/thread <repo>` or `/bind <repo>` binds a Telegram thread to a tracked repository's Antigravity `project_id` and latest `conversation_id` (from `project_state` + `conversation_watermarks`).
- Messages inside a repo-bound thread (or one-off `/repo <name> [--new] <ask>` / `baldric repo-dispatch`) continue that repo's Antigravity conversation (`agentapi send-message --as-user`) or create a new conversation directly inside that repo's workspace (`ConversationService/CreateConversation` with `projectId`).
- Any local files or Telegram photos/documents passed via `--file` (or referenced in the prompt) are automatically staged into `<target-repo>/.baldric-handoff/` (excluded locally via `.git/info/exclude` and pruned automatically), avoiding cross-workspace permission prompts.
- When the repo conversation reaches `RUN_STATE_IDLE`, `baldricd` harvests its final reply from `transcript.jsonl` and routes a `repo_worker/worker_report` back to the Overseer, which summarizes it concisely into `--thread <tid>`.

### 3. 0-Token Subworker Watchdog
During every daemon tick, `reconcile_runs()` inspects active `worker` and `repo_worker` runs with **0 LLM tokens** using `GetConversation` (`state.runState`, `state.updateTime`) + `transcript.jsonl` liveness (`inspect_transcript_liveness`):
- **Stalled / permission-blocked:** If a worker stays `RUN_STATE_RUNNING` with neither `updateTime` nor `transcript.jsonl` advancing for `>= worker_stall_sec` (default `120s`), the watchdog inspects the last transcript step for an unanswered `tool_calls` entry (e.g. `run_command` waiting on human approval) and sends a deduped `watchdog/worker_report` (`worker_status=stalled`) to the Overseer so it immediately alerts you in `--thread <tid>`.
- **Silent idle:** If a task Worker reaches `RUN_STATE_IDLE` without ever calling `baldric report`, the watchdog harvests its final assistant reply from `transcript.jsonl` and notifies the Overseer (`worker_status=idle_no_report`).
- **Timeout:** If a Worker or Repo Agent exceeds `run_timeout_sec` (default `900s`), the watchdog emits `worker_status=timed_out` to the Overseer.

### 4. Cost-Aware Multi-Tier Model Routing
| Tier | Runtime / Model | Used For |
| --- | --- | --- |
| **Tier 0** | Native Rust (`baldricd` — 0 tokens) | Slash commands, Action Ledger CRUD, thread/repo bindings, watchdog, queue/timer polling, deterministic project & transcript scanning |
| **Tier 0.5** | Local `llama-server` (`Qwen3.5-4B-Q4_K_M`, Apple Silicon Metal, 0 MB idle RAM) | Ephemeral noise gate & full-transcript claim extraction across unseen Antigravity turns before cloud triage |
| **Tier 1** | `flash_lite` / `flash` | Overseer switchboard, cloud Ingest dedup, Daily Brief, Weekly Review, Nightly Dreamer, routine Workers |
| **Tier 2** | `gemini-4-neon-medium` / `gemini-4-neon-high` | Complex coding, repo delegation, deep analysis, and escalated tasks |

### 5. Tier-0.5 Local Pre-Filter (`local_llm.rs`)
Between Tier-0 deterministic ingestion and cloud `flash` triage, Baldric supports an optional **Tier-0.5 local LLM pass** ([rust/src/local_llm.rs](rust/src/local_llm.rs)) backed by `llama-server` + `Qwen3.5-4B-Q4_K_M.gguf` (~2.6 GiB on disk):
- **Zero idle RAM:** Reuses an already-running `llama-server` on `local_llm_url` (`127.0.0.1:8089`), or spawns an ephemeral instance (`--reasoning off -ngl 99 -fa on -ctk q8_0 -ctv q8_0 -c 8192`) only when new candidates exist and shuts it down cleanly via an RAII `Drop` guard.
- **Full transcript claim extraction:** Scans up to 40 unseen user turns + the last 2 assistant replies per changed Antigravity conversation to catch mid-conversation side-thoughts and deferred wishes (`local_extracted_claims`). Noise is dropped locally (watermark committed, 0 cloud tokens); kept items have bulky transcript text stripped before cloud `flash` deduplication.
- **Conservative fail-open guardrails:** Never drops medium/low-confidence items, non-empty claims, or safety keywords (`remind`, `todo`, `follow up`, `invoice`, `Rechnung`, `overdue`, `urgent`, etc.). Falls back silently to cloud `flash` if `llama-server` is unavailable.

### 6. Two-Tier Memory, Action Ledger, Reviews & Dreaming
- **Memory hierarchy:** `PREFERENCES.md` (<50 lines, always loaded) + `topics/<name>.md` (<=150 lines, updated in place, indexed 1-line-per-file in `INDEX.md` synced to SQLite FTS5). Every fact carries `#direct` or `#time:YYYY-MM-DD (src: ...)`.
- **Action Ledger:** `ledger_items` + `ledger_history` audit trail rendered to `LEDGER.md`. Powers the tight morning **Daily Brief** (`daily-brief` cron) and the lightweight Sunday evening **Weekly Review** (`weekly-review` cron / `/review` — recapping fun projects & home wins, flagging projects idle >14d with leftovers, and surfacing memory checks).
- **Two-pass Nightly Dreamer:** Runs strictly serialized when 0 other runs are active. Scans deltas since `last_dreamed_at` across `tasks/*.md`, `ledger_history`, `project_state`, topic-bound Telegram thread messages, and `reported.md`; merges durable patterns into `topics/*.md` (including `topics/home.md` and `topics/interests.md`) and archives closed tasks.

### 7. Exact Zero-Token Usage Accounting & Local HTML Dashboard (`usage.rs`)
Every `PLANNER_RESPONSE` step in Antigravity's `transcript.jsonl` records exact `model`, `input_tokens` (uncached), `cache_read_tokens` (cache hits), and `output_tokens`. Whenever a run completes (`reconcile_runs` or `baldric run-finish`), Baldric harvests only that run's step window (`start_step..=end_step`) into `run_token_usage` in `baldric.db` (avoiding double counting on multi-turn persistent conversations) and refreshes a self-contained offline dashboard at `~/.baldric/reports/usage.html` (with interactive `Today` / `7d` / `30d` / `All` tabs, stacked daily SVG chart, and breakdowns by role, model, week, task/repo, and Telegram thread). `baldricd` also serves the live dashboard locally on **`http://127.0.0.1:9000`** (`dashboard_port: 9000`, loopback-only, `0` to disable; JSON API at `/api/usage`). Query at 0 LLM tokens via Telegram `/usage [today|7d|30d|all|html]` or CLI `baldric usage`.

### 8. Deterministic Diagrams & Reporting (`render.rs`)
For visual explanations on Telegram or vector figures in Pandoc XeLaTeX PDFs without generative image models, `baldric render` ([rust/src/render.rs](rust/src/render.rs)) wraps local `gnuplot`, `rsvg-convert` (SVG), and Graphviz `dot` with a unified `Inter` + `ForestGreen` publication style (outputting `.png` for Telegram or vector `.pdf`/`.svg` for Pandoc).

## State Layout (`~/.baldric/`, override via `BALDRIC_HOME`)

```text
~/.baldric/
  config.json        # chat ID, model tiers, schedules, stall/rotation limits (no secrets stored here)
  baldric.db         # SQLite WAL: events, timers, outbox, runs, kv, topic_fts (FTS5), ledger_items,
                     #             ledger_history, project_state, telegram_threads, mail_cache (FTS5)
  .locks/            # cooperative flock locks (single writer per file/role)
  PREFERENCES.md     # <50 lines, always loaded (#direct rules & env facts)
  INDEX.md           # 1-line-per-file topic index synced to SQLite FTS5
  LEDGER.md          # human-readable snapshot of prioritized active/waiting/snoozed action items
  topics/<name>.md   # current-state domain notes (<=150 lines, updated in place)
  tasks/<slug>.md    # YAML frontmatter (incl. thread_id, conversation_id) + goal + checklist + progress
  inbox/             # downloaded Telegram photo/document attachments
  reports/           # auto-refreshed local HTML dashboards (usage.html)
  artifacts/         # generated reports, PDFs, and rendered plots/diagrams
  templates/         # Pandoc YAML metadata (Inter/XeLaTeX) & e-reader CSS
  queue/             # drop-in *.json / *.md triggers (moved to queue/processed/)
  ingest/            # drop-in structured candidate *.json files
  reported.md        # rolling log of recent outbox messages (prevents repetition)
  BRIEF.md           # latest chief-of-staff brief
  archive/           # closed tasks archived by Dreamer
```

## Credential & Sandbox Isolation
- **Telegram token:** Never stored in `~/.baldric/`. Resolved from `BALDRIC_BOT_TOKEN` env → macOS Keychain (`baldric-bot-token`) → `~/.config/baldric/bot_token`.
- **iCloud Mail (optional):** Strictly read-only IMAP (`EXAMINE` + `BODY.PEEK[]`, zero SMTP); app-specific password stored in Keychain (`baldric-icloud-imap`).
- **Gmail / Google Calendar (optional):** Strictly read-only Antigravity plugin commands (`gmail readonly`, `gcalendar readonly`).
