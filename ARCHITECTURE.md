# Baldric Architecture

Baldric is a local-first, file-backed always-on personal chief-of-staff and autonomous agent harness for **Antigravity**, written in native **Rust** ([rust/](rust/), bundled SQLite + FTS5, ~14 MB RSS idle).

Its architecture pairs five durable always-on primitives (**Event Inbox**, **Timers**, **Memory**, **Permissions**, **Outbox**) with a **phone-central switchboard** runtime:

- **One 0-token Rust control plane (`baldricd`)** owns all ingress, scheduling, concurrency barriers, liveness monitoring, token accounting, and dual-surface delivery (**Discord** multi-space channels/threads — preferred for structured spaces & emoji reactions — alongside **Telegram** Threaded Mode as a streamlined option).
- **One thin, persistent Overseer** stays warm and prompt-cached across all Discord spaces/threads (`dc:<id>`) and Telegram threads (`tg:<id>`), delegating real work to isolated **Task Workers** (patched directly into their active threads) and **Cross-Repo Agents** (running inside target repository workspaces).
- **Nothing talks to an agent directly:** every Discord or Telegram message, slash/text command, button interaction, timer, drop-in trigger, worker report, and dispatch request flows through SQLite `events` and `baldricd::dispatch_next()`.

## System Topology

```mermaid
flowchart TD
    DC["Discord (Private Server — Preferred for Channels)<br/>Forum/Text Spaces • Threads • Emoji reactions<br/>Slash/text commands • Attachments • Approval buttons"]
    TG["Telegram (Threaded Mode — Streamlined Option)<br/>Topics • Photos/Docs • Slash commands • Approval buttons"]
    QueueDrop["Drop-in Queue<br/>~/.baldric/queue/ (.json, .md, .txt)"]
    LocalSrc["Tier-0 Local & IMAP Sources<br/>~/code repos • Antigravity transcripts<br/>iCloud IMAP RO • ingest/*.json • tasks/*.md"]
    CloudRO["Read-Only Cloud Plugins<br/>Gmail RO • Google Calendar RO"]

    subgraph Daemon["baldricd (Native Rust Control Plane — 0 cloud tokens)"]
        Router["Dual-Surface Ingress & Route Router (dc:/tg:)<br/>Pure Tier-0 slash/text commands • Attachment download → inbox/<br/>Forum/Text Space → Thread inheritance • Thread patch-through<br/>Trigger commands • Approve/Reject buttons & callbacks"]
        Inbox["Event Inbox, Timers & Priority Scheduler<br/>SQLite WAL events + timers • Dedup • Debounce<br/>5-field cron • dispatch_next() concurrency control"]
        PreFilter["Tier-0 / Tier-0.5 Ingest Pipeline<br/>Deterministic sync + ephemeral Qwen3.5-4B (Metal)<br/>0-token exit if nothing needs cloud triage"]
        Watchdog["Reconciler, Watchdog & Usage Harvester<br/>GetConversation + transcript.jsonl liveness<br/>stalled / idle_no_report / timed_out • repo reply harvest<br/>Exact step-window token harvest → run_token_usage"]
        Outbox["Dual-Surface Outbox Dispatcher (dc:/tg:)<br/>Keychain tokens • Discord REST / Telegram HTML • --thread routing<br/>Attachments • Approval buttons/keyboards • Emoji reactions (👀/👍)<br/>Rate limit • reported.md"]
        Dash["Token Ledger HTTP (:9000)<br/>127.0.0.1:9000 • /api/usage • usage.html"]
    end

    subgraph Agents["Antigravity Agent Conversations (dispatched via agentapi)"]
        Overseer["Baldric Overseer (flash)<br/>Single persistent switchboard brain<br/>Prompt-cached delta turns • Stays thin"]
        Worker["Isolated Task Workers (parallel per slug)<br/>flash_lite / flash / Neon Medium / High<br/>Patched directly into Discord/Telegram thread"]
        Repo["Cross-Repo Agents (parallel per repo)<br/>Runs in target repo workspace (projectId)<br/>Staged files in .baldric-handoff/"]
        Ingest["Cloud Ingest (flash)<br/>Gmail RO / GCal RO + kept candidates"]
        BriefRev["Daily Brief & Weekly Review (flash)<br/>Morning brief + Sunday project/memory pulse"]
        Scout["Daily Proactive Scout (Neon Medium)<br/>Connects interests, home, projects & calendar<br/>Posts 0-2 sparks/day to Discord #sparks"]
        Dreamer["Nightly Dreamer (flash)<br/>Serialized (requires 0 other active runs)<br/>2-pass delta → in-place topic merge"]
    end

    OpenCode["Optional: OpenCode Go Side-Channel (HTTP API)<br/>kimi-k3.1-pro (local-fetch PDF/URL digests)<br/>glm-5.3 (RSS/Atom feed pre-filter → Scout)"]

    subgraph State["Durable State on Disk (~/.baldric/)"]
        DB["baldric.db (SQLite WAL + FTS5)<br/>events • timers • outbox • runs • kv<br/>ledger_items • ledger_history • project_state<br/>chat_routes • telegram_threads • conversation_watermarks<br/>sparks • feeds • feed_items • topic_fts • mail_cache • run_token_usage"]
        Files["Markdown & Files (flock single-writer)<br/>PREFERENCES.md (max 50L) • INDEX.md • LEDGER.md<br/>topics/*.md (max 150L) • tasks/*.md • BRIEF.md<br/>inbox/ • queue/ • ingest/ • artifacts/ • reports/"]
        Render["Deterministic Renderers<br/>gnuplot • rsvg-convert (SVG) • Graphviz dot<br/>Pandoc + XeLaTeX (Inter font)"]
    end

    TargetRepo["Target Repo Workspaces (~/code/repo)<br/>Isolated from ~/.baldric/ • .baldric-handoff/"]

    DC -->|"Gateway WS + REST catch-up"| Router
    TG -->|"long-poll updates & callbacks"| Router
    Outbox -->|"REST messages / files / reactions / buttons"| DC
    Outbox -->|"sendMessage / sendDocument"| TG
    QueueDrop -->|"polled every tick"| Inbox
    LocalSrc -->|"Tier-0 scan"| PreFilter

    Router -->|"Tier-0 commands (0 tokens)"| Outbox
    Router -->|"user_message • patched msg • triggers • approvals"| Inbox

    Inbox -->|"debounced warm turns"| Overseer
    Inbox -->|"task_dispatch / approval_reply"| Worker
    Inbox -->|"repo_dispatch"| Repo
    Inbox -->|"ingest_trigger"| PreFilter
    Inbox -->|"brief_trigger / review_trigger"| BriefRev
    Inbox -->|"scout_trigger (daily / /scout)"| Scout
    Inbox -->|"dream_trigger (0 runs active)"| Dreamer

    OpenCode -.->|"optional feed hits"| Scout
    Worker -.->|"optional baldric digest"| OpenCode

    PreFilter -->|"kept candidates or Gmail/GCal due"| Ingest
    CloudRO -.->|"read-only CLI"| Ingest
    CloudRO -.->|"GCal RO"| BriefRev
    CloudRO -.->|"GCal / Gmail RO"| Scout

    Overseer -->|"baldric dispatch / repo-dispatch / timer"| Inbox
    Overseer -->|"baldric send / react --thread"| Outbox
    Worker -->|"baldric report (done|approval|blocked|escalate)"| Inbox
    BriefRev & Scout & Dreamer -->|"baldric send / spark add"| Outbox

    Watchdog -.->|"monitors liveness & harvests tokens"| Agents
    Watchdog -->|"stalled / idle_no_report / timed_out / repo reply"| Inbox
    Watchdog -->|"usage rows + usage.html"| DB
    DB --> Dash

    Overseer & Worker & Ingest & BriefRev & Dreamer <-->|"baldric CLI (flock + WAL)"| State
    Worker --> Render
    Repo <-->|"isolated workspace"| TargetRepo
```

> **Note on `Ingest` → `Outbox`:** Routine `Ingest` runs stay silent and only write to `baldric.db` / `LEDGER.md`; they call `baldric send` only if an urgent P0 deadline is imminent within 2 hours. Task `Worker`s never call `baldric send` directly — they report through `baldric report` → `Inbox` → `Overseer`, keeping one chief-of-staff voice and keeping the Action Ledger in sync.

---

## Core Design Principles

### 1. Single-Scheduler Control Plane & Concurrency (`baldricd`)
Every tick (`loop_interval_sec: 1.0`), `baldricd` executes a deterministic 6-step loop:
1. `poll_discord` & `poll_telegram` — ingests messages, downloads attachments into `~/.baldric/inbox/`, answers pure Tier-0 slash/text commands directly into `Outbox`, processes inline Approve/Reject button interactions/callbacks, inherits Discord Forum/Text Space bindings onto newly created Threads, and routes all other messages/triggers into `events` (with synchronous `tungstenite` Discord Gateway + reconnect REST catch-up).
2. `ingest_queue_dir` — drains `~/.baldric/queue/*.{json,md,txt}` into `events` (moving processed files to `queue/processed/`).
3. `tick_timers` — fires due one-shot follow-ups and 5-field cron schedules (`periodic-ingest`, `daily-brief`, `weekly-review`, `nightly-dreamer`) into `events`.
4. `reconcile_runs` — checks active conversations via `GetConversation`, runs the 0-token Watchdog, harvests idle `repo_worker` replies and exact `run_token_usage` rows, and refreshes `~/.baldric/reports/usage.html`.
5. `dispatch_next` — dispatches **at most one new run per tick** using a strict priority & concurrency policy:
   - **Global Dreamer barrier:** while `dreamer` is active (or its `flock` lock is held), nothing else dispatches.
   - **Priority A (`approval_reply`, `task_dispatch`):** serialized per `task_slug`; multiple distinct Workers run **in parallel**.
   - **Priority A2 (`repo_dispatch`):** serialized per `repo_name`; multiple distinct Repo Agents run **in parallel**.
   - **Priority B (Batched `Overseer`):** max 1 active; waits for `debounce_sec` (default `3s`) and claims up to 30 pending `user_message`, `worker_report`, `timer_followup`, and `queue_trigger` events in one warm turn.
   - **Priority C (`ingest_trigger`):** max 1 active; runs Tier-0 + Tier-0.5 locally first and skips spawning cloud `Ingest` if nothing remains and neither Gmail nor GCal is due.
   - **Priority D / D2 (`brief_trigger`, `review_trigger`):** max 1 active each; waits until `ingest` is idle.
   - **Priority E (`dream_trigger`):** runs **only when 0 other runs are active**; checks deltas at Tier-0 first and exits at 0 tokens if nothing changed.
6. `drain_outbox` — delivers pending text messages, Discord emoji reactions (`reaction` / `reaction_remove`, including auto-`👀` on dispatch and `baldric react` acks), approval buttons/keyboards, and file attachments to Discord (`dc:<id>`) and/or Telegram (`tg:<id>`) via `outbox.channel` with rate limiting, and appends non-reaction summaries to `reported.md`.

### 2. Switchboard Overseer + Patched-Through Extensions
- **Single persistent `baldric overseer` conversation:** Rather than spawning a cold, uncached conversation on every message, all non-patched Discord spaces/threads (`dc:<id>`) and Telegram threads (`tg:<id>`), `worker_report`s, `repo_worker` completions, watchdog alerts, queue triggers, and timers flow into **one warm Overseer conversation** (`kv["overseer_session"]`) via `agentapi send-message --as-user`.
  - Turn 1 loads `PREFERENCES.md`, top relevant `INDEX.md` pointers, active tasks, tracked repos, recent `reported.md`, and the switchboard rubric.
  - Turns 2..N send only a slim delta prompt (`build_intake_followup_prompt`) carrying the new events tagged with `thread_id=<route> (<title>)` and lazily injecting any newly entered bound topic file (`topics/<slug>.md`) **once** per session.
  - Sessions auto-rotate after `intake_max_turns` (default `40`), `intake_max_age_hours` (default `168h`), after nightly Dreaming advances `last_dreamed_at`, or on demand via `/reset overseer` (`baldric thread reset`).
- **Keep the Overseer thin:** The Overseer handles only instant, zero-bloat work (conversational replies from loaded context, Action Ledger updates, reminder timers, `#direct` preference updates, lightweight Discord emoji reaction acks via `baldric react`, and concise relays to Discord/Telegram). Any real data retrieval or multi-step work (Gmail/iCloud searches, Calendar lookups, file analysis, `baldric render` diagrams, Pandoc PDFs, or coding) is delegated to an isolated **Worker** or **Repo Agent**.
- **Direct thread patch-through & Discord Space inheritance:** When a Worker is dispatched from a Discord or Telegram thread (`--thread <route>`), `baldricd` records `active_task_slug` on that route in `chat_routes` (and `telegram_threads` for Telegram). Follow-up messages in that thread enqueue `task_dispatch` (`followup: true`) directly to the Worker's warm conversation (`send_message_as_user` + slim follow-up prompt) without cluttering the Overseer. On Discord, threads opened inside a bound Forum/Text channel automatically inherit the parent channel's `topic_slug` or `repo_name`, and `baldricd` auto-reacts with `👀` on dispatch/repo-dispatch to confirm handoff without text clutter.
  - **Escalation back to Overseer:** Workers know they are extensions in a larger system; if the user brings up something out of scope (e.g. a daemon/intake bug, another repo, or a separate request), the Worker runs `baldric report <slug> --status escalate --detach` to clear `active_task_slug` and hand the thread straight back to the Overseer.
  - **User escape hatches:** Prefix any message with `@overseer` or `/overseer` to bypass patch-through for that turn, or send `/reset` in Discord or Telegram to detach the active worker (or reset a repo thread's conversation).
  - **Lazy topic-thread cleanup:** On topic-bound threads (e.g. `/thread home` or a thread inside a bound Discord topic Space), once a patched task's file reaches `status: done`, the next incoming user message automatically detaches `active_task_slug` and routes back to the Overseer, keeping long-lived topic drawers clean.

### 3. Cross-Repo Workspace Delegation & File Handoff
- `/thread <repo>` or `/bind <repo>` binds a Discord space/thread or Telegram thread to a tracked repository's Antigravity `project_id` and latest `conversation_id` (resolved from `project_state` + `conversation_watermarks`).
- Messages inside a repo-bound thread (or one-off `/repo <name> [--new] <ask>` / `baldric repo-dispatch`) enqueue `repo_dispatch`. `baldricd` continues that repo's Antigravity conversation (`agentapi send-message --as-user`) or creates a new conversation directly inside that repo's workspace (`ConversationService/CreateConversation` with `projectId`).
- Any local files or downloaded Discord/Telegram attachments passed via `--file` (or `~/.baldric/` / `brain/` paths referenced in the prompt) are automatically copied into `<target-repo>/.baldric-handoff/` (excluded locally via `.git/info/exclude` and pruned after 24h), avoiding cross-workspace permission prompts.
- When the repo conversation reaches `RUN_STATE_IDLE`, `baldricd` harvests its final assistant reply from `transcript.jsonl` and enqueues a `repo_worker/worker_report` into `Inbox` for the Overseer to summarize concisely into `--thread <route>`.

### 4. 0-Token Subworker Watchdog
During every daemon tick, `reconcile_runs()` inspects active `worker` and `repo_worker` runs with **0 LLM tokens** using `GetConversation` (`state.runState`, `state.updateTime`) + `transcript.jsonl` liveness (`inspect_transcript_liveness`):
- **Stalled / permission-blocked:** If a worker stays `RUN_STATE_RUNNING` with neither `updateTime` nor `transcript.jsonl` mtime advancing for `>= worker_stall_sec` (default `120s`), the watchdog checks the last transcript step for an unanswered `tool_calls` entry (e.g. `run_command` waiting on human approval) and enqueues a deduped `watchdog/worker_report` (`worker_status=stalled`) to the Overseer so it immediately alerts you in `--thread <tid>`.
- **Silent idle:** If a task Worker reaches `RUN_STATE_IDLE` without ever calling `baldric report`, the watchdog harvests its final assistant reply from `transcript.jsonl` and notifies the Overseer (`worker_status=idle_no_report`).
- **Timeout:** If a Worker or Repo Agent exceeds `run_timeout_sec` (default `900s`), the watchdog emits `worker_status=timed_out` to the Overseer.

### 5. Cost-Aware Multi-Tier Routing & Tier-0.5 Pre-Filter
| Tier | Runtime / Model | Used For |
| --- | --- | --- |
| **Tier 0** | Native Rust (`baldricd` — 0 tokens) | Pure read/mutate slash/text commands (`/brief`, `/ledger`, `/done`, `/snooze`, `/p0..p3`, `/projects`, `/tasks`, `/status`, `/threads`, `/thread`, `/bind`, `/unbind`, `/rename`, `/reset`, `/usage`), dual-surface Discord/Telegram routing & auto-`👀` reactions, watchdog, token accounting, HTTP dashboard, queue/timer polling, deterministic project/transcript/iCloud IMAP sync |
| **Tier 0.5** | Local `llama-server` (`Qwen3.5-4B-Q4_K_M`, Apple Silicon Metal, 0 MB idle RAM) | Optional ephemeral noise gate & full-transcript claim extraction across unseen Antigravity turns and iCloud mail before cloud triage |
| **Tier 1** | `flash_lite` / `flash` | Overseer switchboard, cloud Ingest (Gmail RO / GCal RO + kept candidates), Daily Brief, Weekly Review (`/review`), Nightly Dreamer, routine Workers |
| **Tier 2** | `gemini-4-neon-medium` / `gemini-4-neon-high` | Complex coding, cross-repo delegation (defaults to `medium`), daily proactive **Scout**, deep analysis, and escalated tasks (`/medium`, `/high`) |
| **Optional Side-Channel** | **OpenCode Go** HTTP API (`kimi-k3.1-pro` / `glm-5.3`, disabled by default) | Strictly optional offloads that keep the core Gemini brain unified: local-fetched URL/PDF deep-reading digests (`baldric digest`) and high-volume RSS/Atom feed pre-filtering (`baldric feed sync`) feeding into daily Scout |

**How Tier-0.5 (`local_llm.rs`) runs:**
- Disabled by default in code (`local_prefilter_enabled: false`, `icloud_imap_enabled: false`) and enabled per-machine in `~/.baldric/config.json`.
- **Zero idle RAM:** Reuses an already-running `llama-server` on `local_llm_url` (`127.0.0.1:8089`), or spawns an ephemeral instance (`-ngl 99 -fa on -ctk q8_0 -ctv q8_0 -c 8192 --reasoning off`) only when new candidates exist and kills it via an RAII `Drop` guard as soon as classification completes.
- **Full transcript claim extraction:** Scans up to 40 unseen user turns + the last 2 assistant replies per changed Antigravity conversation to catch mid-conversation side-thoughts and deferred wishes (`local_extracted_claims`). Noise is dropped locally (committing only dropped conversation watermarks, 0 cloud tokens); kept items have bulky transcript fields stripped before cloud `flash` deduplication.
- **Conservative fail-open guardrails:** Never drops medium/low-confidence items, non-empty claims, or safety keywords (`remind`, `todo`, `follow up`, `invoice`, `Rechnung`, `overdue`, `urgent`, etc.). Falls back silently to cloud `flash` if `llama-server` is unavailable.

### 6. Two-Tier Memory, Action Ledger, Reviews & Dreaming
- **Memory hierarchy:** `PREFERENCES.md` (max 50 lines, always loaded) + `topics/<name>.md` (max 150 lines, updated in place, indexed 1-line-per-file in `INDEX.md` synced to SQLite `topic_fts`). Every durable fact carries `#direct` or `#time:YYYY-MM-DD (src: ...)`.
- **Action Ledger:** `ledger_items` + `ledger_history` audit trail rendered to `LEDGER.md`. Powers the tight morning **Daily Brief** (`daily-brief` cron / `/brief-now`) and the lightweight Sunday evening **Weekly Review** (`weekly-review` cron / `/review` — recapping projects & home wins, flagging projects idle >14d with leftovers, surfacing memory checks, and reporting a 1-line weekly token pulse).
- **Two-pass Nightly Dreamer:** Runs strictly serialized when 0 other runs are active. Scans deltas since `last_dreamed_at` across `tasks/*.md`, `ledger_history`, `project_state`, topic-bound Discord/Telegram thread messages, and `reported.md`; exits at 0 tokens if nothing changed (unless triggered manually via `/dream`). Otherwise merges durable patterns into `topics/*.md` (including `topics/home.md` and `topics/interests.md`) and archives closed tasks.

### 7. Exact Zero-Token Usage Accounting & Local Dashboard (`usage.rs`)
Every `PLANNER_RESPONSE` step in Antigravity's `transcript.jsonl` records exact `model`, `input_tokens` (uncached), `cache_read_tokens` (cache hits), and `output_tokens`. Whenever a run finishes (`reconcile_runs` or `baldric run-finish`), Baldric harvests only that run's step window (`start_step..=end_step`) into `run_token_usage` in `baldric.db` (preventing double counting on multi-turn persistent conversations) and refreshes the self-contained offline dashboard at `~/.baldric/reports/usage.html`. `baldricd` also serves **Baldric's Token Ledger** live on **`http://127.0.0.1:9000`** (`dashboard_port: 9000`, loopback-only, `0` to disable; JSON API at `/api/usage`, health at `/health`). Query at 0 LLM tokens via Discord/Telegram `/usage [today|7d|30d|all|html]` or CLI `baldric usage`.

### 8. Deterministic Diagrams & Reporting (`render.rs`)
For visual explanations on Discord/Telegram or vector figures in Pandoc XeLaTeX PDFs without generative image models, `baldric render` ([rust/src/render.rs](rust/src/render.rs)) wraps local `gnuplot`, `rsvg-convert` (SVG), and Graphviz `dot` with a unified `Inter` + `ForestGreen` publication style (outputting `.png` for chat or vector `.pdf`/`.svg` for Pandoc).

---

### 9. Proactive Daily Scout & Optional OpenCode Go Offloads (`opencode.rs`)
- **Daily Scout (`daily-scout`, default `10:00` local time, `gemini-4-neon-medium`):** Connects `topics/interests.md`, `topics/home.md`, `topics/projects-state.md`, upcoming calendar/tasks, and past sparks to surface **0–2 high-signal sparks/day** (plus at most **1 `🧭 Taste Check` (`calibration`) check-in/day** for unconfirmed recurring themes) to Discord (`#sparks` / `sparks_route_id`) with interactive `👍 Interesting` / `👎 Pass` buttons. Button clicks run at 0 tokens and feed `spark_feedback_deltas` into Nightly Dreamer so `topics/interests.md` sharpens over time.
- **Optional OpenCode Go Side-Channel (`opencode_enabled: false` by default):** For heavy reading and feed filtering without mixing brains in the core loop or burning Antigravity sidebar/quota:
  - **Local-first extraction:** Because OpenCode Go has no web access, Rust fetches URLs (HTML-to-text), extracts PDFs (`pdftotext` / `pypdf`), and parses RSS/Atom feeds locally before posting the full text to `https://opencode.ai/inference/go/openai/v1/chat/completions`.
  - **`baldric digest <url-or-file>`** sends full material to `kimi-k3.1-pro`; **`baldric feed add|list|sync`** uses `glm-5.3` to pre-filter RSS/Atom items against `topics/interests.md` and pass only distilled hits into daily Scout. Exact token usage is logged into `run_token_usage` (`:9000`).

## State Layout (`~/.baldric/`, override via `BALDRIC_HOME`)

```text
~/.baldric/
  config.json        # chat ID, model tiers, schedules, stall/rotation/dashboard settings (no secrets)
  baldric.db         # SQLite WAL: events, timers, outbox, runs, kv, topic_fts (FTS5), ledger_items,
                     #   ledger_history, conversation_watermarks, project_state, chat_routes,
                     #   telegram_threads, mail_cache, mail_fts (FTS5), run_token_usage
  .locks/            # cooperative flock locks (single writer per file/role)
  PREFERENCES.md     # <=50 lines, always loaded (#direct rules & env facts)
  INDEX.md           # 1-line-per-file topic index synced to SQLite topic_fts
  LEDGER.md          # human-readable snapshot of prioritized active/waiting/snoozed action items
  topics/<name>.md   # current-state domain notes (<=150 lines, updated in place)
  tasks/<slug>.md    # YAML frontmatter (incl. thread_id, conversation_id) + goal + checklist + progress
  inbox/             # downloaded Discord/Telegram photo/document attachments
  queue/             # drop-in *.json / *.md / *.txt triggers (moved to queue/processed/)
  ingest/            # drop-in structured candidate *.json files (moved to ingest/processed/)
  models/            # optional local GGUF model (default: Qwen3.5-4B-Q4_K_M.gguf)
  reports/           # auto-refreshed offline HTML dashboard (usage.html)
  artifacts/         # generated reports, PDFs, and rendered plots/diagrams
  templates/         # Pandoc YAML metadata (Inter/XeLaTeX) & e-reader CSS
  logs/              # local daemon/helper logs
  reported.md        # rolling log of recent outbox messages (prevents repetition)
  BRIEF.md           # latest chief-of-staff brief
  archive/           # closed tasks archived by Dreamer
```

## Credential & Sandbox Isolation
- **Telegram token:** Never stored in `~/.baldric/`. Resolved in order: `BALDRIC_BOT_TOKEN` / `BALDRIC_TELEGRAM_BOT_TOKEN` env → macOS Keychain (`baldric-bot-token`) → `~/.config/baldric/bot_token`.
- **Discord bot token (optional):** Never stored in `~/.baldric/`. Resolved in order: `BALDRIC_DISCORD_BOT_TOKEN` / `BALDRIC_DISCORD_TOKEN` env → macOS Keychain (`baldric-discord-token`) → `~/.config/baldric/discord_bot_token`. Enforces `discord_allowed_guild_id` + `discord_allowed_user_id`.
- **Dual-surface chat routing (`route.rs`, `discord.rs`, `chat_routes`):** Discord (`dc:<snowflake>`, preferred for multi-space channels/threads & emoji reactions) and Telegram (`tg:<tid>`, streamlined Threaded Mode option) share one normalized ingress/command/patch-through pipeline and `outbox.channel` dispatcher. Discord runs on a lightweight synchronous `tungstenite` (`native-tls`) Gateway thread (no `tokio`), supports Forum/Text Space → child Thread topic/repo inheritance, emoji reactions (`baldric react`, auto-`👀` on dispatch), `/rename` & `baldric thread rename`, Discord approval button Components, and reconnect REST catch-up.
- **iCloud Mail (optional):** Strictly read-only IMAP (`EXAMINE` + `BODY.PEEK[]`, zero SMTP); app-specific password resolved from `BALDRIC_ICLOUD_IMAP_PASSWORD` env → Keychain (`baldric-icloud-imap`) → `~/.config/baldric/icloud_imap_password`.
- **OpenCode Go (optional):** API key never stored in `~/.baldric/`. Resolved from `BALDRIC_OPENCODE_API_KEY` / `OPENCODE_API_KEY` env → Keychain (`baldric-opencode-api-key`) → `~/.config/baldric/opencode_api_key`.
- **Gmail / Google Calendar (optional):** Strictly read-only Antigravity plugin commands (`gmail readonly`, `gcalendar readonly`).
