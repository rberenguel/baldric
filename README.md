<div align="center">
<img src="baldric.png" alt="baldric" width="200">

# Baldric

_I have a cunning plan_

</div>

Local-first, file-backed always-on personal chief-of-staff & autonomous agent harness for **Antigravity**, closely following Anthropic's [Building always-on agents](https://claude.com/resources/articles/building-always-on-agents) architecture:
- Anthropic's five always-on primitives (**Event Inbox**, **Timers**, **Memory**, **Permissions**, **Outbox**),
- A **Chief-of-Staff Action Ledger** (`ledger_items` + `ledger_history` provenance & state-change audit trail + synced `LEDGER.md`),
- **Pluggable Periodic Ingestion** (Tier-0 deterministic sync at 0 tokens → optional **Tier-0.5 local LLM pre-filter & claim extractor** via `llama.cpp` + `Qwen3.5-4B` on Apple Silicon Metal → cheap cloud `flash` extraction only for kept items) + **Daily Brief** generation,
- Two-tier FTS5 memory retrieval and coherent two-pass dreaming, and
- Cost-aware multi-tier model routing (`Tier 0` deterministic zero-token commands → `Tier 0.5` local `Qwen3.5-4B` noise gate & transcript claim scan → `Tier 1` `flash_lite` / `flash` → `Tier 2` `gemini-4-neon-medium` / `gemini-4-neon-high` only for complex or escalated tasks).

Native **Rust** binaries ([rust/](rust/), bundled SQLite + FTS5, ~14 MB RSS idle).

## Architecture

```text
Telegram (Threaded Mode) / queue/ / ingest/ / Timers
          │
          ▼
   baldricd (Sidecar Daemon)  ──── Tier-0 zero-token (/brief, /ledger, /done, /snooze, /p0..p3,
     │                                                /projects, /threads, /thread, /bind, /tasks, /status)
     ├─ Event Inbox (SQLite WAL, dedup, debounce batching)
     ├─ Action Ledger + History (ledger_items, ledger_history, LEDGER.md)
     ├─ Telegram Thread Bindings (telegram_threads -> repo workspace / conversation_id)
     ├─ Timers (follow-ups + 5-field cron schedules w/ IANA TZ)
     ├─ Single-Active-Worker Dispatcher (agentapi new-conversation / send-message --as-user / CreateConversation)
     │    ├─ Intake (fresh `flash` run + PREFERENCES.md + top-5 FTS5 topic pointers;
     │    │          single Chief-of-Staff voice on Telegram, handles `worker_report` outcomes & approvals)
     │    ├─ Ingest (Tier-0 deterministic sync -> optional Tier-0.5 local Qwen3.5-4B pre-filter & claim scan
     │    │          -> cheap `flash` dedup & prioritization into Ledger)
     │    ├─ Daily Brief (`flash` synthesis of prioritized Ledger + history -> BRIEF.md + Telegram)
     │    ├─ Worker (isolated task run; `flash_lite` / `flash` / Neon by complexity;
     │    │          resumable via conversation_id; reports outcomes & approvals back to Intake via `baldric report`)
     │    ├─ Repo Worker (cross-repo delegation into target project's Antigravity workspace;
     │    │               harvests final transcript reply on RUN_STATE_IDLE -> Intake -> Telegram thread)
     │    └─ Dreamer (strictly serialized when 0 workers active; 2-pass delta -> in-place merge)
     └─ Outbox Dispatcher (Keychain/env token isolation; Markdown->HTML; 4000-char chunking; thread routing;
                           sendDocument file attachments via `baldric send --file`; rate-limiting; updates reported.md)
```

## State Layout (`~/.baldric/`, override via `BALDRIC_HOME`)

```text
~/.baldric/
  config.json        # chat ID, model tiers, schedules, debounce, rate limits (token never stored here)
  baldric.db         # SQLite WAL: events, timers, outbox, runs, kv, topic_fts (FTS5), ledger_items,
                     #             ledger_history, project_state, telegram_threads, mail_cache (FTS5)
  .locks/            # cooperative flock locks (single writer per file/role)
  PREFERENCES.md     # <50 lines, always loaded (#direct rules & env facts)
  INDEX.md           # 1-line-per-file topic index synced to SQLite FTS5
  LEDGER.md          # human-readable snapshot of prioritized active/waiting/snoozed action items
  topics/<name>.md   # current-state domain notes (<=150 lines, updated in place)
  tasks/<slug>.md    # YAML frontmatter + goal + verification checklist + progress
  queue/             # drop-in *.json / *.md triggers (ingested -> queue/processed/)
  ingest/            # drop-in structured candidate *.json files from future surface collectors
  reported.md        # rolling log of recent outbox messages (prevents repetition)
  BRIEF.md           # latest chief-of-staff brief
  archive/           # closed tasks archived by Dreamer
```

## Quick Start (Fresh Antigravity Install)

All agent skills live in [.agents/skills/](.agents/skills/) (`baldric-intake`, `baldric-ingest`, `baldric-brief`, `baldric-review`, `baldric-worker`, `baldric-dreamer`, `baldric-diagrams`, `socratic-tutor`) and are auto-discovered by Antigravity when the repo is opened as a workspace.

1. **Prerequisites:**
   - Rust toolchain (`cargo`, MSRV 1.87+)
   - Optional local tools (Homebrew on macOS):
     ```bash
     brew install gnuplot librsvg graphviz pandoc llama.cpp
     ```
     *(Needed only if you want `baldric render`, Pandoc PDF reports, or the Tier-0.5 local `Qwen3.5-4B` pre-filter.)*

2. **Build the native Rust release binaries:**
   ```bash
   cd rust && cargo build --release
   ```

3. **Create a Telegram bot & store its token in macOS Keychain:**
   - Create a bot via `@BotFather` (and optionally enable **Threaded Mode** + **Sidebar Mode** in the `@BotFather` Mini App → Bot Settings).
   - Store the token outside `~/.baldric/`:
     ```bash
     security add-generic-password -U -a "$USER" -s baldric-bot-token -w
     ```
     *(Resolution order: `BALDRIC_BOT_TOKEN` env → macOS Keychain `baldric-bot-token` → `~/.config/baldric/bot_token`.)*

4. **Initialize state & detect your Telegram chat ID** (send one message to your bot first):
   ```bash
   ./bin/baldric init
   ./bin/baldric telegram-detect-chat --save
   ```
   Or set it explicitly:
   ```bash
   ./bin/baldric init --chat-id <YOUR_TELEGRAM_CHAT_ID>
   ```

5. **Seed default recurring schedules** (`periodic-ingest`, `daily-brief`, `weekly-review`, `nightly-dreamer`):
   ```bash
   ./bin/baldric schedules-init
   ```

6. **Install the Antigravity Sidecar (or run directly in a terminal):**
   - Terminal test:
     ```bash
     ./bin/baldricd --verbose
     ```
   - Antigravity Sidecar: copy [sidecars/baldricd.sidecar.json](sidecars/baldricd.sidecar.json) to `~/.gemini/config/sidecars/baldricd/sidecar.json` (replacing paths with your local clone path and `$HOME`), then enable **Baldric Always-On Router (`baldricd`)** in the Antigravity Automations dashboard. `baldricd` drives all recurring ingest, brief, weekly review, and dreamer schedules internally.
   - *(Optional)* Enable Antigravity's `gmail` and `gcalendar` plugins (read-only access) if you want inbox & calendar ingestion.

## Telegram Commands (Tier-0 = 0 LLM tokens)

- `/brief` — returns cached `BRIEF.md` immediately
- `/brief-now` — triggers a fresh chief-of-staff brief now (`flash`)
- `/review` — triggers a lightweight weekly review of fun projects, stale leftovers (>14d), and memory checks
- `/ledger` — shows prioritized open/waiting action items (`L-001`, ...)
- `/done <L-001> [note]` / `/dismiss <L-001> [note]` — close a ledger item + record audit history
- `/snooze <L-001> <2h|1d|3d> [reason]` — snooze until later (auto-reopens on expiry)
- `/p0 <L-001>` .. `/p3 <L-001>` — reprioritize + record audit history
- `/projects` — active `~/code` projects & recent Antigravity threads (0 tokens)
- `/threads` — list bound Telegram threads (0 tokens)
- `/thread <repo|topic:slug|name>` — create a Telegram Threaded Mode topic (binds to repo if tracked, else binds to `topics/<slug>.md`)
- `/bind <repo|topic:slug|name>` / `/unbind` — bind or unbind the current Telegram thread (0 tokens)
- `/repo <name> [--new] <ask>` — delegate an instruction directly to another repo's Antigravity workspace
- `/tasks` — lists active tasks with status and complexity
- `/status` — daemon, ledger, inbox/outbox/run/timer counts + memory health
- `/ingest` — run an immediate ingestion & prioritization pass
- `/dream` — queue a serialized consolidation pass
- `/approve <slug> [note]` / `/reject <slug> [note]` (or tap inline buttons) — resume a blocked task

## Telegram Threaded Mode & Cross-Repo Delegation

When **Threaded Mode** (and optionally **Sidebar Mode**) is enabled for your bot in `@BotFather`:

- **Thread-aware replies:** Every Tier-0 command, Intake reply (`baldric send --thread <id>`), and file attachment (`baldric send --thread <id> --file ...`) stays inside the thread you messaged from.
- **Dedicated repo threads:** Run `/thread tsuba` (or `/bind tsuba` inside an existing Telegram topic) to bind a thread to a tracked repository's Antigravity workspace (`project_id` + latest `conversation_id`).
  - Plain messages in a repo-bound thread auto-route directly to that repo's Antigravity conversation (`agentapi send-message --as-user` or `ConversationService/CreateConversation` with `projectId`).
  - When the repo agent finishes (`RUN_STATE_IDLE`), `baldricd` harvests its final reply from `transcript.jsonl` and routes a `worker_report` back through Intake, which replies concisely inside the exact Telegram thread.
- **Dedicated topic threads:** Run `/thread home` or `/thread ideas` (or `/bind home` inside an existing topic) to bind a thread to a memory file (`topics/<slug>.md`).
  - Every message in a topic-bound thread automatically preloads that topic into Intake, and nightly Dreaming distills durable facts from those messages (plus `ledger_history` and `project_state` deltas) into `topics/<slug>.md`.
- **One-off delegation from any thread:** Run `/repo <name> [--new] <ask>` (or ask Baldric naturally, e.g. *"check why tests fail in tsuba"*), and Intake delegates via `baldric repo-dispatch`.

## Deterministic Diagrams & Plots (`baldric render`)

For technical explanations on Telegram or crisp vector figures inside Pandoc/XeLaTeX PDF reports (without generative image models), Baldric wraps local `gnuplot`, `rsvg-convert` (SVG), and Graphviz `dot` with a unified `Inter` + `ForestGreen` house style:

```bash
./bin/baldric render gnuplot plot.gp --out ~/.baldric/artifacts/plot.png   # or .pdf / .svg
./bin/baldric render svg diagram.svg --out ~/.baldric/artifacts/diag.png   # or .pdf
./bin/baldric render dot graph.dot --out ~/.baldric/artifacts/graph.png    # or .pdf / .svg
```

## Tier-0.5 Local Pre-Filter & Transcript Claim Extraction (`llama.cpp` + `Qwen3.5-4B`)

Between Tier-0 deterministic ingestion and cloud `flash` triage, Baldric supports an optional **Tier-0.5 local LLM pass** ([local_llm.rs](rust/src/local_llm.rs)) backed by Apple Silicon Metal (`llama-server` + `Qwen3.5-4B-Q4_K_M.gguf`, ~2.6 GiB on disk):

- **Zero idle RAM on 16 GB machines:** If `llama-server` is already running on `local_llm_url` (`127.0.0.1:8089`), Baldric reuses it. Otherwise, when `local_llm_autostart` is enabled and new candidates exist, it spawns an ephemeral `llama-server` (`--reasoning off -ngl 99 -fa on -ctk q8_0 -ctv q8_0 -c 8192`), classifies the batch in a single strict-JSON request, and terminates the server cleanly so **0 MB of RAM is held between hourly runs**.
- **Wider Antigravity transcript coverage for 0 cloud tokens:** Cloud `flash` only receives a small recent tail of changed Antigravity transcripts to keep cloud token costs low. With Tier-0.5 enabled, `ConversationTailSource` feeds **all unseen user turns** (up to 40 turns / ~4.5 KB) plus the **last 2 assistant replies** to local `Qwen3.5-4B`, which scans mid-conversation side-thoughts and deferred wishes (`"we should also..."`, `"remind me later..."`) and extracts concise 1-line `local_extracted_claims`.
  - If Qwen finds **zero open claims** (high-confidence `ignore` and no safety keywords), Baldric drops the noise, commits the conversation watermark immediately, and spends **0 cloud tokens**.
  - If Qwen finds **1+ open claims** (or is uncertain), Baldric strips the bulky local-only transcript window, attaches `local_extracted_claims`, and hands the compact item to cloud `flash` to deduplicate against `LEDGER.md` and prioritize.
- **Conservative fail-open guardrails:**
  - Never drops any candidate with medium/low confidence, non-empty `claims`, omitted `source_ref`, or safety keywords (`remind`, `next week`, `todo`, `follow up`, `invoice`, `Rechnung`, `overdue`, `urgent`, etc.).
  - If `llama-server` or the GGUF model isn't installed, fails to start, or errors, Baldric fails open silently and falls back to cloud `flash` using the compact transcript tail.

Enable in `~/.baldric/config.json`:
```json
"local_prefilter_enabled": true,
"local_llm_url": "http://127.0.0.1:8089",
"local_llm_bin": "/opt/homebrew/bin/llama-server",
"local_llm_model_path": "~/.baldric/models/Qwen3.5-4B-Q4_K_M.gguf",
"local_llm_autostart": true
```

## Building & Running Tests

```bash
# Build native Rust release binaries (used by bin/baldric and bin/baldricd)
cd rust && cargo build --release

# Rust unit + E2E parity tests + Clippy
cd rust && cargo test && cargo clippy --all-targets -- -D warnings
```
