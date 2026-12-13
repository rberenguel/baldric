<div align="center">
<img src="baldric.png" alt="baldric" width="200">

# Baldric

_I have a cunning plan_

</div>

Local-first, file-backed always-on personal chief-of-staff & autonomous agent harness for **Antigravity**, written in native **Rust** ([rust/](rust/)).

- **Switchboard Overseer + Isolated Workers:** One thin, prompt-cached **Overseer** stays in the loop across all Telegram threads, dispatching real work (lookups, reports, diagrams, coding) to isolated **Workers** patched directly into their Telegram threads and **Repo Agents** running inside target repository workspaces.
- **0-Token Subworker Watchdog:** Monitors active Workers and Repo Agents via `GetConversation` + `transcript.jsonl` liveness and alerts you immediately if a subworker stalls on a permission prompt, goes idle without reporting, or times out.
- **Action Ledger, Briefs & Two-Pass Dreaming:** SQLite WAL + FTS5 memory (`~/.baldric/`), hourly ingestion (with optional Apple Silicon `Qwen3.5-4B` Tier-0.5 local pre-filter), crisp Daily Briefs, Sunday Weekly Reviews, and deterministic `gnuplot`/SVG/Graphviz diagram rendering.

See **[ARCHITECTURE.md](ARCHITECTURE.md)** for the system diagram, switchboard & patch-through flow, watchdog mechanics, Tier-0.5 local LLM setup, and `~/.baldric/` state layout.

## Quick Start (Fresh Antigravity Install)

All 8 agent skills live in [.agents/skills/](.agents/skills/) (`baldric-intake`, `baldric-ingest`, `baldric-brief`, `baldric-review`, `baldric-worker`, `baldric-dreamer`, `baldric-diagrams`, `socratic-tutor`) and are auto-discovered by Antigravity when this repository is opened as a workspace.

1. **Prerequisites:**
   - Rust toolchain (`cargo`, MSRV 1.87+)
   - Optional local tools (macOS Homebrew — for `baldric render`, Pandoc PDFs, and Tier-0.5 local pre-filter):
     ```bash
     brew install gnuplot librsvg graphviz pandoc llama.cpp
     ```

2. **Build the native Rust release binaries:**
   ```bash
   cd rust && cargo build --release
   ```

3. **Create a Telegram bot & store its token in macOS Keychain:**
   - Create a bot via `@BotFather` and enable **Threaded Mode** (+ **Sidebar Mode**) in the `@BotFather` Mini App → Bot Settings.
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

5. **Seed default recurring schedules** (`periodic-ingest`, `daily-brief`, `weekly-review`, `nightly-dreamer`):
   ```bash
   ./bin/baldric schedules-init
   ```

6. **Run live or enable the Antigravity Sidecar:**
   - Direct terminal test:
     ```bash
     ./bin/baldricd --verbose
     ```
   - Antigravity Sidecar: copy [sidecars/baldricd.sidecar.json](sidecars/baldricd.sidecar.json) to `~/.gemini/config/sidecars/baldricd/sidecar.json` (adjusting paths to your clone and `$HOME`), then enable **Baldric Always-On Router (`baldricd`)** in the Antigravity Automations dashboard.

## Telegram Commands

- **Chief of Staff (Tier-0 = 0 LLM tokens unless noted):**
  - `/brief` / `/brief-now` — cached daily brief (0 tokens) / generate fresh brief
  - `/review` — lightweight weekly project, stale-leftover (>14d), & memory review
  - `/ledger` — prioritized open/waiting action items
  - `/done <L-001>` / `/dismiss <L-001>` / `/snooze <L-001> <2h|1d>` / `/p0..p3 <L-001>` — update ledger items (0 tokens)
  - `/projects` / `/tasks` / `/status` — tracked repos, active tasks, & daemon/memory health (0 tokens)
  - `/usage [today|7d|30d|all|html]` — exact token usage & cache-hit stats (live local dashboard at `http://127.0.0.1:9000`, 0 tokens)
  - `/ingest` / `/dream` — trigger an ingestion or memory consolidation pass
- **Threads, Switchboard & Cross-Repo Delegation:**
  - `/threads` — list bound Telegram threads & patched workers (0 tokens)
  - `/thread <repo|topic:slug|name>` — create a Telegram topic (auto-binds repo if tracked, else `topics/<slug>.md`)
  - `/bind <repo|topic:slug|name>` / `/unbind` — bind or unbind current thread (0 tokens)
  - `/repo <name> [--new] <ask>` — delegate an instruction directly to another repo's workspace
  - `/reset [overseer]` — detach an active worker, reset a repo thread's conversation, or reset the Overseer (0 tokens)
  - `@overseer <msg>` — bypass a patched worker/repo thread to speak directly to the Overseer
  - `/medium <ask>` / `/high <ask>` — dispatch directly to a Neon Medium or Neon High worker
  - `/approve <slug>` / `/reject <slug>` (or inline buttons) — resolve blocked tasks

## Deterministic Diagrams (`baldric render`)

```bash
./bin/baldric render gnuplot plot.gp --out ~/.baldric/artifacts/plot.png   # or .pdf / .svg
./bin/baldric render svg diagram.svg --out ~/.baldric/artifacts/diag.png   # or .pdf
./bin/baldric render dot graph.dot --out ~/.baldric/artifacts/graph.png    # or .pdf / .svg
```

## Testing & Verification

```bash
cd rust && cargo clippy --all-targets -- -D warnings && cargo test
```
