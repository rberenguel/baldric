<div align="center">
<img src="baldric.png" alt="baldric" width="200">

# Baldric

_I have a cunning plan_

</div>

Local-first, file-backed always-on personal chief-of-staff & autonomous agent harness for **Antigravity**, written in native **Rust** ([rust/](rust/)).

- **Switchboard Overseer + Isolated Workers (Discord & Telegram):** One thin, prompt-cached **Overseer** stays in the loop across all **Discord** spaces/threads (preferred for structured multi-space channels and lightweight emoji reactions) and **Telegram** threads (a streamlined single-chat option), dispatching real work (lookups, reports, diagrams, coding) to isolated **Workers** patched directly into their threads and **Repo Agents** running inside target repository workspaces.
- **0-Token Subworker Watchdog:** Monitors active Workers and Repo Agents via `GetConversation` + `transcript.jsonl` liveness and alerts you immediately if a subworker stalls on a permission prompt, goes idle without reporting, or times out.
- **Action Ledger, Briefs, Daily Scout & Two-Pass Dreaming:** SQLite WAL + FTS5 memory (`~/.baldric/`), hourly ingestion (with optional Apple Silicon `Qwen3.5-4B` Tier-0.5 local pre-filter), crisp Daily Briefs, daily proactive **Scout** (`Neon Medium` sparks to Discord with `👍`/`👎` feedback buttons), Sunday Weekly Reviews, optional **OpenCode Go** (`kimi-k3.1-pro` / `glm-5.3`) deep-reading & RSS feed pre-filter side-channel, and deterministic `gnuplot`/SVG/Graphviz diagram rendering.

See **[ARCHITECTURE.md](ARCHITECTURE.md)** for the system diagram, switchboard & patch-through flow, watchdog mechanics, Tier-0.5 local LLM setup, and `~/.baldric/` state layout.

## Quick Start (Fresh Antigravity Install)

All 9 agent skills live in [.agents/skills/](.agents/skills/) (`baldric-intake`, `baldric-ingest`, `baldric-brief`, `baldric-review`, `baldric-scout`, `baldric-worker`, `baldric-dreamer`, `baldric-diagrams`, `socratic-tutor`) and are auto-discovered by Antigravity when this repository is opened as a workspace.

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

3. **Connect a chat surface — Discord (recommended for channels/threads) and/or Telegram (streamlined option):**
   - For **Discord** multi-space channels/threads and emoji reactions, follow **[Discord Multi-Space Surface](#discord-multi-space-surface-recommended-for-channels--threads)** below.
   - For **Telegram** (streamlined single-chat Threaded Mode): create a bot via `@BotFather`, enable **Threaded Mode** (+ **Sidebar Mode**) in the `@BotFather` Mini App → Bot Settings, and store the token outside `~/.baldric/`:
     ```bash
     security add-generic-password -U -a "$USER" -s baldric-bot-token -w
     ```
     *(Resolution order: `BALDRIC_BOT_TOKEN` env → macOS Keychain `baldric-bot-token` → `~/.config/baldric/bot_token`.)*

4. **Initialize state & (if using Telegram) detect your chat ID** (send one message to your Telegram bot first):
   ```bash
   ./bin/baldric init
   ./bin/baldric telegram-detect-chat --save
   ```

5. **Seed default recurring schedules** (`periodic-ingest`, `daily-brief`, `daily-scout`, `weekly-review`, `nightly-dreamer`):
   ```bash
   ./bin/baldric schedules-init
   ```

6. **Run live or enable the Antigravity Sidecar:**
   - Direct terminal test:
     ```bash
     ./bin/baldricd --verbose
     ```
   - Antigravity Sidecar: copy [sidecars/baldricd.sidecar.json](sidecars/baldricd.sidecar.json) to `~/.gemini/config/sidecars/baldricd/sidecar.json` (adjusting paths to your clone and `$HOME`), then enable **Baldric Always-On Router (`baldricd`)** in the Antigravity Automations dashboard.

## Discord Multi-Space Surface (Recommended for Channels & Threads)

A private Discord server is slightly preferred when you want structured multi-space organization (`Category → Forum/Text Channel (Space) → Thread`) and low-noise emoji reactions, while Telegram remains a streamlined option. Both surfaces can run independently or side by side, sharing the same `baldric.db`, Action Ledger, `topics/*.md`, Overseer, Workers, and Dreamer.

1. **Create a private server & enable Developer Mode:**
   - Create a private Discord server with **Forum channels** for topic spaces (e.g. `#baldric-updates`, `#home`, `#interests`) and **Forum or Text channels** for repos.
   - In Discord **Settings → Advanced**, turn **ON Developer Mode** so you can right-click to copy your Server ID, User ID, and Channel IDs.

2. **Create a private Discord Bot (watch out for the Installation tab gotchas!):**
   - Go to [Discord Developer Portal](https://discord.com/developers/applications) → **New Application**.
   - **Installation tab (do this BEFORE making the bot private!):**
     - Under **Installation Contexts**, keep **Guild Install** checked (uncheck **User Install**).
     - Under **Install Link**, change the dropdown from *Discord Provided Link* to **None**, then click **Save Changes**. *(Otherwise Discord blocks toggling Public Bot OFF with "Private application cannot have a default authorization link", and unchecking Guild Install causes "installation type not supported for this application".)*
   - **Bot tab:**
     - Toggle **Public Bot** **OFF**.
     - Toggle **Message Content Intent** **ON** (required to read normal channel/thread messages; free and instant for private bots in <100 servers).
     - Click **Reset Token** and copy the bot token, then **Save Changes**.
   - **OAuth2 → URL Generator:**
     - Select scope **`bot`** and **Integration Type: Guild Install**.
     - Select permissions: *View Channels*, *Send Messages*, *Send Messages in Threads*, *Create Public Threads*, *Manage Threads*, *Embed Links*, *Attach Files*, *Read Message History*.
     - Open the generated URL and invite the bot to your private server.

3. **Store the bot token outside `~/.baldric/`:**
   - macOS Keychain (recommended):
     ```bash
     security add-generic-password -U -a "$USER" -s baldric-discord-token -w
     ```
   - Or plaintext file (chmod `600`): `~/.config/baldric/discord_bot_token` (or env `BALDRIC_DISCORD_BOT_TOKEN`).

4. **Enable in `~/.baldric/config.json` & restart `baldricd`:**
   ```json
   "discord_enabled": true,
   "discord_allowed_guild_id": "<SERVER_ID>",
   "discord_allowed_user_id": "<YOUR_USER_ID>",
   "discord_default_channel_id": "<OPTIONAL_DEFAULT_CHANNEL_ID>",
   "brief_targets": ["telegram"]
   ```
   Verify with `./bin/baldric status --json` (`"discord_configured": true`), then restart the `baldricd` sidecar.

5. **Bind Spaces, Threads & Emoji Reactions:**
   - Inside any Discord Forum/Text channel, run `/bind <topic|repo>` (0 tokens). Every new Thread created in that channel automatically inherits its `topic_slug` or `repo_name`, keeping per-thread Worker context small while Nightly Dreamer consolidates durable knowledge into `topics/<slug>.md`.
   - Use `/thread <name>` to open a thread, `/rename <new title>` (or `baldric thread rename dc:<id> "<title>"`) to rename it, and Approve/Reject buttons directly in Discord.
   - **Emoji reactions:** `baldricd` automatically reacts with `👀` when dispatching a Worker or Repo Agent on Discord (skipping noisy "Sent to..." acks), and the Overseer uses `baldric react --thread dc:<id> <emoji>` (e.g. `👍`) for lightweight acknowledgements.

## Chat Commands (Discord & Telegram)

Slash and text commands are routed through the same unified pipeline on both Discord and Telegram:

- **Chief of Staff (Tier-0 = 0 LLM tokens unless noted):**
  - `/brief` / `/brief-now` — cached daily brief (0 tokens) / generate fresh brief
  - `/scout` — run a proactive `Neon Medium` Scout pass (posts 0–2 sparks + max 1 `🧭 Taste Check` calibration/day to Discord `#sparks` with `👍`/`👎` buttons)
  - `/review` — lightweight weekly project, stale-leftover (>14d), & memory review
  - `/ledger` — prioritized open/waiting action items
  - `/done <L-001>` / `/dismiss <L-001>` / `/snooze <L-001> <2h|1d>` / `/p0..p3 <L-001>` — update ledger items (0 tokens)
  - `/projects` / `/tasks` / `/status` — tracked repos, active tasks, & daemon/memory health (0 tokens)
  - `/usage [today|7d|30d|all|html]` — exact token usage & cache-hit stats (live local dashboard at `http://127.0.0.1:9000`, 0 tokens)
  - `/ingest` / `/dream` — trigger an ingestion or memory consolidation pass
- **Threads, Switchboard & Cross-Repo Delegation:**
  - `/threads` — list bound Discord/Telegram spaces, threads & patched workers (0 tokens)
  - `/thread <repo|topic:slug|name>` — create a Discord thread or Telegram topic (auto-binds repo if tracked, else `topics/<slug>.md`)
  - `/bind <repo|topic:slug|name> [--new]` / `/unbind` — bind or unbind current space/thread (0 tokens; new threads in a repo Space route to the Overseer first to start a fresh conversation by default or smart-bind to an existing one)
  - `/rename <new title>` — rename the current Discord thread or Telegram topic (0 tokens)
  - `/repo <name> [--new] <ask>` — delegate an instruction directly to another repo's workspace
  - `/reset [overseer]` — detach an active worker, reset a repo thread's conversation, or reset the Overseer (0 tokens)
  - `@overseer <msg>` — bypass a patched worker/repo thread to speak directly to the Overseer
  - `/medium <ask>` / `/high <ask>` — dispatch directly to a Neon Medium or Neon High worker
  - `/approve <slug>` / `/reject <slug>` (or inline buttons) — resolve blocked tasks

## Optional: OpenCode Go Deep Reading & Feed Pre-Filter

Disabled by default (`opencode_enabled: false`). Store your API key in Keychain (`baldric-opencode-api-key`) and enable in `~/.baldric/config.json` to offload heavy local-fetched reading and RSS/Atom filtering without mixing brains in the core Gemini loop (see [ARCHITECTURE.md](ARCHITECTURE.md)):

```bash
./bin/baldric digest <url|pdf|file|-> [--focus "..."] [--out note.md]   # kimi-k3.1-pro
./bin/baldric feed add "<name>" "<rss-or-atom-url>" && ./bin/baldric feed sync  # glm-5.3 -> Scout
```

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
