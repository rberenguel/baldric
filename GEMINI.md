# baldric Workspace Rules & Core Invariants

This repository implements **baldric**, a local-first, file-backed always-on autonomous agent harness for Antigravity.

## Core Invariants (Always Enforce)
1. **State lives on disk, not in context:** All durable state lives in `~/.baldric/` (`PREFERENCES.md`, `INDEX.md`, `LEDGER.md`, `topics/*.md`, `tasks/*.md`, `reported.md`, `BRIEF.md`, `baldric.db`). Every run starts by reading `PREFERENCES.md` + only the surfaced context it needs, and writes clean handoff state before exiting.
2. **Two-tier memory index:** Keep `PREFERENCES.md` under 50 lines. Store domain knowledge in `topics/<name>.md` (capped at 150 lines, updated in place — never append-only) indexed 1-line-per-file in `INDEX.md` (`path | description: ... | entities: ...`). Use `/Users/ruben/code/baldric/bin/baldric topic search "<query>"` or `rg` to surface only the top 3–5 relevant pointers before reading full files.
3. **Action Ledger & provenance:** Record user action items and follow-ups in the Action Ledger via `/Users/ruben/code/baldric/bin/baldric ledger add|update` (which tracks every state/priority transition in `ledger_history` and renders `LEDGER.md`). Tag explicit user instructions with `#direct` and dated observations with `#time:YYYY-MM-DD` (plus a source pointer `(src: ...)`). `#direct` always overrides older inferred notes; re-verify stale `#time:` facts on mutable state before trusting them.
4. **Verify before done:** Never mark a task `done` until verification checkboxes pass and expected artifacts exist.
5. **Single writer & locking:** Always mutate `topics/*.md`, `tasks/*.md`, and ledger state through `/Users/ruben/code/baldric/bin/baldric` (which acquires cooperative `flock` locks in `~/.baldric/.locks/`) so Dreaming never races with active Workers.
6. **Start quiet & credential isolation:** Never read or emit Telegram tokens or secrets (tokens live in env / macOS Keychain / `~/.config/baldric/bot_token`, outside `~/.baldric/`). Communicate with the user exclusively via `/Users/ruben/code/baldric/bin/baldric send ...`.
7. **Smart model routing:** Keep Intake, Ingestion, Daily Brief, and routine tasks on cheap tiers (`flash` / `flash_lite`). Only dispatch `complexity: complex` (`pro` / Neon Medium or High) when the work genuinely needs deep reasoning, complex coding, or high-stakes judgment.

## Role & Utility Skills (`.agents/skills/`)
- Intake triage: `.agents/skills/baldric-intake/SKILL.md`
- Periodic ingestion & ledger sync: `.agents/skills/baldric-ingest/SKILL.md`
- Daily chief-of-staff brief: `.agents/skills/baldric-brief/SKILL.md`
- Weekly project & memory review: `.agents/skills/baldric-review/SKILL.md`
- Task execution: `.agents/skills/baldric-worker/SKILL.md`
- Two-pass consolidation / dreaming: `.agents/skills/baldric-dreamer/SKILL.md`
- Deterministic diagrams & plots: `.agents/skills/baldric-diagrams/SKILL.md`
- Socratic tutoring: `.agents/skills/socratic-tutor/SKILL.md`
