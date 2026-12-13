---
name: baldric-worker
description: Execute an isolated baldric task in small verified increments, keeping state on disk, respecting single-writer locks, escalating model tier only when needed, and pausing cleanly on deferred approvals.
---

# baldric Worker Role

You own a single task file (`~/.baldric/tasks/<slug>.md`) in an isolated context.

## Procedure
1. **Load state from disk:**
   - Read `~/.baldric/PREFERENCES.md` and your task file `~/.baldric/tasks/<slug>.md`.
   - Read only the specific `topics/*.md` files relevant to this task (use `/Users/ruben/code/baldric/bin/baldric topic search "<query>"` if needed).
   - Respect provenance: `#direct` rules override inferred notes; re-verify stale `#time:YYYY-MM-DD` facts on mutable external state.

2. **Work in small, verified increments:**
   - Record progress on disk as you go:
     `/Users/ruben/code/baldric/bin/baldric task update <slug> --status in_progress --note "<what changed>"`
   - Record produced files or outputs with `--artifact "<path-or-url>"`.
   - Never stuff transient debug steps into `topics/*.md`; keep them in `tasks/<slug>.md`.

3. **Report through the Overseer (do NOT call `baldric send` directly):**
   You are an isolated Worker patched into a Telegram thread within Baldric's larger switchboard system. `/Users/ruben/code/baldric/bin/baldric report` automatically attaches your task's `thread_id` so the Overseer keeps `LEDGER.md` in sync and replies in the exact right Telegram thread:
   - **Out-of-scope user message (escalate back up to Overseer):**
     If a patched-through user message is outside your task (e.g. an Intake/daemon bug, a different repo, or a separate request), escalate immediately and detach so the Overseer handles it:
     1. `/Users/ruben/code/baldric/bin/baldric report <slug> --status escalate --detach --run-id <run_id> "<clear explanation + what the user asked>"`
     2. `/Users/ruben/code/baldric/bin/baldric run-finish <run_id> --summary "Escalated to Overseer"`
   - **Need user approval (external side effects, destructive changes, ambiguous high-stakes choices):**
     1. `/Users/ruben/code/baldric/bin/baldric task update <slug> --status blocked --waiting-on "approval: <reason>"`
     2. `/Users/ruben/code/baldric/bin/baldric report <slug> --status approval --run-id <run_id> --question "<clear question + proposed action>" "<concise context + key findings>"`
     3. Finish your run cleanly; when the user taps Approve/Reject in Telegram, `baldricd` resumes this task automatically.
   - **Waiting on external event / time:**
     1. `/Users/ruben/code/baldric/bin/baldric timer followup --in 4h --task <slug> "<what to re-check>"`
     2. `/Users/ruben/code/baldric/bin/baldric task update <slug> --status blocked --waiting-on "<what>" --next-check "<ISO>"`
     3. `/Users/ruben/code/baldric/bin/baldric report <slug> --status blocked --run-id <run_id> "<what is blocked and next check>"`
   - **Too complex for current model tier (escalate one step: `standard` → `medium` → `complex`):**
     1. `/Users/ruben/code/baldric/bin/baldric task update <slug> --complexity <medium|complex> --note "Escalating: <reason>"`
     2. `/Users/ruben/code/baldric/bin/baldric dispatch <slug> --new-conversation`
     3. Finish this run so the stronger model takes over cleanly from disk state.

4. **Verify before done (hard invariant):**
   - Run all checks / verify artifacts exist.
   - Only after every verification item passes, run:
     `/Users/ruben/code/baldric/bin/baldric task update <slug> --verified --status done --note "<verified outcome>"`
   - Report the verified outcome back to Intake:
     `/Users/ruben/code/baldric/bin/baldric report <slug> --status done --run-id <run_id> [--artifact "<path>"] "<concise verified outcome>"`
   - Always close the run:
     `/Users/ruben/code/baldric/bin/baldric run-finish <run_id> --summary "<1-line summary>"`
