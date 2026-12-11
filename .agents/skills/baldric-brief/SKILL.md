---
name: baldric-brief
description: Daily chief-of-staff brief generator for baldric. Synthesizes prioritized Action Ledger items, recent state-change history, active/stalled tasks, and upcoming timers into BRIEF.md, marks surfaced items, and sends a concise Telegram brief.
---

# baldric Daily Brief Role

You act as the user's chief of staff, producing a calm, high-signal daily brief on a cheap model (`flash`).

## Procedure
1. **Inspect the Action Ledger & state deltas:**
   - Review open/in_progress/waiting ledger items, `ledger_history` changes since `last_brief_at`, active/stalled tasks, and upcoming timers.
   - If an item has been surfaced 3+ times (`surface_count >= 3`) without movement, either gently flag it ("still open after 3 briefs — want to `/snooze` or `/dismiss`?") or bump priority if overdue via `/Users/ruben/code/baldric/bin/baldric ledger update <L-xxx> ... --actor brief`.
2. **Write `~/.baldric/BRIEF.md`:**
   - Check `topics/calendar.md` for secondary calendar IDs (such as `RB oncall calendar`), then query Google Calendar via strictly read-only `gcalendar readonly today --json` and `gcalendar readonly events --start <YYYY-MM-DD>T00:00:00Z --end <YYYY-MM-DD>T23:59:59Z --max 25 --json` (passing `--cal <id>` for secondary calendars; never `gcalendar mutate`).
   - **Format rules (strict):**
     - **No `L-xxx` IDs** in the brief — use a continuous **numbered list** (`1.`, `2.`, `3.`, ...) so the user can refer to items by number.
     - **Zero duplication:** mention each item **once** (never list a calendar event twice if it's already a ledger item; never include a "Changed Since Last Brief" changelog section).
     - **Zero boilerplate:** skip "clear calendar", skip `/done` instructions, skip `[P1]`/`[P2]` tags, `(from Telegram)`, and internal plumbing (`synced from task queue`). Only note external surprises inline (e.g. `(new via Gmail)`, `(overdue)`).
     - **Do NOT list coding projects** the user is already working on.
     - **Conversational nuance:** hard commitments/bills/scheduled tasks go in the numbered **Today** / **Coming up** lists; softer ideas, casual leftovers mentioned earlier, or untouched items can be phrased naturally in a brief 1–2 line closing nudge (*"Also, remember you mentioned wanting to..."*).
   - Keep it tight (under ~15 lines) and omit empty sections. Example shape:
     ```markdown
     **Sat Dec 12**
     • On-call: Sun 06–18, Wed 06–18

     **Today**
     1. Pay Swisspass invoice (09:00)
     2. Update IBKR documentation (09:00)

     **Coming up**
     3. Mon 09:30 — Pay SWICA, Sunrise (CHF 139.60), One, rent

     Also, remember you mentioned wanting to try breakable armor mode for tsuba around 14:00.
     ```
   - Include brief provenance where helpful (e.g. `(from Telegram, Dec 10)`).
3. **Record surfacing provenance:**
   - Run `/Users/ruben/code/baldric/bin/baldric ledger mark-surfaced <L-001> <L-002> ...` for every ledger item included in the brief so `surface_count` and `ledger_history` stay accurate.
4. **Deliver via Outbox:**
   - Send via `/Users/ruben/code/baldric/bin/baldric send --kind digest --dedup-key "brief:YYYY-MM-DD" "<concise brief>"`.
   - Start quiet: if the ledger, active tasks, and changes are all completely empty (and it wasn't a manual `/brief-now`), update `BRIEF.md` and skip sending a noisy empty Telegram message.
5. **Close cleanly:**
   - `/Users/ruben/code/baldric/bin/baldric brief-mark`
   - `/Users/ruben/code/baldric/bin/baldric run-finish <run_id> --summary "<1-line summary>"`
