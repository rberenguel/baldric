# Session Compaction Summary

## User Intent

- Build and refine a Telegram bot that bridges messages to/from a tmux pane running Gemini CLI (or Claude Code)
- Clean up noisy terminal output before forwarding to Telegram
- Make Gemini output render properly as formatted messages in Telegram
- Create a GEMINI.md persona ("Baldric") for the gemini-folder session

## Contextual Work Summary

### Output Denoising

- Added `cleanOutput()`: strips ANSI escape codes and Unicode box-drawing/decorative character ranges
- Added rate limiter (3 messages per 10s sliding window) to prevent message floods
- Gemini CLI recommended to run with `--screen-reader` flag to reduce TUI chrome, and `--yolo` to auto-approve tool calls

### Diff Strategy Fix

- Replaced buffer-accumulation approach with stable-snapshot diffing: only send when output has been idle 1.5s, diff against last-sent content
- For Gemini: switched to semantic diffing — filter the full pane to model-only lines first, then diff filtered content against `lastSentFiltered`; avoids raw terminal noise re-triggering old content

### Gemini-Specific Filtering (`filterGeminiOutput`)

- Detects Gemini pane via `isGeminiPane()` (checks tmux pane path for "gemini")
- Strips all chrome: login info, plan lines, prompt UI, YOLO indicator, `? for shortcuts`, etc.
- Strips tool activity lines: `Success:`, `Error:`, `Skill `, `Showing up to`, `... first N lines`, path lines
- Keeps only `Model:` lines and their continuations; strips `User:` lines (user already knows what they sent); strips `Model: ` prefix
- Tool output (tasca raw tables, skill loading) correctly terminates a model block

### Markdown Rendering

- Added `markdownToHTML()`: protects code blocks/inline code with placeholders, escapes HTML, then applies bold/italic/header/list conversions
- List items (`* item`, `- item`) converted to `•` (no Telegram `<ul>` support)
- Gemini output sent with `parse_mode: "HTML"`; non-Gemini output sent as plain text

### Input Handling Fix

- Added 150ms delay between sending literal text and Enter key in tmux, fixing "soft newline" issue in screen-reader mode
- Removed erroneous `lastSentContent = snap` reset on command receive (was causing previous model response to re-appear in next diff)

### Baldric Persona

- Created `/Users/ruben/code/gemini-folder/GEMINI.md` establishing Gemini as "Baldric", Ruben's trusty assistant
- Persona: direct, no filler phrases, concise (reads on phone via Telegram), in charge of task list via tasca skill

## Files Touched

### Core Logic

- **`/Users/ruben/code/baldric/main.go`**: All changes above; added imports for `regexp`, `unicode`, `html`

### Persona / Config

- **`/Users/ruben/code/gemini-folder/GEMINI.md`**: Created; defines Baldric persona, communication style, context
