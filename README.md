<div align="center">
<img src="baldric.png" alt="baldric" width="160">

# Baldric: A Telegram bridge for LLM CLIs

![Work in progress](https://img.shields.io/badge/status-work%20in%20progress-red)

_I have a cunning plan_

</div>

> [!IMPORTANT]
> Currently only has Gemini CLI bindings.

## Features

- **Bridging**: Forwards Telegram messages to a `tmux` pane as keyboard input.
- **Output Denoising**: Strips ANSI escape codes, Unicode box-drawing characters, and browser chrome to provide clean, readable text.
- **Markdown Support**: Converts a subset of Markdown (headers, bold, italic, lists, and code blocks) to Telegram-compatible HTML for rich output.
- **Gemini-Specific Filtering**: Semantic diffing for Gemini CLI that extracts only the `Model:` responses, skipping tool activity and UI noise.
- **Rate Limiting**: Prevents hitting Telegram API limits by throttling message frequency.

### Why not ACP?

You may wonder why this is not using ACP, like [Lloro](https://github.com/rberenguel/lloro) does. This is just because I wanted this to work with Claude and Gemini, and ACP with Claude is… annoying.

## Prerequisites

- Go 1.18+
- `tmux`
- A Telegram Bot Token (from [@BotFather](https://t.me/botfather))

## Setup

1. **Clone the repository**:

   ```bash
   git clone https://github.com/yourusername/baldric.git
   cd baldric
   ```

2. **Set up your environment**:

   ```bash
   export BALDRIC_BOT_TOKEN="your_telegram_bot_token"
   ```

3. **Install Dependencies** (if any, using standard library for now):
   ```bash
   go mod init baldric
   go mod tidy
   ```

## Usage

Run Baldric by specifying your Telegram Chat ID and the target `tmux` pane:

```bash
go run main.go -chat 123456789 -target "gemini_session:0"
```

Start a new gemini-cli session with screen reader mode (pick your model):

```bash
gemini --screen-reader --model=gemini-3-flash-preview
```

### Options

- `-chat`: (Required) The numeric Telegram Chat ID that is allowed to interact with the bot.
- `-target`: (Default: `gemini_session:0`) The `tmux` target in `session_name:window_name` format.

## Tool Approval & YOLO

By default, Gemini CLI prompts for approval before running tools (especially those that modify files or execute commands). You can manage this behavior when starting your Gemini session:

### 1. YOLO Mode (Full Approval) (**DON'T DO THIS**)

Automatically approve **all** tool calls:

```bash
gemini --yolo
```

### 2. Specific Tool Approval (CLI Flag)

You can pass a list of tools to allow without confirmation using the `--allowed-tools` flag:

```bash
gemini --allowed-tools "ls,cat,git"
```

_Note: This flag is deprecated in favor of the Policy Engine._

### 3. Policy Engine (**Recommended**)

For fine-grained, persistent control, use the Policy Engine. Create a TOML file in `~/.gemini/policies/` (e.g., `~/.gemini/policies/my-rules.toml`):

```toml
[[rule]]
toolName = "ls"
decision = "allow"
priority = 100

[[rule]]
toolName = "run_shell_command"
commandPrefix = "git status"
decision = "allow"
priority = 100

# Allow a specific skill to be activated without approval
[[rule]]
toolName = "activate_skill"
args = { name = "tasca" }
decision = "allow"
priority = 100
```

Any rules defined here will be applied automatically when you run `gemini`.

## Special Commands (WIP)

Baldric supports several slash commands to help navigate interactive TUIs:

- `/up`, `/down`, `/left`, `/right`: Send arrow key presses.
- `/enter`: Send the Enter key.
- `/space`: Send the Space key.
- `/ctrlc`: Send `Ctrl+C`.

## Testing

Run the unit tests to verify text transformation and diffing logic:

```bash
go test -v ./...
```

# TODO / next steps

- [ ] Make it work with Claude Code
- [ ] Multiple (choose in Telegram itself) potential tmux targets
