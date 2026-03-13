package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"html"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"time"
	"unicode"
)

// --- Configuration Variables ---
var (
	botToken      string
	allowedChatID int64
	tmuxTarget    string
)

func init() {
	flag.Int64Var(&allowedChatID, "chat", 0, "Allowed Telegram Chat ID (Required)")
	flag.StringVar(&tmuxTarget, "target", "gemini_session:0", "Tmux target format session_name:window_name")
}

// --- Telegram API Structs ---
type Update struct {
	UpdateID int      `json:"update_id"`
	Message  *Message `json:"message"`
}

type Message struct {
	Chat *Chat  `json:"chat"`
	Text string `json:"text"`
}

type Chat struct {
	ID int64 `json:"id"`
}

type GetUpdatesResponse struct {
	Ok     bool     `json:"ok"`
	Result []Update `json:"result"`
}

var (
	ansiEscape    = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]|\x1b[^[a-zA-Z]|\x1b.`)
	codeBlockRe   = regexp.MustCompile("(?s)```(?:\\w*)\\n?(.*?)```")
	inlineCodeRe  = regexp.MustCompile("`([^`\n]+)`")
	boldRe        = regexp.MustCompile(`\*\*(.+?)\*\*`)
	italicStarRe  = regexp.MustCompile(`\*([^*\n]+)\*`)
	italicUnderRe = regexp.MustCompile(`\b_([^_\n]+)_\b`)
	headerRe      = regexp.MustCompile(`(?m)^#{1,6}\s+(.+)$`)
	listItemRe    = regexp.MustCompile(`(?m)^[\*\-]\s+(.+)$`)
)

// markdownToHTML converts a subset of Markdown to Telegram-compatible HTML.
func markdownToHTML(text string) string {
	// 1. Extract and protect code blocks
	var codeBlocks []string
	text = codeBlockRe.ReplaceAllStringFunc(text, func(m string) string {
		sub := codeBlockRe.FindStringSubmatch(m)
		codeBlocks = append(codeBlocks, "<pre><code>"+html.EscapeString(sub[1])+"</code></pre>")
		return fmt.Sprintf("\x00BLOCK%d\x00", len(codeBlocks)-1)
	})

	// 2. Extract and protect inline code
	var inlineCodes []string
	text = inlineCodeRe.ReplaceAllStringFunc(text, func(m string) string {
		sub := inlineCodeRe.FindStringSubmatch(m)
		inlineCodes = append(inlineCodes, "<code>"+html.EscapeString(sub[1])+"</code>")
		return fmt.Sprintf("\x00INLINE%d\x00", len(inlineCodes)-1)
	})

	// 3. Escape HTML in the remaining text
	text = html.EscapeString(text)

	// 4. Apply formatting
	text = headerRe.ReplaceAllString(text, "<b>$1</b>")
	text = listItemRe.ReplaceAllString(text, "• $1")
	text = boldRe.ReplaceAllString(text, "<b>$1</b>")
	text = italicStarRe.ReplaceAllString(text, "<i>$1</i>")
	text = italicUnderRe.ReplaceAllString(text, "<i>$1</i>")

	// 5. Restore protected blocks
	for i, block := range codeBlocks {
		text = strings.ReplaceAll(text, fmt.Sprintf("\x00BLOCK%d\x00", i), block)
	}
	for i, code := range inlineCodes {
		text = strings.ReplaceAll(text, fmt.Sprintf("\x00INLINE%d\x00", i), code)
	}

	return text
}

// isGeminiPane returns true if the tmux pane's working directory contains "gemini"
func isGeminiPane() bool {
	out, err := exec.Command("tmux", "display-message", "-p", "-t", tmuxTarget, "#{pane_current_path}").Output()
	if err != nil {
		log.Printf("Error checking gemini pane: %v", err)
		return false
	}
	return strings.Contains(strings.ToLower(string(out)), "gemini")
}

// filterGeminiOutput strips Gemini screen-reader chrome and keeps only
// User:/Model: conversation lines and their continuation content.
func filterGeminiOutput(text string) string {
	lines := strings.Split(text, "\n")
	var result []string
	inConversation := false

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)

		switch {
		// Chrome / UI lines — always skip and end any active model block
		case strings.HasPrefix(trimmed, "~/"):
		case strings.HasPrefix(trimmed, "Logged in with"):
		case strings.HasPrefix(trimmed, "Plan:"):
		case strings.HasPrefix(trimmed, "? for"):
		case strings.HasPrefix(trimmed, "shift+tab"):
		case strings.HasPrefix(trimmed, "YOLO"):
		case strings.HasPrefix(trimmed, "> "), trimmed == ">":
		case strings.HasPrefix(trimmed, "gemini "):
		// Tool activity lines — skip and end the model block
		case strings.HasPrefix(trimmed, "Success:"):
		case strings.HasPrefix(trimmed, "Error:"):
		case strings.HasPrefix(trimmed, "Skill "):
		case strings.HasPrefix(trimmed, "Showing up to"):
		case strings.HasPrefix(trimmed, "... first "):
		case strings.HasPrefix(trimmed, "/Users/"), strings.HasPrefix(trimmed, "/home/"):
			inConversation = false
			continue
		case strings.HasPrefix(trimmed, "User:"):
			inConversation = false
			continue
		case strings.HasPrefix(trimmed, "Model:"):
			inConversation = true
			result = append(result, strings.TrimPrefix(trimmed, "Model: "))
			continue
		default:
			if inConversation && trimmed != "" {
				result = append(result, line)
			}
			continue
		}
		inConversation = false
	}

	return strings.Join(result, "\n")
}

func cleanOutput(text string) string {
	// Strip ANSI escape codes
	text = ansiEscape.ReplaceAllString(text, "")

	// Strip Unicode box-drawing, block elements, and similar decorative ranges
	var b strings.Builder
	for _, r := range text {
		switch {
		case r >= 0x2500 && r <= 0x257F: // Box Drawing
		case r >= 0x2580 && r <= 0x259F: // Block Elements
		case r >= 0x25A0 && r <= 0x25FF: // Geometric Shapes
		case r >= 0x2600 && r <= 0x26FF: // Miscellaneous Symbols
		case r >= 0x2700 && r <= 0x27BF: // Dingbats
		case r >= 0x1F300 && r <= 0x1F9FF: // Emoji / Misc Symbols and Pictographs
		case !unicode.IsPrint(r) && r != '\n' && r != '\t':
			// skip other non-printable control chars
		default:
			b.WriteRune(r)
		}
	}
	text = b.String()

	// Collapse runs of blank lines into a single blank line
	blank := regexp.MustCompile(`\n{3,}`)
	text = blank.ReplaceAllString(text, "\n\n")

	return strings.TrimSpace(text)
}

func sendTelegramMessage(text, parseMode string) {
	if text == "" {
		return
	}

	runes := []rune(text)
	for i := 0; i < len(runes); i += 4000 {
		end := i + 4000
		if end > len(runes) {
			end = len(runes)
		}
		chunk := string(runes[i:end])

		url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", botToken)
		payload := map[string]interface{}{
			"chat_id": allowedChatID,
			"text":    chunk,
		}
		if parseMode != "" {
			payload["parse_mode"] = parseMode
		}
		jsonData, _ := json.Marshal(payload)

		resp, err := http.Post(url, "application/json", bytes.NewBuffer(jsonData))
		if err == nil {
			resp.Body.Close()
		}
	}
}

func sendToTmux(text string) {
	// Intercept special commands for visual prompts/menus
	switch strings.ToLower(strings.TrimSpace(text)) {
	case "/up":
		exec.Command("tmux", "send-keys", "-t", tmuxTarget, "Up").Run()
	case "/down":
		exec.Command("tmux", "send-keys", "-t", tmuxTarget, "Down").Run()
	case "/right":
		exec.Command("tmux", "send-keys", "-t", tmuxTarget, "Right").Run()
	case "/left":
		exec.Command("tmux", "send-keys", "-t", tmuxTarget, "Left").Run()
	case "/enter":
		exec.Command("tmux", "send-keys", "-t", tmuxTarget, "Enter").Run()
	case "/space":
		exec.Command("tmux", "send-keys", "-t", tmuxTarget, "Space").Run()
	case "/ctrlc":
		if err := exec.Command("tmux", "send-keys", "-t", tmuxTarget, "C-c").Run(); err != nil {
			log.Printf("Error sending C-c to tmux: %v", err)
		}
	default:
		// Normal text input: literal string + Enter
		// Small delay between text and Enter so the TUI has time to register the full input
		if err := exec.Command("tmux", "send-keys", "-t", tmuxTarget, "-l", text).Run(); err != nil {
			log.Printf("Error sending keys to tmux: %v", err)
		}
		time.Sleep(150 * time.Millisecond)
		if err := exec.Command("tmux", "send-keys", "-t", tmuxTarget, "Enter").Run(); err != nil {
			log.Printf("Error sending Enter to tmux: %v", err)
		}
	}
}

func getTmuxContent() string {
	cmd := exec.Command("tmux", "capture-pane", "-p", "-t", tmuxTarget)
	out, err := cmd.Output()
	if err != nil {
		log.Printf("Error capturing tmux pane: %v", err)
		return ""
	}
	return strings.TrimRight(string(out), "\r\n")
}

func getNewOutput(oldText, newText string) string {
	if strings.HasPrefix(newText, oldText) {
		return newText[len(oldText):]
	}

	oldLines := strings.Split(oldText, "\n")
	newLines := strings.Split(newText, "\n")

	for i := 0; i < len(oldLines); i++ {
		overlap := oldLines[i:]
		if len(newLines) >= len(overlap) {
			match := true
			for j := range overlap {
				if newLines[j] != overlap[j] {
					match = false
					break
				}
			}
			if match {
				return strings.Join(newLines[len(overlap):], "\n")
			}
		}
	}

	return newText
}

func main() {
	flag.Parse()

	botToken = os.Getenv("BALDRIC_BOT_TOKEN")
	if botToken == "" || allowedChatID == 0 {
		log.Fatal("Error: BALDRIC_BOT_TOKEN environment variable and -chat flag are required.")
	}
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: BALDRIC_BOT_TOKEN=... baldric -chat CHATID [-target TMUX_TARGET]\n")
		flag.PrintDefaults()
	}

	log.Printf("Monitoring tmux target '%s' and Telegram...\n", tmuxTarget)

	lastUpdateID := 0
	lastTmuxContent := getTmuxContent()

	client := &http.Client{Timeout: 10 * time.Second}

	lastSentContent := lastTmuxContent
	lastSentFiltered := "" // tracks filtered Gemini content already sent
	lastActivity := time.Now()
	outputChanged := false

	const (
		rateLimitWindow = 10 * time.Second
		rateLimitMax    = 3
	)
	var recentSends []time.Time

	for {
		// 1. Poll Telegram for incoming messages
		url := fmt.Sprintf("https://api.telegram.org/bot%s/getUpdates?offset=%d&timeout=2", botToken, lastUpdateID+1)
		resp, err := client.Get(url)

		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			var updateResp GetUpdatesResponse
			if err := json.Unmarshal(body, &updateResp); err == nil && updateResp.Ok {
				for _, update := range updateResp.Result {
					lastUpdateID = update.UpdateID

					if update.Message != nil && update.Message.Chat != nil {
						chatID := update.Message.Chat.ID
						text := update.Message.Text

						if chatID == allowedChatID && text != "" {
							log.Printf("Command received: %s\n", text)
							sendToTmux(text)
							time.Sleep(300 * time.Millisecond) // Let UI react
							lastTmuxContent = getTmuxContent()
							// Do NOT reset lastSentContent — it must track what was
							// last sent to Telegram so the next diff doesn't re-include
							// the previous model response still visible in the pane.
							outputChanged = false
						}
					}
				}
			}
		}

		// 2. Detect any change in tmux pane
		currentTmuxContent := getTmuxContent()
		if currentTmuxContent != lastTmuxContent {
			lastTmuxContent = currentTmuxContent
			lastActivity = time.Now()
			outputChanged = true
		}

		// 3. Once output has been stable for 1.5s, send only the new portion
		if outputChanged && time.Since(lastActivity) > 1500*time.Millisecond {
			gemini := isGeminiPane()

			var toSend string
			if gemini {
				// For Gemini: filter the full pane to get stable model lines,
				// then diff at the filtered level — avoids raw-terminal noise.
				filtered := filterGeminiOutput(currentTmuxContent)
				toSend = getNewOutput(lastSentFiltered, filtered)
				lastSentFiltered = filtered
			} else {
				toSend = getNewOutput(lastSentContent, currentTmuxContent)
			}

			clean := cleanOutput(toSend)
			if gemini {
				clean = markdownToHTML(clean)
			}
			if clean != "" {
				// Purge sends outside the rate-limit window
				now := time.Now()
				cutoff := now.Add(-rateLimitWindow)
				n := 0
				for _, t := range recentSends {
					if t.After(cutoff) {
						recentSends[n] = t
						n++
					}
				}
				recentSends = recentSends[:n]

				parseMode := ""
				if gemini {
					parseMode = "HTML"
				}
				if len(recentSends) < rateLimitMax {
					sendTelegramMessage(clean, parseMode)
					recentSends = append(recentSends, now)
				} else {
					log.Println("Rate limit hit, dropping message")
				}
			}
			lastSentContent = currentTmuxContent
			outputChanged = false
		}

		time.Sleep(100 * time.Millisecond)
	}
}