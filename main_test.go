package main

import (
	"testing"
)

func TestMarkdownToHTML(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "Code block",
			input:    "Here is code:\n```go\nfmt.Println(\"hi\")\n```",
			expected: "Here is code:\n<pre><code>fmt.Println(&#34;hi&#34;)\n</code></pre>",
		},
		{
			name:     "Inline code",
			input:    "Use `go run`.",
			expected: "Use <code>go run</code>.",
		},
		{
			name:     "Bold and Italic",
			input:    "**bold** and *italic*",
			expected: "<b>bold</b> and <i>italic</i>",
		},
		{
			name:     "Headers",
			input:    "# Header 1\n## Header 2",
			expected: "<b>Header 1</b>\n<b>Header 2</b>",
		},
		{
			name:     "List items",
			input:    "* item 1\n- item 2",
			expected: "• item 1\n• item 2",
		},
		{
			name:     "Combined formatting",
			input:    "Check out `this` **important** link.",
			expected: "Check out <code>this</code> <b>important</b> link.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual := markdownToHTML(tt.input)
			if actual != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, actual)
			}
		})
	}
}

func TestCleanOutput(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "Strip ANSI",
			input:    "\x1b[31mRed Text\x1b[0m",
			expected: "Red Text",
		},
		{
			name:     "Strip box drawing",
			input:    "┌───┐\n│Hi │\n└───┘",
			expected: "Hi",
		},
		{
			name:     "Collapse blank lines",
			input:    "line 1\n\n\n\nline 2",
			expected: "line 1\n\nline 2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual := cleanOutput(tt.input)
			if actual != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, actual)
			}
		})
	}
}

func TestGetNewOutput(t *testing.T) {
	tests := []struct {
		name     string
		oldText  string
		newText  string
		expected string
	}{
		{
			name:     "Prefix overlap",
			oldText:  "Hello ",
			newText:  "Hello World",
			expected: "World",
		},
		{
			name:     "Mid-line overlap",
			oldText:  "line 1\nline 2",
			newText:  "line 2\nline 3",
			expected: "line 3",
		},
		{
			name:     "No overlap",
			oldText:  "abc",
			newText:  "def",
			expected: "def",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual := getNewOutput(tt.oldText, tt.newText)
			if actual != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, actual)
			}
		})
	}
}

func TestFilterGeminiOutput(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name: "Model response",
			input: `~/code/gemini-folder
Some chrome line
Model: Hello human!
How can I help?
User: What time is it?`,
			expected: "Hello human!\nHow can I help?",
		},
		{
			name: "Skip tool activity",
			input: `Model: Listing files...
Success: List complete.
Model: Found 3 files.`,
			expected: "Listing files...\nFound 3 files.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actual := filterGeminiOutput(tt.input)
			if actual != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, actual)
			}
		})
	}
}
