//! Telegram Bot API client (`sendMessage`, `sendDocument`, `getUpdates`, `answerCallbackQuery`),
//! Markdown-to-HTML converter, chunker, sliding-window rate limiter, and 64-byte-safe approval keyboards.

use anyhow::{bail, Context, Result};
use regex::{Captures, Regex};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

pub const TELEGRAM_CALLBACK_DATA_MAX_BYTES: usize = 64;
pub const TELEGRAM_DOCUMENT_MAX_BYTES: usize = 50 * 1024 * 1024;

fn code_block_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?s)```(?:\w*)\n?(.*?)```").unwrap())
}

fn inline_code_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"`([^`\n]+)`").unwrap())
}

fn bold_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\*\*(.+?)\*\*").unwrap())
}

fn italic_star_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\*([^*\n]+)\*").unwrap())
}

fn italic_under_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\b_([^_\n]+)_\b").unwrap())
}

fn header_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?m)^#{1,6}\s+(.+)$").unwrap())
}

fn list_item_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?m)^[\*\-]\s+(.+)$").unwrap())
}

fn escape_html_no_quote(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub fn markdown_to_telegram_html(text: &str) -> String {
    let mut code_blocks: Vec<String> = Vec::new();
    let mut inline_codes: Vec<String> = Vec::new();

    let s = code_block_re()
        .replace_all(text, |caps: &Captures<'_>| {
            let idx = code_blocks.len();
            code_blocks.push(format!(
                "<pre><code>{}</code></pre>",
                escape_html_no_quote(&caps[1])
            ));
            format!("\x00BLOCK{idx}\x00")
        })
        .into_owned();

    let s = inline_code_re()
        .replace_all(&s, |caps: &Captures<'_>| {
            let idx = inline_codes.len();
            inline_codes.push(format!("<code>{}</code>", escape_html_no_quote(&caps[1])));
            format!("\x00INLINE{idx}\x00")
        })
        .into_owned();

    let mut s = escape_html_no_quote(&s);
    s = header_re().replace_all(&s, "<b>$1</b>").into_owned();
    s = list_item_re().replace_all(&s, "• $1").into_owned();
    s = bold_re().replace_all(&s, "<b>$1</b>").into_owned();
    s = italic_star_re().replace_all(&s, "<i>$1</i>").into_owned();
    s = italic_under_re().replace_all(&s, "<i>$1</i>").into_owned();

    for (i, block) in code_blocks.iter().enumerate() {
        s = s.replace(&format!("\x00BLOCK{i}\x00"), block);
    }
    for (i, code) in inline_codes.iter().enumerate() {
        s = s.replace(&format!("\x00INLINE{i}\x00"), code);
    }
    s
}

pub fn chunk_text(text: &str, max_len: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    if text.chars().count() <= max_len {
        return vec![text.to_string()];
    }
    let mut chunks = Vec::new();
    let mut remaining = text;
    while !remaining.is_empty() {
        if remaining.chars().count() <= max_len {
            chunks.push(remaining.to_string());
            break;
        }
        let byte_limit = remaining
            .char_indices()
            .nth(max_len)
            .map(|(idx, _)| idx)
            .unwrap_or(remaining.len());
        let window = &remaining[..byte_limit];
        let split_byte = match window.rfind('\n') {
            Some(pos) if pos >= byte_limit / 2 => pos,
            _ => byte_limit,
        };
        let chunk = remaining[..split_byte].trim_end();
        if !chunk.is_empty() {
            chunks.push(chunk.to_string());
        }
        remaining = remaining[split_byte..].trim_start_matches('\n');
    }
    chunks
}

#[derive(Debug, Clone)]
pub struct SlidingWindowRateLimiter {
    max_events: usize,
    window: Duration,
    timestamps: VecDeque<Instant>,
}

impl SlidingWindowRateLimiter {
    pub fn new(max_events: usize, window_sec: f64) -> Self {
        Self {
            max_events,
            window: Duration::from_secs_f64(window_sec.max(0.01)),
            timestamps: VecDeque::new(),
        }
    }

    pub fn allow(&mut self) -> bool {
        self.allow_at(Instant::now())
    }

    pub fn allow_at(&mut self, now: Instant) -> bool {
        while let Some(&front) = self.timestamps.front() {
            if now.saturating_duration_since(front) >= self.window {
                self.timestamps.pop_front();
            } else {
                break;
            }
        }
        if self.timestamps.len() >= self.max_events {
            return false;
        }
        self.timestamps.push_back(now);
        true
    }
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = 0;
    for (idx, ch) in s.char_indices() {
        if idx + ch.len_utf8() > max_bytes {
            break;
        }
        end = idx + ch.len_utf8();
    }
    s[..end].to_string()
}

pub fn approval_inline_keyboard(task_slug: &str, outbox_id: Option<i64>) -> Value {
    let mut approve_cb = format!("approve:{task_slug}");
    let mut reject_cb = format!("reject:{task_slug}");
    if approve_cb.len() > TELEGRAM_CALLBACK_DATA_MAX_BYTES {
        if let Some(oid) = outbox_id {
            approve_cb = format!("approve_ob:{oid}");
            reject_cb = format!("reject_ob:{oid}");
        } else {
            let max_slug_bytes = TELEGRAM_CALLBACK_DATA_MAX_BYTES - "approve:".len();
            let short = truncate_utf8(task_slug, max_slug_bytes);
            approve_cb = format!("approve:{short}");
            reject_cb = format!("reject:{short}");
        }
    }
    json!({
        "inline_keyboard": [[
            {"text": "Approve", "callback_data": approve_cb},
            {"text": "Reject", "callback_data": reject_cb}
        ]]
    })
}

pub fn encode_multipart(
    fields: &[(String, String)],
    file_field: &str,
    filename: &str,
    content: &[u8],
    content_type: &str,
) -> (Vec<u8>, String) {
    let boundary = format!("----baldric-{}", Uuid::new_v4().simple());
    let mut body = Vec::new();
    for (name, value) in fields {
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
        );
        body.extend_from_slice(value.as_bytes());
        body.extend_from_slice(b"\r\n");
    }
    let safe_name = filename.replace(['"', '\r', '\n'], "_");
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        format!(
            "Content-Disposition: form-data; name=\"{file_field}\"; filename=\"{safe_name}\"\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(format!("Content-Type: {content_type}\r\n\r\n").as_bytes());
    body.extend_from_slice(content);
    body.extend_from_slice(b"\r\n");
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
    (body, boundary)
}

#[derive(Debug)]
pub struct TelegramHttpError {
    pub code: u16,
    pub detail: String,
}

impl std::fmt::Display for TelegramHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Telegram HTTP {}: {}", self.code, self.detail)
    }
}

impl std::error::Error for TelegramHttpError {}

pub trait TelegramTransport {
    fn enabled(&self) -> bool;
    fn allow_send(&mut self) -> bool;
    fn get_updates(&self, offset: i64, timeout: Option<u64>) -> Result<Vec<Value>>;
    fn answer_callback_query(&self, callback_query_id: &str, text: &str);
    fn create_forum_topic(&self, name: &str) -> Result<i64>;
    fn send_message(
        &self,
        text: &str,
        markdown: bool,
        reply_markup: Option<&Value>,
        thread_id: Option<i64>,
    ) -> Result<Option<String>>;
    fn send_document(
        &self,
        file_path: &Path,
        caption: &str,
        markdown: bool,
        reply_markup: Option<&Value>,
        thread_id: Option<i64>,
    ) -> Result<Option<String>>;
    fn download_file(
        &self,
        file_id: &str,
        dest_dir: &Path,
        suggested_name: Option<&str>,
    ) -> Result<PathBuf>;
}

pub struct TelegramClient {
    bot_token: String,
    allowed_chat_id: i64,
    poll_timeout_sec: u64,
    rate_limiter: SlidingWindowRateLimiter,
    base_url: String,
}

impl TelegramClient {
    pub fn new(
        bot_token: String,
        allowed_chat_id: i64,
        poll_timeout_sec: u64,
        rate_limit_max: usize,
        rate_limit_window_sec: f64,
    ) -> Self {
        let base_url = format!("https://api.telegram.org/bot{bot_token}");
        Self {
            bot_token,
            allowed_chat_id,
            poll_timeout_sec,
            rate_limiter: SlidingWindowRateLimiter::new(rate_limit_max, rate_limit_window_sec),
            base_url,
        }
    }

    fn parse_ureq_response(method: &str, resp: Result<ureq::Response, ureq::Error>) -> Result<Value> {
        match resp {
            Ok(r) => {
                let parsed: Value = r.into_json()?;
                if parsed.get("ok").and_then(|v| v.as_bool()) != Some(true) {
                    bail!("Telegram API error on {method}: {parsed}");
                }
                Ok(parsed)
            }
            Err(ureq::Error::Status(code, r)) => {
                let raw = r.into_string().unwrap_or_default();
                let detail = serde_json::from_str::<Value>(&raw)
                    .ok()
                    .and_then(|v| v.get("description").and_then(|d| d.as_str()).map(str::to_string))
                    .unwrap_or_else(|| raw.chars().take(240).collect());
                Err(TelegramHttpError { code, detail }.into())
            }
            Err(e) => Err(e.into()),
        }
    }

    fn post_json(&self, method: &str, payload: &Value, timeout_sec: u64) -> Result<Value> {
        let url = format!("{}/{method}", self.base_url);
        let resp = ureq::post(&url)
            .timeout(Duration::from_secs(timeout_sec))
            .set("Content-Type", "application/json")
            .send_json(payload.clone());
        Self::parse_ureq_response(method, resp)
    }

    fn post_multipart(
        &self,
        method: &str,
        fields: &[(String, String)],
        file_field: &str,
        filename: &str,
        content: &[u8],
        content_type: &str,
    ) -> Result<Value> {
        let (body, boundary) = encode_multipart(fields, file_field, filename, content, content_type);
        let url = format!("{}/{method}", self.base_url);
        let resp = ureq::post(&url)
            .timeout(Duration::from_secs(45))
            .set(
                "Content-Type",
                &format!("multipart/form-data; boundary={boundary}"),
            )
            .send_bytes(&body);
        Self::parse_ureq_response(method, resp)
    }

    pub fn detect_recent_chat_id(&self) -> Result<Option<i64>> {
        if self.bot_token.is_empty() {
            return Ok(None);
        }
        let url = format!("{}/getUpdates?timeout=1", self.base_url);
        let parsed = Self::parse_ureq_response(
            "getUpdates",
            ureq::get(&url).timeout(Duration::from_secs(10)).call(),
        )?;
        let Some(arr) = parsed.get("result").and_then(|v| v.as_array()) else {
            return Ok(None);
        };
        for upd in arr.iter().rev() {
            if let Some(cid) = upd
                .pointer("/message/chat/id")
                .or_else(|| upd.pointer("/callback_query/message/chat/id"))
                .and_then(|v| v.as_i64())
            {
                return Ok(Some(cid));
            }
        }
        Ok(None)
    }
}

fn is_http_400(err: &anyhow::Error) -> bool {
    err.downcast_ref::<TelegramHttpError>()
        .map(|e| e.code == 400)
        .unwrap_or(false)
}

fn is_thread_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<TelegramHttpError>()
        .map(|e| {
            let d = e.detail.to_lowercase();
            e.code == 400 && (d.contains("thread") || d.contains("topic"))
        })
        .unwrap_or(false)
}

impl TelegramTransport for TelegramClient {
    fn enabled(&self) -> bool {
        !self.bot_token.is_empty() && self.allowed_chat_id != 0
    }

    fn allow_send(&mut self) -> bool {
        self.rate_limiter.allow()
    }

    fn get_updates(&self, offset: i64, timeout: Option<u64>) -> Result<Vec<Value>> {
        if !self.enabled() {
            return Ok(Vec::new());
        }
        let t = timeout.unwrap_or(self.poll_timeout_sec);
        let url = format!("{}/getUpdates", self.base_url);
        let resp = ureq::get(&url)
            .timeout(Duration::from_secs(t + 10))
            .query("offset", &offset.to_string())
            .query("timeout", &t.to_string())
            .query("allowed_updates", "[\"message\",\"callback_query\"]")
            .call();
        let parsed = Self::parse_ureq_response("getUpdates", resp)?;
        Ok(parsed
            .get("result")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default())
    }

    fn answer_callback_query(&self, callback_query_id: &str, text: &str) {
        if !self.enabled() {
            return;
        }
        let mut payload = json!({"callback_query_id": callback_query_id});
        if !text.is_empty() {
            let short: String = text.chars().take(180).collect();
            payload["text"] = Value::String(short);
        }
        let _ = self.post_json("answerCallbackQuery", &payload, 10);
    }

    fn create_forum_topic(&self, name: &str) -> Result<i64> {
        if !self.enabled() {
            bail!("Telegram client not configured");
        }
        let clean: String = name.trim().chars().take(120).collect();
        let payload = json!({
            "chat_id": self.allowed_chat_id,
            "name": if clean.is_empty() { "New Thread".to_string() } else { clean },
        });
        let res = self.post_json("createForumTopic", &payload, 15)?;
        res.pointer("/result/message_thread_id")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| anyhow::anyhow!("createForumTopic response missing message_thread_id: {res}"))
    }

    fn send_message(
        &self,
        text: &str,
        markdown: bool,
        reply_markup: Option<&Value>,
        thread_id: Option<i64>,
    ) -> Result<Option<String>> {
        if !self.enabled() || text.trim().is_empty() {
            return Ok(None);
        }
        let raw_chunks = chunk_text(text.trim(), 3800);
        let mut last_id = None;
        let mut active_thread = thread_id.filter(|&id| id > 0);
        for (idx, chunk) in raw_chunks.iter().enumerate() {
            let formatted = if markdown {
                markdown_to_telegram_html(chunk)
            } else {
                chunk.clone()
            };
            let mut payload = json!({
                "chat_id": self.allowed_chat_id,
                "text": formatted,
            });
            if let Some(tid) = active_thread {
                payload["message_thread_id"] = json!(tid);
            }
            if markdown {
                payload["parse_mode"] = Value::String("HTML".into());
            }
            if let Some(rm) = reply_markup {
                if idx == raw_chunks.len() - 1 {
                    payload["reply_markup"] = rm.clone();
                }
            }

            let res = match self.post_json("sendMessage", &payload, 15) {
                Ok(v) => v,
                Err(e) if is_thread_error(&e) && active_thread.is_some() => {
                    // Topic was deleted or invalid; fall back cleanly to General chat
                    active_thread = None;
                    if let Some(obj) = payload.as_object_mut() {
                        obj.remove("message_thread_id");
                    }
                    self.post_json("sendMessage", &payload, 15)?
                }
                Err(e) if is_http_400(&e) => {
                    if let Some(obj) = payload.as_object_mut() {
                        obj.remove("parse_mode");
                        obj.insert("text".into(), Value::String(chunk.clone()));
                    }
                    match self.post_json("sendMessage", &payload, 15) {
                        Ok(v) => v,
                        Err(e2) if is_http_400(&e2) && payload.get("reply_markup").is_some() => {
                            if let Some(obj) = payload.as_object_mut() {
                                obj.remove("reply_markup");
                            }
                            self.post_json("sendMessage", &payload, 15)?
                        }
                        Err(e2) => return Err(e2),
                    }
                }
                Err(e) => return Err(e),
            };
            if let Some(mid) = res.pointer("/result/message_id").and_then(|v| v.as_i64()) {
                last_id = Some(mid.to_string());
            }
        }
        Ok(last_id)
    }

    fn send_document(
        &self,
        file_path: &Path,
        caption: &str,
        markdown: bool,
        reply_markup: Option<&Value>,
        thread_id: Option<i64>,
    ) -> Result<Option<String>> {
        if !self.enabled() {
            return Ok(None);
        }
        if !file_path.is_file() {
            bail!("Telegram document not found: {}", file_path.display());
        }
        let content = fs::read(file_path)
            .with_context(|| format!("failed to read {}", file_path.display()))?;
        if content.is_empty() {
            bail!("Telegram document is empty: {}", file_path.display());
        }
        if content.len() > TELEGRAM_DOCUMENT_MAX_BYTES {
            bail!(
                "Telegram document exceeds 50 MB limit ({} bytes): {}",
                content.len(),
                file_path.display()
            );
        }

        let filename = file_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "document".into());
        let content_type = mime_guess::from_path(file_path)
            .first_or_octet_stream()
            .essence_str()
            .to_string();

        let mut clean_caption = caption.trim().to_string();
        let active_thread = thread_id.filter(|&id| id > 0);
        if clean_caption.chars().count() > 1000 {
            self.send_message(&clean_caption, markdown, None, active_thread)?;
            clean_caption = filename.clone();
        }

        let build_fields = |use_html: bool, with_markup: bool, tid_opt: Option<i64>| -> Vec<(String, String)> {
            let mut f = vec![("chat_id".into(), self.allowed_chat_id.to_string())];
            if let Some(tid) = tid_opt {
                f.push(("message_thread_id".into(), tid.to_string()));
            }
            if !clean_caption.is_empty() {
                let cap_text = if use_html && markdown {
                    markdown_to_telegram_html(&clean_caption)
                } else {
                    clean_caption.clone()
                };
                f.push(("caption".into(), cap_text));
                if use_html && markdown {
                    f.push(("parse_mode".into(), "HTML".into()));
                }
            }
            if with_markup {
                if let Some(rm) = reply_markup {
                    f.push(("reply_markup".into(), serde_json::to_string(rm).unwrap_or_default()));
                }
            }
            f
        };

        let f1 = build_fields(true, true, active_thread);
        let res = match self.post_multipart("sendDocument", &f1, "document", &filename, &content, &content_type) {
            Ok(v) => v,
            Err(e) if is_thread_error(&e) && active_thread.is_some() => {
                let f_no_th = build_fields(true, true, None);
                self.post_multipart("sendDocument", &f_no_th, "document", &filename, &content, &content_type)?
            }
            Err(e) if is_http_400(&e) => {
                let f2 = build_fields(false, true, active_thread);
                match self.post_multipart("sendDocument", &f2, "document", &filename, &content, &content_type) {
                    Ok(v) => v,
                    Err(e2) if is_http_400(&e2) && reply_markup.is_some() => {
                        let f3 = build_fields(false, false, active_thread);
                        self.post_multipart("sendDocument", &f3, "document", &filename, &content, &content_type)?
                    }
                    Err(e2) => return Err(e2),
                }
            }
            Err(e) => return Err(e),
        };
        Ok(res
            .pointer("/result/message_id")
            .and_then(|v| v.as_i64())
            .map(|id| id.to_string()))
    }

    fn download_file(
        &self,
        file_id: &str,
        dest_dir: &Path,
        suggested_name: Option<&str>,
    ) -> Result<PathBuf> {
        if !self.enabled() {
            bail!("Telegram client not configured");
        }
        let info = self.post_json("getFile", &json!({ "file_id": file_id }), 15)?;
        let remote_path = info
            .pointer("/result/file_path")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| anyhow::anyhow!("Telegram getFile response missing file_path"))?;

        let raw_name = suggested_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| Path::new(s).file_name().and_then(|n| n.to_str()))
            .or_else(|| Path::new(remote_path).file_name().and_then(|n| n.to_str()))
            .unwrap_or("attachment");

        let mut clean_name: String = raw_name
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        clean_name = clean_name.trim_start_matches('.').to_string();
        if clean_name.is_empty() {
            clean_name = "attachment".to_string();
        }
        if Path::new(&clean_name).extension().is_none() {
            if let Some(ext) = Path::new(remote_path).extension().and_then(|e| e.to_str()) {
                let clean_ext: String = ext
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric())
                    .collect();
                if !clean_ext.is_empty() {
                    clean_name.push('.');
                    clean_name.push_str(&clean_ext);
                }
            }
        }

        let url = format!(
            "https://api.telegram.org/file/bot{}/{}",
            self.bot_token,
            remote_path.trim_start_matches('/')
        );
        let resp = match ureq::get(&url).timeout(Duration::from_secs(60)).call() {
            Ok(r) => r,
            Err(ureq::Error::Status(code, _)) => {
                bail!("Telegram file download failed with HTTP {code}");
            }
            Err(_) => {
                bail!("Telegram file download transport error");
            }
        };

        let mut buf = Vec::new();
        resp.into_reader()
            .take((TELEGRAM_DOCUMENT_MAX_BYTES + 1) as u64)
            .read_to_end(&mut buf)
            .context("failed to read Telegram file download stream")?;
        if buf.len() > TELEGRAM_DOCUMENT_MAX_BYTES {
            bail!("Telegram attachment exceeds 50 MB download limit");
        }

        fs::create_dir_all(dest_dir)
            .with_context(|| format!("failed to create inbox dir {}", dest_dir.display()))?;
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let short_id = &Uuid::new_v4().simple().to_string()[..8];
        let dest_path = dest_dir.join(format!("tg-{ts}-{short_id}-{clean_name}"));
        fs::write(&dest_path, &buf)
            .with_context(|| format!("failed to write downloaded attachment {}", dest_path.display()))?;
        Ok(dest_path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markdown_html_and_quotes() {
        let src = "# Daily Brief\n- **Tasks**: 2 <open> & 1 `blocked`\nDon't escape 'quotes'";
        let out = markdown_to_telegram_html(src);
        assert!(out.contains("<b>Daily Brief</b>"));
        assert!(out.contains("• <b>Tasks</b>: 2 &lt;open&gt; &amp; 1 <code>blocked</code>"));
        assert!(out.contains("Don't escape 'quotes'"));
    }

    #[test]
    fn approval_keyboard_respects_64_byte_cap() {
        let short = approval_inline_keyboard("20261212-short", Some(18));
        assert_eq!(short["inline_keyboard"][0][0]["callback_data"], "approve:20261212-short");

        let long_slug = "20261211-try-local-soft-llm-first-pass-pre-filter-for-bal";
        let kb_ob = approval_inline_keyboard(long_slug, Some(18));
        assert_eq!(kb_ob["inline_keyboard"][0][0]["callback_data"], "approve_ob:18");
        assert_eq!(kb_ob["inline_keyboard"][0][1]["callback_data"], "reject_ob:18");

        let kb_tr = approval_inline_keyboard(long_slug, None);
        for btn in kb_tr["inline_keyboard"][0].as_array().unwrap() {
            assert!(btn["callback_data"].as_str().unwrap().len() <= 64);
        }
    }

    #[test]
    fn multipart_encodes_cleanly() {
        let (body, boundary) = encode_multipart(
            &[("chat_id".into(), "42".into())],
            "document",
            "report.pdf",
            b"%PDF-1.7",
            "application/pdf",
        );
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains(&format!("--{boundary}\r\n")));
        assert!(text.contains("filename=\"report.pdf\""));
        assert!(text.contains("%PDF-1.7"));
    }
}
