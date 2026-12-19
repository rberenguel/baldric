//! Synchronous Discord Bot API v10 REST client (`ureq`) + Gateway WebSocket thread (`tungstenite` + `native-tls`).
//!
//! Designed to preserve Baldric's 100% synchronous, zero-`tokio`, low-RSS (~15 MB) daemon architecture.
//! Outbound messages, file uploads, thread renames, and interaction callbacks use `ureq`; inbound
//! `MESSAGE_CREATE`, `THREAD_CREATE/UPDATE`, and `INTERACTION_CREATE` events arrive via a dedicated
//! background Gateway thread pushing into an `mpsc::Receiver<DiscordEvent>` drained each `baldricd` tick.

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::io::Read;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{connect, Message as WsMessage};
use uuid::Uuid;

use crate::telegram::{encode_multipart, SlidingWindowRateLimiter};

pub const DISCORD_API_BASE: &str = "https://discord.com/api/v10";
pub const DISCORD_MESSAGE_MAX_CHARS: usize = 1900;
pub const DISCORD_DOCUMENT_MAX_BYTES: usize = 10 * 1024 * 1024;
pub const DISCORD_CUSTOM_ID_MAX_BYTES: usize = 100;

/// Gateway intents: GUILDS (1<<0) | GUILD_MESSAGES (1<<9) | DIRECT_MESSAGES (1<<12) | MESSAGE_CONTENT (1<<15)
pub const DISCORD_GATEWAY_INTENTS: u64 = (1 << 0) | (1 << 9) | (1 << 12) | (1 << 15);

#[derive(Debug, Clone)]
pub struct DiscordAttachment {
    pub url: String,
    pub filename: String,
    pub size: u64,
}

#[derive(Debug, Clone)]
pub enum DiscordEvent {
    Ready {
        session_id: String,
        resumed: bool,
    },
    MessageCreate {
        message_id: String,
        channel_id: String,
        parent_id: Option<String>,
        thread_name: Option<String>,
        guild_id: Option<String>,
        author_id: String,
        content: String,
        attachments: Vec<DiscordAttachment>,
        timestamp: Option<String>,
    },
    InteractionButton {
        interaction_id: String,
        interaction_token: String,
        channel_id: String,
        guild_id: Option<String>,
        user_id: String,
        custom_id: String,
        message_content: String,
    },
    ThreadUpdate {
        thread_id: String,
        parent_id: Option<String>,
        name: String,
        archived: bool,
    },
}

/// Split markdown text into Discord-safe chunks (`<= max_len` chars), closing and reopening
/// fenced code blocks across chunk boundaries so code formatting never breaks.
pub fn chunk_discord_markdown(text: &str, max_len: usize) -> Vec<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if trimmed.chars().count() <= max_len {
        return vec![trimmed.to_string()];
    }

    let safe_limit = max_len.saturating_sub(24).max(100);
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut open_fence: Option<String> = None;

    for line in trimmed.split('\n') {
        let line_len = line.chars().count() + 1;
        if !current.is_empty() && current.chars().count() + line_len > safe_limit {
            if open_fence.is_some() {
                current.push_str("\n```");
            }
            chunks.push(current.trim_end().to_string());
            current = String::new();
            if let Some(ref fence_hdr) = open_fence {
                current.push_str(fence_hdr);
                current.push('\n');
            }
        }

        // If a single line is longer than safe_limit, split it cleanly by characters
        if line.chars().count() > safe_limit {
            let mut rem = line;
            while !rem.is_empty() {
                let avail = safe_limit.saturating_sub(current.chars().count()).max(40);
                let byte_end = rem
                    .char_indices()
                    .nth(avail)
                    .map(|(idx, _)| idx)
                    .unwrap_or(rem.len());
                current.push_str(&rem[..byte_end]);
                rem = &rem[byte_end..];
                if !rem.is_empty() {
                    if open_fence.is_some() {
                        current.push_str("\n```");
                    }
                    chunks.push(current.trim_end().to_string());
                    current = String::new();
                    if let Some(ref fence_hdr) = open_fence {
                        current.push_str(fence_hdr);
                        current.push('\n');
                    }
                }
            }
            current.push('\n');
        } else {
            current.push_str(line);
            current.push('\n');
        }

        let trimmed_line = line.trim_start();
        if trimmed_line.starts_with("```") {
            if open_fence.is_some() {
                open_fence = None;
            } else {
                open_fence = Some(trimmed_line.to_string());
            }
        }
    }

    if !current.trim().is_empty() {
        chunks.push(current.trim_end().to_string());
    }
    chunks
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

/// Build Discord Message Components (ActionRow with Approve/Reject buttons), respecting the 100-byte custom_id cap.
pub fn approval_components(task_slug: &str, outbox_id: Option<i64>) -> Value {
    let mut approve_cb = format!("approve:{task_slug}");
    let mut reject_cb = format!("reject:{task_slug}");
    if approve_cb.len() > DISCORD_CUSTOM_ID_MAX_BYTES {
        if let Some(oid) = outbox_id {
            approve_cb = format!("approve_ob:{oid}");
            reject_cb = format!("reject_ob:{oid}");
        } else {
            let max_slug_bytes = DISCORD_CUSTOM_ID_MAX_BYTES - "approve:".len();
            let short = truncate_utf8(task_slug, max_slug_bytes);
            approve_cb = format!("approve:{short}");
            reject_cb = format!("reject:{short}");
        }
    }
    json!([{
        "type": 1,
        "components": [
            {
                "type": 2,
                "style": 3,
                "label": "Approve",
                "custom_id": approve_cb
            },
            {
                "type": 2,
                "style": 4,
                "label": "Reject",
                "custom_id": reject_cb
            }
        ]
    }])
}

/// Build Discord Message Components (ActionRow with 👍 Interesting / 👎 Pass buttons) for proactive Sparks.
pub fn spark_components(spark_id: &str) -> Value {
    let like_cb = format!("spark_like:{spark_id}");
    let dismiss_cb = format!("spark_dismiss:{spark_id}");
    json!([{
        "type": 1,
        "components": [
            {
                "type": 2,
                "style": 3,
                "label": "👍 Interesting",
                "custom_id": like_cb
            },
            {
                "type": 2,
                "style": 2,
                "label": "👎 Pass",
                "custom_id": dismiss_cb
            }
        ]
    }])
}

/// URL-encode a Discord emoji for reaction endpoints (`/reactions/{emoji}/@me`).
///
/// Accepts Unicode emoji (e.g. `👍`, `👀`, `✅`), custom guild emoji in `name:id` form,
/// or Discord's markup form `<:name:id>` / `<a:name:id>`.
pub fn encode_discord_emoji(emoji: &str) -> Result<String> {
    let trimmed = emoji.trim();
    if trimmed.is_empty() {
        bail!("Discord reaction emoji cannot be empty");
    }
    let normalized = if trimmed.starts_with('<') && trimmed.ends_with('>') {
        let inner = &trimmed[1..trimmed.len() - 1];
        inner
            .strip_prefix("a:")
            .or_else(|| inner.strip_prefix(':'))
            .unwrap_or(inner)
            .trim()
    } else {
        trimmed
    };
    if normalized.is_empty() {
        bail!("Discord reaction emoji cannot be empty");
    }
    let mut out = String::with_capacity(normalized.len() * 3);
    for b in normalized.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b':') {
            out.push(*b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    Ok(out)
}

#[derive(Debug)]
pub struct DiscordHttpError {
    pub code: u16,
    pub detail: String,
    pub retry_after_ms: Option<u64>,
}

impl std::fmt::Display for DiscordHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Discord HTTP {}: {}", self.code, self.detail)
    }
}

impl std::error::Error for DiscordHttpError {}

pub trait DiscordTransport {
    fn enabled(&self) -> bool;
    fn allow_send(&mut self) -> bool;
    fn start_gateway(&mut self, stop_flag: Arc<AtomicBool>);
    fn stop_gateway(&mut self);
    fn drain_events(&mut self) -> Vec<DiscordEvent>;
    fn send_message(
        &self,
        channel_id: &str,
        text: &str,
        components: Option<&Value>,
    ) -> Result<Option<String>>;
    fn send_file(
        &self,
        channel_id: &str,
        file_path: &Path,
        caption: &str,
        components: Option<&Value>,
    ) -> Result<Option<String>>;
    fn download_attachment(
        &self,
        url: &str,
        dest_dir: &Path,
        suggested_name: Option<&str>,
    ) -> Result<PathBuf>;
    fn ack_interaction(
        &self,
        interaction_id: &str,
        interaction_token: &str,
        updated_content: &str,
    );
    fn rename_thread(&self, thread_id: &str, new_name: &str) -> Result<()>;
    fn create_thread(
        &self,
        parent_channel_id: &str,
        name: &str,
        initial_message: Option<&str>,
    ) -> Result<String>;
    fn fetch_messages_after(
        &self,
        channel_id: &str,
        after_message_id: &str,
        limit: usize,
    ) -> Result<Vec<Value>>;
    fn add_reaction(&self, channel_id: &str, message_id: &str, emoji: &str) -> Result<()>;
    fn remove_reaction(&self, channel_id: &str, message_id: &str, emoji: &str) -> Result<()>;
}

/// No-op Discord transport used when Discord is disabled or in Telegram-only tests.
#[derive(Default)]
pub struct NullDiscordTransport;

impl DiscordTransport for NullDiscordTransport {
    fn enabled(&self) -> bool {
        false
    }
    fn allow_send(&mut self) -> bool {
        false
    }
    fn start_gateway(&mut self, _stop_flag: Arc<AtomicBool>) {}
    fn stop_gateway(&mut self) {}
    fn drain_events(&mut self) -> Vec<DiscordEvent> {
        Vec::new()
    }
    fn send_message(
        &self,
        _channel_id: &str,
        _text: &str,
        _components: Option<&Value>,
    ) -> Result<Option<String>> {
        Ok(None)
    }
    fn send_file(
        &self,
        _channel_id: &str,
        _file_path: &Path,
        _caption: &str,
        _components: Option<&Value>,
    ) -> Result<Option<String>> {
        Ok(None)
    }
    fn download_attachment(
        &self,
        _url: &str,
        _dest_dir: &Path,
        _suggested_name: Option<&str>,
    ) -> Result<PathBuf> {
        bail!("Discord transport is disabled")
    }
    fn ack_interaction(&self, _id: &str, _token: &str, _updated_content: &str) {}
    fn rename_thread(&self, _thread_id: &str, _new_name: &str) -> Result<()> {
        bail!("Discord transport is disabled")
    }
    fn create_thread(
        &self,
        _parent_channel_id: &str,
        _name: &str,
        _initial_message: Option<&str>,
    ) -> Result<String> {
        bail!("Discord transport is disabled")
    }
    fn fetch_messages_after(
        &self,
        _channel_id: &str,
        _after_message_id: &str,
        _limit: usize,
    ) -> Result<Vec<Value>> {
        Ok(Vec::new())
    }
    fn add_reaction(&self, _channel_id: &str, _message_id: &str, _emoji: &str) -> Result<()> {
        Ok(())
    }
    fn remove_reaction(&self, _channel_id: &str, _message_id: &str, _emoji: &str) -> Result<()> {
        Ok(())
    }
}

pub struct DiscordClient {
    enabled_flag: bool,
    bot_token: String,
    allowed_guild_id: String,
    allowed_user_id: String,
    rate_limiter: SlidingWindowRateLimiter,
    base_url: String,
    rx: Option<Mutex<Receiver<DiscordEvent>>>,
    gateway_handle: Option<JoinHandle<()>>,
}

impl DiscordClient {
    pub fn new(
        enabled_flag: bool,
        bot_token: String,
        allowed_guild_id: String,
        allowed_user_id: String,
        rate_limit_max: usize,
        rate_limit_window_sec: f64,
    ) -> Self {
        Self {
            enabled_flag,
            bot_token,
            allowed_guild_id: allowed_guild_id.trim().to_string(),
            allowed_user_id: allowed_user_id.trim().to_string(),
            rate_limiter: SlidingWindowRateLimiter::new(rate_limit_max, rate_limit_window_sec),
            base_url: DISCORD_API_BASE.to_string(),
            rx: None,
            gateway_handle: None,
        }
    }

    fn auth_header(&self) -> String {
        format!("Bot {}", self.bot_token)
    }

    fn parse_ureq_response(
        method: &str,
        resp: Result<ureq::Response, ureq::Error>,
    ) -> Result<Value> {
        match resp {
            Ok(r) => {
                if r.status() == 204 {
                    return Ok(Value::Null);
                }
                let text = r.into_string().unwrap_or_default();
                if text.trim().is_empty() {
                    return Ok(Value::Null);
                }
                let parsed: Value = serde_json::from_str(&text)
                    .with_context(|| format!("Discord invalid JSON on {method}"))?;
                Ok(parsed)
            }
            Err(ureq::Error::Status(code, r)) => {
                let raw = r.into_string().unwrap_or_default();
                let parsed = serde_json::from_str::<Value>(&raw).ok();
                let detail = parsed
                    .as_ref()
                    .and_then(|v| v.get("message").and_then(|d| d.as_str()).map(str::to_string))
                    .unwrap_or_else(|| raw.chars().take(240).collect());
                let retry_after_ms = parsed
                    .as_ref()
                    .and_then(|v| v.get("retry_after").and_then(|d| d.as_f64()))
                    .map(|secs| (secs * 1000.0).ceil() as u64);
                Err(DiscordHttpError {
                    code,
                    detail,
                    retry_after_ms,
                }
                .into())
            }
            Err(e) => Err(e.into()),
        }
    }

    fn request_json(
        &self,
        http_method: &str,
        path: &str,
        payload: Option<&Value>,
        timeout_sec: u64,
    ) -> Result<Value> {
        let url = format!("{}{path}", self.base_url);
        for attempt in 0..2 {
            let req = match http_method {
                "GET" => ureq::get(&url),
                "POST" => ureq::post(&url),
                "PUT" => ureq::put(&url),
                "PATCH" => ureq::patch(&url),
                "DELETE" => ureq::delete(&url),
                _ => ureq::post(&url),
            }
            .timeout(Duration::from_secs(timeout_sec))
            .set("Authorization", &self.auth_header())
            .set("User-Agent", "DiscordBot (baldric, 0.2)");

            let resp = match payload {
                Some(body) => req
                    .set("Content-Type", "application/json")
                    .send_json(body.clone()),
                None => req.call(),
            };
            match Self::parse_ureq_response(path, resp) {
                Ok(v) => return Ok(v),
                Err(e) if attempt == 0 => {
                    if let Some(derr) = e.downcast_ref::<DiscordHttpError>() {
                        if derr.code == 429 {
                            let wait_ms = derr.retry_after_ms.unwrap_or(1000).min(5000);
                            thread::sleep(Duration::from_millis(wait_ms));
                            continue;
                        }
                    }
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        bail!("Discord request failed after retry: {path}")
    }

    fn fetch_gateway_url(&self) -> Result<String> {
        let v = self.request_json("GET", "/gateway/bot", None, 15)?;
        let url = v
            .get("url")
            .and_then(|u| u.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("wss://gateway.discord.gg");
        Ok(format!("{}/?v=10&encoding=json", url.trim_end_matches('/')))
    }

    pub fn get_channel_info(&self, channel_id: &str) -> Result<Value> {
        self.request_json("GET", &format!("/channels/{channel_id}"), None, 15)
    }
}

fn fetch_channel_meta_sync(
    base_url: &str,
    bot_token: &str,
    channel_id: &str,
) -> Option<(Option<String>, String)> {
    let url = format!("{base_url}/channels/{channel_id}");
    let resp = ureq::get(&url)
        .timeout(Duration::from_secs(10))
        .set("Authorization", &format!("Bot {bot_token}"))
        .set("User-Agent", "DiscordBot (baldric, 0.2)")
        .call()
        .ok()?;
    let v: Value = resp.into_json().ok()?;
    let parent_id = v
        .get("parent_id")
        .and_then(|p| p.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let name = v
        .get("name")
        .and_then(|n| n.as_str())
        .unwrap_or("")
        .to_string();
    Some((parent_id, name))
}

fn set_ws_read_timeout(stream: &mut MaybeTlsStream<TcpStream>, dur: Duration) {
    match stream {
        MaybeTlsStream::Plain(tcp) => {
            let _ = tcp.set_read_timeout(Some(dur));
        }
        MaybeTlsStream::NativeTls(tls) => {
            let _ = tls.get_ref().set_read_timeout(Some(dur));
        }
        _ => {}
    }
}

fn run_gateway_loop(
    base_url: String,
    bot_token: String,
    allowed_guild_id: String,
    allowed_user_id: String,
    tx: Sender<DiscordEvent>,
    stop_flag: Arc<AtomicBool>,
) {
    let mut session_id: Option<String> = None;
    let mut resume_url: Option<String> = None;
    let mut seq: Option<u64> = None;
    let mut backoff_sec: u64 = 1;
    // Cache channel_id -> (parent_id, name) from GUILD_CREATE / THREAD_CREATE / THREAD_UPDATE / REST
    let mut channel_cache: HashMap<String, (Option<String>, String)> = HashMap::new();

    while !stop_flag.load(Ordering::Relaxed) {
        let ws_url = if let Some(ref rurl) = resume_url {
            if session_id.is_some() {
                format!("{}/?v=10&encoding=json", rurl.trim_end_matches('/'))
            } else {
                "wss://gateway.discord.gg/?v=10&encoding=json".to_string()
            }
        } else {
            let tmp_client = DiscordClient::new(true, bot_token.clone(), String::new(), String::new(), 5, 5.0);
            tmp_client
                .fetch_gateway_url()
                .unwrap_or_else(|_| "wss://gateway.discord.gg/?v=10&encoding=json".to_string())
        };

        let (mut socket, _) = match connect(&ws_url) {
            Ok(pair) => pair,
            Err(e) => {
                eprintln!("[baldricd] Discord Gateway connect error: {e} (retrying in {backoff_sec}s)");
                for _ in 0..(backoff_sec * 4) {
                    if stop_flag.load(Ordering::Relaxed) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(250));
                }
                backoff_sec = (backoff_sec * 2).min(30);
                continue;
            }
        };

        set_ws_read_timeout(socket.get_mut(), Duration::from_millis(250));
        backoff_sec = 1;

        let mut heartbeat_interval_ms: Option<u64> = None;
        let mut last_heartbeat = Instant::now();
        let mut awaiting_ack = false;

        while !stop_flag.load(Ordering::Relaxed) {
            if let Some(hb_ms) = heartbeat_interval_ms {
                if last_heartbeat.elapsed() >= Duration::from_millis(hb_ms) {
                    if awaiting_ack {
                        eprintln!("[baldricd] Discord Gateway heartbeat ACK missed; reconnecting...");
                        break;
                    }
                    let hb = json!({"op": 1, "d": seq});
                    if socket.send(WsMessage::Text(hb.to_string())).is_err() {
                        break;
                    }
                    last_heartbeat = Instant::now();
                    awaiting_ack = true;
                }
            }

            let msg = match socket.read() {
                Ok(m) => m,
                Err(tungstenite::Error::Io(ref io_err))
                    if matches!(
                        io_err.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(e) => {
                    eprintln!("[baldricd] Discord Gateway read error: {e}");
                    break;
                }
            };

            let raw_text = match msg {
                WsMessage::Text(t) => t,
                WsMessage::Ping(p) => {
                    let _ = socket.send(WsMessage::Pong(p));
                    continue;
                }
                WsMessage::Close(frame) => {
                    if let Some(cf) = frame {
                        let code: u16 = cf.code.into();
                        // Non-resumable close codes (4004 auth failed, 4010-4014 invalid intents/shard)
                        if matches!(code, 4004 | 4010..=4014) {
                            eprintln!(
                                "[baldricd] Discord Gateway fatal close code {code}: {}",
                                cf.reason
                            );
                            return;
                        }
                    }
                    break;
                }
                _ => continue,
            };

            let Ok(payload) = serde_json::from_str::<Value>(&raw_text) else {
                continue;
            };
            if let Some(s) = payload.get("s").and_then(|v| v.as_u64()) {
                seq = Some(s);
            }
            let op = payload.get("op").and_then(|v| v.as_u64()).unwrap_or(99);
            match op {
                10 => {
                    // Hello
                    let interval = payload
                        .pointer("/d/heartbeat_interval")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(41250);
                    heartbeat_interval_ms = Some(interval);
                    last_heartbeat = Instant::now();
                    awaiting_ack = false;

                    let auth_payload = if let (Some(ref sid), Some(s)) = (&session_id, seq) {
                        json!({
                            "op": 6,
                            "d": {
                                "token": bot_token,
                                "session_id": sid,
                                "seq": s
                            }
                        })
                    } else {
                        json!({
                            "op": 2,
                            "d": {
                                "token": bot_token,
                                "intents": DISCORD_GATEWAY_INTENTS,
                                "properties": {
                                    "os": "macos",
                                    "browser": "baldric",
                                    "device": "baldric"
                                }
                            }
                        })
                    };
                    if socket.send(WsMessage::Text(auth_payload.to_string())).is_err() {
                        break;
                    }
                }
                1 => {
                    // Immediate heartbeat requested
                    let hb = json!({"op": 1, "d": seq});
                    let _ = socket.send(WsMessage::Text(hb.to_string()));
                    last_heartbeat = Instant::now();
                }
                11 => {
                    awaiting_ack = false;
                }
                7 => {
                    // Reconnect requested by Discord
                    break;
                }
                9 => {
                    // Invalid Session
                    let resumable = payload.get("d").and_then(|v| v.as_bool()).unwrap_or(false);
                    if !resumable {
                        session_id = None;
                        resume_url = None;
                        seq = None;
                    }
                    thread::sleep(Duration::from_secs(2));
                    break;
                }
                0 => {
                    // Dispatch event
                    let event_name = payload.get("t").and_then(|v| v.as_str()).unwrap_or("");
                    let d = payload.get("d").unwrap_or(&Value::Null);
                    match event_name {
                        "READY" => {
                            session_id = d
                                .get("session_id")
                                .and_then(|v| v.as_str())
                                .map(str::to_string);
                            resume_url = d
                                .get("resume_gateway_url")
                                .and_then(|v| v.as_str())
                                .map(str::to_string);
                            let _ = tx.send(DiscordEvent::Ready {
                                session_id: session_id.clone().unwrap_or_default(),
                                resumed: false,
                            });
                        }
                        "RESUMED" => {
                            let _ = tx.send(DiscordEvent::Ready {
                                session_id: session_id.clone().unwrap_or_default(),
                                resumed: true,
                            });
                        }
                        "GUILD_CREATE" => {
                            for key in ["channels", "threads"] {
                                if let Some(arr) = d.get(key).and_then(|v| v.as_array()) {
                                    for ch in arr {
                                        if let Some(cid) = ch.get("id").and_then(|v| v.as_str()) {
                                            let pid = ch
                                                .get("parent_id")
                                                .and_then(|v| v.as_str())
                                                .filter(|s| !s.is_empty())
                                                .map(str::to_string);
                                            let name = ch
                                                .get("name")
                                                .and_then(|v| v.as_str())
                                                .unwrap_or("")
                                                .to_string();
                                            channel_cache.insert(cid.to_string(), (pid, name));
                                        }
                                    }
                                }
                            }
                        }
                        "CHANNEL_CREATE" | "CHANNEL_UPDATE" => {
                            if let Some(cid) = d.get("id").and_then(|v| v.as_str()) {
                                let pid = d
                                    .get("parent_id")
                                    .and_then(|v| v.as_str())
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string);
                                let name = d
                                    .get("name")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                channel_cache.insert(cid.to_string(), (pid, name));
                            }
                        }
                        "THREAD_CREATE" | "THREAD_UPDATE" => {
                            if let Some(tid) = d.get("id").and_then(|v| v.as_str()) {
                                let guild_ok = allowed_guild_id.is_empty()
                                    || d.get("guild_id").and_then(|v| v.as_str())
                                        == Some(allowed_guild_id.as_str());
                                let pid = d
                                    .get("parent_id")
                                    .and_then(|v| v.as_str())
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string);
                                let name = d
                                    .get("name")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string();
                                let archived = d
                                    .pointer("/thread_metadata/archived")
                                    .and_then(|v| v.as_bool())
                                    .unwrap_or(false);
                                channel_cache.insert(tid.to_string(), (pid.clone(), name.clone()));
                                if guild_ok {
                                    let _ = tx.send(DiscordEvent::ThreadUpdate {
                                        thread_id: tid.to_string(),
                                        parent_id: pid,
                                        name,
                                        archived,
                                    });
                                }
                            }
                        }
                        "MESSAGE_CREATE" => {
                            if d.pointer("/author/bot").and_then(|v| v.as_bool()) == Some(true) {
                                continue;
                            }
                            let guild_id = d
                                .get("guild_id")
                                .and_then(|v| v.as_str())
                                .map(str::to_string);
                            if !allowed_guild_id.is_empty()
                                && guild_id.as_deref() != Some(allowed_guild_id.as_str())
                            {
                                continue;
                            }
                            let author_id = d
                                .pointer("/author/id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            if !allowed_user_id.is_empty() && author_id != allowed_user_id {
                                continue;
                            }
                            let Some(channel_id) =
                                d.get("channel_id").and_then(|v| v.as_str()).map(str::to_string)
                            else {
                                continue;
                            };
                            let Some(message_id) =
                                d.get("id").and_then(|v| v.as_str()).map(str::to_string)
                            else {
                                continue;
                            };

                            if !channel_cache.contains_key(&channel_id) {
                                if let Some(meta) =
                                    fetch_channel_meta_sync(&base_url, &bot_token, &channel_id)
                                {
                                    channel_cache.insert(channel_id.clone(), meta);
                                }
                            }
                            let (parent_id, thread_name) = channel_cache
                                .get(&channel_id)
                                .cloned()
                                .map(|(p, n)| {
                                    (p, if n.is_empty() { None } else { Some(n) })
                                })
                                .unwrap_or((None, None));

                            let content = d
                                .get("content")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let attachments = d
                                .get("attachments")
                                .and_then(|v| v.as_array())
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|a| {
                                            let url = a.get("url")?.as_str()?.to_string();
                                            let filename = a
                                                .get("filename")
                                                .and_then(|v| v.as_str())
                                                .unwrap_or("attachment")
                                                .to_string();
                                            let size =
                                                a.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
                                            Some(DiscordAttachment {
                                                url,
                                                filename,
                                                size,
                                            })
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            let timestamp = d
                                .get("timestamp")
                                .and_then(|v| v.as_str())
                                .map(str::to_string);

                            let _ = tx.send(DiscordEvent::MessageCreate {
                                message_id,
                                channel_id,
                                parent_id,
                                thread_name,
                                guild_id,
                                author_id,
                                content,
                                attachments,
                                timestamp,
                            });
                        }
                        "INTERACTION_CREATE" => {
                            // Type 3 = MESSAGE_COMPONENT (Button click)
                            let itype = d.get("type").and_then(|v| v.as_u64()).unwrap_or(0);
                            if itype != 3 {
                                continue;
                            }
                            let guild_id = d
                                .get("guild_id")
                                .and_then(|v| v.as_str())
                                .map(str::to_string);
                            if !allowed_guild_id.is_empty()
                                && guild_id.as_deref() != Some(allowed_guild_id.as_str())
                            {
                                continue;
                            }
                            let user_id = d
                                .pointer("/member/user/id")
                                .or_else(|| d.pointer("/user/id"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            if !allowed_user_id.is_empty() && user_id != allowed_user_id {
                                continue;
                            }
                            let interaction_id = d
                                .get("id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let interaction_token = d
                                .get("token")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let channel_id = d
                                .get("channel_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let custom_id = d
                                .pointer("/data/custom_id")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let message_content = d
                                .pointer("/message/content")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            if !interaction_id.is_empty() && !custom_id.is_empty() {
                                let _ = tx.send(DiscordEvent::InteractionButton {
                                    interaction_id,
                                    interaction_token,
                                    channel_id,
                                    guild_id,
                                    user_id,
                                    custom_id,
                                    message_content,
                                });
                            }
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
    }
}

impl DiscordTransport for DiscordClient {
    fn enabled(&self) -> bool {
        self.enabled_flag && !self.bot_token.is_empty()
    }

    fn allow_send(&mut self) -> bool {
        self.rate_limiter.allow()
    }

    fn start_gateway(&mut self, stop_flag: Arc<AtomicBool>) {
        if !self.enabled() || self.gateway_handle.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        self.rx = Some(Mutex::new(rx));
        let base_url = self.base_url.clone();
        let token = self.bot_token.clone();
        let guild = self.allowed_guild_id.clone();
        let user = self.allowed_user_id.clone();
        let handle = thread::Builder::new()
            .name("baldric-discord-gw".into())
            .spawn(move || {
                run_gateway_loop(base_url, token, guild, user, tx, stop_flag);
            })
            .ok();
        self.gateway_handle = handle;
    }

    fn stop_gateway(&mut self) {
        if let Some(h) = self.gateway_handle.take() {
            let _ = h.join();
        }
    }

    fn drain_events(&mut self) -> Vec<DiscordEvent> {
        let mut out = Vec::new();
        if let Some(ref rx_mtx) = self.rx {
            if let Ok(rx) = rx_mtx.lock() {
                while let Ok(ev) = rx.try_recv() {
                    out.push(ev);
                }
            }
        }
        out
    }

    fn send_message(
        &self,
        channel_id: &str,
        text: &str,
        components: Option<&Value>,
    ) -> Result<Option<String>> {
        if !self.enabled() || text.trim().is_empty() || channel_id.trim().is_empty() {
            return Ok(None);
        }
        let chunks = chunk_discord_markdown(text, DISCORD_MESSAGE_MAX_CHARS);
        let mut last_id = None;
        let path = format!("/channels/{}/messages", channel_id.trim());
        for (idx, chunk) in chunks.iter().enumerate() {
            let mut payload = json!({ "content": chunk });
            if let Some(comp) = components {
                if idx == chunks.len() - 1 {
                    payload["components"] = comp.clone();
                }
            }
            let res = self.request_json("POST", &path, Some(&payload), 15)?;
            if let Some(mid) = res.get("id").and_then(|v| v.as_str()) {
                last_id = Some(mid.to_string());
            }
        }
        Ok(last_id)
    }

    fn send_file(
        &self,
        channel_id: &str,
        file_path: &Path,
        caption: &str,
        components: Option<&Value>,
    ) -> Result<Option<String>> {
        if !self.enabled() || channel_id.trim().is_empty() {
            return Ok(None);
        }
        if !file_path.is_file() {
            bail!("Discord file not found: {}", file_path.display());
        }
        let content = fs::read(file_path)
            .with_context(|| format!("failed to read {}", file_path.display()))?;
        if content.is_empty() {
            bail!("Discord file is empty: {}", file_path.display());
        }
        if content.len() > DISCORD_DOCUMENT_MAX_BYTES {
            bail!(
                "Discord file exceeds 10 MB free-tier limit ({} bytes): {}",
                content.len(),
                file_path.display()
            );
        }

        let filename = file_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "attachment".into());
        let content_type = mime_guess::from_path(file_path)
            .first_or_octet_stream()
            .essence_str()
            .to_string();

        let mut clean_caption = caption.trim().to_string();
        if clean_caption.chars().count() > DISCORD_MESSAGE_MAX_CHARS {
            self.send_message(channel_id, &clean_caption, None)?;
            clean_caption = filename.clone();
        }

        let mut payload_json = json!({});
        if !clean_caption.is_empty() {
            payload_json["content"] = Value::String(clean_caption);
        }
        if let Some(comp) = components {
            payload_json["components"] = comp.clone();
        }

        let fields = vec![("payload_json".into(), serde_json::to_string(&payload_json)?)];
        let (body, boundary) =
            encode_multipart(&fields, "files[0]", &filename, &content, &content_type);
        let url = format!("{}/channels/{}/messages", self.base_url, channel_id.trim());
        let resp = ureq::post(&url)
            .timeout(Duration::from_secs(45))
            .set("Authorization", &self.auth_header())
            .set("User-Agent", "DiscordBot (baldric, 0.2)")
            .set(
                "Content-Type",
                &format!("multipart/form-data; boundary={boundary}"),
            )
            .send_bytes(&body);
        let parsed = Self::parse_ureq_response("send_file", resp)?;
        Ok(parsed.get("id").and_then(|v| v.as_str()).map(str::to_string))
    }

    fn download_attachment(
        &self,
        url: &str,
        dest_dir: &Path,
        suggested_name: Option<&str>,
    ) -> Result<PathBuf> {
        let raw_name = suggested_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|s| Path::new(s).file_name().and_then(|n| n.to_str()))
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

        let resp = ureq::get(url)
            .timeout(Duration::from_secs(60))
            .set("User-Agent", "DiscordBot (baldric, 0.2)")
            .call()
            .map_err(|e| anyhow::anyhow!("Discord attachment download failed: {e}"))?;

        let mut buf = Vec::new();
        resp.into_reader()
            .take((DISCORD_DOCUMENT_MAX_BYTES + 1) as u64)
            .read_to_end(&mut buf)
            .context("failed to read Discord attachment stream")?;
        if buf.len() > DISCORD_DOCUMENT_MAX_BYTES {
            bail!("Discord attachment exceeds 10 MB download limit");
        }

        fs::create_dir_all(dest_dir)
            .with_context(|| format!("failed to create inbox dir {}", dest_dir.display()))?;
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let short_id = &Uuid::new_v4().simple().to_string()[..8];
        let dest_path = dest_dir.join(format!("dc-{ts}-{short_id}-{clean_name}"));
        fs::write(&dest_path, &buf).with_context(|| {
            format!("failed to write Discord attachment {}", dest_path.display())
        })?;
        Ok(dest_path)
    }

    fn ack_interaction(
        &self,
        interaction_id: &str,
        interaction_token: &str,
        updated_content: &str,
    ) {
        if !self.enabled() {
            return;
        }
        // Type 7 = UPDATE_MESSAGE: updates content and removes buttons so it can't be double-clicked
        let payload = json!({
            "type": 7,
            "data": {
                "content": updated_content,
                "components": []
            }
        });
        let path = format!("/interactions/{interaction_id}/{interaction_token}/callback");
        let _ = self.request_json("POST", &path, Some(&payload), 10);
    }

    fn rename_thread(&self, thread_id: &str, new_name: &str) -> Result<()> {
        if !self.enabled() {
            bail!("Discord client not configured");
        }
        let clean: String = new_name.trim().chars().take(100).collect();
        if clean.is_empty() {
            bail!("Thread name cannot be empty");
        }
        let payload = json!({ "name": clean, "archived": false });
        let _ = self.request_json("PATCH", &format!("/channels/{}", thread_id.trim()), Some(&payload), 15)?;
        Ok(())
    }

    fn create_thread(
        &self,
        parent_channel_id: &str,
        name: &str,
        initial_message: Option<&str>,
    ) -> Result<String> {
        if !self.enabled() {
            bail!("Discord client not configured");
        }
        let clean: String = name.trim().chars().take(100).collect();
        let mut payload = json!({
            "name": if clean.is_empty() { "New Thread".to_string() } else { clean },
            "auto_archive_duration": 10080, // 7 days
        });
        if let Some(msg) = initial_message.filter(|s| !s.trim().is_empty()) {
            // Forum channels require `message: { content }`; text channels ignore or accept type=11
            payload["message"] = json!({ "content": msg.trim() });
        } else {
            payload["type"] = json!(11); // PUBLIC_THREAD
        }
        let res = self.request_json(
            "POST",
            &format!("/channels/{}/threads", parent_channel_id.trim()),
            Some(&payload),
            15,
        )?;
        res.get("id")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .ok_or_else(|| anyhow::anyhow!("Discord create_thread response missing id: {res}"))
    }

    fn fetch_messages_after(
        &self,
        channel_id: &str,
        after_message_id: &str,
        limit: usize,
    ) -> Result<Vec<Value>> {
        if !self.enabled() || channel_id.trim().is_empty() || after_message_id.trim().is_empty() {
            return Ok(Vec::new());
        }
        let lim = limit.clamp(1, 50);
        let path = format!(
            "/channels/{}/messages?after={}&limit={lim}",
            channel_id.trim(),
            after_message_id.trim()
        );
        let v = self.request_json("GET", &path, None, 15)?;
        Ok(v.as_array().cloned().unwrap_or_default())
    }

    fn add_reaction(&self, channel_id: &str, message_id: &str, emoji: &str) -> Result<()> {
        if !self.enabled() {
            bail!("Discord client not configured");
        }
        let cid = channel_id.trim();
        let mid = message_id.trim();
        if cid.is_empty() || mid.is_empty() {
            bail!("Discord add_reaction requires non-empty channel_id and message_id");
        }
        let encoded = encode_discord_emoji(emoji)?;
        let path = format!("/channels/{cid}/messages/{mid}/reactions/{encoded}/@me");
        let _ = self.request_json("PUT", &path, None, 15)?;
        Ok(())
    }

    fn remove_reaction(&self, channel_id: &str, message_id: &str, emoji: &str) -> Result<()> {
        if !self.enabled() {
            bail!("Discord client not configured");
        }
        let cid = channel_id.trim();
        let mid = message_id.trim();
        if cid.is_empty() || mid.is_empty() {
            bail!("Discord remove_reaction requires non-empty channel_id and message_id");
        }
        let encoded = encode_discord_emoji(emoji)?;
        let path = format!("/channels/{cid}/messages/{mid}/reactions/{encoded}/@me");
        let _ = self.request_json("DELETE", &path, None, 15)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discord_markdown_chunker_preserves_code_fences() {
        let mut body = String::from("Intro line\n```rust\n");
        for i in 0..80 {
            body.push_str(&format!("let var_{i} = \"some value for testing chunking\";\n"));
        }
        body.push_str("```\nOutro line");
        let chunks = chunk_discord_markdown(&body, 600);
        assert!(chunks.len() >= 3);
        for c in &chunks {
            assert!(c.chars().count() <= 600);
            // Every chunk must have balanced ``` fences!
            let fence_count = c.matches("```").count();
            assert_eq!(fence_count % 2, 0, "Unbalanced fences in chunk:\n{c}");
        }
        assert!(chunks[1].starts_with("```rust\n"));
    }

    #[test]
    fn discord_approval_components_respects_100_byte_cap() {
        let short = approval_components("20261214-short", Some(42));
        assert_eq!(short[0]["components"][0]["custom_id"], "approve:20261214-short");
        assert_eq!(short[0]["components"][1]["custom_id"], "reject:20261214-short");

        let huge_slug = "a".repeat(120);
        let ob = approval_components(&huge_slug, Some(99));
        assert_eq!(ob[0]["components"][0]["custom_id"], "approve_ob:99");
        assert_eq!(ob[0]["components"][1]["custom_id"], "reject_ob:99");
    }

    #[test]
    fn discord_emoji_url_encoding_handles_unicode_and_custom() {
        assert_eq!(encode_discord_emoji("👍").unwrap(), "%F0%9F%91%8D");
        assert_eq!(encode_discord_emoji(" 👀 ").unwrap(), "%F0%9F%91%80");
        assert_eq!(encode_discord_emoji("❤️").unwrap(), "%E2%9D%A4%EF%B8%8F");
        assert_eq!(
            encode_discord_emoji("<:baldric:1234567890>").unwrap(),
            "baldric:1234567890"
        );
        assert_eq!(
            encode_discord_emoji("<a:spin:9876543210>").unwrap(),
            "spin:9876543210"
        );
        assert_eq!(encode_discord_emoji("custom_ok:42").unwrap(), "custom_ok:42");
        assert!(encode_discord_emoji("   ").is_err());
        assert!(encode_discord_emoji("<>").is_err());
    }
}
