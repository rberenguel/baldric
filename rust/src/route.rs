//! Surface-agnostic chat routing primitives (`ChatSurface`, `RouteId`, `InboundMessage`, `InboundAction`).
//!
//! Unifies Telegram forum threads (`tg:<id>` / `tg:general`, backward-compatible with bare numeric `<id>`)
//! and Discord channels/threads (`dc:<snowflake>`) so `baldricd`, `baldric.db`, prompts, and CLI
//! share a single routing and patch-through pipeline.

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChatSurface {
    Telegram,
    Discord,
}

impl ChatSurface {
    pub fn as_str(&self) -> &'static str {
        match self {
            ChatSurface::Telegram => "telegram",
            ChatSurface::Discord => "discord",
        }
    }

    pub fn display_name(&self) -> &'static str {
        match self {
            ChatSurface::Telegram => "Telegram",
            ChatSurface::Discord => "Discord",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s.trim().to_lowercase().as_str() {
            "telegram" | "tg" => Some(ChatSurface::Telegram),
            "discord" | "dc" => Some(ChatSurface::Discord),
            _ => None,
        }
    }
}

impl fmt::Display for ChatSurface {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Canonical address of a chat destination (Telegram General/thread or Discord channel/thread).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RouteId {
    surface: ChatSurface,
    channel_id: String,
}

impl RouteId {
    /// Construct a Telegram route (`tg:<tid>` for positive thread_id, else `tg:general`).
    pub fn telegram(thread_id: Option<i64>) -> Self {
        match thread_id.filter(|&id| id > 0) {
            Some(tid) => Self {
                surface: ChatSurface::Telegram,
                channel_id: tid.to_string(),
            },
            None => Self {
                surface: ChatSurface::Telegram,
                channel_id: "general".to_string(),
            },
        }
    }

    /// Construct a Discord channel or thread route (`dc:<snowflake>`).
    pub fn discord(channel_id: impl Into<String>) -> Self {
        Self {
            surface: ChatSurface::Discord,
            channel_id: channel_id.into().trim().to_string(),
        }
    }

    /// Parse a route string. Accepts:
    /// - `"tg:265"` or `"telegram:265"` -> Telegram thread 265
    /// - `"tg:general"` or `"telegram:general"` -> Telegram General chat
    /// - `"265"` (legacy bare integer) -> Telegram thread 265
    /// - `"dc:1317420891234567890"` or `"discord:1317420891234567890"` -> Discord channel/thread
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        if s.is_empty() {
            bail!("empty route_id");
        }
        if let Some((prefix, rest)) = s.split_once(':') {
            let rest = rest.trim();
            match prefix.trim().to_lowercase().as_str() {
                "tg" | "telegram" => {
                    if rest.eq_ignore_ascii_case("general") || rest == "0" || rest.is_empty() {
                        return Ok(Self::telegram(None));
                    }
                    let tid = rest
                        .parse::<i64>()
                        .map_err(|_| anyhow::anyhow!("invalid Telegram thread_id in '{raw}'"))?;
                    if tid <= 0 {
                        return Ok(Self::telegram(None));
                    }
                    return Ok(Self::telegram(Some(tid)));
                }
                "dc" | "discord" => {
                    if rest.is_empty() || !rest.chars().all(|c| c.is_ascii_digit()) {
                        bail!("invalid Discord snowflake in '{raw}'");
                    }
                    return Ok(Self::discord(rest));
                }
                _ => bail!("unknown chat surface prefix in '{raw}' (expected tg: or dc:)"),
            }
        }
        // Legacy bare integer -> Telegram thread_id
        if let Ok(tid) = s.parse::<i64>() {
            return Ok(Self::telegram(if tid > 0 { Some(tid) } else { None }));
        }
        bail!("invalid route_id '{raw}' (expected integer, tg:<id>, or dc:<snowflake>)")
    }

    pub fn parse_opt(raw: &str) -> Option<Self> {
        Self::parse(raw).ok()
    }

    pub fn surface(&self) -> ChatSurface {
        self.surface
    }

    pub fn channel_id(&self) -> &str {
        &self.channel_id
    }

    /// Canonical string key stored in SQLite (`tg:265`, `tg:general`, `dc:1317...`).
    pub fn canonical(&self) -> String {
        match self.surface {
            ChatSurface::Telegram => format!("tg:{}", self.channel_id),
            ChatSurface::Discord => format!("dc:{}", self.channel_id),
        }
    }

    /// True if this is Telegram General chat (no specific forum thread).
    pub fn is_telegram_general(&self) -> bool {
        self.surface == ChatSurface::Telegram && self.channel_id == "general"
    }

    /// Extract Telegram numeric `message_thread_id` if this is a Telegram forum thread.
    pub fn telegram_thread_id(&self) -> Option<i64> {
        if self.surface == ChatSurface::Telegram {
            self.channel_id.parse::<i64>().ok().filter(|&id| id > 0)
        } else {
            None
        }
    }

    /// Extract Discord snowflake channel/thread ID if this is a Discord route.
    pub fn discord_channel_id(&self) -> Option<&str> {
        if self.surface == ChatSurface::Discord && !self.channel_id.is_empty() {
            Some(&self.channel_id)
        } else {
            None
        }
    }

    /// Value suitable for CLI `--thread <val>` and prompt `thread_id=<val>` tags.
    /// Returns bare numeric string `"265"` for Telegram threads (100% legacy compatibility),
    /// `None` for Telegram General, and `"dc:<snowflake>"` for Discord.
    pub fn cli_thread_arg(&self) -> Option<String> {
        match self.surface {
            ChatSurface::Telegram => self.telegram_thread_id().map(|id| id.to_string()),
            ChatSurface::Discord => Some(self.canonical()),
        }
    }

    /// JSON representation for `thread_id` field in events/CLI output:
    /// integer for Telegram threads, string `"dc:<snowflake>"` for Discord, Null for TG general.
    pub fn to_thread_json(&self) -> Value {
        match self.surface {
            ChatSurface::Telegram => match self.telegram_thread_id() {
                Some(tid) => json!(tid),
                None => Value::Null,
            },
            ChatSurface::Discord => Value::String(self.canonical()),
        }
    }

    /// Human-friendly label for prompts and status messages.
    pub fn display_label(&self) -> String {
        match self.surface {
            ChatSurface::Telegram => match self.telegram_thread_id() {
                Some(tid) => format!("Telegram thread #{tid}"),
                None => "Telegram General".to_string(),
            },
            ChatSurface::Discord => format!("Discord {}", self.canonical()),
        }
    }
}

impl fmt::Display for RouteId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.canonical())
    }
}

/// Extract a `RouteId` from an event or outbox JSON payload/meta object.
/// Checks `route_id` first, then `thread_id` (supporting both legacy integer and string formats).
pub fn extract_route_from_value(v: &Value) -> Option<RouteId> {
    if let Some(raw) = v.get("route_id").and_then(|x| x.as_str()) {
        if let Some(r) = RouteId::parse_opt(raw) {
            return Some(r);
        }
    }
    match v.get("thread_id") {
        Some(Value::Number(n)) => n.as_i64().filter(|&id| id > 0).map(|id| RouteId::telegram(Some(id))),
        Some(Value::String(s)) => RouteId::parse_opt(s),
        _ => None,
    }
}

/// Normalized inbound chat message from any transport (Telegram or Discord).
#[derive(Debug, Clone)]
pub struct InboundMessage {
    pub surface: ChatSurface,
    pub external_id: String,
    pub cmd_dedup: String,
    pub route: RouteId,
    /// For Discord threads: the parent Forum/Text channel route (`dc:<parent_id>`).
    pub parent_route: Option<RouteId>,
    /// Optional channel/thread name reported by the transport (e.g. Discord thread title).
    pub thread_name: Option<String>,
    pub message_id: Option<String>,
    pub text: String,
    pub attachments: Vec<String>,
    pub forwarded_from: String,
    pub timestamp: Option<Value>,
}

/// Normalized inbound interactive action (Telegram inline keyboard callback or Discord button click).
#[derive(Debug, Clone)]
pub struct InboundAction {
    pub surface: ChatSurface,
    pub external_id: String,
    pub route: RouteId,
    pub action: String,
    pub target_ref: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_id_roundtrip_and_legacy_compat() {
        let tg_legacy = RouteId::parse("265").unwrap();
        assert_eq!(tg_legacy.surface(), ChatSurface::Telegram);
        assert_eq!(tg_legacy.canonical(), "tg:265");
        assert_eq!(tg_legacy.telegram_thread_id(), Some(265));
        assert_eq!(tg_legacy.cli_thread_arg().as_deref(), Some("265"));
        assert_eq!(tg_legacy.to_thread_json(), json!(265));

        let tg_prefixed = RouteId::parse("tg:265").unwrap();
        assert_eq!(tg_prefixed, tg_legacy);

        let tg_gen = RouteId::parse("tg:general").unwrap();
        assert!(tg_gen.is_telegram_general());
        assert_eq!(tg_gen.telegram_thread_id(), None);
        assert_eq!(tg_gen.cli_thread_arg(), None);

        let dc = RouteId::parse("dc:1317420891234567890").unwrap();
        assert_eq!(dc.surface(), ChatSurface::Discord);
        assert_eq!(dc.canonical(), "dc:1317420891234567890");
        assert_eq!(dc.discord_channel_id(), Some("1317420891234567890"));
        assert_eq!(dc.telegram_thread_id(), None);
        assert_eq!(dc.cli_thread_arg().as_deref(), Some("dc:1317420891234567890"));
        assert_eq!(dc.to_thread_json(), json!("dc:1317420891234567890"));

        assert!(RouteId::parse("dc:not-a-snowflake").is_err());
        assert!(RouteId::parse("").is_err());
    }

    #[test]
    fn extract_route_from_payload_supports_both_shapes() {
        assert_eq!(
            extract_route_from_value(&json!({"thread_id": 501})),
            Some(RouteId::telegram(Some(501)))
        );
        assert_eq!(
            extract_route_from_value(&json!({"thread_id": "dc:123456789"})),
            Some(RouteId::discord("123456789"))
        );
        assert_eq!(
            extract_route_from_value(&json!({"route_id": "dc:987654321", "thread_id": 1})),
            Some(RouteId::discord("987654321"))
        );
    }
}
