//! Optional Tier-0.5 local LLM pre-filter & transcript claim extractor (llama.cpp / Qwen3.5-4B).
//! Ephemeral server lifecycle managed via RAII Drop guard so 0 MB RAM is held idle between runs.

use regex::Regex;
use serde::Serialize;
use serde_json::{json, Value};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

use crate::config::{expand_tilde, BaldricConfig};
use crate::db::{BaldricDB, LedgerItem};

fn safety_keep_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(remind|reminder|next\s+week|tomorrow|later|todo|to-do|follow[\s-]?up|don'?t\s+forget|circle\s+back|revisit|check\s+back|leftover|unresolved|invoice|rechnung|bill|payment|overdue|deadline|urgent|asap|action\s+required)\b",
        )
        .unwrap()
    })
}

pub fn prefilter_response_format() -> Value {
    json!({
        "type": "json_schema",
        "json_schema": {
            "name": "baldric_prefilter",
            "strict": true,
            "schema": {
                "type": "object",
                "properties": {
                    "items": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "source_ref": {"type": "string"},
                                "decision": {"type": "string", "enum": ["ignore", "keep"]},
                                "confidence": {"type": "string", "enum": ["high", "medium", "low"]},
                                "claims": {
                                    "type": "array",
                                    "items": {"type": "string"}
                                }
                            },
                            "required": ["source_ref", "decision", "confidence", "claims"],
                            "additionalProperties": false
                        }
                    }
                },
                "required": ["items"],
                "additionalProperties": false
            }
        }
    })
}

pub const PREFILTER_SYSTEM_PROMPT: &str = "You are Tier-0.5 local noise filter and claim extractor for Baldric, a personal chief-of-staff.\n\
For each incoming candidate, inspect EVERY line (not just the last sentence) and return:\n\
- \"claims\": list of concise 1-line open asks, leftovers, wishes, reminders, bills, or follow-ups the user still needs to act on or shouldn't forget (empty [] if none). For Antigravity chats, scan ALL `user_turns` carefully for mid-conversation side-thoughts or deferred tasks ('we should also...', 'remind me...', 'later I want to...'), and use `final_replies` only to skip items already completed in that session.\n\
- \"decision\": \"keep\" whenever `claims` is non-empty OR anything is potentially actionable, time-sensitive, a bill/invoice, a human reply needed, a ledger update, or uncertain. Use \"ignore\" ONLY for obvious non-actionable noise (marketing/promos, casual acks, or completed chats with zero remaining follow-ups).\n\
- \"confidence\": \"high\", \"medium\", or \"low\". When in doubt, choose keep. Output strictly JSON.";

#[derive(Debug, Clone, Serialize)]
pub struct PrefilterResult {
    pub kept: Vec<Value>,
    pub dropped: Vec<Value>,
    pub used_local_llm: bool,
    pub ephemeral_started: bool,
    pub fallback_reason: String,
    pub elapsed_sec: f64,
}

pub fn candidate_search_text(cand: &Value) -> String {
    let mut parts = Vec::new();
    for key in ["title", "subject", "sender", "text", "snippet", "details"] {
        if let Some(s) = cand.get(key).and_then(|v| v.as_str()) {
            if !s.is_empty() {
                parts.push(s.to_string());
            }
        }
    }
    if let Some(arr) = cand.get("all_user_turns").and_then(|v| v.as_array()) {
        for u in arr {
            if let Some(s) = u.as_str() {
                if !s.is_empty() {
                    parts.push(s.to_string());
                }
            }
        }
    }
    if let Some(arr) = cand.get("turns").and_then(|v| v.as_array()) {
        for t in arr {
            if let Some(s) = t.get("text").and_then(|v| v.as_str()).or_else(|| t.as_str()) {
                if !s.is_empty() {
                    parts.push(s.to_string());
                }
            }
        }
    }
    parts.join("\n")
}

pub fn has_safety_keep_keyword(cand: &Value) -> bool {
    safety_keep_re().is_match(&candidate_search_text(cand))
}

fn strip_local_only_fields(cand: &Value) -> Value {
    if let Some(obj) = cand.as_object() {
        let mut clean = serde_json::Map::new();
        for (k, v) in obj {
            if k != "all_user_turns" && k != "final_assistant_replies" {
                clean.insert(k.clone(), v.clone());
            }
        }
        Value::Object(clean)
    } else {
        cand.clone()
    }
}

fn compact_candidate(cand: &Value, idx: usize) -> Value {
    let src_ref = cand
        .get("source_ref")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| format!("cand:{idx}"));
    let src = cand
        .get("source")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let mut obj = serde_json::Map::new();
    obj.insert("source_ref".into(), Value::String(src_ref));
    obj.insert("source".into(), Value::String(src.to_string()));

    match src {
        "antigravity" => {
            let title: String = cand
                .get("title")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .chars()
                .take(140)
                .collect();
            obj.insert("title".into(), Value::String(title));
            if let Some(arr) = cand.get("all_user_turns").and_then(|v| v.as_array()) {
                let ut: Vec<Value> = arr
                    .iter()
                    .filter_map(|v| v.as_str())
                    .map(|s| s.trim().chars().take(320).collect::<String>())
                    .filter(|s| !s.is_empty())
                    .map(Value::String)
                    .collect();
                if !ut.is_empty() {
                    obj.insert("user_turns".into(), Value::Array(ut));
                }
                if let Some(rarr) = cand.get("final_assistant_replies").and_then(|v| v.as_array()) {
                    let start = rarr.len().saturating_sub(2);
                    let fr: Vec<Value> = rarr[start..]
                        .iter()
                        .filter_map(|v| v.as_str())
                        .map(|s| s.trim().chars().take(360).collect::<String>())
                        .filter(|s| !s.is_empty())
                        .map(Value::String)
                        .collect();
                    if !fr.is_empty() {
                        obj.insert("final_replies".into(), Value::Array(fr));
                    }
                }
            } else if let Some(turns) = cand.get("turns").and_then(|v| v.as_array()) {
                let start = turns.len().saturating_sub(6);
                let tail: String = turns[start..]
                    .iter()
                    .filter_map(|t| {
                        let role = t.get("role").and_then(|v| v.as_str()).unwrap_or("msg");
                        let txt = t.get("text").and_then(|v| v.as_str())?.trim();
                        if txt.is_empty() {
                            return None;
                        }
                        let flat = txt.replace('\n', " ").chars().take(240).collect::<String>();
                        Some(format!("{role}: {flat}"))
                    })
                    .collect::<Vec<_>>()
                    .join(" | ")
                    .chars()
                    .take(1000)
                    .collect();
                obj.insert("tail".into(), Value::String(tail));
            }
        }
        "icloud_mail" | "gmail" | "mail" => {
            for (k, lim) in [("sender", 120usize), ("subject", 180), ("snippet", 400)] {
                let v: String = cand
                    .get(k)
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .chars()
                    .take(lim)
                    .collect();
                obj.insert(k.into(), Value::String(v));
            }
        }
        _ => {
            let txt: String = candidate_search_text(cand).chars().take(500).collect();
            obj.insert("text".into(), Value::String(txt));
        }
    }
    Value::Object(obj)
}

pub fn build_prefilter_user_prompt(candidates: &[Value], active_ledger: &[LedgerItem]) -> String {
    let compact: Vec<Value> = candidates
        .iter()
        .enumerate()
        .map(|(i, c)| compact_candidate(c, i))
        .collect();
    let mut parts = Vec::new();
    if !active_ledger.is_empty() {
        let lines: Vec<String> = active_ledger
            .iter()
            .take(15)
            .map(|it| format!("- {} [P{}/{}]: {}", it.id, it.priority, it.status, it.title))
            .collect();
        parts.push(format!(
            "Active ledger items (keep any update/completion/duplicate check for these):\n{}",
            lines.join("\n")
        ));
    }
    parts.push(format!(
        "Candidates to classify:\n{}",
        serde_json::to_string(&compact).unwrap_or_else(|_| "[]".into())
    ));
    parts.join("\n\n")
}

pub trait LocalLlamaTransport {
    fn classify_batch(
        &self,
        system_prompt: &str,
        user_prompt: &str,
        max_tokens: usize,
    ) -> (Option<Value>, bool, String);
}

struct EphemeralChildGuard(Option<Child>);

impl Drop for EphemeralChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub struct LocalLlamaClient {
    pub base_url: String,
    pub server_bin: String,
    pub model_path: String,
    pub autostart: bool,
    pub request_timeout_sec: u64,
    pub startup_timeout_sec: u64,
}

impl LocalLlamaClient {
    pub fn from_config(cfg: &BaldricConfig) -> Self {
        Self {
            base_url: cfg.local_llm_url.trim_end_matches('/').to_string(),
            server_bin: cfg.local_llm_bin.clone(),
            model_path: cfg.local_llm_model_path.clone(),
            autostart: cfg.local_llm_autostart,
            request_timeout_sec: 90,
            startup_timeout_sec: 25,
        }
    }

    pub fn is_healthy(&self, timeout_ms: u64) -> bool {
        let url = format!("{}/health", self.base_url);
        ureq::get(&url)
            .timeout(Duration::from_millis(timeout_ms))
            .call()
            .map(|r| r.status() == 200)
            .unwrap_or(false)
    }

    fn parse_host_port(&self) -> (String, u16) {
        let stripped = self
            .base_url
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        let hostport = stripped.split('/').next().unwrap_or("127.0.0.1:8089");
        if let Some((h, p)) = hostport.rsplit_once(':') {
            if let Ok(port) = p.parse::<u16>() {
                return (h.to_string(), port);
            }
        }
        ("127.0.0.1".into(), 8089)
    }

    fn spawn_ephemeral(&self) -> Option<EphemeralChildGuard> {
        if !self.autostart {
            return None;
        }
        let bin = expand_tilde(&self.server_bin);
        let mdl = expand_tilde(&self.model_path);
        if !bin.is_file() || !mdl.is_file() {
            return None;
        }
        let (host, port) = self.parse_host_port();
        let child = Command::new(&bin)
            .args([
                "-m",
                &mdl.to_string_lossy(),
                "--host",
                &host,
                "--port",
                &port.to_string(),
                "-ngl",
                "99",
                "-fa",
                "on",
                "-ctk",
                "q8_0",
                "-ctv",
                "q8_0",
                "-c",
                "8192",
                "--reasoning",
                "off",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;

        let mut guard = EphemeralChildGuard(Some(child));
        let deadline = Instant::now() + Duration::from_secs(self.startup_timeout_sec);
        while Instant::now() < deadline {
            if let Some(c) = guard.0.as_mut() {
                if let Ok(Some(_)) = c.try_wait() {
                    return None;
                }
            }
            if self.is_healthy(500) {
                return Some(guard);
            }
            thread::sleep(Duration::from_millis(250));
        }
        None
    }
}

impl LocalLlamaTransport for LocalLlamaClient {
    fn classify_batch(
        &self,
        system_prompt: &str,
        user_prompt: &str,
        max_tokens: usize,
    ) -> (Option<Value>, bool, String) {
        let mut _ephemeral_guard: Option<EphemeralChildGuard> = None;
        let mut ephemeral_started = false;

        if !self.is_healthy(800) {
            match self.spawn_ephemeral() {
                Some(g) => {
                    _ephemeral_guard = Some(g);
                    ephemeral_started = true;
                }
                None => return (None, false, "llama-server unavailable".into()),
            }
        }

        let payload = json!({
            "model": "local",
            "temperature": 0.0,
            "max_tokens": max_tokens,
            "response_format": prefilter_response_format(),
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        });
        let url = format!("{}/v1/chat/completions", self.base_url);
        let resp = match ureq::post(&url)
            .timeout(Duration::from_secs(self.request_timeout_sec))
            .set("Content-Type", "application/json")
            .send_json(payload)
        {
            Ok(r) => r,
            Err(e) => return (None, ephemeral_started, format!("HTTP error: {e}")),
        };
        let parsed_resp: Value = match resp.into_json() {
            Ok(v) => v,
            Err(e) => return (None, ephemeral_started, format!("JSON decode error: {e}")),
        };
        let Some(content) = parsed_resp
            .pointer("/choices/0/message/content")
            .and_then(|v| v.as_str())
        else {
            return (None, ephemeral_started, "empty message content".into());
        };
        match serde_json::from_str::<Value>(content.trim()) {
            Ok(v) => (Some(v), ephemeral_started, String::new()),
            Err(e) => (None, ephemeral_started, format!("invalid model JSON: {e}")),
        }
    }
}

pub fn prefilter_candidates(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    candidates: &[Value],
    client_override: Option<&dyn LocalLlamaTransport>,
) -> PrefilterResult {
    if candidates.is_empty() || !cfg.local_prefilter_enabled {
        return PrefilterResult {
            kept: candidates.iter().map(strip_local_only_fields).collect(),
            dropped: Vec::new(),
            used_local_llm: false,
            ephemeral_started: false,
            fallback_reason: String::new(),
            elapsed_sec: 0.0,
        };
    }

    let t0 = Instant::now();
    let owned_client;
    let llm: &dyn LocalLlamaTransport = match client_override {
        Some(c) => c,
        None => {
            owned_client = LocalLlamaClient::from_config(cfg);
            &owned_client
        }
    };

    let active_ledger = db
        .list_ledger_items(Some(&["open", "in_progress", "waiting"]), false, 15)
        .unwrap_or_default();
    let user_prompt = build_prefilter_user_prompt(candidates, &active_ledger);
    let max_tokens = (candidates.len() * 96 + 96).clamp(320, 1200);
    let (parsed, ephemeral_started, err) =
        llm.classify_batch(PREFILTER_SYSTEM_PROMPT, &user_prompt, max_tokens);
    let elapsed_sec = (t0.elapsed().as_secs_f64() * 100.0).round() / 100.0;

    let Some(items) = parsed
        .as_ref()
        .and_then(|v| v.get("items"))
        .and_then(|v| v.as_array())
    else {
        return PrefilterResult {
            kept: candidates.iter().map(strip_local_only_fields).collect(),
            dropped: Vec::new(),
            used_local_llm: false,
            ephemeral_started,
            fallback_reason: if err.is_empty() {
                "invalid response".into()
            } else {
                err
            },
            elapsed_sec,
        };
    };

    let mut verdicts = std::collections::HashMap::<String, (String, String, Vec<String>)>::new();
    for row in items {
        let Some(ref_s) = row.get("source_ref").and_then(|v| v.as_str()) else {
            continue;
        };
        let dec = row
            .get("decision")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_lowercase();
        let conf = row
            .get("confidence")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_lowercase();
        let claims: Vec<String> = row
            .get("claims")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .take(5)
                    .filter_map(|x| x.as_str())
                    .map(|s| s.trim().chars().take(180).collect::<String>())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        verdicts.insert(ref_s.trim().to_string(), (dec, conf, claims));
    }

    let mut kept = Vec::new();
    let mut dropped = Vec::new();
    for (idx, cand) in candidates.iter().enumerate() {
        let src_ref = cand
            .get("source_ref")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| format!("cand:{idx}"));
        let (dec, conf, claims) = verdicts
            .get(&src_ref)
            .cloned()
            .unwrap_or_else(|| ("keep".into(), "low".into(), Vec::new()));

        if dec == "ignore"
            && conf == "high"
            && claims.is_empty()
            && !has_safety_keep_keyword(cand)
        {
            dropped.push(strip_local_only_fields(cand));
        } else {
            let mut clean = strip_local_only_fields(cand);
            if !claims.is_empty() {
                if let Some(obj) = clean.as_object_mut() {
                    obj.insert("local_extracted_claims".into(), json!(claims));
                }
            }
            kept.push(clean);
        }
    }

    PrefilterResult {
        kept,
        dropped,
        used_local_llm: true,
        ephemeral_started,
        fallback_reason: String::new(),
        elapsed_sec,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::load_config;
    use tempfile::tempdir;

    struct FakeLlama(Option<Value>);
    impl LocalLlamaTransport for FakeLlama {
        fn classify_batch(&self, _s: &str, _u: &str, _m: usize) -> (Option<Value>, bool, String) {
            (self.0.clone(), true, String::new())
        }
    }

    #[test]
    fn conservative_drop_claims_and_safety_guardrail() {
        let dir = tempdir().unwrap();
        let mut cfg = load_config(Some(dir.path())).unwrap();
        cfg.local_prefilter_enabled = true;
        let db = BaldricDB::open(cfg.paths().db_file()).unwrap();

        let cands = vec![
            json!({"source": "icloud_mail", "source_ref": "ic:1", "subject": "Flash Sale 40% off"}),
            json!({"source": "antigravity", "source_ref": "agy:1", "title": "Shader", "all_user_turns": ["Remind me next week to profile shaders."]}),
            json!({"source": "antigravity", "source_ref": "agy:2", "title": "Long", "all_user_turns": ["Swap to bumpalo later"], "turns": [{"role": "user", "text": "thanks"}]}),
        ];

        let fake = FakeLlama(Some(json!({
            "items": [
                {"source_ref": "ic:1", "decision": "ignore", "confidence": "high", "claims": []},
                {"source_ref": "agy:1", "decision": "ignore", "confidence": "high", "claims": []},
                {"source_ref": "agy:2", "decision": "ignore", "confidence": "high", "claims": ["Swap to bumpalo later"]},
            ]
        })));
        let res = prefilter_candidates(&cfg, &db, &cands, Some(&fake));
        assert!(res.used_local_llm);
        assert_eq!(res.dropped.len(), 1);
        assert_eq!(res.dropped[0]["source_ref"], "ic:1");
        assert_eq!(res.kept.len(), 2);
        assert!(res.kept[1].get("all_user_turns").is_none());
        assert_eq!(res.kept[1]["local_extracted_claims"][0], "Swap to bumpalo later");
    }
}
