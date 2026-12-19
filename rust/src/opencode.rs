//! Optional OpenCode Go HTTP client (`kimi-k3.1-pro` deep reading & `glm-5.3` feed pre-filtering).
//!
//! Because OpenCode Go models have no web access, Baldric fetches and extracts all material
//! locally (URLs, PDFs, local files, RSS/Atom feeds) before sending the full text over HTTP.
//! All token usage is recorded into `run_token_usage` so it appears in Baldric's Token Ledger.

use anyhow::{bail, Context, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;
use uuid::Uuid;

use crate::config::{expand_tilde, BaldricConfig};
use crate::db::{utc_now_iso, BaldricDB, RunTokenUsage};

const MAX_EXTRACTED_CHARS: usize = 80_000;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OpenCodeChatResponse {
    pub content: String,
    pub model: String,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub output_tokens: i64,
}

pub trait OpenCodeTransport {
    fn chat(
        &self,
        model: &str,
        system_prompt: &str,
        user_prompt: &str,
        max_tokens: usize,
        json_mode: bool,
    ) -> Result<OpenCodeChatResponse>;
}

pub struct OpenCodeClient {
    pub base_url: String,
    pub api_key: String,
    pub timeout_sec: u64,
}

impl OpenCodeClient {
    pub fn from_config(cfg: &BaldricConfig) -> Result<Self> {
        let key = cfg.opencode_api_key();
        if key.is_empty() {
            bail!(
                "OpenCode Go API key not found (set BALDRIC_OPENCODE_API_KEY, Keychain '{}', or {})",
                cfg.opencode_keychain_service,
                cfg.opencode_api_key_file
            );
        }
        Ok(Self {
            base_url: cfg.opencode_base_url.trim_end_matches('/').to_string(),
            api_key: key,
            timeout_sec: 120,
        })
    }

    pub fn chat_endpoint(&self) -> String {
        if self.base_url.ends_with("/chat/completions") {
            self.base_url.clone()
        } else if self.base_url.ends_with("/openai/v1") || self.base_url.ends_with("/v1") {
            format!("{}/chat/completions", self.base_url)
        } else {
            format!("{}/openai/v1/chat/completions", self.base_url)
        }
    }
}

impl OpenCodeTransport for OpenCodeClient {
    fn chat(
        &self,
        model: &str,
        system_prompt: &str,
        user_prompt: &str,
        max_tokens: usize,
        json_mode: bool,
    ) -> Result<OpenCodeChatResponse> {
        let url = self.chat_endpoint();
        let mut body = json!({
            "model": model.trim(),
            "temperature": 0.2,
            "max_tokens": max_tokens,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        });
        if json_mode {
            body["response_format"] = json!({"type": "json_object"});
        }
        let session_id = format!("baldric-{}", Uuid::new_v4().simple());
        let resp = ureq::post(&url)
            .timeout(Duration::from_secs(self.timeout_sec))
            .set("Authorization", &format!("Bearer {}", self.api_key))
            .set("Content-Type", "application/json")
            .set("x-opencode-session", &session_id)
            .send_json(body)
            .map_err(|e| match e {
                ureq::Error::Status(code, r) => {
                    let txt = r.into_string().unwrap_or_default();
                    anyhow::anyhow!("OpenCode Go HTTP {code}: {}", txt.chars().take(300).collect::<String>())
                }
                other => anyhow::anyhow!("OpenCode Go request failed: {other}"),
            })?;
        let parsed: Value = resp.into_json().context("invalid JSON from OpenCode Go")?;
        let content = parsed
            .pointer("/choices/0/message/content")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if content.is_empty() {
            bail!("OpenCode Go returned empty content");
        }
        let resp_model = parsed
            .get("model")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(model)
            .to_string();
        let prompt_toks = parsed
            .pointer("/usage/prompt_tokens")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let cached_toks = parsed
            .pointer("/usage/prompt_tokens_details/cached_tokens")
            .or_else(|| parsed.pointer("/usage/cache_read_input_tokens"))
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let out_toks = parsed
            .pointer("/usage/completion_tokens")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let uncached_in = (prompt_toks - cached_toks).max(0);
        Ok(OpenCodeChatResponse {
            content,
            model: resp_model,
            input_tokens: uncached_in,
            cache_read_tokens: cached_toks,
            output_tokens: out_toks,
        })
    }
}

fn record_opencode_usage(db: &BaldricDB, role: &str, task_slug: &str, resp: &OpenCodeChatResponse) {
    let now = utc_now_iso();
    let day = now[..10.min(now.len())].to_string();
    let run_id = format!("oc-{}", &Uuid::new_v4().simple().to_string()[..12]);
    let _ = db.upsert_run_token_usage(&RunTokenUsage {
        run_id,
        conversation_id: String::new(),
        role: role.to_string(),
        model: format!("opencode-go/{}", resp.model),
        task_slug: task_slug.to_string(),
        thread_id: None,
        day,
        started_at: now.clone(),
        start_step: 0,
        end_step: 1,
        llm_steps: 1,
        input_tokens: resp.input_tokens,
        cache_read_tokens: resp.cache_read_tokens,
        output_tokens: resp.output_tokens,
        recorded_at: now,
    });
}

// --- Local Material Extraction (URL, PDF, Text) ---

fn script_style_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?is)<(script|style|noscript|svg|head)[^>]*>.*?</(script|style|noscript|svg|head)>").unwrap()
    })
}

fn tag_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?s)<[^>]+>").unwrap())
}

fn ws_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"[ \t\r]+").unwrap())
}

fn blank_lines_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\n{3,}").unwrap())
}

pub fn decode_html_entities(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
        .replace("&nbsp;", " ")
        .replace("&#x27;", "'")
        .replace("&#x2F;", "/")
}

pub fn strip_html_to_text(html: &str) -> String {
    let no_scripts = script_style_re().replace_all(html, "\n");
    let with_breaks = no_scripts
        .replace("</p>", "\n\n")
        .replace("</div>", "\n")
        .replace("</li>", "\n")
        .replace("<br>", "\n")
        .replace("<br/>", "\n")
        .replace("<br />", "\n")
        .replace("</h1>", "\n\n")
        .replace("</h2>", "\n\n")
        .replace("</h3>", "\n\n");
    let stripped = tag_re().replace_all(&with_breaks, " ");
    let decoded = decode_html_entities(&stripped);
    let collapsed = ws_re().replace_all(&decoded, " ");
    let trimmed_lines: String = collapsed
        .lines()
        .map(str::trim)
        .collect::<Vec<_>>()
        .join("\n");
    blank_lines_re()
        .replace_all(trimmed_lines.trim(), "\n\n")
        .to_string()
}

pub fn truncate_chars(s: &str, max_chars: usize) -> String {
    let mut chars = s.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{head}\n\n[... truncated at {max_chars} chars ...]")
    } else {
        head
    }
}

pub fn fetch_url_text(url: &str) -> Result<String> {
    let resp = ureq::get(url)
        .timeout(Duration::from_secs(25))
        .set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Baldric/0.2")
        .call()
        .with_context(|| format!("failed to fetch {url}"))?;
    let content_type = resp.content_type().to_lowercase();
    let body = resp.into_string().context("failed to read HTTP response body")?;
    if content_type.contains("html") || body.trim_start().starts_with("<!DOCTYPE") || body.trim_start().starts_with("<html") {
        Ok(strip_html_to_text(&body))
    } else {
        Ok(body)
    }
}

pub fn extract_pdf_text(path: &Path) -> Result<String> {
    if let Ok(out) = Command::new("pdftotext").arg(path).arg("-").output() {
        if out.status.success() {
            let txt = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !txt.is_empty() {
                return Ok(txt);
            }
        }
    }
    let py = "import sys\nfrom pypdf import PdfReader\nr = PdfReader(sys.argv[1])\nprint('\\n\\n'.join((p.extract_text() or '') for p in r.pages))";
    if let Ok(out) = Command::new("python3").args(["-c", py]).arg(path).output() {
        if out.status.success() {
            let txt = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !txt.is_empty() {
                return Ok(txt);
            }
        }
    }
    bail!(
        "Could not extract text from PDF {} (install poppler `brew install poppler` for `pdftotext`)",
        path.display()
    )
}

pub fn extract_material(source: &str) -> Result<String> {
    let trimmed = source.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return Ok(truncate_chars(&fetch_url_text(trimmed)?, MAX_EXTRACTED_CHARS));
    }
    let path = expand_tilde(trimmed);
    if !path.is_file() {
        bail!("Source file not found: {}", path.display());
    }
    let is_pdf = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("pdf"))
        .unwrap_or(false);
    let raw = if is_pdf {
        extract_pdf_text(&path)?
    } else {
        fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?
    };
    Ok(truncate_chars(&raw, MAX_EXTRACTED_CHARS))
}

// --- #3: Deep Reading Digest (kimi-k3.1-pro) ---

#[derive(Debug, Clone, Serialize)]
pub struct DigestResult {
    pub source: String,
    pub model: String,
    pub digest: String,
    pub input_tokens: i64,
    pub cache_read_tokens: i64,
    pub output_tokens: i64,
}

pub fn digest_material(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    source_label: &str,
    raw_text: &str,
    focus: Option<&str>,
    model_override: Option<&str>,
    transport_override: Option<&dyn OpenCodeTransport>,
) -> Result<DigestResult> {
    let owned_client;
    let client: &dyn OpenCodeTransport = match transport_override {
        Some(t) => t,
        None => {
            owned_client = OpenCodeClient::from_config(cfg)?;
            &owned_client
        }
    };
    let model = model_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&cfg.opencode_digest_model);

    let interests = fs::read_to_string(cfg.paths().topics_dir().join("interests.md"))
        .unwrap_or_default();
    let focus_block = focus
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|f| format!("\n\nUser's specific focus/question:\n{f}"))
        .unwrap_or_default();
    let interests_block = if interests.trim().is_empty() {
        String::new()
    } else {
        format!("\n\nReader's interests & side-project themes (use to highlight relevant connections, skip if unrelated):\n{}", interests.trim())
    };

    let sys = "You are Baldric's deep-reading analyst. Produce a crisp, high-signal Markdown digest of the provided material.\n\
Structure:\n\
- **TL;DR** (2-3 sentences max)\n\
- **Key Points** (3-6 concrete bullets, no fluff)\n\
- **Connections / Why It Matters** (1-3 bullets tying to the reader's interests or focus, if genuinely relevant)\n\
- **Verdict** (1 line: skim / worth reading in full / actionable)\n\
Be direct, technical where appropriate, and never pad.";
    let user_msg = format!(
        "Source: {source_label}{focus_block}{interests_block}\n\n---\nMaterial:\n{}",
        truncate_chars(raw_text, MAX_EXTRACTED_CHARS)
    );

    let resp = client.chat(model, sys, &user_msg, 1800, false)?;
    record_opencode_usage(db, "opencode_digest", source_label, &resp);

    Ok(DigestResult {
        source: source_label.to_string(),
        model: resp.model,
        digest: resp.content,
        input_tokens: resp.input_tokens,
        cache_read_tokens: resp.cache_read_tokens,
        output_tokens: resp.output_tokens,
    })
}

// --- #4: RSS / Atom Feed Parser & Bulk Pre-Filter (glm-5.3) ---

#[derive(Debug, Clone, Serialize)]
pub struct ParsedFeedItem {
    pub guid: String,
    pub title: String,
    pub link: String,
    pub summary: String,
    pub published_at: String,
}

fn extract_xml_tag(block: &str, tag: &str) -> String {
    let pat = format!(r"(?is)<{tag}(?:\s[^>]*)?>(.*?)</{tag}>");
    let Ok(re) = Regex::new(&pat) else {
        return String::new();
    };
    let Some(cap) = re.captures(block) else {
        return String::new();
    };
    let mut inner = cap.get(1).map(|m| m.as_str()).unwrap_or("").trim().to_string();
    if let Some(rest) = inner.strip_prefix("<![CDATA[") {
        if let Some(stripped) = rest.strip_suffix("]]>") {
            inner = stripped.to_string();
        }
    }
    strip_html_to_text(&inner)
}

fn extract_atom_link(block: &str) -> String {
    static ATOM_LINK_RE: OnceLock<Regex> = OnceLock::new();
    let re = ATOM_LINK_RE
        .get_or_init(|| Regex::new(r#"(?is)<link[^>]*\bhref=["']([^"']+)["'][^>]*/?>"#).unwrap());
    if let Some(cap) = re.captures(block) {
        return decode_html_entities(cap.get(1).map(|m| m.as_str()).unwrap_or("").trim());
    }
    extract_xml_tag(block, "link")
}

pub fn parse_rss_or_atom(xml: &str) -> Vec<ParsedFeedItem> {
    static ITEM_RE: OnceLock<Regex> = OnceLock::new();
    static ENTRY_RE: OnceLock<Regex> = OnceLock::new();
    let item_re = ITEM_RE.get_or_init(|| Regex::new(r"(?is)<item(?:\s[^>]*)?>(.*?)</item>").unwrap());
    let entry_re = ENTRY_RE.get_or_init(|| Regex::new(r"(?is)<entry(?:\s[^>]*)?>(.*?)</entry>").unwrap());

    let mut out = Vec::new();
    for cap in item_re.captures_iter(xml) {
        let blk = cap.get(1).map(|m| m.as_str()).unwrap_or("");
        let title = extract_xml_tag(blk, "title");
        let link = extract_xml_tag(blk, "link");
        let guid_raw = extract_xml_tag(blk, "guid");
        let guid = if !guid_raw.is_empty() {
            guid_raw
        } else if !link.is_empty() {
            link.clone()
        } else {
            title.clone()
        };
        if title.is_empty() || guid.is_empty() {
            continue;
        }
        let summary_raw = extract_xml_tag(blk, "description");
        let summary: String = summary_raw.chars().take(400).collect();
        let pub_date = extract_xml_tag(blk, "pubDate");
        out.push(ParsedFeedItem {
            guid,
            title,
            link,
            summary,
            published_at: pub_date,
        });
    }
    if !out.is_empty() {
        return out;
    }

    for cap in entry_re.captures_iter(xml) {
        let blk = cap.get(1).map(|m| m.as_str()).unwrap_or("");
        let title = extract_xml_tag(blk, "title");
        let link = extract_atom_link(blk);
        let id_raw = extract_xml_tag(blk, "id");
        let guid = if !id_raw.is_empty() {
            id_raw
        } else if !link.is_empty() {
            link.clone()
        } else {
            title.clone()
        };
        if title.is_empty() || guid.is_empty() {
            continue;
        }
        let mut summary_raw = extract_xml_tag(blk, "summary");
        if summary_raw.is_empty() {
            summary_raw = extract_xml_tag(blk, "content");
        }
        let summary: String = summary_raw.chars().take(400).collect();
        let updated = {
            let u = extract_xml_tag(blk, "updated");
            if u.is_empty() {
                extract_xml_tag(blk, "published")
            } else {
                u
            }
        };
        out.push(ParsedFeedItem {
            guid,
            title,
            link,
            summary,
            published_at: updated,
        });
    }
    out
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct FeedSyncResult {
    pub feeds_checked: usize,
    pub new_items_fetched: usize,
    pub items_filtered: usize,
    pub items_kept: usize,
    pub items_dropped: usize,
    pub errors: Vec<String>,
}

pub type FeedFetcher<'a> = &'a dyn Fn(&str) -> Result<String>;

pub fn sync_and_filter_feeds(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    run_filter: bool,
    transport_override: Option<&dyn OpenCodeTransport>,
    fetcher_override: Option<FeedFetcher<'_>>,
) -> Result<FeedSyncResult> {
    let feeds = db.list_feeds(true)?;
    let mut res = FeedSyncResult {
        feeds_checked: feeds.len(),
        ..Default::default()
    };

    for f in &feeds {
        let fetched = match fetcher_override {
            Some(func) => func(&f.url),
            None => ureq::get(&f.url)
                .timeout(Duration::from_secs(20))
                .set("User-Agent", "Baldric-Feed/0.2")
                .call()
                .map_err(|e| anyhow::anyhow!("{e}"))
                .and_then(|r| r.into_string().map_err(|e| anyhow::anyhow!("{e}"))),
        };
        match fetched {
            Ok(xml) => {
                let items = parse_rss_or_atom(&xml);
                for it in items.into_iter().take(25) {
                    if db
                        .upsert_feed_item(
                            f.id,
                            &it.guid,
                            &it.title,
                            &it.link,
                            &it.summary,
                            &it.published_at,
                        )?
                        .is_some()
                    {
                        res.new_items_fetched += 1;
                    }
                }
                let _ = db.mark_feed_fetched(f.id);
            }
            Err(e) => {
                res.errors.push(format!("{}: {e}", f.name));
            }
        }
    }

    if !run_filter || !cfg.opencode_enabled {
        return Ok(res);
    }

    let pending = db.list_feed_items_by_status("new", 40)?;
    if pending.is_empty() {
        return Ok(res);
    }

    let owned_client;
    let client: &dyn OpenCodeTransport = match transport_override {
        Some(t) => t,
        None => match OpenCodeClient::from_config(cfg) {
            Ok(c) => {
                owned_client = c;
                &owned_client
            }
            Err(e) => {
                res.errors.push(e.to_string());
                return Ok(res);
            }
        },
    };

    let interests = fs::read_to_string(cfg.paths().topics_dir().join("interests.md"))
        .unwrap_or_default();
    let projects = fs::read_to_string(cfg.paths().topics_dir().join("projects-state.md"))
        .unwrap_or_default();
    let compact: Vec<Value> = pending
        .iter()
        .map(|it| {
            json!({
                "id": it.id,
                "feed": it.feed_name,
                "title": it.title,
                "link": it.link,
                "summary": it.summary.chars().take(260).collect::<String>(),
            })
        })
        .collect();

    let sys = "You are Baldric's feed pre-filter. Given Ruben's interests/projects and a batch of RSS/Atom feed items, pick ONLY items that genuinely intersect with Ruben's tastes, side projects, math/hardware/systems curiosity, or tooling — drop generic news, hype, and unrelated noise.\n\
Return STRICT JSON: {\"items\": [{\"id\": <int>, \"decision\": \"keep\"|\"drop\", \"why\": \"<short 1-line reason if keep, empty if drop>\"}]}. Be selective: typically keep 10-25% max.";
    let user_msg = format!(
        "## Ruben's Interests\n{}\n\n## Tracked Projects\n{}\n\n## Feed Items\n{}",
        interests.trim(),
        projects.trim(),
        serde_json::to_string(&compact).unwrap_or_else(|_| "[]".into())
    );

    match client.chat(&cfg.opencode_filter_model, sys, &user_msg, 1200, true) {
        Ok(resp) => {
            record_opencode_usage(db, "opencode_filter", "feeds", &resp);
            let cleaned = resp
                .content
                .trim()
                .trim_start_matches("```json")
                .trim_start_matches("```")
                .trim_end_matches("```")
                .trim();
            if let Ok(parsed) = serde_json::from_str::<Value>(cleaned) {
                let mut decisions: HashMap<i64, (String, String)> = HashMap::new();
                if let Some(arr) = parsed.get("items").and_then(|v| v.as_array()) {
                    for entry in arr {
                        if let Some(id) = entry.get("id").and_then(|v| v.as_i64()) {
                            let dec = entry
                                .get("decision")
                                .and_then(|v| v.as_str())
                                .unwrap_or("drop")
                                .to_lowercase();
                            let why = entry
                                .get("why")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .trim()
                                .to_string();
                            decisions.insert(id, (dec, why));
                        }
                    }
                }
                for it in &pending {
                    let (dec, why) = decisions
                        .get(&it.id)
                        .cloned()
                        .unwrap_or_else(|| ("drop".into(), String::new()));
                    if dec == "keep" {
                        db.update_feed_item_status(it.id, "kept", &why)?;
                        res.items_kept += 1;
                    } else {
                        db.update_feed_item_status(it.id, "dropped", &why)?;
                        res.items_dropped += 1;
                    }
                    res.items_filtered += 1;
                }
            } else {
                res.errors.push("OpenCode Go feed filter returned non-JSON".into());
            }
        }
        Err(e) => {
            res.errors.push(format!("OpenCode Go feed filter failed: {e}"));
        }
    }

    Ok(res)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::load_config;
    use tempfile::tempdir;

    struct FakeOpenCode(String);

    impl OpenCodeTransport for FakeOpenCode {
        fn chat(
            &self,
            model: &str,
            _system_prompt: &str,
            _user_prompt: &str,
            _max_tokens: usize,
            _json_mode: bool,
        ) -> Result<OpenCodeChatResponse> {
            Ok(OpenCodeChatResponse {
                content: self.0.clone(),
                model: model.to_string(),
                input_tokens: 1200,
                cache_read_tokens: 300,
                output_tokens: 250,
            })
        }
    }

    #[test]
    fn html_strip_and_rss_atom_parsing() {
        let html = "<html><head><style>body{color:red}</style></head><body><h1>Hello &amp; World</h1><script>evil()</script><p>Line 1</p><p>Line 2</p></body></html>";
        let txt = strip_html_to_text(html);
        assert!(txt.contains("Hello & World"));
        assert!(txt.contains("Line 1"));
        assert!(!txt.contains("evil()"));
        assert!(!txt.contains("color:red"));

        let rss = r#"<rss><channel>
            <item><title><![CDATA[Rust 2.0 & Math]]></title><link>https://example.com/1</link><guid>g1</guid><description>&lt;p&gt;Cool post&lt;/p&gt;</description></item>
        </channel></rss>"#;
        let items = parse_rss_or_atom(rss);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].title, "Rust 2.0 & Math");
        assert_eq!(items[0].link, "https://example.com/1");

        let atom = r#"<feed><entry><id>urn:1</id><title>Atom Entry</title><link href="https://example.com/a"/><summary>Summary text</summary></entry></feed>"#;
        let aitems = parse_rss_or_atom(atom);
        assert_eq!(aitems.len(), 1);
        assert_eq!(aitems[0].title, "Atom Entry");
        assert_eq!(aitems[0].link, "https://example.com/a");
    }

    #[test]
    fn digest_and_feed_filter_record_usage_and_keep_only_matches() {
        let dir = tempdir().unwrap();
        let mut cfg = load_config(Some(dir.path())).unwrap();
        cfg.opencode_enabled = true;
        let db = BaldricDB::open(cfg.paths().db_file()).unwrap();

        let fake_digest = FakeOpenCode("**TL;DR** Great paper on Dedekind zeta functions.".into());
        let d = digest_material(&cfg, &db, "paper.pdf", "Long paper content", None, None, Some(&fake_digest)).unwrap();
        assert_eq!(d.model, "kimi-k3.1-pro");
        assert!(d.digest.contains("Dedekind"));

        db.add_feed("HN", "https://example.com/rss", "tech").unwrap();
        let fake_rss = r#"<rss><channel>
            <item><title>CHDK Lua Scripting Tricks</title><link>https://example.com/chdk</link><guid>g-chdk</guid><description>Camera firmware hacks</description></item>
            <item><title>Generic SaaS Funding Round</title><link>https://example.com/saas</link><guid>g-saas</guid><description>Series B announcement</description></item>
        </channel></rss>"#;
        let fake_filter = FakeOpenCode(
            json!({"items": [
                {"id": 1, "decision": "keep", "why": "Matches CHDK interest"},
                {"id": 2, "decision": "drop", "why": ""}
            ]})
            .to_string(),
        );
        let fetcher = |_url: &str| -> Result<String> { Ok(fake_rss.to_string()) };
        let res = sync_and_filter_feeds(&cfg, &db, true, Some(&fake_filter), Some(&fetcher)).unwrap();
        assert_eq!(res.new_items_fetched, 2);
        assert_eq!(res.items_kept, 1);
        assert_eq!(res.items_dropped, 1);

        let kept = db.list_feed_items_by_status("kept", 10).unwrap();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].title, "CHDK Lua Scripting Tricks");
        assert_eq!(kept[0].filter_reason, "Matches CHDK interest");
    }
}
