//! Strictly read-only IMAP4_SSL client (`EXAMINE` + `BODY.PEEK[]`) for iCloud Mail & standard IMAP.
//! Zero SMTP/send/delete/flag-mutation code by construction.

use anyhow::{Context, Result};
use chrono::{DateTime, Datelike, Duration, Utc};
use mailparse::{parse_mail, MailHeaderMap, ParsedMail};
use regex::Regex;
use serde::Serialize;
use std::sync::OnceLock;

use crate::config::BaldricConfig;
use crate::db::{format_iso, utc_now, BaldricDB};

const MONTHS_EN: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

pub fn imap_since_date(dt: DateTime<Utc>) -> String {
    format!(
        "{:02}-{}-{:04}",
        dt.day(),
        MONTHS_EN[(dt.month() - 1) as usize],
        dt.year()
    )
}

#[derive(Debug, Clone, Serialize)]
pub struct ParsedEmail {
    pub uid: i64,
    pub message_id: String,
    pub sender: String,
    pub subject: String,
    pub date_iso: String,
    pub snippet: String,
    pub body: String,
}

fn script_style_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?is)<(script|style|head)\b[^>]*>.*?</(script|style|head)>").unwrap())
}

fn block_tag_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?i)</?(p|div|br|li|tr|h[1-6])\b[^>]*>").unwrap())
}

fn any_tag_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"<[^>]+>").unwrap())
}

fn multi_nl_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\n{3,}").unwrap())
}

pub fn html_to_plain_text(html: &str) -> String {
    let no_scripts = script_style_re().replace_all(html, "");
    let with_breaks = block_tag_re().replace_all(&no_scripts, "\n");
    let stripped = any_tag_re().replace_all(&with_breaks, " ");
    let unescaped = stripped
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'");
    let lines: Vec<String> = unescaped
        .lines()
        .map(|l| l.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|l| !l.is_empty())
        .collect();
    multi_nl_re()
        .replace_all(&lines.join("\n"), "\n\n")
        .trim()
        .to_string()
}

fn collect_parts(part: &ParsedMail<'_>, plain: &mut Vec<String>, html: &mut Vec<String>) {
    if !part.subparts.is_empty() {
        for sub in &part.subparts {
            collect_parts(sub, plain, html);
        }
        return;
    }
    let cdisp = part
        .headers
        .get_first_value("Content-Disposition")
        .unwrap_or_default()
        .to_lowercase();
    if cdisp.contains("attachment") {
        return;
    }
    let ctype = part.ctype.mimetype.to_lowercase();
    if let Ok(body) = part.get_body() {
        let trimmed = body.trim().to_string();
        if trimmed.is_empty() {
            return;
        }
        if ctype == "text/plain" {
            plain.push(trimmed);
        } else if ctype == "text/html" {
            html.push(trimmed);
        }
    }
}

pub fn parse_raw_email(uid: i64, raw_bytes: &[u8], max_body_chars: usize) -> ParsedEmail {
    let Ok(parsed) = parse_mail(raw_bytes) else {
        return ParsedEmail {
            uid,
            message_id: String::new(),
            sender: String::new(),
            subject: "(unparseable message)".into(),
            date_iso: String::new(),
            snippet: String::new(),
            body: String::new(),
        };
    };

    let sender = parsed
        .headers
        .get_first_value("From")
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let subj_raw = parsed
        .headers
        .get_first_value("Subject")
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let subject = if subj_raw.is_empty() {
        "(no subject)".to_string()
    } else {
        subj_raw
    };
    let message_id = parsed
        .headers
        .get_first_value("Message-ID")
        .unwrap_or_default()
        .trim()
        .to_string();
    let date_iso = parsed
        .headers
        .get_first_value("Date")
        .and_then(|d| mailparse::dateparse(&d).ok())
        .and_then(|ts| DateTime::<Utc>::from_timestamp(ts, 0))
        .map(format_iso)
        .unwrap_or_default();

    let mut plain = Vec::new();
    let mut html = Vec::new();
    collect_parts(&parsed, &mut plain, &mut html);

    let mut body = if !plain.is_empty() {
        plain.join("\n\n")
    } else if !html.is_empty() {
        html_to_plain_text(&html.join("\n\n"))
    } else {
        String::new()
    };

    body = body.replace("\r\n", "\n");
    body = multi_nl_re().replace_all(&body, "\n\n").trim().to_string();
    if body.chars().count() > max_body_chars {
        let cut: String = body.chars().take(max_body_chars.saturating_sub(3)).collect();
        body = format!("{}...", cut.trim_end());
    }
    let snippet: String = body
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(320)
        .collect();

    ParsedEmail {
        uid,
        message_id,
        sender,
        subject,
        date_iso,
        snippet,
        body,
    }
}

pub trait ImapMailClient {
    fn fetch_new_messages(
        &self,
        last_uid: i64,
        last_uidvalidity: &str,
        initial_days: i64,
        max_messages: usize,
    ) -> Result<(String, i64, Vec<ParsedEmail>)>;

    fn search_messages(&self, query: &str, days: i64, max_messages: usize) -> Result<Vec<ParsedEmail>>;

    fn read_message(&self, uid: i64) -> Result<Option<ParsedEmail>>;
}

pub struct ReadOnlyImapClient {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub mailbox: String,
}

impl ReadOnlyImapClient {
    fn connect_and_examine(
        &self,
    ) -> Result<(
        imap::Session<native_tls::TlsStream<std::net::TcpStream>>,
        String,
    )> {
        let tls = native_tls::TlsConnector::builder()
            .build()
            .context("failed to build TLS connector")?;
        let client = imap::connect((self.host.as_str(), self.port), &self.host, &tls)
            .with_context(|| format!("IMAP connect failed for {}:{}", self.host, self.port))?;
        let mut session = client
            .login(&self.user, &self.password)
            .map_err(|(e, _)| anyhow::anyhow!("IMAP login failed: {e}"))?;
        // EXAMINE is strictly read-only — never mutates \Seen flags
        let mb = session
            .examine(&self.mailbox)
            .with_context(|| format!("IMAP EXAMINE failed for '{}'", self.mailbox))?;
        let uv = mb.uid_validity.map(|v| v.to_string()).unwrap_or_default();
        Ok((session, uv))
    }

    fn fetch_uids(
        session: &mut imap::Session<native_tls::TlsStream<std::net::TcpStream>>,
        uids: &[u32],
        max_body_chars: usize,
    ) -> Result<Vec<ParsedEmail>> {
        let mut out = Vec::new();
        for &uid in uids {
            // BODY.PEEK[] double-guarantees \Seen flag is untouched
            if let Ok(fetches) = session.uid_fetch(uid.to_string(), "BODY.PEEK[]") {
                for f in fetches.iter() {
                    if let Some(raw) = f.body() {
                        out.push(parse_raw_email(uid as i64, raw, max_body_chars));
                        break;
                    }
                }
            }
        }
        Ok(out)
    }
}

impl ImapMailClient for ReadOnlyImapClient {
    fn fetch_new_messages(
        &self,
        last_uid: i64,
        last_uidvalidity: &str,
        initial_days: i64,
        max_messages: usize,
    ) -> Result<(String, i64, Vec<ParsedEmail>)> {
        let (mut session, uv) = self.connect_and_examine()?;
        let effective_last = if !last_uidvalidity.is_empty() && !uv.is_empty() && uv != last_uidvalidity {
            0
        } else {
            last_uid
        };

        let mut uids: Vec<u32> = if effective_last > 0 {
            let query = format!("UID {}:*", effective_last + 1);
            session
                .uid_search(query)?
                .into_iter()
                .filter(|&u| (u as i64) > effective_last)
                .collect()
        } else {
            let since = imap_since_date(utc_now() - Duration::days(initial_days));
            session
                .uid_search(format!("SINCE {since}"))?
                .into_iter()
                .collect()
        };
        uids.sort_unstable();

        if uids.is_empty() {
            let _ = session.logout();
            return Ok((uv, effective_last, Vec::new()));
        }
        let start = uids.len().saturating_sub(max_messages);
        let target = &uids[start..];
        let msgs = Self::fetch_uids(&mut session, target, 6000)?;
        let max_uid = target
            .iter()
            .map(|&u| u as i64)
            .max()
            .unwrap_or(effective_last)
            .max(effective_last);
        let _ = session.logout();
        Ok((uv, max_uid, msgs))
    }

    fn search_messages(&self, query: &str, days: i64, max_messages: usize) -> Result<Vec<ParsedEmail>> {
        let (mut session, _uv) = self.connect_and_examine()?;
        let since = imap_since_date(utc_now() - Duration::days(days));
        let clean = query.split_whitespace().collect::<Vec<_>>().join(" ");
        let search_cmd = if clean.is_empty() {
            format!("SINCE {since}")
        } else {
            let safe = clean.replace(['"', '\\'], "");
            format!("SINCE {since} OR SUBJECT \"{safe}\" OR FROM \"{safe}\" TEXT \"{safe}\"")
        };
        let mut uids: Vec<u32> = session.uid_search(search_cmd)?.into_iter().collect();
        uids.sort_unstable();
        if uids.is_empty() {
            let _ = session.logout();
            return Ok(Vec::new());
        }
        let start = uids.len().saturating_sub(max_messages);
        let mut target = uids[start..].to_vec();
        target.reverse();
        let msgs = Self::fetch_uids(&mut session, &target, 2500)?;
        let _ = session.logout();
        Ok(msgs)
    }

    fn read_message(&self, uid: i64) -> Result<Option<ParsedEmail>> {
        let (mut session, _uv) = self.connect_and_examine()?;
        let mut msgs = Self::fetch_uids(&mut session, &[uid as u32], 8000)?;
        let _ = session.logout();
        Ok(msgs.pop())
    }
}

pub fn build_icloud_client(cfg: &BaldricConfig) -> Option<ReadOnlyImapClient> {
    if cfg.icloud_imap_user.is_empty() {
        return None;
    }
    let pw = cfg.icloud_imap_password();
    if pw.is_empty() {
        return None;
    }
    Some(ReadOnlyImapClient {
        host: cfg.icloud_imap_host.clone(),
        port: cfg.icloud_imap_port,
        user: cfg.icloud_imap_user.clone(),
        password: pw,
        mailbox: cfg.icloud_imap_mailbox.clone(),
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct MailSyncResult {
    pub enabled: bool,
    pub account: String,
    pub uidvalidity: String,
    pub max_uid: i64,
    pub new_messages: Vec<ParsedEmail>,
}

pub fn sync_icloud_mail(
    cfg: &BaldricConfig,
    db: &BaldricDB,
    client_override: Option<&dyn ImapMailClient>,
    days_override: Option<i64>,
    max_messages: usize,
) -> Result<MailSyncResult> {
    let owned_client;
    let client: &dyn ImapMailClient = match client_override {
        Some(c) => c,
        None => match build_icloud_client(cfg) {
            Some(c) => {
                owned_client = c;
                &owned_client
            }
            None => {
                return Ok(MailSyncResult {
                    enabled: false,
                    account: String::new(),
                    uidvalidity: String::new(),
                    max_uid: 0,
                    new_messages: Vec::new(),
                });
            }
        },
    };

    let account = cfg.icloud_imap_user.clone();
    let mailbox = cfg.icloud_imap_mailbox.clone();
    let last_uid: i64 = if days_override.is_some() {
        0
    } else {
        db.get_kv_or("icloud_imap_last_uid", "0")?
            .parse()
            .unwrap_or(0)
    };
    let last_uv = if days_override.is_some() {
        String::new()
    } else {
        db.get_kv_or("icloud_imap_uidvalidity", "")?
    };
    let initial_days = days_override.unwrap_or(cfg.icloud_imap_initial_days);

    let (uv, max_uid, msgs) =
        client.fetch_new_messages(last_uid, &last_uv, initial_days, max_messages)?;

    for m in &msgs {
        db.upsert_mail_cache(
            &account,
            &mailbox,
            m.uid,
            &m.message_id,
            &m.sender,
            &m.subject,
            &m.date_iso,
            &m.snippet,
            &m.body,
        )?;
    }

    if !uv.is_empty() {
        db.set_kv("icloud_imap_uidvalidity", &uv)?;
    }
    if max_uid > last_uid {
        db.set_kv("icloud_imap_last_uid", &max_uid.to_string())?;
    }
    db.prune_mail_cache(500)?;

    Ok(MailSyncResult {
        enabled: true,
        account,
        uidvalidity: uv,
        max_uid,
        new_messages: msgs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::load_config;
    use tempfile::tempdir;

    struct FakeImap {
        uv: String,
        msgs: Vec<ParsedEmail>,
    }

    impl ImapMailClient for FakeImap {
        fn fetch_new_messages(
            &self,
            last_uid: i64,
            last_uv: &str,
            _initial_days: i64,
            _max_messages: usize,
        ) -> Result<(String, i64, Vec<ParsedEmail>)> {
            let eff = if !last_uv.is_empty() && last_uv != self.uv {
                0
            } else {
                last_uid
            };
            let newer: Vec<ParsedEmail> = self.msgs.iter().filter(|m| m.uid > eff).cloned().collect();
            let max_u = newer.iter().map(|m| m.uid).max().unwrap_or(eff);
            Ok((self.uv.clone(), max_u, newer))
        }
        fn search_messages(&self, _q: &str, _d: i64, _m: usize) -> Result<Vec<ParsedEmail>> {
            Ok(self.msgs.clone())
        }
        fn read_message(&self, uid: i64) -> Result<Option<ParsedEmail>> {
            Ok(self.msgs.iter().find(|m| m.uid == uid).cloned())
        }
    }

    #[test]
    fn parse_html_email_and_sync_fts5() {
        let raw = b"From: billing@sunrise.ch\r\nSubject: =?UTF-8?Q?Rechnung_M=C3=A4rz?=\r\nDate: Fri, 11 Dec 2026 09:00:00 +0000\r\nContent-Type: text/html; charset=utf-8\r\n\r\n<html><head><style>body{}</style></head><body><p>Bitte CHF 59.00 zahlen.</p></body></html>";
        let parsed = parse_raw_email(42, raw, 6000);
        assert_eq!(parsed.subject, "Rechnung März");
        assert!(parsed.body.contains("CHF 59.00"));
        assert!(!parsed.body.contains("body{}"));

        let dir = tempdir().unwrap();
        let mut cfg = load_config(Some(dir.path())).unwrap();
        cfg.icloud_imap_user = "user@icloud.com".into();
        let db = BaldricDB::open(cfg.paths().db_file()).unwrap();
        let fake = FakeImap {
            uv: "1001".into(),
            msgs: vec![parsed],
        };
        let res = sync_icloud_mail(&cfg, &db, Some(&fake), None, 30).unwrap();
        assert_eq!(res.new_messages.len(), 1);
        assert_eq!(res.max_uid, 42);
        let hits = db.search_cached_mail("sunrise", Some("user@icloud.com"), 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].uid, 42);
    }
}
