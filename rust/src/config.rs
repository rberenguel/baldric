//! Configuration and state directory paths for Baldric (`~/.baldric/`).

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

pub const DEFAULT_KEYCHAIN_SERVICE: &str = "baldric-bot-token";
pub const DEFAULT_DISCORD_KEYCHAIN_SERVICE: &str = "baldric-discord-token";
pub const DEFAULT_ICLOUD_IMAP_KEYCHAIN_SERVICE: &str = "baldric-icloud-imap";
pub const DEFAULT_OPENCODE_KEYCHAIN_SERVICE: &str = "baldric-opencode-api-key";

pub fn default_models() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("intake".into(), "flash".into()),
        ("ingest".into(), "flash".into()),
        ("brief".into(), "flash".into()),
        ("review".into(), "flash".into()),
        ("scout".into(), "gemini-4-neon-medium".into()),
        ("worker_simple".into(), "flash_lite".into()),
        ("worker_standard".into(), "flash".into()),
        ("worker_medium".into(), "gemini-4-neon-medium".into()),
        ("worker_complex".into(), "gemini-4-neon-high".into()),
        ("dreamer_extract".into(), "flash".into()),
        ("dreamer_merge".into(), "flash".into()),
    ])
}

pub fn home_dir() -> PathBuf {
    dirs::home_dir().unwrap_or_else(|| PathBuf::from("."))
}

pub fn expand_tilde(raw: &str) -> PathBuf {
    if raw == "~" {
        return home_dir();
    }
    if let Some(rest) = raw.strip_prefix("~/") {
        return home_dir().join(rest);
    }
    PathBuf::from(raw)
}

pub fn detect_local_timezone() -> String {
    if let Ok(tz) = env::var("TZ") {
        if tz.contains('/') {
            return tz;
        }
    }
    if let Ok(resolved) = fs::canonicalize("/etc/localtime") {
        let s = resolved.to_string_lossy();
        if let Some((_, zone)) = s.split_once("/zoneinfo/") {
            if !zone.is_empty() {
                return zone.to_string();
            }
        }
    }
    "UTC".to_string()
}

pub fn default_repo_root() -> PathBuf {
    if let Ok(v) = env::var("BALDRIC_REPO_ROOT") {
        if !v.trim().is_empty() {
            return expand_tilde(v.trim());
        }
    }
    // Check parent of CARGO_MANIFEST_DIR or current executable
    let manifest_parent = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map(Path::to_path_buf);
    if let Some(p) = manifest_parent {
        if p.join("bin").exists() {
            return p;
        }
    }
    env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

#[derive(Debug, Clone)]
pub struct BaldricPaths {
    pub home: PathBuf,
}

impl BaldricPaths {
    pub fn new(home: PathBuf) -> Self {
        Self { home }
    }

    pub fn config_file(&self) -> PathBuf {
        self.home.join("config.json")
    }
    pub fn db_file(&self) -> PathBuf {
        self.home.join("baldric.db")
    }
    pub fn locks_dir(&self) -> PathBuf {
        self.home.join(".locks")
    }
    pub fn preferences_file(&self) -> PathBuf {
        self.home.join("PREFERENCES.md")
    }
    pub fn index_file(&self) -> PathBuf {
        self.home.join("INDEX.md")
    }
    pub fn reported_file(&self) -> PathBuf {
        self.home.join("reported.md")
    }
    pub fn brief_file(&self) -> PathBuf {
        self.home.join("BRIEF.md")
    }
    pub fn ledger_file(&self) -> PathBuf {
        self.home.join("LEDGER.md")
    }
    pub fn topics_dir(&self) -> PathBuf {
        self.home.join("topics")
    }
    pub fn tasks_dir(&self) -> PathBuf {
        self.home.join("tasks")
    }
    pub fn archive_dir(&self) -> PathBuf {
        self.home.join("archive")
    }
    pub fn queue_dir(&self) -> PathBuf {
        self.home.join("queue")
    }
    pub fn queue_processed_dir(&self) -> PathBuf {
        self.home.join("queue").join("processed")
    }
    pub fn ingest_dir(&self) -> PathBuf {
        self.home.join("ingest")
    }
    pub fn ingest_processed_dir(&self) -> PathBuf {
        self.home.join("ingest").join("processed")
    }
    pub fn logs_dir(&self) -> PathBuf {
        self.home.join("logs")
    }
    pub fn inbox_dir(&self) -> PathBuf {
        self.home.join("inbox")
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [
            self.home.clone(),
            self.locks_dir(),
            self.topics_dir(),
            self.tasks_dir(),
            self.archive_dir(),
            self.queue_dir(),
            self.queue_processed_dir(),
            self.ingest_dir(),
            self.ingest_processed_dir(),
            self.logs_dir(),
            self.inbox_dir(),
        ] {
            fs::create_dir_all(&dir)
                .with_context(|| format!("failed to create directory {}", dir.display()))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BaldricConfig {
    #[serde(skip)]
    pub home: PathBuf,
    pub repo_root: PathBuf,
    pub project_id: String,
    pub timezone: String,
    pub telegram_allowed_chat_id: i64,
    pub telegram_poll_timeout_sec: u64,
    pub discord_enabled: bool,
    pub discord_allowed_guild_id: String,
    pub discord_allowed_user_id: String,
    pub discord_default_channel_id: String,
    pub discord_keychain_service: String,
    pub discord_token_file: String,
    pub brief_targets: Vec<String>,
    pub debounce_sec: f64,
    pub loop_interval_sec: f64,
    pub run_timeout_sec: i64,
    pub worker_stall_sec: i64,
    pub idle_harvest_grace_sec: i64,
    pub dashboard_port: u16,
    pub intake_max_turns: i64,
    pub intake_max_age_hours: i64,
    pub automated_conv_retention_days: i64,
    pub interactive_conv_archive_days: i64,
    pub automated_conv_delete: bool,
    pub rate_limit_window_sec: f64,
    pub rate_limit_max_messages: usize,
    pub max_preferences_lines: usize,
    pub max_topic_lines: usize,
    pub top_k_topics: usize,
    pub reported_max_entries: usize,
    pub stalled_blocked_hours: i64,
    pub keychain_service: String,
    pub token_file: String,
    pub ingest_cron: String,
    pub daily_brief_cron: String,
    pub weekly_review_cron: String,
    pub scout_cron: String,
    pub sparks_route_id: String,
    pub dreamer_cron: String,
    pub gmail_enabled: bool,
    pub gmail_query: String,
    pub gcalendar_enabled: bool,
    pub gcalendar_lookahead_days: i64,
    pub gcalendar_ingest_cooldown_sec: i64,
    pub icloud_imap_enabled: bool,
    pub icloud_imap_host: String,
    pub icloud_imap_port: u16,
    pub icloud_imap_user: String,
    pub icloud_imap_mailbox: String,
    pub icloud_imap_keychain_service: String,
    pub icloud_imap_password_file: String,
    pub icloud_imap_initial_days: i64,
    pub apple_reminders_enabled: bool,
    pub apple_reminders_bin: String,
    pub apple_reminders_lists: Vec<String>,
    pub apple_reminders_complete_writeback: bool,
    pub apple_reminders_poll_interval_sec: i64,
    pub apple_reminders_completed_lookback_days: i64,
    pub local_prefilter_enabled: bool,
    pub local_llm_url: String,
    pub local_llm_bin: String,
    pub local_llm_model_path: String,
    pub local_llm_autostart: bool,
    pub opencode_enabled: bool,
    pub opencode_base_url: String,
    pub opencode_keychain_service: String,
    pub opencode_api_key_file: String,
    pub opencode_digest_model: String,
    pub opencode_filter_model: String,
    pub project_roots: Vec<String>,
    pub project_lookback_days: i64,
    pub project_decay_days: i64,
    pub conversation_decay_days: i64,
    pub project_max_items: usize,
    pub project_ignore_names: Vec<String>,
    pub brain_dir: String,
    pub agentapi_bin: String,
    pub models: BTreeMap<String, String>,
}

impl Default for BaldricConfig {
    fn default() -> Self {
        let hd = home_dir();
        let default_home = hd.join(".baldric");
        Self {
            home: default_home.clone(),
            repo_root: default_repo_root(),
            project_id: String::new(),
            timezone: detect_local_timezone(),
            telegram_allowed_chat_id: 0,
            telegram_poll_timeout_sec: 20,
            discord_enabled: false,
            discord_allowed_guild_id: String::new(),
            discord_allowed_user_id: String::new(),
            discord_default_channel_id: String::new(),
            discord_keychain_service: DEFAULT_DISCORD_KEYCHAIN_SERVICE.into(),
            discord_token_file: hd
                .join(".config")
                .join("baldric")
                .join("discord_bot_token")
                .to_string_lossy()
                .to_string(),
            brief_targets: vec!["telegram".into()],
            debounce_sec: 3.0,
            loop_interval_sec: 1.0,
            run_timeout_sec: 900,
            worker_stall_sec: 120,
            idle_harvest_grace_sec: 15,
            dashboard_port: 9000,
            intake_max_turns: 40,
            intake_max_age_hours: 168,
            automated_conv_retention_days: 1,
            interactive_conv_archive_days: 14,
            automated_conv_delete: false,
            rate_limit_window_sec: 10.0,
            rate_limit_max_messages: 3,
            max_preferences_lines: 50,
            max_topic_lines: 150,
            top_k_topics: 5,
            reported_max_entries: 30,
            stalled_blocked_hours: 48,
            keychain_service: DEFAULT_KEYCHAIN_SERVICE.into(),
            token_file: hd
                .join(".config")
                .join("baldric")
                .join("bot_token")
                .to_string_lossy()
                .to_string(),
            ingest_cron: "0 7-23 * * *".into(),
            daily_brief_cron: "30 8 * * *".into(),
            weekly_review_cron: "0 19 * * 0".into(),
            scout_cron: "0 10 * * *".into(),
            sparks_route_id: String::new(),
            dreamer_cron: "0 3 * * *".into(),
            gmail_enabled: true,
            gmail_query: "in:inbox".into(),
            gcalendar_enabled: true,
            gcalendar_lookahead_days: 7,
            gcalendar_ingest_cooldown_sec: 10800,
            icloud_imap_enabled: false,
            icloud_imap_host: "imap.mail.me.com".into(),
            icloud_imap_port: 993,
            icloud_imap_user: String::new(),
            icloud_imap_mailbox: "INBOX".into(),
            icloud_imap_keychain_service: DEFAULT_ICLOUD_IMAP_KEYCHAIN_SERVICE.into(),
            icloud_imap_password_file: hd
                .join(".config")
                .join("baldric")
                .join("icloud_imap_password")
                .to_string_lossy()
                .to_string(),
            icloud_imap_initial_days: 14,
            apple_reminders_enabled: false,
            apple_reminders_bin: default_repo_root()
                .join("bin")
                .join("baldric-reminders")
                .to_string_lossy()
                .to_string(),
            apple_reminders_lists: vec!["Baldric".into()],
            apple_reminders_complete_writeback: true,
            apple_reminders_poll_interval_sec: 60,
            apple_reminders_completed_lookback_days: 14,
            local_prefilter_enabled: false,
            local_llm_url: "http://127.0.0.1:8089".into(),
            local_llm_bin: "/opt/homebrew/bin/llama-server".into(),
            local_llm_model_path: default_home
                .join("models")
                .join("Qwen3.5-4B-Q4_K_M.gguf")
                .to_string_lossy()
                .to_string(),
            local_llm_autostart: true,
            opencode_enabled: false,
            opencode_base_url: "https://opencode.ai/inference/go".into(),
            opencode_keychain_service: DEFAULT_OPENCODE_KEYCHAIN_SERVICE.into(),
            opencode_api_key_file: hd
                .join(".config")
                .join("baldric")
                .join("opencode_api_key")
                .to_string_lossy()
                .to_string(),
            opencode_digest_model: "kimi-k3.1-pro".into(),
            opencode_filter_model: "glm-5.3".into(),
            project_roots: vec![hd.join("code").to_string_lossy().to_string()],
            project_lookback_days: 21,
            project_decay_days: 21,
            conversation_decay_days: 14,
            project_max_items: 12,
            project_ignore_names: Vec::new(),
            brain_dir: hd
                .join(".gemini")
                .join("antigravity")
                .join("brain")
                .to_string_lossy()
                .to_string(),
            agentapi_bin: hd
                .join(".gemini")
                .join("antigravity")
                .join("bin")
                .join("agentapi")
                .to_string_lossy()
                .to_string(),
            models: default_models(),
        }
    }
}

impl BaldricConfig {
    pub fn paths(&self) -> BaldricPaths {
        BaldricPaths::new(self.home.clone())
    }

    pub fn save(&self) -> Result<()> {
        let paths = self.paths();
        paths.ensure_dirs()?;
        let cfg_file = paths.config_file();
        let tmp = cfg_file.with_extension("json.tmp");
        let content = serde_json::to_string_pretty(self)? + "\n";
        fs::write(&tmp, content)?;
        fs::rename(&tmp, &cfg_file)?;
        Ok(())
    }

    fn read_keychain_secret(service: &str) -> String {
        if !cfg!(target_os = "macos")
            || env::var("BALDRIC_DISABLE_KEYCHAIN").as_deref() == Ok("1")
            || service.is_empty()
        {
            return String::new();
        }
        let out = Command::new("security")
            .args(["find-generic-password", "-s", service, "-w"])
            .output();
        if let Ok(output) = out {
            if output.status.success() {
                return String::from_utf8_lossy(&output.stdout).trim().to_string();
            }
        }
        String::new()
    }

    fn read_secret_file(path_str: &str) -> String {
        if path_str.is_empty() {
            return String::new();
        }
        let p = expand_tilde(path_str);
        if p.is_file() {
            if let Ok(s) = fs::read_to_string(&p) {
                return s.trim().to_string();
            }
        }
        String::new()
    }

    pub fn telegram_token_with_source(&self) -> (String, &'static str) {
        for var in ["BALDRIC_BOT_TOKEN", "BALDRIC_TELEGRAM_BOT_TOKEN"] {
            if let Ok(v) = env::var(var) {
                let t = v.trim();
                if !t.is_empty() {
                    return (t.to_string(), "env");
                }
            }
        }
        let kc = Self::read_keychain_secret(&self.keychain_service);
        if !kc.is_empty() {
            return (kc, "keychain");
        }
        let f = Self::read_secret_file(&self.token_file);
        if !f.is_empty() {
            return (f, "file");
        }
        (String::new(), "none")
    }

    pub fn telegram_bot_token(&self) -> String {
        self.telegram_token_with_source().0
    }

    pub fn discord_token_with_source(&self) -> (String, &'static str) {
        for var in ["BALDRIC_DISCORD_BOT_TOKEN", "BALDRIC_DISCORD_TOKEN"] {
            if let Ok(v) = env::var(var) {
                let t = v.trim();
                if !t.is_empty() {
                    return (t.to_string(), "env");
                }
            }
        }
        let kc = Self::read_keychain_secret(&self.discord_keychain_service);
        if !kc.is_empty() {
            return (kc, "keychain");
        }
        let f = Self::read_secret_file(&self.discord_token_file);
        if !f.is_empty() {
            return (f, "file");
        }
        (String::new(), "none")
    }

    pub fn discord_bot_token(&self) -> String {
        self.discord_token_with_source().0
    }

    pub fn icloud_imap_password_with_source(&self) -> (String, &'static str) {
        if let Ok(v) = env::var("BALDRIC_ICLOUD_IMAP_PASSWORD") {
            let t = v.trim();
            if !t.is_empty() {
                return (t.to_string(), "env");
            }
        }
        let kc = Self::read_keychain_secret(&self.icloud_imap_keychain_service);
        if !kc.is_empty() {
            return (kc, "keychain");
        }
        let f = Self::read_secret_file(&self.icloud_imap_password_file);
        if !f.is_empty() {
            return (f, "file");
        }
        (String::new(), "none")
    }

    pub fn icloud_imap_password(&self) -> String {
        self.icloud_imap_password_with_source().0
    }

    pub fn opencode_api_key_with_source(&self) -> (String, &'static str) {
        for var in ["BALDRIC_OPENCODE_API_KEY", "OPENCODE_API_KEY"] {
            if let Ok(v) = env::var(var) {
                let t = v.trim();
                if !t.is_empty() {
                    return (t.to_string(), "env");
                }
            }
        }
        let kc = Self::read_keychain_secret(&self.opencode_keychain_service);
        if !kc.is_empty() {
            return (kc, "keychain");
        }
        let f = Self::read_secret_file(&self.opencode_api_key_file);
        if !f.is_empty() {
            return (f, "file");
        }
        (String::new(), "none")
    }

    pub fn opencode_api_key(&self) -> String {
        self.opencode_api_key_with_source().0
    }

    pub fn model_for_complexity(&self, complexity: &str) -> String {
        let key = complexity.trim().to_lowercase();
        let fallback = |k: &str, d: &str| {
            self.models
                .get(k)
                .cloned()
                .unwrap_or_else(|| d.to_string())
        };
        match key.as_str() {
            "simple" | "low" => fallback("worker_simple", "flash_lite"),
            "flash_lite" => "flash_lite".into(),
            "" | "standard" => fallback("worker_standard", "flash"),
            "flash" => "flash".into(),
            "medium" | "neon" | "neon_medium" => {
                fallback("worker_medium", "gemini-4-neon-medium")
            }
            "complex" | "high" | "neon_high" | "pro" => {
                fallback("worker_complex", "gemini-4-neon-high")
            }
            other => other.to_string(),
        }
    }
}

pub fn get_baldric_home(override_home: Option<&Path>) -> PathBuf {
    let raw = if let Some(p) = override_home {
        expand_tilde(&p.to_string_lossy())
    } else if let Ok(v) = env::var("BALDRIC_HOME") {
        if !v.trim().is_empty() {
            expand_tilde(v.trim())
        } else {
            home_dir().join(".baldric")
        }
    } else {
        home_dir().join(".baldric")
    };
    fs::canonicalize(&raw).unwrap_or(raw)
}

pub fn load_config(home_override: Option<&Path>) -> Result<BaldricConfig> {
    let resolved_home = get_baldric_home(home_override);
    let mut cfg = BaldricConfig {
        home: resolved_home.clone(),
        ..BaldricConfig::default()
    };
    if let Ok(pid) = env::var("ANTIGRAVITY_PROJECT_ID") {
        if !pid.trim().is_empty() {
            cfg.project_id = pid;
        }
    }

    let config_path = cfg.paths().config_file();
    if config_path.exists() {
        let text = fs::read_to_string(&config_path)
            .with_context(|| format!("failed to read {}", config_path.display()))?;
        let mut parsed: BaldricConfig = serde_json::from_str(&text)
            .with_context(|| format!("failed to parse {}", config_path.display()))?;
        parsed.home = resolved_home;
        if parsed.project_id.is_empty() {
            parsed.project_id = cfg.project_id;
        }
        // Merge default model keys so partial `models` maps don't drop defaults
        let mut merged_models = default_models();
        for (k, v) in parsed.models {
            merged_models.insert(k, v);
        }
        parsed.models = merged_models;
        cfg = parsed;
    }

    if let Ok(chat_str) = env::var("BALDRIC_TELEGRAM_CHAT_ID") {
        if let Ok(cid) = chat_str.trim().parse::<i64>() {
            cfg.telegram_allowed_chat_id = cid;
        }
    }
    Ok(cfg)
}
