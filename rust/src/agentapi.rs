//! Wrapper around Antigravity's `agentapi` CLI and `ConversationService` HTTP+JSON API.

use regex::Regex;
use serde_json::{json, Value};
use std::env;
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct DispatchResult {
    pub ok: bool,
    pub conversation_id: String,
    pub raw_output: String,
    pub error: String,
}

impl DispatchResult {
    pub fn ok(conversation_id: String, raw_output: String) -> Self {
        Self {
            ok: true,
            conversation_id,
            raw_output,
            error: String::new(),
        }
    }

    pub fn err(error: String) -> Self {
        Self {
            ok: false,
            conversation_id: String::new(),
            raw_output: String::new(),
            error,
        }
    }
}

pub trait AgentDispatcher {
    fn new_conversation(
        &mut self,
        prompt: &str,
        model: &str,
        title: &str,
        tags: &[String],
    ) -> DispatchResult;

    fn new_conversation_in_project(
        &mut self,
        prompt: &str,
        model: &str,
        title: &str,
        tags: &[String],
        _project_id_override: Option<&str>,
    ) -> DispatchResult {
        self.new_conversation(prompt, model, title, tags)
    }

    fn send_message(&mut self, conversation_id: &str, content: &str, title: &str) -> DispatchResult;

    fn send_message_as_user(
        &mut self,
        conversation_id: &str,
        content: &str,
        _model: Option<&str>,
        title: &str,
    ) -> DispatchResult {
        self.send_message(conversation_id, content, title)
    }

    fn get_run_state(&self, conversation_id: &str) -> Option<String>;

    /// Returns `(run_state, update_time_iso)` from ConversationService/GetConversation.
    fn get_conversation_status(&self, conversation_id: &str) -> Option<(String, String)> {
        self.get_run_state(conversation_id)
            .map(|st| (st, String::new()))
    }

    fn list_conversations(&self, page_size: usize, include_archived: bool) -> Vec<Value>;

    fn archive_conversation(&mut self, _conversation_id: &str) -> Result<(), String> {
        Err("archive_conversation not implemented".into())
    }

    fn delete_conversation(&mut self, _conversation_id: &str) -> Result<(), String> {
        Err("delete_conversation not implemented".into())
    }
}

fn uuid_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
            .unwrap()
    })
}

pub fn extract_conversation_id(text: &str) -> String {
    extract_conversation_id_excluding(text, "")
}

/// Extract the newly created conversation UUID from `agentapi` / `CreateConversation` output,
/// ignoring any UUIDs that merely appeared inside the echoed prompt text (e.g. ledger provenance IDs).
pub fn extract_conversation_id_excluding(text: &str, prompt: &str) -> String {
    if let Ok(parsed) = serde_json::from_str::<Value>(text) {
        for ptr in [
            "/conversationId",
            "/conversation_id",
            "/id",
            "/conversation/id",
            "/response/conversationId",
            "/response/cascadeId",
            "/response/id",
        ] {
            if let Some(s) = parsed.pointer(ptr).and_then(|v| v.as_str()) {
                if !s.is_empty() {
                    return s.to_string();
                }
            }
        }
    }

    let prompt_uuids: std::collections::HashSet<&str> = if prompt.is_empty() {
        std::collections::HashSet::new()
    } else {
        uuid_re().find_iter(prompt).map(|m| m.as_str()).collect()
    };

    // First look for lines explicitly mentioning conversation/cascade ID
    for line in text.lines().rev() {
        let lower = line.to_lowercase();
        if lower.contains("conversation") || lower.contains("cascade") || lower.contains("id:") {
            if let Some(m) = uuid_re()
                .find_iter(line)
                .map(|m| m.as_str())
                .filter(|u| !prompt_uuids.contains(u))
                .last()
            {
                return m.to_string();
            }
        }
    }

    // Prefer the last UUID in output that did NOT originate from the prompt
    if let Some(u) = uuid_re()
        .find_iter(text)
        .map(|m| m.as_str())
        .filter(|u| !prompt_uuids.contains(u))
        .last()
    {
        return u.to_string();
    }

    uuid_re()
        .find_iter(text)
        .last()
        .map(|m| m.as_str().to_string())
        .unwrap_or_default()
}

pub struct AntigravityDispatcher {
    pub agentapi_bin: String,
    pub project_id: String,
}

pub fn build_update_conversation_archive_body(conversation_id: &str) -> Value {
    json!({
        "conversationId": conversation_id,
        "annotations": {
            "archived": true
        }
    })
}

pub fn build_delete_conversation_body(conversation_id: &str) -> Value {
    json!({
        "conversationId": conversation_id
    })
}

pub fn build_send_message_as_user_args(
    conversation_id: &str,
    content: &str,
    model: Option<&str>,
) -> Vec<String> {
    let mut args = vec!["send-message".to_string(), "--as-user".to_string()];
    if let Some(m) = model {
        if !m.trim().is_empty() {
            args.push(format!("--model={}", m.trim()));
        }
    }
    args.push("--".to_string());
    args.push(conversation_id.to_string());
    args.push(content.to_string());
    args
}

impl AntigravityDispatcher {
    pub fn new(agentapi_bin: String, project_id: String) -> Self {
        let pid = if project_id.is_empty() {
            env::var("ANTIGRAVITY_PROJECT_ID").unwrap_or_default()
        } else {
            project_id
        };
        Self {
            agentapi_bin,
            project_id: pid,
        }
    }

    fn ls_endpoint(&self, method: &str) -> Option<(String, String)> {
        let addr = env::var("ANTIGRAVITY_LS_ADDRESS").ok()?.trim().to_string();
        let csrf = env::var("ANTIGRAVITY_CSRF_TOKEN").ok()?.trim().to_string();
        if addr.is_empty() || csrf.is_empty() {
            return None;
        }
        Some((
            format!("http://{addr}/product.v1.ConversationService/{method}"),
            csrf,
        ))
    }

    fn create_conversation_http(
        &self,
        prompt: &str,
        model: &str,
        title: &str,
        tags: &[String],
        project_id: &str,
    ) -> Result<DispatchResult, String> {
        let Some((url, csrf)) = self.ls_endpoint("CreateConversation") else {
            return Err("ANTIGRAVITY_LS_ADDRESS or ANTIGRAVITY_CSRF_TOKEN not set".into());
        };
        let mut body = json!({
            "model": model,
            "prompt": [{"text": prompt}],
        });
        if !title.is_empty() {
            body["title"] = Value::String(title.to_string());
        }
        if !project_id.is_empty() {
            body["projectId"] = Value::String(project_id.to_string());
        }
        if !tags.is_empty() {
            body["tags"] = json!(tags);
        }
        match ureq::post(&url)
            .timeout(Duration::from_secs(20))
            .set("Content-Type", "application/json")
            .set("Connect-Protocol-Version", "1")
            .set("x-antigravity-csrf-token", &csrf)
            .send_json(body)
        {
            Ok(resp) => {
                let raw = resp.into_string().unwrap_or_default();
                let cid = extract_conversation_id_excluding(&raw, prompt);
                Ok(DispatchResult::ok(cid, raw))
            }
            Err(e) => Err(e.to_string()),
        }
    }
}

impl AgentDispatcher for AntigravityDispatcher {
    fn new_conversation(
        &mut self,
        prompt: &str,
        model: &str,
        title: &str,
        tags: &[String],
    ) -> DispatchResult {
        let mut cmd = Command::new(&self.agentapi_bin);
        cmd.arg("new-conversation").arg(format!("--model={model}"));
        if !title.is_empty() {
            cmd.arg(format!("--title={title}"));
        }
        cmd.arg("--").arg(prompt);

        let cli_err = match cmd.output() {
            Ok(out) => {
                let stdout = String::from_utf8_lossy(&out.stdout).to_string();
                let stderr = String::from_utf8_lossy(&out.stderr).to_string();
                let combined = if stderr.is_empty() {
                    stdout.clone()
                } else {
                    format!("{stdout}\n{stderr}")
                };
                if out.status.success() {
                    let cid = extract_conversation_id_excluding(
                        if stdout.is_empty() { &combined } else { &stdout },
                        prompt,
                    );
                    return DispatchResult::ok(cid, combined.trim().to_string());
                }
                let trimmed = combined.trim().to_string();
                if trimmed.is_empty() {
                    format!("exit code {:?}", out.status.code())
                } else {
                    trimmed
                }
            }
            Err(e) => e.to_string(),
        };

        match self.create_conversation_http(prompt, model, title, tags, &self.project_id) {
            Ok(res) => res,
            Err(http_err) => DispatchResult::err(format!(
                "agentapi failed ({cli_err}); HTTP fallback failed ({http_err})"
            )),
        }
    }

    fn new_conversation_in_project(
        &mut self,
        prompt: &str,
        model: &str,
        title: &str,
        tags: &[String],
        project_id_override: Option<&str>,
    ) -> DispatchResult {
        let target_pid = project_id_override.unwrap_or("").trim();
        if target_pid.is_empty() || target_pid == self.project_id {
            return self.new_conversation(prompt, model, title, tags);
        }
        match self.create_conversation_http(prompt, model, title, tags, target_pid) {
            Ok(res) => res,
            Err(e) => DispatchResult::err(format!(
                "failed to create conversation in project {target_pid}: {e}"
            )),
        }
    }

    fn send_message(&mut self, conversation_id: &str, content: &str, title: &str) -> DispatchResult {
        let mut cmd = Command::new(&self.agentapi_bin);
        cmd.arg("send-message");
        if !title.is_empty() {
            cmd.arg(format!("--title={title}"));
        }
        cmd.arg("--").arg(conversation_id).arg(content);

        match cmd.output() {
            Ok(out) => {
                let stdout = String::from_utf8_lossy(&out.stdout).to_string();
                let stderr = String::from_utf8_lossy(&out.stderr).to_string();
                let combined = if stderr.is_empty() {
                    stdout
                } else {
                    format!("{stdout}\n{stderr}")
                };
                if out.status.success() {
                    DispatchResult::ok(conversation_id.to_string(), combined.trim().to_string())
                } else {
                    DispatchResult {
                        ok: false,
                        conversation_id: conversation_id.to_string(),
                        raw_output: String::new(),
                        error: combined.trim().to_string(),
                    }
                }
            }
            Err(e) => DispatchResult {
                ok: false,
                conversation_id: conversation_id.to_string(),
                raw_output: String::new(),
                error: e.to_string(),
            },
        }
    }

    fn send_message_as_user(
        &mut self,
        conversation_id: &str,
        content: &str,
        model: Option<&str>,
        title: &str,
    ) -> DispatchResult {
        let mut cmd = Command::new(&self.agentapi_bin);
        for arg in build_send_message_as_user_args(conversation_id, content, model) {
            cmd.arg(arg);
        }

        match cmd.output() {
            Ok(out) => {
                let stdout = String::from_utf8_lossy(&out.stdout).to_string();
                let stderr = String::from_utf8_lossy(&out.stderr).to_string();
                let combined = if stderr.is_empty() {
                    stdout
                } else {
                    format!("{stdout}\n{stderr}")
                };
                if out.status.success() {
                    DispatchResult::ok(conversation_id.to_string(), combined.trim().to_string())
                } else {
                    let lower = combined.to_lowercase();
                    if lower.contains("unknown flag") || lower.contains("flag provided but not defined") {
                        return self.send_message(conversation_id, content, title);
                    }
                    DispatchResult {
                        ok: false,
                        conversation_id: conversation_id.to_string(),
                        raw_output: String::new(),
                        error: combined.trim().to_string(),
                    }
                }
            }
            Err(e) => DispatchResult {
                ok: false,
                conversation_id: conversation_id.to_string(),
                raw_output: String::new(),
                error: e.to_string(),
            },
        }
    }

    fn get_run_state(&self, conversation_id: &str) -> Option<String> {
        self.get_conversation_status(conversation_id)
            .map(|(st, _)| st)
    }

    fn get_conversation_status(&self, conversation_id: &str) -> Option<(String, String)> {
        if conversation_id.is_empty() {
            return None;
        }
        let (url, csrf) = self.ls_endpoint("GetConversation")?;
        let resp = ureq::post(&url)
            .timeout(Duration::from_secs(5))
            .set("Content-Type", "application/json")
            .set("Connect-Protocol-Version", "1")
            .set("x-antigravity-csrf-token", &csrf)
            .send_json(json!({"conversationId": conversation_id}))
            .ok()?;
        let parsed: Value = resp.into_json().ok()?;
        let run_state = parsed
            .pointer("/state/runState")
            .and_then(|v| v.as_str())?
            .to_string();
        let update_time = parsed
            .pointer("/state/updateTime")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        Some((run_state, update_time))
    }

    fn list_conversations(&self, page_size: usize, include_archived: bool) -> Vec<Value> {
        let Some((url, csrf)) = self.ls_endpoint("ListConversations") else {
            return Vec::new();
        };
        let ps = page_size.clamp(1, 100);
        let Ok(resp) = ureq::post(&url)
            .timeout(Duration::from_secs(8))
            .set("Content-Type", "application/json")
            .set("Connect-Protocol-Version", "1")
            .set("x-antigravity-csrf-token", &csrf)
            .send_json(json!({"pageSize": ps, "includeArchived": include_archived}))
        else {
            return Vec::new();
        };
        let Ok(parsed) = resp.into_json::<Value>() else {
            return Vec::new();
        };
        parsed
            .get("conversations")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default()
    }

    fn archive_conversation(&mut self, conversation_id: &str) -> Result<(), String> {
        if conversation_id.trim().is_empty() {
            return Err("empty conversation_id".into());
        }
        let Some((url, csrf)) = self.ls_endpoint("UpdateConversation") else {
            return Err("ANTIGRAVITY_LS_ADDRESS or ANTIGRAVITY_CSRF_TOKEN not set".into());
        };
        ureq::post(&url)
            .timeout(Duration::from_secs(10))
            .set("Content-Type", "application/json")
            .set("Connect-Protocol-Version", "1")
            .set("x-antigravity-csrf-token", &csrf)
            .send_json(build_update_conversation_archive_body(conversation_id))
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn delete_conversation(&mut self, conversation_id: &str) -> Result<(), String> {
        if conversation_id.trim().is_empty() {
            return Err("empty conversation_id".into());
        }
        let Some((url, csrf)) = self.ls_endpoint("DeleteConversation") else {
            return Err("ANTIGRAVITY_LS_ADDRESS or ANTIGRAVITY_CSRF_TOKEN not set".into());
        };
        ureq::post(&url)
            .timeout(Duration::from_secs(10))
            .set("Content-Type", "application/json")
            .set("Connect-Protocol-Version", "1")
            .set("x-antigravity-csrf-token", &csrf)
            .send_json(build_delete_conversation_body(conversation_id))
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        build_delete_conversation_body, build_send_message_as_user_args,
        build_update_conversation_archive_body, extract_conversation_id_excluding,
    };

    #[test]
    fn send_message_as_user_omits_title_flag() {
        let args = build_send_message_as_user_args("conv-123", "hello", Some("gemini-4-neon-medium"));
        assert!(args.iter().any(|a| a == "--as-user"));
        assert!(args.iter().any(|a| a == "--model=gemini-4-neon-medium"));
        assert!(!args.iter().any(|a| a.starts_with("--title")));
        assert_eq!(&args[args.len() - 3..], ["--", "conv-123", "hello"]);
    }

    #[test]
    fn extract_conversation_id_ignores_prompt_uuids() {
        let prompt = "Ledger item (src: antigravity:557c72d8-ab64-49f7-b426-ed2f58c2f09d)";
        let output = "Prompt echoed: 557c72d8-ab64-49f7-b426-ed2f58c2f09d\nStarted conversation c08968b2-f80b-4951-b1a6-a696f0f738e0\n";
        assert_eq!(
            extract_conversation_id_excluding(output, prompt),
            "c08968b2-f80b-4951-b1a6-a696f0f738e0"
        );
    }

    #[test]
    fn archive_and_delete_payloads_match_conversation_service_schema() {
        let arch = build_update_conversation_archive_body("conv-abc");
        assert_eq!(arch["conversationId"], "conv-abc");
        assert_eq!(arch["annotations"]["archived"], true);

        let del = build_delete_conversation_body("conv-xyz");
        assert_eq!(del["conversationId"], "conv-xyz");
    }
}
