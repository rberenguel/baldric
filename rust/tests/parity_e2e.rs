//! Full end-to-end parity tests for the Rust Baldric daemon, ingest pipeline, and CLI binary.

use anyhow::Result;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;
use tempfile::tempdir;

use baldric::agentapi::{AgentDispatcher, DispatchResult};
use baldric::config::load_config;
use baldric::daemon::{ensure_git_info_exclude, prune_stale_handoffs, BaldricDaemon};
use baldric::db::{format_iso, utc_now};
use baldric::discord::{DiscordEvent, DiscordTransport};
use baldric::hygiene::{cleanup_stale_conversations, ConvCleanupOpts};
use baldric::ingest::{run_deterministic_ingest, IngestSource, SourceCollectResult};
use baldric::local_llm::LocalLlamaTransport;
use baldric::memory::{create_task, parse_task_file, scan_dream_deltas, write_topic, CreateTaskOpts};
use baldric::route::RouteId;
use baldric::telegram::{SlidingWindowRateLimiter, TelegramTransport};

use std::cell::RefCell;
use std::sync::{Arc, Mutex};

type SentMessage = (String, Option<Value>, Option<i64>);

struct RecordingTelegram {
    incoming: RefCell<Vec<Value>>,
    sent_messages: RefCell<Vec<SentMessage>>,
    sent_documents: RefCell<Vec<(String, String, Option<i64>)>>,
    created_topics: RefCell<Vec<(i64, String)>>,
    answered_callbacks: RefCell<Vec<(String, String)>>,
    rate_limiter: SlidingWindowRateLimiter,
    seq: RefCell<i64>,
    topic_seq: RefCell<i64>,
}

impl RecordingTelegram {
    fn new() -> Self {
        Self {
            incoming: RefCell::new(Vec::new()),
            sent_messages: RefCell::new(Vec::new()),
            sent_documents: RefCell::new(Vec::new()),
            created_topics: RefCell::new(Vec::new()),
            answered_callbacks: RefCell::new(Vec::new()),
            rate_limiter: SlidingWindowRateLimiter::new(20, 10.0),
            seq: RefCell::new(100),
            topic_seq: RefCell::new(500),
        }
    }
}

impl TelegramTransport for RecordingTelegram {
    fn enabled(&self) -> bool {
        true
    }
    fn allow_send(&mut self) -> bool {
        self.rate_limiter.allow()
    }
    fn get_updates(&self, offset: i64, _timeout: Option<u64>) -> Result<Vec<Value>> {
        Ok(self
            .incoming
            .borrow()
            .iter()
            .filter(|u| u.get("update_id").and_then(|v| v.as_i64()).unwrap_or(0) >= offset)
            .cloned()
            .collect())
    }
    fn answer_callback_query(&self, id: &str, text: &str) {
        self.answered_callbacks
            .borrow_mut()
            .push((id.to_string(), text.to_string()));
    }
    fn create_forum_topic(&self, name: &str) -> Result<i64> {
        let mut s = self.topic_seq.borrow_mut();
        *s += 1;
        let tid = *s;
        self.created_topics
            .borrow_mut()
            .push((tid, name.to_string()));
        Ok(tid)
    }
    fn send_message(
        &self,
        text: &str,
        _markdown: bool,
        reply_markup: Option<&Value>,
        thread_id: Option<i64>,
    ) -> Result<Option<String>> {
        let mut s = self.seq.borrow_mut();
        *s += 1;
        self.sent_messages
            .borrow_mut()
            .push((text.to_string(), reply_markup.cloned(), thread_id));
        Ok(Some(s.to_string()))
    }
    fn send_document(
        &self,
        file_path: &Path,
        caption: &str,
        _markdown: bool,
        _reply_markup: Option<&Value>,
        thread_id: Option<i64>,
    ) -> Result<Option<String>> {
        let mut s = self.seq.borrow_mut();
        *s += 1;
        self.sent_documents.borrow_mut().push((
            file_path.to_string_lossy().to_string(),
            caption.to_string(),
            thread_id,
        ));
        Ok(Some(s.to_string()))
    }
    fn download_file(
        &self,
        file_id: &str,
        dest_dir: &Path,
        suggested_name: Option<&str>,
    ) -> Result<std::path::PathBuf> {
        fs::create_dir_all(dest_dir)?;
        let fname = suggested_name.unwrap_or(file_id);
        let p = dest_dir.join(fname);
        fs::write(&p, b"test")?;
        Ok(p)
    }
}

#[derive(Default)]
struct FakeDispatcher {
    new_calls: Vec<Value>,
    send_calls: Vec<Value>,
    run_states: HashMap<String, String>,
    update_times: HashMap<String, String>,
    listed_convs: Vec<Value>,
    archived_convs: Vec<String>,
    deleted_convs: Vec<String>,
    seq: u64,
}

impl AgentDispatcher for FakeDispatcher {
    fn new_conversation(
        &mut self,
        prompt: &str,
        model: &str,
        title: &str,
        tags: &[String],
    ) -> DispatchResult {
        self.new_conversation_in_project(prompt, model, title, tags, None)
    }

    fn new_conversation_in_project(
        &mut self,
        prompt: &str,
        model: &str,
        title: &str,
        tags: &[String],
        project_id_override: Option<&str>,
    ) -> DispatchResult {
        self.seq += 1;
        let cid = format!("00000000-0000-4000-8000-{:012}", self.seq);
        self.new_calls.push(json!({
            "conversation_id": cid,
            "prompt": prompt,
            "model": model,
            "title": title,
            "tags": tags,
            "project_id": project_id_override,
        }));
        self.run_states.insert(cid.clone(), "RUN_STATE_RUNNING".into());
        DispatchResult::ok(cid, "ok".into())
    }

    fn send_message(&mut self, conversation_id: &str, content: &str, title: &str) -> DispatchResult {
        self.send_calls.push(json!({
            "conversation_id": conversation_id,
            "content": content,
            "title": title,
            "as_user": false,
        }));
        self.run_states
            .insert(conversation_id.to_string(), "RUN_STATE_RUNNING".into());
        DispatchResult::ok(conversation_id.to_string(), "ok".into())
    }

    fn send_message_as_user(
        &mut self,
        conversation_id: &str,
        content: &str,
        model: Option<&str>,
        title: &str,
    ) -> DispatchResult {
        self.send_calls.push(json!({
            "conversation_id": conversation_id,
            "content": content,
            "model": model,
            "title": title,
            "as_user": true,
        }));
        self.run_states
            .insert(conversation_id.to_string(), "RUN_STATE_RUNNING".into());
        DispatchResult::ok(conversation_id.to_string(), "ok".into())
    }

    fn get_run_state(&self, conversation_id: &str) -> Option<String> {
        self.run_states.get(conversation_id).cloned()
    }

    fn get_conversation_status(&self, conversation_id: &str) -> Option<(String, String)> {
        let st = self.run_states.get(conversation_id)?.clone();
        let ut = self
            .update_times
            .get(conversation_id)
            .cloned()
            .unwrap_or_default();
        Some((st, ut))
    }

    fn list_conversations(&self, _page_size: usize, _include_archived: bool) -> Vec<Value> {
        self.listed_convs.clone()
    }

    fn archive_conversation(&mut self, conversation_id: &str) -> Result<(), String> {
        self.archived_convs.push(conversation_id.to_string());
        Ok(())
    }

    fn delete_conversation(&mut self, conversation_id: &str) -> Result<(), String> {
        self.deleted_convs.push(conversation_id.to_string());
        Ok(())
    }
}

fn baldric_bin() -> &'static str {
    env!("CARGO_BIN_EXE_baldric")
}

#[test]
fn tier0_commands_spend_zero_llm_calls_and_ignore_strangers() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 12345;
    cfg.debounce_sec = 0.0;

    let tg = RecordingTelegram::new();
    let disp = FakeDispatcher::default();
    let mut daemon = BaldricDaemon::new(cfg, tg, disp, false).unwrap();

    *daemon.telegram.incoming.borrow_mut() = vec![
        json!({"update_id": 1, "message": {"chat": {"id": 99999}, "text": "hack me"}}),
        json!({"update_id": 2, "message": {"chat": {"id": 12345}, "text": "/status"}}),
        json!({"update_id": 3, "message": {"chat": {"id": 12345}, "text": "/ledger"}}),
    ];

    let rep = daemon.tick(Some(0)).unwrap();
    assert_eq!(rep.telegram_ingested, 0);
    assert_eq!(daemon.dispatcher.new_calls.len(), 0);
    assert_eq!(daemon.telegram.sent_messages.borrow().len(), 2);
    assert!(daemon.telegram.sent_messages.borrow()[0]
        .0
        .contains("baldric status"));
}

#[test]
fn intake_batching_fts5_and_reconcile_idle() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 12345;
    cfg.debounce_sec = 0.0;

    let mut daemon = BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();
    write_topic(
        &daemon.cfg.paths(),
        &daemon.db,
        "homelab",
        "# Homelab\n- NAS runs TrueNAS #time:2026-12-12 (src: manual)\n",
        Some("Home lab NAS and backup schedule"),
        Some("truenas, nas, backups"),
        150,
    )
    .unwrap();

    *daemon.telegram.incoming.borrow_mut() = vec![
        json!({"update_id": 10, "message": {"chat": {"id": 12345}, "text": "check my NAS backups"}}),
        json!({"update_id": 11, "message": {"chat": {"id": 12345}, "text": "especially TrueNAS"}}),
    ];
    let r1 = daemon.tick(Some(0)).unwrap();
    assert_eq!(r1.telegram_ingested, 2);
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    let call = &daemon.dispatcher.new_calls[0];
    assert_eq!(call["model"], "flash");
    assert!(call["prompt"].as_str().unwrap().contains("topics/homelab.md"));
    let cid = call["conversation_id"].as_str().unwrap().to_string();

    // Single active intake: new message waits while intake is running
    daemon
        .telegram
        .incoming
        .borrow_mut()
        .push(json!({"update_id": 12, "message": {"chat": {"id": 12345}, "text": "one more"}}));
    let r2 = daemon.tick(Some(0)).unwrap();
    assert!(r2.dispatched_run.is_none());

    // Mark idle -> next tick reuses the warm General brain conversation via send_message_as_user
    // with a slim follow-up delta prompt (no repeated PREFERENCES.md)!
    daemon
        .dispatcher
        .run_states
        .insert(cid.clone(), "RUN_STATE_IDLE".into());
    let r3 = daemon.tick(Some(0)).unwrap();
    assert!(r3.dispatched_run.is_some());
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls[0]["conversation_id"], cid);
    assert_eq!(daemon.dispatcher.send_calls[0]["as_user"], true);
    let followup = daemon.dispatcher.send_calls[0]["content"].as_str().unwrap();
    assert!(followup.contains("one more"));
    assert!(!followup.contains("## PREFERENCES.md"));
}

#[test]
fn long_slug_approval_callback_resume_and_send_document() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;

    let mut daemon = BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();
    let long_slug = "20261211-try-local-soft-llm-first-pass-pre-filter-for-bal";
    let task = create_task(
        &daemon.cfg.paths(),
        &CreateTaskOpts {
            title: "Try local soft LLM",
            body: "",
            slug: Some(long_slug),
            complexity: "medium",
            model_tier: "gemini-4-neon-medium",
            thread_id: None,
            waiting_on: "",
            next_check: "",
            verification_steps: vec!["done".into()],
        },
    )
    .unwrap();

    daemon
        .db
        .enqueue_event(
            "cli",
            "task_dispatch",
            &json!({"task_slug": task.slug}),
            None,
            Some(&task.slug),
            None,
            5,
        )
        .unwrap();
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls[0]["model"], "gemini-4-neon-medium");
    let worker_conv = parse_task_file(&task.path).unwrap().meta_str("conversation_id");
    assert!(!worker_conv.is_empty());

    // Queue approval with >56-char slug -> uses short approve_ob:<id> callback_data
    let oid = daemon
        .db
        .enqueue_outbox("Wire Qwen3.5-4B?", "approval", Some(&task.slug), None, None)
        .unwrap()
        .unwrap();
    for r in daemon.db.active_runs(None).unwrap() {
        daemon.db.finish_run(&r.id, "done", "waiting").unwrap();
    }
    daemon.tick(Some(0)).unwrap();
    let sent = daemon.telegram.sent_messages.borrow();
    assert_eq!(sent.len(), 1);
    let kb = sent[0].1.as_ref().unwrap();
    assert_eq!(kb["inline_keyboard"][0][0]["callback_data"], format!("approve_ob:{oid}"));
    drop(sent);

    // Tap Approve button -> resumes exact worker conversation via send_message
    *daemon.telegram.incoming.borrow_mut() = vec![json!({
        "update_id": 50,
        "callback_query": {
            "id": "cb-1",
            "data": format!("approve_ob:{oid}"),
            "message": {"chat": {"id": 42}}
        }
    })];
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.send_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls[0]["conversation_id"], worker_conv);

    // CLI `baldric send --file` -> Telegram sendDocument
    let report = dir.path().join("summary.pdf");
    fs::write(&report, b"%PDF-1.7 sample").unwrap();
    let out = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "send",
            "--file",
            &report.to_string_lossy(),
            "Compiled report",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    daemon.drain_outbox().unwrap();
    let docs = daemon.telegram.sent_documents.borrow();
    assert_eq!(docs.len(), 1);
    assert!(docs[0].0.ends_with("summary.pdf"));
    assert_eq!(docs[0].1, "Compiled report");
}

#[test]
fn cli_worker_report_routes_through_intake_and_deduplicates() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;

    let mut daemon = BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    let run_report = || {
        Command::new(baldric_bin())
            .args([
                "--home",
                &dir.path().to_string_lossy(),
                "report",
                "20261213-erh-report",
                "Report ready on disk",
                "--status",
                "approval",
                "--question",
                "Send PDF to Telegram?",
                "--artifact",
                "/tmp/erh.pdf",
                "--run-id",
                "run-xyz",
            ])
            .output()
            .unwrap()
    };

    let o1 = run_report();
    assert!(o1.status.success());
    let v1: Value = serde_json::from_slice(&o1.stdout).unwrap();
    assert_eq!(v1["deduplicated"], false);

    let o2 = run_report();
    let v2: Value = serde_json::from_slice(&o2.stdout).unwrap();
    assert_eq!(v2["deduplicated"], true);

    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.telegram.sent_messages.borrow().len(), 0);
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.new_calls[0]["model"], "flash");
    let prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();
    assert!(prompt.contains("worker/worker_report"));
    assert!(prompt.contains("worker_status=approval"));
    assert!(prompt.contains("Send PDF to Telegram?"));
    assert!(prompt.contains("/tmp/erh.pdf"));
}

struct StaticSource(Vec<Value>);
impl IngestSource for StaticSource {
    fn name(&self) -> &'static str {
        "static_test"
    }
    fn collect(&self, _cfg: &baldric::config::BaldricConfig, _db: &baldric::db::BaldricDB, _s: &str) -> Result<SourceCollectResult> {
        Ok(SourceCollectResult {
            source: "static_test".into(),
            upserted: 0,
            raw_candidates: self.0.clone(),
        })
    }
}

struct FakeLlama(Value);
impl LocalLlamaTransport for FakeLlama {
    fn classify_batch(&self, _s: &str, _u: &str, _m: usize) -> (Option<Value>, bool, String) {
        (Some(self.0.clone()), true, String::new())
    }
}

#[test]
fn tier05_drops_noise_commits_only_dropped_watermarks_and_keeps_claims() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.local_prefilter_enabled = true;
    let db = baldric::db::BaldricDB::open(cfg.paths().db_file()).unwrap();
    baldric::memory::init_state(&cfg, &db).unwrap();

    db.set_kv(
        "pending_conv_watermarks",
        &serde_json::to_string(&json!([
            {"conversation_id": "c_noise", "title": "Typo", "project_id": "p", "last_seen_update_time": "2026-12-13T08:00:00Z", "last_ingested_step": 4},
            {"conversation_id": "c_keep", "title": "Engine", "project_id": "p", "last_seen_update_time": "2026-12-13T08:05:00Z", "last_ingested_step": 9},
        ]))
        .unwrap(),
    )
    .unwrap();

    let src = StaticSource(vec![
        json!({"source": "antigravity", "conversation_id": "c_noise", "source_ref": "agy:c_noise", "title": "Typo", "all_user_turns": ["Fix typo"]}),
        json!({"source": "antigravity", "conversation_id": "c_keep", "source_ref": "agy:c_keep", "title": "Engine", "all_user_turns": ["Benchmark bumpalo allocator"]}),
    ]);
    let llm = FakeLlama(json!({
        "items": [
            {"source_ref": "agy:c_noise", "decision": "ignore", "confidence": "high", "claims": []},
            {"source_ref": "agy:c_keep", "decision": "keep", "confidence": "high", "claims": ["Benchmark bumpalo allocator"]},
        ]
    }));

    let summary = run_deterministic_ingest(
        &cfg,
        &db,
        Some(&[&src]),
        None,
        Some(&llm),
        None,
        None,
    )
    .unwrap();

    assert!(summary.needs_llm_triage);
    assert_eq!(summary.raw_candidates.len(), 1);
    assert_eq!(summary.raw_candidates[0]["source_ref"], "agy:c_keep");
    assert_eq!(
        summary.raw_candidates[0]["local_extracted_claims"][0],
        "Benchmark bumpalo allocator"
    );
    assert!(db.get_conversation_watermark("c_noise").unwrap().is_some());
    assert!(db.get_conversation_watermark("c_keep").unwrap().is_none());
}

#[test]
fn telegram_threads_auto_route_cross_repo_and_harvest_idle_reply() {
    let dir = tempdir().unwrap();
    let brain_dir = dir.path().join("brain");
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;
    cfg.brain_dir = brain_dir.to_string_lossy().to_string();

    let mut daemon =
        BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    // Seed tracked repo `tsuba` with known project_id and existing conversation_id
    let tsuba_cid = "7f81987c-4c08-43c9-a039-6c2549fe9441";
    let tsuba_pid = "2d446749-b4b7-4a1c-855a-224fec02b8f4";
    daemon
        .db
        .upsert_project_state(&baldric::db::ProjectStateUpdate {
            name: "tsuba",
            path: Some("/Users/ruben/code/tsuba"),
            status: Some("active"),
            last_conv_id: Some(tsuba_cid),
            last_conv_title: Some("tsuba dev"),
            ..Default::default()
        })
        .unwrap();
    daemon
        .db
        .upsert_conversation_watermark(
            tsuba_cid,
            "tsuba dev",
            tsuba_pid,
            "2026-12-13T08:00:00Z",
            5,
            "active",
        )
        .unwrap();

    // Pre-existing transcript with step 5
    let log_dir = brain_dir
        .join(tsuba_cid)
        .join(".system_generated")
        .join("logs");
    fs::create_dir_all(&log_dir).unwrap();
    let transcript = log_dir.join("transcript.jsonl");
    fs::write(
        &transcript,
        format!(
            "{}\n",
            json!({"step_index": 5, "source": "MODEL", "type": "PLANNER_RESPONSE", "content": "Old reply before dispatch"})
        ),
    )
    .unwrap();

    // 1) User runs `/thread tsuba` in General chat -> creates forum topic 501 + binds tsuba
    *daemon.telegram.incoming.borrow_mut() = vec![json!({
        "update_id": 100,
        "message": {"chat": {"id": 42}, "text": "/thread tsuba"}
    })];
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.telegram.created_topics.borrow().len(), 1);
    let (new_tid, topic_name) = daemon.telegram.created_topics.borrow()[0].clone();
    assert_eq!(topic_name, "tsuba");
    assert_eq!(new_tid, 501);
    assert!(daemon
        .telegram
        .sent_messages
        .borrow()
        .iter()
        .any(|(txt, _, tid)| *tid == Some(501) && txt.contains("tsuba")));

    // 2) User posts inside thread 501 -> auto-routes via send_message_as_user to tsuba_cid!
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 101,
        "message": {
            "chat": {"id": 42},
            "message_thread_id": 501,
            "text": "Fix the clippy warning in parser.rs"
        }
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.send_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls[0]["conversation_id"], tsuba_cid);
    assert_eq!(daemon.dispatcher.send_calls[0]["as_user"], true);
    assert!(daemon.dispatcher.send_calls[0]["content"]
        .as_str()
        .unwrap()
        .contains("Fix the clippy warning in parser.rs"));

    // 3) tsuba agent writes new assistant reply at step 8 and goes RUN_STATE_IDLE ->
    //    reconcile_runs harvests reply -> enqueues worker_report -> Intake receives thread_id=501!
    let mut existing = fs::read_to_string(&transcript).unwrap();
    existing.push_str(&format!(
        "{}\n",
        json!({"step_index": 8, "source": "MODEL", "type": "PLANNER_RESPONSE", "content": "Fixed clippy warning in parser.rs and all 24 unit tests pass."})
    ));
    fs::write(&transcript, existing).unwrap();
    daemon
        .dispatcher
        .run_states
        .insert(tsuba_cid.into(), "RUN_STATE_IDLE".into());

    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    let intake_prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();
    assert!(intake_prompt.contains("repo_worker/worker_report"));
    assert!(intake_prompt.contains("thread_id=501"));
    assert!(intake_prompt.contains("repo=tsuba"));
    assert!(intake_prompt.contains("Fixed clippy warning in parser.rs"));

    // Mark Intake done so next dispatch can proceed cleanly
    let intake_cid = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    daemon
        .dispatcher
        .run_states
        .insert(intake_cid, "RUN_STATE_IDLE".into());

    // 4) `/repo tsuba --new ...` spawns fresh conversation in tsuba's project_id
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 102,
        "message": {
            "chat": {"id": 42},
            "message_thread_id": 501,
            "text": "/repo tsuba --new Audit memory allocations"
        }
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 2);
    assert_eq!(daemon.dispatcher.new_calls[1]["project_id"], tsuba_pid);
    assert!(daemon.dispatcher.new_calls[1]["prompt"]
        .as_str()
        .unwrap()
        .contains("Audit memory allocations"));

    // 5) CLI `baldric send --thread 777 "Thread reply"` delivers with thread_id=Some(777)
    let out = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "send",
            "--thread",
            "777",
            "Thread reply",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    daemon.drain_outbox().unwrap();
    assert!(daemon
        .telegram
        .sent_messages
        .borrow()
        .iter()
        .any(|(txt, _, tid)| txt == "Thread reply" && *tid == Some(777)));
}

#[test]
fn topic_bound_threads_dream_deltas_weekly_review_and_diagrams() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;

    let mut daemon =
        BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    // Advance last_dreamed_at to slightly in the past so new deltas are detected
    daemon.db.set_kv("last_dreamed_at", "2026-12-01T00:00:00Z").unwrap();

    // 1) `/thread home` creates a topic-bound thread + seeds topics/home.md
    *daemon.telegram.incoming.borrow_mut() = vec![json!({
        "update_id": 200,
        "message": {"chat": {"id": 42}, "text": "/thread home"}
    })];
    daemon.tick(Some(0)).unwrap();
    assert!(dir.path().join("topics").join("home.md").is_file());
    let th = daemon.db.get_telegram_thread(501).unwrap().unwrap();
    assert_eq!(th.kind, "topic");
    assert_eq!(th.topic_slug, "home");

    // 2) Message in topic-bound thread 501 preloads topics/home.md in Intake
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 201,
        "message": {
            "chat": {"id": 42},
            "message_thread_id": 501,
            "text": "Our boiler maintenance is with SwissTherm every October."
        }
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    let intake_prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();
    assert!(intake_prompt.contains("Bound Thread Topic(s) (Preloaded)"));
    assert!(intake_prompt.contains("topics/home.md"));
    assert!(intake_prompt.contains("thread_id=501"));

    // Mark Intake idle so Dreamer & Weekly Review can run
    let intake_cid = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    daemon
        .dispatcher
        .run_states
        .insert(intake_cid, "RUN_STATE_IDLE".into());

    // Add a ledger item & a stale project (>14d old with leftovers)
    daemon
        .db
        .upsert_ledger_item(&baldric::db::NewLedgerItem {
            title: "Book SwissTherm service",
            details: "",
            status: "open",
            priority: 2,
            category: "home",
            source: "telegram",
            source_ref: Some("tg:201"),
            provenance: "#direct (src: telegram)",
            due_at: None,
            snooze_until: None,
            waiting_on: "",
            task_slug: None,
            actor: "intake",
            reason: "user mentioned boiler service",
        })
        .unwrap();
    daemon
        .db
        .upsert_project_state(&baldric::db::ProjectStateUpdate {
            name: "quadrets",
            status: Some("active"),
            current_state: Some("prototype works"),
            leftovers: Some("add mobile touch gestures"),
            last_activity_at: Some("2026-11-01T10:00:00Z"),
            ..Default::default()
        })
        .unwrap();

    // 3) Dream deltas include ledger_history_deltas, changed_projects, and topic_thread_messages!
    let deltas = baldric::memory::scan_dream_deltas(&daemon.cfg.paths(), &daemon.db, &daemon.cfg)
        .unwrap();
    assert!(!deltas.ledger_history_deltas.is_empty());
    assert!(!deltas.changed_projects.is_empty());
    assert_eq!(deltas.topic_thread_messages.len(), 1);
    assert_eq!(deltas.topic_thread_messages[0]["topic_slug"], "home");

    // 4) `/review` inside thread 501 dispatches weekly review carrying stale project & --thread 501
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 202,
        "message": {"chat": {"id": 42}, "message_thread_id": 501, "text": "/review"}
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 2);
    let rev_prompt = daemon.dispatcher.new_calls[1]["prompt"].as_str().unwrap();
    assert!(rev_prompt.contains("Weekly Review"));
    assert!(rev_prompt.contains("quadrets"));
    assert!(rev_prompt.contains("add mobile touch gestures"));
    assert!(rev_prompt.contains("--thread 501"));

    // 5) Deterministic diagram rendering (SVG -> PNG & gnuplot -> PNG) via CLI
    let svg_in = dir.path().join("box.svg");
    let svg_png = dir.path().join("box.png");
    fs::write(
        &svg_in,
        r##"<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 200 100" width="200" height="100"><rect x="10" y="10" width="180" height="80" rx="8" fill="#1b5e20"/><text x="100" y="55" fill="#ffffff" text-anchor="middle" font-size="16">Baldric</text></svg>"##,
    )
    .unwrap();
    let r_svg = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "render",
            "svg",
            &svg_in.to_string_lossy(),
            "--out",
            &svg_png.to_string_lossy(),
            "--width",
            "400",
        ])
        .output()
        .unwrap();
    assert!(
        r_svg.status.success(),
        "render svg failed: {}",
        String::from_utf8_lossy(&r_svg.stderr)
    );
    assert!(fs::metadata(&svg_png).unwrap().len() > 200);

    let gp_in = dir.path().join("sine.gp");
    let gp_pdf = dir.path().join("sine.pdf");
    fs::write(&gp_in, "set title 'Test'\nplot [0:6.28] sin(x) ls 1\n").unwrap();
    let r_gp = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "render",
            "gnuplot",
            &gp_in.to_string_lossy(),
            "--out",
            &gp_pdf.to_string_lossy(),
        ])
        .output()
        .unwrap();
    assert!(
        r_gp.status.success(),
        "render gnuplot failed: {}",
        String::from_utf8_lossy(&r_gp.stderr)
    );
    assert!(fs::metadata(&gp_pdf).unwrap().len() > 500);
}

#[test]
fn persistent_brain_and_per_thread_intake_reuse_reset_and_rotate() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;
    cfg.intake_max_turns = 3;

    let mut daemon =
        BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    // 1) Turn 1 from thread #100 starts the single centralized `baldric overseer` conversation
    *daemon.telegram.incoming.borrow_mut() = vec![json!({
        "update_id": 300,
        "message": {"chat": {"id": 42}, "message_thread_id": 100, "text": "Hello from thread 100"}
    })];
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.new_calls[0]["title"], "baldric overseer");
    let overseer_cid = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    daemon
        .dispatcher
        .run_states
        .insert(overseer_cid.clone(), "RUN_STATE_IDLE".into());

    // 2) Create topic thread `/thread home` (501); message in #501 reuses the SAME overseer_cid
    //    and lazily injects topics/home.md ONCE!
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 301,
        "message": {"chat": {"id": 42}, "message_thread_id": 100, "text": "/thread home"}
    }));
    daemon.tick(Some(0)).unwrap();

    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 302,
        "message": {"chat": {"id": 42}, "message_thread_id": 501, "text": "Boiler check in October"}
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls[0]["conversation_id"], overseer_cid);
    let t2 = daemon.dispatcher.send_calls[0]["content"].as_str().unwrap();
    assert!(t2.contains("thread_id=501 (home)"));
    assert!(t2.contains("Newly Entered Thread Topic(s)"));
    assert!(t2.contains("topics/home.md"));
    assert!(!t2.contains("## PREFERENCES.md"));
    daemon
        .dispatcher
        .run_states
        .insert(overseer_cid.clone(), "RUN_STATE_IDLE".into());

    // 3) Second message in #501 (Turn 3 of max 3) reuses overseer_cid WITHOUT re-injecting topics/home.md!
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 303,
        "message": {"chat": {"id": 42}, "message_thread_id": 501, "text": "Also check roof gutters"}
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls.len(), 2);
    assert_eq!(daemon.dispatcher.send_calls[1]["conversation_id"], overseer_cid);
    let t3 = daemon.dispatcher.send_calls[1]["content"].as_str().unwrap();
    assert!(t3.contains("Also check roof gutters"));
    assert!(!t3.contains("Newly Entered Thread Topic(s)"));
    daemon
        .dispatcher
        .run_states
        .insert(overseer_cid.clone(), "RUN_STATE_IDLE".into());

    // 4) Turn 4 hits intake_max_turns=3 -> rotates to a fresh `baldric overseer`!
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 304,
        "message": {"chat": {"id": 42}, "message_thread_id": 100, "text": "Turn 4 rotates"}
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 2);
    let overseer_cid2 = daemon.dispatcher.new_calls[1]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(overseer_cid2, overseer_cid);
    daemon
        .dispatcher
        .run_states
        .insert(overseer_cid2.clone(), "RUN_STATE_IDLE".into());

    // 5) `/reset` clears overseer_session (preserving #501's topic binding) -> next turn starts fresh!
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 305,
        "message": {"chat": {"id": 42}, "message_thread_id": 501, "text": "/reset"}
    }));
    daemon.tick(Some(0)).unwrap();
    let th = daemon.db.get_telegram_thread(501).unwrap().unwrap();
    assert_eq!(th.kind, "topic");
    assert_eq!(th.topic_slug, "home");

    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 306,
        "message": {"chat": {"id": 42}, "message_thread_id": 501, "text": "Fresh overseer turn"}
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 3);
    assert_ne!(daemon.dispatcher.new_calls[2]["conversation_id"], overseer_cid2);
    assert!(daemon.dispatcher.new_calls[2]["prompt"]
        .as_str()
        .unwrap()
        .contains("topics/home.md"));
}

#[test]
fn cross_repo_file_staging_exclude_prune_and_path_rewrite() {
    let dir = tempdir().unwrap();
    let repo_dir = tempdir().unwrap();
    fs::create_dir_all(repo_dir.path().join(".git")).unwrap();

    let brain_dir = dir.path().join("fake-brain");
    let scratch_dir = brain_dir.join("conv-abc").join("scratch");
    fs::create_dir_all(&scratch_dir).unwrap();
    let brain_png = scratch_dir.join("13.png");
    fs::write(&brain_png, b"PNGDATA-BRAIN").unwrap();

    let inbox_dir = dir.path().join("inbox");
    fs::create_dir_all(&inbox_dir).unwrap();
    let explicit_png = inbox_dir.join("ui-bug.png");
    fs::write(&explicit_png, b"PNGDATA-EXPLICIT").unwrap();

    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;
    cfg.brain_dir = brain_dir.to_string_lossy().to_string();

    let mut daemon =
        BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    // Register target repo in project_state + conversation_watermarks
    daemon
        .db
        .upsert_project_state(&baldric::db::ProjectStateUpdate {
            name: "misc-pwas",
            path: Some(&repo_dir.path().to_string_lossy()),
            status: Some("active"),
            last_conv_id: Some("conv-repo-1"),
            ..Default::default()
        })
        .unwrap();
    daemon
        .db
        .upsert_conversation_watermark(
            "conv-repo-1",
            "misc-pwas",
            "proj-misc-pwas",
            "2026-12-13T10:00:00Z",
            0,
            "active",
        )
        .unwrap();

    // Enqueue repo-dispatch via CLI with --file AND a raw brain path in the ask text
    let ask = format!(
        "Compare this layout with {} and fix the padding.",
        brain_png.display()
    );
    let out = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "repo-dispatch",
            "misc-pwas",
            &ask,
            "--file",
            &explicit_png.to_string_lossy(),
            "--new",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "repo-dispatch --file failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    let prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();

    // Raw brain path must be rewritten out of the prompt
    assert!(
        !prompt.contains(&brain_png.to_string_lossy().to_string()),
        "raw brain path leaked into prompt: {prompt}"
    );
    assert!(prompt.contains(".baldric-handoff/"));
    assert!(prompt.contains("13.png"));
    assert!(prompt.contains("ui-bug.png"));
    assert!(prompt.contains("Attached files (staged inside this workspace"));

    // Both files must exist inside <repo>/.baldric-handoff/
    let handoff_dir = repo_dir.path().join(".baldric-handoff");
    let entries: Vec<_> = fs::read_dir(&handoff_dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    assert_eq!(entries.len(), 2, "expected 2 staged files, got {entries:?}");
    assert!(entries.iter().any(|n| n.ends_with("13.png")));
    assert!(entries.iter().any(|n| n.ends_with("ui-bug.png")));

    // .git/info/exclude must contain .baldric-handoff/ exactly once
    ensure_git_info_exclude(repo_dir.path(), ".baldric-handoff/").unwrap();
    let exclude = fs::read_to_string(repo_dir.path().join(".git/info/exclude")).unwrap();
    assert_eq!(
        exclude
            .lines()
            .filter(|l| l.trim() == ".baldric-handoff/")
            .count(),
        1
    );

    // Pruning with 0s max age removes staged files
    let pruned = prune_stale_handoffs(&handoff_dir, Duration::from_secs(0));
    assert_eq!(pruned, 2);
}

#[test]
fn telegram_photo_and_document_download_into_inbox_and_repo_thread_handoff() {
    let dir = tempdir().unwrap();
    let repo_dir = tempdir().unwrap();
    fs::create_dir_all(repo_dir.path().join(".git")).unwrap();

    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;

    let mut daemon =
        BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    // 1) Incoming Telegram photo with EMPTY caption -> downloaded into inbox/ and surfaced to Intake
    *daemon.telegram.incoming.borrow_mut() = vec![json!({
        "update_id": 400,
        "message": {
            "chat": {"id": 42},
            "photo": [
                {"file_id": "small_1", "width": 90, "height": 90},
                {"file_id": "large_1", "width": 1280, "height": 720}
            ]
        }
    })];
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    let intake_prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();
    assert!(
        intake_prompt.contains("photo.jpg"),
        "expected downloaded photo in intake prompt: {intake_prompt}"
    );
    assert!(intake_prompt.contains("attachments="));
    assert!(intake_prompt.contains("--file <path>"));
    assert!(dir.path().join("inbox/photo.jpg").is_file());

    // Mark intake idle
    let intake_cid = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    daemon
        .dispatcher
        .run_states
        .insert(intake_cid, "RUN_STATE_IDLE".into());

    // 2) Incoming Telegram document in a repo-bound thread -> downloaded to inbox/ and staged into repo's .baldric-handoff/
    daemon
        .db
        .upsert_project_state(&baldric::db::ProjectStateUpdate {
            name: "bonsai",
            path: Some(&repo_dir.path().to_string_lossy()),
            status: Some("active"),
            last_conv_id: Some("conv-bonsai-1"),
            ..Default::default()
        })
        .unwrap();
    daemon
        .db
        .upsert_conversation_watermark(
            "conv-bonsai-1",
            "bonsai",
            "proj-bonsai",
            "2026-12-13T10:00:00Z",
            0,
            "active",
        )
        .unwrap();
    daemon
        .db
        .upsert_telegram_thread(
            777,
            "bonsai",
            "repo",
            "bonsai",
            "",
            "proj-bonsai",
            "conv-bonsai-1",
            "",
        )
        .unwrap();

    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 401,
        "message": {
            "chat": {"id": 42},
            "message_thread_id": 777,
            "document": {
                "file_id": "doc_99",
                "file_name": "spec.pdf"
            }
        }
    }));
    daemon.tick(Some(0)).unwrap();

    // Repo worker dispatched via send_message_as_user on conv-bonsai-1
    assert_eq!(daemon.dispatcher.send_calls.len(), 1);
    let repo_prompt = daemon.dispatcher.send_calls[0]["content"].as_str().unwrap();
    assert!(repo_prompt.contains(".baldric-handoff/"));
    assert!(repo_prompt.contains("spec.pdf"));
    let handoff_entries: Vec<_> = fs::read_dir(repo_dir.path().join(".baldric-handoff"))
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    assert!(handoff_entries.iter().any(|n| n.ends_with("spec.pdf")));
}

#[test]
fn worker_patch_through_escalation_and_stall_watchdog() {
    let dir = tempdir().unwrap();
    let brain_dir = dir.path().join("brain");
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;
    cfg.worker_stall_sec = 60;
    cfg.brain_dir = brain_dir.to_string_lossy().to_string();

    let mut daemon =
        BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    // 1) Create & dispatch a task bound to Telegram thread #512 via CLI
    let c_out = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "task",
            "create",
            "ERH report",
            "--slug",
            "20261213-erh",
            "--thread",
            "512",
            "--complexity",
            "standard",
        ])
        .output()
        .unwrap();
    assert!(c_out.status.success(), "{}", String::from_utf8_lossy(&c_out.stderr));

    let d_out = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "dispatch",
            "20261213-erh",
        ])
        .output()
        .unwrap();
    assert!(d_out.status.success());

    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    let worker_cid = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    // Thread 512 is now patched directly through to `20261213-erh`
    let th = daemon.db.get_telegram_thread(512).unwrap().unwrap();
    assert_eq!(th.active_task_slug, "20261213-erh");

    // 2) Simulate a STALL while worker is still RUN_STATE_RUNNING (waiting on run_command permission)
    let log_dir = brain_dir
        .join(&worker_cid)
        .join(".system_generated")
        .join("logs");
    fs::create_dir_all(&log_dir).unwrap();
    let transcript = log_dir.join("transcript.jsonl");
    fs::write(
        &transcript,
        format!(
            "{}\n",
            json!({
                "step_index": 3,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "content": "Running pandoc...",
                "tool_calls": [{"name": "run_command"}]
            })
        ),
    )
    .unwrap();
    // Backdate update_time and transcript mtime? Even if mtime is now, set worker_stall_sec=0 on a second tick?
    // Better: set cfg.worker_stall_sec = 0? No, test real age by backdating update_time AND omitting transcript mtime (or setting worker_stall_sec=0 after verifying no alert while fresh!)
    daemon
        .dispatcher
        .update_times
        .insert(worker_cid.clone(), "2026-12-13T00:00:00Z".into());
    // While transcript mtime is fresh (just written), watchdog does NOT false-alert
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);

    // Now simulate stale transcript by removing mtime freshness (threshold 0s) -> watchdog alerts Overseer ONCE!
    daemon.cfg.worker_stall_sec = 0;
    // Actually worker_stall_sec > 0 is required to enable watchdog, so remove transcript temporarily OR backdate via old_time:
    // Use `worker_stall_sec = 1` + delete transcript? No, we want pending_tool = "run_command" too!
    // Sleep 1s so transcript mtime_age_sec >= 1!
    daemon.cfg.worker_stall_sec = 1;
    std::thread::sleep(std::time::Duration::from_millis(2100));
    daemon.tick(Some(0)).unwrap();
    // Overseer spawned (new_calls[1]) with watchdog stall alert naming run_command + thread_id=512!
    assert_eq!(daemon.dispatcher.new_calls.len(), 2);
    let stall_prompt = daemon.dispatcher.new_calls[1]["prompt"].as_str().unwrap();
    assert!(stall_prompt.contains("watchdog/worker_report"));
    assert!(stall_prompt.contains("worker_status=stalled"));
    assert!(stall_prompt.contains("run_command"));
    assert!(stall_prompt.contains("thread_id=512"));

    let overseer_cid = daemon.dispatcher.new_calls[1]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    daemon
        .dispatcher
        .run_states
        .insert(overseer_cid.clone(), "RUN_STATE_IDLE".into());

    // Next tick does NOT duplicate the stall alert for the same step 3
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.send_calls.len(), 0);

    // 3) Worker finishes (and calls baldric report done), then user replies in #512 ->
    //    patches DIRECTLY through to worker_cid via send_message_as_user (bypassing Overseer!)
    let rep_done = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "report",
            "20261213-erh",
            "PDF compiled.",
            "--status",
            "done",
        ])
        .output()
        .unwrap();
    assert!(rep_done.status.success());
    let rep_json: Value = serde_json::from_slice(&rep_done.stdout).unwrap();
    assert_eq!(rep_json["thread_id"], 512);

    daemon
        .dispatcher
        .run_states
        .insert(worker_cid.clone(), "RUN_STATE_IDLE".into());
    daemon.tick(Some(0)).unwrap(); // reconciles worker & relays done report to Overseer
    daemon
        .dispatcher
        .run_states
        .insert(overseer_cid.clone(), "RUN_STATE_IDLE".into());

    let sends_before = daemon.dispatcher.send_calls.len();
    *daemon.telegram.incoming.borrow_mut() = vec![json!({
        "update_id": 500,
        "message": {"chat": {"id": 42}, "message_thread_id": 512, "text": "Switch font to Inter please"}
    })];
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.send_calls.len(), sends_before + 1);
    let patched_call = daemon.dispatcher.send_calls.last().unwrap();
    assert_eq!(patched_call["conversation_id"], worker_cid);
    assert!(patched_call["content"]
        .as_str()
        .unwrap()
        .contains("Switch font to Inter please"));

    // 4) Worker escalates an out-of-scope message back to Overseer with --detach ->
    //    detaches #512 and delivers worker_status=escalate to Overseer with thread_id=512!
    let esc_out = Command::new(baldric_bin())
        .args([
            "--home",
            &dir.path().to_string_lossy(),
            "report",
            "20261213-erh",
            "User says intake is failing on Gmail watermark.",
            "--status",
            "escalate",
            "--detach",
        ])
        .output()
        .unwrap();
    assert!(esc_out.status.success());
    let th_after = daemon.db.get_telegram_thread(512).unwrap().unwrap();
    assert!(th_after.active_task_slug.is_empty());

    daemon
        .dispatcher
        .run_states
        .insert(worker_cid, "RUN_STATE_IDLE".into());
    daemon.tick(Some(0)).unwrap();
    let esc_call = daemon.dispatcher.send_calls.last().unwrap();
    assert_eq!(esc_call["conversation_id"], overseer_cid);
    let esc_prompt = esc_call["content"].as_str().unwrap();
    assert!(esc_prompt.contains("worker_status=escalate"));
    assert!(esc_prompt.contains("thread_id=512"));
    assert!(esc_prompt.contains("Gmail watermark"));
}

#[test]
fn token_usage_multi_turn_harvest_tier0_command_and_html_report() {
    let dir = tempdir().unwrap();
    let brain_dir = dir.path().join("brain");
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;
    cfg.brain_dir = brain_dir.to_string_lossy().to_string();

    let mut daemon =
        BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    // Turn 1 on Overseer (thread #600)
    *daemon.telegram.incoming.borrow_mut() = vec![json!({
        "update_id": 600,
        "message": {"chat": {"id": 42}, "message_thread_id": 600, "text": "Hello overseer"}
    })];
    daemon.tick(Some(0)).unwrap();
    let cid = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    let log_dir = brain_dir.join(&cid).join(".system_generated").join("logs");
    fs::create_dir_all(&log_dir).unwrap();
    let transcript = log_dir.join("transcript.jsonl");
    fs::write(
        &transcript,
        format!(
            "{}\n{}\n",
            json!({"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE", "model": "flash", "input_tokens": 10000, "cache_read_tokens": 0, "output_tokens": 200}),
            json!({"step_index": 2, "source": "MODEL", "type": "PLANNER_RESPONSE", "model": "flash", "input_tokens": 500, "cache_read_tokens": 10200, "output_tokens": 100}),
        ),
    )
    .unwrap();
    daemon
        .dispatcher
        .run_states
        .insert(cid.clone(), "RUN_STATE_IDLE".into());
    daemon.tick(Some(0)).unwrap(); // reconciles Turn 1 -> records 10500 in, 10200 cached, 300 out

    // Turn 2 on SAME Overseer conversation (thread #600)
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 601,
        "message": {"chat": {"id": 42}, "message_thread_id": 600, "text": "Second question"}
    }));
    daemon.tick(Some(0)).unwrap();
    let mut existing = fs::read_to_string(&transcript).unwrap();
    existing.push_str(&format!(
        "{}\n",
        json!({"step_index": 4, "source": "MODEL", "type": "PLANNER_RESPONSE", "model": "flash", "input_tokens": 400, "cache_read_tokens": 11000, "output_tokens": 150})
    ));
    fs::write(&transcript, existing).unwrap();
    daemon
        .dispatcher
        .run_states
        .insert(cid, "RUN_STATE_IDLE".into());
    daemon.tick(Some(0)).unwrap(); // reconciles Turn 2 -> records ONLY step 4!

    // Verify exact totals across both turns (zero double counting!)
    let sum = baldric::usage::summarize_usage(&daemon.db, Some(7), "Last 7 Days").unwrap();
    assert_eq!(sum.totals.runs, 2);
    assert_eq!(sum.totals.llm_steps, 3);
    assert_eq!(sum.totals.input_tokens, 10900);
    assert_eq!(sum.totals.cache_read_tokens, 21200);
    assert_eq!(sum.totals.output_tokens, 450);
    assert_eq!(sum.by_role[0].key, "overseer");
    assert_eq!(sum.by_model[0].key, "flash");
    assert_eq!(sum.by_thread[0].key, "#600");

    // Verify auto-refreshed local HTML dashboard exists and is valid
    let html_file = dir.path().join("reports").join("usage.html");
    assert!(html_file.is_file());
    let html = fs::read_to_string(&html_file).unwrap();
    assert!(html.contains("Baldric Token Usage"));
    assert!(html.contains("\"input_tokens\":10900"));

    // Tier-0 Telegram `/usage` and `/usage html` spend 0 LLM calls
    let calls_before = daemon.dispatcher.new_calls.len() + daemon.dispatcher.send_calls.len();
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 602,
        "message": {"chat": {"id": 42}, "message_thread_id": 600, "text": "/usage"}
    }));
    daemon.telegram.incoming.borrow_mut().push(json!({
        "update_id": 603,
        "message": {"chat": {"id": 42}, "message_thread_id": 600, "text": "/usage html"}
    }));
    daemon.tick(Some(0)).unwrap();
    assert_eq!(
        daemon.dispatcher.new_calls.len() + daemon.dispatcher.send_calls.len(),
        calls_before
    );
    assert!(daemon
        .telegram
        .sent_messages
        .borrow()
        .iter()
        .any(|(txt, _, tid)| *tid == Some(600) && txt.contains("Baldric Token Usage")));
    assert!(daemon
        .telegram
        .sent_documents
        .borrow()
        .iter()
        .any(|(path, _, tid)| *tid == Some(600) && path.ends_with("usage.html")));

    // Verify loopback-only HTTP dashboard server (ephemeral port 0 in tests; :9000 by default in baldricd)
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (port, handle) = baldric::usage::spawn_dashboard_server(
        daemon.cfg.clone(),
        Some(0),
        stop.clone(),
    )
    .expect("dashboard server should bind");
    let resp_html = ureq::get(&format!("http://127.0.0.1:{port}/"))
        .call()
        .unwrap()
        .into_string()
        .unwrap();
    assert!(resp_html.contains("Baldric Token Usage"));
    assert!(resp_html.contains("\"input_tokens\":10900"));
    let resp_api: Value = ureq::get(&format!("http://127.0.0.1:{port}/api/usage"))
        .call()
        .unwrap()
        .into_json()
        .unwrap();
    assert_eq!(resp_api["windows"]["d7"]["totals"]["input_tokens"], 10900);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    handle.join().unwrap();
}

#[derive(Default)]
struct RecordingDiscordState {
    incoming: Vec<DiscordEvent>,
    sent_messages: Vec<(String, String, Option<Value>)>,
    renamed_threads: Vec<(String, String)>,
    acked_interactions: Vec<(String, String)>,
    created_threads: Vec<(String, String)>,
    added_reactions: Vec<(String, String, String)>,
    removed_reactions: Vec<(String, String, String)>,
    seq: u64,
}

struct RecordingDiscord {
    state: Arc<Mutex<RecordingDiscordState>>,
    rate_limiter: SlidingWindowRateLimiter,
}

impl RecordingDiscord {
    fn new() -> (Self, Arc<Mutex<RecordingDiscordState>>) {
        let state = Arc::new(Mutex::new(RecordingDiscordState::default()));
        (
            Self {
                state: Arc::clone(&state),
                rate_limiter: SlidingWindowRateLimiter::new(100, 1.0),
            },
            state,
        )
    }
}

impl DiscordTransport for RecordingDiscord {
    fn enabled(&self) -> bool {
        true
    }
    fn allow_send(&mut self) -> bool {
        self.rate_limiter.allow()
    }
    fn start_gateway(&mut self, _stop_flag: Arc<std::sync::atomic::AtomicBool>) {}
    fn stop_gateway(&mut self) {}
    fn drain_events(&mut self) -> Vec<DiscordEvent> {
        let mut st = self.state.lock().unwrap();
        std::mem::take(&mut st.incoming)
    }
    fn send_message(
        &self,
        channel_id: &str,
        text: &str,
        components: Option<&Value>,
    ) -> Result<Option<String>> {
        let mut st = self.state.lock().unwrap();
        st.seq += 1;
        let id = format!("dcmsg-{}", st.seq);
        st.sent_messages
            .push((channel_id.to_string(), text.to_string(), components.cloned()));
        Ok(Some(id))
    }
    fn send_file(
        &self,
        channel_id: &str,
        file_path: &Path,
        caption: &str,
        components: Option<&Value>,
    ) -> Result<Option<String>> {
        self.send_message(
            channel_id,
            &format!("[file:{}] {caption}", file_path.display()),
            components,
        )
    }
    fn download_attachment(
        &self,
        _url: &str,
        dest_dir: &Path,
        suggested_name: Option<&str>,
    ) -> Result<std::path::PathBuf> {
        fs::create_dir_all(dest_dir)?;
        let p = dest_dir.join(suggested_name.unwrap_or("dc-att.txt"));
        fs::write(&p, b"discord attachment")?;
        Ok(p)
    }
    fn ack_interaction(
        &self,
        interaction_id: &str,
        _interaction_token: &str,
        updated_content: &str,
    ) {
        self.state
            .lock()
            .unwrap()
            .acked_interactions
            .push((interaction_id.to_string(), updated_content.to_string()));
    }
    fn rename_thread(&self, thread_id: &str, new_name: &str) -> Result<()> {
        self.state
            .lock()
            .unwrap()
            .renamed_threads
            .push((thread_id.to_string(), new_name.to_string()));
        Ok(())
    }
    fn create_thread(
        &self,
        parent_channel_id: &str,
        name: &str,
        _initial_message: Option<&str>,
    ) -> Result<String> {
        let mut st = self.state.lock().unwrap();
        st.seq += 1;
        let tid = format!("900000{}", st.seq);
        st.created_threads
            .push((parent_channel_id.to_string(), name.to_string()));
        Ok(tid)
    }
    fn fetch_messages_after(
        &self,
        _channel_id: &str,
        _after_message_id: &str,
        _limit: usize,
    ) -> Result<Vec<Value>> {
        Ok(Vec::new())
    }
    fn add_reaction(&self, channel_id: &str, message_id: &str, emoji: &str) -> Result<()> {
        self.state.lock().unwrap().added_reactions.push((
            channel_id.to_string(),
            message_id.to_string(),
            emoji.to_string(),
        ));
        Ok(())
    }
    fn remove_reaction(&self, channel_id: &str, message_id: &str, emoji: &str) -> Result<()> {
        self.state.lock().unwrap().removed_reactions.push((
            channel_id.to_string(),
            message_id.to_string(),
            emoji.to_string(),
        ));
        Ok(())
    }
}

#[test]
fn discord_space_inheritance_worker_patch_through_approval_rename_and_dreaming() {
    let tmp = tempdir().unwrap();
    let mut cfg = load_config(Some(tmp.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.discord_enabled = true;
    cfg.debounce_sec = 0.0;
    cfg.save().unwrap();

    let (dc_transport, dc_state) = RecordingDiscord::new();
    let mut daemon = BaldricDaemon::new(
        cfg.clone(),
        RecordingTelegram::new(),
        FakeDispatcher::default(),
        false,
    )
    .unwrap()
    .with_discord(dc_transport);

    // 1) Bind Discord Forum/Text Space channel `dc:100001` to topic `home` via Tier-0 /bind (0 LLM tokens!)
    dc_state
        .lock()
        .unwrap()
        .incoming
        .push(DiscordEvent::MessageCreate {
            message_id: "m1".into(),
            channel_id: "100001".into(),
            parent_id: None,
            thread_name: Some("home".into()),
            guild_id: Some("g1".into()),
            author_id: "u1".into(),
            content: "/bind home".into(),
            attachments: Vec::new(),
            timestamp: Some("2026-12-14T10:00:00Z".into()),
        });
    daemon.tick(Some(0)).unwrap();
    assert!(daemon.dispatcher.new_calls.is_empty(), "/bind must spend 0 LLM calls");
    assert!(
        dc_state
            .lock()
            .unwrap()
            .sent_messages
            .iter()
            .any(|(ch, txt, _)| ch == "100001" && txt.contains("topics/home.md")),
        "Discord reply should confirm topic binding in channel 100001"
    );
    assert!(
        daemon.telegram.sent_messages.borrow().is_empty(),
        "Discord reply must NOT leak into Telegram"
    );

    // 2) Send a message inside a brand-new child Thread `dc:200002` under Space `100001`
    dc_state
        .lock()
        .unwrap()
        .incoming
        .push(DiscordEvent::MessageCreate {
            message_id: "m2".into(),
            channel_id: "200002".into(),
            parent_id: Some("100001".into()),
            thread_name: Some("Boiler service".into()),
            guild_id: Some("g1".into()),
            author_id: "u1".into(),
            content: "Remember to service the heating boiler every October".into(),
            attachments: Vec::new(),
            timestamp: Some("2026-12-14T10:01:00Z".into()),
        });
    daemon.tick(Some(0)).unwrap();

    // Verify child thread materialized in chat_routes inheriting topic_slug="home"
    let child_route = daemon.db.get_chat_route("dc:200002").unwrap().unwrap();
    assert_eq!(child_route.surface, "discord");
    assert_eq!(child_route.parent_id, "100001");
    assert_eq!(child_route.kind, "topic");
    assert_eq!(child_route.topic_slug, "home");
    assert_eq!(child_route.title, "Boiler service");

    // Verify Overseer received Discord route_id + inherited topic
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    let overseer_prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();
    assert!(overseer_prompt.contains("thread_id=dc:200002 (Boiler service)"));
    assert!(overseer_prompt.contains("topic=topics/home.md"));

    // Verify Dreamer picks up the Discord thread message for topics/home.md
    let deltas = scan_dream_deltas(&cfg.paths(), &daemon.db, &cfg).unwrap();
    assert!(
        deltas.topic_thread_messages.iter().any(|m| {
            m.get("topic_slug").and_then(|v| v.as_str()) == Some("home")
                && m.get("text")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .contains("heating boiler")
        }),
        "Dreamer should capture Discord topic-bound thread messages"
    );

    // 3) Rename thread via Tier-0 `/rename Boiler service (2026)` (0 LLM calls)
    let calls_before_rename = daemon.dispatcher.new_calls.len() + daemon.dispatcher.send_calls.len();
    dc_state
        .lock()
        .unwrap()
        .incoming
        .push(DiscordEvent::MessageCreate {
            message_id: "m3".into(),
            channel_id: "200002".into(),
            parent_id: Some("100001".into()),
            thread_name: Some("Boiler service".into()),
            guild_id: Some("g1".into()),
            author_id: "u1".into(),
            content: "/rename Boiler service (2026)".into(),
            attachments: Vec::new(),
            timestamp: Some("2026-12-14T10:02:00Z".into()),
        });
    daemon.tick(Some(0)).unwrap();
    assert_eq!(
        daemon.dispatcher.new_calls.len() + daemon.dispatcher.send_calls.len(),
        calls_before_rename
    );
    assert_eq!(
        dc_state.lock().unwrap().renamed_threads,
        vec![("200002".to_string(), "Boiler service (2026)".to_string())]
    );
    assert_eq!(
        daemon.db.get_chat_route("dc:200002").unwrap().unwrap().title,
        "Boiler service (2026)"
    );

    // 4) Approval outbox delivery with Discord Components + button click Interaction -> resumes Worker
    let task = baldric::memory::create_task_with_route(
        &cfg.paths(),
        &CreateTaskOpts {
            title: "Book boiler technician",
            body: "# Book boiler technician\n\n## Goal\nSchedule service.\n",
            slug: Some("20261214-boiler-tech"),
            complexity: "standard",
            model_tier: "flash",
            thread_id: None,
            waiting_on: "approval: send email",
            next_check: "",
            verification_steps: vec![],
        },
        Some(&RouteId::discord("200002")),
    )
    .unwrap();
    assert_eq!(task.route_id(), Some(RouteId::discord("200002")));

    let meta = json!({"route_id": "dc:200002", "thread_id": "dc:200002"});
    let oid = daemon
        .db
        .enqueue_outbox_on_channel(
            "discord",
            "Approve sending email to boiler technician?",
            "approval",
            Some(&task.slug),
            Some("dc-appr-1"),
            Some(&meta),
        )
        .unwrap()
        .unwrap();
    daemon.drain_outbox().unwrap();
    {
        let st = dc_state.lock().unwrap();
        let appr_msg = st
            .sent_messages
            .iter()
            .find(|(ch, txt, _)| ch == "200002" && txt.contains("boiler technician"))
            .expect("approval message delivered to Discord thread 200002");
        let comp = appr_msg.2.as_ref().expect("Discord approval must include button components");
        assert_eq!(comp[0]["components"][0]["custom_id"], format!("approve:{}", task.slug));
        assert!(oid > 0);
    }

    // Simulate Ruben clicking Approve button in Discord
    dc_state
        .lock()
        .unwrap()
        .incoming
        .push(DiscordEvent::InteractionButton {
            interaction_id: "int-1".into(),
            interaction_token: "tok-1".into(),
            channel_id: "200002".into(),
            guild_id: Some("g1".into()),
            user_id: "u1".into(),
            custom_id: format!("approve:{}", task.slug),
            message_content: "Approve sending email to boiler technician?".into(),
        });
    daemon.tick(Some(0)).unwrap();
    {
        let st = dc_state.lock().unwrap();
        assert_eq!(st.acked_interactions.len(), 1);
        assert!(st.acked_interactions[0].1.contains("Approved 20261214-boiler-tech"));
    }
    let updated_task = parse_task_file(&task.path).unwrap();
    assert_eq!(updated_task.status(), "in_progress");
}

#[test]
fn idle_harvest_grace_waits_for_delayed_transcript_flush_and_reports_pending_tool() {
    let dir = tempdir().unwrap();
    let brain_dir = dir.path().join("brain");
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.debounce_sec = 0.0;
    cfg.idle_harvest_grace_sec = 15;
    cfg.brain_dir = brain_dir.to_string_lossy().to_string();

    let mut daemon =
        BaldricDaemon::new(cfg, RecordingTelegram::new(), FakeDispatcher::default(), false).unwrap();

    let repo_cid = "38cfde87-0eee-40b4-a472-e5438dca7cda";
    let repo_pid = "proj-baldric";
    daemon
        .db
        .upsert_project_state(&baldric::db::ProjectStateUpdate {
            name: "baldric",
            path: Some("/Users/ruben/code/baldric"),
            status: Some("active"),
            last_conv_id: Some(repo_cid),
            last_conv_title: Some("baldric dev"),
            ..Default::default()
        })
        .unwrap();
    daemon
        .db
        .upsert_conversation_watermark(
            repo_cid,
            "baldric dev",
            repo_pid,
            "2026-12-14T17:00:00Z",
            1930,
            "active",
        )
        .unwrap();

    let log_dir = brain_dir
        .join(repo_cid)
        .join(".system_generated")
        .join("logs");
    fs::create_dir_all(&log_dir).unwrap();
    let transcript = log_dir.join("transcript.jsonl");
    fs::write(
        &transcript,
        format!(
            "{}\n",
            json!({"step_index": 1930, "source": "MODEL", "type": "PLANNER_RESPONSE", "content": "Prior reply"})
        ),
    )
    .unwrap();

    // Enqueue a repo_dispatch and dispatch it
    daemon
        .db
        .enqueue_event(
            "discord",
            "repo_dispatch",
            &json!({
                "repo_name": "baldric",
                "text": "Run the reminders binary",
                "route_id": "dc:1582082858292486388",
                "thread_id": "dc:1582082858292486388",
                "force_new": false
            }),
            Some("dc-delayed-flush-1"),
            Some("baldric"),
            None,
            7,
        )
        .unwrap();
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.db.active_runs(Some("repo_worker")).unwrap().len(), 1);

    // 1) Conversation flips to RUN_STATE_IDLE BEFORE final PLANNER_RESPONSE is flushed to disk
    //    (only USER_INPUT + tool-call PLANNER_RESPONSE + GENERIC tool output are on disk).
    let mut partial = fs::read_to_string(&transcript).unwrap();
    partial.push_str(&format!(
        "{}\n{}\n{}\n",
        json!({"step_index": 1931, "source": "USER_EXPLICIT", "type": "USER_INPUT", "content": "Run the reminders binary"}),
        json!({"step_index": 1932, "source": "MODEL", "type": "PLANNER_RESPONSE", "tool_calls": [{"name": "run_command", "args": {"CommandLine": "\"bin/baldric-reminders auth-request\""}}]}),
        json!({"step_index": 1933, "source": "MODEL", "type": "GENERIC", "status": "DONE", "content": "Command exited with code 0."}),
    ));
    fs::write(&transcript, &partial).unwrap();
    daemon
        .dispatcher
        .run_states
        .insert(repo_cid.into(), "RUN_STATE_IDLE".into());

    // First reconcile tick MUST defer finishing instead of emitting a false "no new assistant reply"
    let rec1 = daemon.reconcile_runs().unwrap();
    assert_eq!(rec1, 0);
    assert_eq!(daemon.db.active_runs(Some("repo_worker")).unwrap().len(), 1);

    // 2) Final PLANNER_RESPONSE flushes to transcript.jsonl -> next reconcile harvests it cleanly!
    partial.push_str(&format!(
        "{}\n",
        json!({"step_index": 1934, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Ran bin/baldric-reminders auth-request — permission granted."})
    ));
    fs::write(&transcript, &partial).unwrap();

    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.db.active_runs(Some("repo_worker")).unwrap().len(), 0);
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    let intake_prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();
    assert!(intake_prompt.contains("Ran bin/baldric-reminders auth-request"));
    assert!(!intake_prompt.contains("no new assistant reply"));

    // Mark intake idle before testing pending-tool fallback
    let intake_cid = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    daemon
        .dispatcher
        .run_states
        .insert(intake_cid, "RUN_STATE_IDLE".into());
    daemon.reconcile_runs().unwrap();

    // 3) Second dispatch: agent pauses on BypassSandbox tool call; after grace expires,
    //    baldricd reports the pending tool instead of claiming no reply was found.
    daemon.cfg.idle_harvest_grace_sec = 0;
    daemon
        .db
        .enqueue_event(
            "discord",
            "repo_dispatch",
            &json!({
                "repo_name": "baldric",
                "text": "Trigger unsandboxed reminders auth",
                "route_id": "dc:1582082858292486388",
                "thread_id": "dc:1582082858292486388",
                "force_new": false
            }),
            Some("dc-pending-tool-2"),
            Some("baldric"),
            None,
            7,
        )
        .unwrap();
    daemon
        .dispatcher
        .run_states
        .insert(repo_cid.into(), "RUN_STATE_RUNNING".into());
    daemon.tick(Some(0)).unwrap();

    partial.push_str(&format!(
        "{}\n{}\n",
        json!({"step_index": 1935, "source": "USER_EXPLICIT", "type": "USER_INPUT", "content": "Trigger unsandboxed reminders auth"}),
        json!({"step_index": 1936, "source": "MODEL", "type": "PLANNER_RESPONSE", "tool_calls": [{"name": "run_command", "args": {"CommandLine": "\"bin/baldric-reminders auth-request\"", "BypassSandbox": "true"}}]}),
    ));
    fs::write(&transcript, &partial).unwrap();
    daemon
        .dispatcher
        .run_states
        .insert(repo_cid.into(), "RUN_STATE_IDLE".into());

    daemon.tick(Some(0)).unwrap();
    let last_prompt = daemon.dispatcher.send_calls.last().unwrap()["content"]
        .as_str()
        .unwrap();
    assert!(last_prompt.contains("paused waiting on `run_command (BypassSandbox)`"));
}

#[test]
fn daily_ingest_reuses_conversation_and_rotates_on_new_day() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.gmail_enabled = true;
    cfg.gcalendar_enabled = false;
    cfg.local_prefilter_enabled = false;
    cfg.apple_reminders_enabled = false;
    cfg.icloud_imap_enabled = false;
    cfg.project_roots = Vec::new();
    cfg.debounce_sec = 0.0;

    let mut daemon = BaldricDaemon::new(
        cfg,
        RecordingTelegram::new(),
        FakeDispatcher::default(),
        false,
    )
    .unwrap();

    // Tick 1: first ingest of the day starts a fresh conversation.
    daemon
        .db
        .enqueue_event(
            "schedule",
            "ingest_trigger",
            &json!({"reason": "hourly tick 1", "manual": true}),
            None,
            None,
            None,
            0,
        )
        .unwrap();
    let rep1 = daemon.tick(Some(0)).unwrap();
    let run1 = rep1.dispatched_run.expect("expected first ingest run");
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls.len(), 0);
    let conv1 = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    let title1 = daemon.dispatcher.new_calls[0]["title"].as_str().unwrap();
    assert!(title1.starts_with("baldric ingest 20"));
    assert!(daemon.dispatcher.new_calls[0]["prompt"]
        .as_str()
        .unwrap()
        .contains("You are **baldric Ingest**"));

    daemon.db.finish_run(&run1, "done", "ok").unwrap();

    // Tick 2: same calendar day reuses conv1 via send_message_as_user with slim follow-up prompt.
    daemon
        .db
        .enqueue_event(
            "schedule",
            "ingest_trigger",
            &json!({"reason": "hourly tick 2", "manual": true}),
            None,
            None,
            None,
            0,
        )
        .unwrap();
    let rep2 = daemon.tick(Some(0)).unwrap();
    let run2 = rep2.dispatched_run.expect("expected second ingest run");
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls[0]["conversation_id"], conv1);
    assert_eq!(daemon.dispatcher.send_calls[0]["as_user"], true);
    let followup_prompt = daemon.dispatcher.send_calls[0]["content"].as_str().unwrap();
    assert!(followup_prompt.contains("[Baldric Ingest turn | run"));
    assert!(!followup_prompt.contains("## PREFERENCES.md"));

    let sess_raw = daemon.db.get_kv("ingest_session").unwrap().unwrap();
    let sess: Value = serde_json::from_str(&sess_raw).unwrap();
    assert_eq!(sess["turns"], 2);
    assert_eq!(sess["conversation_id"], conv1);

    daemon.db.finish_run(&run2, "done", "ok").unwrap();

    // Simulate calendar day rollover by setting stored ingest_session.day to an earlier day.
    let mut prev_sess = sess;
    prev_sess["day"] = json!("2025-01-01");
    daemon
        .db
        .set_kv("ingest_session", &prev_sess.to_string())
        .unwrap();

    // Tick 3: new calendar day rotates to a brand-new conversation.
    daemon
        .db
        .enqueue_event(
            "schedule",
            "ingest_trigger",
            &json!({"reason": "next day tick", "manual": true}),
            None,
            None,
            None,
            0,
        )
        .unwrap();
    let rep3 = daemon.tick(Some(0)).unwrap();
    let _run3 = rep3.dispatched_run.expect("expected rotated ingest run");
    assert_eq!(daemon.dispatcher.new_calls.len(), 2);
    assert_ne!(daemon.dispatcher.new_calls[1]["conversation_id"], conv1);
}

#[test]
fn dreamer_conversation_hygiene_archives_stale_and_protects_active() {
    let dir = tempdir().unwrap();
    let mut cfg = load_config(Some(dir.path())).unwrap();
    cfg.automated_conv_retention_days = 1;
    cfg.interactive_conv_archive_days = 14;
    cfg.automated_conv_delete = false;

    let mut daemon = BaldricDaemon::new(
        cfg.clone(),
        RecordingTelegram::new(),
        FakeDispatcher::default(),
        false,
    )
    .unwrap();

    let now = utc_now();
    let old_auto_iso = format_iso(now - chrono::Duration::hours(36));
    let recent_auto_iso = format_iso(now - chrono::Duration::hours(6));
    let recent_inter_iso = format_iso(now - chrono::Duration::days(5));
    let stale_inter_iso = format_iso(now - chrono::Duration::days(20));

    // Bind one stale interactive conversation to an active chat route so it stays protected.
    let route = RouteId::discord("999001");
    daemon
        .db
        .upsert_chat_route(
            &route,
            "",
            "Active repo thread",
            "repo",
            "baldric",
            "",
            "proj-1",
            "conv-inter-routed",
            "",
        )
        .unwrap();

    daemon.dispatcher.listed_convs = vec![
        json!({
            "id": "conv-auto-old",
            "metadata": {"tags": ["baldric", "ingest"]},
            "annotations": {"title": "baldric ingest 2026-12-12", "archived": false},
            "state": {"runState": "RUN_STATE_IDLE", "updateTime": old_auto_iso}
        }),
        json!({
            "id": "conv-auto-recent",
            "metadata": {"tags": ["baldric", "brief"]},
            "annotations": {"title": "baldric daily brief", "archived": false},
            "state": {"runState": "RUN_STATE_IDLE", "updateTime": recent_auto_iso}
        }),
        json!({
            "id": "conv-inter-recent",
            "metadata": {"tags": ["baldric", "overseer"]},
            "annotations": {"title": "baldric overseer", "archived": false},
            "state": {"runState": "RUN_STATE_IDLE", "updateTime": recent_inter_iso}
        }),
        json!({
            "id": "conv-inter-stale",
            "metadata": {"tags": ["baldric", "worker"]},
            "annotations": {"title": "baldric worker old", "archived": false},
            "state": {"runState": "RUN_STATE_IDLE", "updateTime": stale_inter_iso}
        }),
        json!({
            "id": "conv-inter-pinned",
            "metadata": {"tags": ["baldric", "worker"]},
            "annotations": {"title": "baldric worker pinned", "archived": false, "pinned": true},
            "state": {"runState": "RUN_STATE_IDLE", "updateTime": stale_inter_iso}
        }),
        json!({
            "id": "conv-inter-routed",
            "metadata": {"tags": ["baldric", "repo"]},
            "annotations": {"title": "baldric repo: baldric", "archived": false},
            "state": {"runState": "RUN_STATE_IDLE", "updateTime": stale_inter_iso}
        }),
        json!({
            "id": "conv-user-personal",
            "metadata": {"tags": []},
            "annotations": {"title": "Personal scratchpad", "archived": false},
            "state": {"runState": "RUN_STATE_IDLE", "updateTime": stale_inter_iso}
        }),
    ];

    // Enqueue a dream_trigger with 0 memory deltas; Tier-0 Dreamer should STILL run conversation hygiene!
    daemon
        .db
        .set_kv("last_dreamed_at", &format_iso(now + chrono::Duration::minutes(5)))
        .unwrap();
    daemon
        .db
        .enqueue_event(
            "schedule",
            "dream_trigger",
            &json!({"reason": "nightly", "manual": false}),
            None,
            None,
            None,
            0,
        )
        .unwrap();
    let rep = daemon.tick(Some(0)).unwrap();
    assert!(rep.dispatched_run.is_some());
    // 0 LLM calls because no memory deltas existed, yet stale conversations were archived!
    assert_eq!(daemon.dispatcher.new_calls.len(), 0);
    assert_eq!(
        daemon.dispatcher.archived_convs,
        vec!["conv-inter-stale".to_string(), "conv-auto-old".to_string()]
    );
    assert!(daemon.dispatcher.deleted_convs.is_empty());

    // Verify delete_automated mode deletes ONLY stale automated conversations and still only archives interactive ones.
    let mut disp2 = FakeDispatcher {
        listed_convs: vec![
            json!({
                "id": "conv-auto-del",
                "metadata": {"tags": ["baldric", "ingest"]},
                "annotations": {"title": "baldric ingest old", "archived": false},
                "state": {"runState": "RUN_STATE_IDLE", "updateTime": old_auto_iso}
            }),
            json!({
                "id": "conv-inter-del-test",
                "metadata": {"tags": ["baldric", "worker"]},
                "annotations": {"title": "baldric worker old 2", "archived": false},
                "state": {"runState": "RUN_STATE_IDLE", "updateTime": stale_inter_iso}
            }),
        ],
        ..Default::default()
    };
    let mut opts = ConvCleanupOpts::from_config(&cfg);
    opts.delete_automated = true;
    opts.now_utc = Some(now);
    let summary = cleanup_stale_conversations(&cfg, &daemon.db, &mut disp2, &opts).unwrap();
    assert_eq!(summary.automated_deleted, 1);
    assert_eq!(summary.interactive_archived, 1);
    assert_eq!(disp2.deleted_convs, vec!["conv-auto-del".to_string()]);
    assert_eq!(disp2.archived_convs, vec!["conv-inter-del-test".to_string()]);
}

#[test]
fn discord_reactions_message_id_persistence_routing_prompt_and_auto_eyes() {
    use baldric::prompts::{build_intake_prompt, filter_preferences_for_role, PromptRole};

    let tmp = tempdir().unwrap();
    let mut cfg = load_config(Some(tmp.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.discord_enabled = true;
    cfg.debounce_sec = 0.0;
    cfg.save().unwrap();

    let (dc, dc_state) = RecordingDiscord::new();
    let mut daemon = BaldricDaemon::new(
        cfg.clone(),
        RecordingTelegram::new(),
        FakeDispatcher::default(),
        false,
    )
    .unwrap()
    .with_discord(dc);

    // 1. Bind a Discord Space to repo `baldric` so child threads inherit it.
    let space_route = RouteId::discord("777000111");
    daemon
        .db
        .upsert_chat_route(
            &space_route,
            "",
            "baldric-space",
            "repo",
            "baldric",
            "",
            "proj-baldric",
            "",
            "",
        )
        .unwrap();

    // 2. Unbound Discord channel message -> should surface message_id in intake prompt & resolve via events fallback
    dc_state.lock().unwrap().incoming.push(DiscordEvent::MessageCreate {
        message_id: "990001".into(),
        channel_id: "888000111".into(),
        parent_id: None,
        thread_name: Some("general".into()),
        guild_id: Some("1".into()),
        author_id: "u1".into(),
        content: "Noted, thanks!".into(),
        attachments: vec![],
        timestamp: Some("2026-12-14T18:00:00Z".into()),
    });
    daemon.poll_discord().unwrap();

    let unbound_route = RouteId::discord("888000111");
    assert_eq!(
        daemon.db.latest_message_id_for_route(&unbound_route).unwrap().as_deref(),
        Some("990001")
    );
    let pending_evs = daemon.db.list_events(Some("pending"), 10).unwrap();
    assert_eq!(pending_evs.len(), 1);
    let intake_prompt = build_intake_prompt(&cfg, &daemon.db, "run-react-test", &pending_evs);
    assert!(intake_prompt.contains("thread_id=dc:888000111 (general)"));
    assert!(intake_prompt.contains("message_id=990001"));
    assert!(intake_prompt.contains("baldric react"));

    // 3. Explicit outbox reaction (👍) defaulting to latest message_id when omitted from meta, plus explicit removal (👀)
    daemon
        .db
        .enqueue_outbox_on_channel(
            "discord",
            "👍",
            "reaction",
            None,
            None,
            Some(&json!({"route_id": "dc:888000111", "thread_id": "dc:888000111"})),
        )
        .unwrap();
    daemon
        .db
        .enqueue_outbox_on_channel(
            "discord",
            "👀",
            "reaction_remove",
            None,
            None,
            Some(&json!({"route_id": "dc:888000111", "thread_id": "dc:888000111", "message_id": "990001"})),
        )
        .unwrap();
    let sent = daemon.drain_outbox().unwrap();
    assert_eq!(sent, 2);
    {
        let st = dc_state.lock().unwrap();
        assert_eq!(
            st.added_reactions,
            vec![("888000111".to_string(), "990001".to_string(), "👍".to_string())]
        );
        assert_eq!(
            st.removed_reactions,
            vec![("888000111".to_string(), "990001".to_string(), "👀".to_string())]
        );
    }
    // Reactions must NOT spam reported.md
    let reported_txt = fs::read_to_string(cfg.paths().reported_file()).unwrap_or_default();
    assert!(!reported_txt.contains("👍"));

    // 4. Repo-bound thread with an active conversation_id: message patches straight through
    //    to repo_dispatch, persists last_message_id, and automatically enqueues & delivers 👀!
    let child_route = RouteId::discord("777000222");
    daemon
        .db
        .upsert_chat_route(
            &child_route,
            "777000111",
            "fix-reactions",
            "repo",
            "baldric",
            "",
            "proj-baldric",
            "conv-baldric-existing",
            "",
        )
        .unwrap();
    dc_state.lock().unwrap().incoming.push(DiscordEvent::MessageCreate {
        message_id: "990002".into(),
        channel_id: "777000222".into(),
        parent_id: Some("777000111".into()),
        thread_name: Some("fix-reactions".into()),
        guild_id: Some("1".into()),
        author_id: "u1".into(),
        content: "Please add reaction support".into(),
        attachments: vec![],
        timestamp: Some("2026-12-14T18:01:00Z".into()),
    });
    // Mark earlier pending intake event done so tick dispatches the repo_dispatch event cleanly
    let _ = daemon.db.claim_pending_events("run-skip", None, &[], 10).unwrap();
    let rep = daemon.tick(Some(0)).unwrap();
    assert!(rep.dispatched_run.is_some());

    let saved_child = daemon.db.get_chat_route(&child_route.canonical()).unwrap().unwrap();
    assert_eq!(saved_child.last_message_id, "990002");

    // Next drain_outbox delivers the auto-👀 reaction
    daemon.drain_outbox().unwrap();
    {
        let st = dc_state.lock().unwrap();
        assert!(st.added_reactions.contains(&(
            "777000222".to_string(),
            "990002".to_string(),
            "👀".to_string()
        )));
    }

    // 5. Preferences filter keeps Discord reaction rules for Overseer/Worker, excludes for RepoWorker
    let sample_prefs = "## Communication\n- Discord reactions: prefer emoji reactions (`👍`, `👀`). #direct\n";
    assert!(filter_preferences_for_role(sample_prefs, PromptRole::Overseer).contains("Discord reactions"));
    assert!(filter_preferences_for_role(sample_prefs, PromptRole::Worker).contains("Discord reactions"));
    assert!(!filter_preferences_for_role(sample_prefs, PromptRole::RepoWorker).contains("Discord reactions"));
}

#[test]
fn discord_repo_threads_overseer_first_smart_bind_and_direct_patch_through() {
    let tmp = tempdir().unwrap();
    let mut cfg = load_config(Some(tmp.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.discord_enabled = true;
    cfg.debounce_sec = 0.0;
    cfg.save().unwrap();

    let (dc, dc_state) = RecordingDiscord::new();
    let mut daemon = BaldricDaemon::new(
        cfg,
        RecordingTelegram::new(),
        FakeDispatcher::default(),
        false,
    )
    .unwrap()
    .with_discord(dc);

    // Seed `misc-pwas` with two existing conversations and a valid project_id.
    let old_bloated_cid = "e0cd41d0-705c-4ffc-a1c4-64778cee6b00";
    let find_it_cid = "a1b2c3d4-1111-2222-3333-444455556666";
    let repo_pid = "2d446749-b4b7-4a1c-855a-224fec02b8f4";
    daemon
        .db
        .upsert_project_state(&baldric::db::ProjectStateUpdate {
            name: "misc-pwas",
            path: Some("/Users/ruben/code/misc-pwas"),
            status: Some("active"),
            last_conv_id: Some(old_bloated_cid),
            last_conv_title: Some("old bloated chat"),
            ..Default::default()
        })
        .unwrap();
    daemon
        .db
        .upsert_conversation_watermark(
            old_bloated_cid,
            "old bloated chat",
            repo_pid,
            "2026-12-18T10:00:00Z",
            50,
            "active",
        )
        .unwrap();
    daemon
        .db
        .upsert_conversation_watermark(
            find_it_cid,
            "Find It PWA polish",
            repo_pid,
            "2026-12-18T15:00:00Z",
            20,
            "active",
        )
        .unwrap();

    // Parent Discord Space bound to `misc-pwas`
    let space_route = RouteId::discord("1582081896987496603");
    daemon
        .db
        .upsert_chat_route(
            &space_route,
            "",
            "misc-pwas",
            "repo",
            "misc-pwas",
            "",
            repo_pid,
            old_bloated_cid,
            "",
        )
        .unwrap();

    // 1. User opens a brand-new Discord child thread inside the repo Space.
    //    First message MUST go to the Overseer (carrying `space_repo=misc-pwas` + recent convs),
    //    NOT straight into `old_bloated_cid`!
    dc_state.lock().unwrap().incoming.push(DiscordEvent::MessageCreate {
        message_id: "m1".into(),
        channel_id: "1582096740314783825".into(),
        parent_id: Some("1582081896987496603".into()),
        thread_name: Some("Fresh sidebar feature".into()),
        guild_id: Some("1".into()),
        author_id: "u1".into(),
        content: "Build a clean sidebar".into(),
        attachments: vec![],
        timestamp: Some("2026-12-19T10:00:00Z".into()),
    });
    daemon.tick(Some(0)).unwrap();

    assert_eq!(daemon.dispatcher.send_calls.len(), 0, "must not send to old bloated conv");
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.new_calls[0]["title"], "baldric overseer");
    let overseer_prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();
    assert!(overseer_prompt.contains("space_repo=misc-pwas"));
    assert!(overseer_prompt.contains("Find It PWA polish"));
    assert!(overseer_prompt.contains(find_it_cid));
    let overseer_cid = daemon.dispatcher.new_calls[0]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    for r in daemon.db.active_runs(None).unwrap() {
        daemon.db.finish_run(&r.id, "done", "overseer triaged").unwrap();
    }

    // 2. Overseer dispatches a brand-new repo conversation via CLI (`repo-dispatch --new --thread dc:...`).
    let disp_out = Command::new(baldric_bin())
        .args([
            "--home",
            &tmp.path().to_string_lossy(),
            "repo-dispatch",
            "misc-pwas",
            "Build a clean sidebar",
            "--new",
            "--thread",
            "dc:1582096740314783825",
        ])
        .output()
        .unwrap();
    assert!(disp_out.status.success());
    daemon.tick(Some(0)).unwrap();

    assert_eq!(daemon.dispatcher.new_calls.len(), 2);
    assert_eq!(daemon.dispatcher.new_calls[1]["project_id"], repo_pid);
    assert!(daemon.dispatcher.new_calls[1]["title"]
        .as_str()
        .unwrap()
        .contains("Fresh sidebar feature"));
    let child_cid_1 = daemon.dispatcher.new_calls[1]["conversation_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(child_cid_1, old_bloated_cid);

    for r in daemon.db.active_runs(None).unwrap() {
        daemon.db.finish_run(&r.id, "done", "repo finished").unwrap();
    }

    // 3. Follow-up in the same child thread patches DIRECTLY through to `child_cid_1` (0 Overseer calls!).
    dc_state.lock().unwrap().incoming.push(DiscordEvent::MessageCreate {
        message_id: "m2".into(),
        channel_id: "1582096740314783825".into(),
        parent_id: Some("1582081896987496603".into()),
        thread_name: Some("Fresh sidebar feature".into()),
        guild_id: Some("1".into()),
        author_id: "u1".into(),
        content: "Add dark mode toggle too".into(),
        attachments: vec![],
        timestamp: Some("2026-12-19T10:01:00Z".into()),
    });
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.send_calls.len(), 1);
    assert_eq!(daemon.dispatcher.send_calls[0]["conversation_id"], child_cid_1);

    for r in daemon.db.active_runs(None).unwrap() {
        daemon.db.finish_run(&r.id, "done", "repo finished").unwrap();
    }

    // 4. `@overseer` inside the bound thread escalates back to the warm Overseer with `space_repo` + `current_conv`!
    dc_state.lock().unwrap().incoming.push(DiscordEvent::MessageCreate {
        message_id: "m3".into(),
        channel_id: "1582096740314783825".into(),
        parent_id: Some("1582081896987496603".into()),
        thread_name: Some("Fresh sidebar feature".into()),
        guild_id: Some("1".into()),
        author_id: "u1".into(),
        content: "@overseer bind this thread to the Find It conversation".into(),
        attachments: vec![],
        timestamp: Some("2026-12-19T10:02:00Z".into()),
    });
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.send_calls.len(), 2);
    assert_eq!(daemon.dispatcher.send_calls[1]["conversation_id"], overseer_cid);
    let esc_content = daemon.dispatcher.send_calls[1]["content"].as_str().unwrap();
    assert!(esc_content.contains("space_repo=misc-pwas"));
    assert!(esc_content.contains(&format!("current_conv={child_cid_1}")));
    assert!(esc_content.contains(find_it_cid));

    for r in daemon.db.active_runs(None).unwrap() {
        daemon.db.finish_run(&r.id, "done", "overseer rebound").unwrap();
    }

    // 5. Overseer binds the thread to `find_it_cid` via `baldric thread bind ... --conv <cid>`.
    //    Next message in the thread patches directly through to `find_it_cid`!
    let bind_out = Command::new(baldric_bin())
        .args([
            "--home",
            &tmp.path().to_string_lossy(),
            "thread",
            "bind",
            "dc:1582096740314783825",
            "misc-pwas",
            "--conv",
            find_it_cid,
        ])
        .output()
        .unwrap();
    assert!(bind_out.status.success());

    dc_state.lock().unwrap().incoming.push(DiscordEvent::MessageCreate {
        message_id: "m4".into(),
        channel_id: "1582096740314783825".into(),
        parent_id: Some("1582081896987496603".into()),
        thread_name: Some("Fresh sidebar feature".into()),
        guild_id: Some("1".into()),
        author_id: "u1".into(),
        content: "Continue polishing Find It".into(),
        attachments: vec![],
        timestamp: Some("2026-12-19T10:03:00Z".into()),
    });
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.send_calls.len(), 3);
    assert_eq!(daemon.dispatcher.send_calls[2]["conversation_id"], find_it_cid);
}

#[test]
fn daily_scout_neon_medium_sparks_discord_buttons_dedup_and_dreamer_feedback() {
    let tmp = tempdir().unwrap();
    let mut cfg = load_config(Some(tmp.path())).unwrap();
    cfg.telegram_allowed_chat_id = 42;
    cfg.discord_enabled = true;
    cfg.debounce_sec = 0.0;
    cfg.save().unwrap();

    let (dc, dc_state) = RecordingDiscord::new();
    let mut daemon = BaldricDaemon::new(
        cfg.clone(),
        RecordingTelegram::new(),
        FakeDispatcher::default(),
        false,
    )
    .unwrap()
    .with_discord(dc);

    // Seed topics/interests.md and bind a Discord #sparks channel
    fs::write(
        cfg.paths().topics_dir().join("interests.md"),
        "# Interests\n- Loves CHDK camera scripts, math, and Rust tooling. #direct\n",
    )
    .unwrap();
    let sparks_route = RouteId::discord("1582999000111");
    daemon
        .db
        .upsert_chat_route(
            &sparks_route,
            "",
            "sparks",
            "topic",
            "",
            "sparks",
            "",
            "",
            "",
        )
        .unwrap();

    // 1. `/scout` on Discord triggers a `scout` run on `gemini-4-neon-medium` with interests.md & #sparks route
    dc_state.lock().unwrap().incoming.push(DiscordEvent::MessageCreate {
        message_id: "s1".into(),
        channel_id: "1582999000111".into(),
        parent_id: None,
        thread_name: Some("sparks".into()),
        guild_id: Some("1".into()),
        author_id: "u1".into(),
        content: "/scout".into(),
        attachments: vec![],
        timestamp: Some("2026-12-20T09:00:00Z".into()),
    });
    daemon.tick(Some(0)).unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len(), 1);
    assert_eq!(daemon.dispatcher.new_calls[0]["title"], "baldric daily scout");
    assert_eq!(daemon.dispatcher.new_calls[0]["model"], "gemini-4-neon-medium");
    let scout_prompt = daemon.dispatcher.new_calls[0]["prompt"].as_str().unwrap();
    assert!(scout_prompt.contains("CHDK camera scripts"));
    assert!(scout_prompt.contains("dc:1582999000111"));

    // 2. Scout posts a spark via CLI (`baldric spark add`) -> saved, deduped on repeat, delivered with 👍/👎 buttons!
    let add1 = Command::new(baldric_bin())
        .args([
            "--home",
            &tmp.path().to_string_lossy(),
            "spark",
            "add",
            "CHDK Lua timelapse script for winter solstice",
            "--category",
            "discovery",
            "--sources",
            "topics/interests.md + gcalendar",
            "--dedup-key",
            "chdk-solstice-2026",
            "--thread",
            "dc:1582999000111",
            "--body",
            "Clear sky window tomorrow evening matches your CHDK interest.",
        ])
        .output()
        .unwrap();
    assert!(add1.status.success(), "spark add failed: {}", String::from_utf8_lossy(&add1.stderr));
    let add1_json: Value = serde_json::from_slice(&add1.stdout).unwrap();
    assert_eq!(add1_json["deduplicated"], false);
    assert_eq!(add1_json["spark"]["id"], "S-001");

    // Duplicate dedup_key is skipped cleanly
    let add_dup = Command::new(baldric_bin())
        .args([
            "--home",
            &tmp.path().to_string_lossy(),
            "spark",
            "add",
            "CHDK Lua timelapse script for winter solstice",
            "--dedup-key",
            "chdk-solstice-2026",
            "--body",
            "Duplicate",
        ])
        .output()
        .unwrap();
    assert!(add_dup.status.success());
    let dup_json: Value = serde_json::from_slice(&add_dup.stdout).unwrap();
    assert_eq!(dup_json["deduplicated"], true);

    daemon.drain_outbox().unwrap();
    {
        let st = dc_state.lock().unwrap();
        let spark_msg = st
            .sent_messages
            .iter()
            .find(|(ch, txt, _)| ch == "1582999000111" && txt.contains("CHDK Lua timelapse"))
            .expect("spark should be delivered to Discord #sparks");
        let comps = spark_msg.2.as_ref().expect("spark should include feedback buttons");
        let comps_str = comps.to_string();
        assert!(comps_str.contains("spark_like:S-001"));
        assert!(comps_str.contains("spark_dismiss:S-001"));
    }

    // 3. User taps `👍 Interesting` button on Discord -> 0 LLM tokens, marks S-001 `liked`, surfaces in DreamDeltas!
    let calls_before = daemon.dispatcher.new_calls.len() + daemon.dispatcher.send_calls.len();
    dc_state.lock().unwrap().incoming.push(DiscordEvent::InteractionButton {
        interaction_id: "int-spark-1".into(),
        interaction_token: "tok-1".into(),
        channel_id: "1582999000111".into(),
        guild_id: Some("1".into()),
        user_id: "u1".into(),
        custom_id: "spark_like:S-001".into(),
        message_content: "**🔎 Discovery — CHDK Lua timelapse**".into(),
    });
    daemon.poll_discord().unwrap();
    assert_eq!(daemon.dispatcher.new_calls.len() + daemon.dispatcher.send_calls.len(), calls_before);
    let updated = daemon.db.get_spark("S-001").unwrap().unwrap();
    assert_eq!(updated.status, "liked");

    let deltas = baldric::memory::scan_dream_deltas(&cfg.paths(), &daemon.db, &cfg).unwrap();
    assert_eq!(deltas.spark_feedback_deltas.len(), 1);
    assert_eq!(deltas.spark_feedback_deltas[0]["id"], "S-001");
    assert_eq!(deltas.spark_feedback_deltas[0]["status"], "liked");
}
