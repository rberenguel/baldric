//! Baldric: local-first, file-backed always-on chief-of-staff & autonomous agent harness.

pub mod agentapi;
pub mod config;
pub mod cron;
pub mod daemon;
pub mod db;
pub mod discord;
pub mod hygiene;
pub mod imap_mail;
pub mod ingest;
pub mod ledger;
pub mod local_llm;
pub mod locks;
pub mod memory;
pub mod opencode;
pub mod projects;
pub mod prompts;
pub mod reminders;
pub mod render;
pub mod route;
pub mod telegram;
pub mod usage;
