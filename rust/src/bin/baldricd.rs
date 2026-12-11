//! `baldricd` always-on router daemon (Rust).

use anyhow::Result;
use clap::Parser;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use baldric::config::load_config;
use baldric::daemon::BaldricDaemon;

#[derive(Parser)]
#[command(name = "baldricd", about = "Baldric always-on router daemon (Rust)")]
struct Args {
    /// Override BALDRIC_HOME (default: ~/.baldric)
    #[arg(long)]
    home: Option<PathBuf>,

    /// Run a single tick and exit
    #[arg(long)]
    once: bool,

    /// Enable verbose logging
    #[arg(short, long)]
    verbose: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let cfg = load_config(args.home.as_deref())?;
    let mut daemon = BaldricDaemon::from_config(cfg, args.verbose)?;

    if args.once {
        let report = daemon.tick(Some(0))?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(());
    }

    let stop = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop);
    ctrlc::set_handler(move || {
        stop_clone.store(true, Ordering::Relaxed);
    })?;

    daemon.run_forever(stop);
    Ok(())
}
