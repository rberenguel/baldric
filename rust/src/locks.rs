//! Cooperative file locking (`flock` via `fs2`) for single-writer safety.

use anyhow::{bail, Context, Result};
use fs2::FileExt;
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

pub struct FileLockGuard {
    file: File,
    pub path: PathBuf,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.file);
    }
}

fn lock_path(locks_dir: &Path, name: &str) -> Result<PathBuf> {
    fs::create_dir_all(locks_dir)?;
    let mut safe: String = name
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if safe.len() > 80 {
        let digest = format!("{:x}", Sha256::digest(name.as_bytes()));
        safe = format!("{}_{}", &safe[..60], &digest[..12]);
    }
    Ok(locks_dir.join(format!("{safe}.lock")))
}

pub fn acquire_lock(
    locks_dir: &Path,
    name: &str,
    timeout: Duration,
) -> Result<FileLockGuard> {
    let path = lock_path(locks_dir, name)?;
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("failed to open lock file {}", path.display()))?;

    let deadline = Instant::now() + timeout;
    loop {
        match file.try_lock_exclusive() {
            Ok(()) => break,
            Err(_) => {
                if Instant::now() >= deadline {
                    bail!("Timed out waiting for lock '{name}' ({})", path.display());
                }
                thread::sleep(Duration::from_millis(50));
            }
        }
    }

    let _ = file.set_len(0);
    let _ = writeln!(file, "pid={} name={}", std::process::id(), name);
    Ok(FileLockGuard { file, path })
}

pub fn is_locked(locks_dir: &Path, name: &str) -> bool {
    let Ok(path) = lock_path(locks_dir, name) else {
        return false;
    };
    if !path.exists() {
        return false;
    }
    let Ok(file) = OpenOptions::new().read(true).write(true).open(&path) else {
        return false;
    };
    match file.try_lock_exclusive() {
        Ok(()) => {
            let _ = FileExt::unlock(&file);
            false
        }
        Err(_) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn cooperative_file_lock_roundtrip() {
        let dir = tempdir().unwrap();
        assert!(!is_locked(dir.path(), "topic:coffee"));
        let guard = acquire_lock(dir.path(), "topic:coffee", Duration::from_secs(2)).unwrap();
        assert!(is_locked(dir.path(), "topic:coffee"));
        assert!(acquire_lock(dir.path(), "topic:coffee", Duration::from_millis(120)).is_err());
        drop(guard);
        assert!(!is_locked(dir.path(), "topic:coffee"));
    }
}
