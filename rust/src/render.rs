//! Deterministic diagram & plot renderer (gnuplot, SVG via rsvg-convert, Graphviz DOT).
//!
//! Designed for clean technical explanations on Telegram (high-DPI PNG) and vector figures
//! embedded inside Pandoc/XeLaTeX PDF artifacts (PDF/SVG), without generative image models.

use anyhow::{bail, Context, Result};
use serde::Serialize;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::config::BaldricPaths;
use crate::db::utc_now;

#[derive(Debug, Clone, Serialize)]
pub struct RenderResult {
    pub engine: String,
    pub format: String,
    pub output_path: String,
    pub bytes: u64,
}

#[derive(Debug, Clone)]
pub struct RenderOpts {
    pub format: Option<String>,
    pub out_path: Option<PathBuf>,
    pub width: u32,
    pub height: u32,
    pub dpi: u32,
    pub raw: bool,
    pub transparent: bool,
}

impl Default for RenderOpts {
    fn default() -> Self {
        Self {
            format: None,
            out_path: None,
            width: 1200,
            height: 720,
            dpi: 240,
            raw: false,
            transparent: false,
        }
    }
}

fn find_tool(name: &str) -> String {
    let hb = format!("/opt/homebrew/bin/{name}");
    if Path::new(&hb).is_file() {
        return hb;
    }
    let usr = format!("/usr/local/bin/{name}");
    if Path::new(&usr).is_file() {
        return usr;
    }
    name.to_string()
}

fn resolve_format_and_output(
    paths: &BaldricPaths,
    engine: &str,
    opts: &RenderOpts,
) -> Result<(String, PathBuf)> {
    let ext_fmt = opts
        .out_path
        .as_deref()
        .and_then(|p| p.extension())
        .and_then(|e| e.to_str())
        .map(|s| s.to_lowercase());
    let fmt = opts
        .format
        .as_deref()
        .map(|s| s.trim().to_lowercase())
        .or(ext_fmt)
        .unwrap_or_else(|| "png".into());

    if !matches!(fmt.as_str(), "png" | "pdf" | "svg") {
        bail!("Unsupported output format '{fmt}' (expected png, pdf, or svg)");
    }

    let out = match &opts.out_path {
        Some(p) => p.clone(),
        None => {
            let stamp = utc_now().format("%Y%m%d-%H%M%S").to_string();
            paths
                .home
                .join("artifacts")
                .join(format!("{stamp}-{engine}.{fmt}"))
        }
    };
    if let Some(parent) = out.parent() {
        fs::create_dir_all(parent)?;
    }
    Ok((fmt, out))
}

fn script_sets_terminal(script: &str) -> bool {
    for line in script.lines() {
        let trimmed = line.trim().to_lowercase();
        if trimmed.starts_with('#') {
            continue;
        }
        if trimmed.starts_with("set term") {
            return true;
        }
    }
    false
}

fn gnuplot_preamble(fmt: &str, out_path: &Path, width: u32, height: u32) -> String {
    let escaped_out = out_path.to_string_lossy().replace('\'', "''");
    let term_line = match fmt {
        "pdf" => {
            let w_in = (width as f64 / 150.0).clamp(3.0, 12.0);
            let h_in = (height as f64 / 150.0).clamp(2.0, 9.0);
            format!("set terminal pdfcairo enhanced font 'Inter,10' size {w_in:.2}in,{h_in:.2}in rounded")
        }
        "svg" => format!(
            "set terminal svg enhanced font 'Inter,12' size {width},{height} rounded background rgb '#ffffff'"
        ),
        _ => format!(
            "set terminal pngcairo enhanced font 'Inter,12' size {width},{height} rounded background rgb '#ffffff'"
        ),
    };
    format!(
        "{term_line}\n\
set output '{escaped_out}'\n\
set border 3 lw 1.2 lc rgb '#475569'\n\
set tics nomirror textcolor rgb '#334155'\n\
set grid lc rgb '#e2e8f0' lw 0.8\n\
set key top right box lc rgb '#cbd5e1' lw 0.8 opaque\n\
set style line 1 lc rgb '#1b5e20' lw 2.2 pt 7 ps 0.9\n\
set style line 2 lc rgb '#1d4ed8' lw 2.2 pt 5 ps 0.9\n\
set style line 3 lc rgb '#b45309' lw 2.2 pt 9 ps 0.9\n\
set style line 4 lc rgb '#7c3aed' lw 2.2 pt 13 ps 0.9\n\
set style line 5 lc rgb '#be123c' lw 2.2 pt 11 ps 0.9\n"
    )
}

pub fn render_gnuplot(
    paths: &BaldricPaths,
    script: &str,
    opts: &RenderOpts,
) -> Result<RenderResult> {
    let (fmt, out_path) = resolve_format_and_output(paths, "gnuplot", opts)?;
    let full_script = if opts.raw || script_sets_terminal(script) {
        script.to_string()
    } else {
        format!(
            "{}\n{}\n",
            gnuplot_preamble(&fmt, &out_path, opts.width, opts.height),
            script
        )
    };

    let bin = find_tool("gnuplot");
    let mut child = Command::new(&bin)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("failed to launch gnuplot ({bin})"))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(full_script.as_bytes())?;
    }
    let output = child.wait_with_output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        bail!("gnuplot failed (exit {:?}): {stderr}", output.status.code());
    }
    let meta = fs::metadata(&out_path)
        .with_context(|| format!("gnuplot did not create {}", out_path.display()))?;
    if meta.len() == 0 {
        bail!("gnuplot produced an empty file at {}", out_path.display());
    }
    Ok(RenderResult {
        engine: "gnuplot".into(),
        format: fmt,
        output_path: out_path.to_string_lossy().to_string(),
        bytes: meta.len(),
    })
}

pub fn render_svg(paths: &BaldricPaths, svg_src: &str, opts: &RenderOpts) -> Result<RenderResult> {
    let (fmt, out_path) = resolve_format_and_output(paths, "svg", opts)?;
    if !svg_src.contains("<svg") {
        bail!("Input does not look like valid SVG (missing <svg element)");
    }

    if fmt == "svg" {
        fs::write(&out_path, svg_src)?;
        let bytes = fs::metadata(&out_path)?.len();
        return Ok(RenderResult {
            engine: "svg".into(),
            format: fmt,
            output_path: out_path.to_string_lossy().to_string(),
            bytes,
        });
    }

    let bin = find_tool("rsvg-convert");
    let mut cmd = Command::new(&bin);
    cmd.arg("--format").arg(&fmt);
    if fmt == "png" {
        cmd.arg("--width").arg(opts.width.to_string());
        cmd.arg("--keep-aspect-ratio");
        if !opts.transparent {
            cmd.arg("--background-color").arg("#ffffff");
        }
    } else if fmt == "pdf" {
        cmd.arg("--dpi-x").arg(opts.dpi.to_string());
        cmd.arg("--dpi-y").arg(opts.dpi.to_string());
    }
    cmd.arg("--output")
        .arg(&out_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to launch rsvg-convert ({bin})"))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(svg_src.as_bytes())?;
    }
    let output = child.wait_with_output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        bail!(
            "rsvg-convert failed (exit {:?}): {stderr}",
            output.status.code()
        );
    }
    let meta = fs::metadata(&out_path)
        .with_context(|| format!("rsvg-convert did not create {}", out_path.display()))?;
    if meta.len() == 0 {
        bail!("rsvg-convert produced an empty file at {}", out_path.display());
    }
    Ok(RenderResult {
        engine: "svg".into(),
        format: fmt,
        output_path: out_path.to_string_lossy().to_string(),
        bytes: meta.len(),
    })
}

pub fn render_dot(paths: &BaldricPaths, dot_src: &str, opts: &RenderOpts) -> Result<RenderResult> {
    let (fmt, out_path) = resolve_format_and_output(paths, "dot", opts)?;
    let bin = find_tool("dot");
    let mut cmd = Command::new(&bin);
    cmd.arg(format!("-T{fmt}"));
    if fmt == "png" {
        cmd.arg(format!("-Gdpi={}", opts.dpi));
    }
    if !opts.raw {
        cmd.args([
            "-Gfontname=Inter",
            "-Nfontname=Inter",
            "-Efontname=Inter",
            "-Gbgcolor=white",
        ]);
    }
    cmd.arg("-o")
        .arg(&out_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to launch graphviz dot ({bin})"))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(dot_src.as_bytes())?;
    }
    let output = child.wait_with_output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        bail!("dot failed (exit {:?}): {stderr}", output.status.code());
    }
    let meta = fs::metadata(&out_path)
        .with_context(|| format!("dot did not create {}", out_path.display()))?;
    if meta.len() == 0 {
        bail!("dot produced an empty file at {}", out_path.display());
    }
    Ok(RenderResult {
        engine: "dot".into(),
        format: fmt,
        output_path: out_path.to_string_lossy().to_string(),
        bytes: meta.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn gnuplot_preamble_respects_format_and_skips_when_term_present() {
        assert!(script_sets_terminal("set term png\nplot sin(x)\n"));
        assert!(!script_sets_terminal("# set term png\nplot sin(x)\n"));
        let dir = tempdir().unwrap();
        let p = dir.path().join("plot.pdf");
        let pre = gnuplot_preamble("pdf", &p, 1200, 720);
        assert!(pre.contains("pdfcairo"));
        assert!(pre.contains("Inter"));
    }
}
