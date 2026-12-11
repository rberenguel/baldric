---
name: baldric-diagrams
description: Render crisp, deterministic plots and technical diagrams via gnuplot, SVG (rsvg-convert), or Graphviz DOT for Telegram explanations and Pandoc/XeLaTeX PDF artifacts — no generative image models needed.
---

# baldric Deterministic Diagrams & Plots

When explaining a mathematical concept, benchmark, architecture, state machine, or data trend — or when adding figures to a Pandoc PDF report — prefer **deterministic rendering** via `/Users/ruben/code/baldric/bin/baldric render` over generative images.

## Choosing the Right Engine
1. **`gnuplot`** — mathematical functions, empirical benchmarks, time series, scatter/line plots, histograms, log-scale curves.
   - Baldric automatically injects a clean publication style (`Inter` font, crisp slate axes, subtle grid, ForestGreen/blue/amber/purple palette) unless `--raw` or `set terminal` is specified.
   - Example (Telegram PNG):
     ```bash
     /Users/ruben/code/baldric/bin/baldric render gnuplot - --out ~/.baldric/artifacts/curve.png <<'EOF'
     set title "Critical Line Magnitude"
     set xlabel "t"
     set ylabel "|f(t)|"
     plot [0:20] sin(x)*exp(-x/12) title "damped" ls 1, cos(x)*exp(-x/15) title "phase" ls 2
     EOF
     ```
   - Example (vector PDF for Pandoc XeLaTeX): pass `--out ~/.baldric/artifacts/curve.pdf` (auto-selects `pdfcairo`).

2. **`svg`** (via `rsvg-convert`) — clean geometric illustrations, annotated diagrams, memory layouts, timelines, visual proofs, comparison cards.
   - Always set explicit `viewBox="0 0 W H"`, `width`, `height`, and use `font-family="Inter, sans-serif"`, clean strokes (`#1b5e20` ForestGreen accent, `#334155` slate, `#f8fafc` subtle fills).
   - Render to crisp PNG (white background by default, `--transparent` if needed) or vector PDF:
     ```bash
     /Users/ruben/code/baldric/bin/baldric render svg diagram.svg --out ~/.baldric/artifacts/diagram.png --width 1600
     /Users/ruben/code/baldric/bin/baldric render svg diagram.svg --out ~/.baldric/artifacts/diagram.pdf
     ```

3. **`dot`** (Graphviz) — architecture graphs, dependency trees, flowcharts, state machines where automatic layout beats hand-calculating coordinates.
   - Baldric applies `Inter` font defaults automatically unless `--raw` is passed:
     ```bash
     /Users/ruben/code/baldric/bin/baldric render dot - --out ~/.baldric/artifacts/arch.png <<'EOF'
     digraph G {
       rankdir=LR;
       node [shape=box, style="rounded,filled", fillcolor="#f8fafc", color="#1b5e20"];
       Telegram -> baldricd -> Intake;
       baldricd -> RepoWorker;
     }
     EOF
     ```

## Delivery
- **Standalone Telegram explanation:** render as `.png` and attach with:
  `/Users/ruben/code/baldric/bin/baldric send [--thread <tid>] --file "<path.png>" "<concise caption>"`
- **Embedded in a Pandoc XeLaTeX PDF artifact:** render as vector `.pdf` (preferred for print-sharp curves/text) or high-DPI `.png`, reference in Markdown as `![Caption](/absolute/path/to/figure.pdf){ width=85% }`, and compile using `~/.baldric/templates/report-header.yaml` (`--pdf-engine=xelatex`).
