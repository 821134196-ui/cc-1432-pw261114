"""Read analysis.json and render comparison charts (matplotlib, Agg backend).

Charts:
1. Traffic load and effective sampling-rate timeline
2. p99 estimate vs ground truth (two strategy panels, peak second marked)
3. Write volume and restart backfill catch-up
4. Per-bucket retention and peak/overall estimation error
"""

from __future__ import annotations

import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

# Categorical palette validated with the dataviz skill validator
C_FIXED = "#2a78d6"
C_TAIL = "#eb6834"
C_GT = "#1baf7a"
C_VIOLET = "#6250d6"
C_GRID = "#e3e2de"
C_INK = "#3a3935"
C_DANGER = "#e34948"

plt.rcParams.update({
    "font.size": 10,
    "axes.edgecolor": "#b9b8b2",
    "axes.labelcolor": C_INK,
    "text.color": C_INK,
    "xtick.color": C_INK,
    "ytick.color": C_INK,
    "axes.grid": True,
    "grid.color": C_GRID,
    "grid.linewidth": 0.8,
    "axes.axisbelow": True,
})


def load(run_dir: str) -> dict:
    with open(os.path.join(run_dir, "analysis.json"), encoding="utf-8") as f:
        return json.load(f)


def _legend(ax1, ax2):
    h1, l1 = ax1.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax1.legend(h1 + h2, l1 + l2, loc="upper right", framealpha=0.92, fontsize=9)


def _timeline(result, name):
    """按实验秒对齐 timeline；重启导致同秒多条时取最新（累计值已从磁盘恢复）。"""
    tl = result["strategies"][name]["rate_timeline"]
    by_sec = {}
    for t in tl:
        by_sec[t["exp_sec"]] = t
    return [by_sec[k] for k in sorted(by_sec)]


def fig_load_and_rate(result: dict, out: str):
    gt = result["ground_truth"]
    secs = [r["sec"] for r in gt]
    load = [r["load"] for r in gt]
    fig, ax1 = plt.subplots(figsize=(10, 4.2))
    ax1.fill_between(secs, load, color=C_VIOLET, alpha=0.12)
    ax1.plot(secs, load, color=C_VIOLET, linewidth=1.6, label="Load (ground truth)")
    ax1.set_xlabel("Experiment second")
    ax1.set_ylabel("Load (0-1)")
    ax1.set_ylim(0, 1.18)

    ax2 = ax1.twinx()  # separate scale for the rate, a distinct measure
    for name, color, label in [
        ("fixed", C_FIXED, "Fixed-rate: effective rate"),
        ("tailbucket", C_TAIL, "Tail-bucket: effective rate"),
    ]:
        tl = _timeline(result, name)
        ax2.plot([t["exp_sec"] for t in tl],
                 [t["effective_rate"] for t in tl],
                 color=color, linewidth=2.0, label=label)
    ax2.set_ylabel("Effective sampling rate")
    ax2.set_ylim(0, 0.25)
    ax2.grid(False)

    ax1.axvline(20, color=C_DANGER, linestyle="--", linewidth=1.3)
    ax1.text(20.3, 1.06, "SIGKILL + restart", color=C_DANGER, fontsize=9)
    ax1.set_title("Load vs sampling rate: tail-bucket contracts under load, fixed-rate does not")
    _legend(ax1, ax2)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)


def fig_p99_estimate(result: dict, out: str):
    gt = result["ground_truth"]
    secs = [r["sec"] for r in gt]
    gt_p99 = [r["p99"] for r in gt]
    peak_sec = result["strategies"]["fixed"]["peak_sec"]["sec"]

    fig, axes = plt.subplots(2, 1, figsize=(10, 6.4), sharex=True)
    for ax, name, color, title in [
        (axes[0], "fixed", C_FIXED, "Fixed-rate sampling (10%)"),
        (axes[1], "tailbucket", C_TAIL, "Tail-bucket adaptive sampling"),
    ]:
        rows = result["strategies"][name]["per_sec"]
        est = [r["est_p99"] for r in rows]
        ax.plot(secs, gt_p99, color=C_GT, linewidth=2.2, label="Ground-truth p99")
        ax.plot(secs, est, color=color, linewidth=1.8, linestyle="--",
                marker="o", markersize=3.5,
                label="Estimated p99 (inverse-probability weighted)")
        ax.axvline(peak_sec, color=C_DANGER, linestyle=":", linewidth=1.2)
        ax.annotate(f"Peak second {peak_sec}s", xy=(peak_sec, gt_p99[peak_sec]),
                    xytext=(peak_sec + 2, gt_p99[peak_sec] * 0.92),
                    color=C_DANGER, fontsize=9)
        ax.set_ylabel("p99 latency (ms)")
        ax.set_title(title, loc="left", fontsize=10.5)
        ax.legend(loc="upper right", fontsize=9)
    axes[1].set_xlabel("Experiment second")
    fig.suptitle("p99 estimate: fixed-rate under-estimates during traffic spikes", y=0.995)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)


def fig_writes_backfill(result: dict, out: str):
    gt = result["ground_truth"]
    secs = [r["sec"] for r in gt]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))

    ax = axes[0]
    written = [result["strategies"]["fixed"]["total_written"],
               result["strategies"]["tailbucket"]["total_written"]]
    backfill = [result["strategies"]["fixed"]["backfill"]["events"],
                result["strategies"]["tailbucket"]["backfill"]["events"]]
    x = range(2)
    ax.bar(x, written, color=[C_FIXED, C_TAIL], width=0.55, label="Total written")
    ax.bar(x, backfill, color=C_VIOLET, width=0.55, alpha=0.85, label="Backfill subset")
    for i, v in enumerate(written):
        ax.text(i, v + 30, str(v), ha="center", fontsize=10)
    for i, v in enumerate(backfill):
        ax.text(i, v / 2, str(v), ha="center", color="white", fontsize=9)
    ax.set_xticks(list(x))
    ax.set_xticklabels(["Fixed-rate", "Tail-bucket"])
    ax.set_ylabel("Written events")
    ax.set_title(f"Write volume (ground truth: {result['ground_truth_total']} events)")
    ax.legend(fontsize=9)

    ax = axes[1]
    for name, color, label in [
        ("fixed", C_FIXED, "Fixed-rate cumulative"),
        ("tailbucket", C_TAIL, "Tail-bucket cumulative"),
    ]:
        tl = _timeline(result, name)
        ax.plot([t["exp_sec"] for t in tl],
                [t["sink_written"] for t in tl],
                color=color, linewidth=2.0, label=label)
    ax.axvline(20, color=C_DANGER, linestyle="--", linewidth=1.3)
    ax.text(20.3, ax.get_ylim()[1] * 0.2, "Backfill catch-up after restart",
            color=C_DANGER, fontsize=9)
    ax.set_xlabel("Experiment second")
    ax.set_ylabel("Cumulative sink writes")
    ax.set_title("Cumulative writes and post-restart catch-up")
    ax.legend(fontsize=9)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)


def fig_buckets_errors(result: dict, out: str):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.4))
    labels = [b["bucket"] for b in result["strategies"]["fixed"]["bucket_retention"]]
    x = range(len(labels))
    w = 0.38

    ax = axes[0]
    fixed_ret = [b["retention_pct"] or 0
                 for b in result["strategies"]["fixed"]["bucket_retention"]]
    tail_ret = [b["retention_pct"] or 0
                for b in result["strategies"]["tailbucket"]["bucket_retention"]]
    ax.bar([i - w / 2 for i in x], fixed_ret, width=w, color=C_FIXED, label="Fixed-rate")
    ax.bar([i + w / 2 for i in x], tail_ret, width=w, color=C_TAIL, label="Tail-bucket")
    ax.set_xticks(list(x))
    ax.set_xticklabels(labels, rotation=30, ha="right", fontsize=8.5)
    ax.set_ylabel("Bucket retention (%)")
    ax.set_title("Rare high-latency bucket retention")
    ax.legend(fontsize=9)

    ax = axes[1]
    metrics = ["Peak p99\nabs err %", "Peak max\nabs err %",
               "Overall p99\nMAPE %", "Overall max\nMAPE %"]
    f = result["strategies"]["fixed"]
    t = result["strategies"]["tailbucket"]
    fv = [abs(f["peak_sec"]["p99_err_pct"]), abs(f["peak_sec"]["max_err_pct"]),
          f["p99_mape_pct"], f["max_mape_pct"]]
    tv = [abs(t["peak_sec"]["p99_err_pct"]), abs(t["peak_sec"]["max_err_pct"]),
          t["p99_mape_pct"], t["max_mape_pct"]]
    x2 = range(len(metrics))
    ax.bar([i - w / 2 for i in x2], fv, width=w, color=C_FIXED, label="Fixed-rate")
    ax.bar([i + w / 2 for i in x2], tv, width=w, color=C_TAIL, label="Tail-bucket")
    for i, (a, b) in enumerate(zip(fv, tv)):
        ax.text(i - w / 2, a + 1.5, f"{a:.1f}", ha="center", fontsize=8)
        ax.text(i + w / 2, b + 1.5, f"{b:.1f}", ha="center", fontsize=8)
    ax.set_xticks(list(x2))
    ax.set_xticklabels(metrics, fontsize=8.5)
    ax.set_ylabel("Absolute relative error (%)")
    ax.set_title("Peak-second and overall estimation error (lower is better)")
    ax.legend(fontsize=9)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)


def main(run_dir: str = "data/run"):
    result = load(run_dir)
    charts = os.path.join(run_dir, "charts")
    os.makedirs(charts, exist_ok=True)
    fig_load_and_rate(result, os.path.join(charts, "1_load_sampling_rate.png"))
    fig_p99_estimate(result, os.path.join(charts, "2_p99_estimate.png"))
    fig_writes_backfill(result, os.path.join(charts, "3_writes_backfill.png"))
    fig_buckets_errors(result, os.path.join(charts, "4_buckets_errors.png"))
    print("charts written to", charts)


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--run", default="data/run")
    args = ap.parse_args()
    main(args.run)
