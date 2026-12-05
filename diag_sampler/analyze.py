"""实验分析：读取地面真值与两路采集结果，输出对比指标。

评估维度（对应需求）：
1. 写入量      —— sink 实际写入事件数、相对地面真值的写入比例
2. 峰值误差    —— 峰值秒（地面真值 p99 最高的一秒）的 p99/max 估计相对误差
3. 补传行为    —— 崩溃重启后的补传事件量、补传占比、补传追赶秒数
4. 尾样本保留  —— 各延迟桶保留率，验证稀有高延迟样本是否保住
5. 采样比例    —— 每秒有效采样率与分桶采样率（随负载变化）
"""

from __future__ import annotations

import glob
import json
import math
import os
from typing import Dict, List

from diag_sampler.core import BUCKET_NAMES, TailBucketSampler, bucket_of


def load_jsonl(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def load_sink_events(state_dir: str) -> List[dict]:
    events = []
    for p in sorted(glob.glob(os.path.join(state_dir, "sink", "batches", "*.json"))):
        with open(p, encoding="utf-8") as f:
            events.extend(json.load(f)["events"])
    events.sort(key=lambda e: e["seq"])
    return events


def weighted_quantile(values: List[float], weights: List[float], q: float) -> float:
    """权重分位数（采样估计中每个样本权重=1/采样率，这里用桶采样率）。"""
    if not values:
        return float("nan")
    order = sorted(range(len(values)), key=lambda i: values[i])
    cum = 0.0
    total = sum(weights)
    target = q * total
    for i in order:
        cum += weights[i]
        if cum >= target:
            return values[i]
    return values[order[-1]]


def assign_sec_by_seq(events: List[dict], gt: List[dict]) -> Dict[int, List[dict]]:
    """用地面真值的 seq 区间把事件映射到秒。"""
    bounds = [(r["seq_first"], r["seq_last"], r["sec"]) for r in gt]
    out: Dict[int, List[dict]] = {r["sec"]: [] for r in gt}
    idx = 0
    for e in events:
        while idx < len(bounds) and e["seq"] > bounds[idx][1]:
            idx += 1
        if idx < len(bounds) and bounds[idx][0] <= e["seq"] <= bounds[idx][1]:
            out[bounds[idx][2]].append(e)
    return out


def analyze_strategy(name: str, state_dir: str, gt: List[dict],
                     bucket_rates_lookup) -> dict:
    events = load_sink_events(state_dir)
    metrics = load_jsonl(os.path.join(state_dir, "metrics.jsonl"))
    per_sec = assign_sec_by_seq(events, gt)

    # 各秒估计值（逆概率加权：权重 = 1/该桶当时的采样率）
    rows = []
    for r in gt:
        sec = r["sec"]
        samp = per_sec.get(sec, [])
        if samp:
            lats = [e["lat_ms"] for e in samp]
            weights = []
            for e in samp:
                b = bucket_of(e["lat_ms"])
                rate = bucket_rates_lookup(name, sec, b)
                weights.append(1.0 / max(rate, 1e-6))
            est_p99 = weighted_quantile(lats, weights, 0.99)
            est_max = max(lats)
            est_mean = sum(l * w for l, w in zip(lats, weights)) / sum(weights)
        else:
            est_p99 = est_max = est_mean = float("nan")
        rows.append({
            "sec": sec,
            "phase": r["phase"],
            "load": r["load"],
            "gt_count": r["count"],
            "gt_p99": r["p99"],
            "gt_max": r["max"],
            "gt_mean": r["mean"],
            "sampled": len(samp),
            "est_p99": est_p99,
            "est_max": est_max,
            "est_mean": est_mean,
            "p99_err_pct": 100.0 * (est_p99 - r["p99"]) / r["p99"]
            if not math.isnan(est_p99) else float("nan"),
            "max_err_pct": 100.0 * (est_max - r["max"]) / r["max"]
            if not math.isnan(est_max) else float("nan"),
        })

    # 峰值秒：地面真值 p99 最高的一秒
    peak = max(gt, key=lambda r: r["p99"])
    peak_row = next(x for x in rows if x["sec"] == peak["sec"])

    # 分桶保留率
    gt_buckets = [0] * len(BUCKET_NAMES)
    kept_buckets = [0] * len(BUCKET_NAMES)
    gt_by_sec_bucket = {r["sec"]: r["buckets"] for r in gt}
    for r in gt:
        for b, c in enumerate(r["buckets"]):
            gt_buckets[b] += c
    for e in events:
        kept_buckets[bucket_of(e["lat_ms"])] += 1

    # 补传统计
    backfill_total = sum(m.get("backfill_window", 0) for m in metrics)
    backfill_secs = [m["sec"] for m in metrics if m.get("backfill_window", 0) > 0]
    overflow = max((m.get("overflow_total", 0) for m in metrics), default=0)
    restarts = max((m.get("restarts", 1) for m in metrics), default=1)

    # 采样比例时间线（进程内秒序 -> 用时间戳；这里直接返回进程内序列供出图对齐）
    # metrics 的进程内秒序在重启后归零，用墙钟时间对齐到实验秒
    t_origin = gt[0]["ts"]
    rate_timeline = [{
        "sec": m["sec"],
        "exp_sec": round(m["ts"] - t_origin),
        "ts": m["ts"],
        "load": m["load"],
        "effective_rate": m["effective_rate"],
        "buffer_cap": m["buffer_cap"],
        "buffer_used": m["buffer_used"],
        "bucket_rates": m.get("bucket_rates"),
        "backfill_window": m.get("backfill_window", 0),
        "restarts": m.get("restarts", 1),
        "sink_written": m.get("sink_written", 0),
        "sink_backfill": m.get("sink_backfill", 0),
    } for m in metrics if 0 <= round(m["ts"] - t_origin) < len(gt)]

    total_gt = sum(r["count"] for r in gt)
    return {
        "name": name,
        "total_written": len(events),
        "write_ratio_pct": round(100.0 * len(events) / total_gt, 3),
        "unique_seqs": len({e["seq"] for e in events}),
        "duplicates": len(events) - len({e["seq"] for e in events}),
        "peak_sec": peak_row,
        "p99_mape_pct": round(
            sum(abs(x["p99_err_pct"]) for x in rows if not math.isnan(x["p99_err_pct"]))
            / sum(1 for x in rows if not math.isnan(x["p99_err_pct"])), 3),
        "max_mape_pct": round(
            sum(abs(x["max_err_pct"]) for x in rows if not math.isnan(x["max_err_pct"]))
            / sum(1 for x in rows if not math.isnan(x["max_err_pct"])), 3),
        "bucket_retention": [
            {
                "bucket": BUCKET_NAMES[b],
                "gt": gt_buckets[b],
                "kept": kept_buckets[b],
                "retention_pct": round(100.0 * kept_buckets[b] / gt_buckets[b], 2)
                if gt_buckets[b] else None,
            }
            for b in range(len(BUCKET_NAMES))
        ],
        "backfill": {
            "events": backfill_total,
            "pct_of_written": round(100.0 * backfill_total / max(len(events), 1), 2),
            "catchup_windows": len(backfill_secs),
        },
        "overflow_dropped": overflow,
        "restarts": restarts,
        "per_sec": rows,
        "rate_timeline": rate_timeline,
    }


def run_analysis(run_dir: str, fixed_rate: float = 0.1) -> dict:
    gt = load_jsonl(os.path.join(run_dir, "ground_truth.jsonl"))

    # 尾延迟分桶策略的桶采样率是负载的确定性函数（见 TailBucketSampler.adapt），
    # 直接按每秒地面真值负载重建，避免进程重启后 metrics 秒序归零的对齐问题。
    probe = TailBucketSampler()

    def bucket_rates_lookup(strategy: str, sec: int, b: int) -> float:
        if strategy == "fixed":
            return fixed_rate
        probe.adapt(gt[min(sec, len(gt) - 1)]["load"])
        return probe.rates[b]

    result = {
        "run_dir": run_dir,
        "ground_truth_total": sum(r["count"] for r in gt),
        "duration_sec": gt[-1]["sec"] + 1,
        "strategies": {
            "fixed": analyze_strategy("fixed", os.path.join(run_dir, "fixed"),
                                      gt, bucket_rates_lookup),
            "tailbucket": analyze_strategy("tailbucket", os.path.join(run_dir, "tailbucket"),
                                           gt, bucket_rates_lookup),
        },
        "ground_truth": gt,
    }
    with open(os.path.join(run_dir, "analysis.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    return result


def print_summary(result: dict) -> None:
    print(f"\n实验时长 {result['duration_sec']}s，地面真值事件 {result['ground_truth_total']} 个\n")
    head = f"{'指标':<22}{'固定比例采样':>18}{'尾延迟分桶':>18}"
    print(head)
    print("-" * len(head))
    a, b = result["strategies"]["fixed"], result["strategies"]["tailbucket"]

    def row(label, va, vb):
        print(f"{label:<22}{va:>18}{vb:>18}")

    row("写入事件数", a["total_written"], b["total_written"])
    row("写入占比(%)", a["write_ratio_pct"], b["write_ratio_pct"])
    row("重复写入数", a["duplicates"], b["duplicates"])
    row("p99 平均绝对误差(%)", a["p99_mape_pct"], b["p99_mape_pct"])
    row("max 平均绝对误差(%)", a["max_mape_pct"], b["max_mape_pct"])
    pk_a, pk_b = a["peak_sec"], b["peak_sec"]
    row(f"峰值秒(sec={pk_a['sec']})p99误差%",
        round(pk_a["p99_err_pct"], 2), round(pk_b["p99_err_pct"], 2))
    row("峰值秒 max 误差%",
        round(pk_a["max_err_pct"], 2), round(pk_b["max_err_pct"], 2))
    row("补传事件数", a["backfill"]["events"], b["backfill"]["events"])
    row("补传占写入(%)", a["backfill"]["pct_of_written"], b["backfill"]["pct_of_written"])
    row("补传追赶窗口数", a["backfill"]["catchup_windows"], b["backfill"]["catchup_windows"])
    row("缓冲溢出丢弃", a["overflow_dropped"], b["overflow_dropped"])
    print("\n各延迟桶保留率(%)：")
    print(f"{'桶':<12}{'地面真值':>10}{'固定保留%':>12}{'尾分桶保留%':>14}")
    for ra, rb in zip(a["bucket_retention"], b["bucket_retention"]):
        fa = ra["retention_pct"] if ra["retention_pct"] is not None else "-"
        fb = rb["retention_pct"] if rb["retention_pct"] is not None else "-"
        print(f"{ra['bucket']:<12}{ra['gt']:>10}{str(fa):>12}{str(fb):>14}")


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--run", default="data/run")
    ap.add_argument("--fixed-rate", type=float, default=0.1)
    args = ap.parse_args()
    print_summary(run_analysis(args.run, args.fixed_rate))
