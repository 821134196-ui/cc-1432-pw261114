"""采集进程：拉取服务事件 -> 采样 -> 有界缓冲 -> WAL -> 去重 sink。

可被 SIGKILL 后重启：
- 已在 WAL 但未提交的事件，重启后重放，经 sink 去重不会写第二遍；
- 服务端环形缓冲保留全量事件，按 fetch 游标补传断连期间错过的事件。
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import time
import urllib.request

from diag_sampler.core import (
    BUCKET_NAMES,
    DedupSink,
    FixedRateSampler,
    LoadController,
    TailBucketSampler,
    TailProtectingBuffer,
    WalLog,
)

POLL_INTERVAL = 0.1          # 秒：拉取间隔
FLUSH_INTERVAL = 1.0         # 秒：缓冲 -> WAL -> sink 的刷盘间隔
LOAD_REF_RATE = 800.0        # 负载归一化参考速率（事件/秒）


def http_get(url: str, timeout: float = 5.0):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode())


class Collector:
    def __init__(self, strategy: str, base_url: str, state_dir: str,
                 fixed_rate: float = 0.1, flush_interval: float = FLUSH_INTERVAL):
        self.base_url = base_url
        self.state_dir = state_dir
        self.flush_interval = flush_interval
        os.makedirs(state_dir, exist_ok=True)
        self.wal = WalLog(os.path.join(state_dir, "wal"))
        self.sink = DedupSink(os.path.join(state_dir, "sink"))
        if strategy == "fixed":
            self.sampler = FixedRateSampler(fixed_rate)
        elif strategy == "tailbucket":
            self.sampler = TailBucketSampler()
        else:
            raise ValueError(f"未知策略 {strategy}")
        self.strategy = strategy
        self.controller = LoadController()
        self.buffer = TailProtectingBuffer(self.controller.base_buffer_cap)
        # 每秒快照（采样比例、缓冲占用等），供出图
        self.metrics_path = os.path.join(state_dir, "metrics.jsonl")
        self.metrics_fh = open(self.metrics_path, "a", encoding="utf-8")
        self._stop = False
        self.restarts = 0
        self.recovered_events = 0
        self._recover()

    # -- 恢复：重放 WAL 未确认段，sink 按 seq 去重 ---------------------------
    def _recover(self):
        committed_upto, pending, committed = self.wal.load_recovery()
        # fetch 游标：已提交的最高 seq 与 WAL 中出现过的最高 seq 取大值
        wal_max = max((e["seq"] for e in pending), default=-1)
        self.fetch_cursor = max(committed_upto, wal_max)
        # 补传基线 = 崩溃前已持久化的 fetch 游标；重启后 seq 大于它的都是补传
        self.recovery_baseline = self.wal.read_fetch_cursor()
        if pending:
            # 重放未确认段；已提交的被 sink 丢弃，绝不写第二遍
            self.sink.write_batch(pending)
            self.wal.write_commit_cursor(self.sink.max_committed_seq())
        # 按 sink 完整去重集合压缩：重放后已提交的记录（含 seq 大于旧游标的）
        # 必须一并清除，否则下个刷盘周期会被重复写入
        self.wal.compact(self.sink.committed_seqs)
        # 恢复后立即把 fetch 游标推进到 WAL 覆盖位置
        self.wal.write_fetch_cursor(self.fetch_cursor)
        self.recovered_events = len(pending)
        # 重启计数
        state_file = os.path.join(self.state_dir, "proc_state.json")
        try:
            with open(state_file, encoding="utf-8") as f:
                self.restarts = json.load(f).get("restarts", 0)
        except (FileNotFoundError, json.JSONDecodeError):
            self.restarts = 0
        self.restarts += 1
        with open(state_file + ".tmp", "w", encoding="utf-8") as f:
            json.dump({"restarts": self.restarts}, f)
        os.replace(state_file + ".tmp", state_file)
        print(
            f"[{self.strategy}] 启动(第{self.restarts}次) "
            f"fetch_cursor={self.fetch_cursor} 待重放={len(pending)} "
            f"已提交去重集合={len(committed)}",
            flush=True,
        )

    def stop(self, *a):
        self._stop = True

    # -- 主循环 --------------------------------------------------------------
    def run(self):
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)
        last_flush = time.monotonic()
        # 刷盘间隔带抖动，使崩溃更可能落在两次刷盘之间（产生 WAL 未确认段）
        flush_deadline = last_flush + self.flush_interval * (0.6 + 0.8 * random.random())
        last_metric = time.monotonic()
        window_seen = 0
        window_kept = 0
        window_backfill = 0
        prev_overflow = self.buffer.overflow_dropped
        sec_index = 0

        while not self._stop:
            # 1. 拉取服务事件（含断连期间的补传）
            try:
                data = http_get(f"{self.base_url}/stream?since={self.fetch_cursor}")
            except Exception as e:  # 服务未就绪/瞬时失败：重试，游标不动
                print(f"[{self.strategy}] 拉取失败重试: {e}", flush=True)
                time.sleep(POLL_INTERVAL)
                continue
            events = data["events"]
            if events:
                self.fetch_cursor = events[-1]["seq"]
                self.wal.write_fetch_cursor(self.fetch_cursor)
            # 2. 负载估计 -> 调整采样率与缓冲上限
            load = min(1.0, len(events) / POLL_INTERVAL / LOAD_REF_RATE)
            cap = self.controller.update(load, self.sampler)
            self.buffer.set_cap(cap)
            # 3. 采样入缓冲；补传事件打标记
            for e in events:
                accepted = self.sampler.accept(e)
                window_seen += 1
                if accepted:
                    window_kept += 1
                    if e["seq"] > self.recovery_baseline and self.restarts > 1:
                        # 崩溃后重连补传的事件（仅重启后的第一个运行期）
                        e = dict(e)
                        e["_backfill"] = True
                        window_backfill += 1
                    self.buffer.add(e)
            # 4. 周期刷盘：WAL(fsync) -> sink 去重写 -> 提交游标 -> 压缩
            if time.monotonic() >= flush_deadline:
                batch = self.buffer.drain()
                if batch:
                    self.wal.append(batch)
                    self.sink.write_batch(batch)
                    self.wal.write_commit_cursor(self.sink.max_committed_seq())
                    self.wal.compact(self.sink.committed_seqs)
                last_flush = time.monotonic()
                flush_deadline = last_flush + self.flush_interval * (0.6 + 0.8 * random.random())
            # 5. 每秒一条运行指标
            if time.monotonic() - last_metric >= 1.0:
                self._write_metric(
                    sec_index, load, window_seen, window_kept, window_backfill,
                    self.buffer.overflow_dropped - prev_overflow,
                )
                sec_index += 1
                window_seen = 0
                window_kept = 0
                window_backfill = 0
                prev_overflow = self.buffer.overflow_dropped
                last_metric = time.monotonic()
            time.sleep(POLL_INTERVAL)

        # 优雅退出前刷尽
        batch = self.buffer.drain()
        if batch:
            self.wal.append(batch)
            self.sink.write_batch(batch)
            self.wal.write_commit_cursor(self.sink.max_committed_seq())
            self.wal.compact(self.sink.committed_seqs)
        self.wal.close()
        self.metrics_fh.close()
        print(
            f"[{self.strategy}] 停止: 写入={self.sink.total_written} "
            f"补传={self.sink.backfill_written} 缓冲溢出丢弃={self.buffer.overflow_dropped}",
            flush=True,
        )

    def _write_metric(self, sec, load, seen, kept_window, backfill, overflow):
        rates = self.sampler.rates if isinstance(self.sampler, TailBucketSampler) else None
        rec = {
            "sec": sec,
            "ts": round(time.time(), 3),
            "load": round(load, 4),
            "buffer_cap": self.buffer.cap,
            "buffer_used": len(self.buffer),
            "seen_cum": self.sampler.seen,
            "kept_cum": self.sampler.kept,
            "seen_window": seen,
            "kept_window": kept_window,
            "backfill_window": backfill,
            "overflow_window": overflow,
            "overflow_total": self.buffer.overflow_dropped,
            "effective_rate": round(self.sampler.effective_rate, 6),
            "bucket_rates": [round(r, 4) for r in rates] if rates else None,
            "bucket_seen": list(self.sampler.bucket_seen)
            if isinstance(self.sampler, TailBucketSampler) else None,
            "bucket_kept": list(self.sampler.bucket_kept)
            if isinstance(self.sampler, TailBucketSampler) else None,
            "sink_written": self.sink.total_written,
            "sink_backfill": self.sink.backfill_written,
            "restarts": self.restarts,
        }
        self.metrics_fh.write(json.dumps(rec) + "\n")
        self.metrics_fh.flush()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--strategy", required=True, choices=["fixed", "tailbucket"])
    ap.add_argument("--url", default="http://127.0.0.1:18080")
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--fixed-rate", type=float, default=0.1)
    ap.add_argument("--flush-interval", type=float, default=FLUSH_INTERVAL,
                    help="缓冲刷盘间隔秒数（测试可调大以制造稳定的未确认窗口）")
    args = ap.parse_args()
    Collector(args.strategy, args.url, args.state_dir, args.fixed_rate,
              args.flush_interval).run()


if __name__ == "__main__":
    main()
