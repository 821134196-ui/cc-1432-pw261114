"""本地诊断服务：按负载曲线产生确定性延迟事件。

- 事件延迟完全由全局随机数流（固定种子）按序号顺序生成，
  因此同一场景可复现，重放同一 seq 得到完全相同的延迟。
- 内存环形缓冲保留事件，采集进程断连/重启后可按 seq 补传。
- 每秒把地面真值（真实计数、分位数、分桶计数）落盘，供误差评估。
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from diag_sampler.core import bucket_of

# ---------------------------------------------------------------------------
# 负载曲线：(开始秒, 结束秒, 每秒事件数, 负载级别, 尾延迟概率, 延迟分布参数)
# 延迟 = lognormal 基座 + 偶发尾延迟叠加；负载越高尾延迟越常见。
# ---------------------------------------------------------------------------
PHASES = [
    # start, end, rate/s, load,  tail_prob, mu,   sigma, tail_mu, tail_sigma
    (0, 15, 100, 0.10, 0.002, math.log(3.0), 0.45, math.log(120), 0.5),
    (15, 30, 800, 1.00, 0.050, math.log(4.5), 0.55, math.log(160), 0.55),
    (30, 45, 300, 0.35, 0.010, math.log(3.5), 0.50, math.log(140), 0.5),
    (45, 60, 700, 0.90, 0.040, math.log(4.2), 0.55, math.log(150), 0.55),
]
RING_CAP = 120_000  # 覆盖整场实验的全量事件


def phase_at(elapsed: float):
    for p in PHASES:
        if p[0] <= elapsed < p[1]:
            return p
    return PHASES[-1]


class EventEngine:
    """确定性事件生成器 + 环形缓冲 + 地面真值统计。"""

    def __init__(self, out_dir: str, seed: int = 42):
        self.rng = random.Random(seed)
        self.ring: deque = deque(maxlen=RING_CAP)
        self.lock = threading.Lock()
        self.next_seq = 0
        self.start_wall = time.time()
        self.start_mono = time.monotonic()
        self.gt_path = os.path.join(out_dir, "ground_truth.jsonl")
        self.gt_records: list = []
        self._gt_fh = open(self.gt_path, "w", encoding="utf-8")
        self.stop = threading.Event()
        # 每秒内的延迟缓存，用于秒级地面真值
        self._sec_lat: list = []
        self._sec_buckets = [0] * 7
        self._sec_first_seq = 0

    # -- 单个事件的确定性延迟 ------------------------------------------------
    def _gen_latency(self, p) -> float:
        lat = self.rng.lognormvariate(p[5], p[6])
        if self.rng.random() < p[4]:  # 稀有尾延迟
            lat += self.rng.lognormvariate(p[7], p[8])
        return max(0.2, lat)

    def _run(self):
        """主生成循环：按当前相位的速率均匀产生事件，每秒结算地面真值。"""
        last_second = -1
        pending = 0.0
        while not self.stop.is_set():
            elapsed = time.monotonic() - self.start_mono
            if elapsed >= PHASES[-1][1]:
                self._flush_second(int(elapsed))
                break
            sec = int(elapsed)
            if sec != last_second and last_second >= 0:
                self._flush_second(last_second)
                self._sec_lat = []
                self._sec_buckets = [0] * 7
                self._sec_first_seq = self.next_seq
            last_second = sec
            p = phase_at(elapsed)
            # 按速率补发本 10ms 时隙的事件
            slot_events = p[2] / 100.0
            pending += slot_events
            n = int(pending)
            pending -= n
            for _ in range(n):
                lat = self._gen_latency(p)
                evt = {
                    "seq": self.next_seq,
                    "ts": time.time(),
                    "lat_ms": round(lat, 4),
                    "phase": sec // 15,
                    "load": p[3],
                }
                with self.lock:
                    self.ring.append(evt)
                    self.next_seq += 1
                self._sec_lat.append(lat)
                self._sec_buckets[bucket_of(lat)] += 1
            time.sleep(0.01)
        self._gt_fh.flush()
        os.fsync(self._gt_fh.fileno())

    def _flush_second(self, sec: int) -> None:
        if not self._sec_lat:
            return
        s = sorted(self._sec_lat)

        def q(qv):
            idx = min(len(s) - 1, int(qv * len(s)))
            return round(s[idx], 4)

        rec = {
            "sec": sec,
            "ts": round(self.start_wall + sec, 4),
            "phase": phase_at(sec)[0] // 15,
            "load": phase_at(sec)[3],
            "count": len(s),
            "mean": round(sum(s) / len(s), 4),
            "p50": q(0.50),
            "p90": q(0.90),
            "p99": q(0.99),
            "max": round(s[-1], 4),
            "buckets": list(self._sec_buckets),
            "seq_first": self._sec_first_seq,
            "seq_last": self.next_seq - 1,
        }
        self.gt_records.append(rec)
        self._gt_fh.write(json.dumps(rec) + "\n")
        self._gt_fh.flush()

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def stream_since(self, seq: int) -> list:
        with self.lock:
            return [e for e in self.ring if e["seq"] > seq]

    def latest(self) -> dict:
        with self.lock:
            return {
                "next_seq": self.next_seq,
                "elapsed": time.monotonic() - self.start_mono,
                "wall_now": time.time(),
            }

    def close(self):
        self.stop.set()
        time.sleep(0.05)
        self._gt_fh.close()


def make_handler(engine: EventEngine):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):  # 静音访问日志
            pass

        def _send(self, code, obj):
            body = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            u = urlparse(self.path)
            if u.path == "/health":
                self._send(200, {"ok": True})
            elif u.path == "/latest":
                self._send(200, engine.latest())
            elif u.path == "/stats":
                self._send(200, {"records": engine.gt_records})
            elif u.path == "/stream":
                qs = parse_qs(u.query)
                since = int(qs.get("since", ["-1"])[0])
                self._send(200, {"events": engine.stream_since(since)})
            else:
                self._send(404, {"error": "not found"})

    return Handler


class ReusableHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/run")
    ap.add_argument("--port", type=int, default=18080)
    ap.add_argument("--duration", type=int, default=60)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    engine = EventEngine(args.out)
    engine.start()
    srv = ReusableHTTPServer(("127.0.0.1", args.port), make_handler(engine))
    port = srv.server_address[1]
    with open(os.path.join(args.out, "service.port"), "w") as f:
        f.write(str(port))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    print(f"service on http://127.0.0.1:{port} (duration {args.duration}s)", flush=True)
    try:
        while time.monotonic() - engine.start_mono < args.duration + 1:
            time.sleep(0.2)
    finally:
        srv.shutdown()
        srv.server_close()
        engine.close()
        print("service stopped", flush=True)


if __name__ == "__main__":
    main()
