"""核心组件：采样器、自适应负载控制、WAL 日志、去重 sink。

两种策略共用同一套缓冲/WAL/sink，保证对比公平：
- FixedRateSampler  : 固定比例采样（基准方案）
- TailBucketSampler : 按尾延迟分桶，稀有尾桶高比例保留；并随负载调整采样比例与缓冲上限

所有采样决策只依赖事件序号 seq（确定性），因此进程重启后重放同一批事件，
取舍结果完全一致，配合 WAL 去重做到"同一批不会写两遍"。
"""

from __future__ import annotations

import json
import os
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, List, Optional

# ---------------------------------------------------------------------------
# 延迟分桶：桶边界（毫秒，左开右闭）。尾桶覆盖稀有高延迟样本。
# ---------------------------------------------------------------------------
BUCKET_BOUNDS_MS = [5.0, 10.0, 25.0, 50.0, 100.0, 250.0]
BUCKET_NAMES = [
    "<5ms",
    "5-10ms",
    "10-25ms",
    "25-50ms",
    "50-100ms",
    "100-250ms",
    ">250ms",
]


def bucket_of(lat_ms: float) -> int:
    for i, b in enumerate(BUCKET_BOUNDS_MS):
        if lat_ms <= b:
            return i
    return len(BUCKET_BOUNDS_MS)


# ---------------------------------------------------------------------------
# 采样器
# ---------------------------------------------------------------------------
class FixedRateSampler:
    """固定比例采样。rate 不随负载变化（对照组）。

    确定性哈希采样：同一 seq 在重放时判定结果一致，且事件流上近似均匀。
    """

    NAME = "fixed"

    def __init__(self, rate: float = 0.1):
        if not 0.0 < rate <= 1.0:
            raise ValueError("rate 必须在 (0, 1]")
        self.rate = rate
        self.seen = 0
        self.kept = 0

    def accept(self, evt: dict) -> bool:
        self.seen += 1
        # 确定性哈希：无状态，重启重放结果一致
        h = ((evt["seq"] * 11995408973635179863) & 0xFFFFFFFFFFFFFFFF) / float(1 << 64)
        ok = h < self.rate
        if ok:
            self.kept += 1
        return ok

    def adapt(self, load: float) -> None:  # 固定策略不做自适应
        pass

    @property
    def effective_rate(self) -> float:
        return self.rate


class TailBucketSampler:
    """按尾延迟分桶的自适应采样器。

    - 每个延迟桶有独立的基础采样率：尾桶（稀有高延迟）接近全量保留
    - 负载升高时整体下调采样率（head 桶降得更狠，尾桶保留比例最高）
    - 缓冲上限同样随负载调整（见 LoadController）
    """

    NAME = "tailbucket"

    # 低负载下各桶基础采样率：越靠尾部越稀有，保留比例越高
    BASE_RATES = (0.05, 0.08, 0.15, 0.40, 0.80, 1.00, 1.00)

    def __init__(self):
        self.load = 0.0
        self.rates: List[float] = list(self.BASE_RATES)
        self.seen = 0
        self.kept = 0
        self.bucket_seen = [0] * len(BUCKET_NAMES)
        self.bucket_kept = [0] * len(BUCKET_NAMES)

    def adapt(self, load: float) -> None:
        """load ∈ [0,1]，按负载把基础率整体收缩。

        收缩系数 1 -> 0.25；尾桶（rate=1.0 的稀有桶）设置下限 0.9，
        确保流量突增时稀有高延迟样本仍被保留。
        """
        self.load = max(0.0, min(1.0, load))
        scale = 1.0 - 0.75 * self.load
        new_rates = []
        for b, base in enumerate(self.BASE_RATES):
            r = base * scale
            if base >= 1.0:  # 稀有尾桶保留下限
                r = max(r, 0.9)
            new_rates.append(min(1.0, r))
        self.rates = new_rates

    def accept(self, evt: dict) -> bool:
        self.seen += 1
        b = bucket_of(evt["lat_ms"])
        self.bucket_seen[b] += 1
        h = ((evt["seq"] * 11995408973635179863) & 0xFFFFFFFFFFFFFFFF) / float(1 << 64)
        ok = h < self.rates[b]
        if ok:
            self.kept += 1
            self.bucket_kept[b] += 1
        return ok

    @property
    def effective_rate(self) -> float:
        return self.kept / self.seen if self.seen else 0.0


# ---------------------------------------------------------------------------
# 负载控制器：按负载调整采样比例与缓冲上限
# ---------------------------------------------------------------------------
@dataclass
class LoadController:
    """根据观测负载（0..1）同时调节采样率和缓冲容量上限。"""

    base_buffer_cap: int = 2000
    max_buffer_cap: int = 8000
    min_buffer_cap: int = 500
    current_load: float = 0.0
    current_cap: int = 2000

    def update(self, load: float, sampler) -> int:
        self.current_load = max(0.0, min(1.0, load))
        sampler.adapt(self.current_load)
        # 负载越高缓冲越大（削峰、给补传留空间），夹在 [min, max]
        cap = int(
            self.base_buffer_cap
            + (self.max_buffer_cap - self.base_buffer_cap) * self.current_load
        )
        self.current_cap = max(self.min_buffer_cap, min(self.max_buffer_cap, cap))
        return self.current_cap


# ---------------------------------------------------------------------------
# 有界缓冲：满时优先丢弃低延迟桶，保留稀有高延迟样本
# ---------------------------------------------------------------------------
class TailProtectingBuffer:
    """按桶分队列的有界缓冲。

    溢出淘汰顺序：从最低延迟桶（bucket 0）开始挤掉最老样本，
    从而在流量突增、缓冲触顶时保住稀有高延迟样本。
    """

    def __init__(self, cap: int):
        self._buckets: List[Deque[dict]] = [deque() for _ in BUCKET_NAMES]
        self._cap = cap
        self.overflow_dropped = 0

    @property
    def cap(self) -> int:
        return self._cap

    def set_cap(self, cap: int) -> None:
        self._cap = cap
        self._enforce_cap()

    def __len__(self) -> int:
        return sum(len(q) for q in self._buckets)

    def add(self, evt: dict) -> None:
        self._buckets[bucket_of(evt["lat_ms"])].append(evt)
        self._enforce_cap()

    def _enforce_cap(self) -> None:
        while len(self) > self._cap:
            for q in self._buckets:  # 从最低延迟桶开始丢
                if q:
                    q.popleft()
                    self.overflow_dropped += 1
                    break

    def drain(self) -> List[dict]:
        out: List[dict] = []
        for q in self._buckets:
            out.extend(q)
            q.clear()
        out.sort(key=lambda e: e["seq"])
        return out


# ---------------------------------------------------------------------------
# WAL 日志：fsync 落盘，崩溃后重放未确认段；去重由 seq 集合保证
# ---------------------------------------------------------------------------
class WalLog:
    """只追加 WAL + 游标文件。

    生命周期：
      1. fetch 到的事件先 append 进当前段（fsync）——崩溃也不丢
      2. sink 成功写入后 commit(seq)，更新 commit 游标（原子 rename）
      3. 段内全部 seq 已提交即可压缩删除
    重启恢复：load_recovery() 返回 (最大已提交seq, 未提交事件列表, 已提交seq集合)
    """

    def __init__(self, dirpath: str):
        self.dirpath = dirpath
        os.makedirs(dirpath, exist_ok=True)
        self._lock = threading.Lock()
        self._seg_path = os.path.join(dirpath, "wal.segment")
        self._cursor_path = os.path.join(dirpath, "commit_cursor.json")
        self._fetch_cursor_path = os.path.join(dirpath, "fetch_cursor.json")
        self._fh = open(self._seg_path, "a", encoding="utf-8")

    # -- fetch 游标：每次成功拉取后落盘，崩溃时停在旧位置 --------------------
    def write_fetch_cursor(self, seq: int) -> None:
        tmp = self._fetch_cursor_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"fetch_upto": seq}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._fetch_cursor_path)

    def read_fetch_cursor(self) -> int:
        try:
            with open(self._fetch_cursor_path, encoding="utf-8") as f:
                return int(json.load(f)["fetch_upto"])
        except (FileNotFoundError, json.JSONDecodeError, KeyError):
            return -1

    # -- 游标 ---------------------------------------------------------------
    def write_commit_cursor(self, seq: int) -> None:
        tmp = self._cursor_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"committed_upto": seq}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._cursor_path)

    def read_commit_cursor(self) -> int:
        try:
            with open(self._cursor_path, encoding="utf-8") as f:
                return int(json.load(f)["committed_upto"])
        except (FileNotFoundError, json.JSONDecodeError, KeyError):
            return -1

    # -- 追加/压缩 ----------------------------------------------------------
    def append(self, evts: List[dict]) -> None:
        with self._lock:
            for e in evts:
                self._fh.write(json.dumps(e, separators=(",", ":")) + "\n")
            self._fh.flush()
            os.fsync(self._fh.fileno())

    def _read_segment_raw(self) -> List[dict]:
        out = []
        try:
            with open(self._seg_path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        out.append(json.loads(line))
        except FileNotFoundError:
            pass
        return out

    def compact(self, committed: set) -> None:
        """删除已提交记录（段内全部提交则直接删段）。"""
        with self._lock:
            remaining = [e for e in self._read_segment_raw() if e["seq"] not in committed]
            self._fh.close()
            if remaining:
                tmp = self._seg_path + ".tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    for e in remaining:
                        f.write(json.dumps(e, separators=(",", ":")) + "\n")
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, self._seg_path)
            else:
                if os.path.exists(self._seg_path):
                    os.remove(self._seg_path)
            self._fh = open(self._seg_path, "a", encoding="utf-8")

    def load_recovery(self):
        """返回 (committed_upto, 未提交事件列表, 已提交 seq 集合)。"""
        committed_upto = self.read_commit_cursor()
        committed: set = set()
        pending: List[dict] = []
        for e in self._read_segment_raw():
            if e["seq"] <= committed_upto:
                committed.add(e["seq"])
            else:
                pending.append(e)
        pending.sort(key=lambda e: e["seq"])
        return committed_upto, pending, committed

    def close(self) -> None:
        with self._lock:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()


# ---------------------------------------------------------------------------
# 去重 sink：模拟下游写入；按 seq 去重，同一批不会写两遍
# ---------------------------------------------------------------------------
class DedupSink:
    """下游写入端。

    - 每个批次先写 batches/batch-N.json（原子 rename），再把 seq 并入
      committed/manifest.json（去重集合），最后推进 WAL 提交游标。
    - 任何一步崩溃，重启后靠 seq 集合去重：已写入的不会重复写。
    """

    def __init__(self, dirpath: str):
        self.dirpath = dirpath
        self.batches_dir = os.path.join(dirpath, "batches")
        self.committed_dir = os.path.join(dirpath, "committed")
        self.manifest_path = os.path.join(self.committed_dir, "manifest.json")
        os.makedirs(self.batches_dir, exist_ok=True)
        os.makedirs(self.committed_dir, exist_ok=True)
        self._lock = threading.Lock()
        self._committed: set = self._load_manifest()
        self._batch_seq = self._next_batch_seq()
        # 累计统计持久化，进程重启后从磁盘恢复（累计写入/补传不回零）
        stats_path = os.path.join(dirpath, "sink_stats.json")
        try:
            with open(stats_path, encoding="utf-8") as f:
                stats = json.load(f)
            self.total_written = stats.get("total_written", 0)
            self.backfill_written = stats.get("backfill_written", 0)
        except (FileNotFoundError, json.JSONDecodeError):
            self.total_written = 0
            self.backfill_written = 0
        self._stats_path = stats_path

    def _load_manifest(self) -> set:
        try:
            with open(self.manifest_path, encoding="utf-8") as f:
                return set(json.load(f).get("committed_seqs", []))
        except (FileNotFoundError, json.JSONDecodeError):
            return set()

    def _next_batch_seq(self) -> int:
        n = 0
        for name in os.listdir(self.batches_dir):
            if name.startswith("batch-") and name.endswith(".json"):
                try:
                    n = max(n, int(name[6:-5]) + 1)
                except ValueError:
                    pass
        return n

    @property
    def committed_seqs(self) -> set:
        return set(self._committed)

    def write_batch(self, evts: List[dict]) -> int:
        """写入一批事件，跳过已提交 seq。返回实际写入条数。

        事件可带临时标记 ``_backfill``（采集进程重启后补传的事件），
        落盘前剥离，并累计补传写入量。
        环境变量 ``DIAG_SINK_DELAY_SEC`` 可在写入前注入延迟，
        用于模拟慢下游（崩溃恢复测试借此命中"已 fsync 未提交"窗口）。
        """
        delay = float(os.environ.get("DIAG_SINK_DELAY_SEC", "0") or 0)
        if delay > 0:
            time.sleep(delay)
        with self._lock:
            fresh = [e for e in evts if e["seq"] not in self._committed]
            if not fresh:
                return 0
            n_backfill = sum(1 for e in fresh if e.get("_backfill"))
            clean = [{k: v for k, v in e.items() if k != "_backfill"} for e in fresh]
            # 1. 批次文件原子落盘
            bpath = os.path.join(self.batches_dir, f"batch-{self._batch_seq:06d}.json")
            tmp = bpath + ".tmp"
            payload = {
                "batch": self._batch_seq,
                "backfill_events": n_backfill,
                "count": len(clean),
                "events": clean,
            }
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, bpath)
            self._batch_seq += 1
            # 2. 并入去重清单（原子 rename）
            self._committed.update(e["seq"] for e in fresh)
            self._write_manifest()
            self.total_written += len(fresh)
            self.backfill_written += n_backfill
            self._write_stats()
            return len(fresh)

    def _write_stats(self) -> None:
        tmp = self._stats_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"total_written": self.total_written,
                       "backfill_written": self.backfill_written}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._stats_path)

    def _write_manifest(self) -> None:
        tmp = self.manifest_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"committed_seqs": sorted(self._committed)}, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.manifest_path)

    def max_committed_seq(self) -> int:
        return max(self._committed) if self._committed else -1
