"""无第三方依赖的单元测试：python -m tests.test_core。

覆盖：
1. 采样确定性（同 seq 重放判定一致）与尾桶高保留率
2. 缓冲溢出时优先丢低延迟桶、保住稀有高延迟样本
3. WAL + sink 的崩溃恢复：同一批事件不会写两遍
4. 负载升高时采样率与缓冲上限的自适应方向
"""

import os
import shutil
import tempfile

from diag_sampler.core import (
    BUCKET_NAMES,
    DedupSink,
    FixedRateSampler,
    LoadController,
    TailBucketSampler,
    TailProtectingBuffer,
    WalLog,
    bucket_of,
)


def evt(seq, lat):
    return {"seq": seq, "ts": 0.0, "lat_ms": lat, "phase": 0, "load": 1.0}


def test_determinism_and_tail_retention():
    s1, s2 = TailBucketSampler(), TailBucketSampler()
    events = [evt(i, 3.0 if i % 20 else 300.0) for i in range(2000)]
    a1 = [s1.accept(e) for e in events]
    a2 = [s2.accept(e) for e in events]
    assert a1 == a2, "相同事件流的采样结果必须确定可复现"

    # 固定比例采样同样确定性
    f1, f2 = FixedRateSampler(0.1), FixedRateSampler(0.1)
    assert [f1.accept(e) for e in events] == [f2.accept(e) for e in events]

    # 尾桶（>250ms）在低负载下应 100% 保留；head 桶按比例保留
    tail_idx = len(BUCKET_NAMES) - 1
    n_tail = sum(1 for e in events if bucket_of(e["lat_ms"]) == tail_idx)
    assert s1.bucket_kept[tail_idx] == n_tail and n_tail > 0, \
        "稀有高延迟样本必须全部保留"
    print("PASS test_determinism_and_tail_retention")


def test_buffer_eviction_protects_tail():
    buf = TailProtectingBuffer(cap=100)
    for i in range(95):  # 95 个低延迟
        buf.add(evt(i, 3.0))
    for i in range(95, 105):  # 10 个高延迟 -> 总 105，触发淘汰
        buf.add(evt(i, 300.0))
    assert len(buf) == 100
    assert buf.overflow_dropped == 5
    remaining = buf.drain()
    assert all(e["lat_ms"] == 300.0 for e in remaining if e["seq"] >= 95), \
        "溢出淘汰不得牺牲高延迟样本"
    assert sum(1 for e in remaining if e["lat_ms"] == 300.0) == 10
    print("PASS test_buffer_eviction_protects_tail")


def test_wal_crash_recovery_no_duplicates():
    d = tempfile.mkdtemp()
    try:
        wal = WalLog(os.path.join(d, "wal"))
        sink = DedupSink(os.path.join(d, "sink"))
        batch1 = [evt(i, 5.0 + i) for i in range(50)]
        batch2 = [evt(i, 10.0 + i) for i in range(50, 120)]

        # 第一批完整提交
        wal.append(batch1)
        n1 = sink.write_batch(batch1)
        wal.write_commit_cursor(sink.max_committed_seq())
        wal.compact(sink.committed_seqs)
        assert n1 == 50

        # 第二批：已 fsync 进 WAL，但在 sink 提交前"崩溃"（不写游标/不压缩）
        wal.append(batch2)
        del wal, sink

        # 重启恢复：重放未确认段
        wal2 = WalLog(os.path.join(d, "wal"))
        sink2 = DedupSink(os.path.join(d, "sink"))
        upto, pending, committed = wal2.load_recovery()
        assert upto == 49
        assert [e["seq"] for e in pending] == list(range(50, 120))
        n2 = sink2.write_batch(pending)  # 重放写入
        assert n2 == 70
        # 再写一次同样的数据：必须全部去重
        n3 = sink2.write_batch(pending)
        assert n3 == 0, "同一批事件不得写第二遍"
        # 累计统计已持久化：新实例恢复历史 50 条 + 本次 70 条
        assert sink2.total_written == 120
        assert len(sink2.committed_seqs) == 120  # 去重清单含历史 50 条
        wal2.write_commit_cursor(sink2.max_committed_seq())
        wal2.compact(sink2.committed_seqs)
        upto2, pending2, _ = wal2.load_recovery()
        assert upto2 == 119 and pending2 == [], "全部提交后 WAL 不得残留未确认记录"
        wal2.close()
        print("PASS test_wal_crash_recovery_no_duplicates")
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_adaptive_load_controller():
    s = TailBucketSampler()
    ctl = LoadController()
    cap_low = ctl.update(0.1, s)
    rate_low = s.effective_rate if s.seen else None
    head_rate_low = s.rates[0]
    cap_high = ctl.update(1.0, s)
    head_rate_high = s.rates[0]
    tail_rate_high = s.rates[-1]
    assert cap_high > cap_low, "负载升高缓冲上限必须上调"
    assert head_rate_high < head_rate_low, "负载升高 head 桶采样率必须下调"
    assert tail_rate_high >= 0.9, "高负载下稀有尾桶保留率不得低于 0.9"
    print("PASS test_adaptive_load_controller")


if __name__ == "__main__":
    test_determinism_and_tail_retention()
    test_buffer_eviction_protects_tail()
    test_wal_crash_recovery_no_duplicates()
    test_adaptive_load_controller()
    print("\n全部单元测试通过")
