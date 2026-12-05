"""崩溃恢复集成测试：真实子进程 + SIGKILL。

在单次服务运行的高负载期反复 SIGKILL 采集进程，直到命中
"已 fsync 进 WAL 但尚未提交"的窗口，然后重启验证：
1. 重启重放未确认段，sink 全量 seq 唯一（同一批不写两遍）
2. 批次数据与去重清单完全一致
3. 崩溃现场的未确认 seq 最终都恰好写入一次
4. WAL 最终无未确认残留
"""

import glob
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def wait_health(url, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            urllib.request.urlopen(url + "/health", timeout=1).read()
            return True
        except Exception:
            time.sleep(0.2)
    return False


def start_service(work, duration):
    log = open(os.path.join(work, "svc.log"), "w")
    svc = subprocess.Popen(
        [sys.executable, "-m", "diag_sampler.service", "--out", work,
         "--port", "0", "--duration", str(duration)],
        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    port_file = os.path.join(work, "service.port")
    for _ in range(60):
        if os.path.exists(port_file):
            return svc, f"http://127.0.0.1:{open(port_file).read().strip()}"
        time.sleep(0.1)
    raise RuntimeError("服务未就绪")


def start_collector(url, state, log_path):
    log = open(log_path, "a", encoding="utf-8")
    # 模拟慢下游：sink 每批写入前阻塞 2s，使"WAL 已 fsync、sink 未提交"
    # 的窗口足够宽，SIGKILL 能稳定命中（生产默认无延迟）
    env = dict(os.environ, DIAG_SINK_DELAY_SEC="2.0")
    return subprocess.Popen(
        [sys.executable, "-m", "diag_sampler.collector_proc", "--url", url,
         "--strategy", "tailbucket", "--state-dir", state],
        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, env=env)


def uncommitted_in_wal(state):
    seg = os.path.join(state, "wal", "wal.segment")
    cur = os.path.join(state, "wal", "commit_cursor.json")
    upto = json.load(open(cur))["committed_upto"] if os.path.exists(cur) else -1
    if not os.path.exists(seg):
        return []
    return [json.loads(line) for line in open(seg).read().splitlines()
            if json.loads(line)["seq"] > upto]


def main():
    work = tempfile.mkdtemp(prefix="crash-final-")
    state = os.path.join(work, "tailbucket")
    log_path = os.path.join(work, "collector.log")
    svc, url = start_service(work, 30)
    assert wait_health(url)

    proc = start_collector(url, state, log_path)
    t0 = time.time()
    # 高负载期（15s 起）反复崩溃直到命中"WAL 已 fsync、sink 未提交"窗口：
    # 慢下游（2s 延迟）把该窗口拉宽；未命中则重启再试
    pending_before = []
    next_kill = 16.5
    while time.time() - t0 < 24.0:
        if time.time() - t0 >= next_kill:
            if proc.poll() is None:
                os.kill(proc.pid, signal.SIGKILL)
                proc.wait()
            pending_before = uncommitted_in_wal(state)
            if pending_before:
                break
            proc = start_collector(url, state, log_path)
            next_kill = (time.time() - t0) + 1.5
        time.sleep(0.05)
    assert pending_before, "崩溃现场应含已 fsync 未提交的 WAL 记录"
    print(f"崩溃现场：{len(pending_before)} 条已 fsync 未提交 "
          f"(seq {pending_before[0]['seq']}..{pending_before[-1]['seq']})")

    # 重启采集进程，运行到服务自然结束
    proc = start_collector(url, state, log_path)
    while svc.poll() is None:
        time.sleep(0.5)
    if proc.poll() is None:
        proc.terminate()
        proc.wait(timeout=5)
    svc.wait(timeout=10)

    # 断言 1：sink 无重复 seq
    manifest = set(json.load(open(os.path.join(
        state, "sink", "committed", "manifest.json")))["committed_seqs"])
    seqs = []
    for p in glob.glob(os.path.join(state, "sink", "batches", "*.json")):
        seqs.extend(e["seq"] for e in json.load(open(p))["events"])
    assert len(seqs) == len(set(seqs)), "批次间存在重复写入"
    assert set(seqs) == manifest, "批次数据与去重清单不一致"

    # 断言 2：崩溃现场的未确认 seq 全部恰好出现一次
    pset = {e["seq"] for e in pending_before}
    assert pset <= manifest, "未确认段中有事件丢失，未被重放写入"

    # 断言 3：WAL 最终无未确认残留
    assert uncommitted_in_wal(state) == [], "WAL 残留未确认记录"

    print(f"PASS 崩溃恢复集成测试：唯一写入 {len(seqs)} 条，零重复，"
          f"其中崩溃现场 {len(pset)} 条经重放恰好写入一次")
    print("工作目录(可检查):", work)


if __name__ == "__main__":
    main()
