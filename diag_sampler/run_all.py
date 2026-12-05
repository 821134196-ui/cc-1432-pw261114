"""实验编排：启动本地服务 + 两个采集进程（固定比例 / 尾延迟分桶）。

在第一个流量高峰期间 SIGKILL 两个采集进程并立即重启，验证：
- 崩溃前已写入的批次不会因重放而写第二遍（WAL + seq 去重）
- 断连期间错过的事件靠服务端环形缓冲补传，并记录补传量
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def start_proc(cmd, log_path, restart=False):
    # 重启的进程追加日志，并写入分隔标记
    if restart:
        with open(log_path, "a", encoding="utf-8") as f:
            f.write(f"\n===== 进程重启 {time.strftime('%H:%M:%S')} =====\n")
    log = open(log_path, "a" if restart else "w", encoding="utf-8")
    return subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT), log


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/run")
    ap.add_argument("--duration", type=int, default=60)
    ap.add_argument("--kill-at", type=float, default=20.0,
                    help="实验开始后多少秒 SIGKILL 采集进程")
    ap.add_argument("--fixed-rate", type=float, default=0.1)
    args = ap.parse_args()

    out = os.path.join(ROOT, args.out)
    os.makedirs(out, exist_ok=True)
    py = sys.executable

    # 1. 启动本地服务
    svc, svc_log = start_proc(
        [py, "-m", "diag_sampler.service", "--out", out,
         "--port", "18080", "--duration", str(args.duration)],
        os.path.join(out, "service.log"),
    )
    # 等待端口就绪
    port_file = os.path.join(out, "service.port")
    for _ in range(50):
        if os.path.exists(port_file):
            break
        time.sleep(0.1)
    with open(port_file) as f:
        port = f.read().strip()
    url = f"http://127.0.0.1:{port}"

    common = [py, "-m", "diag_sampler.collector_proc", "--url", url]
    fixed_dir = os.path.join(out, "fixed")
    tail_dir = os.path.join(out, "tailbucket")
    fixed_cmd = common + ["--strategy", "fixed", "--state-dir", fixed_dir,
                          "--fixed-rate", str(args.fixed_rate)]
    tail_cmd = common + ["--strategy", "tailbucket", "--state-dir", tail_dir]

    procs = {}

    def launch_collectors(restart=False):
        procs["fixed"], _ = start_proc(
            fixed_cmd, os.path.join(out, "fixed.log"), restart)
        procs["tailbucket"], _ = start_proc(
            tail_cmd, os.path.join(out, "tailbucket.log"), restart)

    launch_collectors()
    t0 = time.time()
    killed = False

    # 2. 运行到 kill-at，SIGKILL 两个采集进程后立即重启
    while time.time() - t0 < args.duration:
        if not killed and time.time() - t0 >= args.kill_at:
            for name, p in procs.items():
                if p.poll() is None:
                    os.kill(p.pid, signal.SIGKILL)
                    p.wait()
            print(f"[orchestrator] t={args.kill_at}s 已 SIGKILL 采集进程，立即重启", flush=True)
            launch_collectors(restart=True)
            killed = True
        if svc.poll() is not None:
            print("[orchestrator] 警告：服务进程提前退出", flush=True)
            break
        time.sleep(0.1)

    # 3. 服务结束后，给采集进程留补传/刷盘时间，再优雅停止
    try:
        svc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        svc.terminate()
        svc.wait(timeout=5)
    deadline = time.time() + 5
    while time.time() < deadline:
        time.sleep(0.5)
    for name, p in procs.items():
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.kill(p.pid, signal.SIGKILL)
                p.wait()
    svc_log.close()
    print("[orchestrator] 实验结束，数据位于", out, flush=True)


if __name__ == "__main__":
    main()
