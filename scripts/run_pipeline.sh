#!/usr/bin/env bash
# 一键流水线：单元测试 -> 完整实验（含 SIGKILL 重启）-> 分析 -> 出图 -> HTML 报告
set -euo pipefail
cd "$(dirname "$0")/.."

PY=python3
# 绘图依赖装在 .venv 时优先使用
if [ -x ".venv/bin/python" ]; then VENV_PY=".venv/bin/python"; else VENV_PY="$PY"; fi

RUN_DIR="${1:-data/run}"
DURATION="${2:-60}"
KILL_AT="${3:-20}"

echo "==> [1/5] 单元测试"
$PY -m tests.test_core

echo "==> [2/5] 崩溃恢复集成测试（真实子进程 SIGKILL）"
$PY -m tests.test_crash_recovery

echo "==> [3/5] 运行 ${DURATION}s 实验，t=${KILL_AT}s 杀死并重启采集进程"
rm -rf "$RUN_DIR"
$PY -m diag_sampler.run_all --out "$RUN_DIR" --duration "$DURATION" --kill-at "$KILL_AT"

echo "==> [4/5] 分析指标"
$PY -m diag_sampler.analyze --run "$RUN_DIR"

echo "==> [5/5] 生成图表与 HTML 报告"
$VENV_PY -m diag_sampler.plotting --run "$RUN_DIR"
$PY -m diag_sampler.report --run "$RUN_DIR"

echo
echo "完成：打开 $RUN_DIR/report.html 查看报告"
