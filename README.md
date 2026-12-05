# 服务诊断采集器（负载自适应采样 + 崩溃不重复）

一个可运行的诊断采集原型，对比两种采样策略在**流量突增**下的表现：

| 策略 | 行为 |
|---|---|
| `fixed` 固定比例 | 始终 10% 均匀采样，不响应负载（对照组） |
| `tailbucket` 尾延迟分桶 | 7 个延迟桶各自独立采样率；越靠尾部保留率越高；负载升高时整体收缩，但稀有尾桶保留下限 0.9；缓冲上限随负载 2000→8000 动态调整 |

## 需求与实现对照

- **可按负载调整采样和缓冲上限** — `core.LoadController` 按观测负载同时调节
  采样率（`TailBucketSampler.adapt`）与缓冲容量（2000–8000 线性，夹在 500–8000）。
- **流量突增保留稀有高延迟样本** — 尾桶基础率 0.8–1.0，高负载下仍 ≥0.9；
  有界缓冲 `TailProtectingBuffer` 溢出时从最低延迟桶开始淘汰，尾桶最后被牺牲。
- **记录采样比例** — 采集进程每秒写 `metrics.jsonl`：有效采样率、分桶采样率、
  缓冲容量/占用、负载、补传窗口数。
- **重启不把同一批算两遍** — WAL（fsync 追加）+ 提交游标 + sink 端 seq 去重清单：
  崩溃后重放未确认段，已写入的 seq 被 sink 跳过；累计统计也持久化，重启不回零。
- **本地服务** — `service.py` 内置 HTTP 服务，确定性事件流（固定种子，同 seq 同延迟），
  环形缓冲支持断连补传，每秒落地面真值 `ground_truth.jsonl`。
- **统计出图与对比** — 写入量、峰值误差（p99/max）、补传行为、分桶保留率四张图 +
  自包含 HTML 报告（含表格视图、明暗主题）。

## 目录结构

```
diag_sampler/
  core.py            # 采样器、负载控制器、尾保护缓冲、WAL、去重 sink
  service.py         # 本地 HTTP 服务：确定性事件 + 环形缓冲 + 地面真值
  collector_proc.py  # 采集进程（可被 SIGKILL 后重启恢复）
  run_all.py         # 实验编排：服务 + 双采集进程，定时 SIGKILL 重启
  analyze.py         # 逆概率加权估计、峰值误差、补传/保留率统计
  plotting.py        # matplotlib 四张对比图
  report.py          # 自包含 HTML 报告
tests/
  test_core.py           # 确定性、尾保护、WAL 去重、自适应单元测试
  test_crash_recovery.py # 真实子进程 SIGKILL 崩溃恢复集成测试
scripts/run_pipeline.sh  # 一键流水线
```

## 运行

```bash
python3 -m venv .venv && .venv/bin/pip install matplotlib numpy   # 仅绘图需要
bash scripts/run_pipeline.sh            # 全流程（约 2 分钟，含集成测试）
# 或分步：
python3 -m diag_sampler.run_all --out data/run --duration 60 --kill-at 20
python3 -m diag_sampler.analyze --run data/run
.venv/bin/python -m diag_sampler.plotting --run data/run
python3 -m diag_sampler.report --run data/run
```

打开 `data/run/report.html`。

## 关键实验结论（60s，t=20s SIGKILL）

- 尾分桶写入量约为固定采样的 **50%**，但 100ms 以上尾桶保留率 **86–90% vs 9–12%**。
- 峰值秒 p99 绝对误差：固定 ~98% vs 尾分桶 ~4%；全时段 max MAPE：50% vs 11%。
- 两策略重启后重复写入均为 **0**；补传事件在累计写入曲线上表现为重启后的陡峭追赶段。

## 崩溃恢复机制

```
fetch 事件 ──采样──> 有界缓冲 ──flush──> WAL(fsync) ──> sink 去重写 ──> 提交游标 ──> WAL 压缩
                                          ↑ 崩溃点（已落盘未提交）
重启：读 WAL 未确认段 → sink 按 seq 去重重放 → 推进游标 → 压缩
```

`DIAG_SINK_DELAY_SEC` 环境变量可模拟慢下游，用于稳定复现"已 fsync 未提交"崩溃窗口。
