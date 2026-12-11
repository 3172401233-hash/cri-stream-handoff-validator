# CRI Stream Handoff Validator

这个仓库是一个零第三方依赖的 CRI `exec`、`attach`、`port-forward` 流交接验证器。它用可执行的状态机、确定性事故场景、单元测试和配对性能基准，复现并验证“运行时代理重启后流 ID/exec 标识被复用”的两类错误：旧客户端写入新代次、输出拼接、窗口和关闭消息串会话、退出码重复或旧流取消新进程。

项目同时提供一个故意保留缺陷的 `LegacyStreamRouter` 作为负面对照，以及一个带代次围栏的 `HandoffStreamService` 作为正确参考实现。运行 `./run_checks.sh` 会执行编译、20 个 `unittest` 测试和 14 项严格验收检查，并写入 `artifacts/cri-stream-handoff-report.json`。

## 事故对应的不变量

1. 一条逻辑流在任意时刻只有一个有效代次。注册表键不是裸 `stream_id`，而是 `(stream_id, generation_id)`；新请求没有恢复令牌时会获得新的 `generation_id` 和连接 ID，旧代次立即进入 `retired`。
2. 每个客户端连接只绑定一个 `(stream_id, generation_id)`，并记录代理服务纪元。代理重启后旧连接全部标记为 `stale`；旧连接的输入、resize、close、退出上报和 ACK 都会在副作用发生前被 `GenerationFencedError` 拒绝。
3. 重连只有两条合法路径：
   - 携带一次性能力令牌 `resume_token`，明确恢复原 `generation_id`，重放未确认输出和最终退出通知；
   - 不携带恢复令牌，建立新的隔离代次，输出偏移、重组器、缓冲和退出结果都按新代次命名空间隔离。
4. 后端进程或转发端点使用服务端生成的内部 `process_id`；客户端传入或重复出现的 `exec_id` 只作为外部关联字段，不能作为注册表键或取消目标。
5. 一个进程代次只有一个最终退出结果。重复 `publish_exit` 或重复客户端退出上报返回同一条 `ExitNotice`，不会产生第二个退出码，也不会改变已投递结果。
6. 输出使用代次内单调字节偏移和分块序号。未 ACK 分块可重放，客户端 `ByteReassembler` 按偏移去重；旧输出不会进入新代次的客户端转录。
7. 输入使用连续序号和有界账本，支持重复序号、部分写入和未写尾部恢复；窗口事件使用固定容量环形队列；退出通知使用固定容量环形日志。
8. 流数、代次数、连接数、输入/输出字节和分块数、窗口事件数、退出通知数、重组间隙和 JSON 帧大小都有硬上限。
9. 故障恢复时间、吞吐比率和 P99 比率由基准实际测量；未受影响 Pod 的并发流在事故场景运行期间继续校验逐字节一致性。

## 目录结构

```text
cri_stream_handoff_validator/
  limits.py        # 错误类型、MemoryLimits 和全局 MemoryAccountant
  protocol.py      # 流类型、状态、ExitNotice、WindowSize、长度前缀帧
  sequence.py      # 有界输出队列、事件环、偏移重组器、输入账本
  engine.py        # HandoffStreamService、连接围栏、恢复/新建、退出单例
  legacy.py        # 复现裸 stream_id/exec_id 复用缺陷的旧路由
  scenarios.py     # 12 个确定性事故和隔离/内存场景
  benchmark.py      # 多轮配对 baseline/recovery 吞吐与 P99 基准
  acceptance.py     # 汇总场景、协议检查和 SLO，生成 JSON 报告
  cli.py           # acceptance / benchmark / scenarios 命令
  __main__.py      # python -m cri_stream_handoff_validator

tests/
  test_sequence.py          # 队列、ACK、去重、输入部分写、事件环
  test_protocol.py          # 帧分片、超大帧、非法 magic、窗口校验
  test_engine_scenarios.py # 三类流、两种恢复、围栏、退出、内存
  test_cli_acceptance.py    # CLI 报告和基准输出

run_checks.sh               # 编译 + unittest + strict acceptance
validate.py                 # python3 validate.py 的顶层入口
pyproject.toml              # 包元数据；仅使用 Python 标准库
artifacts/                  # 验收报告和运行轨迹
```

## 运行方式

环境要求是 Python 3.8+，只使用标准库；当前仓库在 Python 3.14.4/Linux 上验证。

```bash
./run_checks.sh
```

也可以分步运行：

```bash
python3 -m compileall -q cri_stream_handoff_validator tests
python3 -m unittest discover -s tests -v
python3 -m cri_stream_handoff_validator acceptance \
  --strict \
  --output artifacts/cri-stream-handoff-report.json

python3 -m cri_stream_handoff_validator scenarios
python3 -m cri_stream_handoff_validator benchmark \
  --profile full \
  --output artifacts/cri-stream-handoff-benchmark.json
```

`acceptance` 的 profile 含义：

- `quick`：较小样本，适合快速冒烟；
- `acceptance`：默认 profile，适合常规验收；
- `full`：`--strict` 使用的大样本、多配对试验 profile；
- `--no-benchmark`：只运行确定性场景和协议检查。

报告中的 `ok=true` 表示 14 项检查全部通过，包括 12 个场景、帧协议检查和 SLO 检查。

## 事故场景覆盖

`run_all_scenarios()` 运行以下检查：

- `legacy_reproduces_exec`
- `legacy_reproduces_attach`
- `legacy_reproduces_port_forward`
- `resume_original_generation_exec`
- `resume_original_generation_attach`
- `resume_original_generation_port_forward`
- `resume_after_exit_replays_single_result`
- `new_isolated_stream_exec`
- `new_isolated_stream_attach`
- `new_isolated_stream_port_forward`
- `unaffected_pod_streams_remain_normal`
- `memory_bounds_are_real`
- `length_prefixed_frame_codec_and_caps`
- `slo_recovery_throughput_p99_and_memory`

旧路由场景会实际观察到：旧客户端在新请求复用同一 `stream_id` 和外部 `exec_id` 后，其输入进入新进程，resize 作用到新进程，close 取消新进程；exec/attach 旧客户端先后收到 `0` 和 `137` 两个退出码，旧输出与新输出出现在同一裸转录中。该检查要求这些违规全部复现，用作回归负对照。

合规服务的恢复场景分别验证：

- 原代次恢复后 `generation_id` 不变、连接 ID 更新、未确认输出精确重放；
- 重启前已退出的代次重放同一条退出通知，重复上报不会产生第二个结果；
- 无令牌重连得到新的 `generation_id` 和内部 `process_id`，即使外部 `exec_id` 相同也不共享注册表键；
- 旧连接在重启后和新代次建立后调用控制操作均抛出 `GenerationFencedError`；
- 新代次的输入、resize、close 只影响新后端；
- 3 个健康 Pod 的 6 条流由 3 个线程并发发送 1800 条消息，事故场景同时运行，所有转录逐字节一致且健康服务没有围栏拒绝。

## 性能和内存口径

基准对 baseline 和 recovery 做交错配对试验。每条样本计时覆盖一次完整服务路径：客户端输入围栏和账本、输出分块与投递、ACK 和有界队列清理。正式 SLO 判定使用各配对试验比率的中位数，同时报告池化 wall P99、CPU P99、吞吐量和恢复耗时。

验收阈值固定为题目要求：

| 指标 | 门槛 |
| --- | ---: |
| 代理故障后恢复全部流代次 | `< 3.0 s` |
| 恢复后吞吐 / 基线吞吐 | `>= 0.75` |
| 恢复后 P99 / 基线 P99 | `<= 1.15` |
| 流、连接、缓冲、窗口、退出通知内存 | 全部有硬上限 |

在当前共享开发机上，`--strict` 报告中的恢复耗时为亚毫秒到数毫秒，配对吞吐比率和 P99 中位数均满足门槛。微秒级函数在多 Agent 并行的共享主机上会受调度尖峰影响，因此报告保留多轮配对和池化数据；真实 CRI 节点验收应使用独立节点、真实 loopback/TLS 流和真实容器进程再跑同一组阈值。

默认内存预算包括：

| 结构 | 上限 |
| --- | ---: |
| 逻辑流 | 128 |
| 每流代次 | 4 |
| 总连接记录 | 1024 |
| 每代次输入载荷 | 1 MiB |
| 每代次输出未确认载荷 | 4 MiB / 4096 块 |
| 每代次输入帧 | 1024 |
| 每代次窗口事件 | 256 |
| 全局退出通知 | 1024 |
| 单帧 | 1 MiB |
| 重组间隙 | 1 MiB |
| 客户端转录 | 16 MiB |
| 全局跟踪载荷 | 64 MiB |

超限会抛出 `BufferLimitError` 或 `GenerationFencedError`，不会继续无限分配。

## 生产集成要点

把 `HandoffStreamService` 的内存事件替换为实际 WebSocket/SPDY/CRI stream 帧发送器，并把 `publish_output` 接到运行时输出读取循环；协议层应携带 `stream_id`、`generation_id`、`connection_id`、字节偏移和 ACK。重启或滚动升级时，编排器应先让新代理实例取得恢复令牌和游标，再冻结旧中继；旧连接提交移交后关闭，新连接成为唯一 active owner。

如果不能恢复原 exec/forward 代次，就必须向客户端返回新的 stream/generation 标识并启用新的偏移命名空间，不能沿用旧流 ID 覆盖注册表。进程退出结果应由进程监管路径在状态机中一次性 CAS 发布；迟到的旧代次退出、取消或客户端控制消息只记录拒绝事件，不能路由到当前代次。

## 边界说明

本仓库验证的是流交接协议和状态机，不修改 containerd、CRI-O、kubelet 或 Kubernetes 源码，也不依赖真实容器运行时。`VirtualProcess` 和 `ForwardEndpoint` 是确定性后端替身；需要真实 OS 进程、PTY 或 socket 的集成路径可以复用 `sequence.py`、`protocol.py` 和 `engine.py` 的围栏接口继续扩展。
