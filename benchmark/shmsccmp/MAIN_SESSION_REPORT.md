# 回报主 session：gRFC G3 Go 侧（第 3 轮 + 全量预览运行）

日期：2026-12-18。两个分支都已推送到 `myfork`（sunqm10/grpc-go-shmem），未开 PR。
本文件只在本地，未提交。详细评审指南见同目录的 `HANDOFF.md`（已提交）。
本文件给主 session 的是结论和需要它决定的事项。
本地路径：bench 工作树 `C:\src\grpc-go-v186-bench`，transport 工作树 `C:\src\grpc-go-v186`。

## 1. 一句话状态

第 3 轮 brief（T0–T4）全部完成并推送。之后在开发机上加跑了全量预览：
Windows 跑了 3 个预设 + mono，WSL2 Linux 跑了 default 预设，0 次失败调用。
**预览发现一个新缺陷：Windows 上 SHM 不能随连接数扩展**（Linux 正常）。
这个缺陷还没修，需要主 session 决定是否在 Linux 正式测量之前修。
可引用的正式数据还没有，要在 Linux 机器上和 .NET 一起测。

## 2. 分支与提交

| 分支 | HEAD | 内容 |
|---|---|---|
| `feat/shm-v1.86` | `a18f4e008` | 基于 v1.86.0 的移植 + 全部 transport 修复（含测试） |
| `bench/shm-v1.86-grfc-g3` | `2f1fba16a` | transport 分支 + benchmark 工具、文档、预览数据 |

两个分支的 transport 代码完全一致（已核对：对 `internal plugin experimental credentials balancer` 做 diff，结果为 0 行）。

本次全量运行之后，在 bench 分支上新增的提交：
- `5dea67b6b`：驱动脚本在每个 block 前检查 .NET 基准进程，有就等待。
- `44c0df882`：用 `GOTOOLCHAIN` 固定 Go 版本（`--go`，默认 go1.27.4）。起因是运行中途 WinGet 自动把 Go 升到了 1.27.5。
- `f46ec7122`：修复完整性检查把 mono 判为"不完整"的问题，附带测试。测试在修复前失败（"104 missing"），修复后通过。
- `2f1fba16a`：提交预览数据，并在 HANDOFF 中加入 "Full preview runs" 一节。

## 3. 第 3 轮交付（T0–T4）回顾

- **T0**：移植到 v1.86.0，SHM 和 UDS 两个臂都跑在这个核心上。root `go test ./...` 全部通过，`-race` 覆盖 internal/transport、experimental/shm 和 plugin，darwin/freebsd 能编译。
- **T1**：plugin（`plugin/shmsc`）作为主角，mono 只作参照。benchmain 通过嵌套模块 `benchmark/benchmain/shmsc` 运行 plugin，root go.mod 不依赖 plugin。新增 `shmsc.ListenWithOptions(RingSize)` 和 `shmsc.WithSingleStream`。
- **T2**：矩阵、臂、预设和 .NET 一致：
  - default 和 equal 两个臂；equal 臂里 UDS 的值从线上读回。
  - multiplexed 和 clients 两种模型，并发 1/10/100/1000。
  - 预设 default、spin、frame16k；遇到未知的 `SHM_*` 变量直接拒绝。
  - 每格记录 CPU、spin、唤醒机制、建连时间和线上最大帧。
  - 两个臂约 15 分钟交替一次；带一致性检查和 `remeasured` 字段。
- **T3**：.NET 的缺陷类 a–k 逐项在 Go 上验证。修复了 a、b、c、d、f、i、j、k 中的缺陷；e、g、h 没有缺陷，有测试作为证据。每个修复都是先写测试、确认修复前失败。
- **T4**：Windows 冒烟测试；Linux（WSL2）上能编译并通过冒烟；写了 HANDOFF 和 results/README；做了两个分支。

## 4. 全量预览运行（不可引用）

| 平台 | 内容 | 结果 |
|---|---|---|
| Windows：Azure VM，EPYC 7763，8 核 16 线程 | default、spin、frame16k，各跑两套 suite × 两个臂；加 mono 参照 | 14 个文件，所有格子齐全，约 4300 个 rep，0 次失败，0 个残留段 |
| WSL2 Ubuntu（嵌套在同一台 VM 里） | 仅 default 预设，两套 suite × 两个臂 | 所有格子齐全，0 次失败；`eventfd` 唤醒计数非零 |

数据在 `results/2026-12-preview/`。WSL2 的 spin、frame16k、mono 按决定没有跑，嵌套虚拟化下的数据价值不大，到 Linux VM 上会重跑。

## 5. 结论（对照 Doug 的 6 条要求）

1. **最新的 gRPC-Go**：用的是 v1.86.0（T0）。
2. **HTTP 设置相同**：SHM 仍然更快。frame16k 预设下 SHM 也用 16 KiB 帧，equal 臂下 UDS 用同样的窗口。这时 Windows 上 SHM 的延迟是 UDS 的 0.37–0.78 倍（16 KiB–4 MiB），每次调用的 CPU 也更低。大帧带来的是额外收益：改用 16 KiB 帧后，SHM 在 16 KiB–1 MiB 慢 1.3–2.7 倍，4 MiB 慢 6–8.7 倍。
3. **整机 CPU**：每格都有记录。Linux 上 SHM 每次调用的 CPU 普遍更低，例如 unary 1 MiB c10 clients 是 3.1 ms 对 8.2 ms。
4. **clients 模型在 10/100/1000 下和 UDS 比**：

   | unary 1 B，clients 模型 | Windows SHM/UDS | WSL2 Linux SHM/UDS |
   |---|---|---|
   | c10 | 0.31 | 0.66 |
   | c100 | **3.28**（2.97 ms 对 0.91 ms） | 0.43 |
   | c1000 | **4.95**（44 ms 对 8.9 ms） | 1.04 |

   Windows 上的问题见第 6 节。
5. **去掉自旋**：默认已经不自旋，数据也支持这个选择。打开 `SHM_SPIN_ITERS=2000` 后，unary 慢 10–27%，c1 的整机 CPU 从 19% 升到 45%。它只在小消息 streaming 的 c10–c100 下有帮助（0.5–0.9 倍），代价是整机 CPU 95–100%。而且结果是双峰的：命中时约 18 µs，未命中时约 80 µs。
6. **Linux 是主要目标**：Linux 上 SHM 在几乎所有格子里都是 UDS 的 0.2–0.8 倍。clients 模型 c1000 时两者持平（1.0–1.1）。只有一格例外：streaming multiplexed 16 KiB c100 是 1.68。

其他发现：
- **mono 比 plugin 慢**：慢 1.2–2 倍，整机 CPU 77–98%（plugin 是 19–60%），两者都没开 spin。mono 只是参照，没有深入查。
- **grpc-go 的 BDP 估计器影响 UDS**：在 Linux 官方 harness 里，UDS streaming 1 B c1 的 default 臂是 178 µs，equal 臂是 59 µs。这说明 equal 臂必须固定窗口。
- **Windows AF_UNIX 在 1–4 MiB streaming 下是双峰的**：同一格的几次重复会在 6.2 ms 和 10.4 ms 之间跳。

## 6. 需要主 session 决定的事

**A. Windows SHM 不能随连接数扩展（新缺陷，未修）**

- **原因**：Windows 数据路径上的每次等待都是阻塞的 `windows.WaitForSingleObject`（`plugin/shmsc/internal/engine/shm_event_windows.go`），没有接入 Go 的 netpoller。每个在等的连接都占一个 OS 线程，P 的交接要靠 sysmon。Linux 用 eventfd，接入了 netpoll，所以扩展正常。
- **证据**：c100 时 SHM 只用了整机 35% 的 CPU，UDS 用了 86%；三次重复几乎相同（2963、2973、2966 µs）。也就是说 SHM 慢在等待，不在计算。官方 harness 的结果一样：Windows c100 下 SHM 8.0 ms，UDS 0.63 ms。
- **修复方向**：让 Windows 的等待走 IOCP（例如 `RegisterWaitForSingleObject` 投递到完成端口），或者用一个等待线程配合 `WaitForMultipleObjects` 管理一组连接。
- **请决定**：是否在 Linux 正式测量之前修？如果正式数据只看 Linux，这个问题不影响 Linux 结论，但 gRFC 如果要提 Windows，就必须修或者说明。

**B. 上一轮就列出、仍未修的问题**（HANDOFF "Found, reported, not fixed" 第 1–7 条）
1. SHM 静默忽略 grpc 的窗口选项，而不是报告"不支持"。
2. 服务端的 `MaxConcurrentStreams` 无法传达给 SHM 客户端。
3. "不声明上限"写成了 0xFFFFFFFF，gRFC 规定写 0。
4. 收到 SETTINGS 帧时静默跳过，gRFC 要求按 PROTOCOL_ERROR 处理。
5. 客户端从不回复 PING ACK，遇到开了 keepalive 的服务端会有风险。
6. 窗口额度在解析到消息头时就给出，而不是在应用读走数据后。
7. 控制通道还是 v2 协议，没有 nonce。

**C. 正式测量的安排**：在哪台 Linux 机器上测，何时和 .NET 一起测。
在这台 VM 上，四个预设全部跑完要 30 多个小时；不能和 .NET 的基准同时跑。

## 7. 正式测量命令（Linux，在干净的 bench 分支上）

```bash
bash benchmark/shmsccmp/run_g3_matrix.sh --host-note "<机器>"
bash benchmark/shmsccmp/run_g3_matrix.sh --shm-profile spin --host-note "<机器>"
bash benchmark/shmsccmp/run_g3_matrix.sh --shm-profile frame16k --host-note "<机器>"
bash benchmark/shmsccmp/run_g3_matrix.sh --impl mono --host-note "<机器>"
```

说明：
- 只要装了 Go 1.21 以上就行，脚本会自动固定到 go1.27.4。
- 中断后重新执行同一条命令就会接着跑。
- 结果在 `benchmark/shmsccmp/out/g3/linux/`，跑完后复制到 `results/`。

## 8. 过程中遇到的事故（都已处理）

- **WinGet 中途把 Go 升到 1.27.5**：工具链检查拦住了，没有混入数据；现在已固定版本。spin 预设的官方 suite 因此在新 commit 上从头重跑，损失 13 分钟。
- **机器重启打断了 WSL2**：重启前测的 8 格已经在两个臂里重测。这台嵌套 VM 几个小时内会漂移 20–35%，所以 WSL2 数据请看 SHM/UDS 比值，不要看绝对值。
- **记录方面的已知缺口**：
  - Windows 的唤醒计数是 0，因为只给 eventfd 加了统计。
  - mono 的 spin/wake 字段读的是 plugin 的设置。
  - 官方 harness 在 Windows 上的分位数不可信，因为 `time.Now()` 有量化。

## 9. 本机状态

- Windows 防火墙的 `NotifyOnListen` 已关闭（用户同意过）。之前点"允许"留下的 34 条入站规则没有删。
- `C:\src\grpc-go-shmem\.claude\worktrees` 下 agent 的工作树还没清理。
- WSL 里的 clone 在 `~/g3`。
- 原始日志在 `benchmark/shmsccmp/out/`（已被 ignore，不提交）。
