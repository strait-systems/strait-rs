# Spot supervisor：自动重连与同步轮次重建

## 实现范围与低延迟边界

[`Supervisor`](../src/connector/binance/spot/supervisor.rs) 在管理平面驱动已有的
[`Bootstrap`](spot-bootstrap.md)。一个 supervisor 对应一个逻辑 Spot instrument；
它持有当前 attempt 的线程句柄、重试策略、身份编号，以及共享配额的引用。
它不接收行情消息，也不拥有 book 的写权限。USD-M 的 REST 调度和 `pu` 同步规则不在这里复用。
外层 registry 仍须保证同一逻辑 instrument 只有一个 supervisor，并协调其他产品/IP 流量。

```mermaid
flowchart LR
    M["外层 manager / registry"] --> S["Spot Supervisor<br/>管理平面 poll 驱动"]
    S -. "启动 / 取消 / join" .-> R["专用 reader OS 线程<br/>current-thread Tokio runtime"]
    S -. "启动 / 停止 / join" .-> W["专用 writer OS 线程"]
    R --> D["完整行情消息<br/>记录接收时间"]
    D --> Q["有界行情 SPSC"]
    Q --> W
    R --> A["持久快照 API task"]
    A --> P["独立、容量 1 的快照结果 SPSC"]
    P --> W
    W --> B["解码 → 序列校验 → book 更新"]
    W -. "阶段 / 失败 / 批量出队计数" .-> S
    S -. "预留尝试 / 拨号配额" .-> L["共享 Admission + Snapshot Budget"]
```

实线表示数据路径，虚线表示控制路径。正常行情仍是 reader → SPSC → writer，
没有新增 supervisor 转发队列、逐条重试计算、逐条格式化字符串或逐条状态通知。
管理方会周期性读取阶段和批量进度；这些读操作也有缓存/运行时成本，不能视作免费。
随机采样、配置克隆、请求构建、旧报告释放和新线程创建都属于恢复路径。

`poll(now)` 一次最多启动一个 attempt，不做 sleep 或等待网络；join 使用零超时检查，
仅收集已经结束的线程。底层 OS join/资源回收仍可能短暂耗时，不承诺硬实时无阻塞。
必须在管理线程/runtime 调用，不能在 reader/writer 调用。
调用方应按有界周期持续驱动它，并利用 `next_attempt` 安排重试时刻；停止驱动不会自动完成重连。
共享一个管理 runtime 可驱动多个 supervisor，无须再为每个 supervisor 建一条 OS 线程。
请求 factory 也在管理方执行，应仅完成有界的本地请求构建；不要在同步 factory 中等待网络/凭据服务。

## 状态机：先清理，再替换

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Starting: 身份检查 / 预算准入 / 启动 bootstrap
    Starting --> Following: 快照安装与增量桥接成功
    Starting --> Joining: 连接失败 / 超时 / 协议失败 / 取消
    Following --> Joining: 断线 / gap / 超时 / 取消
    Joining --> Joining: join 尚未完成；保留句柄
    Joining --> Backoff: 所有句柄 join 完成，错误可重试
    Joining --> Stopped: 永久错误 / 取消 / join 超期后完成清理
    Backoff --> Starting: 到达 next_attempt，配额允许，推进身份
    Backoff --> Stopped: 取消 / 共享预算锁住 / 重试耗尽
    Starting --> Backoff: 可重试的构建或准入失败，且无需清理句柄
    Starting --> Stopped: 配置失败 / 身份耗尽 / 重试预算耗尽
    Stopped --> [*]
```

`Starting` 聚合了拨号、raw stream 建立、等待快照和增量桥接；具体 writer 阶段仍可通过
`writer_status()` 查看。raw `/ws/<symbol>@depth` 没有 JSON 订阅 ACK，HTTP upgrade
不能等同于同步成功。`Following` 是序列状态，尚不具备 consumer Freshness 的含义。

**Joining 的规则最重要：旧句柄没收回，就不允许建立替代 attempt。**
即使 join 超时，也只是设置 `join_overdue`，继续持有旧 owner 并保持 Joining。
后续清理完成后以 `JoinTimeout` 停止，不会擅自接着重试。DNS resolver 等无法强制取消的
底层工作可能延长 join；不通过遗弃句柄来绕开限制。
部分启动失败若返回已经启动的 writer，它也进入同样的 join 流程。

停止时应调用 `request_stop()` 并持续 poll 至 `Stopped`，然后再销毁对象或建立另一个 owner。
直接 Drop 只发出取消，不能同步等待所有线程。外层管理任务/registry 必须保留 owner 的退出责任。
终态是 sticky：旧定时器的迟到 poll 不会再次启动连接。

## 断线恢复的实际顺序

```mermaid
sequenceDiagram
    participant R as 行情或快照 task
    participant Q as 源队列控制 / failure fence
    participant W as Writer
    participant S as Supervisor
    participant O as 旧 Bootstrap / 线程
    participant P as Retry Policy / 共享配额
    participant N as 新 Bootstrap
    R->>Q: 原子记录失败，独立于行情队列容量
    Q-->>W: 失效当前 cycle，停止接受有效更新
    Note over Q,W: 不必等 supervisor 的下一次 poll 才失效
    S->>O: 观察到失败，request_stop
    O->>R: 取消两个 I/O task，主动关闭各自 socket
    S->>O: 零超时 join 检查
    O-->>S: reader/runtime 与 writer 均退出并 join
    S->>S: 释放旧 book/decoder 报告，仅保留定长摘要
    S->>P: 分类错误，计算预算与 full jitter
    P-->>S: next_attempt
    Note over S: 等待由外层管理调度驱动；取消可终止等待
    S->>S: generation / sync_cycle 检查递增
    S->>N: 建立新队列、新 reader、新 writer
    N->>N: raw stream 建立 → 获取快照 → 桥接增量
    N-->>S: Following（尚不是 Fresh）
```

本轮还修复了一个跨 socket 的关闭问题：共享源的 `PeerClosed` 可能来自另一条连接，
因此存活的本端 socket 也会主动发 Close。不能因为“行情 peer 断开”就等待仍存活的快照 peer
自行关闭。关闭仍受各自 deadline 限制，失败 fence 在关闭等待之前就生效。

`status()` 是最近一次管理 poll 的快照，可能在 poll 间隙仍显示 Following；
`writer_status().failure` 会叠加源侧即时 fence。两者都不是可交易行情接口；
不可变 publication、Fresh/watchdog 和使用时 age 检查仍未实现。

## 身份隔离：三种本地编号与交易所更新序号

| 编号 | 作用 | 示例 |
| --- | --- | --- |
| `generation` | 标识本地连接 attempt，替换时推进 | 7 → 8 |
| `sync_cycle` | 标识本地同步轮次，当前整轮重建时推进 | 42 → 43 |
| snapshot `attempt` | 同一 cycle 内重拉快照的请求轮次 | 1 → 2；新 cycle 重新从 1 开始 |
| `U/u/lastUpdateId` | 交易所定义的更新序号 | 只能按 Spot 规则验证，不能拿本地编号替代 |

```mermaid
flowchart LR
    A["旧 attempt<br/>generation=7, cycle=42"] --> F["failure fence"]
    F --> J["取消 + join + 丢弃旧报告"]
    J --> D["Backoff<br/>还没有新数据 owner"]
    D --> B["新 attempt<br/>generation=8, cycle=43"]
    X["旧快照 ticket<br/>7 / 42 / 2"] -. "token 不匹配，不能应用" .-> B
    B --> Y["新快照 ticket<br/>8 / 43 / 1"]
```

新 attempt 使用新的 SPSC 和 producer，旧 worker 从来拿不到新队列的写端。
已有 writer/recovery 的 generation、cycle、snapshot attempt 检查提供第二层隔离。
本地 `u64` 身份必须 checked 递增，耗尽即停止，不回绕，也不回收构建失败消耗的编号。
跨 supervisor 实例替换时，外层必须持久化/推进身份；这里没有新增全局 ID registry。

需要区分两种恢复：

- **同一 cycle 的快照太旧**：保留连续增量 buffer，仅重拉快照，supervisor 不重建连接。
- **断线、真实 gap 或不可恢复的本轮超限**：先失效、join，丢弃旧 cycle 的状态，新连接重新同步。
  当前单 instrument 原型选择整对连接重建；共享健康 socket 上的 instrument-only resync 仍待实现。

## 什么重试，什么停止

| 失败类别 | 行为 |
| --- | --- |
| 网络 I/O、非正常 EOF、peer close、超时、HTTP 408/5xx | 有界重试 |
| Spot 真实 sequence gap、输入过老、队列/恢复 buffer 超限 | 有界整轮重建 |
| 待应用的增量买价未严格降序或卖价未严格升序（含同侧重复价） | 整批拒绝，当前周期失效，按重试预算重新同步 |
| 临时 factory 错误、共享准入暂满 | 受预算约束重试；不绕过准入 |
| HTTP 401/403、错误 stream/config、非法 schema/消息/精度 | 停止 |
| TLS/InvalidData、InvalidInput、PermissionDenied I/O | 保守按永久错误停止；不重复尝试坏证书/本地配置 |
| HTTP/SBE 429/418 | 停止并锁住共享预算，不自动解锁 |
| writer/子任务异常退出、计数/身份耗尽、时钟倒退 | 停止，或持有句柄直至完成清理 |

错误类型现在贯穿 queue failure 的独立控制通道，不能在满队列时降级成笼统的 Transport。
HTTP 的认证/限流/服务端失败有独立分类；借用/有界解析的 raw JSON `serverShutdown` 和
API schema 3:5 的 SBE ServerShutdownEvent（610）视为计划断开，可走重连。
未知协议和非法 shutdown 布局仍停止。服务端时间只验证单位/范围，不用于本地单调时钟 deadline。

429/418 采用更保守的停机策略：本轮没有自动 `retryAfter` 恢复器。
外层恢复必须同时满足服务端冷却、所有适用的限额窗口，并保留/等待已有配额历史，
不能通过立即新建预算清空历史。共享预算的既有 blast radius 见
[快照会话](spot-snapshot-session.md)。这里不增加 REST fallback，也不绕开已有 TLS 验证。

## 退避、预算与稳定期

纯策略位于 [`retry::Policy`](../src/connector/binance/spot/retry.rs)：

```text
第 n 次连续失败后的 cap = min(max_delay, initial_delay × 2^n)，n 从 0 开始
jitter 在 [0, cap] 纳秒范围内采样
next_attempt = max(now, 准入允许的最早时刻) + jitter
```

指数 cap 使用饱和/检查算术；身份和计数使用 checked 算术。采样采用有界 rejection sampling，
避免直接取模的偏差；异常熵源最多尝试 16 次，然后明确停止。
默认熵源使用 `rand::rngs::StdRng`，每实例从 OS 独立初始化，播种失败明确返回错误。
固定 `rand = 0.9.5`，只显式启用 std/std_rng/os_rng；该版本及其算法依赖此前已在锁文件中
作为传递依赖存在，本次将它声明为直接依赖。
不使用全 fleet 固定 seed。测试通过 `Jitter` 注入确定性样本，
通过 `Instant` 参数推进策略时间。构造随机状态及运行时的潜在 kernel/setup 成本不视作零。

例如 initial=100ms、max=2s 时，cap 依次为 100、200、400、800、1600、2000ms。
这是教学示例，不是生产默认预算。实际重连耗时还包含发现故障、join、管理调度粒度、
准入、拨号及重新同步，不能拿 jitter cap 当作恢复 SLA。

有两组独立限制：每窗口 attempt 数、连续失败后的最多重试数；耗尽后停止，不静默无限循环。
共享 stream Admission 与 API Budget 继续跨 attempt 复用。准入满时先遵守最早可用时间；
若只是 slot 暂满而无法知道释放时刻，至少等 initial_delay 再加 jitter，不零延迟忙重试。

**TCP 建立成功不清零失败次数。** 当前 reset 需要连续观察 Following、有新的批量出队进度，
并通过当前本地 Freshness 检查，满足配置的稳定期/进度超时。管理 poll 间隔过大或进度断档会重新累计稳定期。
这只是 retry counter 的保守运行证据，不证明 exchange 数据或 consumer view Fresh；
Freshness 为 Stale/Unknown 时会重新累计稳定期。reset 只清连续失败计数，不清除共享/本地窗口内的尝试历史。

## 资源与验证边界

supervisor 只保留当前 owner、至多一个 partial-start writer、预分配的 attempt 时间戳窗口、
一个固定大小的最近完整 join 摘要。旧报告/book/decoder 在新 attempt 构建前释放，
不累计失败报告或历史 book。`last_attempt()` 不保证每次构建失败都有新摘要，使用时应检查 token。
book、队列、socket、TLS/DNS、runtime 与全进程配额仍须按各组件的预算做聚合，
这里不宣称实现异构配置的全进程 byte admission。

`tests/spot_supervisor.rs` 覆盖实际 503→新 generation/cycle→同步→稳定进度→取消并 join、
401 不重试、join 被阻塞时保留 owner 且不建新连接、满数据队列里的 typed failure、
重试耗尽、取消 backoff、身份耗尽、时钟倒退及迟到 timer。
纯策略测试覆盖 cap、最小时刻、窗口、重置不清历史、零 jitter、异常熵源。
已有独立 reference-book、旧 ticket/generation 隔离和两 socket 故障测试继续适用。
没有访问 live venue、上传结果或安装全局工具。

```sh
cargo test --locked --all-targets --all-features
cargo bench --locked --bench spot_writer -- 'spot_(supervisor|retry)' --warm-up-time 1 --measurement-time 1 --sample-size 10
cargo run --locked --release --example spot_supervisor_profile -- 10
/usr/bin/time -l target/release/examples/spot_supervisor_profile 10
```

重连 fixture 使用固定小/大 SBE 数据，第一条 depth 握手返回 503，第二条连接接收 32 条初始化
增量和两个快照（100、101）。管理方看到 Following 后才允许继续发送另外 32 条有节奏增量，
验证失败计数不会在连接建立时清零。连接数/准入持续共享，factory token 应为 (7,42)→(8,43)。
Criterion 包含服务端、两个 attempt、旧 book 释放、线程/runtime、退避/轮询、进度稳定期及退出 join。
fixture 的管理 tick 和后 32 条数据约 1ms 的主动等待占据大部分 wall time；这是恢复场景基线，
不是行情更新 p99/p99.9、吞吐上限或 client-only 成本。两种 shape 的每轮最终必须收齐 64 条。

重连 workload 使用注入的确定性 jitter；单独的 `full_jitter_16_failures` benchmark 和
profile 的 10,000 次调度窗口使用默认熵源。allocation profile 包含 synthetic server、临时 fixture
book、实际 writer payload 回收及管理方旧报告析构；不要外推为 warmed steady-state 零分配。

Linux 绑核/SMT、真实 TLS/DNS、sampled stacks、syscall 分类、稳定跟随后开销、共享配额争用、
多 instrument noisy-neighbor、独立到达高负载尾延迟、mass reconnect 和长时间内存 plateau
仍缺证据。本地 Freshness 已接入，不可变 book 发布仍未完成。通过本地测试不能宣称 production readiness
或最优延迟；没有修改既有生产验收预算。测量与检查结果见下方。

## 本地测量与检查结果（2026-10-22）

环境为 macOS 15.7.7 x86_64、Rust 1.97.1、Cargo release 默认配置、显式 unpinned，
HEAD `a9923d1` 加原有工作树及本轮变更。没有可用的参考 Linux 机器。
两个最终 Criterion run 都是 10 samples、1 秒 warmup、1 秒 measurement；
下面是每个完整 workload 的估计区间，不是单条行情 percentile：

| Workload | Run 1 | Run 2 |
| --- | --- | --- |
| StdRng full jitter，连续计算 16 次失败 deadline | 998.96–1022.7 ns | 1249.9–1281.2 ns |
| 小快照/增量：503→重连→64 条进度→退出 | 90.743–93.769 ms | 92.005–109.14 ms |
| 10,000-level 快照 / 128-level 增量，同流程 | 92.789–95.097 ms | 92.610–95.828 ms |

恢复 workload 包含预设的逐条等待、稳定期和管理轮询，所以这些毫秒数不能解释为
book 处理延迟。两个 shape 都完成 2 个连接 attempt、2 个有效快照请求、第二代 64 条出队，
初始失败 attempt 没有成功 depth 数据；没有只统计恢复成功后的一小部分输入。

同一调度微基准在依赖变更前的哈希采样实验记录为 890.88–908.27ns / 893.06–954.50ns
（16 次失败计算）。StdRng 的本地组件估计成本更高；选择它是为了成熟 RNG、显式 OS 播种和
可测试接口。该成本位于恢复管理面。顺序运行的未绑核结果不是交错 A/B 或生产退化验收；
没有据此宣称正常行情路径变快或性能预算通过。原记录保留在临时 hash-baseline 日志中。

最终资源 probe：

| 测量窗口 | 结果 |
| --- | --- |
| Retry setup：Policy + OS 播种 StdRng | 1 次分配 / 128 bytes；无 realloc；29,593ns |
| 10,000 次默认 RNG deadline 计算 | 809,531ns；0 alloc / realloc / free |
| Retry cleanup | 释放 1 次 / 128 bytes |
| 小 shape 10 个完整恢复 cycle | 911.356ms；5892 alloc / 390 realloc / 5890 free |
| 小 shape 分配 / 释放 bytes | 69,506,112 / 69,505,984 |
| 大 shape 10 个完整恢复 cycle | 928.686ms；5865 alloc / 415 realloc / 5865 free |
| 大 shape 分配 / 释放 bytes | 85,087,200 / 85,087,200 |

每个 shape 的 10 轮均有 20 个 attempt、640 条最终代出队、20 个有效 snapshot 请求。
小窗口残余两次分配共 128 bytes，来源仍未归因；外层 fixture runtime 在计数窗口外销毁。
这些计数包含合成服务端和临时 fixture book，不能当作最小生产启动分配预算，
也不能仅凭 byte 平衡证明长期无泄漏或内存 plateau。

整个 probe（含 warmup、两种 shape、计数/报告）`time -l`：2.57s real、1.87s user、
0.12s system，peak RSS 6,643,712 bytes，6,814 次 involuntary context switch；
4,898,889,914 instructions / 4,946,782,676 cycles。指标包含 reader、busy writer、
管理方及 synthetic server，不代表单线程 headroom，也没有 syscall 分类或 sampled stack。

最终完整 all-target/all-feature 测试通过 **94 项正确性测试**；Clippy（deny warnings）、
格式、doc tests、warning-free rustdoc、benchmark 构建/smoke、文档链接和 whitespace 检查通过。
代码/安全契约审查未发现遗留的确定性本轮违规；已有工作树修改保留，未 reset 或提交。

`cargo-deny` 本机未安装，dependency advisory scan 没有执行，没有把它算作通过。
新增直接依赖锁在已有的 rand 0.9.5；仍需 CI advisory/source/license 检查。
共享 transport 变更已跑全部现有测试，USD-M 的对等产品集成/负载证据尚未建立。
本地数据不能替代前述生产验收缺口；不宣称生产就绪。

可复查的临时文件：
`/tmp/strait-supervisor-final-tests.log`、
`/tmp/strait-supervisor-accepted-bench-r{1,2}.log`、
`/tmp/strait-supervisor-accepted-profile.log`、
`/tmp/strait-supervisor-hash-baseline-r{1,2}.log`。

The [Spot freshness prototype](spot-freshness.md) adds independent idle watchdog checks,
local timing evidence and use-time freshness evaluation; immutable consumer book
publication and production latency acceptance remain pending.

### 主动检测 writer watchdog

`poll(now)` 在 Starting / Following 阶段主动检查 writer 检查记录的年龄，
超过 freshness 的 `observation_timeout` 时设置 `WriterWatchdog`，先以 Deadline
封锁旧 generation，再进入 Joining 和有界重试。启动后一直没有记录时用 attempt
启动时间计时；新记录略晚于调用方的 poll 时间属于并发采样，不误判为卡死。
无需新建线程，调用方仍必须持续推进 management poll。详见
[检测语义与证据](spot-freshness.md#supervisor-actively-detects-a-stalled-writer)。
