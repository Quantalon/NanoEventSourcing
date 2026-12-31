# 01. 项目概述与核心架构不变量

## 1.1 背景与设计定位

证券交易中台系统（订单管理系统 OMS、盘中实时资金与持仓风控、执行路由系统 EMS、日内清算与穿透式合规审计）同时面临以下严苛挑战：

1. **亚微秒级确定性低延迟**：从网关收单、验资验券预冻结到生成报盘事件，热路径需要零动态内存分配（Zero-Allocation）、零虚函数分派与无锁持久化。
2. **100% 可重放与无分叉主备容灾**：主节点在任意指令周期被 `SIGKILL` 或宿主机断电重启后，热备节点（Hot-Standby）必须在亚毫秒级接管业务，且内存中的资金、持仓、活跃订单、网关去重序号与挂单超时定时器必须与已提交历史 **逐比特一致**，绝不允许发生重复向交易所发单或漏单。
3. **穿透式监管审计（Penetrative Audit）**：每一笔外部网关输入（哪怕是网关重连重传的废单、跳号包或损坏帧）都必须在持久化日志中留下不可篡改的因果审计轨迹，支持按命令序号 $O(1)$ 追溯其产出的全部状态变更事件。

底层的 `mmapq-cpp` 提供了基于 Linux `MAP_SHARED` 共享内存映射文件的持久化解耦队列原语：
- `mmapq::IndexedQueue`：支持最多 256 个并发 Appender 无锁写入、全局严格单调定序的单消息队列；
- `mmapq::IndexedBatchQueue`：支持事务级原子批量提交（All-or-Nothing）的批处理队列。

`NanoEventSourcing`（命名空间 `nes`）构建于 `mmapq-cpp` 之上，吸收了 **LMAX Disruptor** 与 **Algoteq Elara** 的事件溯源工程范式，将底层持久化队列升华为一套**完整的输出复制型（Output-Replicated）确定性状态机执行框架**。

---

## 1.2 为什么选择“输出复制型（Output-Replicated）”事件溯源？

在传统基于“输入复制（Input-Replicated / Command-Sourced）”的状态机中，主节点和备节点各自独立消费 `CommandQueue` 并独立运行业务逻辑。一旦业务逻辑中引入任何细微的非确定性（例如读取系统时钟 `clock_gettime`、容器哈希遍历顺序差异、软件版本小升级或中途异常），主备内存状态便会永久分叉（State Divergence）。

`NanoEventSourcing` 采用严格的 **双队列输出复制型架构（CommandQueue $\rightarrow$ Single Leader $\rightarrow$ EventQueue）**：

- **一切非确定性在 `CommandProcessor`（唯一主节点）处终结**：多网关并发争抢写入的先后顺序、逻辑时钟推进值（`event_time_ns`）、新分配的内部订单号（`order_id`）、网关重复包拦截决议、到期定时器的触发时机，全部由唯一的 `CommandProcessor` 决议，并固化为确定性的领域事件或系统事件写入 `EventQueue`。
- **所有状态副本仅折叠 `EventQueue`**：无论是 `CommandProcessor` 自身的内存状态、`EventFollower` 只读查询副本、`StandbyNode` 热备节点、`SnapshotCoordinator` 快照归档进程，还是离线 `ReplayHarness`，都通过**完全相同的纯函数 `EngineState<App>::apply_single_event`** 折叠 `EventQueue`。只要 `EventQueue` 中的字节序列相同，所有节点的内存摘要（`full_digest`）在数学上必然 100% 一致。

---

## 1.3 系统总体数据流拓扑

```mermaid
flowchart TD
    subgraph Ingress["上游接入层 (多进程/多线程无锁并发写入, 最多 256 Appenders)"]
        GW1["FIX / 柜台交易网关<br/>CommandSender (source_id = 1..K)"]
        GW2["行情 / 风控管理席位<br/>CommandSender (source_id = M)"]
        TD["TimeDriver 按需脉冲源<br/>SystemCmd::AdvanceTime"]
    end

    GW1 -->|append| CQ
    GW2 -->|append| CQ
    TD  -->|append| CQ

    CQ[["CommandQueue (mmapq::IndexedQueue)<br/>单消息持久化队列 · 全局严格定序 cmd_index = 0, 1, 2..."]]

    CQ -->|"IndexedPoller (仅活跃 Leader 消费)"| CP

    subgraph Leader["CommandProcessor&lt;App&gt; (持有内核排他锁 leader.lock + leader.lease)"]
        CP["1. 校验 CommandHeader (32B) & 硬件 CRC32C<br/>2. SourceSequenceTracker 校验 (source_id, source_seq) 幂等/连续性<br/>3. 推进 DeterministicClock & 触发到期 TimerHeap 定时器<br/>4. 调用 App::process_command(const State&, ctx, cmd, emitter)<br/>5. EventEmitter 原地写 BatchWriter 并实时调用 apply_event 同步折叠<br/>6. 补齐空操作审计事件 & 标记 EndOfBatch & BatchWriter::commit()"]
    end

    CP -->|"IndexedBatchAppender (固定 ID = 0, 1 Cmd -> 1 Atomic Batch)"| EQ

    EQ[["EventQueue (mmapq::IndexedBatchQueue)<br/>原子事务批持久化队列 · batch_index = 0, 1, 2..."]]

    EQ -->|实时跟读| OUT["OutputNode&lt;Handler&gt;<br/>交易所报盘 / 下游回报推送<br/>双槽 mmap 水位隔离 Replay 与 Live"]
    EQ -->|实时跟读| SB["StandbyNode&lt;App&gt;<br/>实时折叠热备内存状态<br/>主进程终止后亚毫秒接管 ID=0"]
    EQ -->|实时跟读| SNAP["SnapshotCoordinator&lt;App&gt;<br/>原子落盘 snap_&lt;N&gt;.nes<br/>双队列协同归档与冷备回收"]
    EQ -->|离线随机读/扫描| CTL["nes-ctl / LogVerifier / ReplayHarness<br/>O(1) 因果溯源 · CRC 全量巡检 · 沙箱回测 Diff"]
```

---

## 1.4 五大核心正确性不变量（Core Invariants）

整个 `NanoEventSourcing` 代码库围绕以下五条不可违背的系统不变量构建：

### 不变量 1：一命令一原子批次因果律（1-Command-to-1-Batch Causality）

- 底层 `mmapq::IndexedBatchQueue` 严禁提交空批次（`message_count == 0` 返回 `InvalidArgument`）。
- 在 `NanoEventSourcing` 中，**每一条被 `CommandProcessor` 消费的 `CommandQueue` 消息（索引 `cmd_idx`），必定在 `EventQueue` 中原子提交恰好一个非空 Event Batch**：
  - 若业务 `process_command`（或前置到期定时器 `on_timer`）发射了 $M \ge 1$ 条领域事件/定时器系统事件，则这些事件封装在同一个 Batch 中，且 Batch 内每条事件的 `EventHeader::command_index` 均记录为 `cmd_idx`，最后一条事件打上 `kEvtFlagEndOfBatch` 标志（若最后一条事件的 `event_time_ns` 早于本命令决议的目标逻辑时间，还会自动追加一条 `CommandNoOp` 以精确持久化逻辑时钟水位）。
  - 若命令因帧头/CRC 损坏被拦截、因网关重复序号被幂等丢弃、因严格连续模式下跳号被拒绝，或业务处理合法但无需变更任何状态（如无到期定时器的 `AdvanceTime` 心跳），框架自动在该 Batch 中写入一条紧凑的**系统审计事件**（`SystemEvt::CommandMalformed` / `CommandDeduplicated` / `CommandSequenceGap` / `CommandNoOp`）。
- **唯一例外（纪元锚点批次）**：热备节点晋升为新 Leader 时，会额外提交一个独立的 `SystemEvt::LeaderPromoted` 单事件批次，其 `command_index` 保持等于 `last_command_index`（不消耗命令队列序号，保持 `command_index` 全流单调非递减）。
- **工程收益**：
  1. 崩溃恢复与热备接管时，只需读取已提交事件流的 `last_command_index`，即可 $O(1)$ 精确定位 `CommandQueue` 的恢复游标 `last_command_index + 1`，无需全表扫描对齐；
  2. `CausalLookup` 可通过线性偏移预测实现 **1 次随机读 $O(1)$ 穿透式因果查询**；
  3. 满足金融监管“每笔网关输入（含废单与重传）必有审计落盘结果”的铁律。

### 不变量 2：状态纯折叠与单向修改律（State-is-Fold-of-Events）

- 编译期通过 C++23 `EventSourcedApp` Concept 强制约束：
  - `process_command(const State&, ...)` 与 `on_timer(const State&, ...)` **仅接收 `const State&` 只读引用**，业务决策代码在语法层面无法直接篡改内存状态；
  - `apply_event(State&, const EventContext&, EventFrameView) noexcept` 是**唯一**允许修改 `State&` 的入口，且必须标记为 `noexcept` 纯内存确定性运算。
- **单命令多事件实时可见性**：当一条命令连续发射多个相互依赖的事件时（例如一笔买单先触发 GTD 定时器到期解冻资金，再执行新订单验资冻结，或市价单连续撮合多档挂单），`EventEmitter::emit()` 在 `BatchWriter` 共享内存中原地序列化事件后，**立即同步调用 `apply_single_event`** 更新内存状态。因此后续步骤通过 `const State&` 读取到的是已精确反映前序事件的最新状态。

### 不变量 3：半批次写失败的内存脏状态自愈律（Dirty-Batch Self-Healing）

- 若进程在命令处理中途遭遇 `SIGKILL` 或断电，尚未调用 `BatchWriter::commit()` 的半开批次对所有下游读者完全不可见，进程重启后从已提交日志恢复即可天然回滚。
- **存活进程的边界陷阱**：假如进程**并未崩溃**，而是在同一条命令发射了第 1 个事件（已实时折叠进内存 `State`）后，发射第 2 个事件时遇到底层 `mmap` 文件扩容超时（`ErrorCode::TimedOut`）或业务返回错误，`BatchWriter` 析构会自动丢弃（`discard`）未提交的事件，但此时**内存状态已经比磁盘已提交日志多走了半步**！
- **自愈防护机制**：`CommandProcessor` 维护 `batch_mutated_state` 追踪位与 `EngineHealth` 状态机。一旦某次 `step()` 在修改了任何引擎/业务内存状态（包括逻辑时钟推进）后未能完成 `commit()`，引擎立即将自身标记为 `EngineHealth::NeedsRebuild`，拒绝后续一切 `step()` 调用（返回 `ErrorCode::EngineNeedsRebuild`），直至调用 `recover_from_committed()` 从最新持久化快照 + 已提交 `EventQueue` 重新构建出干净一致的内存状态（`CommandProcessor::run()` 主循环对可重试超时错误默认自动执行该自愈重建）。

### 不变量 4：内核级单写者锁与防脑裂前置律（Kernel-Backed Single-Leader Precondition）

- 底层 `mmapq::admin::release_dead_appender_id` 仅负责清除共享内存中的 Appender 占用位，**不负责检查原持有进程是否真的死亡**。如果原 Leader 只是因缺页中断、GC 或运维误发 `SIGSTOP` 而暂停，热备节点一旦强行释放并抢占同一个 `leader_appender_id`（默认 `0`），就会导致双写者同时写入同一条共享内存 Lane，彻底破坏已提交事件历史。
- `NanoEventSourcing` 建立双层防脑裂屏障：
  1. **Linux 内核文件锁层**：所有 Leader 在接触 `EventQueue` 写端前，必须以 `O_CREAT | O_RDWR | O_CLOEXEC` 打开 `<workspace>/leader.lock` 并获取非阻塞排他锁 `flock(fd, LOCK_EX | LOCK_NB)`。只要旧 Leader 进程在内核态尚未彻底销毁（哪怕处于 `SIGSTOP` 冻结态），fd 就不会关闭，`flock` 必定返回 `EWOULDBLOCK`，热备节点绝对不会误判晋升；而一旦旧 Leader 被 `SIGKILL` 强杀，内核立即回收 fd 释放文件锁，零租约等待开销。
  2. **`/proc` 进程身份二次核验层**：Leader 获锁后原子写入 56 字节的 `<workspace>/leader.lease`（含 `pid`、从 `/proc/<pid>/stat` 第 22 字段提取的进程启动时间戳 `starttime_ticks`、纪元代数 `incarnation` 与硬件 CRC32C）。新 Leader 或 `nes-ctl release-leader` 在释放旧 Appender ID 前，还会二次核对 `/proc/<old_pid>/stat` 的 `starttime_ticks`，即使有人在磁盘上误删了 `leader.lock` 文件导致 inode 变化，也能识别出存活旧主并立即中止（返回 `ErrorCode::LiveLeaderDetected`）。

### 不变量 5：外部副作用持久化水位隔离律（Watermark-Isolated External Side Effects）

- `apply_event` 严禁执行任何网络发包、数据库写入或外部系统调用；所有对外副作用（如向沪深京交易所发单、向下游柜台推送成交回报）必须通过独立的 `OutputNode` 执行。
- `OutputNode` 为每个外部通道维护一个 128 字节 `MAP_SHARED` A/B 双槽乒乓持久化的水位文件 `<workspace>/checkpoints/<name>.chk`。仅当 `batch_index > acked_batch_index` 时才以 `DeliveryPhase::Live` 触发真实外部发送；小于等于水位的历史批次一律标记为 `DeliveryPhase::Replay`（或通过 `skip_replay_batches = true` 直接跳过），从架构根源杜绝进程重启或快照追赶时重复向交易所报单。

---

## 1.5 工作空间目录布局约定（Workspace Directory Layout）

一个标准的 `NanoEventSourcing` 工作空间目录（由 `nes::WorkspaceConfig{dir}` 管理）在运行期的磁盘文件组织如下：

```text
<workspace_dir>/
├── leader.lock                     # 单主排他锁文件 (O_CLOEXEC + flock, 永不 unlink 以防 inode 竞态)
├── leader.lease                    # 当前活跃 Leader 租约元数据 (56B 二进制 + CRC32C: pid, starttime, incarnation)
├── snapshotter.lock                # SnapshotCoordinator 全局唯一归档进程排他锁
├── commands*                       # CommandQueue (mmapq::IndexedQueue 队列元数据与分段数据文件)
├── events*                         # EventQueue (mmapq::IndexedBatchQueue 批队列元数据与分段数据文件)
├── snaps/                          # 确定性状态快照目录
│   ├── snap_0.nes                  # (可选) 创世快照
│   ├── snap_65536.nes              # 包含 [0, 65536) 全部事件折叠结果的原子快照 (下一个待读 batch = 65536)
│   └── snap_131072.nes             # 最新快照 (默认保留最近 keep_count = 2 份, 自动清理孤儿 .tmp.*)
└── checkpoints/                    # OutputNode 外部副作用持久化水位目录
    ├── exchange_router.chk         # 交易所报盘通道双槽乒乓水位文件 (128B: 2 x 64B Cache-Line Slots)
    └── clearing_feed.chk           # 清算回报推送通道双槽乒乓水位文件 (128B)
```

> [!IMPORTANT]
> `leader.lock` 与 `snapshotter.lock` 在锁释放时只执行 `flock(LOCK_UN)` 与 `close(fd)`，**绝不调用 `unlink` 删除文件**。这是 Linux 文件锁工程实践的关键安全准则：若删除锁文件，并发探测进程可能在旧 inode 上获锁，而新进程创建同名新 inode 再次获锁，从而破坏互斥性。

---

## 1.6 核心技术特性一览

| 维度 | `NanoEventSourcing` 实现规格 |
| :--- | :--- |
| **操作系统与架构** | Linux 专属（x86-64 / ARM64，Little-Endian，`static_assert` 编译期校验） |
| **C++ 标准与形态** | C++23 Header-Only 核心库（`nes::core` INTERFACE Target）+ `nes-ctl` 运维 CLI |
| **异常与 RTTI 依赖** | 零异常、零 RTTI 依赖，全面使用 `nes::Result<T>`（`std::expected<T, nes::Error>`），原生通过 `-fno-exceptions -fno-rtti` 编译与测试 |
| **热路径内存分配** | 稳态 `0` 堆分配（`FramedCommand` 栈帧 / 4 KiB 栈缓冲、`BatchWriter::append_reserved` 原地序列化、预分配 `SourceSequenceTracker` 与 `TimerHeap`） |
| **数据完整性校验** | x86 SSE4.2 (`_mm_crc32_u64`) / ARMv8 (`__crc32cd`) 硬件加速 CRC32C（带运行时 CPU 特性探测与查表软件回退），覆盖命令帧、事件帧、租约文件、水位槽与快照头/体 |
| **一致性摘要算法** | 内置确定性 64 位滚动哈希 `RollingHasher64`（XXH64 素数混合 + SplitMix 雪崩终结），支持跨节点在线状态与离线重放逐比特一致性核对 |
