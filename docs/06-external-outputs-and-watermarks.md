# 06. 外部副作用隔离与持久化水位控制

本章对应头文件：`include/nes/output.hpp`。

---

## 6.1 为什么要将外部副作用（Side Effects）彻底剥离出核心状态机？

在证券交易中台架构中，最严重的生产事故之一是**重启重放导致的重复报单**：

- 假设业务逻辑错误地在 `apply_event`（甚或 `process_command`）中调用了向沪深交易所发送 TCP/STEP/FIX 报单包的接口；
- 当进程崩溃重启、热备节点从快照追赶重放，或运维运行离线审计重放时，历史已提交的 `OrderAcceptedEvt` 会被再次折叠——如果外部 I/O 混在状态机内部，系统就会把上午已经成交的历史订单**原封不动再向交易所发一遍**！

`NanoEventSourcing` 通过 **`OutputNode<Handler>` + `OutputCheckpointFile`** 建立严格的副作用防火墙：
1. 核心引擎（`CommandProcessor` / `StandbyNode` / `EventFollower`）只做纯内存计算与 `mmap` 日志持久化，**零网络调用**；
2. 每一个需要对外部世界产生副作用的下游适配器（交易所报盘路由、银证转账网关、下游柜台成交推送、Kafka/数据库落库器）都作为独立的 `OutputNode` 实例运行，拥有各自专属的持久化确认水位文件 `<workspace>/checkpoints/<name>.chk`。

---

## 6.2 A/B 双槽乒乓持久化水位文件（`nes::OutputCheckpointFile`）

传统基于文本文件或 `write()` 覆写单文件的检查点方案存在两个致命缺陷：① 每次确认一次发单都要走系统调用或 `fsync` 临时文件替换，延迟高达数十微秒；② 原地覆写过程中若遭遇断电或 `SIGKILL`，检查点文件损坏半截，重启后无法获知最后一条已发出的批次。

`OutputCheckpointFile` 采用 **128 字节 `MAP_SHARED` 双缓存行乒乓槽位（Ping-Pong Double-Buffered Slots）** 设计，将单次热路径 Ack 持久化开销压缩至**纳秒级内存原子写**，同时保证任意时刻崩溃 100% 不损坏历史水位！

### 6.2.1 `CheckpointSlot` 内存布局（64 Bytes = 1 CPU Cache Line）

文件固定由 `slots_[0]`（偏移 `0..63`）与 `slots_[1]`（偏移 `64..127`）两个 `alignas(64)` 槽位组成：

```text
Offset  Size  Type       Field                 Description
------  ----  ---------  --------------------  --------------------------------------------------
0       8     uint64_t   generation            单调递增代数 (0 = 正在写入/未初始化无效态, >=1 有效)
8       8     int64_t    acked_batch_index     已完成外部确认的最大 EventQueue batch_index (初始 -1)
16      8     int64_t    acked_command_index   该 Batch 对应的 command_index (初始 -1)
24      8     uint64_t   updated_time_ns       确认时刻的墙上时间戳 (ns)
32      4     uint32_t   magic                 固定魔数 0x4B48434E ('NCHK')
36      4     uint32_t   crc32c                前 36 字节 [0..36) 的硬件 CRC32C 校验和
40      24    uint8_t[]  pad[24]               显式清零填充至 64 字节，独占整条 CPU Cache Line
```

### 6.2.2 无锁崩溃安全更新与无撕裂读取协议

- **写入端（`record_ack` 乒乓切换）**：
  假设当前活跃槽位为 `active_slot_ = 0`（代数 `G`），本次更新目标槽位为非活跃槽 `target = 1`：
  1. 在栈上构造好新槽位数据 `prepared`（`generation = G + 1`）并算好硬件 `crc32c`；
  2. 先对 `slots_[1].generation` 执行 `atomic_ref.exchange(0, memory_order_acq_rel)`——**先置零使目标槽失效**，同时建立双向内存屏障阻止编译器/CPU 将后续字段写入重排到失效屏障之前；
  3. 依次写入 `acked_batch_index`、`acked_command_index`、`updated_time_ns`、`magic`、`crc32c` 与清零 `pad`；
  4. 最后执行 `atomic_ref(slots_[1].generation).store(G + 1, memory_order_release)` **一锤定音原子发布新代数**，并将 `active_slot_` 切换为 `1`。
  - **断电/强杀安全性**：即使在第 2~3 步任意指令处进程被 `SIGKILL` 或机器断电，`slots_[1]` 因 `generation == 0`（或 CRC 不匹配）被判定为无效，重启后 `reload_latest()` 会自动采纳完好无损的 `slots_[0]`（代数 `G`）！
- **并发只读监控端（`open_ro` + `read_slot_snapshot` 类 Seqlock 乐观读）**：
  当 `SnapshotCoordinator`（检查 `pinned_output_names` 水位）或 `nes-ctl status` 跨进程并发读取 `.chk` 文件时，先以 `acquire` 读取 `gen1 = src.generation`，拷贝槽位字段，再以 `acquire` 重读 `gen2 = src.generation`；若 `gen1 != gen2` 说明恰好观测到写入端并发翻转，自动将该槽快照标记为 `generation = 0` 并采纳对侧稳定槽位，**全程无锁且完全通过 TSan 数据竞争检测**。

---

## 6.3 `OutputHandler` 契约与双阶段投递语义

接入一个外部输出通道只需定义一个满足 `nes::OutputHandler` Concept 的处理器类：

```cpp
template <typename H>
concept OutputHandler = requires(
    H& handler,
    const OutputBatchView& batch,
    const SnapshotFileHeader& snap_hdr,
    SnapshotReader& snap_reader)
{
    // 1. 重放阶段回调 (batch_index <= acked_batch_index)：仅重建本地辅助内存映射，绝不发外部 I/O！
    { handler.on_replay_batch(batch) } noexcept -> std::same_as<void>;

    // 2. 实时阶段回调 (batch_index > acked_batch_index)：执行真实外部发送，返回 Ack 或 BackpressureRetry
    { handler.on_live_batch(batch) } -> std::same_as<Result<OutputVerdict>>;

    // 3. 快照重定位回调：当启动于非零快照点或落后于归档触发追赶时，从快照 AppSection 恢复本地辅助状态
    { handler.on_rebase_snapshot(snap_hdr, snap_reader) } -> std::same_as<Result<void>>;
};
```

其中传递给回调的 `OutputBatchView` 结构包含：
- `int64_t batch_index`：当前 `EventQueue` 批次索引；
- `int64_t command_index`：触发该批次的因果命令索引；
- `uint8_t appender_id`：产出该批次的 Leader Appender ID；
- `DeliveryPhase phase`：`DeliveryPhase::Replay` 或 `DeliveryPhase::Live`；
- `std::span<const EventFrameView> events`：已预解析并通过 CRC32C 校验的批次内全部事件视图切片（复用 `OutputNode` 内部预分配 `parsed_events_` 数组，稳态零堆分配）。

---

## 6.4 有状态 Output vs 无状态 Output 的启动模式（`OutputOptions`）

```cpp
struct OutputOptions {
    std::string name{"default_output"}; // 对应 <workspace>/checkpoints/<name>.chk
    bool skip_replay_batches{false};    // 是否直接跳过已确认的历史 Replay 批次
    MissedGapPolicy missed_gap_policy{MissedGapPolicy::HaltOnMissedLiveGap};
    uint64_t msync_interval_batches{0}; // 每确认多少个 Live 批次强制执行一次 msync(MS_SYNC)，0 表示交给内核页回写
};
```

### 模式一：有状态报盘适配器（`skip_replay_batches = false`，默认）

- **典型场景**：交易所报盘网关需要在自身内存中维护一张 `internal_order_id <-> exchange_cl_ord_id` 双向路由表，以便在后续收到 `OrderExpiredEvt` 撤单事件时能查出当初报往交易所的合同号。
- **启动行为**：
  1. `OutputNode::create` 先定位到 `EventQueue` 当前起点 `S = poller.start_index()`，回调 `handler.on_rebase_snapshot(snap_hdr, app_reader)` 让适配器直接从 `snap_<S>.nes` 的应用数据段提取活跃订单表；
  2. 对于 `[S, acked_batch_index]` 区间内已对外发送过的批次，逐批调用 `handler.on_replay_batch(view)` 补齐最新内存路由表，**但不发送任何网络报文**；
  3. 一旦进入 `batch_index > acked_batch_index`，自动无缝切换为调用 `handler.on_live_batch(view)` 恢复真实报盘！

### 模式二：无状态消息转发器（`skip_replay_batches = true`）

- **典型场景**：每个事件自身已携带完备字段（自包含消息），例如成交回报广播推送、审计流水落库转发器。
- **启动行为**：若 `acked_batch_index >= start_index`，启动时直接调用 `poller.move_to_index(acked_batch_index + 1)` **一步跳到未发送的第一条实时批次**，哪怕磁盘上有数百万条历史事件也能在微秒级零等待起跑！

---

## 6.5 零丢单背压重试控制（`OutputVerdict::BackpressureRetry`）

当下游交易所前置机 TCP 发送滑动窗口满（`EAGAIN`）或网络连接短暂闪断正在重连时，`on_live_batch(batch)` 切勿丢弃消息，也无需在回调内部死循环阻塞——只需返回 **`nes::OutputVerdict::BackpressureRetry`**：

1. `OutputNode::step()` 不会调用 `checkpoint_.record_ack(...)`，持久化水位保持在上一条已成功确认的批次；
2. 底层 `poller_.poll(...)` 回调返回 `mmapq::NextMove::Stop`，游标原地驻留在当前 `batch_index` 不前移；
3. `step()` 向外返回 `OutputStepStatus::Backpressured`（在 `OutputNode::run(stop_token, on_idle)` 中会自动触发 `on_idle()` 退避钩子，可在其中驱动异步重连或微秒级休眠）；
4. 下一次调用 `step()` 时，框架会将**完全相同的 `batch_index`** 再次投递给 `on_live_batch`，直至下游恢复并返回 `OutputVerdict::Ack`！

> [!TIP]
> 若一个 Batch 内包含多条需要对外发包的事件，建议 `on_live_batch` 先检查下游发送通道缓冲余量是否足以容纳本 Batch，或结合业务报单编号幂等性处理单 Batch 内部分发送后的重试。

---

## 6.6 落后归档断层保护策略（`MissedGapPolicy`）

如果某个 `OutputNode` 停机时间过长，在此期间 `SnapshotCoordinator`（若未将该 Output 列入 `pinned_output_names`）将 `EventQueue` 的 `start_index` 推进到了 `S`，使得 `acked_batch_index < S - 1`——这意味着区间 `(acked_batch_index, S - 1]` 内有尚未确认发送的 `Live` 事件已被归档移出热队列！

`OutputOptions::missed_gap_policy` 提供两种明确的工程处置策略：

| 策略枚举 | 行为表现 | 适用通道类型 |
| :--- | :--- | :--- |
| **`MissedGapPolicy::HaltOnMissedLiveGap`**（**默认**） | 立即中止启动或运行，返回明确错误 `ErrorCode::MissedLiveOutputGap`，绝不静默漏单，交由运维告警与人工核对冷备日志介入（生产核心通道应同时在 `SnapshotCoordinator` 中配置 `pinned_output_names` 从源头阻止越界归档！） | **交易所报盘路由、银证划转、清算过户等零漏单核心通道** |
| **`MissedGapPolicy::SkipToLatest`** | 自动调用 `on_rebase_snapshot` 加载最新快照 `snap_<S>.nes` 刷新基线状态，原子将 `.chk` 水位推进至 `S - 1` 并立即追赶最新实时事件流 | **实时监控大盘、UI 行情衍生推送等“最新状态优先、可容忍历史跳过”的非交易通道** |
