# 04. 应用契约与确定性执行引擎

本章对应头文件：`include/nes/config.hpp`、`include/nes/application.hpp`、`include/nes/sender.hpp`、`include/nes/emitter.hpp`、`include/nes/processor.hpp` 与 `include/nes/follower.hpp`。

---

## 4.1 工作空间配置器（`nes::WorkspaceConfig`）

`WorkspaceConfig` 是贯穿整个框架所有节点（`CommandSender`、`CommandProcessor`、`EventFollower`、`OutputNode`、`SnapshotCoordinator`、`StandbyNode`、`LogVerifier`）的统一配置构建器，采用链式（Fluent Builder）API 设计。

### 4.1.1 配置参数与默认值全表

| Builder 方法 | 参数类型 | 默认值 | 作用说明 |
| :--- | :--- | :--- | :--- |
| `WorkspaceConfig(dir)` | `std::filesystem::path` | （必填） | 工作空间根目录路径 |
| `.command_queue_name(name)` | `std::string_view` | `"commands"` | `CommandQueue` 在工作空间下的队列基础名 |
| `.event_queue_name(name)` | `std::string_view` | `"events"` | `EventQueue` 在工作空间下的队列基础名 |
| `.command_geometry(region, ring, max_file)` | `int32_t, int32_t, int64_t` | `mmapq` 默认值 | 单独设置 `CommandQueue` 的映射分区大小、Ring 深度与单文件最大字节数 |
| `.event_geometry(region, ring, max_file)` | `int32_t, int32_t, int64_t` | `mmapq` 默认值 | 单独设置 `EventQueue` 的几何参数 |
| `.queue_geometry(region, ring, max_file)` | `int32_t, int32_t, int64_t` | `mmapq` 默认值 | 同时为双队列设置相同的几何参数 |
| `.regions_to_map_ahead(count)` | `int32_t` | `mmapq` 默认值 | 后台预映射（Map-Ahead）的分区数量，降低跨文件边界尾延迟 |
| `.timeout(duration)` | `std::chrono::nanoseconds` | `mmapq` 默认值 | 底层 `mmapq` 映射与扩容操作的超时上限 |
| `.archivable(enabled)` | `bool` | `true` | 是否开启双队列归档支持（生产日内滚动回收建议保持 `true`） |
| `.leader_appender_id(id)` | `uint8_t` | `0` | `CommandProcessor` 写入 `EventQueue` 使用的固定专属 Appender ID（`0..255`） |
| `.enable_crc32c(enabled)` | `bool` | `true` | 是否在发送/发射时计算并在读取/重放时校验硬件 CRC32C |
| `.sequence_policy(policy)` | `SequencePolicy` | `MonotonicDedup` | 网关来源序号校验策略（`Unchecked` / `MonotonicDedup` / `StrictContiguous`） |
| `.sparse_source_capacity(cap)` | `std::size_t` | `4096` | `source_id >= 1024` 稀疏网关表预分配容量（传 `0` 禁用稀疏表） |
| `.max_timers_capacity(cap)` | `std::size_t` | `65536` | `TimerHeap` 预分配的最大并发活跃定时器容量 |
| `.max_timers_per_command(count)` | `std::size_t` | `1024` | 单条命令（或单次时钟脉冲）最多连续触发的到期定时器数量上限，防止长尾毛刺 |
| `.snapshot_keep_count(count)` | `std::size_t` | `2` | 快照 GC 默认至少保留的最新完整快照份数（最小自动钳制为 `1`） |
| `.runtime(rt)` / `.write_runtime` / `.read_runtime` | `const mmapq::Runtime*` | `nullptr` | 绑定自定义 `mmapq::Runtime` 后台异步预映射线程池 |

> [!WARNING]
> 同一个工作空间的所有进程在打开同一个队列时，`ring_size`、`region_size`、`max_file_size` 与 `archivable` 必须保持一致，否则底层 `mmapq` 会返回 `ErrorCode::SchemaMismatch`。

---

## 4.2 静态多态应用契约（`nes::EventSourcedApp` Concept）

为彻底消除热路径虚函数表（vtable）间接跳转与指针追逐，`NanoEventSourcing` 使用 C++23 `EventSourcedApp` Concept 在编译期绑定业务状态机并允许编译器跨层完全内联：

```cpp
template <typename App>
concept EventSourcedApp = requires(
    App& app,
    const typename App::State& const_state,
    typename App::State& mut_state,
    const CommandContext& cmd_ctx,
    CommandFrameView cmd_frame,
    const TimerContext& timer_ctx,
    const TimerEntry& timer_entry,
    const EventContext& evt_ctx,
    EventFrameView evt_frame,
    EventEmitter<App>& emitter,
    SnapshotWriter& snap_writer,
    SnapshotReader& snap_reader)
{
    typename App::State;

    { app.apply_event(mut_state, evt_ctx, evt_frame) } noexcept -> std::same_as<void>;
    { app.process_command(const_state, cmd_ctx, cmd_frame, emitter) } -> std::same_as<Result<void>>;
    { app.on_timer(const_state, timer_ctx, timer_entry, emitter) } -> std::same_as<Result<void>>;

    { app.save_snapshot(const_state, snap_writer) } -> std::same_as<Result<void>>;
    { app.load_snapshot(mut_state, snap_reader) } -> std::same_as<Result<void>>;
    { app.reset_state(mut_state) } noexcept -> std::same_as<void>;
    { app.state_digest(const_state) } noexcept -> std::same_as<uint64_t>;
};
```

### 七大成员函数实现规范

1. **`apply_event(State& mut_state, const EventContext& evt_ctx, EventFrameView evt_frame) noexcept`**：
   - **唯一状态修改器**，必须 `noexcept` 且完全确定性。
   - **禁止事项**：禁止调用 `clock_gettime` / `rand()`、禁止读取外部可变全局变量、禁止执行网络/磁盘/日志阻塞 I/O、禁止依赖未排序哈希表（如 `std::unordered_map`）的迭代顺序产出外部可见值。
   - `evt_ctx` 提供：`batch_index`、`command_index`、`event_index_in_batch`、`payload_version`、`source_id`、`source_seq`、`event_time_ns`。
2. **`process_command(const State& const_state, const CommandContext& cmd_ctx, CommandFrameView cmd_frame, EventEmitter<App>& emitter)`**：
   - **业务命令决策入口**。通过只读 `const_state` 校验业务前置条件（如账户余额、持仓、风控额度、价格笼子），然后调用 `emitter.emit(...)`、`emitter.schedule_*` 或 `emitter.cancel_timer(...)`。
   - **业务拒单 vs 框架错误**：对于业务层面的拒绝（如余额不足、订单不存在），**应当返回 `Result<void>{}`（成功）并显式 `emitter.emit(OrderRejectedEvt{...})`**（或什么都不发射，由引擎自动补记 `CommandNoOp`），使该命令正常推进消费游标；唯有遇到底层队列超时或不可恢复异常时才返回 `std::unexpected(err)`（这将中止当前 `step()` 并暂停推进 `CommandQueue` 游标）。
   - `cmd_ctx` 提供：`command_index`、`appender_id`、`source_id`、`source_seq`、`ingress_time_ns`、`logical_time_ns`（已推进并触发完前置定时器后的当前确定性逻辑时间）。
3. **`on_timer(const State& const_state, const TimerContext& timer_ctx, const TimerEntry& timer_entry, EventEmitter<App>& emitter)`**：
   - **确定性定时器到期回调**。在框架发射 `SystemEvt::TimerFired` 更新完 `TimerHeap` 之后紧接着调用，`timer_ctx.logical_time_ns` 精确等于本次触发时刻。可自由调用 `emitter.emit(...)` 产出衍生领域事件（例如 GTD 订单到期自动撤单 `OrderExpiredEvt` 或竞价阶段切换事件）。
4. **`save_snapshot` / `load_snapshot` / `reset_state` / `state_digest`**：
   - `reset_state` 将 `State` 恢复至创世初始态（`batch_index == 0` 前的状态）。
   - `save_snapshot` 与 `load_snapshot` 使用 `SnapshotWriter` / `SnapshotReader` 按固定顺序读写 `State`（注意：`load_snapshot` 结束时必须精确读完写入的所有字节，若 `app_reader.exhausted() == false`，`SnapshotStore` 会判定为 `ErrorCode::SnapshotCorrupt`）。
   - `state_digest` 使用 `nes::detail::RollingHasher64` 按确定性顺序计算业务内存状态的 64 位指纹。`SnapshotStore::load` 在反序列化完成后会自动比对 `state_digest(loaded_state) == hdr.app_state_digest`，不一致直接报错 `ErrorCode::SnapshotDigestMismatch`！

---

## 4.3 生产端命令投递器（`nes::CommandSender`）

每个上游接入网关线程（如 FIX 会话接收线程、柜台网关适配器、行情风控席位）应当独立持有一个 `CommandSender` 实例（对应 `CommandQueue` 中一条独立的无锁 `IndexedAppender` Lane，最多支持 256 个并发活跃 Appender）：

```cpp
// 动态分配空闲 Appender ID（常规网关推荐）
auto gw_sender = nes::CommandSender::create(cfg, /*default_source_id=*/101).value();

// 或绑定固定 Appender ID（需管理端自行保证单活）
auto fixed_sender = nes::CommandSender::create(cfg, /*default_source_id=*/102, /*fixed_appender_id=*/5).value();
```

### 零堆分配内存路径设计

- **定长且 `alignof(T) <= 8` 的 `TrivialPayload`**：`sender.send(msg, source_seq, ingress_time_ns)` 在栈上构造 `FramedCommand<T>`，直接一步写入共享内存，`0` 堆分配、`0` 额外缓冲拷贝。
- **变长 `PayloadCodec` 或 `send_raw`**：
  - 若 `sizeof(CommandHeader) + payload_size <= 4096`（`kStackScratchBytes`），直接在 **4 KiB 栈缓冲区**中完成序列化与 CRC32C 计算后一步写入共享内存；
  - 若超大负载超过 4 KiB，复用 `CommandSender` 构造时已预分配（`reserve(65536)`）的成员变量 `scratch_buf_`，稳态运行依然保持 **零 `malloc/free`**。
- 所有 `send*` 方法在成功时返回该命令在 `CommandQueue` 中分配的全局定序索引 `Result<int64_t>`。

---

## 4.4 原地事务发射与同步折叠器（`nes::EventEmitter<App>`）

`EventEmitter<App>` 仅在 `CommandProcessor` 执行单条命令的生命周期内在栈上构造，并作为引用传递给 `process_command` 和 `on_timer`。

### 核心方法一览

| 方法签名 | 说明 |
| :--- | :--- |
| `Result<void> emit(const T& event_msg) noexcept` | 发射满足 `TrivialPayload` 的领域事件 |
| `Result<void> emit_with_codec<C, T>(const T& event_msg) noexcept` | 使用自定义 `PayloadCodec<C, T>` 原地编码发射领域事件 |
| `Result<void> emit_raw(uint32_t msg_type, uint16_t ver, std::span<const std::byte> bytes) noexcept` | 发射原始字节流领域事件（`msg_type < 0xFFFF'0000`） |
| `Result<void> schedule_one_shot(id, deadline_ns, type, ud0, ud1) noexcept` | 在当前事务内注册或覆盖（Upsert）单次确定性定时器 |
| `Result<void> schedule_periodic(id, first_deadline_ns, interval_ns, type, ud0, ud1) noexcept` | 在当前事务内注册或覆盖周期性确定性定时器 |
| `Result<void> schedule_timer(const TimerEntry& spec) noexcept` | 通过完整 `TimerEntry` 注册或覆盖定时器 |
| `Result<bool> cancel_timer(uint64_t timer_id) noexcept` | 若 `timer_id` 存在则发射 `TimerCancelled` 并返回 `true`，不存在则无操作返回 `false` |
| `uint64_t logical_time_ns() const noexcept` | 查询当前确定性逻辑时钟（纳秒） |
| `uint16_t emitted_count() / domain_emitted_count() const noexcept` | 查询当前 Batch 已发射的总事件数 / 领域事件数 |

### 为什么 `emit()` 能够做到“原地写入 + 实时可见”？

每次调用 `emitter.emit(ev)` 时，内部依次执行以下 4 个原子化微步骤：
1. 调用 `batch_writer_.append_reserved(sizeof(EventHeader) + body_size)`，直接在 `EventQueue` 的未提交 `MAP_SHARED` 区域切出一块连续内存 `slot_buf`；
2. 将业务负载直接编码到 `slot_buf.subspan(48)`，填充前 48 字节 `EventHeader`（含硬件 CRC32C），并缓存 `last_flags_byte_` 指针以便在 `commit()` 前零拷贝原地打上 `kEvtFlagEndOfBatch` 位；
3. 将 `batch_mutated_state_` 置为 `true`；
4. 立即在 `slot_buf` 上构造 `EventFrameView` 并同步调用 `engine_state_.apply_single_event(app_, batch_index_, frame)`，实时更新 `DeterministicClock`、`SourceSequenceTracker`、`TimerHeap` 或调用 `app.apply_event(app_state, ...)`。

因此，如果 `process_command` 在一行代码发射了 `OrderAcceptedEvt`（冻结了 300,000 元资金），下一行代码紧接着通过 `const State&` 读取 `state.accounts.at(id).available_cash` 时，看到的是**已经扣减了 300,000 元的最新余额**！

---

## 4.5 单主确定性引擎（`nes::CommandProcessor<App>`）

### 4.5.1 启动恢复五步序列（Events-First Recovery）

调用 `CommandProcessor<App>::create(cfg, app)` 时，严格按照“**先锁单主 $\rightarrow$ 先重放已提交事件流恢复状态 $\rightarrow$ 再对齐命令游标**”的顺序执行：

```mermaid
sequenceDiagram
    participant App as Caller
    participant Lock as leader.lock / leader.lease
    participant EQ as EventQueue & SnapshotStore
    participant CQ as CommandQueue

    App->>Lock: 1. ExclusiveFileLock::try_acquire(leader.lock, O_CLOEXEC | LOCK_EX | LOCK_NB)
    App->>Lock: 读取旧 leader.lease (若存在)
    App->>EQ: 2. 创建临时 EventQueue Poller -> position_and_load_snapshot(S)
    App->>EQ: catch_up_to_end() 折叠 [S, EndOfStream) 全部已提交 Event Batches
    App->>Lock: 3. 核验旧 lease PID 在 /proc 已消亡 -> 回收孤儿 ID -> create_appender_with_id(0)
    App->>EQ: appender.join_completed_open_batch() (清理崩溃遗留半开批次句柄，绝不提交脏数据)
    App->>Lock: 推进 incarnation = max(state, prev_lease) + 1 并原子落盘新 leader.lease
    App->>CQ: 4. 创建 CommandQueue Poller -> move_to_index(last_command_index + 1)
    Note over CQ,App: 若 last_command_index + 1 < cmd_poller.start_index()<br/>立即返回 ErrorCode::CommandLogTruncated 拒绝带病启动！
```

### 4.5.2 稳态单步执行流水线（`processor.step()`）

每次调用 `processor.step()` 最多从 `CommandQueue` 消费 1 条命令并向 `EventQueue` 提交 1 个原子 Batch：

1. **健康门禁检查**：若 `health() != EngineHealth::Healthy`，立即拒绝执行并返回 `ErrorCode::EngineNeedsRebuild`。
2. **开启未提交事务**：`auto batch = evt_appender_.start_batch()`。
3. **阶段一：帧头与 CRC32C 预检**：调用 `CommandFrameView::parse`。**注意必须在信任 `ingress_time_ns` 或 `source_seq` 之前先验帧**！若帧损坏，绝不污染逻辑时钟或去重序号表，直接向 Batch 写入一条 `SystemEvt::CommandMalformed` 并提交。
4. **阶段二：来源序号幂等去重与跳号检查**：调用 `dedup.check(source_id, source_seq, policy)`：
   - 若返回 `Duplicate`：发射 `SystemEvt::CommandDeduplicated{last_seen_seq}` 并提交 Batch；
   - 若返回 `Gap`：发射 `SystemEvt::CommandSequenceGap{expected_seq}` 并提交 Batch。
5. **阶段三：推进逻辑时钟并触发到期定时器**：
   - 计算目标决策时间 `command_decision_time_ns = max(prev_clock_ns, target_time_ns)`；
   - 循环弹出 `TimerHeap` 中所有 `deadline_ns <= command_decision_time_ns` 的定时器（受 `max_timers_per_command` 保护）：每弹出一个，先将逻辑时钟推至 `max(floor_ns, due_entry.deadline_ns)`，发射 `SystemEvt::TimerFired`，再调用 `app.on_timer(...)`；
   - 定时器全部处理完后，将逻辑时钟推进到 `command_decision_time_ns`。
6. **阶段四：执行命令主体**：
   - 若是 `SystemCmd::AdvanceTime`：若尚未发射事件或末条事件时间小于 `command_decision_time_ns`，补发 `CommandNoOp{TimePulseNoExpiredTimers}` 并提交；
   - 若是其他未知 `is_system()` 命令：记录 `CommandMalformed` 并提交；
   - 若是业务命令：构造 `CommandContext` 调用 `app.process_command(const_state, cmd_ctx, *parsed_cmd, emitter)`。
7. **阶段五：补齐非空批次与逻辑时钟锚点并原子提交**：
   - 若 `emitted_count() == 0` 或 `last_emitted_time_ns() < command_decision_time_ns`，自动补发 `CommandNoOp{HandlerEmittedNothing}`；
   - 原地置位末条事件的 `kEvtFlagEndOfBatch` 标志，调用 `batch.commit()` 一次性对所有下游读者发布整个 Batch！

### 4.5.3 半批次失败的脏状态自愈（`EngineHealth::NeedsRebuild`）

如果在上述阶段三、四、五中，`batch_mutated_state == true`（内存时钟、`TimerHeap`、`SourceSequenceTracker` 或 `App::State` 已发生变更），但随后因为底层 `mmap` I/O 超时或 `process_command` 返回 `std::unexpected` 导致未能执行 `batch.commit()`：

- `BatchWriter` 局部变量析构时自动放弃未提交的共享内存写入，且 `cmd_poller_` 回调返回 `NextMove::Stop`（游标停留在当前 `cmd_idx` 不前进）；
- `CommandProcessor` 自动将 `health_` 置为 `EngineHealth::NeedsRebuild`；
- 恢复方式：
  - 手动单步模式下：调用 `processor.recover_from_committed()`，引擎会重新从最新快照 + 已提交 `EventQueue` 重建一套干净的 `EngineState<App>`，重置 `cmd_poller_` 到 `last_command_index + 1`，并将 `health_` 恢复为 `EngineHealth::Healthy`，随后即可安全重试 `step()`；
  - `processor.run(stop_token, on_idle, /*auto_heal_on_retryable_error=*/true)` 主循环模式下：若触发 `NeedsRebuild` 的错误满足 `err.is_retryable()`（即 `TimedOut` 或 `NotReady`），主循环会自动调用 `recover_from_committed()` 完成自愈并无缝重试当前命令！

---

## 4.6 实时只读投影副本（`nes::EventFollower<App>`）

当系统需要挂载独立的实时查询节点（如盘中风控大屏、REST/gRPC 持仓查询网关、行情衍生指标计算器）而不想干扰 `CommandProcessor` 核心线程时，可在任意独立线程或独立进程中启动 `EventFollower<App>`：

```cpp
CounterApp query_app{};
auto follower = nes::EventFollower<CounterApp>::create(cfg, query_app).value();

// 方式 A：一次性追平当前所有已提交批次
uint64_t applied = follower.catch_up().value();

// 方式 B：单步轮询并查看状态
auto status = follower.step().value();
// FollowerStepStatus::Advanced | EndOfStream | RebasedSnapshot

// 随时零锁读取本地折叠的精确状态与一致性摘要
const auto& view_state = follower.state();
uint64_t digest = follower.full_digest();
```

`EventFollower` 不持有任何写锁，完全无锁地共享读取 `EventQueue` 内存映射页；即使消费速度慢于 `SnapshotCoordinator` 归档速度导致游标落后，也会自动加载最新 `snap_<S>.nes` 快照无缝追平（返回 `FollowerStepStatus::RebasedSnapshot`，详见第 07 章）。
