# 05. 网关幂等去重、确定性逻辑时钟与定时器

本章对应头文件：`include/nes/dedup.hpp`、`include/nes/clock.hpp`、`include/nes/timer.hpp` 与 `include/nes/system_messages.hpp`。

---

## 5.1 网关来源幂等去重子系统（`nes::SourceSequenceTracker`）

### 5.1.1 证券网关重传与跳号痛点

在实盘交易环境中，上游柜台接入网关、FIX 机构会话网关或算法总线在发生 TCP 闪断重连、主备网关切换时，标准协议行为是**重传未收到确认的最近若干条报单/撤单指令**。如果核心中台缺乏内建的、与状态快照绑定的确定性序列去重：
- 重传的买单会被当成新订单重复冻结资金并向交易所发出双倍委托；
- 若去重状态仅保存在网关进程内存或主节点临时变量中，中台主备切换后新主节点将丢失已处理的网关水位，依然会放过重传重复单。

### 5.1.2 `(source_id, source_seq)` 编号约定与三种校验策略

每条 `CommandHeader` 携带 32 位 `source_id` 与 64 位 `source_seq`：
- **豁免条件**：当 `source_id == 0` **或** `source_seq == 0` 时（例如 `TimeDriver` 发送的时钟脉冲或无需去重的内部管理指令），框架始终直接放行，不写入去重表。
- 当 `source_id > 0 && source_seq > 0` 时，由 `WorkspaceConfig::sequence_policy(...)` 决定校验行为：

| `SequencePolicy` | 接受条件 (`Accept`) | 重复判定 (`Duplicate`) | 跳号判定 (`Gap`) | 适用业务场景 |
| :--- | :--- | :--- | :--- | :--- |
| **`Unchecked`** | 任意序号均放行 | 不拦截 | 不拦截 | 上游已完成绝对去重或纯压测基准场景 |
| **`MonotonicDedup`**（**默认**） | `source_seq > last_seq` | `source_seq <= last_seq` $\rightarrow$ 发射 `SystemEvt::CommandDeduplicated{last_seq}` | 允许 `source_seq > last_seq + 1`（推进水位至 `source_seq`） | **最常用**：上游网关自身可能过滤掉静态非法废单导致序号合法跳跃，同时需严格拦截断线重传包 |
| **`StrictContiguous`** | `source_seq == last_seq + 1`（首包必须从 `1` 开始） | `source_seq <= last_seq` $\rightarrow$ 发射 `SystemEvt::CommandDeduplicated{last_seq}` | `source_seq > last_seq + 1` $\rightarrow$ 发射 `SystemEvt::CommandSequenceGap{last_seq + 1}`（**不推进** `last_seq`） | 专线直连顺序流，要求发现任何中间丢包立即拒绝并迫使上游从 `last_seq + 1` 重传补齐 |

### 5.1.3 双层零分配数据结构设计（L1 稠密数组 + 开放寻址稀疏表）

`SourceSequenceTracker<MaxDenseSources = 1024>` 针对网关编号分布进行了极致的 CPU Cache 优化：

1. **稠密快速通道（`1 <= source_id < 1024`）**：
   - 直接索引定长连续数组 `std::array<uint64_t, 1024> dense_`（总计仅占 **8 KiB**，常驻 CPU L1 Data Cache）；
   - 查询与更新均为单次数组下标读写（`~1 ns`），零哈希计算、零冲突探测、零动态分配。
   - **最佳实践**：将高频核心交易网关、成交回报网关的 `source_id` 规划在 `1 .. 1023` 区间内。
2. **稀疏扩展通道（`source_id >= 1024`）**：
   - 启动时按 `WorkspaceConfig::sparse_source_capacity(cap)`（默认 `4096`）预分配 2 的幂次大小（`bit_ceil(max(16, cap * 2))`）的线性探测开放寻址哈希表 `sparse_`，最大负载因子严格控制在 `75%`（`sparse_max_load_`）；
   - 运行期零内存分配；若接入的稀疏 `source_id` 种类超过预分配上限，`check()` 返回 `ErrorCode::SourceTableFull`。

### 5.1.4 去重水位的确定性事件折叠同步

去重表**绝不在 `check()` 阶段提前修改**，而是在 `EngineState::apply_single_event` 折叠事件时统一更新：
- 仅当事件**不是**拒绝类系统事件（`!is_rejected_command_system_event(msg_type)`，即非 `CommandDeduplicated`、`CommandSequenceGap`、`CommandMalformed`）且非 `LeaderPromoted` 时，才调用 `dedup.apply_accepted(hdr.source_id, hdr.source_seq)` 推进水位；
- `CommandProcessor`、`StandbyNode`、`EventFollower` 与 `SnapshotStore`（魔数 `'NSEQ'` `0x5145534E`）共享完全相同的折叠与快照逻辑——**主节点被 `SIGKILL` 后，热备节点接管的那一纳秒起，其内存中的每个网关去重水位与旧主生前完全一致**！

---

## 5.2 确定性逻辑时钟（`nes::DeterministicClock`）

在事件溯源状态机中，直接调用操作系统的 `clock_gettime()` 是头号确定性杀手。`NanoEventSourcing` 通过 `DeterministicClock` 将时间彻底转化为**由日志严格驱动的单调非递减状态量 `now_ns`**（单位：纳秒，通常采用 Unix Epoch 纳秒时间戳）：

1. **命令入口单调推进**：
   - 多台网关服务器之间即便启用了 NTP / PTP 时钟同步，彼此的 `ingress_time_ns` 仍可能存在微秒级乱序（例如网关 A 发出的包 `t = 1005 us` 先进入 `CommandQueue`，网关 B 发出的包 `t = 1002 us` 后进入队列）。
   - `CommandProcessor` 在通过帧头与去重校验后，按 `command_decision_time_ns = std::max(prev_clock_ns, target_time_ns)` 取极大值推进，**严格保证全系统的逻辑时钟和所有 `EventHeader::event_time_ns` 永不倒退**（`LogVerifier` 离线巡检会逐条核验 `event_time_ns` 的单调非递减性）。
2. **定时器到期分步推进**：
   - 假如当前逻辑时钟为 `t = 1,000`，新到达的命令（或 `AdvanceTime` 脉冲）携带 `t = 10,000`，而 `TimerHeap` 中有两个分别在 `t = 3,000` 和 `t = 7,000` 到期的定时器：
   - 引擎会先将时钟精确拨到 `3,000` 并发射第一个 `TimerFired` + 业务 `on_timer` 事件（其 `event_time_ns == 3,000`）；
   - 再将时钟精确拨到 `7,000` 并发射第二个 `TimerFired` + 业务 `on_timer` 事件（其 `event_time_ns == 7,000`）；
   - 最后将时钟拨到 `10,000` 执行该命令本体（其 `event_time_ns == 10,000`）。
3. **业务层如何读取当前时间**：
   - 在 `process_command` 中读取 `cmd_ctx.logical_time_ns`（或 `emitter.logical_time_ns()`）；
   - 在 `on_timer` 中读取 `timer_ctx.logical_time_ns`；
   - 在 `apply_event` 中读取 `evt_ctx.event_time_ns`。

---

## 5.3 确定性定时器堆（`nes::TimerHeap`）

证券中台大量依赖精确的盘中定时逻辑：GTD（Good-Till-Date/Time）算法母单/子单超时自动撤单、集合竞价与连续竞价交易阶段定时切换、风控临时冻结定时解封、席位会话心跳超时监控等。

### 5.3.1 `TimerEntry` 结构定义（48 Bytes）

```cpp
struct alignas(8) TimerEntry {
    static constexpr uint32_t kMsgType = SystemEvt::TimerScheduled;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t timer_id{0};      // 必填且非 0！全堆唯一键 (推荐编码业务域前缀，如 (1ULL << 48) | order_id)
    uint64_t deadline_ns{0};   // 到期触发的目标逻辑时间 (ns)
    uint32_t timer_type{0};    // 业务自定义定时器分类标签 (用于在 on_timer 中 switch 分派)
    uint32_t flags{0};         // kTimerFlagOneShot (0) 或 kTimerFlagPeriodic (1 << 0)
    uint64_t interval_ns{0};   // 周期性定时器的重复间隔 (> 0 时生效；单次定时器为 0)
    uint64_t user_data_0{0};   // 随定时器持久化的业务上下文参数 0 (如 order_id / symbol_id)
    uint64_t user_data_1{0};   // 随定时器持久化的业务上下文参数 1 (如 account_id / session_id)
};
```

> [!IMPORTANT]
> `timer_id == 0` 被保留为空槽哨兵，调用 `schedule_*` 传入 `timer_id == 0` 会直接返回 `ErrorCode::InvalidArgument`。推荐采用高 16 位区分业务域、低 48 位存放实体主键的确定性编码方式（例如 `(kGtdTimerDomain << 48) | order_id`），这样在订单成交时无需额外查表即可直接算出 `timer_id` 调用 `cancel_timer`！

### 5.3.2 严格全序最小堆 + Knuth Algorithm R 无墓碑哈希索引

`TimerHeap` 同时实现了**高吞吐零分配**与**100% 跨平台确定性**：

1. **同纳秒严格全序比较器**：
   ```cpp
   static constexpr bool less_than(const TimerEntry& a, const TimerEntry& b) noexcept {
       if (a.deadline_ns != b.deadline_ns) return a.deadline_ns < b.deadline_ns;
       return a.timer_id < b.timer_id;
   }
   ```
   当成百上千笔 GTD 订单设置在同一整秒（如 `14:57:00.000000000` 收盘集合竞价切点）到期时，二叉最小堆严格按 `(deadline_ns, timer_id)` 字典序依次弹出，彻底消除堆调整路径差异带来的同时间戳触发顺序不确定性。
2. **$O(\log N)$ 原地 Upsert 与 $O(\log N)$ 按 ID 随机取消**：
   - 除了底层连续内存二叉堆 `std::vector<TimerEntry> heap_` 外，`TimerHeap` 同步维护了一张预分配 2 倍容量幂次的开放寻址平面哈希索引表 `index_`（映射 `timer_id -> heap_pos`）。
   - 对已存在的 `timer_id` 再次调用 `schedule_*` 会执行 **原地 Upsert**（更新 `deadline_ns` 与参数后执行 `sift_up` + `sift_down`），非常适合“收到心跳包后重置会话超时截止时间”的场景！
   - **零墓碑退化防护（Knuth Algorithm R Backward-Shift Deletion）**：普通开放寻址哈希表在高频增删（每秒数万笔报单注册定时器、旋即成交取消定时器）后会迅速被删除墓碑（Tombstones）填满，导致探测退化为 $O(N)$ 或被迫触发运行期 Rehash 内存分配。`TimerHeap::erase_index_slot` 实现了经典的 **Knuth Algorithm R 环形区间反向位移删除算法**，在删除槽位时将后续受影响的冲突链元素紧凑前移，**全程零墓碑累积、永不退化、稳态零 `malloc`**！
3. **周期性定时器自动重排**：
   - 对于 `kTimerFlagPeriodic`（且 `interval_ns > 0`）的定时器，到期时框架发射 `TimerFiredPayload{ .next_deadline_ns = due.deadline_ns + due.interval_ns }`，`TimerHeap::apply_fired` 自动将其截止时间推进一个周期并下沉调整，无需业务在 `on_timer` 中手工重新注册（若业务希望在 `on_timer` 中主动终止该周期定时器，只需在 `on_timer` 内调用 `emitter.cancel_timer(timer.timer_id)` 即可）。

---

## 5.4 按需逻辑时钟脉冲驱动器（`nes::TimeDriver`）

如果一段时间内没有任何上游网关发送业务命令（例如午间休市前或低频时段），逻辑时钟如何推进以准时触发已到期的定时器？这就是 `TimeDriver` 的职责。

### 5.4.1 拒绝盲目高频空转：按需脉冲发射法则

传统做法是每隔 100 微秒无脑向 `CommandQueue` 写入一条时钟心跳命令——这会导致空闲期每秒产生 10,000 条无意义的 `AdvanceTime` 命令和 `CommandNoOp` 事件，造成磁盘与审计日志严重膨胀。

`TimeDriver::poll_once(wall_clock_ns, next_timer_deadline_ns)` 采用**双条件按需触发机制**：仅当满足以下任一条件（且 `wall_clock_ns > last_emitted_ns_`）时，才向 `CommandQueue` 发送一条 40 字节（32B Header + 8B `AdvanceTimeCmd`）的脉冲命令：
1. **定时器精确到期驱动**：`next_timer_deadline_ns.has_value() && wall_clock_ns >= *next_timer_deadline_ns`（一旦最近一个定时器的截止时刻到达，哪怕距离上次心跳仅过去 5 微秒也立即发包触发，实现**微秒级定时触发精度**）；
2. **低频保活心跳驱动**：`heartbeat_interval > 0` 且距离上次发送脉冲已超过 `heartbeat_interval`（默认 `1 ms`，可设为 `10 ms` / `100 ms` 甚至 `0` 纯事件+到期驱动），确保空闲期逻辑时钟平滑跟进真实世界墙上时钟，同时将空闲日志开销降至最低。

### 5.4.2 两种生产集成部署模式

- **模式 A：内嵌于 `CommandProcessor` 空闲钩子（单进程推荐，微秒级最高精度）**
  `CommandProcessor` 内部直接掌握 `TimerHeap::next_deadline_ns()`，在 `run()` 的 `on_idle` 回调中调用 `processor.drive_time(...)` 即可：
  ```cpp
  auto processor = nes::CommandProcessor<MyApp>::create(cfg, app).value();
  auto time_driver = nes::TimeDriver::create(cfg, std::chrono::milliseconds{5}).value();

  auto res = processor.run(stop_token, [&]() noexcept {
      (void)processor.drive_time(time_driver, nes::realtime_wall_clock_ns());
      mmapq::spin_hint();
  });
  ```

- **模式 B：独立守护线程或独立脉冲进程**
  在独立进程中创建 `TimeDriver`（此时 `next_timer_deadline_ns` 传 `std::nullopt`，按固定 `heartbeat_interval` 如 `500 us` 或 `1 ms` 周期调用 `poll_once(nes::realtime_wall_clock_ns())`），与主备切换完全解耦。
  此外，在单元测试和确定性仿真回测中，可直接调用 `time_driver.force_advance(target_ns)` 将逻辑时间瞬移至任意未来时刻。
