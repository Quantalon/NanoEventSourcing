# 08. 同机热备与无脑裂主备晋升

本章对应头文件：`include/nes/failover.hpp`、`include/nes/processor.hpp` 与 `include/nes/detail/file_lock.hpp`。

---

## 8.1 同机热备容灾设计目标与“脑裂”根源剖析

在证券交易核心系统中，单机多进程主备架构（**1 个 Active `CommandProcessor` 进程 + 1 个或多个 Hot-Standby `StandbyNode` 进程**共享挂载在同一台低延迟物理机的 NVMe / tmpfs 工作空间上）是抵御进程崩溃、软件致命断言或运维热升级的主流高可用形态：

- **冷重启的延迟瓶颈**：如果主进程崩溃后再拉起一个新进程从磁盘加载数百 MB 快照并重放尾部数万条事件，恢复耗时通常在数十毫秒至数秒级；
- **热备实时内存折叠优势**：`StandbyNode` 在主进程正常运行时通过共享内存 `IndexedBatchPoller` 实时跟读 `EventQueue`，内存中的 `App::State`、`SourceSequenceTracker`、`TimerHeap` 与主进程始终保持**微秒级同步的热状态（Warm State）**。一旦主进程终止，`StandbyNode` 只需吸干共享内存中最后几条已提交尾部批次即可原地转化为 `CommandProcessor`，**故障接管耗时 < 1 毫秒**！

### 为什么普通心跳超时判死在共享内存队列下极其危险？

`CommandProcessor` 固定使用 `leader_appender_id`（默认 `0`）向 `EventQueue` 写入事件批次。当旧主进程非正常退出（如 `SIGKILL`）时，共享内存元数据中的 Appender ID `0` 仍处于 `taken = true` 占用态，新主必须调用 `mmapq::admin::release_dead_appender_id` 回收该孤儿 ID 才能接管写入。

**致命风险**：如果我们采用传统的“用户态共享内存心跳时间戳超过 50ms 未更新即判定主死”机制：
- 假设旧主进程并没有死，而是因为操作系统的透明大页整理、NUMA 迁移、缺页中断、甚至运维误发了 `SIGSTOP` 而暂停了 60ms；
- 备节点误以为旧主已死，强行调用 `release_dead_appender_id(0)` 抢走 ID `0` 开始写入新事务；
- 10ms 后旧主进程恢复调度，继续在同一个 ID `0` 的 `mmap` 分区指针上写入数据——**双写者同时覆写同一条共享内存 Lane，已提交历史账本瞬间发生不可逆的脑裂损坏**！

---

## 8.2 双层内核级防脑裂协议（`leader.lock` + `leader.lease`）

`NanoEventSourcing` 完全摒弃基于超时猜测的判死方式，设计了**100% 确定性的双层内核级死亡证明协议**：

### 第一层：Linux 内核 `O_CLOEXEC` + `flock` 文件描述符生命周期绑定

- 主节点启动时调用 `detail::ExclusiveFileLock::try_acquire("<workspace>/leader.lock")`：
  1. 以 `O_CREAT | O_RDWR | O_CLOEXEC` 打开锁文件（`O_CLOEXEC` 确保未来任何 `execve` 子进程绝不会意外继承该锁 fd；且 `ExclusiveFileLock::release()` 还会核对 `owner_pid_ == ::getpid()`，防止原始 `fork()` 子进程析构时误解锁父进程）；
  2. 执行非阻塞排他锁 `::flock(fd, LOCK_EX | LOCK_NB)`。
- **Linux 内核铁律保证**：
  - **旧主存活（含 `SIGSTOP` 冻结或线程死锁卡顿）**：只要旧主进程实体在内核进程表中仍然存在，其打开的文件表就不会释放，`StandbyNode` 探测 `flock(LOCK_EX | LOCK_NB)` 时**必定立即返回 `EWOULDBLOCK`**（映射为 `ErrorCode::LeaderLockBusy`），`try_promote()` 安全返回 `std::nullopt`，**绝无一丝误抢锁可能**！
  - **旧主崩溃（`SIGKILL` / `SIGSEGV` / `abort`）**：进程终止进入内核 `do_exit()` 的第一时刻，Linux 内核自动关闭该进程的所有文件描述符并立即释放 `flock`，**无需等待任何租约过期超时，`StandbyNode` 下一次探测瞬间获锁**！

### 第二层：56 字节 `leader.lease` + `/proc/<pid>/stat` `starttime` 防人为删文件与防 PID 回绕

如果某位运维人员在主进程运行时，在 Shell 里手误执行了 `rm leader.lock`，会发生什么？在 Linux 下，原主进程依然持有已被 unlink 的旧 inode 上的锁，而 `StandbyNode` 重新 `open(O_CREAT)` 会创建一个新 inode 并成功获锁！

为彻底堵死这一极端人为事故漏洞，每个获锁的 Leader 都会原子写入 56 字节、带硬件 CRC32C 校验的 `<workspace>/leader.lease`（`LeaderLeaseRecord`，魔数 `'NLLS'` `0x534C4C4E`）：

```cpp
struct alignas(8) LeaderLeaseRecord {
    uint32_t magic{0x534C'4C4EU};       // 'NLLS'
    uint32_t version{1U};
    int64_t  pid{0};                    // 持有者 Linux PID
    uint64_t starttime_ticks{0};        // /proc/<pid>/stat 第 22 字段进程启动时钟滴答数
    uint64_t incarnation{1};            // 全局单调递增的 Leader 纪元代数 (1, 2, 3...)
    uint64_t acquired_time_ns{0};       // 获锁墙上时间戳
    int64_t  resumed_from_cmd_index{-1};// 接管时的最后已处理命令索引
    uint8_t  appender_id{0};            // 绑定的 EventQueue Appender ID
    uint8_t  reserved_pad[3]{0, 0, 0};
    uint32_t crc32c{0};                 // 前 52 字节的硬件 CRC32C
};
```

当 `StandbyNode`（或新启动的 `CommandProcessor` / `nes-ctl release-leader`）成功获得 `flock(leader.lock)` 后，**在触碰 `EventQueue` 写端之前**，必须读取旧 `leader.lease` 并调用 `detail::is_proc_alive_with_starttime(old_pid, old_starttime_ticks)`：
- 安全解析 `/proc/<old_pid>/stat`（先从右向左 `rfind(')')` 定位进程名结尾括号，彻底规避进程名中包含空格或嵌套括号导致的字段偏移漏洞），提取第 22 字段 `starttime`；
- **防 PID 回绕复用**：如果旧进程真的死了，即使操作系统恰好把同一个 PID 分配给了一个新进程，新进程的 `starttime_ticks` 也必定大于旧值，核验安全通过；
- **防误删锁文件脑裂**：唯有当旧进程**真正仍然存活**时，`/proc/<old_pid>/stat` 才会存在且 `starttime_ticks` 精确相等——此时 `StandbyNode` 立即中止晋升并返回致命安全告警 **`ErrorCode::LiveLeaderDetected`**，100% 守护生产队列安全！

---

## 8.3 `StandbyNode<App>` 亚毫秒级七步晋升协议

```mermaid
stateDiagram-v2
    [*] --> StandbySyncing: StandbyNode::create(cfg, app)<br/>加载最新快照 snap_S.nes
    StandbySyncing --> StandbySyncing: sync_step() / catch_up()<br/>实时无锁跟读折叠 EventQueue (保持热内存状态)
    StandbySyncing --> ProbeLock: 周期调用 try_promote()
    ProbeLock --> StandbySyncing: 1. flock(leader.lock) == LeaderLockBusy<br/>(主进程存活，继续静默跟读)
    ProbeLock --> CheckProc: 1. flock(leader.lock) 获锁成功！<br/>(内核证明旧主 fd 已关闭)
    CheckProc --> Aborted: 2. /proc/<old_pid>/stat starttime 仍存活<br/>返回 ErrorCode::LiveLeaderDetected
    CheckProc --> DrainTail: 2. /proc 二次确认旧主已消亡
    DrainTail --> ReclaimId: 3. catch_up_to_end() 100% 吸干旧主临终前已提交的尾部 Event Batches
    ReclaimId --> WriteLease: 4. release_dead_appender_id(0) + create_appender_with_id(0)<br/>+ join_completed_open_batch() 清理半开未提交批次
    WriteLease --> EmitEpoch: 5. incarnation = prev + 1，原子落盘新 leader.lease
    EmitEpoch --> PositionCmd: 6. 提交 SystemEvt::LeaderPromoted 纪元锚点事务批次
    PositionCmd --> ActiveLeader: 7. 打开 CommandQueue 定位至 last_command_index + 1<br/>零拷贝移交热内存 EngineState 构造 CommandProcessor<App>！
```

### 关键安全细节解读

1. **为什么必须在获得 `flock` 之后再执行一次 `catch_up_to_end()`（第 3 步）？**
   在 `StandbyNode` 上一次 `sync_step()` 到旧主崩溃之间的几微秒窗口内，旧主可能又成功 `commit()` 了若干个 Event Batch。只有在拿到排他锁 `leader.lock`（确知不会再有任何新 Batch 产生）之后执行 `catch_up_to_end()`，才能保证 **100% 零遗漏吸收旧主生前提交的最后一笔事务**，也绝不会重复处理对应的 Command！
2. **妥善处理半开未提交 Batch 与 `release_dead_appender_id` 半成功状态（第 4 步）**：
   - 若旧主在写了半个 Batch 尚未 `commit()` 时被 `SIGKILL`，新主调用 `evt_app->join_completed_open_batch()` 安全清理底层打开状态报告，**绝不会将旧主的半成品脏数据提交出去**；
   - 若 `release_dead_appender_id` 返回错误但 `rel.error().bit_cleared == true`（占用位已成功清除，仅后续通知步骤非致命告警），框架识别该标志并继续 `create_appender_with_id(0)`，不会卡死晋升流程。
3. **`SystemEvt::LeaderPromoted` 纪元锚点事件（第 6 步）**：
   - 晋升完成正式消费新命令前，新 Leader 先向 `EventQueue` 提交一个独立的单事件 Batch：`LeaderEpochInfo { .incarnation = new_inc, .resumed_from_cmd_index = last_command_index, .promoted_time_ns = clock.now_ns() }`，其 `EventHeader::command_index` 设为 `last_command_index`；
   - 所有下游 `EventFollower`、`OutputNode`、`SnapshotCoordinator` 以及离线审计工具 `nes-ctl trace` 都能从事件流中清晰观测到每一次主备切换的精确边界与新纪元代数 `incarnation`。

---

## 8.4 热备进程标准代码模板

### 方式 A：使用内置 `follow_until_promoted` 自动守护循环（推荐）

`StandbyNode::follow_until_promoted(stop_token, probe_interval)` 在持续跟读 `EventQueue` 的同时，按指定周期（默认 `1 ms`）非阻塞探测 `leader.lock`，一旦晋升成功直接返回可直接投入主循环的 `CommandProcessor<App>`：

```cpp
TradingMiddleOfficeApp app{};
auto standby = nes::StandbyNode<TradingMiddleOfficeApp>::create(cfg, app).value();

// 持续实时跟读折叠，主节点存活期间低功耗待命；主死瞬间 <1ms 返回新 CommandProcessor
auto promoted_res = standby.follow_until_promoted(
    stop_token,
    /*probe_interval=*/std::chrono::microseconds{500});

if (!promoted_res) {
    // 处理致命安全错误 (如 LiveLeaderDetected 或 I/O 损坏)
    return 1;
}

if (promoted_res->has_value()) {
    nes::CommandProcessor<TradingMiddleOfficeApp> active_leader = std::move(**promoted_res);
    // 热内存状态已零拷贝移交，立即无缝接管命令流！
    auto run_res = active_leader.run(stop_token);
}
```

### 方式 B：在自定义事件循环中精细调度 `sync_step()` 与 `try_promote()`

```cpp
while (!stop_requested) {
    // 1. 尽可能快地折叠完所有新到达的 EventQueue 批次
    (void)standby.catch_up().value();

    // 2. 非阻塞探测主节点锁
    if (auto maybe_leader = standby.try_promote().value(); maybe_leader.has_value()) {
        auto leader = std::move(*maybe_leader);
        // 晋升成功！切换角色进入主节点循环
        (void)leader.run(stop_token);
        break;
    }

    // 3. 短暂让出 CPU
    mmapq::spin_hint();
}
```
