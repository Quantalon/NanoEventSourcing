# 07. 状态快照与双队列协同归档回收

本章对应头文件：`include/nes/snapshot.hpp`、`include/nes/archiver.hpp`、`include/nes/follower.hpp`、`include/nes/detail/snapshot_stream.hpp` 与 `include/nes/detail/atomic_file.hpp`。

---

## 7.1 `mmapq` 归档三原则在 `NanoEventSourcing` 中的严格落地

日内高频证券中台全天可产生数千万至数亿条命令与事件（数十至数百 GB `mmap` 分段文件）。为了在盘中不中断微秒级交易的前提下持续回收旧分段文件并让新启动/慢速节点极速恢复，`NanoEventSourcing` 严格遵循 `mmapq` 生产级归档三原则：

1. **原则一：快照命名精确锚定“下一个待消费索引”（Snapshot `N` = State Before `N`）**
   - 快照文件 `<workspace>/snaps/snap_<N>.nes` 中的整数 `N`（即 `SnapshotFileHeader::next_batch_index`）定义为**加载该快照后消费者应当读取的下一条 `EventQueue` Batch Index**。
   - 换言之，`snap_<N>.nes` 精确包含了区间 `[0, N)` 内全部已提交事件批次的折叠结果；加载完 `snap_<N>.nes` 后，Poller 从 `batch_index = N` 无缝衔接，既不重算 `N - 1`，也不漏算 `N`。
2. **原则二：先原子落盘快照，再推进队列归档边界（Snapshot First, Then Archive）**
   - `SnapshotCoordinator` 必须先将 `snap_<N>.nes` 写入临时文件、完成硬件 CRC32C 计算、`fsync` 文件内容、原子 `rename` 为正式文件名并 `fsync` 父目录后，**才允许**调用 `event_archiver.archive_up_to_index(N)`。
   - 任意时刻哪怕归档进程被 `SIGKILL`，`EventQueue` 的 `start_index()` 所对应的锚点快照 `snap_<start_index>.nes` 在磁盘上必然 100% 完整可读。
3. **原则三：消费者“先定位游标，再加载快照”（Position First, Then Load Snapshot）**
   - 任何消费者（`CommandProcessor` 恢复、`StandbyNode`、`EventFollower`、`OutputNode`）在启动或追赶重定位时，绝不能先去扫描目录挑一个快照加载再移动 Poller（因为加载快照耗时期间并发归档可能已经把该快照之后的分段文件回收了！）。
   - 必须严格执行 `detail::position_and_load_snapshot` 循环：
     1. 读取 `S = poller.start_index()`；
     2. 立即调用 `poller.move_to_index(S)` 锁定底层 `mmapq` 读取分区引用（若返回 `false` 说明并发归档刚刚推高了 `start_index`，立即进入下一轮重试）；
     3. 加载 `snap_<S>.nes`（若加载失败且复查发现 `poller.start_index() > S`，说明在读取瞬间连续发生了二次归档并 GC 了旧快照，同样自动重试最新 `start_index`）。

---

## 7.2 快照二进制文件结构（`snap_<N>.nes`）

每个快照文件由 **64 字节定长头部 `SnapshotFileHeader` + 框架状态段 `FrameworkSection` + 业务状态段 `AppStateSection`** 三部分连续组成，拥有双层独立硬件 CRC32C 保护：

```text
+-------------------------------------------------------------------+
| SnapshotFileHeader (64 Bytes, alignas(8), zero implicit padding)  |
|   [0..7]   magic               = "NESSNAP1" (8B)                  |
|   [8..11]  format_version      = 1          (uint32_t)            |
|   [12..15] header_crc32c       = CRC32C([16..64)) (uint32_t)      |
|   [16..23] next_batch_index    = N          (int64_t)             |
|   [24..31] last_command_index  = C          (int64_t)             |
|   [32..39] logical_time_ns     = T          (uint64_t)            |
|   [40..47] app_state_digest    = app.state_digest(st) (uint64_t)  |
|   [48..51] framework_blob_size = F_len      (uint32_t)            |
|   [52..55] body_crc32c         = CRC32C(FwBlob + AppBlob)         |
|   [56..63] app_blob_size       = A_len      (uint64_t)            |
+-------------------------------------------------------------------+
| FrameworkSection (F_len Bytes)                                    |
|   1. uint64_t incarnation                                         |
|   2. SourceSequenceTracker snapshot (magic 'NSEQ' + sorted pairs) |
|   3. TimerHeap snapshot (magic 'NTMR' + sorted TimerEntry[])      |
+-------------------------------------------------------------------+
| AppStateSection (A_len Bytes)                                     |
|   Serialized by App::save_snapshot(const State&, SnapshotWriter&) |
+-------------------------------------------------------------------+
```

### 多重完整性校验防线（`SnapshotStore::load`）

加载 `snap_<N>.nes` 时依次执行 **7 道校验关卡**：
1. 文件大小 $\ge 64$ 字节，且 `magic == "NESSNAP1"`、`format_version == 1`；
2. `header_crc32c` 与头部偏移 `[16..64)` 字节的实算 CRC32C 一致；
3. `hdr.next_batch_index == N`（杜绝文件被人为改名错配）；
4. 文件总字节数精确等于 `64 + framework_blob_size + app_blob_size`；
5. `body_crc32c` 与整个（框架段 + 业务段）负载的实算硬件 CRC32C 一致；
6. `fw_reader.exhausted() && app_reader.exhausted()`（确保反序列化未遗漏任何尾部字节）；
7. **状态摘要终验**：反序列化完成后立即计算 `app.state_digest(loaded.app_state)`，必须与头部记录的 `hdr.app_state_digest` **逐比特相等**（否则返回 `ErrorCode::SnapshotDigestMismatch`），从根源揪出业务 `save_snapshot` 与 `load_snapshot` 字段漏写或顺序错位 Bug！

### 崩溃安全原子落盘（`detail::AtomicFileWriter`）

所有快照文件（以及 `leader.lease`）均通过 `AtomicFileWriter` 写入：
1. 先打开同目录下带 PID 与原子递增序号的唯一临时文件 `snap_<N>.nes.tmp.<pid>.<seq>`（`O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC`）；
2. 写入全部数据块后执行 `::fsync(fd)` 确保数据块落入物理存储介质，随后 `::close(fd)`；
3. 调用 POSIX 原子 `::rename(tmp_path, target_path)` 瞬间发布；
4. 打开父目录 `snaps/`（`O_RDONLY | O_DIRECTORY`）并执行 `::fsync(dir_fd)` 确保目录项元数据持久化；
5. 若中途任何一步报错或对象提前析构，`abort()` 自动 `::unlink` 清理临时文件；此外 `SnapshotStore::gc()` 在启动和每轮归档后也会自动清扫任何 `SIGKILL` 遗留的 `.nes.tmp.*` 孤儿文件。

---

## 7.3 快照与双队列归档协调器（`nes::SnapshotCoordinator<App>`）

`SnapshotCoordinator<App>` 既可以运行在独立的守护进程（推荐生产部署，将快照序列化与文件回收的磁盘 I/O 完全隔离在主交易核心之外），也可以运行在独立后台线程中。

### 7.3.1 配置选项（`nes::ArchiverOptions`）

| 字段名 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `snapshot_interval_batches` | `int64_t` | `65536` | 每折叠多少个 `EventQueue` 批次自动触发一次快照与归档周期（基于索引步长定频，确定性且不受流量波峰波谷影响） |
| `keep_snapshots` | `std::size_t` | `2` | 磁盘 `snaps/` 目录下保留的最新完整快照份数 |
| `reclaim_disk_files` | `bool` | `true` | 推进归档索引后是否立即调用 `reclaim_files` 回收不再被引用的旧队列分段文件 |
| `cold_archive_dir` | `std::optional<path>` | `std::nullopt` | 可选的冷备归档目录（如大容量 NVMe / NAS 挂载盘），启用后在删除任何热文件前自动备份快照与分段文件 |
| `pinned_output_names` | `std::vector<string>` | `{}` | **关键消费者安全水位门控列表**（如 `{"exchange_router"}`），防止归档进度超越尚未发单确认的核心 `OutputNode` |
| `startup_archivable_retries` | `std::size_t` | `50` | 针对队列刚创建尚未就绪竞态（`FileNotFound` / `NotReady` / `TimedOut`）的有界重试次数 |
| `startup_retry_backoff` | `std::chrono::milliseconds` | `2ms` | 启动就绪探测的退避间隔 |

### 7.3.2 单轮快照与双队列协同归档五步工作流

当 `SnapshotCoordinator` 跟读 `EventQueue` 到达触发点 `snap_n`（或手动调用 `snapshot_and_archive_now()`）时：

```mermaid
flowchart TD
    S1["1. 原子落盘 snap_&lt;snap_n&gt;.nes<br/>(若配置 cold_archive_dir 则同步备份快照至 &lt;cold&gt;/snaps/)"] --> S2
    S2["2. 评估 pinned_output_names 安全水位门控<br/>读取所有受保护 Output 的 .chk 文件: max_allowed = min(snap_n, min(W_i + 1))<br/>在已落盘快照中选取 <= max_allowed 的最大可用快照 target_snap (N_safe, C_safe)"] --> S3
    S3{"N_safe > last_archived_event_index ?"}
    S3 -- 否 (核心 Output 尚未追上) --> S5["5. 执行 SnapshotStore::gc(keep_snapshots, pinned >= last_archived_event_index)"]
    S3 -- 是 --> S4A["3. 归档并回收 EventQueue<br/>evt_archiver.archive_up_to_index(N_safe)<br/>冷备硬链接/无覆盖拷贝 -> evt_archiver.reclaim_files(marked)"]
    S4A --> S4B["4. 因果协同归档并回收 CommandQueue<br/>若 C_safe >= 0: cmd_archiver.archive_up_to_index(C_safe + 1)<br/>冷备硬链接/无覆盖拷贝 -> cmd_archiver.reclaim_files(marked)"]
    S4B --> S5
```

### 7.3.3 关键工程细节

1. **全局单实例互斥锁**：`SnapshotCoordinator::create` 启动时对 `<workspace>/snapshotter.lock` 获取非阻塞排他锁 `flock`，若已有另一个归档进程在运行则立即返回 `ErrorCode::ArchiverBusy`，防止多归档者并发操作队列文件。
2. **为什么 `CommandQueue` 的归档上界是 `C_safe + 1`？**
   `snap_<N_safe>.nes` 记录了已包含在快照内的最后一条已处理命令索引 `last_command_index = C_safe`，意味着 `[0, C_safe]` 的所有命令均已被决议并固化进快照中，任何未来的重启恢复或新晋升 Leader 都只会从 `C_safe + 1` 开始读取 `CommandQueue`。因此将 `CommandQueue` 归档至 `C_safe + 1` 既能 100% 释放已处理命令的磁盘空间，又绝不会触发 `ErrorCode::CommandLogTruncated`！
3. **永不覆盖历史冷备（`detail::hardlink_or_copy_noreplace`）**：
   将待回收的队列分段文件转入 `cold_archive_dir` 时：
   - 同文件系统下优先调用 `::link(src, dst)` **零 I/O 硬链接**（微秒级完成，即使随后热目录 `unlink` 回收文件，物理磁盘块自动转为冷备文件持有）；
   - 跨文件系统（`EXDEV`）或受限文件系统（如 WSL DrvFS 返回 `EPERM`）下，自动回退为先流式拷贝并 `fsync` 到临时文件 `.arch_tmp.<pid>.<seq>`，再调用 Linux 系统调用 **`::renameat2(..., RENAME_NOREPLACE)`** 原子发布；
   - 若目标文件已存在（`EEXIST`），安全跳过并返回 `false`，**绝不使用普通 `rename` 静默覆盖已有的历史归档副本**。
4. **快照 GC 锚点钉住保护（Pinned GC）**：
   `snap_store_.gc(keep_snapshots, last_archived_event_index_)` 保证即使配置 `keep_snapshots = 1`，只要由于 `pinned_output_names` 门控导致当前 `EventQueue` 的 `start_index` 仍停留在较早的 `last_archived_event_index_`，任何 `>= last_archived_event_index_` 的快照都**绝不会被提前删除**，保证新接入的 Follower 随时能找到 `start_index` 对应的快照。

---

## 7.4 Follower 并发归档截断自愈（`rebuild-poll` 竞态防护）

在高频归档压测场景下，一个慢速 `EventFollower`（或正在追赶的 `StandbyNode`）调用 `poller.poll(...)` 时，可能恰逢 `SnapshotCoordinator` 将其当前正在读取的分段归档并回收，此时 `poll()` 可能返回：
- `mmapq::PollStatus::Archived`；
- 或在跨分段映射等待时返回超时错误 `ErrorCode::TimedOut` / 假 `EndOfStream`。

`detail::poll_event_batch_with_rebase` 内置了完整的 **`rebuild-poll` 并发截断二次重检逻辑**：
- 每当 `poll()` 返回错误、`Archived` 或 `EndOfStream` 时，立即比对 `poller.start_index() > poller.current_index()`；
- 一旦发现队列起点已越过自身当前游标（发生了并发归档截断 Undercut），**不向业务层抛出假错误**，而是自动调用 `position_and_load_snapshot` 重新跳至最新快照基线完成状态刷新，并向调用方返回 `FollowerStepStatus::RebasedSnapshot`！
