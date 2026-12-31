# 10. 核心 API 速查与错误码参考手册

本章对应头文件：`include/nes/nes.hpp`、`include/nes/error.hpp`、`include/nes/version.hpp` 及各子系统公开接口汇总。

---

## 10.1 命名空间、头文件与编译约定

- **总头文件**：`#include "nes/nes.hpp"`（一次性引入所有公开 API；也可按需单独包含 `nes/processor.hpp`、`nes/sender.hpp` 等细粒度头文件）。
- **命名空间**：
  - `nes`：所有公开类型、Concept、枚举、配置与引擎类；
  - `nes::SystemCmd` / `nes::SystemEvt`：内置系统命令与系统事件类型常量；
  - `nes::detail`：底层基础设施（`crc32c`、`RollingHasher64`、`ExclusiveFileLock`、`AtomicFileWriter`），业务层可自由复用 `nes::detail::RollingHasher64` 实现 `state_digest()`，复用 `nes::detail::crc32c` 计算业务自定义校验和。
- **命名风格**：类型与 Concept 采用 `PascalCase`（如 `CommandProcessor`、`TrivialPayload`），方法与自由函数采用 `snake_case`（如 `recover_from_committed`、`decode_trivial`），枚举值采用 `PascalCase`（位标志常量以 `k` 开头，如 `kEvtFlagEndOfBatch`）。
- **版本宏与函数（`nes/version.hpp`）**：
  - `nes::kVersionMajor` / `nes::kVersionMinor` / `nes::kVersionPatch`（当前 `0.1.0`）
  - `constexpr std::string_view nes::version_string() noexcept` $\rightarrow$ `"0.1.0"`
  - `constexpr uint32_t nes::version_number() noexcept` $\rightarrow$ `(Major << 16) | (Minor << 8) | Patch`

---

## 10.2 无异常错误处理体系（`nes::Result<T>` & `nes::Error`）

框架所有可能失败的操作统一返回 `nes::Result<T>`（即 `std::expected<T, nes::Error>`，`T` 默认为 `void`），完全兼容 `-fno-exceptions -fno-rtti`。

### 10.2.1 四大错误域（`nes::ErrorDomain`）

`nes::Error` 同时保留归一化后的 `ErrorCode code()`、来源域 `ErrorDomain domain()` 以及底层原始整数错误码 `int raw_code()`：

| `ErrorDomain` | 枚举值 | 含义 | `raw_code()` 内容 | `to_error_code()` 映射 |
| :--- | :--- | :--- | :--- | :--- |
| `Framework` | `0` | `NanoEventSourcing` 框架协议与不变量错误 | `static_cast<int>(ErrorCode)` | `nes::error_category()` |
| `Mmapq` | `1` | 底层 `mmapq-cpp` / `mmapq` 队列错误 | 底层 `MMAPQ_*` 原始错误码 | `mmapq` 错误分类 |
| `SystemErrno` | `2` | Linux POSIX 系统调用错误（`open`, `mmap`, `fsync`, `flock` 等） | Linux `errno`（如 `ENOENT`, `EACCES`） | `std::generic_category()` |
| `Admin` | `3` | `mmapq::admin` 队列管理接口错误 | 管理操作底层 `errno` | `std::generic_category()` |

### 10.2.2 `nes::Error` 常用方法与格式化

- `err.code()`：返回 `nes::ErrorCode`，可直接与枚举值比较（重载了 `operator==(const Error&, ErrorCode)`，例如 `if (res.error() == nes::ErrorCode::LeaderLockBusy)`）。
- `err.is_retryable()`：当 `code() == ErrorCode::TimedOut || code() == ErrorCode::NotReady` 时返回 `true`。
- `std::formatter<nes::Error>` 原生支持 `std::format` / `std::println`：
  ```cpp
  auto proc = nes::CommandProcessor<MyApp>::create(cfg, app);
  if (!proc) {
      std::println(stderr, "Startup failed: {}", proc.error());
      // 示例输出: [errno] leader lock held by active process: Resource temporarily unavailable (raw=11)
  }
  ```

---

## 10.3 全量错误码对照与处置指南（`nes::ErrorCode`）

| 枚举名 | 数值 | 错误分类 | 触发原因 | 推荐工程处置策略 |
| :--- | :---: | :--- | :--- | :--- |
| `Ok` | `0` | 通用 | 操作成功 | 正常继续 |
| `TimedOut` | `1` | 队列/系统 | `mmapq` 后台预映射/文件扩容等待超时，或快照重定位超过最大重试轮数 | **可重试（`is_retryable() == true`）**；若发生在 `CommandProcessor` 半批次修改后，先调 `recover_from_committed()`（`run()` 默认自动处理）或调大 `WorkspaceConfig::timeout()` |
| `InvalidArgument` | `2` | 通用 | 非法参数（如 `timer_id == 0`、周期 `interval_ns == 0`、业务发射 `>= 0xFFFF'0000` 系统事件、`msg_type` 不匹配） | 检查调用方传入参数 |
| `Closed` | `3` | 生命周期 | 对已 `close()` 的队列句柄、水位文件或已晋升（`is_promoted()`）的 `StandbyNode` 继续调用操作 | 停止对已移交/已关闭对象的调用 |
| `Corrupt` | `4` | 数据完整性 | 队列元数据损坏、空 Batch、`event_index_in_batch` 错乱或 `leader.lease` 魔数/长度非法 | 停止节点，执行 `nes-ctl verify` 诊断并从热备/冷备恢复 |
| `SchemaMismatch` | `5` | 配置一致性 | 打开已存在队列时传入的 `ring_size` / `region_size` / `archivable` 与创建时不一致 | 统一各进程的 `WorkspaceConfig` 几何参数 |
| `Exists` | `6` | 文件系统 | 目标资源已存在（`EEXIST`） | 检查路径冲突 |
| `FileNotFound` | `7` | 文件系统 | 文件、目录或请求的队列索引不存在（`ENOENT` / 已归档 / 超出末尾） | 检查工作空间路径或队列起止范围 |
| `IdConflict` | `8` | 队列写端 | 指定 `fixed_appender_id` 已被占用（且禁用或未通过孤儿回收） | 检查是否有重复网关使用同一固定 Appender ID |
| `OutOfMemory` | `9` | 系统资源 | 内存映射失败（`ENOMEM`）或快照框架段超过 4 GiB | 检查系统虚拟内存、`vm.max_map_count` 与 `ulimit` |
| `IoError` | `10` | 系统 I/O | 底层磁盘读写、`fsync`、`msync` 或 `/proc` 读取失败 | 检查磁盘满（`ENOSPC`）、文件系统权限或硬件健康度 |
| `NotReady` | `11` | 队列就绪 | 队列尚处于创建初始化窗口，暂无写入者完成初始化 | **可重试（`is_retryable() == true`）**，短暂退避后重试 |
| `CallbackAborted` | `12` | 队列轮询 | 底层轮询回调主动中止 | 检查回调内部返回的错误状态 |
| `InvalidMagic` | `100` | 协议/文件头 | `CommandHeader` (`0x434E`)、`EventHeader` (`0x454E`) 或快照头 (`"NESSNAP1"`) 魔数不匹配 | 命令流中由引擎自动拦截记为 `CommandMalformed`；事件流或快照出现说明文件损坏 |
| `UnsupportedVersion` | `101` | 协议/Schema | `wire_version != 1`、快照 `format_version != 1` 或 `TrivialCodec` 遇到不匹配的 `payload_version` | 升级软件版本，或使用自定义 `PayloadCodec` 处理多版本 `payload_version` 演进 |
| `FrameTooShort` | `102` | 协议解析 | 原始消息字节数小于 `sizeof(CommandHeader)` (32B) 或 `sizeof(EventHeader)` (48B) | 命令流自动拦截记为 `CommandMalformed` |
| `CrcMismatch` | `103` | 数据完整性 | 命令帧、事件帧或 `leader.lease` 的硬件 CRC32C 校验失败 | 命令流自动记为 `CommandMalformed`；事件流/租约报此错立即停机排查磁盘/内存故障 |
| `PayloadSizeMismatch` | `104` | 编解码 | 定长 `read_unaligned<T>()` / `decode_trivial<T>()` 时实际负载字节数不等于 `sizeof(T)` | 核对发送端与接收端结构体定义及 `kMsgType` 绑定是否一致 |
| `BufferTooSmall` | `105` | 编解码 | `encode_into` 或 `encode_raw_command_into` 目标缓冲区容量不足 | 扩容目标 `std::span<std::byte>` 缓冲区 |
| `SequenceDuplicate` | `200` | 幂等去重 | 网关 `source_seq <= last_seen_seq`（引擎内部自动转为 `SystemEvt::CommandDeduplicated`） | 正常防重语义，无需人工干预 |
| `SequenceGap` | `201` | 连续性校验 | `StrictContiguous` 下 `source_seq > last + 1`（引擎内部自动转为 `SystemEvt::CommandSequenceGap`） | 通知上游网关从 `expected_seq` 重传补齐 |
| `SourceTableFull` | `202` | 容量上限 | 稀疏 `source_id >= 1024` 的活跃网关数量超过 `sparse_source_capacity` | 调大 `WorkspaceConfig::sparse_source_capacity()`（或尽量分配 `1..1023` 稠密 ID） |
| `TimerTableFull` | `203` | 容量上限 | 并发活跃定时器数量达到 `max_timers_capacity` 上限 | 调大 `WorkspaceConfig::max_timers_capacity()`，并确保订单完结时及时 `cancel_timer` |
| `TimerNotFound` | `204` | 定时器 | 查找的定时器不存在 | 按需忽略 |
| `LeaderLockBusy` | `300` | 高可用锁 | `<workspace>/leader.lock` 正被活跃主进程持有（`flock` 返回 `EWOULDBLOCK`） | 正常互斥保护：`StandbyNode::try_promote()` 会自动将其转化为 `std::nullopt` 继续待命 |
| `LiveLeaderDetected` | `301` | **防脑裂告警** | 虽获得 `leader.lock`，但 `leader.lease` 记录的 `(pid, starttime_ticks)` 在 `/proc` 中**仍然存活**（例如有人误删了 `leader.lock` 文件） | **最高级别安全拦截**！严禁强行启动新主，先排查并正常停止存活的旧主进程 |
| `EngineNeedsRebuild` | `302` | 引擎自愈 | 上一次 `step()` 在修改了内存状态后未能提交 Batch，内存处于脏态 | 调用 `processor.recover_from_committed()` 从已提交日志精确重建内存后再继续 `step()` |
| `CommandLogTruncated` | `303` | 队列归档 | `CommandQueue` 的 `start_index` 已超前于引擎需要读取的 `last_command_index + 1`（或沙箱回测时 `start_index > 0`） | 禁止单独手工超前归档 `CommandQueue`；始终交由 `SnapshotCoordinator` 按快照锚点协同归档 |
| `EmptyBatchForbidden` | `304` | 引擎不变量 | 尝试提交 `emitted_count == 0` 的空事件批次 | 框架内部自动补齐 `CommandNoOp`，正常业务不会触发 |
| `SnapshotNotFound` | `400` | 快照管理 | `EventQueue` `start_index == S > 0`，但 `snaps/snap_<S>.nes` 文件缺失 | 从 `cold_archive_dir` 或备份还原对应快照；切勿手工删除锚点快照 |
| `SnapshotCorrupt` | `401` | 快照完整性 | 快照文件截断、头/体 CRC32C 失败、子段魔数错误或 `load_snapshot` 未读尽字节 | 检查 `App::save_snapshot` 与 `load_snapshot` 读写字节对称性，或回退至备份快照 |
| `SnapshotDigestMismatch` | `402` | 状态一致性 | 快照加载完成后的 `app.state_digest(state)` 与快照头记录的 `app_state_digest` 不一致 | 检查 `save_snapshot` / `load_snapshot` 是否遗漏了参与 `state_digest` 计算的字段 |
| `CheckpointCorrupt` | `403` | Output 水位 | `.chk` 文件大小不是 128B，或 A/B 两个槽位同时非零且均未通过魔数/CRC32C 校验 | 核实外部通道实际最后接收进度后重建水位文件 |
| `MissedLiveOutputGap` | `404` | Output 水位 | `HaltOnMissedLiveGap` 策略下，`acked_batch_index < event_start_index - 1`（停机期间有未发送批次被归档） | 核心通道必须在 `ArchiverOptions::pinned_output_names` 中注册以阻止越界归档；已发生时从冷备补发或人工确认后恢复 |
| `ArchiverBusy` | `405` | 归档协调 | `<workspace>/snapshotter.lock` 已被另一个活跃 `SnapshotCoordinator` 进程持有 | 保持每个工作空间全局仅运行 1 个 `SnapshotCoordinator` 实例 |
| `VerificationFailed` | `500` | 审计巡检 | 离线工作空间校验未通过 | 查看 `VerificationReport::errors` 明细 |
| `CausalTargetNotFound` | `501` | 因果溯源 | 请求追溯的 `command_index` 尚未被处理或已被归档移出热 `EventQueue` | 若已被归档，可在导入冷备的工作空间上执行 `CausalLookup` / `nes-ctl trace` |
| `Unknown` | `999` | 兜底 | 未归类的未知底层错误 | 检查 `err.domain()` 与 `err.raw_code()` |

---

## 10.4 核心公开类与 Concept 速查总表

| 组件名 | 所在头文件 | 类别 | 一句话职责说明 |
| :--- | :--- | :--- | :--- |
| `WorkspaceConfig` | `nes/config.hpp` | Class | 工作空间目录路径、双队列几何参数、CRC/去重/定时器容量的统一构建器 |
| `SequencePolicy` | `nes/config.hpp` | Enum | 网关序号策略：`Unchecked` / `MonotonicDedup` / `StrictContiguous` |
| `CommandHeader` / `EventHeader` | `nes/wire.hpp` | Struct | 32B 命令定长信封头与 48B 事件定长信封头（8B 对齐，零隐式填充） |
| `CommandFrameView` / `EventFrameView` | `nes/wire.hpp` | Class | 零拷贝帧解析视图，支持 CRC32C 校验、`read_unaligned<T>` 与 `try_as_aligned_ptr<T>` |
| `TrivialPayload` | `nes/codec.hpp` | Concept | 含 `kMsgType` 与 `kPayloadVersion` 的可平凡拷贝定长结构体约束 |
| `PayloadCodec<C, T>` | `nes/codec.hpp` | Concept | 自定义零分配原地编解码器扩展契约（支持 SBE / FlatBuffers / Protobuf） |
| `FlyweightViewCodec` | `nes/codec.hpp` | Struct | 零拷贝二进制切片视图（SBE Flyweight）开箱即用编解码适配器 |
| `FramedCommand<T>` | `nes/codec.hpp` | Struct | 栈上连续布局的 `CommandHeader + T` 零拷贝命令发送封装 |
| `EventSourcedApp<App>` | `nes/application.hpp` | Concept | 业务状态机静态多态契约（强制分离 `const State&` 决策与 `noexcept` `apply_event` 纯折叠） |
| `CommandSender` | `nes/sender.hpp` | Class | 上游网关无锁零堆分配命令发送客户端（每线程独立持有一条 `mmapq` Lane） |
| `EventEmitter<App>` | `nes/emitter.hpp` | Class | `BatchWriter` 共享内存原地事件序列化、定时器调度与实时同步内存折叠器 |
| `CommandProcessor<App>` | `nes/processor.hpp` | Class | 单主确定性命令执行引擎（含 Events-First 恢复、1-Cmd-1-Batch 提交与脏状态自愈） |
| `LeaderLeaseRecord` | `nes/processor.hpp` | Struct | 56B `leader.lease` 持久化租约记录（含 PID、`/proc` `starttime`、`incarnation` 与 CRC32C） |
| `EventFollower<App>` | `nes/follower.hpp` | Class | 实时无锁只读内存投影副本（支持启动快照定位与运行期并发归档自动重定位） |
| `DeterministicClock` | `nes/clock.hpp` | Class | 纯日志驱动的单调非递减纳秒级逻辑时钟 |
| `SourceSequenceTracker<N>` | `nes/dedup.hpp` | Class | L1 常驻稠密数组（`<1024`）+ 预分配开放寻址稀疏表的多网关序号去重器 |
| `TimerEntry` / `TimerHeap` | `nes/timer.hpp` | Struct/Class | `(deadline_ns, timer_id)` 严格全序二叉最小堆 + Knuth Algorithm R 无墓碑哈希索引定时器引擎 |
| `TimeDriver` | `nes/timer.hpp` | Class | 按需发射 `SystemCmd::AdvanceTime` 的低开销逻辑时钟脉冲驱动器 |
| `OutputCheckpointFile` | `nes/output.hpp` | Class | 128B `MAP_SHARED` A/B 双缓存行乒乓原子持久化的外部副作用确认水位文件 |
| `OutputHandler<H>` / `OutputNode<H>` | `nes/output.hpp` | Concept/Class | 隔离 `Replay` 与 `Live` 外部 I/O 的副作用输出节点，支持 `BackpressureRetry` 背压重试 |
| `SnapshotWriter` / `SnapshotReader` | `nes/detail/snapshot_stream.hpp` | Class | 带边界检查的确定性快照二进制序列化与反序列化流 |
| `SnapshotStore` | `nes/snapshot.hpp` | Class | 管理 `snaps/snap_<N>.nes` 双层 CRC32C 校验、状态摘要终验、原子落盘与孤儿/过期 GC |
| `SnapshotCoordinator<App>` | `nes/archiver.hpp` | Class | 全局唯一锁保护的周期快照生成、`pinned_output_names` 水位门控与双队列协同归档回收器 |
| `StandbyNode<App>` | `nes/failover.hpp` | Class | 实时热内存跟读副本，支持内核 `flock` + `/proc` 双重死亡核验与亚毫秒级无脑裂主备晋升 |
| `CausalLookup` | `nes/audit.hpp` | Class | $O(1)$ 线性预测 + $O(\log N)$ 二分收敛的 `command_index -> EventBatch` 穿透式因果溯源器 |
| `LogVerifier` | `nes/audit.hpp` | Class | 全工作空间双队列、因果连续性、单调时钟、快照与检查点离线不变量巡检器 |
| `ReplayHarness<App>` | `nes/audit.hpp` | Class | 事件流重放摘要一致性核对与生产 `CommandQueue` 隔离沙箱回归 Diff 回测框架 |
| `detail::RollingHasher64` | `nes/detail/hash.hpp` | Class | 基于 XXH64 素数混合的确定性 64 位状态与字节流摘要哈希计算器 |
