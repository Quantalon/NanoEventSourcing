# NanoEventSourcing (`nes`) 项目文档导览

`NanoEventSourcing`（命名空间 `nes`）是基于 `mmapq-cpp` 构建的 **Linux 专属、亚微秒级、零分配热路径的现代 C++23 事件溯源（Event Sourcing）核心框架**，专为证券交易中台系统（订单管理 OMS、实时资金与持仓风控、交易路由 EMS、穿透式清算审计、同机热备秒级容灾）设计。

本目录提供按模块拆分的完整架构设计、开发指南、运维手册与 API 参考文档。

---

## 章节总目录

| 章节文件 | 标题 | 核心内容概览 |
| :--- | :--- | :--- |
| [01-intro.md](./01-intro.md) | **项目概述与核心架构不变量** | 设计定位、输出复制型确定性状态机（Elara / LMAX 范式）、数据流拓扑、五大核心正确性不变量、工作空间文件布局约定 |
| [02-quickstart-and-build.md](./02-quickstart-and-build.md) | **环境要求、CMake 构建与快速上手** | Linux 软硬件要求、`mmapq-cpp` 四级依赖解析、CMake 构建选项与包集成、`-fno-exceptions -fno-rtti` 支持、最小闭环示例与证券中台示例导读 |
| [03-wire-protocol-and-codecs.md](./03-wire-protocol-and-codecs.md) | **二进制信封协议与零拷贝编解码体系** | `CommandHeader` (32B) 与 `EventHeader` (48B) 字节级布局、硬件加速 CRC32C、系统消息表、`FrameView` 安全解析、`TrivialPayload` / `FlyweightViewCodec` / `PayloadCodec` 三层扩展 |
| [04-application-and-engine.md](./04-application-and-engine.md) | **应用契约与确定性执行引擎** | `WorkspaceConfig` 配置、`EventSourcedApp` Concept 契约、`CommandSender` 零分配投递、`EventEmitter` 原地写入与同步折叠、`CommandProcessor` 恢复/主循环/脏状态自愈、`EventFollower` 只读投影 |
| [05-dedup-clock-and-timers.md](./05-dedup-clock-and-timers.md) | **网关幂等去重、确定性逻辑时钟与定时器** | `(source_id, source_seq)` 多网关防重与跳号检测、`SourceSequenceTracker` L1 稠密+稀疏双层表、`DeterministicClock` 单调时钟、`TimerHeap` 全序最小堆与无墓碑索引、`TimeDriver` 按需脉冲 |
| [06-external-outputs-and-watermarks.md](./06-external-outputs-and-watermarks.md) | **外部副作用隔离与持久化水位控制** | 内存折叠与外部 I/O 隔离原则、`OutputCheckpointFile` 128B 双槽 A/B 乒乓 `mmap` 水位、`OutputNode` `Replay`/`Live` 双阶段投递、`BackpressureRetry` 背压重试、`MissedGapPolicy` 归档断层保护 |
| [07-snapshots-and-archiving.md](./07-snapshots-and-archiving.md) | **状态快照与双队列协同归档回收** | `mmapq` 归档三原则、`snap_<N>.nes` 文件结构与原子落盘、`SnapshotCoordinator` 双队列协同回收、`pinned_output_names` 水位门控、防覆盖冷备硬链接、Follower `rebuild-poll` 并发归档自愈 |
| [08-hot-standby-failover.md](./08-hot-standby-failover.md) | **同机热备与无脑裂主备晋升** | `O_CLOEXEC` `flock` 内核死亡证明 + `leader.lease` `/proc/<pid>/stat` `starttime` 双重防脑裂、`StandbyNode` 实时热内存跟读、7 步亚毫秒级晋升协议、`LeaderPromoted` 纪元事件 |
| [09-audit-replay-and-cli.md](./09-audit-replay-and-cli.md) | **穿透式因果审计、回测验证与 `nes-ctl` 运维手册** | `CausalLookup` $O(1)$ 预测 + $O(\log N)$ 二分因果查询、`LogVerifier` 全量离线校验、`ReplayHarness` 重放摘要与生产命令沙箱回测 Diff、`nes-ctl` 六大运维子命令与排障 SOP |
| [10-api-and-error-reference.md](./10-api-and-error-reference.md) | **核心 API 速查与错误码参考手册** | 头文件拓扑图、`nes::Result<T>` 与四大 `ErrorDomain`、全量 `ErrorCode` 对照与处置指南、核心类与结构体速查表 |

---

## 推荐阅读路径

- **业务中台研发工程师（首次接入）**：
  1. [01-intro.md](./01-intro.md)（理解五大不变量，特别是“`const State&` 决策 + `apply_event` 纯折叠”与“1-Command-to-1-Batch”）
  2. [02-quickstart-and-build.md](./02-quickstart-and-build.md)（跑通 `minimal_counter` 与 `trading_middle_office`）
  3. [03-wire-protocol-and-codecs.md](./03-wire-protocol-and-codecs.md) & [04-application-and-engine.md](./04-application-and-engine.md)（定义业务消息结构体并实现 `EventSourcedApp`）
  4. [05-dedup-clock-and-timers.md](./05-dedup-clock-and-timers.md) & [06-external-outputs-and-watermarks.md](./06-external-outputs-and-watermarks.md)（接入网关防重、GTD 定时器与交易所报盘 Output 通道）

- **系统架构师与 SRE / 生产运维工程师**：
  1. [01-intro.md](./01-intro.md)（掌握工作空间目录结构与单写者锁机制）
  2. [07-snapshots-and-archiving.md](./07-snapshots-and-archiving.md)（配置定时快照、报盘水位 Pin 门控与日内磁盘回收）
  3. [08-hot-standby-failover.md](./08-hot-standby-failover.md)（部署主备双进程高可用与理解防脑裂条件）
  4. [09-audit-replay-and-cli.md](./09-audit-replay-and-cli.md) & [10-api-and-error-reference.md](./10-api-and-error-reference.md)（使用 `nes-ctl` 进行盘中监控、穿透式溯源、日终归档校验与应急恢复）

---

## 源码头文件与章节映射速查

| 头文件 | 职责定位 | 对应详细章节 |
| :--- | :--- | :--- |
| `include/nes/nes.hpp` | Umbrella 聚合总头文件 | [02-quickstart-and-build.md](./02-quickstart-and-build.md), [10-api-and-error-reference.md](./10-api-and-error-reference.md) |
| `include/nes/version.hpp` | 编译期与运行期版本号查询 | [10-api-and-error-reference.md](./10-api-and-error-reference.md) |
| `include/nes/error.hpp` | `ErrorCode`、`ErrorDomain`、`Error`、`Result<T>` 与格式化 | [10-api-and-error-reference.md](./10-api-and-error-reference.md) |
| `include/nes/wire.hpp` | `CommandHeader`(32B)、`EventHeader`(48B)、`FrameView` | [03-wire-protocol-and-codecs.md](./03-wire-protocol-and-codecs.md) |
| `include/nes/system_messages.hpp` | 系统命令 `AdvanceTime` 与 8 类内置系统事件定义 | [03-wire-protocol-and-codecs.md](./03-wire-protocol-and-codecs.md), [05-dedup-clock-and-timers.md](./05-dedup-clock-and-timers.md) |
| `include/nes/codec.hpp` | `TrivialPayload`、`FlyweightViewCodec`、`PayloadCodec`、`FramedCommand` | [03-wire-protocol-and-codecs.md](./03-wire-protocol-and-codecs.md) |
| `include/nes/config.hpp` | `WorkspaceConfig` 与 `SequencePolicy` | [04-application-and-engine.md](./04-application-and-engine.md) |
| `include/nes/application.hpp` | `EventSourcedApp` Concept 与上下文结构 | [04-application-and-engine.md](./04-application-and-engine.md) |
| `include/nes/sender.hpp` | `CommandSender` 零分配网关命令投递客户端 | [04-application-and-engine.md](./04-application-and-engine.md) |
| `include/nes/emitter.hpp` | `EventEmitter` 原地事务批写入与实时同步折叠器 | [04-application-and-engine.md](./04-application-and-engine.md) |
| `include/nes/processor.hpp` | `CommandProcessor` 单主确定性引擎、`LeaderLeaseRecord` | [04-application-and-engine.md](./04-application-and-engine.md), [08-hot-standby-failover.md](./08-hot-standby-failover.md) |
| `include/nes/follower.hpp` | `EventFollower` 实时只读投影与并发归档自动重定位 | [04-application-and-engine.md](./04-application-and-engine.md), [07-snapshots-and-archiving.md](./07-snapshots-and-archiving.md) |
| `include/nes/clock.hpp` | `DeterministicClock` 单调逻辑时钟 | [05-dedup-clock-and-timers.md](./05-dedup-clock-and-timers.md) |
| `include/nes/dedup.hpp` | `SourceSequenceTracker` 双层网关序号去重器 | [05-dedup-clock-and-timers.md](./05-dedup-clock-and-timers.md) |
| `include/nes/timer.hpp` | `TimerHeap` 确定性最小堆定时器与 `TimeDriver` | [05-dedup-clock-and-timers.md](./05-dedup-clock-and-timers.md) |
| `include/nes/output.hpp` | `OutputCheckpointFile` 双槽水位与 `OutputNode` | [06-external-outputs-and-watermarks.md](./06-external-outputs-and-watermarks.md) |
| `include/nes/snapshot.hpp` | `SnapshotFileHeader`、`SnapshotStore` | [07-snapshots-and-archiving.md](./07-snapshots-and-archiving.md) |
| `include/nes/archiver.hpp` | `SnapshotCoordinator` 快照与双队列归档协调器 | [07-snapshots-and-archiving.md](./07-snapshots-and-archiving.md) |
| `include/nes/failover.hpp` | `StandbyNode` 同机热备与无脑裂自动晋升 | [08-hot-standby-failover.md](./08-hot-standby-failover.md) |
| `include/nes/audit.hpp` | `CausalLookup`、`LogVerifier`、`ReplayHarness` | [09-audit-replay-and-cli.md](./09-audit-replay-and-cli.md) |
| `include/nes/detail/*.hpp` | 硬件 CRC32C、64 位滚动哈希、`O_CLOEXEC` 文件锁、原子落盘、快照流 | [03-wire-protocol-and-codecs.md](./03-wire-protocol-and-codecs.md), [07-snapshots-and-archiving.md](./07-snapshots-and-archiving.md), [08-hot-standby-failover.md](./08-hot-standby-failover.md) |
| `tools/nes_ctl.cpp` | `nes-ctl` 命令行运维、溯源审计、校验与导入导出工具 | [09-audit-replay-and-cli.md](./09-audit-replay-and-cli.md) |
