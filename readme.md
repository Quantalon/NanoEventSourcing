# NanoEventSourcing (`nes`)

Deterministic, sub-microsecond, zero-allocation hot-path **C++23 Event Sourcing framework** built on [`mmapq-cpp`](../mmapq-cpp/readme.md) for Linux securities trading middle-office systems (OMS, real-time cash & position risk, EMS order routing, audit & hot-standby failover).

## Core Capabilities

- **Output-Replicated Deterministic State Machine**: Multi-writer lock-free `CommandQueue` (`mmapq::IndexedQueue`) $\rightarrow$ single-leader `CommandProcessor` $\rightarrow$ atomic transactional `EventQueue` (`mmapq::IndexedBatchQueue`) $\rightarrow$ `EventFollower` / `OutputNode`.
- **1-Command-to-1-Batch Causality**: Every command produces exactly one non-empty committed event batch (with automatic `SystemEvt` audit records for duplicates, gaps, malformed frames, and no-ops), enabling $O(1)$ causal tracing and instant recovery cursor calculation.
- **Fixed Binary Envelopes + Hardware CRC32C**: 32-byte `CommandHeader` and 48-byte `EventHeader` with SSE4.2 / ARMv8 hardware-accelerated CRC32C and extensible zero-copy `TrivialPayload`, `FlyweightViewCodec`, and `PayloadCodec` concepts.
- **Gateway Sequence Deduplication**: L1-cache-resident dense + pre-allocated sparse `(source_id, source_seq)` tracker supporting `MonotonicDedup` and `StrictContiguous` gap detection.
- **Deterministic Logical Clock & Timers**: Zero-allocation pre-allocated indexed binary min-heap (`TimerHeap`) + demand-driven `TimeDriver` eliminating `clock_gettime` non-determinism.
- **Watermark-Isolated External Outputs**: 128-byte double-buffered `MAP_SHARED` `OutputCheckpointFile` strictly isolating `Replay` from `Live` external side effects with lossless `BackpressureRetry`.
- **Coordinated Snapshots & Dual-Queue Archiving**: `SnapshotCoordinator` enforcing `mmapq` archiving rules (`snap_<N>.nes` atomic `fsync`+`rename` $\rightarrow$ `archive_up_to_index` $\rightarrow$ `link(2)`/`RENAME_NOREPLACE` cold backup $\rightarrow$ `reclaim_files`) with consumer pin watermarks and automatic `ARCHIVED` snapshot rebasing.
- **Split-Brain-Free Hot-Standby Failover**: `StandbyNode` real-time memory folding with kernel `O_CLOEXEC` `flock` + `/proc/<pid>/stat` `starttime` death proof, tail draining, orphaned Appender ID reclamation, and sub-millisecond takeover.
- **Penetrative Audit & Operations CLI (`nes-ctl`)**: `status`, `trace --cmd/--batch`, `verify`, `export`, `import`, and safe `release-leader`.
- **`-fno-exceptions -fno-rtti` Compatible**: Uniform `nes::Result<T>` (`std::expected<T, nes::Error>`) error handling across the entire codebase.

## Requirements

- **OS**: Linux (x86-64 / ARM64, little-endian)
- **Compiler**: GCC 14+ or Clang 18+ with C++23 support
- **Build System**: CMake 3.25+

## Building & Testing

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
```

## CLI Usage (`nes-ctl`)

```bash
./build/tools/nes-ctl status /path/to/workspace
./build/tools/nes-ctl trace  /path/to/workspace --cmd 42
./build/tools/nes-ctl verify /path/to/workspace --check-crc --check-snaps
./build/tools/nes-ctl export /path/to/workspace --out /path/to/backup
./build/tools/nes-ctl import /path/to/backup    --dest /path/to/restored
```

## Documentation (`docs/`)

Full architecture, developer guide, operations manual, and API reference (in Chinese):

- [00-index.md](docs/00-index.md) — 文档导览与章节总目录
- [01-intro.md](docs/01-intro.md) — 项目概述与核心架构不变量
- [02-quickstart-and-build.md](docs/02-quickstart-and-build.md) — 环境要求、CMake 构建与快速上手
- [03-wire-protocol-and-codecs.md](docs/03-wire-protocol-and-codecs.md) — 二进制信封协议与零拷贝编解码体系
- [04-application-and-engine.md](docs/04-application-and-engine.md) — 应用契约与确定性执行引擎
- [05-dedup-clock-and-timers.md](docs/05-dedup-clock-and-timers.md) — 网关幂等去重、确定性逻辑时钟与定时器
- [06-external-outputs-and-watermarks.md](docs/06-external-outputs-and-watermarks.md) — 外部副作用隔离与持久化水位控制
- [07-snapshots-and-archiving.md](docs/07-snapshots-and-archiving.md) — 状态快照与双队列协同归档回收
- [08-hot-standby-failover.md](docs/08-hot-standby-failover.md) — 同机热备与无脑裂主备晋升
- [09-audit-replay-and-cli.md](docs/09-audit-replay-and-cli.md) — 穿透式因果审计、回测验证与 `nes-ctl` 运维手册
- [10-api-and-error-reference.md](docs/10-api-and-error-reference.md) — 核心 API 速查与错误码参考手册
