# 09. 穿透式因果审计、回测验证与 `nes-ctl` 运维手册

本章对应头文件与工具源码：`include/nes/audit.hpp`、`include/nes/detail/hash.hpp` 与 `tools/nes_ctl.cpp`。

---

## 9.1 $O(1)$ 穿透式因果溯源引擎（`nes::CausalLookup`）

在合规审计或盘中应急排查时，最核心的查询诉求是：**“网关发进来的第 `K` 号命令（`command_index = K`），在核心中台中究竟产出了哪一个事件事务批次（`batch_index`），发出了哪些事件，或者为什么被拦截拒绝了？”**

得益于 **1-Command-to-1-Batch 因果不变量**，`CausalLookup::find_batch_by_command_index(reader, target_cmd_idx)` 无需建立任何外部数据库索引文件，即可直接在 `EventQueue` 上完成极速定位：

### 9.1.1 线性偏移预测 + 二分查找混合算法

1. **边界读取与并发归档防护**：读取当前 `EventQueue` 的 `[low = start_index, high = last_index]` 以及起始批次 `first_batch = read_event_batch(low)`（若读取瞬间 `low` 被并发归档，自动重读最新 `start_index` 重试）。
2. **$O(1)$ 一步线性预测（Fast Path）**：
   - 在未发生过热备主备切换的常态交易日内，`batch_index` 与 `command_index` 严格保持固定线性差值：`guess = low + (target_cmd_idx - base_cmd)`；
   - 直接随机读取 `guess` 号 Batch：**99.99% 场景下仅需 1 次 `mmap` 随机读（亚微秒级）即精确命中目标批次**！
3. **$O(\log N)$ 单调元组二分收敛（Fallback Path）**：
   - 若日内发生过 1 次或多次热备切换，每次切换插入了一条不递增 `command_index` 的 `SystemEvt::LeaderPromoted` 批次（使得真实目标批次向后偏移了若干位）；
   - 算法首先利用 `guess` 探测点的结果直接将二分搜索窗口收窄一半（只剩几步偏移区间），随后在单调递增二元组键 `(batch.command_index, batch.is_leader_promotion_batch ? 1 : 0)` 上搜索目标键 `(target_cmd_idx, 0)`，精确跳过同 `command_index` 的 `LeaderPromoted` 纪元批次，在数次内存页读取内 100% 命中真实业务决议批次！

### 9.1.2 编程接口示例

```cpp
auto evt_reader = mmapq::IndexedBatchReader::create(cfg.directory(), cfg.get_event_queue_name()).value();
auto cmd_reader = mmapq::IndexedReader::create(cfg.directory(), cfg.get_command_queue_name()).value();

// 1. 按 command_index 反向溯源 EventQueue 事务批次
nes::CausalBatchRecord batch =
    nes::CausalLookup::find_batch_by_command_index(*evt_reader, /*target_cmd_idx=*/42).value();

// 2. 读取对应的原始输入命令
nes::OwnedCommandRecord cmd =
    nes::CausalLookup::read_command(*cmd_reader, /*command_index=*/42).value();
```

---

## 9.2 全工作空间离线一致性校验器（`nes::LogVerifier`）

`LogVerifier::verify_workspace(cfg, VerifyOptions)` 用于日终清算前巡检、冷备完整性校验以及混沌测试断言，一次性对整个工作空间的四大存储组件执行端到端不变量扫描：

### 巡检清单（Checklist）

1. **`EventQueue` 与锚点快照协同校验**：
   - 若 `event_start_index > 0`，强制校验锚点快照 `snap_<event_start_index>.nes` 必须存在且头/体 CRC32C 完好，并以快照头的 `(last_command_index, logical_time_ns)` 作为后续连续性校验的起始锚点；
   - 逐 Batch 核验 `message_count > 0`（严禁空 Batch）；
   - 逐事件核验 `EventHeader` 魔数、版本号与 Payload 硬件 CRC32C；
   - 核验 Batch 内 `event_index_in_batch` 严格等于 `0, 1, ..., message_count - 1`；
   - 核验 `kEvtFlagEndOfBatch` **有且仅有**每个 Batch 的最后一条事件置位；
   - 核验全流 `event_time_ns` 严格单调非递减（`eh.event_time_ns >= prev_time_ns`）；
   - 核验同一 Batch 内所有事件的 `command_index` 完全一致；
   - **1-Command-to-1-Batch 因果连续性核验**：非 `LeaderPromoted` 批次的 `command_index` 必须严格等于 `prev_cmd_idx + 1`，而 `LeaderPromoted` 批次的 `command_index` 必须保持等于 `prev_cmd_idx`！
2. **`CommandQueue` 帧与损坏追责交叉核验**：
   - 逐条扫描 `[cmd_start_index, cmd_last_index]` 的魔数、版本与硬件 CRC32C；
   - **智能损坏追责**：若某条命令 `c` 帧格式非法或 CRC 失败，交叉检索 `EventQueue` 是否在对应位置忠实记录了 `SystemEvt::CommandMalformed`——若已入账审计则视为合法拦截历史，若未入账则判定为静默磁盘位腐败（Bit-Rot）并报错！
3. **`snaps/` 全部快照文件校验**：逐一验证目录下所有 `snap_<N>.nes` 的双层 CRC32C 与长度完整性。
4. **`checkpoints/` 全部 Output 水位文件校验**：以只读模式打开并校验所有 `*.chk` 双槽乒乓文件的结构与 CRC32C。
5. **确定性全流滚动指纹计算**：通过 `RollingHasher64` 分别输出 64 位 `command_stream_digest` 与 `event_stream_digest`，便于跨机冷备比对。

---

## 9.3 事件重放与生产流量沙箱回测（`nes::ReplayHarness<App>`）

`ReplayHarness<App>` 提供两种面向研发与测试的强大工具方法：

### 9.3.1 在线/离线事件重放摘要核对（`replay_events`）

```cpp
TradingMiddleOfficeApp verify_app{};
TradingMiddleOfficeApp::State final_state{};

nes::ReplaySummary summary =
    nes::ReplayHarness<TradingMiddleOfficeApp>::replay_events(cfg, verify_app, &final_state).value();

// 比对重放后的业务状态摘要及完整引擎摘要（含时钟、去重表、定时器堆）是否与在线 Leader 100% 相等
assert(summary.app_state_digest  == leader.state_digest());
assert(summary.full_engine_digest == leader.full_digest());
```

### 9.3.2 生产录制命令流沙箱回归 Diff（`backtest_commands_and_diff`）

当证券中台升级风控规则、重构订单簿数据结构或优化编译器参数时，如何证明新版本代码在昨日真实生产百万笔报单流量下的行为与线上版本**逐事件一致**（或仅在预期修改的新规则处产生差异）？

`ReplayHarness<App>::backtest_commands_and_diff(recorded_cfg, candidate_app, sandbox_dir)` 自动化完成整个回归流水线（要求 `recorded_cfg` 的 `CommandQueue` 从索引 `0` 开始完整保留）：
1. 创建全新的隔离临时目录 `sandbox_dir`；
2. 调用 `mmapq::transfer::copy_queue` 将生产录制的 `CommandQueue` 完整克隆到沙箱目录；
3. 在沙箱目录启动绑定新版 `candidate_app` 的 `CommandProcessor`，将全部历史命令从头跑完；
4. 按 `command_index = 0 .. last` 逐笔通过 `CausalLookup` 提取线上录制的 `EventQueue` 批次与沙箱新产出的 `EventQueue` 批次（自动忽略线上曾发生过的 `LeaderPromoted` 切换批次干扰），逐事件严格比对 `msg_type`、`payload_version`、`event_time_ns` 与 `payload` 每一个字节；
5. 返回 `BacktestDiffReport`：若完全一致则 `report.identical == true`；一旦发现分叉，精确报告第一处产生差异的 `first_diff_batch_index` 与详细 `diff_description`！

---

## 9.4 `nes-ctl` 命令行运维与审计工具手册

构建开启 `NES_BUILD_TOOLS=ON`（默认）后，生成可执行工具 `nes-ctl`。

### 子命令速查表

| 子命令 | 语法格式 | 核心用途 |
| :--- | :--- | :--- |
| **`status`** | `nes-ctl status <workspace_dir>` | 实时查看 Leader 锁/租约存活状态、双队列起止水位、孤儿/活跃 Appender ID、可用快照摘要与各 Output 延迟（Lag） |
| **`trace`** | `nes-ctl trace <workspace_dir> (--cmd <K> \| --batch <B>)` | 穿透式因果溯源：打印指定命令的输入帧详情及其触发的整个 Event Batch 明细（或反向由 Batch 查触发命令） |
| **`verify`** | `nes-ctl verify <workspace_dir> [--no-crc] [--no-snaps]` | 执行全工作空间离线一致性、因果连续性与硬件 CRC32C 巡检 |
| **`export`** | `nes-ctl export <workspace_dir> --out <backup_dir>` | 将双队列导出为紧凑归档文件（`commands.mexp` / `events.mbexp`）并无覆盖备份全部快照 |
| **`import`** | `nes-ctl import <backup_dir> --dest <workspace_dir>` | 从 `export` 备份集完整还原工作空间（保持原始 `start_index` 偏移不变），用于线下故障重现与回测 |
| **`release-leader`** | `nes-ctl release-leader <workspace_dir> [--id <N>] --force` | 应急运维手工释放已确认死亡的 `EventQueue` 孤儿 Appender ID（内置双重防活体误杀锁保护） |

---

### 9.4.1 `nes-ctl status` 输出解读

```bash
$ ./build/tools/nes-ctl status /data/oms_workspace
=== NanoEventSourcing Workspace Status ===
Directory: /data/oms_workspace
Leader   : lock_held=true, pid=41820 (proc_alive=true), incarnation=2, appender_id=0, resumed_cmd=10485
Commands : start_index=0, last_index=25600
  Active Command Appenders: 3
Events   : start_index=8192, last_index=25601
  Event Appender ID 0: taken=true, payload_files=2, payload_bytes=67108864
Snapshots: 2 available
  snap_8192.nes (last_cmd=8191, logical_time_ns=1735612800123456, digest=0x9f3a81c044e12b77)
  snap_16384.nes (last_cmd=16383, logical_time_ns=1735612805987654, digest=0x41d809ab7c2011fe)
Outputs  :
  exchange_router : acked_batch=25601, acked_cmd=25600, gen=17410, lag=0 batches
  clearing_feed   : acked_batch=25598, acked_cmd=25597, gen=17407, lag=3 batches
```

- **健康判据**：
  - 正常主节点在线时：`lock_held=true` 且 `proc_alive=true`；
  - 若主进程刚刚崩溃且无热备接管：`lock_held=false`，`proc_alive=false`，同时 `Event Appender ID 0: taken=true`（孤儿占用态，下次 `CommandProcessor` 启动或 `StandbyNode` 晋升时会自动回收）；
  - `Outputs` 下的 `lag` 直观显示每个外部通道尚未确认发送的积压 Batch 数量（若某个 `pinned_output_names` 通道的 `lag` 持续增长，说明下游交易所/通道断连背压中）。

### 9.4.2 `nes-ctl trace` 穿透式审计示例

```bash
# 查询第 2 号网关输入命令的完整因果链路
$ ./build/tools/nes-ctl trace /data/oms_workspace --cmd 2
Command [cmd_index=2, appender_id=0]: msg_type=0x0000000b (DomainMsg) src=(101, seq=2) ingress_ns=2050 crc=0x8a91c302 len=48B [39 23 00 00 00 00 00 00 78 03 00 00 ...]
Event Batch [batch_index=2, command_index=2, appender_id=0, event_count=1]
  Event[0]: msg_type=0xffff0102 (SystemEvt::CommandDeduplicated) ver=1 src=(101, seq=2) time_ns=2000 crc=0x51e02f19 eob=true len=8B [02 00 00 00 00 00 00 00]
```

从上述一行输出即可向合规或交易员清晰证明：第 `2` 号命令来自网关 `source_id=101`，携带 `seq=2`，因该序号此前已被处理（`last_seen_seq = 2`），被核心引擎确定性幂等去重拦截并落盘为 `SystemEvt::CommandDeduplicated`！

### 9.4.3 `nes-ctl verify` 退出码规范（供自动化巡检脚本集成）

```bash
./build/tools/nes-ctl verify /data/oms_workspace --check-crc --check-snaps
```
- **退出码 `0`**：`VERIFICATION PASSED`，所有队列帧、因果序号、时间戳单调性、快照与检查点 CRC32C 100% 校验通过；
- **退出码 `1`**：`VERIFICATION FAILED`，检测到数据损坏或不变量违背，详细错误列表输出至 `stderr`；
- **退出码 `2`**：工作空间路径不存在或底层系统读取异常。

### 9.4.4 `nes-ctl export` / `import` 日终归档备份与故障重现

```bash
# 日终收盘后将热盘工作空间导出至冷备目录
./build/tools/nes-ctl export /data/oms_workspace --out /archive/20261231/oms_backup

# 在线下研发测试机将生产备份完整还原至本地沙箱目录，再用 trace / ReplayHarness 调试
./build/tools/nes-ctl import /archive/20261231/oms_backup --dest /tmp/repro_workspace
```

### 9.4.5 `nes-ctl release-leader` 安全保护机制

一般情况下，`CommandProcessor::create` 和 `StandbyNode::try_promote` 均会自动回收死亡旧主的孤儿 Appender ID，无需人工干预。若运维脚本需在进程外显式清理孤儿 ID：

```bash
./build/tools/nes-ctl release-leader /data/oms_workspace --id 0 --force
```
- **内置双重防误操作保险**：该命令内部会先尝试获取 `flock(leader.lock, LOCK_EX | LOCK_NB)` **并**检查 `leader.lease` 中的 `/proc/<pid>/stat` `starttime`；如果当前主节点仍然活着，命令会**立即拒绝执行并以退出码 `2` 返回 `REFUSED`**，从工具层面杜绝运维误敲命令搞坏在线交易队列的可能！
