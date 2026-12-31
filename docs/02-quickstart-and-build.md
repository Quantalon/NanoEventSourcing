# 02. 环境要求、CMake 构建与快速上手

## 2.1 系统与编译环境要求

`NanoEventSourcing` 深度依赖 Linux 内核级共享内存映射（`MAP_SHARED`）、进程文件描述符生命周期锁（`O_CLOEXEC` + `flock`）、`renameat2(RENAME_NOREPLACE)` 以及 `/proc/<pid>/stat` 进程身份核验，**仅支持 Linux 系统**（在非 Linux 平台配置 CMake 会直接触发 `FATAL_ERROR`）。

| 组件 | 最低版本要求 | 推荐生产/开发环境 |
| :--- | :--- | :--- |
| **操作系统** | Linux Kernel 5.4+（x86-64 或 ARM64，小端序） | Ubuntu 24.04 LTS / RHEL 9+（或 Windows WSL2 `ubuntu-dev`） |
| **C++ 编译器** | GCC 14+ 或 Clang 18+（需完整支持 C++23 `<expected>`, `<print>`, `<format>`, `concepts`） | GCC 14.2+ / Clang 18+ |
| **构建工具** | CMake 3.25+ | CMake 3.28+ 配合 Ninja |
| **核心依赖** | `mmapq-cpp`（及其底层 `mmapq` C 库） | 同级目录 `../mmapq-cpp` 源码联调或已安装的 `mmapq-cpp` 包 |
| **测试依赖** | GoogleTest（仅开启 `NES_BUILD_TESTS=ON` 时需要） | 系统 `libgtest-dev` 或 CMake `find_package(GTest)` |

---

## 2.2 编译构建与测试验证

### 2.2.1 标准 Release 构建与运行测试

假设工作目录下 `NanoEventSourcing` 与 `mmapq-cpp` 位于同一父目录（如 `/mnt/d/Works/Repos/algoteq/`）：

```bash
# 1. 配置 Release 构建
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release

# 2. 编译 CLI 工具 (nes-ctl)、示例程序与全部测试套件
cmake --build build -j

# 3. 运行 CTest 单元与多进程混沌故障切换测试
ctest --test-dir build --output-on-failure
```

构建成功后将产出以下二进制程序：
- **运维与审计 CLI**：`./build/tools/nes-ctl`
- **示例程序**：
  - `./build/examples/nes_minimal_counter`：最小计数器事件溯源闭环
  - `./build/examples/nes_trading_middle_office`：证券交易中台全特性演示
- **测试套件**：`./build/tests/test_*`（包含 `-fno-exceptions -fno-rtti` 专项验证目标 `test_no_exceptions` 及 `fork() + SIGKILL/SIGSTOP` 多进程热备切换测试 `test_failover_multiprocess`）

### 2.2.2 开启 Sanitizer 质量门禁构建

框架支持一键开启 ASan（AddressSanitizer）、UBSan（UndefinedBehaviorSanitizer）或 TSan（ThreadSanitizer），并会自动将相同的 Sanitizer 标志透传给底层 `mmapq-cpp` 与 `mmapq`：

```bash
# 开启 ASan + UBSan 进行内存越界与未定义行为检测
cmake -S . -B build-asan -G Ninja \
    -DCMAKE_BUILD_TYPE=Debug \
    -DNES_ENABLE_ASAN=ON
cmake --build build-asan -j
ctest --test-dir build-asan --output-on-failure

# 开启 TSan 进行多线程/共享内存原子序数据竞争检测
cmake -S . -B build-tsan -G Ninja \
    -DCMAKE_BUILD_TYPE=RelWithDebInfo \
    -DNES_ENABLE_TSAN=ON
cmake --build build-tsan -j
ctest --test-dir build-tsan --output-on-failure
```

---

## 2.3 CMake 构建选项与 `mmapq-cpp` 依赖解析机制

### 2.3.1 CMake 选项一览

| CMake 选项 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `NES_BUILD_TOOLS` | `BOOL` | 顶层构建为 `ON`，子模块为 `OFF` | 是否编译 `nes-ctl` 命令行运维审计工具 |
| `NES_BUILD_TESTS` | `BOOL` | 顶层构建为 `ON`，子模块为 `OFF` | 是否编译单元与多进程集成测试套件 |
| `NES_BUILD_EXAMPLES` | `BOOL` | 顶层构建为 `ON`，子模块为 `OFF` | 是否编译 `examples/` 下的示例程序 |
| `NES_NO_EXCEPTIONS_TEST` | `BOOL` | 顶层构建为 `ON`，子模块为 `OFF` | 是否额外编译 `-fno-exceptions -fno-rtti` 兼容性验证目标 |
| `NES_ENABLE_ASAN` | `BOOL` | `OFF` | 启用 `-fsanitize=address,undefined`（同步开启 `MMAPQ_ENABLE_ASAN`） |
| `NES_ENABLE_UBSAN` | `BOOL` | `OFF` | 启用 `-fsanitize=undefined`（同步开启 `MMAPQ_ENABLE_UBSAN`） |
| `NES_ENABLE_TSAN` | `BOOL` | `OFF` | 启用 `-fsanitize=thread`（同步开启 `MMAPQ_ENABLE_TSAN`） |
| `NES_MMAPQ_CPP_DIR` | `PATH` | `${CMAKE_CURRENT_SOURCE_DIR}/../mmapq-cpp` | 本地 `mmapq-cpp` 仓库路径 |
| `NES_FETCH_MMAPQ_CPP` | `BOOL` | `OFF` | 本地未找到时是否使用 `FetchContent` 从 Git 仓库拉取 `mmapq-cpp` |
| `NES_MMAPQ_CPP_GIT_REPOSITORY` | `STRING` | `https://github.com/algoteq/mmapq-cpp.git` | `FetchContent` 使用的 Git 仓库地址 |
| `NES_MMAPQ_CPP_GIT_TAG` | `STRING` | `main` | `FetchContent` 使用的分支或 Tag |

### 2.3.2 `mmapq::cpp` 四级依赖解析优先级

顶层 `CMakeLists.txt` 按以下顺序自动解析 `mmapq::cpp` 目标：

1. **Superbuild 已存在 Target**：若父工程已通过 `add_subdirectory` 引入了 `mmapq::cpp`，直接复用；
2. **本地源码路径自动探测（默认推荐）**：若未开启 `NES_FETCH_MMAPQ_CPP` 且 `${NES_MMAPQ_CPP_DIR}/CMakeLists.txt` 存在，自动 `add_subdirectory` 引入，并默认关闭 `mmapq-cpp` 自身的子测试与示例以加速编译；
3. **`FetchContent` 远程拉取**：若显式指定 `-DNES_FETCH_MMAPQ_CPP=ON`，通过 `FetchContent` 拉取；
4. **系统已安装包查找**：回退调用 `find_package(mmapq-cpp CONFIG REQUIRED)`。

### 2.3.3 在下游业务工程中集成 `nes::core`

`NanoEventSourcing` 核心库为纯头文件 `INTERFACE` 库（导出别名 `nes::core`）。

- **方式 A：作为子目录直接引入**
  ```cmake
  add_subdirectory(third_party/NanoEventSourcing)
  target_link_libraries(my_trading_oms PRIVATE nes::core)
  ```

- **方式 B：安装到系统并通过 `find_package` 引入**
  ```bash
  cmake --install build --prefix /opt/algoteq
  ```
  下游 `CMakeLists.txt`：
  ```cmake
  find_package(NanoEventSourcing CONFIG REQUIRED)
  target_link_libraries(my_trading_oms PRIVATE nes::core)
  ```
  若下游交易系统采用无异常低延迟编译策略，可直接为业务 Target 添加：
  ```cmake
  target_compile_options(my_trading_oms PRIVATE -fno-exceptions -fno-rtti)
  ```
  `nes::core` 所有头文件均不抛出也不捕获 C++ 异常，无需任何额外宏开关即可无缝编译。

---

## 2.4 五分钟快速上手：最小计数器闭环

下面展示一个完整的最小事件溯源应用（源自 `examples/minimal_counter.cpp`）：定义命令与事件 $\rightarrow$ 实现 `EventSourcedApp` 契约 $\rightarrow$ 发送命令 $\rightarrow$ 引擎单步执行与折叠 $\rightarrow$ 离线重放与全量校验。

### 第 1 步：定义定长命令与领域事件（满足 `TrivialPayload`）

只需为标准可平凡拷贝（Trivially Copyable）结构体声明 `kMsgType` 与 `kPayloadVersion` 两个编译期常量，即可自动获得零拷贝编解码与硬件 CRC32C 保护：

```cpp
#include "nes/nes.hpp"

struct AddCmd {
    static constexpr uint32_t kMsgType = 1;        // < 0xFFFF'0000 均属于业务自定义消息域
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t delta{0};
};

struct ValueAddedEvt {
    static constexpr uint32_t kMsgType = 101;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t delta{0};
    int64_t new_total{0};
};
```

### 第 2 步：实现业务状态机 `CounterApp`（满足 `EventSourcedApp` Concept）

注意核心铁律：**`process_command` 只读 `const State&` 并发射事件；唯有 `apply_event` 修改 `State&`**。

```cpp
struct CounterApp {
    struct State {
        int64_t total{0};
        uint64_t updates{0};
    };

    // 1. 纯事件折叠：Leader 实时折叠、Standby 热备跟读、离线 Replay 完全共用同一函数
    void apply_event(State& state, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto ev = nes::decode_trivial<ValueAddedEvt>(frame)) {
            state.total = ev->new_total;
            ++state.updates;
        }
    }

    // 2. 命令决策：读取只读 const State&，向 EventEmitter 发射 0..N 个事件
    nes::Result<void> process_command(
        const State& state,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<CounterApp>& emitter) {
        if (cmd.msg_type() == AddCmd::kMsgType) {
            auto add = nes::decode_trivial<AddCmd>(cmd);
            if (!add) {
                return std::unexpected(add.error());
            }
            return emitter.emit(ValueAddedEvt{
                .delta     = add->delta,
                .new_total = state.total + add->delta,
            });
        }
        return {}; // 未发射事件时，引擎自动补齐一条 SystemEvt::CommandNoOp
    }

    // 3. 确定性定时器回调（本例不使用定时器）
    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<CounterApp>&) {
        return {};
    }

    // 4. 快照序列化 / 反序列化 / 重置 / 状态一致性摘要
    nes::Result<void> save_snapshot(const State& state, nes::SnapshotWriter& w) {
        if (auto r = w.write_i64(state.total); !r) return r;
        return w.write_u64(state.updates);
    }

    nes::Result<void> load_snapshot(State& state, nes::SnapshotReader& r) {
        auto tot = r.read_i64();
        auto upd = r.read_u64();
        if (!tot || !upd) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        state.total = *tot;
        state.updates = *upd;
        return {};
    }

    void reset_state(State& state) noexcept { state = State{}; }

    uint64_t state_digest(const State& state) noexcept {
        nes::detail::RollingHasher64 h{0x1234ULL};
        h.update_i64(state.total);
        h.update_u64(state.updates);
        return h.digest();
    }
};

// 编译期静态校验契约完整性
static_assert(nes::EventSourcedApp<CounterApp>);
```

### 第 3 步：启动引擎、投递命令与验证一致性

```cpp
int main() {
    const auto cfg = nes::WorkspaceConfig{"/tmp/nes_counter_demo"}
                         .queue_geometry(/*region_size=*/65536, /*ring_size=*/4, /*max_file_size=*/262144)
                         .archivable(true);

    CounterApp app{};
    // 启动单主处理器 (获取 leader.lock -> 重放历史 -> 定位命令游标)
    auto processor = nes::CommandProcessor<CounterApp>::create(cfg, app).value();
    // 创建网关发送客户端 (绑定 source_id = 1)
    auto sender = nes::CommandSender::create(cfg, /*default_source_id=*/1).value();

    // 模拟网关顺序发送 5 条命令 (source_seq = 1..5)
    for (int i = 1; i <= 5; ++i) {
        (void)sender.send(
            AddCmd{static_cast<int64_t>(i * 10)},
            /*source_seq=*/static_cast<uint64_t>(i),
            /*ingress_time_ns=*/static_cast<uint64_t>(i * 1000)).value();
    }

    // 驱动引擎消费完所有待处理命令
    while (processor.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

    // 独立离线重放 EventQueue 并校验工作空间全量不变量
    auto replay = nes::ReplayHarness<CounterApp>::replay_events(cfg, app).value();
    auto verify = nes::LogVerifier::verify_workspace(cfg).value();

    // processor.state().total == 150
    // processor.state_digest() == replay.app_state_digest
    // verify.ok == true
}
```

---

## 2.5 进阶实战示例导读：证券交易中台（`examples/trading_middle_office.cpp`）

`examples/trading_middle_office.cpp` 完整串联了 `NanoEventSourcing` 面向证券中台的所有生产级子系统，建议对照阅读：

1. **资金与持仓实时风控预冻结**：买单检验 `available_cash >= price * qty` 并原子扣减可用资金转入 `frozen_cash`；卖单检验可用持仓并转入 `frozen_pos`；风控拒单显式发射 `OrderRejectedEvt` 留痕。
2. **网关断线重传自动幂等拦截**：`gateway_1`（`source_id = 101`）重传相同 `source_seq = 2` 的买单指令，框架自动拦截并写入 `SystemEvt::CommandDeduplicated`，账户资金绝不二次冻结。
3. **部分成交与价格改善退还 + 关联定时器清理**：成交网关（`source_id = 202`）回报以低于限价成交 100 股，`apply_event` 自动计算差价退回 `available_cash`；若订单全部成交则调用 `emitter.cancel_timer(...)` 确定性取消挂单超时定时器。
4. **同机热备无缝接管**：`StandbyNode` 实时跟读折叠内存状态；主节点存活期间 `try_promote()` 安全返回 `std::nullopt`，主节点退出释放 `leader.lock` 后，`StandbyNode` 亚毫秒级晋升为新 `CommandProcessor`（`incarnation = 2`）。
5. **GTD 订单到期自动撤单**：`TimeDriver::force_advance(12'000)` 推进逻辑时钟越过订单 `gtd_expire_ns = 10'000`，引擎自动触发 `on_timer` 发射 `OrderExpiredEvt`，解冻剩余 100 股买单冻结资金。
6. **报盘通道 `OutputNode` 重启零重发**：`ExchangeRouterOutput` 首次运行发出新订单后重启，第二次启动通过 `checkpoints/exchange_router.chk` 自动识别已确认水位，零重复报单，仅投递新产生的超时撤单指令。
7. **受报盘水位门控的快照与双队列归档**：`SnapshotCoordinator` 配置 `pinned_output_names = {"exchange_router"}`，落盘 `snap_<N>.nes` 并协同归档 `EventQueue` 与 `CommandQueue`，最后通过 `LogVerifier::verify_workspace` 全项一致性扫描。
