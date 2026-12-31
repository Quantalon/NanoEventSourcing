# 03. 二进制信封协议与零拷贝编解码体系

本章对应头文件：`include/nes/wire.hpp`、`include/nes/system_messages.hpp`、`include/nes/codec.hpp` 与 `include/nes/detail/crc32c.hpp`。

---

## 3.1 二进制协议总体设计准则

存储在 `CommandQueue` 和 `EventQueue` 中的每一条消息均采用**定长二进制信封头（Envelope Header）+ 紧随其后的负载字节流（Payload Bytes）**封装：

1. **小端序（Little-Endian）原生布局**：`wire.hpp` 在编译期通过 `static_assert(std::endian::native == std::endian::little)` 强制校验小端架构，在 x86-64 与 ARM64LE Linux 上实现零字节序转换开销。
2. **显式 8 字节对齐与零隐式填充**：`CommandHeader`（32 字节）与 `EventHeader`（48 字节）均标记 `alignas(8)`，并通过 `static_assert(std::has_unique_object_representations_v<...>)` 在编译期证明结构体内**不存在任何未初始化的编译器隐式填充空洞**，确保直接落盘与哈希计算的确定性以及无内核栈内存泄露。
3. **消息类型命名空间隔离**：
   - `0x0000'0000 .. 0xFFFE'FFFF`：留给业务应用自由定义领域命令与领域事件；
   - `0xFFFF'0000 .. 0xFFFF'FFFF`（` >= nes::kSystemMsgTypeMin`）：保留给框架内置系统指令与系统事件。业务代码尝试通过 `EventEmitter::emit()` 发射 `msg_type >= kSystemMsgTypeMin` 的事件会直接返回 `ErrorCode::InvalidArgument`。

---

## 3.2 `CommandHeader`（32 Bytes）

每条写入 `CommandQueue` 的消息前 32 字节为 `nes::CommandHeader`：

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       magic (0x434E 'NC')     | wire_ver (1)  |     flags     |  Bytes 0..3
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           msg_type                            |  Bytes 4..7
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           source_id                           |  Bytes 8..11
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        payload_crc32c                         |  Bytes 12..15
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                          source_seq                           +  Bytes 16..23
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                        ingress_time_ns                        +  Bytes 24..31
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 字段语义详解

| 偏移 | 类型 | 字段名 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `0` | `uint16_t` | `magic` | `0x434E` | 小端魔数（ASCII `'N'`, `'C'`），快速识别非法帧 |
| `2` | `uint8_t` | `wire_version` | `1` | 信封协议版本（当前为 `kWireVersion = 1`） |
| `3` | `uint8_t` | `flags` | `0` | 位掩码：`kCmdFlagHasCrc32c (1<<0)` 表示 `payload_crc32c` 有效；`kCmdFlagSystem (1<<1)` 表示框架系统指令 |
| `4` | `uint32_t` | `msg_type` | `0` | 命令类型 ID（`0xFFFF'0000+` 为系统指令，如 `SystemCmd::AdvanceTime`） |
| `8` | `uint32_t` | `source_id` | `0` | 上游网关/席位实例编号（`0` 表示不参与序列去重） |
| `12` | `uint32_t` | `payload_crc32c` | `0` | 紧随头部的 Payload 字节流的 CRC32C 校验和（未启用时置 `0`） |
| `16` | `uint64_t` | `source_seq` | `0` | 该 `source_id` 下的单调递增业务序号（`0` 表示跳过序列去重） |
| `24` | `uint64_t` | `ingress_time_ns` | `0` | 网关收包时间戳或提议推进的目标逻辑时间（纳秒） |

---

## 3.3 `EventHeader`（48 Bytes）

`EventQueue` 中每个 `Batch` 由 $1 \dots K$ 条独立消息组成，每条事件消息前 48 字节为 `nes::EventHeader`：

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       magic (0x454E 'NE')     | wire_ver (1)  |     flags     |  Bytes 0..3
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           msg_type                            |  Bytes 4..7
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                         command_index                         +  Bytes 8..15
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           source_id                           |  Bytes 16..19
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|     event_index_in_batch      |        payload_version        |  Bytes 20..23
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                          source_seq                           +  Bytes 24..31
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                         event_time_ns                         +  Bytes 32..39
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        payload_crc32c                         |  Bytes 40..43
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         reserved (0)                          |  Bytes 44..47
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 字段语义详解

| 偏移 | 类型 | 字段名 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `0` | `uint16_t` | `magic` | `0x454E` | 小端魔数（ASCII `'N'`, `'E'`） |
| `2` | `uint8_t` | `wire_version` | `1` | 信封协议版本号（`1`） |
| `3` | `uint8_t` | `flags` | `0` | 位掩码：`kEvtFlagHasCrc32c (1<<0)`、`kEvtFlagSystem (1<<1)`、`kEvtFlagEndOfBatch (1<<2)`（仅当前 Batch 最后一条事件置位） |
| `4` | `uint32_t` | `msg_type` | `0` | 领域事件或系统事件类型 ID |
| `8` | `int64_t` | `command_index` | `-1` | 触发本事务批次的 `CommandQueue` 索引（因果溯源核心锚点） |
| `16` | `uint32_t` | `source_id` | `0` | 继承自触发命令的 `source_id` |
| `20` | `uint16_t` | `event_index_in_batch` | `0` | 当前事件在所属 Batch 内的从 `0` 递增序号（`0 .. count - 1`，单 Batch 最多 65535 条事件） |
| `22` | `uint16_t` | `payload_version` | `1` | 业务事件负载的 Schema 版本号，支持历史日志跨版本平滑升级解码 |
| `24` | `uint64_t` | `source_seq` | `0` | 继承自触发命令的 `source_seq` |
| `32` | `uint64_t` | `event_time_ns` | `0` | `CommandProcessor` 最终决议的确定性单调逻辑时间戳（纳秒） |
| `40` | `uint32_t` | `payload_crc32c` | `0` | 事件 Payload 的 CRC32C 校验和 |
| `44` | `uint32_t` | `reserved` | `0` | 显式置 `0` 的预留扩展字段 |

---

## 3.4 硬件加速 CRC32C 校验机制（`nes/detail/crc32c.hpp`）

`NanoEventSourcing` 采用 **Castagnoli 多项式（`0x1EDC6F41` / 反射形式 `0x82F63B78`）CRC32C**，支持流式增量计算 `crc32c_append(prev_crc, data, len)`：

- **x86-64 平台**：编译期为硬件路径标记 `__attribute__((target("sse4.2")))`，运行期首次调用通过 `__builtin_cpu_init()` + `__builtin_cpu_supports("sse4.2")` 静态缓存探测结果。支持时采用 8 字节步长 `_mm_crc32_u64` + 尾部 `_mm_crc32_u32/u16/u8` 硬件指令，单核吞吐超 20 GB/s；不支持时无缝回退至编译期 `constexpr` 生成的 256 项查表软件实现。
- **ARM64 平台**：当启用 `__ARM_FEATURE_CRC32` 时，采用 `__crc32cd`（64 位步长）与 `__crc32cb` 硬件指令加速。
- **开关控制**：通过 `WorkspaceConfig::enable_crc32c(bool)` 控制（默认 `true` 开启）。当帧头携带 `kCmdFlagHasCrc32c` / `kEvtFlagHasCrc32c` 且读者启用校验时，任何单比特翻转都会立即触发 `ErrorCode::CrcMismatch`。

---

## 3.5 内置系统命令与系统事件表（`nes/system_messages.hpp`）

框架预定义了 1 类系统命令与 8 类系统事件，全部满足 `TrivialPayload` 与零填充约束：

| 角色 | 常量名 | `msg_type` | 对应负载结构体 | 大小 | 产生时机与折叠语义 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **系统命令** | `SystemCmd::AdvanceTime` | `0xFFFF'0001` | `AdvanceTimeCmd { uint64_t target_time_ns; }` | 8 B | 由 `TimeDriver` 或测试驱动发送，推进逻辑时钟至 `target_time_ns` 并触发沿途到期定时器 |
| **系统事件** | `SystemEvt::CommandNoOp` | `0xFFFF'0101` | `CommandNoOpPayload { uint32_t reason; }` | 4 B | 合法命令未发射任何事件，或需补齐批次末尾精确逻辑时间戳（`NoOpReason::TimePulseNoExpiredTimers = 0`, `HandlerEmittedNothing = 1`） |
| **系统事件** | `SystemEvt::CommandDeduplicated` | `0xFFFF'0102` | `CommandDeduplicatedPayload { uint64_t last_seen_seq; }` | 8 B | `source_seq <= last_seen_seq` 时拦截重复命令，**不推进** `SourceSequenceTracker` |
| **系统事件** | `SystemEvt::CommandSequenceGap` | `0xFFFF'0103` | `CommandSequenceGapPayload { uint64_t expected_seq; }` | 8 B | `StrictContiguous` 策略下 `source_seq > last + 1` 时拒绝跳号命令，**不推进** `SourceSequenceTracker` |
| **系统事件** | `SystemEvt::CommandMalformed` | `0xFFFF'0104` | `CommandMalformedPayload { int32_t error_code; }` | 4 B | 命令长度不足 32B、魔数/版本错误、CRC32C 失败或未知系统指令时记录的审计拒绝事件 |
| **系统事件** | `SystemEvt::TimerScheduled` | `0xFFFF'0201` | `TimerEntry`（别名 `TimerSpec`） | 48 B | 业务调用 `emitter.schedule_*` 时发射，同步插入或更新（Upsert）`TimerHeap` |
| **系统事件** | `SystemEvt::TimerCancelled` | `0xFFFF'0202` | `TimerCancelledPayload { uint64_t timer_id; }` | 8 B | 业务调用 `emitter.cancel_timer` 时发射，同步从 `TimerHeap` 移除该定时器 |
| **系统事件** | `SystemEvt::TimerFired` | `0xFFFF'0203` | `TimerFiredPayload` | 32 B | 定时器到期触发 `on_timer` **之前**发射：`next_deadline_ns == 0` 表示单次定时器出堆，`> 0` 表示周期定时器重排至下一周期 |
| **系统事件** | `SystemEvt::LeaderPromoted` | `0xFFFF'0301` | `LeaderEpochInfo { incarnation, resumed_from_cmd_index, promoted_time_ns }` | 24 B | `StandbyNode::try_promote()` 接管主权后提交的首个纪元锚点批次，同步推进所有节点的 `incarnation` |

---

## 3.6 零拷贝帧视图：`CommandFrameView` 与 `EventFrameView`

在读取路径上，`CommandFrameView::parse(raw, verify_crc)` 与 `EventFrameView::parse(raw, verify_crc)` 在校验长度、魔数、版本号及可选 CRC32C 后，将头部拷贝至寄存器友好的值成员 `header_`，而对负载部分仅保留指向 `mmapq` 共享内存的 `std::span<const std::byte>` 借用切片（**零堆内存分配**）。

针对定长结构体读取，帧视图提供了两种严格规避 C++ 未对齐指针解引用未定义行为（UB）的访问接口：

1. **`frame.read_unaligned<T>()`（安全值读取，推荐默认）**：
   - 校验 `payload().size() == sizeof(T)`（不匹配返回 `ErrorCode::PayloadSizeMismatch`），通过 `std::memcpy(&out, payload_.data(), sizeof(T))` 读取；在现代 GCC/Clang `-O2/-O3` 下会被直接优化为单条/多条 `mov` 或 `ldp` 寄存器加载指令。
2. **`frame.try_as_aligned_ptr<T>()`（严格对齐零拷贝指针访问）**：
   - 适合超大定长结构体（例如包含多档行情快照的大对象）：仅当 `payload().size() == sizeof(T)` **且**底层映射地址满足 `(addr % alignof(T)) == 0` 时返回 `const T*` 只读指针，否则安全返回 `nullptr`。

---

## 3.7 三层可扩展编解码体系（`nes/codec.hpp`）

`NanoEventSourcing` 核心库保持**零第三方序列化库依赖**，同时通过三层编译期 Concept 抽象满足从极速 C 结构体到 SBE、FlatBuffers / Protobuf 的全场景需求。

### 第一层：`TrivialPayload`（极速定长结构体路径）

```cpp
template <typename T>
concept TrivialPayload =
    std::is_trivially_copyable_v<std::remove_cvref_t<T>> &&
    requires {
        { std::remove_cvref_t<T>::kMsgType } -> std::convertible_to<uint32_t>;
        { std::remove_cvref_t<T>::kPayloadVersion } -> std::convertible_to<uint16_t>;
    };
```

- **发送命令**：当 `alignof(T) <= 8` 时，`CommandSender::send(msg, seq, time_ns)` 直接在栈上构造紧凑连续的 `FramedCommand<T>`（`CommandHeader` + `T`），注意 `FramedCommand<T>::as_bytes()` 精确截取 `sizeof(CommandHeader) + sizeof(T)` 字节（妥善剔除 `sizeof(T) == 4` 时结构体尾部的 4 字节对齐填充），单次调用 `IndexedAppender::append` 完成无锁入队。
- **发射事件**：`EventEmitter::emit(event_msg)` 直接通过 `BatchWriter::append_reserved(48 + sizeof(T))` 在共享内存中预留槽位并原地写入，无任何中间缓冲区拷贝。
- **解码**：`nes::decode_trivial<T>(frame)` 自动核对 `frame.msg_type() == T::kMsgType`（以及事件帧的 `payload_version == T::kPayloadVersion`）与字节长度。

> [!TIP]
> 在定义 `TrivialPayload` 结构体时，若打算将其用于计算哈希摘要或跨编译器持久化，推荐像 `examples/trading_middle_office.cpp` 中的 `PlaceOrderCmd` 一样显式声明对齐填充字段（如 `uint8_t pad[3]{};`），避免隐式空洞。

### 第二层：`FlyweightViewCodec`（SBE / 零拷贝变长二进制视图）

对于金融行业广泛使用的 **Simple Binary Encoding (SBE)** 或自定义变长 Flyweight 视图，只要视图类 `ViewT` 提供以下两个接口：
- `std::span<const std::byte> bytes() const noexcept;`
- `static nes::Result<ViewT> wrap(std::span<const std::byte> bytes, uint16_t version) noexcept;`

即可直接使用内置适配器 `nes::FlyweightViewCodec<MySbeOrderView, /*MsgTypeId=*/2001, /*PayloadVer=*/1>`：

```cpp
struct SbeNewOrderView {
    std::span<const std::byte> buf{};

    [[nodiscard]] std::span<const std::byte> bytes() const noexcept { return buf; }

    [[nodiscard]] static nes::Result<SbeNewOrderView> wrap(
        std::span<const std::byte> raw,
        uint16_t /*version*/) noexcept {
        if (raw.size() < 24) {
            return std::unexpected(nes::Error{nes::ErrorCode::PayloadSizeMismatch});
        }
        return SbeNewOrderView{raw};
    }
};

using NewOrderSbeCodec = nes::FlyweightViewCodec<SbeNewOrderView, 2001, 1>;

// 发送端：
sender.send_with_codec<NewOrderSbeCodec>(SbeNewOrderView{encoded_sbe_span}, seq, ts);

// 接收/折叠端（零拷贝直接包装 mmap 内存切片！）：
auto view_res = nes::decode_with_codec<NewOrderSbeCodec, SbeNewOrderView>(frame);
```

### 第三层：`PayloadCodec<C, T>`（接入 FlatBuffers / Protobuf / 自定义多版本演进）

任何满足 `PayloadCodec<C, T>` Concept 的自定义编解码器均可无缝接入 `CommandSender::send_with_codec<C, T>`、`EventEmitter::emit_with_codec<C, T>` 与 `nes::decode_with_codec<C, T>`：

```cpp
template <typename C, typename T>
concept PayloadCodec = requires(const T& value, std::span<std::byte> out, mmapq::PayloadView in) {
    { C::msg_type() } noexcept -> std::same_as<uint32_t>;
    { C::payload_version() } noexcept -> std::same_as<uint16_t>;
    { C::encoded_size(value) } noexcept -> std::same_as<Result<std::size_t>>;
    { C::encode_into(value, out) } noexcept -> std::same_as<Result<void>>;
    { C::decode(in, uint16_t{}) } -> std::same_as<Result<T>>;
};
```

- **原地直写优势**：`EventEmitter::emit_with_codec<C, T>(msg)` 先调用 `C::encoded_size(msg)` 获知序列化后的精确字节数，随后直接向 `EventQueue` 申请共享内存切片 `out`，将 `out` 传给 `C::encode_into(msg, out)` **直接序列化进 `mmap` 映射页**！
- **Schema 多版本向后兼容**：`C::decode(in, version)` 的第二个参数在解析 `EventFrameView` 时会传入历史事件头中持久化的 `frame.payload_version()`。当业务升级事件结构（例如从 `v1` 升级到 `v2` 新增了风控标签字段）时，`decode` 可根据 `version == 1` 自动补齐默认值，无需重写历史归档事件流。
