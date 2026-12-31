#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "nes/codec.hpp"
#include "nes/detail/crc32c.hpp"
#include "nes/detail/hash.hpp"
#include "nes/version.hpp"
#include "nes/wire.hpp"

namespace {

struct SampleOrderCmd {
    static constexpr uint32_t kMsgType = 1001;
    static constexpr uint16_t kPayloadVersion = 2;

    uint64_t order_id{0};
    int64_t  price{0};
    uint32_t qty{0};
    uint32_t symbol{0};

    friend constexpr bool operator==(const SampleOrderCmd&, const SampleOrderCmd&) noexcept = default;
};
static_assert(nes::TrivialPayload<SampleOrderCmd>);

// Variable-length zero-copy SBE-like flyweight view: [uint16_t sym_len][char sym...][int64_t qty]
class SbeQuoteFlyweight {
public:
    SbeQuoteFlyweight() noexcept = default;
    explicit SbeQuoteFlyweight(std::span<const std::byte> raw) noexcept : raw_(raw) {}

    [[nodiscard]] static nes::Result<SbeQuoteFlyweight> wrap(
        std::span<const std::byte> bytes,
        uint16_t version) noexcept {
        if (version != 1U) {
            return std::unexpected(nes::Error{nes::ErrorCode::UnsupportedVersion});
        }
        if (bytes.size() < sizeof(uint16_t) + sizeof(int64_t)) {
            return std::unexpected(nes::Error{nes::ErrorCode::PayloadSizeMismatch});
        }
        uint16_t sym_len = 0;
        std::memcpy(&sym_len, bytes.data(), sizeof(uint16_t));
        if (bytes.size() != sizeof(uint16_t) + sym_len + sizeof(int64_t)) {
            return std::unexpected(nes::Error{nes::ErrorCode::PayloadSizeMismatch});
        }
        return SbeQuoteFlyweight{bytes};
    }

    [[nodiscard]] std::span<const std::byte> bytes() const noexcept { return raw_; }

    [[nodiscard]] std::string_view symbol() const noexcept {
        uint16_t sym_len = 0;
        std::memcpy(&sym_len, raw_.data(), sizeof(uint16_t));
        return std::string_view{
            reinterpret_cast<const char*>(raw_.data() + sizeof(uint16_t)),
            sym_len};
    }

    [[nodiscard]] int64_t qty() const noexcept {
        uint16_t sym_len = 0;
        std::memcpy(&sym_len, raw_.data(), sizeof(uint16_t));
        int64_t q = 0;
        std::memcpy(&q, raw_.data() + sizeof(uint16_t) + sym_len, sizeof(int64_t));
        return q;
    }

private:
    std::span<const std::byte> raw_{};
};

using QuoteViewCodec = nes::FlyweightViewCodec<SbeQuoteFlyweight, 2001, 1>;
static_assert(nes::PayloadCodec<QuoteViewCodec, SbeQuoteFlyweight>);

// Custom third-party-style variable-length codec (simulating FlatBuffers/Protobuf integration)
struct CustomNoteMsg {
    uint64_t account_id{0};
    std::string memo{};
};

struct CustomNoteCodec {
    static constexpr uint32_t msg_type() noexcept { return 3001; }
    static constexpr uint16_t payload_version() noexcept { return 3; }

    static nes::Result<std::size_t> encoded_size(const CustomNoteMsg& v) noexcept {
        return sizeof(uint64_t) + sizeof(uint32_t) + v.memo.size();
    }

    static nes::Result<void> encode_into(
        const CustomNoteMsg& v,
        std::span<std::byte> out) noexcept {
        const std::size_t needed = sizeof(uint64_t) + sizeof(uint32_t) + v.memo.size();
        if (out.size() < needed) {
            return std::unexpected(nes::Error{nes::ErrorCode::BufferTooSmall});
        }
        const auto len32 = static_cast<uint32_t>(v.memo.size());
        std::memcpy(out.data(), &v.account_id, sizeof(uint64_t));
        std::memcpy(out.data() + sizeof(uint64_t), &len32, sizeof(uint32_t));
        if (len32 > 0) {
            std::memcpy(out.data() + sizeof(uint64_t) + sizeof(uint32_t), v.memo.data(), len32);
        }
        return {};
    }

    static nes::Result<CustomNoteMsg> decode(mmapq::PayloadView in, uint16_t version) {
        if (version != payload_version()) {
            return std::unexpected(nes::Error{nes::ErrorCode::UnsupportedVersion});
        }
        if (in.size() < sizeof(uint64_t) + sizeof(uint32_t)) {
            return std::unexpected(nes::Error{nes::ErrorCode::PayloadSizeMismatch});
        }
        CustomNoteMsg out{};
        uint32_t len32 = 0;
        std::memcpy(&out.account_id, in.data(), sizeof(uint64_t));
        std::memcpy(&len32, in.data() + sizeof(uint64_t), sizeof(uint32_t));
        if (in.size() != sizeof(uint64_t) + sizeof(uint32_t) + len32) {
            return std::unexpected(nes::Error{nes::ErrorCode::PayloadSizeMismatch});
        }
        out.memo.assign(
            reinterpret_cast<const char*>(in.data() + sizeof(uint64_t) + sizeof(uint32_t)),
            len32);
        return out;
    }
};
static_assert(nes::PayloadCodec<CustomNoteCodec, CustomNoteMsg>);

TEST(WireAndCodecTest, VersionAndCrc32cHardwareMatchesSoftwareAndStandardVector) {
    EXPECT_EQ(nes::version_string(), "0.1.0");
    EXPECT_GT(nes::version_number(), 0U);

    // RFC 3720 Castagnoli standard check value for "123456789" is 0xE3069283
    constexpr std::string_view kVec = "123456789";
    EXPECT_EQ(nes::detail::crc32c_sw(kVec.data(), kVec.size()), 0xE306'9283U);
    EXPECT_EQ(nes::detail::crc32c(kVec.data(), kVec.size()), 0xE306'9283U);

    // Incremental split CRC32C equivalence
    const uint32_t part1 = nes::detail::crc32c_append(0U, kVec.data(), 4);
    const uint32_t part2 = nes::detail::crc32c_append(part1, kVec.data() + 4, 5);
    EXPECT_EQ(part2, 0xE306'9283U);

    // Hardware vs Software equivalence across arbitrary unaligned offsets and lengths 0..4111
    std::vector<uint8_t> pattern(4200);
    for (std::size_t i = 0; i < pattern.size(); ++i) {
        pattern[i] = static_cast<uint8_t>((i * 131U + 17U) & 0xFFU);
    }
    for (std::size_t offset = 0; offset < 8; ++offset) {
        for (std::size_t len : {std::size_t{0}, std::size_t{1}, std::size_t{3}, std::size_t{7},
                                std::size_t{8}, std::size_t{15}, std::size_t{31}, std::size_t{64},
                                std::size_t{257}, std::size_t{1024}, std::size_t{4099}}) {
            const uint32_t sw = nes::detail::crc32c_sw(pattern.data() + offset, len);
            const uint32_t hw = nes::detail::crc32c(pattern.data() + offset, len);
            EXPECT_EQ(hw, sw) << "Mismatch at offset=" << offset << " len=" << len;
        }
    }
}

TEST(WireAndCodecTest, CommandFrameEncodingDecodingAndCorruptionDetection) {
    const SampleOrderCmd orig{.order_id = 42, .price = 123450, .qty = 500, .symbol = 600036};
    const auto framed = nes::FramedCommand<SampleOrderCmd>::make(
        orig,
        /*source_id=*/7,
        /*source_seq=*/99,
        /*ingress_time_ns=*/1'000'000'000ULL,
        /*enable_crc32c=*/true);

    const auto raw_span = framed.as_bytes();
    ASSERT_EQ(raw_span.size(), sizeof(nes::CommandHeader) + sizeof(SampleOrderCmd));

    auto parsed = nes::CommandFrameView::parse(mmapq::PayloadView{raw_span}, true);
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->msg_type(), SampleOrderCmd::kMsgType);
    EXPECT_EQ(parsed->source_id(), 7U);
    EXPECT_EQ(parsed->source_seq(), 99ULL);
    EXPECT_EQ(parsed->ingress_time_ns(), 1'000'000'000ULL);
    EXPECT_TRUE(parsed->has_crc32c());
    EXPECT_FALSE(parsed->is_system());

    auto decoded = nes::decode_trivial<SampleOrderCmd>(*parsed);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(*decoded, orig);
    ASSERT_NE(parsed->try_as_aligned_ptr<SampleOrderCmd>(), nullptr);
    EXPECT_EQ(*parsed->try_as_aligned_ptr<SampleOrderCmd>(), orig);

    // 1. Flip a single bit in payload -> CrcMismatch
    std::vector<std::byte> mutated(raw_span.begin(), raw_span.end());
    mutated.back() ^= std::byte{0x01};
    auto crc_fail = nes::CommandFrameView::parse(mmapq::PayloadView{mutated}, true);
    ASSERT_FALSE(crc_fail.has_value());
    EXPECT_EQ(crc_fail.error(), nes::ErrorCode::CrcMismatch);

    // 2. Corrupt magic -> InvalidMagic
    mutated.assign(raw_span.begin(), raw_span.end());
    mutated[0] = std::byte{0x00};
    auto magic_fail = nes::CommandFrameView::parse(mmapq::PayloadView{mutated}, true);
    ASSERT_FALSE(magic_fail.has_value());
    EXPECT_EQ(magic_fail.error(), nes::ErrorCode::InvalidMagic);

    // 3. Corrupt wire_version -> UnsupportedVersion
    mutated.assign(raw_span.begin(), raw_span.end());
    mutated[2] = std::byte{99};
    auto ver_fail = nes::CommandFrameView::parse(mmapq::PayloadView{mutated}, true);
    ASSERT_FALSE(ver_fail.has_value());
    EXPECT_EQ(ver_fail.error(), nes::ErrorCode::UnsupportedVersion);

    // 4. Truncated frame -> FrameTooShort
    auto short_fail = nes::CommandFrameView::parse(
        mmapq::PayloadView{raw_span.first(sizeof(nes::CommandHeader) - 1)},
        true);
    ASSERT_FALSE(short_fail.has_value());
    EXPECT_EQ(short_fail.error(), nes::ErrorCode::FrameTooShort);
}

TEST(WireAndCodecTest, EventFrameFlyweightAndCustomPayloadCodecs) {
    // Build variable-length SBE flyweight buffer: "600519.SH" + qty=800
    const std::string_view sym = "600519.SH";
    const auto sym_len = static_cast<uint16_t>(sym.size());
    const int64_t qty = 800;
    std::vector<std::byte> sbe_raw(sizeof(uint16_t) + sym.size() + sizeof(int64_t));
    std::memcpy(sbe_raw.data(), &sym_len, sizeof(uint16_t));
    std::memcpy(sbe_raw.data() + sizeof(uint16_t), sym.data(), sym.size());
    std::memcpy(sbe_raw.data() + sizeof(uint16_t) + sym.size(), &qty, sizeof(int64_t));

    auto fw_in = SbeQuoteFlyweight::wrap(sbe_raw, 1).value();
    const std::size_t body_sz = QuoteViewCodec::encoded_size(fw_in).value();

    std::vector<std::byte> evt_frame_buf(sizeof(nes::EventHeader) + body_sz);
    ASSERT_TRUE(
        QuoteViewCodec::encode_into(
            fw_in,
            std::span<std::byte>{evt_frame_buf}.subspan(sizeof(nes::EventHeader)))
            .has_value());

    nes::EventHeader eh{};
    eh.flags = static_cast<uint8_t>(nes::kEvtFlagHasCrc32c | nes::kEvtFlagEndOfBatch);
    eh.msg_type = QuoteViewCodec::msg_type();
    eh.command_index = 12;
    eh.source_id = 3;
    eh.event_index_in_batch = 0;
    eh.payload_version = QuoteViewCodec::payload_version();
    eh.source_seq = 55;
    eh.event_time_ns = 999'000ULL;
    eh.payload_crc32c = nes::detail::crc32c(
        std::span<const std::byte>{evt_frame_buf}.subspan(sizeof(nes::EventHeader)));
    std::memcpy(evt_frame_buf.data(), &eh, sizeof(eh));

    auto evt_view = nes::EventFrameView::parse(mmapq::PayloadView{evt_frame_buf}, true);
    ASSERT_TRUE(evt_view.has_value());
    EXPECT_TRUE(evt_view->is_end_of_batch());
    EXPECT_EQ(evt_view->command_index(), 12);

    auto fw_out = nes::decode_with_codec<QuoteViewCodec, SbeQuoteFlyweight>(*evt_view);
    ASSERT_TRUE(fw_out.has_value());
    EXPECT_EQ(fw_out->symbol(), "600519.SH");
    EXPECT_EQ(fw_out->qty(), 800);
    // Zero-copy guarantee: flyweight bytes point straight inside evt_frame_buf!
    EXPECT_EQ(fw_out->bytes().data(), evt_frame_buf.data() + sizeof(nes::EventHeader));

    // Custom codec round-trip
    const CustomNoteMsg note{.account_id = 777, .memo = "Institutional Cross Order"};
    const std::size_t note_sz = CustomNoteCodec::encoded_size(note).value();
    std::vector<std::byte> note_buf(note_sz);
    ASSERT_TRUE(CustomNoteCodec::encode_into(note, note_buf).has_value());
    auto decoded_note = CustomNoteCodec::decode(mmapq::PayloadView{note_buf}, 3);
    ASSERT_TRUE(decoded_note.has_value());
    EXPECT_EQ(decoded_note->account_id, 777ULL);
    EXPECT_EQ(decoded_note->memo, "Institutional Cross Order");
}

} // namespace
