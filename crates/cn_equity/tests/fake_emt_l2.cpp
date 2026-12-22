// Stand-in for libemt_quote_api_lv2.so built from the official headers.
// Emits a fixed script from its own thread; opens no sockets.
#include "quote_api_lv2.h"
#include <cstring>
#include <thread>

namespace EMQ {
namespace API {
namespace {
void head(EMQSzeHead& h, unsigned long long seq) {
    h.m_channel_num = 2011;
    h.m_sequence_num = seq;
    h.m_quote_update_time = 20261222093000010ULL;
    h.m_security_type = 1;
    std::memcpy(h.m_symbol, "000001", 7);
}
void order(QuoteSpiLv2* spi, unsigned long long seq, char side) {
    EMQSzeTickOrder o;
    head(o.m_head, seq);
    o.m_order_price = 100100;
    o.m_order_quantity = 20000;
    o.m_side_flag = side;
    o.m_order_type = '2';
    EMQSzeTick t;
    t.m_tick_type = kTickTypeOrder;
    t.m_tick_order = &o;
    spi->OnLv2TickSze(&t);
    std::memset(static_cast<void*>(&o), 0xff, sizeof(o));  // the bridge must have copied the pointee
}
void execution(QuoteSpiLv2* spi, unsigned long long seq, char type, long long buy, long long sell) {
    EMQSzeTickExe x;
    head(x.m_head, seq);
    x.m_trade_buy_num = buy;
    x.m_trade_sell_num = sell;
    x.m_trade_price = type == 'F' ? 100100 : 0;
    x.m_trade_quantity = 10000;
    x.m_trade_type = type;
    EMQSzeTick t;
    t.m_tick_type = kTickTypeExe;
    t.m_tick_exe = &x;
    spi->OnLv2TickSze(&t);
}
void sse(QuoteSpiLv2* spi, unsigned long long seq) {
    EMQSseTick t;
    t.m_tick_index = seq;
    t.m_channel_num = 3;
    std::memcpy(t.m_symbol, "600000", 7);
    t.m_tick_time = 9300001;
    t.m_tick_type = 'T';
    t.m_buy_num = 1;
    t.m_sell_num = 2;
    t.m_price = 10010;
    t.m_quantity = 200000;
    t.m_trade_value = 200200000;
    spi->OnLv2TickSse(&t);
}
class Fake final : public QuoteApiLv2 {
    QuoteSpiLv2* spi = nullptr;
    std::thread worker;
    bool logged_in = false, configured = false;

public:
    void RegisterSpi(QuoteSpiLv2* s) override { spi = s; }
    const char* GetApiVersion() override { return "fake-1"; }
    int32_t Login(const char* ip, const uint16_t port, const char* user, const char* password) override {
        logged_in = !std::strcmp(ip, "127.0.0.1") && port == 1 && !std::strcmp(user, "user") &&
                    !std::strcmp(password, "password");
        return logged_in ? 0 : 7;
    }
    int32_t SetChannelConfig(EMQConfigLv2* c, uint32_t n) override {
        configured = logged_in && n == 4 && c[0].enable && c[0].mode == kNormal && c[0].quote_type == kSzeTick &&
                     !std::strcmp(c[0].eth_name, "eth0") && !std::strcmp(c[0].multicast_ip, "239.0.0.1") &&
                     c[0].multicast_port == 30001 && c[0].rx_cpu_id == 2 && c[0].handle_cpu_id == 3 &&
                     c[0].rx_pkt_num == 8 && c[0].spsc_size == 64 && c[1].quote_type == kSseTick &&
                     c[2].quote_type == kSzeSnap && c[2].rx_cpu_id == -1 && c[3].quote_type == kSseSnap;
        return configured ? 0 : 8;
    }
    int32_t Start() override {
        if (!configured) return 9;
        worker = std::thread([this] {
            order(spi, 1, '1');
            order(spi, 2, '2');
            execution(spi, 3, 'F', 1, 2);
            execution(spi, 5, '4', 1, 0);  // 4 is missing
            EMQSzeTick bond;
            bond.m_tick_type = kTickTypeBondOrder;
            bond.m_tick_order = nullptr;
            spi->OnLv2TickSze(&bond);
            sse(spi, 1);
            EMQSseSnap s;
            s.m_head.m_quote_date_year = 2026;
            s.m_head.m_quote_date_month = 12;
            s.m_head.m_quote_date_day = 22;
            s.m_quote_update_time = 93000;
            std::memcpy(s.m_symbol, "600000", 7);
            s.m_instrument_status = 3;
            s.m_bid_unit[9].m_price = 10000;
            s.m_bid_unit[9].m_quantity = 5000;
            s.m_bid_unit[0].m_price = 10010;
            s.m_bid_unit[0].m_quantity = 300000;
            s.m_ask_unit[0].m_price = 10020;
            s.m_ask_unit[0].m_quantity = 200000;
            spi->OnLv2SnapSse(&s);
        });
        return 0;
    }
    int32_t Stop() override {
        if (worker.joinable()) worker.join();
        return 0;
    }
    void Release() override { delete this; }
    int32_t RebuildQuoteSze(char*, uint16_t, QuoteSpiLv2* s, uint32_t channel, uint64_t begin,
                            uint64_t end) override {
        if (channel != 2011) return 10;
        for (auto seq = begin; seq <= end; ++seq) order(s, seq, '1');
        return 0;
    }
    int32_t RebuildQuoteSse(char*, uint16_t, QuoteSpiLv2* s, uint32_t category, uint32_t channel, uint64_t begin,
                            uint64_t end) override {
        if (category != 6 || channel != 3) return 11;
        for (auto seq = begin; seq <= end; ++seq) sse(s, seq);
        return 0;
    }
    uint64_t GetPacketHardwareRXTs(void* packet) override { return packet ? 123456789 : 0; }
};
}  // namespace
__attribute__((visibility("default"))) QuoteApiLv2* QuoteApiLv2::CreateQuoteApiLv2(const char*, EMQ_LOG_LEVEL) {
    return new Fake;
}
}  // namespace API
}  // namespace EMQ
