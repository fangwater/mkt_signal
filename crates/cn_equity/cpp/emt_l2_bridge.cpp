#include "emt_l2_bridge.h"
#include "quote_api_lv2.h"
#include <atomic>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <dlfcn.h>
#include <stdexcept>
#include <type_traits>
#include <vector>

namespace {
using namespace EMQ::API;
constexpr int invalid = -9901;

// The SDK structs are the ABI. A changed SDK must fail the build, not the session.
static_assert(sizeof(EMQSseTick) == 72);
static_assert(offsetof(EMQSseTick, m_tick_index) == 9);
static_assert(offsetof(EMQSseTick, m_side_flag) == 71);
static_assert(sizeof(EMQSzeHead) == 43);
static_assert(sizeof(EMQSzeTickOrder) == 72);
static_assert(sizeof(EMQSzeTickExe) == 72);
static_assert(sizeof(EMQSzeTick) == 12);
static_assert(sizeof(EMQSseSnap) == 440);
static_assert(sizeof(EMQSzeSnap) == 376);
static_assert(std::is_trivially_copyable_v<EmtTick> && std::is_standard_layout_v<EmtTick>);
static_assert(std::is_trivially_copyable_v<EmtSnap> && std::is_standard_layout_v<EmtSnap>);

void message(char* out, size_t size, const char* text) {
    if (out && size) std::snprintf(out, size, "%s", text ? text : "EMT L2 bridge failure");
}
template <size_t N> void copy(char (&out)[N], const char* text) {
    if (!text || std::strlen(text) >= N) throw std::invalid_argument("EMT L2 field exceeds SDK capacity");
    std::memcpy(out, text, std::strlen(text) + 1);
}
template <typename T> void symbol(char (&out)[9], const T (&in)[9]) {
    static_assert(sizeof(T) == 1);
    std::memcpy(out, in, 8);
    out[8] = 0;
}
int64_t now_ns() {
    timespec t{};
    clock_gettime(CLOCK_REALTIME, &t);
    return int64_t(t.tv_sec) * 1000000000 + t.tv_nsec;
}

class Spi final : public QuoteSpiLv2 {
    EmtTickCallback on_tick;
    EmtSnapCallback on_snap;
    void* context;
    const bool rebuilt;

    // The hardware timestamp is only defined inside a live callback.
    uint64_t nic(void* packet) const { return rebuilt || !api ? 0 : api->GetPacketHardwareRXTs(packet); }
    static void head(EmtTick& e, const EMQSzeHead& h) {
        e.market = 2;
        e.seq = h.m_sequence_num;
        e.channel = h.m_channel_num;
        e.exchange_time = h.m_quote_update_time;
        e.security_type = h.m_security_type;
        e.sub_security_type = h.m_sub_security_type;
        symbol(e.symbol, h.m_symbol);
    }

public:
    QuoteApiLv2* api = nullptr;
    std::atomic<uint64_t> unknown{0};
    Spi(EmtTickCallback tick, EmtSnapCallback snap, void* ctx, bool rebuild)
        : on_tick(tick), on_snap(snap), context(ctx), rebuilt(rebuild) {}

    void OnLv2TickSze(EMQSzeTick* p) override {
        if (!p) return;
        EmtTick e{};
        e.recv_ns = now_ns();
        e.rebuilt = rebuilt;
        if (p->m_tick_type == kTickTypeOrder && p->m_tick_order) {
            const auto& o = *p->m_tick_order;
            head(e, o.m_head);
            e.record = 2;
            e.price = o.m_order_price;
            e.quantity = o.m_order_quantity;
            e.side = static_cast<uint8_t>(o.m_side_flag);
            e.order_type = static_cast<uint8_t>(o.m_order_type);
        } else if (p->m_tick_type == kTickTypeExe && p->m_tick_exe) {
            const auto& x = *p->m_tick_exe;
            head(e, x.m_head);
            e.record = 3;
            e.buy_id = static_cast<uint64_t>(x.m_trade_buy_num);
            e.sell_id = static_cast<uint64_t>(x.m_trade_sell_num);
            e.price = x.m_trade_price;
            e.quantity = static_cast<uint64_t>(x.m_trade_quantity);
            e.tick_type = static_cast<uint8_t>(x.m_trade_type);
        } else {
            unknown.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        e.nic_ns = nic(p);
        on_tick(context, &e);
    }
    void OnLv2TickSse(EMQSseTick* p) override {
        if (!p) return;
        EmtTick e{};
        e.recv_ns = now_ns();
        e.rebuilt = rebuilt;
        e.market = 1;
        e.record = 1;
        e.seq = p->m_tick_index;
        e.channel = p->m_channel_num;
        e.exchange_time = p->m_tick_time;
        e.tick_type = p->m_tick_type;
        e.side = p->m_side_flag;
        e.buy_id = p->m_buy_num;
        e.sell_id = p->m_sell_num;
        e.price = p->m_price;
        e.quantity = p->m_quantity;
        e.value = p->m_trade_value;
        e.security_type = e.sub_security_type = 255;
        symbol(e.symbol, p->m_symbol);
        e.nic_ns = nic(p);
        on_tick(context, &e);
    }
    void OnLv2SnapSze(EMQSzeSnap* p) override {
        if (!p) return;
        EmtSnap e{};
        e.recv_ns = now_ns();
        e.market = 2;
        e.exchange_time = p->m_head.m_quote_update_time;
        e.security_type = p->m_head.m_security_type;
        symbol(e.symbol, p->m_head.m_symbol);
        e.status = p->m_trading_status;
        e.upper_limit = p->m_upper_limit_price;
        e.lower_limit = p->m_low_limit_price;
        fill(e, *p);
        e.nic_ns = nic(p);
        on_snap(context, &e);
    }
    void OnLv2SnapSse(EMQSseSnap* p) override {
        if (!p) return;
        EmtSnap e{};
        e.recv_ns = now_ns();
        e.market = 1;
        e.exchange_time = p->m_quote_update_time;
        e.trading_date = p->m_head.m_quote_date_year * 10000u + p->m_head.m_quote_date_month * 100u +
                         p->m_head.m_quote_date_day;
        e.security_type = p->m_security_type;
        symbol(e.symbol, p->m_symbol);
        e.status = p->m_trading_status;
        e.instrument_status = p->m_instrument_status;
        fill(e, *p);
        e.nic_ns = nic(p);
        on_snap(context, &e);
    }

private:
    template <typename T> static void fill(EmtSnap& e, const T& p) {
        e.trades = p.m_total_trade_num;
        e.quantity = p.m_total_quantity;
        e.value = p.m_total_value;
        e.pre_close = p.m_pre_close_price;
        e.open = p.m_open_price;
        e.high = p.m_day_high_price;
        e.low = p.m_day_low_price;
        e.last = p.m_last_price;
        e.close = p.m_today_close_price;
        for (size_t i = 0; i < 10; ++i) {
            e.bid_price[i] = p.m_bid_unit[i].m_price;
            e.bid_quantity[i] = p.m_bid_unit[i].m_quantity;
            e.ask_price[i] = p.m_ask_unit[i].m_price;
            e.ask_quantity[i] = p.m_ask_unit[i].m_quantity;
        }
    }
};

struct Handle {
    Spi live, rebuild;
    QuoteApiLv2* api = nullptr;
    bool started = false;

    Handle(const char* path, const char* log, EmtTickCallback tick, EmtSnapCallback snap, void* ctx)
        : live(tick, snap, ctx, false), rebuild(tick, snap, ctx, true) {
        // NODELETE: vendor threads and static loggers may outlive Release().
        void* library = dlopen(path, RTLD_NOW | RTLD_LOCAL | RTLD_NODELETE);
        if (!library) throw std::runtime_error(dlerror());
        using Create = decltype(&QuoteApiLv2::CreateQuoteApiLv2);
        auto create = reinterpret_cast<Create>(
            dlsym(library, "_ZN3EMQ3API11QuoteApiLv217CreateQuoteApiLv2EPKcNS0_13EMQ_LOG_LEVELE"));
        if (!create) throw std::runtime_error("missing EMT CreateQuoteApiLv2 symbol");
        api = create(log, EMQ_LOG_LEVEL_INFO);
        if (!api) throw std::runtime_error("EMT L2 factory returned null");
        live.api = api;
        api->RegisterSpi(&live);
    }
    ~Handle() {
        try {
            if (started) api->Stop();
            api->Release();
        } catch (...) {
        }
    }
};
template <typename F> int request(void* h, F f) {
    try {
        return h ? f(*static_cast<Handle*>(h)) : invalid;
    } catch (...) {
        return invalid;
    }
}
}  // namespace

extern "C" size_t emt_l2_tick_size() { return sizeof(EmtTick); }
extern "C" size_t emt_l2_snap_size() { return sizeof(EmtSnap); }
extern "C" void* emt_l2_create(const char* library, const char* log_file, EmtTickCallback tick,
                               EmtSnapCallback snap, void* context, char* error, size_t size) {
    try {
        return new Handle(library, log_file, tick, snap, context);
    } catch (const std::exception& e) {
        message(error, size, e.what());
    } catch (...) {
        message(error, size, nullptr);
    }
    return nullptr;
}
extern "C" void emt_l2_destroy(void* h) { delete static_cast<Handle*>(h); }
extern "C" int emt_l2_version(void* h, char* out, size_t size) {
    return request(h, [&](Handle& x) {
        message(out, size, x.api->GetApiVersion());
        return 0;
    });
}
extern "C" int emt_l2_login(void* h, const char* ip, uint16_t port, const char* user, const char* password) {
    return request(h, [&](Handle& x) { return x.api->Login(ip, port, user, password); });
}
extern "C" int emt_l2_configure(void* h, const EmtChannel* channels, size_t count) {
    return request(h, [&](Handle& x) {
        std::vector<EMQConfigLv2> configs(count);
        for (size_t i = 0; i < count; ++i) {
            const auto& in = channels[i];
            auto& out = configs[i];
            out.enable = true;
            out.mode = in.efvi ? kEFVI : kNormal;
            out.quote_type = static_cast<EMQType>(in.quote_type);
            copy(out.eth_name, in.interface_name);
            copy(out.multicast_ip, in.multicast_ip);
            out.multicast_port = in.port;
            out.rx_cpu_id = in.rx_cpu;
            out.handle_cpu_id = in.handle_cpu;
            out.rx_pkt_num = in.rx_buffer;
            out.spsc_size = in.queue;
        }
        return x.api->SetChannelConfig(configs.data(), static_cast<uint32_t>(count));
    });
}
extern "C" int emt_l2_start(void* h) {
    return request(h, [](Handle& x) {
        x.started = true;
        return x.api->Start();
    });
}
extern "C" uint64_t emt_l2_unknown_ticks(void* h) {
    if (!h) return 0;
    auto& x = *static_cast<Handle*>(h);
    return x.live.unknown.load(std::memory_order_relaxed) + x.rebuild.unknown.load(std::memory_order_relaxed);
}
extern "C" int emt_l2_rebuild_sze(void* h, const char* ip, uint16_t port, uint32_t channel, uint64_t begin,
                                  uint64_t end) {
    return request(h, [&](Handle& x) {
        return x.api->RebuildQuoteSze(const_cast<char*>(ip), port, &x.rebuild, channel, begin, end);
    });
}
extern "C" int emt_l2_rebuild_sse(void* h, const char* ip, uint16_t port, uint32_t category, uint32_t channel,
                                  uint64_t begin, uint64_t end) {
    return request(h, [&](Handle& x) {
        return x.api->RebuildQuoteSse(const_cast<char*>(ip), port, &x.rebuild, category, channel, begin, end);
    });
}
