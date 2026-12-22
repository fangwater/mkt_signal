#pragma once
#include <cstddef>
#include <cstdint>

// Flat copies of the SDK callback payloads. Values stay in exchange units;
// scaling and semantics live in src/emt/normalize.rs.
struct EmtTick {
    uint64_t seq, buy_id, sell_id, quantity, value, exchange_time;
    uint64_t nic_ns;
    int64_t recv_ns;
    uint32_t price;
    uint16_t channel;
    uint8_t market;      // 1 = SSE, 2 = SZSE
    uint8_t record;      // 1 = SSE merged tick, 2 = SZSE order, 3 = SZSE execution
    uint8_t tick_type;   // SSE A/D/T/S; SZSE execution 4/F
    uint8_t side;
    uint8_t order_type;  // SZSE order 1/2/U
    uint8_t security_type, sub_security_type;  // 255 when the feed has none
    uint8_t rebuilt;     // 1 when delivered by a rebuild request
    char symbol[9];
};
struct EmtSnap {
    uint64_t trades, quantity, value, exchange_time;
    uint64_t nic_ns;
    int64_t recv_ns;
    uint64_t bid_quantity[10], ask_quantity[10];
    uint32_t bid_price[10], ask_price[10];
    uint32_t pre_close, open, high, low, last, close, upper_limit, lower_limit;
    uint32_t trading_date;  // SSE only; SZSE carries the date in exchange_time
    uint8_t market, status, instrument_status, security_type;
    char symbol[9];
};
struct EmtChannel {
    int32_t quote_type, efvi, rx_cpu, handle_cpu, rx_buffer, queue;
    uint16_t port;
    const char* interface_name;
    const char* multicast_ip;
};
using EmtTickCallback = void (*)(void*, const EmtTick*);
using EmtSnapCallback = void (*)(void*, const EmtSnap*);

extern "C" {
size_t emt_l2_tick_size();
size_t emt_l2_snap_size();
void* emt_l2_create(const char* library, const char* log_file, EmtTickCallback, EmtSnapCallback,
                    void* context, char* error, size_t error_size);
void emt_l2_destroy(void*);
int emt_l2_version(void*, char* out, size_t size);
int emt_l2_login(void*, const char* ip, uint16_t port, const char* user, const char* password);
int emt_l2_configure(void*, const EmtChannel*, size_t count);
int emt_l2_start(void*);
uint64_t emt_l2_unknown_ticks(void*);
int emt_l2_rebuild_sze(void*, const char* ip, uint16_t port, uint32_t channel, uint64_t begin, uint64_t end);
int emt_l2_rebuild_sse(void*, const char* ip, uint16_t port, uint32_t category, uint32_t channel,
                       uint64_t begin, uint64_t end);
}
