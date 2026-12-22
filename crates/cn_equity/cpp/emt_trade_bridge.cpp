#include "emt_trade_bridge.h"
#include "emt_trader_api.h"
#include <cstdio>
#include <cstring>
#include <dlfcn.h>
#include <stdexcept>

namespace {
using namespace EMT::API;
constexpr int invalid = -9901;

void message(char* out, size_t size, const char* text) {
    if (out && size) std::snprintf(out, size, "%s", text ? text : "EMT trade bridge failure");
}
// Values of Kind in src/emt/msg.rs.
enum Kind : uint32_t {
    InsertOrder = 5701,
    CancelOrder = 5702,
    OnOrderEvent = 5751,
    OnTradeEvent = 5752,
    OnCancelOrderError = 5753,
    OnConnected = 5754,
    OnDisconnected = 5755,
    OnError = 5756,
    QueryETF = 9601,
    QueryETFTickerBasket = 9602,
    QueryPositionByPage = 9603,
    QueryFund = 9604,
    QueryMaxTradableQty = 9605,
    QueryOrdersByPage = 9606,
    QueryTradesByPage = 9607,
    QuerySecurityInfo = 9608,
};

// Passes every callback on unchanged.
class Spi final : public TraderSpi {
    EmtTradeCallback callback;
    void* context;
    template <typename T> void send(Kind kind, int request, bool last, const EMTRI* error, const T* body) {
        callback(context, kind, request, last, error, body, body ? sizeof(T) : 0);
    }
    // The row, or zeros, followed by the callback's three page scalars.
    template <typename T>
    void page(Kind kind, const T* row, int64_t count, int64_t sequence, int64_t reference, int request, bool last) {
        const int64_t info[3] = {count, row ? sequence : 0, reference};
        char body[sizeof(T) + sizeof(info)] = {};
        if (row) std::memcpy(body, row, sizeof(T));
        std::memcpy(body + sizeof(T), info, sizeof(info));
        callback(context, kind, request, last, nullptr, body, sizeof(body));
    }

public:
    Spi(EmtTradeCallback cb, void* ctx) : callback(cb), context(ctx) {}
    void OnConnected() override { send<char>(Kind::OnConnected, 0, true, nullptr, nullptr); }
    void OnDisconnected(int reason) override { send(Kind::OnDisconnected, 0, true, nullptr, &reason); }
    void OnError(EMTRI* e) override { send<char>(Kind::OnError, 0, true, e, nullptr); }
    void OnOrderEvent(EMTOrderInfo* p, EMTRI* e, uint64_t) override { send(Kind::OnOrderEvent, 0, true, e, p); }
    void OnTradeEvent(EMTTradeReport* p, uint64_t) override { send(Kind::OnTradeEvent, 0, true, nullptr, p); }
    void OnCancelOrderError(EMTOrderCancelInfo* p, EMTRI* e, uint64_t) override {
        send(Kind::OnCancelOrderError, 0, true, e, p);
    }
    void OnQueryETF(EMTQueryETFBaseRsp* p, EMTRI* e, int request, bool last, uint64_t) override {
        send(QueryETF, request, last, e, p);
    }
    void OnQueryETFBasket(EMTQueryETFComponentRsp* p, EMTRI* e, int request, bool last, uint64_t) override {
        send(QueryETFTickerBasket, request, last, e, p);
    }
    void OnQueryPositionByPage(EMTQueryStkPositionRsp* p, int64_t count, int64_t sequence, int64_t reference,
                               int request, bool last, uint64_t) override {
        page(QueryPositionByPage, p, count, sequence, reference, request, last);
    }
    void OnQueryOrderByPage(EMTQueryOrderRsp* p, int64_t count, int64_t sequence, int64_t reference, int request,
                            bool last, uint64_t) override {
        page(QueryOrdersByPage, p, count, sequence, reference, request, last);
    }
    void OnQueryTradeByPage(EMTQueryTradeRsp* p, int64_t count, int64_t sequence, int64_t reference, int request,
                            bool last, uint64_t) override {
        page(QueryTradesByPage, p, count, sequence, reference, request, last);
    }
    void OnQuerySecurityInfo(EMTQuerySecurityInfoRsp* p, EMTRI* e, int request, bool last, uint64_t) override {
        send(QuerySecurityInfo, request, last, e, p);
    }
    void OnQueryFund(EMTQueryFundRsp* p, EMTRI* e, int request, uint64_t) override {
        send(QueryFund, request, true, e, p);
    }
    void OnQueryMaxTradableQty(EMTQueryMaxTradableQtyRsp* p, EMTRI* e, int request, uint64_t) override {
        send(QueryMaxTradableQty, request, true, e, p);
    }
};

struct Handle {
    Spi spi;
    TraderApi* api = nullptr;
    uint64_t session = 0;

    Handle(const char* path, uint8_t client, const char* log, EmtTradeCallback cb, void* ctx) : spi(cb, ctx) {
        // NODELETE: vendor threads and static loggers may outlive Release().
        void* library = dlopen(path, RTLD_NOW | RTLD_LOCAL | RTLD_NODELETE);
        if (!library) throw std::runtime_error(dlerror());
        using Create = decltype(&TraderApi::CreateTraderApi);
        auto create =
            reinterpret_cast<Create>(dlsym(library, "_ZN3EMT3API9TraderApi15CreateTraderApiEhPKc13EMT_LOG_LEVEL"));
        if (!create) throw std::runtime_error("missing EMT CreateTraderApi symbol");
        api = create(client, log, EMT_LOG_LEVEL_INFO);
        if (!api) throw std::runtime_error("EMT trader factory returned null");
        api->RegisterSpi(&spi);
        // Replays the whole trading day after login, so a restart sees its own orders.
        api->SubscribePublicTopic(EMT_TERT_RESTART);
    }
    ~Handle() {
        try {
            if (session) api->Logout(session);
            api->Release();
        } catch (...) {
        }
    }
    int last_error(char* out, size_t size) {
        const EMTRI* e = api->GetApiLastError();
        message(out, size, e && e->error_id ? e->error_msg : nullptr);
        return e && e->error_id ? e->error_id : invalid;
    }
};
template <typename T> T argument(const void* body) {
    T value;
    std::memcpy(static_cast<void*>(&value), body, sizeof(T));
    return value;
}
template <typename T> T with_ticker(const void* body) {
    T value = argument<T>(body);
    value.ticker[sizeof(value.ticker) - 1] = 0;
    return value;
}
}  // namespace

extern "C" size_t emt_trade_layout(size_t* out, size_t capacity) {
#define AT(type, field) offsetof(type, field)
    const size_t layout[] = {
        sizeof(EMTRI),
        sizeof(EMTOrderInsertInfo),
        sizeof(EMTOrderInfo),
        sizeof(EMTTradeReport),
        sizeof(EMTOrderCancelInfo),
        sizeof(EMTQueryETFBaseReq),
        sizeof(EMTQueryETFBaseRsp),
        sizeof(EMTQueryETFComponentReq),
        sizeof(EMTQueryETFComponentRsp),
        sizeof(EMTQueryStkPositionRsp),
        sizeof(EMTQueryFundRsp),
        sizeof(EMTQueryMaxTradableQtyReq),
        sizeof(EMTQueryMaxTradableQtyRsp),
        sizeof(EMTQueryByPageReq),
        sizeof(EMTQuerySecurityInfoReq),
        sizeof(EMTQuerySecurityInfoRsp),
        AT(EMTQuerySecurityInfoReq, market),
        AT(EMTQuerySecurityInfoRsp, qty_unit),
        AT(EMTQuerySecurityInfoRsp, day_trading),
        AT(EMTQuerySecurityInfoRsp, highest_price),
        AT(EMTQuerySecurityInfoRsp, minimum_price),
        AT(EMTQuerySecurityInfoRsp, price_unit),
        AT(EMTQueryByPageReq, req_count),
        AT(EMTQueryByPageReq, reference),
        AT(EMTOrderInsertInfo, order_client_id),
        AT(EMTOrderInsertInfo, ticker),
        AT(EMTOrderInsertInfo, market),
        AT(EMTOrderInsertInfo, price),
        AT(EMTOrderInsertInfo, quantity),
        AT(EMTOrderInsertInfo, price_type),
        AT(EMTOrderInsertInfo, side),
        AT(EMTOrderInsertInfo, position_effect),
        AT(EMTOrderInsertInfo, business_type),
        AT(EMTOrderInfo, order_client_id),
        AT(EMTOrderInfo, order_cancel_emt_id),
        AT(EMTOrderInfo, ticker),
        AT(EMTOrderInfo, side),
        AT(EMTOrderInfo, business_type),
        AT(EMTOrderInfo, qty_traded),
        AT(EMTOrderInfo, qty_left),
        AT(EMTOrderInfo, update_time),
        AT(EMTOrderInfo, order_status),
        AT(EMTOrderInfo, order_submit_status),
        AT(EMTTradeReport, order_client_id),
        AT(EMTTradeReport, ticker),
        AT(EMTTradeReport, exec_id),
        AT(EMTTradeReport, price),
        AT(EMTTradeReport, quantity),
        AT(EMTTradeReport, trade_amount),
        AT(EMTTradeReport, report_index),
        AT(EMTTradeReport, trade_type),
        AT(EMTTradeReport, side),
        AT(EMTOrderCancelInfo, order_emt_id),
        AT(EMTQueryETFBaseReq, ticker),
        AT(EMTQueryETFBaseRsp, etf),
        AT(EMTQueryETFBaseRsp, unit),
        AT(EMTQueryETFBaseRsp, subscribe_status),
        AT(EMTQueryETFBaseRsp, redemption_status),
        AT(EMTQueryETFBaseRsp, max_cash_ratio),
        AT(EMTQueryETFBaseRsp, estimate_amount),
        AT(EMTQueryETFBaseRsp, total_amount),
        AT(EMTQueryETFBaseRsp, day_trading),
        AT(EMTQueryETFBaseRsp, creation_to_redemption),
        AT(EMTQueryETFComponentReq, ticker),
        AT(EMTQueryETFComponentRsp, component_ticker),
        AT(EMTQueryETFComponentRsp, quantity),
        AT(EMTQueryETFComponentRsp, component_market),
        AT(EMTQueryETFComponentRsp, replace_type),
        AT(EMTQueryETFComponentRsp, creation_premium_ratio),
        AT(EMTQueryETFComponentRsp, creation_amount),
        AT(EMTQueryETFComponentRsp, redemption_amount),
        AT(EMTQueryStkPositionRsp, market),
        AT(EMTQueryStkPositionRsp, total_qty),
        AT(EMTQueryStkPositionRsp, sellable_qty),
        AT(EMTQueryStkPositionRsp, yesterday_position),
        AT(EMTQueryStkPositionRsp, purchase_redeemable_qty),
        AT(EMTQueryFundRsp, buying_power),
        AT(EMTQueryFundRsp, withholding_amount),
        AT(EMTQueryMaxTradableQtyReq, market),
        AT(EMTQueryMaxTradableQtyReq, side),
        AT(EMTQueryMaxTradableQtyReq, business_type),
    };
#undef AT
    constexpr size_t count = sizeof(layout) / sizeof(*layout);
    if (capacity >= count) std::memcpy(out, layout, sizeof(layout));
    return count;
}
extern "C" void* emt_trade_create(const char* library, uint8_t client, const char* log_dir, EmtTradeCallback cb,
                                  void* context, char* error, size_t size) {
    try {
        return new Handle(library, client, log_dir, cb, context);
    } catch (const std::exception& e) {
        message(error, size, e.what());
    } catch (...) {
        message(error, size, nullptr);
    }
    return nullptr;
}
extern "C" void emt_trade_destroy(void* h) { delete static_cast<Handle*>(h); }
extern "C" int emt_trade_login(void* h, const char* ip, uint16_t port, const char* user, const char* password,
                               bool udp, const char* local_ip, char* error, size_t size) {
    try {
        auto& x = *static_cast<Handle*>(h);
        x.session = x.api->Login(ip, port, user, password, udp ? EMT_PROTOCOL_UDP : EMT_PROTOCOL_TCP, local_ip);
        return x.session ? 0 : x.last_error(error, size);
    } catch (...) {
        message(error, size, nullptr);
        return invalid;
    }
}
extern "C" uint64_t emt_trade_submit(void* h, uint32_t kind, const void* body, int32_t* code, char* error,
                                     size_t size) {
    *code = invalid;
    message(error, size, "EMT request outcome unknown");
    try {
        auto& x = *static_cast<Handle*>(h);
        uint64_t id = 0;
        if (kind == InsertOrder) {
            auto order = with_ticker<EMTOrderInsertInfo>(body);
            id = x.api->InsertOrder(&order, x.session);
        } else {
            id = x.api->CancelOrder(argument<uint64_t>(body), x.session);
        }
        *code = id ? 0 : x.last_error(error, size);
        return id;
    } catch (...) {
        return 0;
    }
}
extern "C" int emt_trade_query(void* h, uint32_t kind, const void* body, int32_t id) {
    try {
        auto& x = *static_cast<Handle*>(h);
        switch (kind) {
            case QueryETF: {
                auto r = with_ticker<EMTQueryETFBaseReq>(body);
                return x.api->QueryETF(&r, x.session, id);
            }
            case QueryETFTickerBasket: {
                auto r = with_ticker<EMTQueryETFComponentReq>(body);
                return x.api->QueryETFTickerBasket(&r, x.session, id);
            }
            case QueryPositionByPage: {
                auto r = argument<EMTQueryByPageReq>(body);
                return x.api->QueryPositionByPage(&r, x.session, id);
            }
            case QueryOrdersByPage: {
                auto r = argument<EMTQueryByPageReq>(body);
                return x.api->QueryOrdersByPage(&r, x.session, id);
            }
            case QueryTradesByPage: {
                auto r = argument<EMTQueryByPageReq>(body);
                return x.api->QueryTradesByPage(&r, x.session, id);
            }
            case QuerySecurityInfo: {
                auto r = with_ticker<EMTQuerySecurityInfoReq>(body);
                return x.api->QuerySecurityInfo(&r, x.session, id);
            }
            case QueryFund:
                return x.api->QueryFund(x.session, id);
            case QueryMaxTradableQty: {
                auto r = with_ticker<EMTQueryMaxTradableQtyReq>(body);
                return x.api->QueryMaxTradableQty(&r, x.session, id);
            }
        }
    } catch (...) {
    }
    return invalid;
}
