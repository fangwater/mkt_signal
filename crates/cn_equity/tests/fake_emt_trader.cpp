// Stand-in for libemt_api.so built from the official headers. Opens no sockets.
#include "emt_trader_api.h"
#include <algorithm>
#include <cstring>
#include <memory>
#include <mutex>
#include <vector>

using namespace EMT::API;

namespace {
// One account, which every login with the log directory "/tmp/shared" sees.
struct Counter {
    std::recursive_mutex lock;
    std::vector<TraderSpi*> clients;
    std::vector<EMTOrderInfo> orders;
    std::vector<EMTTradeReport> trades;
    EMTOrderInsertInfo resting{};
    uint64_t resting_id = 48;  // even; its cancel has the next one
    int64_t bought = 0;  // shares of 000001 bought today
};
class Fake final : public TraderApi {
    std::shared_ptr<Counter> counter;
    std::recursive_mutex& lock = counter->lock;
    std::vector<TraderSpi*>& clients = counter->clients;
    std::vector<EMTOrderInfo>& orders = counter->orders;
    std::vector<EMTTradeReport>& trades = counter->trades;
    EMTOrderInsertInfo& resting = counter->resting;
    int64_t& bought = counter->bought;
    TraderSpi* spi = nullptr;
    EMTRI last;
    bool restart_topic = false;

    template <size_t N> static void set(char (&out)[N], const char* text) { std::strncpy(out, text, N - 1); }
    uint64_t fail(int code, const char* text) {
        last.error_id = code;
        set(last.error_msg, text);
        return 0;
    }
    uint64_t event(const EMTOrderInsertInfo& o, uint64_t id, EMT_ORDER_STATUS_TYPE status, uint64_t cancel = 0) {
        EMTOrderInfo i{};
        i.order_emt_id = id;
        i.order_cancel_emt_id = cancel;
        i.order_client_id = o.order_client_id;
        set(i.ticker, o.ticker);
        i.market = o.market;
        i.quantity = o.quantity;
        i.qty_traded = status == EMT_ORDER_STATUS_ALLTRADED ? o.quantity : 0;
        i.qty_left = o.quantity - i.qty_traded;
        i.side = o.side;
        i.business_type = o.business_type;
        i.order_status = status;
        resting = o;
        orders.push_back(i);
        for (auto* client : clients) client->OnOrderEvent(&i, nullptr, 9);
        return id;
    }
    void fill(const EMTOrderInsertInfo& o, uint64_t index, char type, const char* ticker, EMT_MARKET_TYPE market,
              int64_t quantity, double amount, uint64_t id = 42) {
        EMTTradeReport t{};
        t.order_emt_id = id;
        t.order_client_id = o.order_client_id;
        t.report_index = index;
        t.trade_type = type;
        set(t.ticker, ticker);
        t.market = market;
        t.quantity = quantity;
        t.trade_amount = amount;
        t.side = o.side;
        t.business_type = o.business_type;
        trades.push_back(t);
        for (auto* client : clients) client->OnTradeEvent(&t, 9);
    }
    template <typename T, typename F> int page(const std::vector<T>& rows, const EMTQueryByPageReq* q, F callback) {
        std::lock_guard<std::recursive_mutex> guard(lock);
        const int64_t end = std::min<int64_t>(rows.size(), q->reference + q->req_count);
        if (q->reference >= end) callback(static_cast<T*>(nullptr), q->req_count, 0, 0, true);
        for (int64_t i = q->reference; i < end; ++i) {
            T row = rows[i];
            callback(&row, q->req_count, i - q->reference + 1, i + 1, i + 1 == end);
        }
        return 0;
    }

public:
    explicit Fake(std::shared_ptr<Counter> c) : counter(std::move(c)) {}
    void Release() override {
        {
            std::lock_guard<std::recursive_mutex> guard(lock);
            clients.erase(std::remove(clients.begin(), clients.end(), spi), clients.end());
        }
        delete this;
    }
    void RegisterSpi(TraderSpi* s) override { spi = s; }
    void SubscribePublicTopic(EMT_TE_RESUME_TYPE type) override { restart_topic = type == EMT_TERT_RESTART; }
    EMTRI* GetApiLastError() override { return &last; }
    uint64_t Login(const char* ip, int port, const char* user, const char* password, EMT_PROTOCOL_TYPE protocol,
                   const char* local_ip, const EMTUserTerminalInfoReq*) override {
        const bool ok = restart_topic && !std::strcmp(ip, "127.0.0.1") && port == 1 && !std::strcmp(user, "user") &&
                        !std::strcmp(password, "") && protocol == EMT_PROTOCOL_TCP &&
                        !std::strcmp(local_ip, "127.0.0.2");
        if (!ok) return fail(4102, "not whitelisted");
        std::lock_guard<std::recursive_mutex> guard(lock);
        for (auto& order : orders) spi->OnOrderEvent(&order, nullptr, 9);
        for (auto& trade : trades) spi->OnTradeEvent(&trade, 9);
        clients.push_back(spi);
        return 9;
    }
    int Logout(uint64_t) override { return 0; }
    uint64_t InsertOrder(EMTOrderInsertInfo* p, uint64_t session) override {
        std::lock_guard<std::recursive_mutex> guard(lock);
        const auto& o = *p;
        if (session == 9 && o.business_type == EMT_BUSINESS_TYPE_CASH && o.side == EMT_SIDE_BUY &&
            o.market == EMT_MKT_SZ_A && !std::strcmp(o.ticker, "000001") && o.price == 10.01) {
            bought += o.quantity;
            return 41;
        }
        if (session == 9 && o.price_type == EMT_PRICE_LIMIT && o.position_effect == EMT_POSITION_EFFECT_INIT &&
            o.market == EMT_MKT_SH_A && o.business_type == EMT_BUSINESS_TYPE_CASH) {
            if (o.side == EMT_SIDE_SELL && !std::strcmp(o.ticker, "600000") && o.price == 10.02)
                return event(o, counter->resting_id += 2, EMT_ORDER_STATUS_NOTRADEQUEUEING);
            if (!std::strcmp(o.ticker, "510050") && o.price == 2.501) {
                const uint64_t id = o.side == EMT_SIDE_BUY ? 60 : 61;
                event(o, id, EMT_ORDER_STATUS_ALLTRADED);
                fill(o, id, EMT_TRDT_COMMON, o.ticker, o.market, o.quantity, 0, id);
                return id;
            }
        }
        if (session == 9 && o.business_type == EMT_BUSINESS_TYPE_ETF && o.side == EMT_SIDE_REDEMPTION &&
            o.price == 0 && o.quantity == 900000 && !std::strcmp(o.ticker, "510050")) {
            event(o, 70, EMT_ORDER_STATUS_ALLTRADED);
            fill(o, 71, EMT_TRDT_PRIMARY, "510050", EMT_MKT_SH_A, 900000, 0, 70);
            fill(o, 72, EMT_TRDT_COMPONENT, "600000", EMT_MKT_SH_A, 300, 0, 70);
            return 70;
        }
        if (session != 9 || o.business_type != EMT_BUSINESS_TYPE_ETF || o.side != EMT_SIDE_PURCHASE ||
            o.price != 0 || o.price_type != EMT_PRICE_LIMIT || o.position_effect != EMT_POSITION_EFFECT_INIT ||
            o.market != EMT_MKT_SH_A || std::strcmp(o.ticker, "510050"))
            return fail(6025, "unexpected order");
        if (o.quantity % 900000) return fail(6028, "bad creation quantity");
        if (o.quantity > 900000) throw 1;  // outcome unknown to the caller
        event(o, 42, EMT_ORDER_STATUS_ALLTRADED);
        fill(o, 1, EMT_TRDT_PRIMARY, "510050", EMT_MKT_SH_A, 900000, 0);
        fill(o, 2, EMT_TRDT_COMPONENT, "600000", EMT_MKT_SH_A, 300, 0);
        fill(o, 3, EMT_TRDT_COMPONENT, "000001", EMT_MKT_SZ_A, 200, 0);
        fill(o, 4, EMT_TRDT_CASH, "510050", EMT_MKT_SH_A, 1, 1234.5);
        return 42;
    }
    uint64_t CancelOrder(const uint64_t id, uint64_t) override {
        std::lock_guard<std::recursive_mutex> guard(lock);
        if (id == 7) {  // the connection drops and comes back
            spi->OnDisconnected(1);
            spi->OnConnected();
            return 44;
        }
        if (id == counter->resting_id) {
            event(resting, id, EMT_ORDER_STATUS_CANCELED, id + 1);
            return id + 1;
        }
        EMTOrderCancelInfo c{};
        c.order_emt_id = id;
        c.order_cancel_emt_id = 43;
        EMTRI e;
        e.error_id = 6084;
        set(e.error_msg, "cannot cancel");
        spi->OnCancelOrderError(&c, &e, 9);
        return 43;
    }
    int QueryETF(EMTQueryETFBaseReq* q, uint64_t, int request) override {
        if (std::strcmp(q->ticker, "510050")) {
            EMTRI e;
            e.error_id = 11058;
            set(e.error_msg, "no such ETF");
            EMTQueryETFBaseRsp empty{};
            spi->OnQueryETF(&empty, &e, request, true, 9);
            return 0;
        }
        EMTQueryETFBaseRsp r{};
        r.market = q->market;
        set(r.etf, q->ticker);
        r.unit = 900000;
        r.subscribe_status = r.creation_to_sell = 1;
        r.max_cash_ratio = 0.5;
        r.estimate_amount = -321.09;
        spi->OnQueryETF(&r, nullptr, request, true, 9);
        return 0;
    }
    int QueryETFTickerBasket(EMTQueryETFComponentReq* q, uint64_t, int request) override {
        auto row = [&](const char* ticker, EMT_MARKET_TYPE market, int64_t quantity, ETF_REPLACE_TYPE replace,
                       bool last_row) {
            EMTQueryETFComponentRsp r{};
            r.market = q->market;
            set(r.ticker, q->ticker);
            set(r.component_ticker, ticker);
            r.component_market = market;
            r.quantity = quantity;
            r.replace_type = replace;
            r.creation_amount = replace == ERT_CASH_MUST ? 1234.5 : 0;
            spi->OnQueryETFBasket(&r, nullptr, request, last_row, 9);
        };
        row("600000", EMT_MKT_SH_A, 300, ERT_CASH_FORBIDDEN, false);
        row("000001", EMT_MKT_SZ_A, 200, ERT_CASH_OPTIONAL, false);
        row("600001", EMT_MKT_SH_A, 100, ERT_CASH_MUST, true);
        return 0;
    }
    int QueryPositionByPage(const EMTQueryPositionByPageReq* q, uint64_t, int request) override {
        std::lock_guard<std::recursive_mutex> guard(lock);
        std::vector<EMTQueryStkPositionRsp> rows(bought ? 2 : 1);
        set(rows[0].ticker, "600000");
        rows[0].market = EMT_MKT_SH_A;
        rows[0].total_qty = 500;
        rows[0].sellable_qty = 300;
        rows[0].yesterday_position = 500;
        if (bought) {
            set(rows[1].ticker, "000001");
            rows[1].market = EMT_MKT_SZ_A;
            rows[1].total_qty = bought;
        }
        return page(rows, q, [&](auto* row, int64_t count, int64_t sequence, int64_t reference, bool last_row) {
            spi->OnQueryPositionByPage(row, count, sequence, reference, request, last_row, 9);
        });
    }
    int QueryOrdersByPage(const EMTQueryOrderByPageReq* q, uint64_t, int request) override {
        return page(orders, q, [&](auto* row, int64_t count, int64_t sequence, int64_t reference, bool last_row) {
            spi->OnQueryOrderByPage(row, count, sequence, reference, request, last_row, 9);
        });
    }
    int QueryTradesByPage(const EMTQueryTraderByPageReq* q, uint64_t, int request) override {
        return page(trades, q, [&](auto* row, int64_t count, int64_t sequence, int64_t reference, bool last_row) {
            spi->OnQueryTradeByPage(row, count, sequence, reference, request, last_row, 9);
        });
    }
    int QueryFund(uint64_t, int request) override {
        EMTQueryFundRsp r{};
        r.buying_power = 1000.25;
        spi->OnQueryFund(&r, nullptr, request, 9);
        return 0;
    }
    int QueryMaxTradableQty(EMTQueryMaxTradableQtyReq* q, uint64_t, int request) override {
        EMTQueryMaxTradableQtyRsp r{};
        r.quantity = q->business_type == EMT_BUSINESS_TYPE_ETF && q->side == EMT_SIDE_PURCHASE ? 1800000 : 0;
        spi->OnQueryMaxTradableQty(&r, nullptr, request, 9);
        return 0;
    }

    // Unused by the bridge.
    void SetCpuAffinity(int32_t, int32_t) override {}
    const char* GetErrMsgByCode(int32_t, uint64_t) override { return ""; }
    const char * GetTradingDay() override { return ""; }
    const char* GetApiVersion() override { return ""; }
    uint8_t GetClientIDByEMTID(uint64_t) override { return 0; }
    const char* GetAccountByEMTID(uint64_t) override { return ""; }
    void SetSoftwareVersion(const char*) override {}
    void SetHeartBeatInterval(uint32_t) override {}
    bool IsServerRestart(uint64_t) override { return 0; }
    int QueryOrderByEMTID(const uint64_t, uint64_t, int) override { return 0; }
    int QueryOrders(const EMTQueryOrderReq *, uint64_t, int) override { return 0; }
    int QueryUnfinishedOrders(uint64_t, int) override { return 0; }
    int QueryTradesByEMTID(const uint64_t, uint64_t, int) override { return 0; }
    int QueryTrades(EMTQueryTraderReq *, uint64_t, int) override { return 0; }
    int QueryPosition(const char*, uint64_t, int, EMT_MARKET_TYPE) override { return 0; }
    int QueryAsset(uint64_t, int) override { return 0; }
    uint64_t FundTransfer(EMTFundTransferReq *, uint64_t) override { return 0; }
    int QueryFundTransfer(EMTQueryFundTransferLogReq *, uint64_t, int) override { return 0; }
    int QueryOtherServerFund(EMTFundQueryReq *, uint64_t, int) override { return 0; }
    int QueryIPOInfoList(uint64_t, int) override { return 0; }
    int QueryIPOQuotaInfo(uint64_t, int) override { return 0; }
    int QueryOptionAuctionInfo(EMTQueryOptionAuctionInfoReq *, uint64_t, int) override { return 0; }
    uint64_t CreditCashRepay(double, uint64_t) override { return 0; }
    uint64_t CreditCashRepaySpecifiedDebt(EMTCrdRepaySpecifiedDebtReq*, uint64_t) override { return 0; }
    uint64_t CreditSellStockRepayDebtInterestFee(EMTOrderInsertInfo*, const char*, uint64_t) override { return 0; }
    int QueryCreditCashRepayInfo(uint64_t, int) override { return 0; }
    int QueryCreditFundInfo(uint64_t, int) override { return 0; }
    int QueryCreditDebtInfo(uint64_t, int) override { return 0; }
    int QueryCreditDebtInfoByPage(const EMTQueryCreditDebtInfoByPageReq*, uint64_t, int) override { return 0; }
    int QueryCreditTickerDebtInfo(EMTClientQueryCrdDebtStockReq *, uint64_t, int) override { return 0; }
    int QueryCreditAssetDebtInfo(uint64_t, int) override { return 0; }
    int QueryCreditTickerAssignInfo(EMTClientQueryCrdPositionStockReq *, uint64_t, int) override { return 0; }
    int QueryCreditTickerAssignInfoByPage(const EMTQueryTickerAssignInfoByPageReq*, uint64_t, int) override { return 0; }
    int QueryCreditExcessStock(EMTClientQueryCrdSurplusStkReqInfo *, uint64_t, int) override { return 0; }
    int QueryMulCreditExcessStock(EMTClientQueryCrdSurplusStkReqInfo *, uint64_t, int) override { return 0; }
    uint64_t CreditExtendDebtDate(EMTCreditDebtExtendReq *, uint64_t) override { return 0; }
    int QueryCreditExtendDebtDateOrders(uint64_t, uint64_t, int) override { return 0; }
    int QueryCreditFundExtraInfo(uint64_t, int) override { return 0; }
    int QueryCreditPositionExtraInfo(EMTClientQueryCrdPositionStockReq *, uint64_t, int) override { return 0; }
    uint64_t InsertOptionExerciseOrder(EMTOptionExerciseOrderInsertInfo *, uint64_t) override { return 0; }
    uint64_t InsertOptionCombinedOrder(EMTOptCombOrderInsertInfo *, uint64_t) override { return 0; }
    int QueryOptionCombinedUnfinishedOrders(uint64_t, int) override { return 0; }
    int QueryOptionCombinedOrderByEMTID(const uint64_t, uint64_t, int) override { return 0; }
    int QueryOptionCombinedOrders(const EMTQueryOptCombOrderReq *, uint64_t, int) override { return 0; }
    int QueryOptionCombinedOrdersByPage(const EMTQueryOptCombOrderByPageReq *, uint64_t, int) override { return 0; }
    int QueryOptionCombinedTradesByEMTID(const uint64_t, uint64_t, int) override { return 0; }
    int QueryOptionCombinedTrades(const EMTQueryOptCombTraderReq *, uint64_t, int) override { return 0; }
    int QueryOptionCombinedTradesByPage(const EMTQueryOptCombTraderByPageReq *, uint64_t, int) override { return 0; }
    int QueryOptionCombinedPosition(const EMTQueryOptCombPositionReq*, uint64_t, int) override { return 0; }
    int QueryOptionCombinedStrategyInfo(uint64_t, int) override { return 0; }
    int QueryCreditPledgeStkRate(EMTClientQueryCreditPledgeStkRateReq *, uint64_t, int) override { return 0; }
    int QueryOptionCombinedExecPosition(const EMTQueryOptCombExecPosReq*, uint64_t, int) override { return 0; }
    int QueryCreditMarginRate(EMTClientQueryCreditMarginRateReq *, uint64_t, int) override { return 0; }
    int QueryCreditPositionFullRate(EMTClientQueryCreditPositionFullRateReq *, uint64_t, int) override { return 0; }
    int QueryCreditPledgeStkByPage(EMTClientQueryCreditPledgeStkByPageReq *, uint64_t, int) override { return 0; }
    int QueryCreditTargetStkByPage(EMTClientQueryCreditTargetStkByPageReq *, uint64_t, int) override { return 0; }
    int QueryIssueInfoList(uint64_t, int) override { return 0; }
    int QuerySecurityInfo(EMTQuerySecurityInfoReq* q, uint64_t, int request) override {
        EMTQuerySecurityInfoRsp r{};
        set(r.ticker, q->ticker);
        r.market = q->market;
        r.qty_unit = 100;
        r.highest_price = 11;
        r.minimum_price = 9;
        r.price_unit = 0.01;
        spi->OnQuerySecurityInfo(&r, nullptr, request, true, 9);
        return 0;
    }
    uint64_t CreditQuotaTransfer(EMTQuotaTransferReq *, uint64_t) override { return 0; }
    int QueryCreditQuotaTransfer(EMTQueryQuotaTransferLogReq *, uint64_t, int) override { return 0; }
    int QueryYesterdayAsset(uint64_t, int) override { return 0; }
    int QueryETFByPage(const EMTQueryETFByPageReq *, uint64_t, int) override { return 0; }
    int QuerySecurityByPage(const EMTQuerySecurityByPageReq *, uint64_t, int) override { return 0; }
    int QueryHKConnectIndicativeExchangeRateInfo(uint64_t, int) override { return 0; }
    int QueryHkConnectSpreadTable(const EMTQueryHkConnectSpreadTableReq*, uint64_t, int) override { return 0; }
    int QueryCreditDebtToRepayTodayByPage(EMTClientQueryCreditDebtToRepayTodayByPageReq *, uint64_t, int) override { return 0; }
    int QueryEndpointId(const EMTQueryEndPointIdReq *, uint64_t, int) override { return 0; }
    int QueryDMATickerAssignInfoByPage(const EMTQueryDMATickerAssignByPageReq *, uint64_t, int) override { return 0; }
    int QueryBlackWhiteListByPage(const EMTQueryBlackWhiteListByPageReq *, uint64_t, int) override { return 0; }
    uint64_t CreditMarginAvlTransfer(EMTMarginAvlTransferReq *, uint64_t) override { return 0; }
    int QueryCreditMarginAvlTransfer(EMTQueryMarginAvlTransferLogReq *, uint64_t, int) override { return 0; }
};
}  // namespace

namespace EMT {
namespace API {
__attribute__((visibility("default"))) TraderApi* TraderApi::CreateTraderApi(uint8_t, const char* path, EMT_LOG_LEVEL) {
    static const auto shared = std::make_shared<Counter>();
    return new Fake(std::strcmp(path, "/tmp/shared") ? std::make_shared<Counter>() : shared);
}
}  // namespace API
}  // namespace EMT
