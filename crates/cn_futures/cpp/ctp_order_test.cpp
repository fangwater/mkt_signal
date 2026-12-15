// Standalone offline test. Run only on the authorized external CTP host.
#include "ctp_order.h"
#include <cassert>
#include <initializer_list>

int main() {
    for (const char* exchange : {"SHFE", "INE"}) {
        for (int tif : {1, 2}) {
            CThostFtdcInputOrderField a{};
            std::strcpy(a.ExchangeID, exchange);
            std::strcpy(a.InstrumentID, !std::strcmp(exchange, "SHFE") ? "SPC hc2701&rb2701" : "SP sc2702&sc2703");
            for (char first : {'0', '3', '4'}) {
                for (char second : {'0', '3', '4'}) {
                    assert(set_ctp_order_fields(a, '0', first, second, tif, 5, -2.0));
                    assert(a.CombOffsetFlag[0] == first && a.CombOffsetFlag[1] == second);
                    assert(!std::strcmp(a.CombHedgeFlag, "11") && a.IsSwapOrder == 0);
                    assert(a.TimeCondition == THOST_FTDC_TC_IOC && a.LimitPrice == -2.0);
                    assert(a.VolumeCondition == (tif == 1 ? THOST_FTDC_VC_AV : THOST_FTDC_VC_CV));
                    assert(a.MinVolume == (tif == 1 ? 1 : 5));
                }
            }
            assert(set_ctp_order_fields(a, '1', '0', '4', tif, 2, 0.0));
            assert(!set_ctp_order_fields(a, '0', '1', '0', tif, 2, 1.0));
            assert(!set_ctp_order_fields(a, '0', '0', 0, tif, 2, 1.0));
            assert(!set_ctp_order_fields(a, '0', '0', '3', 0, 2, 1.0));
        }
    }
    for (const char* symbol : {"SPD TA701&TA705", "IPS TA705&PF705", "SP si2701&si2703"}) {
        CThostFtdcInputOrderField a{};
        std::strcpy(a.ExchangeID, symbol[2] == ' ' ? "GFEX" : "CZCE");
        std::strcpy(a.InstrumentID, symbol);
        assert(set_ctp_order_fields(a, '1', '0', '1', 1, 3, -1.0));
        assert(a.IsSwapOrder && !std::strcmp(a.CombOffsetFlag, "0") && !std::strcmp(a.CombHedgeFlag, "1"));
        assert(!set_ctp_order_fields(a, '1', '0', '1', 2, 3, -1.0));
        std::strcpy(a.ExchangeID, "CFFEX");
        assert(!set_ctp_order_fields(a, '1', '0', '1', 1, 3, 1.0));
        assert(!set_ctp_order_fields(a, '1', '0', 0, 1, 3, 1.0));
    }
    CThostFtdcInputOrderField r{};
    std::strcpy(r.ExchangeID, "DCE");
    std::strcpy(r.InstrumentID, "SP j2701&j2705");
    assert(set_ctp_order_fields(r, '1', '1', '0', 1, 3, -1.5));
    assert(r.Direction == THOST_FTDC_D_Sell && r.LimitPrice == -1.5);
    assert(r.IsSwapOrder == 1);
    assert(!std::strcmp(r.CombOffsetFlag, "1") && !std::strcmp(r.CombHedgeFlag, "1"));
    assert(r.VolumeTotalOriginal == 3 && r.MinVolume == 1);
    assert(r.TimeCondition == THOST_FTDC_TC_IOC && r.VolumeCondition == THOST_FTDC_VC_AV);
    assert(!set_ctp_order_fields(r, '1', '1', 0, 1, 3, -1.5));
    assert(!set_ctp_order_fields(r, '1', '1', '0', 0, 3, -1.5));
    assert(!set_ctp_order_fields(r, '1', '1', '3', 1, 3, -1.5));
    std::strcpy(r.InstrumentID, "SPC a2701&m2701");
    assert(set_ctp_order_fields(r, '0', '0', '1', 1, 2, 0.0));
    assert(!std::strcmp(r.CombOffsetFlag, "0") && r.LimitPrice == 0.0 && r.IsSwapOrder == 1);
    assert(set_ctp_order_fields(r, '0', '0', '0', 1, 2, 1.0));
    assert(!std::strcmp(r.CombOffsetFlag, "0") && r.IsSwapOrder == 0);
    assert(set_ctp_order_fields(r, '0', '1', '1', 1, 2, 1.0));
    assert(!std::strcmp(r.CombOffsetFlag, "1") && r.IsSwapOrder == 0);
    r = {};
    std::strcpy(r.ExchangeID, "DCE");
    std::strcpy(r.InstrumentID, "j2701");
    assert(!set_ctp_order_fields(r, '0', '0', '1', 1, 2, 10.0));
    assert(!set_ctp_order_fields(r, '0', '0', 0, 1, 2, 0.0));
    assert(set_ctp_order_fields(r, '0', '0', 0, 2, 2, 100.0));
    assert(!std::strcmp(r.CombOffsetFlag, "0") && !std::strcmp(r.CombHedgeFlag, "1"));
    assert(r.IsSwapOrder == 0 && r.MinVolume == 2 && r.VolumeCondition == THOST_FTDC_VC_CV);
}
