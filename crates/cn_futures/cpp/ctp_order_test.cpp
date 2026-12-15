// Standalone offline test. Run only on the authorized external CTP host.
#include "ctp_order.h"
#include <cassert>

int main() {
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
