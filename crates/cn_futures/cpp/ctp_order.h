#pragma once
#include "ThostFtdcTraderApi.h"
#include <cmath>
#include <cstring>

// Called on a fresh copy of the contract template before ReqOrderInsert.
// Only the native DCE spread path can carry a signed limit or the swap flag.
inline bool set_ctp_order_fields(CThostFtdcInputOrderField& r, int direction, int offset,
                                 int second_offset, int tif, int lots, double price) {
    if (lots <= 0 || !std::isfinite(price) || tif < 0 || tif > 2 ||
        (direction != THOST_FTDC_D_Buy && direction != THOST_FTDC_D_Sell)) return false;
    const auto generic = [](int flag) {
        return flag == THOST_FTDC_OF_Open || flag == THOST_FTDC_OF_Close;
    };
    const bool spread = !std::strcmp(r.ExchangeID, "DCE") &&
        (!std::strncmp(r.InstrumentID, "SP ", 3) || !std::strncmp(r.InstrumentID, "SPC ", 4));
    if (spread) {
        if (tif != 1 || !generic(offset) || !generic(second_offset)) return false;
        // DCE uses the first leg's offset plus IsSwapOrder. Unlike SHFE,
        // the second leg opens/closes oppositely only on a swap order.
        r.IsSwapOrder = (offset != second_offset);
    } else {
        if (second_offset || price <= 0) return false;
        if (!generic(offset) && offset != THOST_FTDC_OF_CloseToday &&
            offset != THOST_FTDC_OF_CloseYesterday) return false;
    }
    r.Direction = static_cast<char>(direction);
    r.CombOffsetFlag[0] = static_cast<char>(offset);
    r.CombHedgeFlag[0] = THOST_FTDC_HF_Speculation;
    r.LimitPrice = price;
    r.VolumeTotalOriginal = lots;
    r.TimeCondition = tif == 0 ? THOST_FTDC_TC_GFD : THOST_FTDC_TC_IOC;
    r.VolumeCondition = tif == 2 ? THOST_FTDC_VC_CV : THOST_FTDC_VC_AV;
    r.MinVolume = tif == 2 ? lots : 1;
    return true;
}
