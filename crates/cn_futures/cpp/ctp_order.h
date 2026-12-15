#pragma once
#include "ThostFtdcTraderApi.h"
#include <cmath>
#include <cstring>

// Called on a fresh copy of the contract template before ReqOrderInsert.
// Only listed native spreads can carry a signed limit and two offsets.
inline bool set_ctp_order_fields(CThostFtdcInputOrderField& r, int direction, int offset,
                                 int second_offset, int tif, int lots, double price) {
    if (lots <= 0 || !std::isfinite(price) || tif < 0 || tif > 2 ||
        (direction != THOST_FTDC_D_Buy && direction != THOST_FTDC_D_Sell)) return false;
    const auto generic = [](int flag) {
        return flag == THOST_FTDC_OF_Open || flag == THOST_FTDC_OF_Close;
    };
    const bool dated = !std::strcmp(r.ExchangeID, "SHFE") || !std::strcmp(r.ExchangeID, "INE");
    const bool sp = !std::strncmp(r.InstrumentID, "SP ", 3) ||
                    !std::strncmp(r.InstrumentID, "SPC ", 4);
    const bool zhengzhou = !std::strcmp(r.ExchangeID, "CZCE") &&
        (!std::strncmp(r.InstrumentID, "SPD ", 4) || !std::strncmp(r.InstrumentID, "IPS ", 4));
    const bool swap = zhengzhou || (sp && (!std::strcmp(r.ExchangeID, "DCE") ||
                                           !std::strcmp(r.ExchangeID, "GFEX")));
    if (dated && sp) {
        const auto leg = [](int flag) {
            return flag == THOST_FTDC_OF_Open || flag == THOST_FTDC_OF_CloseToday ||
                   flag == THOST_FTDC_OF_CloseYesterday;
        };
        if (tif == 0 || !leg(offset) || !leg(second_offset)) return false;
        r.CombOffsetFlag[1] = static_cast<char>(second_offset);
        r.CombHedgeFlag[1] = THOST_FTDC_HF_Speculation;
        r.IsSwapOrder = 0;
    } else if (swap) {
        if (tif != 1 || !generic(offset) || !generic(second_offset)) return false;
        r.IsSwapOrder = (offset != second_offset);
    } else {
        if (second_offset || price <= 0 || std::strpbrk(r.InstrumentID, " &")) return false;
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
