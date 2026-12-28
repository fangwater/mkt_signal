#!/usr/bin/env python3
"""s41 单品种仓位。计算用 numpy / pandas；读 H5 需要 tables，读日文件需要 pyarrow。不读因子库。

用法：
  python s41_symbol_calc.py --symbol BTCUSDT
  python s41_symbol_calc.py --all

输出每个品种下一根 bar 要持有的目标仓位。仓位已经乘过符号和波动缩放。
最新一根 bar 走完后，连续引擎用这一根的引擎仓位乘这一根的 scale；
RA 引擎用这一根的特征再向前推一步，再乘下一根 bar 的 scale。
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
BOOK = HERE.parents[1] / "config/cta_perp01/s41_symbol_deploy.json"
H5_ROOT = Path("/mnt/hdd-raid5-72t/liang_torch/crypto_data/baseline_data/depth_book/1m/binance-futures")
DAY_ROOT = Path("/mnt/hdd-raid5-72t/liang_torch/crypto_data/baseline_data/depth_book/days/1m")
EPS = 1e-9

STATE_COLS = (
    ["close", "buy_vwap", "sell_vwap", "bid0p", "ask0p"]
    + [f"depth_{side}_notional_{k}" for side in ("bid", "ask") for k in ("bps10", "bps20", "bps50", "bps100", "all")]
    + ["depth_n_bid", "depth_n_ask"]
    + [f"depth_{side}_bps_to_{k}" for side in ("bid", "ask") for k in ("10k", "50k", "100k")]
    + [f"{side}{k}{pv}" for side in ("bid", "ask") for k in range(5, 20) for pv in ("p", "v")]
)
FLOW_COLS = (
    "depth_bid_add_notional",
    "depth_bid_sub_notional",
    "depth_ask_add_notional",
    "depth_ask_sub_notional",
    "depth_bid_add_count",
    "depth_bid_sub_count",
    "depth_ask_add_count",
    "depth_ask_sub_count",
    "depth_touch_bid_add_notional",
    "depth_touch_bid_sub_notional",
    "depth_touch_ask_add_notional",
    "depth_touch_ask_sub_notional",
    "buy_amount",
    "sell_amount",
    "large_buy",
    "large_sell",
    "small_buy",
    "small_sell",
    "buy_count",
    "sell_count",
)
NEED_COLS = ["ts", "midp", *STATE_COLS, *FLOW_COLS]


def clip(x, lo, hi):
    return np.clip(x, lo, hi)


def ln_div(num, den, lo=-5.0, hi=5.0):
    out = np.full(np.shape(num), np.nan)
    ok = np.isfinite(num) & np.isfinite(den) & (num > 0) & (den > 0)
    out[ok] = np.log(num[ok] / den[ok])
    return clip(out, lo, hi)


def zscore(x, window, fill0=False):
    min_p = max(8, window // 4)
    s = pd.Series(x)
    mu = s.rolling(window, min_periods=min_p).mean()
    sd = s.rolling(window, min_periods=min_p).std(ddof=1)
    z = ((s - mu) / sd).clip(-3.0, 3.0)
    z = z.where(sd > 1e-12)
    if fill0:
        z = z.fillna(0.0)
    return z.to_numpy()


def gate_tanh(z, amp=0.5):
    return 1.0 + amp * np.tanh(z / 1.5)


def gate_sig(z):
    return 1.0 / (1.0 + np.exp(-np.clip(z, -5.0, 5.0)))


def ma(x, window, min_p=None):
    if min_p is None:
        min_p = max(1, window // 4)
    return pd.Series(x).rolling(window, min_periods=min_p).mean().to_numpy()


def vel(x, bph):
    return ma(x, 6 * bph) - ma(x, 72 * bph)


def _read_h5(symbol):
    import tables

    path = H5_ROOT / f"{symbol}_20210101_20260630.h5"
    cols = [c for c in NEED_COLS if c != "ts"]
    with tables.open_file(path) as store:
        names = [item.decode().rstrip("\x00") for item in store.get_node("/baseline/block0_items")[:]]
        loc = {name: i for i, name in enumerate(names)}
        missing = [name for name in cols if name not in loc]
        if missing:
            raise KeyError(f"{symbol} H5 缺少 {missing[:8]}")
        values = store.get_node("/baseline/block0_values")
        ts = np.asarray(store.get_node("/baseline/axis1")[:], dtype=np.int64)
        chosen = [loc[name] for name in cols]
        out = np.empty((values.shape[0], len(chosen)), dtype=np.float64)
        step = 250_000
        for start in range(0, values.shape[0], step):
            stop = min(values.shape[0], start + step)
            out[start:stop] = np.asarray(values[start:stop][:, chosen], dtype=np.float64)
    frame = pd.DataFrame(out, columns=cols)
    frame.insert(0, "ts", ts)
    return frame


def _fill_tail(frame, prev):
    frame = frame.sort_values("ts").drop_duplicates("ts", keep="last").reset_index(drop=True)
    if prev is not None:
        for col in STATE_COLS:
            if col in frame.columns and not np.isfinite(frame.at[0, col]) and np.isfinite(prev[col]):
                frame.at[0, col] = prev[col]
    frame[list(STATE_COLS)] = frame[list(STATE_COLS)].ffill()
    for col in FLOW_COLS:
        frame[col] = frame[col].fillna(0.0)
    frame["midp"] = 0.5 * (frame["ask0p"].to_numpy(np.float64) + frame["bid0p"].to_numpy(np.float64))
    return frame


def load_minutes(symbol, end=None):
    """H5 到 2026-06-30。其后日文件：状态列因果前填，流量列缺失填 0，再算 midp。"""
    hist = _read_h5(symbol)
    if hist["ts"].iloc[0] != 1609459200 or int(hist["ts"].iloc[-1]) != 1782863940:
        raise RuntimeError(f"{symbol} H5 时间范围异常")
    if not np.all(np.diff(hist["ts"].to_numpy()) == 60):
        raise RuntimeError(f"{symbol} H5 不是连续 1 分钟")
    days = sorted((DAY_ROOT / symbol).glob("*.parquet"))
    days = [p for p in days if p.stem >= "2026-07-01" and (end is None or p.stem <= end)]
    if not days:
        return hist
    prev = hist.iloc[-1]
    parts = [hist]
    expect = int(hist["ts"].iloc[-1]) + 60
    for path in days:
        raw = pd.read_parquet(path)
        need = ["ts", "bid0p", "ask0p", *[c for c in NEED_COLS if c not in ("ts", "midp", "bid0p", "ask0p")]]
        missing = [c for c in need if c not in raw.columns]
        if missing:
            raise KeyError(f"{path} 缺少 {missing[:8]}")
        piece = raw[need].copy()
        if "midp" not in piece.columns:
            piece["midp"] = np.nan
        piece = _fill_tail(piece, prev)
        ts = piece["ts"].to_numpy(np.int64)
        if len(piece) != 1440 or int(ts[0]) != expect or not np.all(np.diff(ts) == 60):
            raise RuntimeError(f"{path} 时间网格不连续")
        parts.append(piece[NEED_COLS])
        prev = piece.iloc[-1]
        expect = int(ts[-1]) + 60
    out = pd.concat(parts, ignore_index=True)
    if not np.all(np.diff(out["ts"].to_numpy()) == 60):
        raise RuntimeError(f"{symbol} 拼接后不是连续 1 分钟")
    return out


def _reshape(x, m):
    """1 分钟收成 bar。二维 L20、名义额保持 15 列，不能拉成一列。"""
    n = (x.shape[0] // m) * m
    if x.ndim == 1:
        return x[:n].reshape(-1, m)
    return x[:n].reshape(-1, m, *x.shape[1:])


def _mean(x, m):
    return np.nanmean(_reshape(x, m), axis=1)


def _sum(x, m):
    return np.nansum(_reshape(x, m), axis=1)


def _nz(x):
    return np.maximum(np.nan_to_num(x, nan=0.0), 0.0)


def fold(frame, minutes):
    m = minutes
    ts = frame["ts"].to_numpy(np.int64)
    col = {name: frame[name].to_numpy(np.float64) for name in frame.columns if name != "ts"}
    nbar = ts.shape[0] // m
    ts_bar = _reshape(ts, m)[:, 0]
    day = ts_bar // 86400
    close = _reshape(col["close"], m)[:, -1]
    ret = np.zeros(nbar, dtype=np.float64)
    ok = (close[1:] > 0) & (close[:-1] > 0) & np.isfinite(close[1:]) & np.isfinite(close[:-1])
    ret[1:] = np.where(ok, close[1:] / np.maximum(close[:-1], 1e-9) - 1.0, 0.0)

    mid = np.maximum(col["midp"], EPS)
    b_add = np.maximum(col["depth_bid_add_notional"] - col["depth_touch_bid_add_notional"], 0.0)
    b_sub = np.maximum(col["depth_bid_sub_notional"] - col["depth_touch_bid_sub_notional"], 0.0)
    a_add = np.maximum(col["depth_ask_add_notional"] - col["depth_touch_ask_add_notional"], 0.0)
    a_sub = np.maximum(col["depth_ask_sub_notional"] - col["depth_touch_ask_sub_notional"], 0.0)

    def shell(side):
        all_ = _nz(col[f"depth_{side}_notional_all"])
        b10 = _nz(col[f"depth_{side}_notional_bps10"])
        b20 = _nz(col[f"depth_{side}_notional_bps20"])
        b50 = _nz(col[f"depth_{side}_notional_bps50"])
        b100 = _nz(col[f"depth_{side}_notional_bps100"])
        return {
            "all": all_,
            "s1": np.maximum(b20 - b10, 0.0),
            "s2": np.maximum(b50 - b20, 0.0),
            "s3": np.maximum(b100 - b50, 0.0),
            "s4": np.maximum(all_ - b100, 0.0),
            "gt50": np.maximum(all_ - b50, 0.0),
            "gt20": np.maximum(all_ - b20, 0.0),
            "i10": _nz(col[f"depth_{side}_bps_to_10k"]),
            "i50": _nz(col[f"depth_{side}_bps_to_50k"]),
            "i100": _nz(col[f"depth_{side}_bps_to_100k"]),
            "n": _nz(col[f"depth_n_{side}"]),
        }

    def geometry(side):
        price = np.column_stack([col[f"{side}{k}p"] for k in range(5, 20)])
        size = np.column_stack([col[f"{side}{k}v"] for k in range(5, 20)])
        mid_ = np.maximum(col["midp"], EPS)
        notion = np.maximum(price * size, 0.0)
        dist = np.clip(np.abs(price - mid_[:, None]) * 1e4 / mid_[:, None], 0.0, 5000.0)
        tot = notion.sum(axis=1)
        w = notion / (tot[:, None] + EPS)
        arg = np.argmax(notion, axis=1)
        idx = np.arange(notion.shape[0])
        gap = np.clip(np.abs(np.diff(price, axis=1)) * 1e4 / mid_[:, None], 0.0, 2000.0)
        return {
            "wsz": notion[idx, arg],
            "wbps": dist[idx, arg],
            "hhi": np.sum(w * w, axis=1),
            "com": np.sum(w * dist, axis=1),
            "maxgap": np.max(gap, axis=1),
            "wtot": tot,
            "l20": np.log1p(notion).astype(np.float32),
            "notion": notion,
        }

    bid, ask = shell("bid"), shell("ask")
    gb, ga = geometry("bid"), geometry("ask")
    buy = _nz(col["buy_amount"])
    sell = _nz(col["sell_amount"])
    bvw, svw = col["buy_vwap"], col["sell_vwap"]
    bslip = np.where(np.isfinite(bvw) & (bvw > 0), np.clip((bvw - mid) / mid * 1e4, -50, 200), 0.0)
    sslip = np.where(np.isfinite(svw) & (svw > 0), np.clip((mid - svw) / mid * 1e4, -50, 200), 0.0)

    out = {"ts": ts_bar, "day": day.astype(np.int64), "close": close, "ret": ret}
    for side, pack in (("b", bid), ("a", ask)):
        for key in ("all", "s1", "s2", "s3", "s4", "gt50", "gt20", "i10", "i50", "i100", "n"):
            out[f"{side}_{key}"] = _mean(pack[key], m)
        out[f"{side}_i100_q90"] = np.nanquantile(_reshape(pack["i100"], m), 0.90, axis=1)
        block_all = _reshape(pack["all"], m)
        block_n = _reshape(pack["n"], m)
        block_gt50 = _reshape(pack["gt50"], m)
        dlog_all = np.zeros(nbar)
        dlog_n = np.zeros(nbar)
        if nbar > 1:
            dlog_all[1:] = np.log(block_all[1:, -1] + 1.0) - np.log(block_all[:-1, -1] + 1.0)
            dlog_n[1:] = np.log(block_n[1:, -1] + 1.0) - np.log(block_n[:-1, -1] + 1.0)
        out[f"{side}_dlog_all"] = dlog_all
        out[f"{side}_dlog_n"] = dlog_n
        out[f"{side}_path"] = (block_gt50[:, -1] - block_gt50[:, 0]) / (
            np.abs(np.diff(block_gt50, axis=1)).sum(axis=1) + EPS
        )

    out["s_ba"], out["s_bs"] = _sum(b_add, m), _sum(b_sub, m)
    out["s_aa"], out["s_as"] = _sum(a_add, m), _sum(a_sub, m)
    out["s_acb"] = _sum(col["depth_bid_add_count"], m)
    out["s_scb"] = _sum(col["depth_bid_sub_count"], m)
    out["s_aca"] = _sum(col["depth_ask_add_count"], m)
    out["s_sca"] = _sum(col["depth_ask_sub_count"], m)
    out["s_buy_raw"] = _sum(buy, m)
    out["s_sell_raw"] = _sum(sell, m)
    out["s_lbuy_raw"] = _sum(_nz(col["large_buy"]), m)
    out["s_lsell_raw"] = _sum(_nz(col["large_sell"]), m)
    out["s_sbuy_raw"] = _sum(_nz(col["small_buy"]), m)
    out["s_ssell_raw"] = _sum(_nz(col["small_sell"]), m)
    out["s_bcnt_raw"] = _sum(_nz(col["buy_count"]), m)
    out["s_scnt_raw"] = _sum(_nz(col["sell_count"]), m)

    for side, geo in (("b", gb), ("a", ga)):
        for key in ("wsz", "wbps", "hhi", "com", "maxgap", "wtot"):
            out[f"{side}_{key}"] = _mean(geo[key], m)
        # 买卖各 15 档，bar 内按档取均值，结果是 (nbar, 15)
        out[f"{side}_l20"] = np.nanmean(_reshape(geo["l20"].astype(np.float64), m), axis=1)
        out[f"{side}_l20_logmean"] = np.log(np.maximum(_mean(geo["notion"], m), 0.0) + 1.0)

    ch_b = 0.5 * (b_add + b_sub) + EPS
    ch_a = 0.5 * (a_add + a_sub) + EPS
    ln_b = np.log(bid["all"] + EPS) - np.log(ch_b)
    ln_a = np.log(ask["all"] + EPS) - np.log(ch_a)
    out["ltau_diff_med"] = np.nanmedian(_reshape(ln_b - ln_a, m), axis=1)
    out["ltau_b_q10"] = np.nanquantile(_reshape(ln_b, m), 0.10, axis=1)
    out["ltau_a_q10"] = np.nanquantile(_reshape(ln_a, m), 0.10, axis=1)
    ch_b_1m = 0.5 * (b_add + b_sub)
    ch_a_1m = 0.5 * (a_add + a_sub)
    out["ch_b_cv"] = np.nanstd(_reshape(ch_b_1m + EPS, m), axis=1, ddof=0) / (
        np.nanmean(_reshape(ch_b_1m + EPS, m), axis=1) + EPS
    )
    out["ch_a_cv"] = np.nanstd(_reshape(ch_a_1m + EPS, m), axis=1, ddof=0) / (
        np.nanmean(_reshape(ch_a_1m + EPS, m), axis=1) + EPS
    )
    imb12 = (bid["s1"] + bid["s2"] - ask["s1"] - ask["s2"]) / (bid["s1"] + bid["s2"] + ask["s1"] + ask["s2"] + EPS)
    imb4 = (bid["s4"] - ask["s4"]) / (bid["s4"] + ask["s4"] + EPS)
    out["imb12"] = _mean(imb12, m)
    out["imb4"] = _mean(imb4, m)
    out["bslip"] = _sum(bslip * buy, m) / (_sum(buy, m) + 1.0)
    out["sslip"] = _sum(sslip * sell, m) / (_sum(sell, m) + 1.0)
    ball = _reshape(bid["all"], m)
    aall = _reshape(ask["all"], m)
    ba = _reshape(buy, m)
    sa = _reshape(sell, m)
    out["dt08"] = np.nanmedian(
        np.log((ball + 1.0) / (sa + 1.0)) - np.log((aall + 1.0) / (ba + 1.0)),
        axis=1,
    )
    return out


def incstruct(b):
    s_ba, s_bs, s_aa, s_as = b["s_ba"], b["s_bs"], b["s_aa"], b["s_as"]
    ch_b = 0.5 * (s_ba + s_bs) + EPS
    ch_a = 0.5 * (s_aa + s_as) + EPS
    m_ball, m_aall = b["b_all"] + EPS, b["a_all"] + EPS
    tau_b, tau_a = m_ball / ch_b, m_aall / ch_a
    tau_add_b, tau_add_a = m_ball / (s_ba + EPS), m_aall / (s_aa + EPS)
    tau_sub_b, tau_sub_a = m_ball / (s_bs + EPS), m_aall / (s_as + EPS)
    tau_cnt_b = (b["b_n"] + 1.0) / (0.5 * (b["s_acb"] + b["s_scb"]) + 1.0)
    tau_cnt_a = (b["a_n"] + 1.0) / (0.5 * (b["s_aca"] + b["s_sca"]) + 1.0)
    avg_add_b = s_ba / (b["s_acb"] + 1.0)
    avg_add_a = s_aa / (b["s_aca"] + 1.0)
    avg_sub_b = s_bs / (b["s_scb"] + 1.0)
    avg_sub_a = s_as / (b["s_sca"] + 1.0)
    m_sb1, m_sa1 = b["b_s1"] + 1.0, b["a_s1"] + 1.0
    m_sb2, m_sa2 = b["b_s2"] + 1.0, b["a_s2"] + 1.0
    m_sb3, m_sa3 = b["b_s3"] + 1.0, b["a_s3"] + 1.0
    m_bgt, m_agt = b["b_gt50"] + 1.0, b["a_gt50"] + 1.0
    t = {}
    t["T01_AddHalfLife_Asym"] = ln_div(tau_add_b, tau_add_a)
    t["T02_SubHalfLife_Asym"] = ln_div(tau_sub_b, tau_sub_a)
    t["T04_Count_HalfLife_Asym"] = ln_div(tau_cnt_b, tau_cnt_a)
    t["T05_WhaleVsGrid_HL_Div"] = clip(ln_div(tau_b, tau_a, -50, 50) - ln_div(tau_cnt_b, tau_cnt_a, -50, 50), -5, 5)
    t["T06_Intra1m_HL_Med_Asym"] = clip(b["ltau_diff_med"], -5, 5)
    t["T07_Intra1m_HL_Q10_Fragility"] = clip(b["ltau_b_q10"] - b["ltau_a_q10"], -5, 5)
    t["T09_HL_Shell10_20_Asym"] = ln_div(b["b_s1"] / ch_b, b["a_s1"] / ch_a)
    t["T12_HL_Shell_gt100_Asym"] = ln_div(b["b_s4"] / ch_b, b["a_s4"] / ch_a)
    t["T13_HL_TermSlope_FarVsNear"] = t["T12_HL_Shell_gt100_Asym"] - t["T09_HL_Shell10_20_Asym"]
    t["T15_HL_WtImb_20_50"] = (tau_b * m_sb2 - tau_a * m_sa2) / (tau_b * m_sb2 + tau_a * m_sa2 + EPS)
    t["T16_HL_WtImb_gt50"] = (tau_b * m_bgt - tau_a * m_agt) / (tau_b * m_bgt + tau_a * m_agt + EPS)
    t["T17_Impact100_Adj_HL_Asym"] = ln_div(tau_b / (b["b_i100"] + 1e-3), tau_a / (b["a_i100"] + 1e-3))
    t["T18_Impact50_Adj_HL_Asym"] = ln_div(tau_b / (b["b_i50"] + 1e-3), tau_a / (b["a_i50"] + 1e-3))
    t["T19_Churn_x_Impact100_Asym"] = ln_div(ch_a * (b["a_i100"] + 1e-3), ch_b * (b["b_i100"] + 1e-3))
    t["T21_ImpQ90_x_Stock_Hollow"] = ln_div((b["a_i100_q90"] + 1e-3) * m_agt, (b["b_i100_q90"] + 1e-3) * m_bgt)
    t["T23_OuterWall_CommitMass_Asym"] = ln_div(
        tau_b * (b["b_wsz"] + 1.0) / (b["b_wbps"] + 1.0),
        tau_a * (b["a_wsz"] + 1.0) / (b["a_wbps"] + 1.0),
    )
    t["T24_OuterHHI_x_HL_Asym"] = ln_div(tau_b * (b["b_hhi"] + 1e-4), tau_a * (b["a_hhi"] + 1e-4))
    t["T25_OuterVacuum_x_Churn_Asym"] = ln_div((b["a_maxgap"] + 1e-3) / tau_a, (b["b_maxgap"] + 1e-3) / tau_b)
    t["T26_OuterCoM_Norm_HL_Asym"] = ln_div(tau_b / (b["b_com"] + 1.0), tau_a / (b["a_com"] + 1.0))
    t["T27_OuterWall_StockShare_Asym"] = ln_div((b["b_wsz"] + 1.0) / m_ball, (b["a_wsz"] + 1.0) / m_aall)
    t["T28_AvgAddSz_x_HL_Asym"] = ln_div((avg_add_b + EPS) * tau_b, (avg_add_a + EPS) * tau_a)
    t["T29_CancelSz_Rel_Stock_Asym"] = ln_div((avg_sub_b + EPS) / m_ball, (avg_sub_a + EPS) / m_aall)
    t["T30_AddSz_Rel_Stock_Asym"] = ln_div((avg_add_b + EPS) / m_ball, (avg_add_a + EPS) / m_aall)
    t["T32_Churn_Per_Level_Asym"] = ln_div(ch_b / (b["b_n"] + 1.0), ch_a / (b["a_n"] + 1.0))
    t["T35_HalfLife_Base_Asym"] = ln_div(tau_b, tau_a)
    t["T39_DepthPath_Eff_Asym"] = b["b_path"] - b["a_path"]
    t["T40_Consolidation_Elast_Asym"] = clip((b["b_dlog_all"] - b["b_dlog_n"]) - (b["a_dlog_all"] - b["a_dlog_n"]), -3, 3)
    t["T41_Shell50_100_Imb_Mean"] = clip(np.log((b["b_s3"] + 1.0) / (b["a_s3"] + 1.0)), -5, 5)
    t["T42_Shell_Sandwich_Div"] = b["imb12"] - b["imb4"]
    t["T43_TotDeepDepth_Level"] = np.log(b["b_gt50"] + b["a_gt50"] + 2.0)
    t["T44_TotHalfLife_Level"] = np.log(0.5 * (tau_b + tau_a) + EPS)
    t["T45_Intra1m_ChurnCV_Asym"] = clip(np.log((b["ch_a_cv"] + 1e-3) / (b["ch_b_cv"] + 1e-3)), -5, 5)
    aux = {"tau_b": tau_b, "tau_a": tau_a, "ch_b": ch_b, "ch_a": ch_a, "m_ball": m_ball, "m_aall": m_aall}
    return t, aux


def trade_aux(b):
    m_ball, m_aall = b["b_all"] + 1.0, b["a_all"] + 1.0
    m_bgt50, m_agt50 = b["b_gt50"] + 1.0, b["a_gt50"] + 1.0
    m_bgt20, m_agt20 = b["b_gt20"] + 1.0, b["a_gt20"] + 1.0
    m_sb1, m_sa1 = b["b_s1"] + 1.0, b["a_s1"] + 1.0
    m_sb3, m_sa3 = b["b_s3"] + 1.0, b["a_s3"] + 1.0
    m_sb4, m_sa4 = b["b_s4"] + 1.0, b["a_s4"] + 1.0
    s_ba, s_bs, s_aa, s_as = b["s_ba"], b["s_bs"], b["s_aa"], b["s_as"]
    ch_b = 0.5 * (s_ba + s_bs) + 1.0
    ch_a = 0.5 * (s_aa + s_as) + 1.0
    s_buy, s_sell = b["s_buy_raw"] + 1.0, b["s_sell_raw"] + 1.0
    s_lbuy, s_lsell = b["s_lbuy_raw"] + 1.0, b["s_lsell_raw"] + 1.0
    s_sbuy, s_ssell = b["s_sbuy_raw"] + 1.0, b["s_ssell_raw"] + 1.0
    s_bcnt, s_scnt = b["s_bcnt_raw"] + 1.0, b["s_scnt_raw"] + 1.0
    avg_badd = (s_ba + 1.0) / (b["s_acb"] + 1.0)
    avg_aadd = (s_aa + 1.0) / (b["s_aca"] + 1.0)
    return {
        "m_ball": m_ball,
        "m_aall": m_aall,
        "m_bgt50": m_bgt50,
        "m_agt50": m_agt50,
        "m_bgt20": m_bgt20,
        "m_agt20": m_agt20,
        "m_sb1": m_sb1,
        "m_sa1": m_sa1,
        "m_sb3": m_sb3,
        "m_sa3": m_sa3,
        "m_sb4": m_sb4,
        "m_sa4": m_sa4,
        "m_nb": b["b_n"] + 1.0,
        "m_na": b["a_n"] + 1.0,
        "m_ib100": b["b_i100"] + 1e-3,
        "m_ia100": b["a_i100"] + 1e-3,
        "s_ba": s_ba,
        "s_bs": s_bs,
        "s_aa": s_aa,
        "s_as": s_as,
        "ch_b": ch_b,
        "ch_a": ch_a,
        "s_buy": s_buy,
        "s_sell": s_sell,
        "s_lbuy": s_lbuy,
        "s_lsell": s_lsell,
        "s_sbuy": s_sbuy,
        "s_ssell": s_ssell,
        "s_bcnt": s_bcnt,
        "s_scnt": s_scnt,
        "thl_all": clip(np.log((m_ball / s_sell) / (m_aall / s_buy)), -5, 5),
        "thl_gt50": clip(np.log((m_bgt50 / s_sell) / (m_agt50 / s_buy)), -5, 5),
        "thl_lrg": clip(np.log((m_bgt50 / s_lsell) / (m_agt50 / s_lbuy)), -5, 5),
        "thl_slope": clip(
            np.log((m_sb4 / s_sell) / (m_sa4 / s_buy)) - np.log((m_sb1 / s_sell) / (m_sa1 / s_buy)), -5, 5
        ),
        "qhl_all": clip(np.log((m_ball / ch_b) / (m_aall / ch_a)), -5, 5),
        "qhl_slope": clip(
            np.log((m_sb4 / ch_b) / (m_sa4 / ch_a)) - np.log((m_sb1 / ch_b) / (m_sa1 / ch_a)), -5, 5
        ),
        "addsz_rel": clip(np.log((avg_badd / m_bgt50) / (avg_aadd / m_agt50)), -5, 5),
    }


def day_slices(day):
    cuts = np.flatnonzero(day[1:] != day[:-1]) + 1
    starts = np.concatenate([[0], cuts])
    ends = np.concatenate([cuts, [day.shape[0]]])
    return starts, ends


def _safe_std(x):
    mu = np.nanmean(x, axis=0)
    sd = np.nanstd(x, axis=0, ddof=1)
    sd = np.where(sd > 1e-8, sd, 1.0)
    return mu, sd


def _eigh_desc(mat):
    evals, evecs = np.linalg.eigh(mat)
    order = np.argsort(evals)[::-1]
    return np.maximum(evals[order], 1e-6), evecs[:, order]


def _invsqrt(mat):
    evals, evecs = _eigh_desc(mat)
    return (evecs * (1.0 / np.sqrt(evals))) @ evecs.T


def daily_cca1(xa, xb, day, w_days=30):
    starts, ends = day_slices(day)
    out = np.full(starts.shape[0], np.nan)
    mi = np.full(starts.shape[0], np.nan)
    for i in range(starts.shape[0]):
        if i < w_days:
            continue
        ha, hb = xa[starts[i - w_days] : starts[i]], xb[starts[i - w_days] : starts[i]]
        finite = np.isfinite(ha).all(axis=1) & np.isfinite(hb).all(axis=1)
        ha, hb = ha[finite], hb[finite]
        if ha.shape[0] < 30:
            continue
        mua, sda = _safe_std(ha)
        mub, sdb = _safe_std(hb)
        za = np.clip((ha - mua) / sda, -5.0, 5.0)
        zb = np.clip((hb - mub) / sdb, -5.0, 5.0)
        n = za.shape[0]
        ca = 0.95 * ((za.T @ za) / (n - 1)) + 0.05 * np.eye(za.shape[1])
        cb = 0.95 * ((zb.T @ zb) / (n - 1)) + 0.05 * np.eye(zb.shape[1])
        cab = (za.T @ zb) / (n - 1)
        mat = _invsqrt(ca) @ cab @ _invsqrt(cb)
        sv = np.clip(np.linalg.svd(mat, compute_uv=False), 0.0, 0.9999)
        out[i] = float(np.clip(sv[0], 0.0, 1.0))
        mi[i] = float(-np.sum(np.log(np.maximum(1.0 - sv * sv, 1e-4))))
    return out, mi


def daily_pca(x, day, w_days=30, signed=False):
    """日 d 只用 [d-30, d-1]。返回当日 mse2 和按日的谱熵。"""
    starts, ends = day_slices(day)
    n, k = x.shape
    mse2 = np.full(n, np.nan)
    h_spec = np.full(starts.shape[0], np.nan)
    prev = None
    for i in range(starts.shape[0]):
        if i < w_days:
            continue
        hist = x[starts[i - w_days] : starts[i]]
        hist = hist[np.isfinite(hist).all(axis=1)]
        if hist.shape[0] < max(k + 2, 30):
            continue
        mu, sd = _safe_std(hist)
        z_hist = np.clip((hist - mu) / sd, -5.0, 5.0)
        corr = (z_hist.T @ z_hist) / max(z_hist.shape[0] - 1, 1)
        corr = 0.95 * np.clip(corr, -1.0, 1.0) + 0.05 * np.eye(k)
        evals, evecs = _eigh_desc(corr)
        if signed:
            if prev is None:
                if np.sum(evecs[:, 0]) < 0:
                    evecs[:, 0] *= -1
                if k > 1 and (evecs[-1, 1] - evecs[0, 1]) < 0:
                    evecs[:, 1] *= -1
            else:
                for j in range(min(5, k)):
                    if np.dot(evecs[:, j], prev[:, j]) < 0:
                        evecs[:, j] *= -1
        p = evals / evals.sum()
        h_spec[i] = float(-np.sum(p * np.log(p + 1e-12)))
        sl = slice(starts[i], ends[i])
        z = np.clip((x[sl] - mu) / sd, -5.0, 5.0)
        sc = z @ evecs
        energy = np.sum(sc * sc, axis=1)
        if k > 1:
            mse2[sl] = np.maximum(energy - sc[:, 0] ** 2 - sc[:, 1] ** 2, 1e-8) / k
        prev = evecs
    return mse2, h_spec


def broadcast_day(values, day):
    starts, ends = day_slices(day)
    out = np.full(day.shape[0], np.nan)
    for i, (a, b) in enumerate(zip(starts, ends)):
        out[a:b] = values[i]
    return out


def orth_res_termslope(x16, day):
    """日 d 只用 [d-30, d-1]。去掉第一主成分后，取第 3 列 T13 的残差。"""
    starts, ends = day_slices(day)
    res = np.full(x16.shape[0], np.nan)
    prev = None
    for i in range(starts.shape[0]):
        if i < 30:
            continue
        hist = x16[starts[i - 30] : starts[i]]
        hist = hist[np.isfinite(hist).all(axis=1)]
        if hist.shape[0] < 30:
            continue
        mu, sd = _safe_std(hist)
        z_hist = np.clip((hist - mu) / sd, -5.0, 5.0)
        corr = (z_hist.T @ z_hist) / max(z_hist.shape[0] - 1, 1)
        corr = 0.95 * np.clip(corr, -1.0, 1.0) + 0.05 * np.eye(corr.shape[0])
        _, evecs = _eigh_desc(corr)
        if prev is None:
            for j in range(5):
                if evecs[0, j] < 0:
                    evecs[:, j] *= -1
        else:
            for j in range(5):
                if np.dot(evecs[:, j], prev[:, j]) < 0:
                    evecs[:, j] *= -1
        sl = slice(starts[i], ends[i])
        z = np.clip((x16[sl] - mu) / sd, -5.0, 5.0)
        score = z @ evecs[:, 0]
        res[sl] = z[:, 2] - score * evecs[2, 0]
        prev = evecs
    return res


def x16_of(base):
    return np.column_stack(
        [
            base["T35_HalfLife_Base_Asym"],
            base["T30_AddSz_Rel_Stock_Asym"],
            base["T13_HL_TermSlope_FarVsNear"],
            base["T41_Shell50_100_Imb_Mean"],
            base["T17_Impact100_Adj_HL_Asym"],
            base["T23_OuterWall_CommitMass_Asym"],
            base["T39_DepthPath_Eff_Asym"],
            base["T04_Count_HalfLife_Asym"],
            base["T05_WhaleVsGrid_HL_Div"],
            base["T07_Intra1m_HL_Q10_Fragility"],
            base["T19_Churn_x_Impact100_Asym"],
            base["T24_OuterHHI_x_HL_Asym"],
            base["T27_OuterWall_StockShare_Asym"],
            base["T32_Churn_Per_Level_Asym"],
            base["T40_Consolidation_Elast_Asym"],
            base["T45_Intra1m_ChurnCV_Asym"],
        ]
    )


def joint_mi(b, a, day):
    db = np.column_stack(
        [
            np.log(a["m_sb1"]),
            np.log(a["m_sb3"]),
            np.log(a["m_sb4"]),
            np.log(a["m_nb"]),
            np.log(a["m_ib100"]),
            np.log(a["m_ball"] / a["ch_b"]),
        ]
    )
    tb = np.column_stack(
        [
            np.log(a["s_sell"]),
            np.log(a["s_lsell"]),
            np.log(a["s_ssell"]),
            np.log(a["s_scnt"]),
            np.log(a["s_ba"] + 1.0),
            np.log(a["s_bs"] + 1.0),
        ]
    )
    da = np.column_stack(
        [
            np.log(a["m_sa1"]),
            np.log(a["m_sa3"]),
            np.log(a["m_sa4"]),
            np.log(a["m_na"]),
            np.log(a["m_ia100"]),
            np.log(a["m_aall"] / a["ch_a"]),
        ]
    )
    ta = np.column_stack(
        [
            np.log(a["s_buy"]),
            np.log(a["s_lbuy"]),
            np.log(a["s_sbuy"]),
            np.log(a["s_bcnt"]),
            np.log(a["s_aa"] + 1.0),
            np.log(a["s_as"] + 1.0),
        ]
    )
    _, mi_b = daily_cca1(db, tb, day, 30)
    _, mi_a = daily_cca1(da, ta, day, 30)
    return broadcast_day(np.nan_to_num(mi_b, nan=0.0) + np.nan_to_num(mi_a, nan=0.0), day)


def build_features(bars, minutes, lib, names):
    base, _ = incstruct(bars)
    feat = dict(base)
    bph = 60 // minutes
    day = bars["day"]
    need = set(names)
    if "HLG_T17_Impact100_Adj_HL_Asym" in need:
        z44 = zscore(base["T44_TotHalfLife_Level"], 24 * 14 * bph, fill0=True)
        feat["HLG_T17_Impact100_Adj_HL_Asym"] = base["T17_Impact100_Adj_HL_Asym"] * (1.0 + 0.55 * np.tanh(z44 / 1.5))
    if "P38_V3_OrthRes_TermSlope" in need or "Q22_15m_V3_OrthRes_TermSlope" in need:
        resid = orth_res_termslope(x16_of(base), day)
        feat["P38_V3_OrthRes_TermSlope"] = resid
        feat["Q22_15m_V3_OrthRes_TermSlope"] = resid
    if "V3_16_Gate_CCA_x_T13" in need:
        cca1, _ = daily_cca1(bars["b_l20_logmean"], bars["a_l20_logmean"], day, 30)
        zcca = zscore(broadcast_day(cca1, day), 24 * 14, fill0=True)
        feat["V3_16_Gate_CCA_x_T13"] = base["T13_HL_TermSlope_FarVsNear"] * gate_tanh(zcca)
    if "M15_08_L20_CCA1_30d" in need:
        cca1, _ = daily_cca1(bars["b_l20"], bars["a_l20"], day, 30)
        feat["M15_08_L20_CCA1_30d"] = broadcast_day(cca1, day)
    if need & {"G04_MultiInfo_L20_VEL", "VEL_P16_L20_SpecEntropy_Asym", "V3_17_Gate_HL_x_VEL_P16"}:
        _, h_b = daily_pca(bars["b_l20_logmean"], day, 30, signed=True)
        _, h_a = daily_pca(bars["a_l20_logmean"], day, 30, signed=True)
        p16 = broadcast_day(h_b - h_a, day)
        feat["P16_L20_SpecEntropy_Asym"] = p16
        feat["VEL_P16_L20_SpecEntropy_Asym"] = vel(p16, 1)
        g02 = clip(0.5 * (broadcast_day(h_a, day) - broadcast_day(h_b, day)), -5, 5)
        feat["G04_MultiInfo_L20_VEL"] = vel(g02, 1)
        if "V3_17_Gate_HL_x_VEL_P16" in need:
            z44 = zscore(base["T44_TotHalfLife_Level"], 24 * 14, fill0=True)
            feat["V3_17_Gate_HL_x_VEL_P16"] = feat["VEL_P16_L20_SpecEntropy_Asym"] * gate_tanh(z44)
    if "R10_5m_L20_ReconErr2_Asym" in need:
        mse_b, _ = daily_pca(bars["b_l20"], day, 30, signed=False)
        mse_a, _ = daily_pca(bars["a_l20"], day, 30, signed=False)
        feat["R10_5m_L20_ReconErr2_Asym"] = ln_div(mse_b, mse_a)
    if lib in ("720", "740"):
        a = trade_aux(bars)
        z14 = 14 * 24 * bph
        z30 = 30 * 24 * bph
        s_tot = np.log((a["s_buy"] + a["s_sell"]) / (a["m_bgt50"] + a["m_agt50"]))
        s_lrg = np.log((a["s_lbuy"] + a["s_lsell"]) / (a["m_bgt50"] + a["m_agt50"]))
        s_lrgsh = (a["s_lbuy"] + a["s_lsell"]) / (a["s_buy"] + a["s_sell"])
        s_slip = np.log(
            (np.maximum(bars["bslip"], 0.05) + np.maximum(bars["sslip"], 0.05)) / (a["m_ia100"] + a["m_ib100"])
        )
        g_tot30 = gate_tanh(zscore(s_tot, z30, fill0=True))
        g_tot14 = gate_tanh(zscore(s_tot, z14, fill0=True))
        g_lrg14 = gate_tanh(zscore(s_lrg, z14, fill0=True))
        g_lrgsh14 = gate_tanh(zscore(s_lrgsh, z14, fill0=True))
        g_slip14 = gate_tanh(zscore(s_slip, z14, fill0=True))
        sig_tot = gate_sig(zscore(s_tot, z14, fill0=True))
        sig_lrg = gate_sig(zscore(s_lrg, z14, fill0=True))
        trade = {
            "DT15_01_TradeHL_All_Asym": a["thl_all"],
            "DT15_02_TradeHL_gt50_Asym": a["thl_gt50"],
            "DT15_03_TradeHL_Large_gt50_Asym": a["thl_lrg"],
            "DT15_04_TradeHL_TermSlope": a["thl_slope"],
            "DT15_05_TradeHL_x_QuoteHL_Asym": 0.5 * (a["thl_all"] + a["qhl_all"]),
            "DT15_32_Gate_SweepVol_x_TradeHL": a["thl_all"] * gate_tanh(zscore(s_tot, z14, fill0=True)),
            "DT5_01_TradeHL_All_Asym": a["thl_all"],
            "DT5_02_TradeHL_gt50_Asym": a["thl_gt50"],
            "DT5_03_TradeHL_Large_gt50_Asym": a["thl_lrg"],
            "DT5_04_TradeHL_TermSlope": a["thl_slope"],
            "DT5_05_TradeHL_x_QuoteHL_Asym": 0.5 * (a["thl_all"] + a["qhl_all"]),
            "DT5_09_Asym_SweepFrac_Asym": clip(a["s_buy"] / a["m_agt20"] - a["s_sell"] / a["m_bgt20"], -5, 5),
            "DT5_32_Gate_SweepVol_x_TradeHL": a["thl_all"] * gate_tanh(zscore(s_tot, z14, fill0=True)),
            "DT01_TradeHL_All_Asym": a["thl_all"],
            "DT02_TradeHL_gt50_Asym": a["thl_gt50"],
            "DT03_TradeHL_Large_gt50_Asym": a["thl_lrg"],
            "DT08_Intra1m_TradeHL_Med_Asym": clip(bars["dt08"], -5, 5),
            "DT23_RealizedSlip_x_HL_Asym": clip(
                0.1 * (np.maximum(bars["bslip"], 0.0) - np.maximum(bars["sslip"], 0.0)) + 0.5 * a["qhl_all"], -5, 5
            ),
            "DT26_TradeVol_Per_DeepStock": np.log((a["s_buy"] + a["s_sell"]) / (a["m_bgt50"] + a["m_agt50"])),
            "DT48_Gate_SweepVol_x_TradeHL": a["thl_all"] * gate_tanh(zscore(s_tot, z14, fill0=True)),
            "SG01_GateTot30_x_TradeHL_All": a["thl_all"] * g_tot30,
            "SG02_GateTot14_x_TradeHL_gt50": a["thl_gt50"] * g_tot14,
            "SG03_GateTot14_x_TradeHL_Large": a["thl_lrg"] * g_tot14,
            "SG05_GateLrg14_x_TradeHL_All": a["thl_all"] * g_lrg14,
            "SG06_GateLrg14_x_TradeHL_gt50": a["thl_gt50"] * g_lrg14,
            "SG10_GateTot14_x_QuoteHL_All": a["qhl_all"] * g_tot14,
            "SG16_GateSlip14_x_TradeHL_All": a["thl_all"] * g_slip14,
            "SG17_GateSlip14_x_QuoteHL_All": a["qhl_all"] * g_slip14,
            "SG18_GateSlip14_x_AddSzRelStk": a["addsz_rel"] * g_slip14,
            "SG23_SigTot14_x_AddSzRelStk": a["addsz_rel"] * sig_tot,
            "SG24_CalmGate_x_TradeHL_All": a["thl_all"] * (1.0 - 0.5 * np.tanh(zscore(s_tot, z14, fill0=True) / 1.5)),
        }
        pfx = "DD5_" if lib == "740" else "DD15_"
        trade.update(
            {
                f"{pfx}21_GateTot30_x_TradeHL_All": a["thl_all"] * g_tot30,
                f"{pfx}22_GateTot14_x_TradeHL_gt50": a["thl_gt50"] * g_tot14,
                f"{pfx}23_GateTot14_x_TradeHL_Large": a["thl_lrg"] * g_tot14,
                f"{pfx}24_GateTot14_x_TradeHL_Slope": a["thl_slope"] * g_tot14,
                f"{pfx}25_GateLrg14_x_TradeHL_All": a["thl_all"] * g_lrg14,
                f"{pfx}26_GateLrg14_x_TradeHL_Large": a["thl_lrg"] * g_lrg14,
                f"{pfx}27_GateLrgSh14_x_TradeHL_All": a["thl_all"] * g_lrgsh14,
                f"{pfx}28_GateTot14_x_QuoteHL_All": a["qhl_all"] * g_tot14,
                f"{pfx}29_GateTot14_x_QuoteHL_Slope": a["qhl_slope"] * g_tot14,
                f"{pfx}30_GateTot14_x_AddSzRelStk": a["addsz_rel"] * g_tot14,
                f"{pfx}31_GateLrg14_x_AddSzRelStk": a["addsz_rel"] * g_lrg14,
                f"{pfx}33_GateSlip14_x_TradeHL_All": a["thl_all"] * g_slip14,
                f"{pfx}35_SigTot14_x_TradeHL_All": a["thl_all"] * sig_tot,
                f"{pfx}36_SigLrg14_x_TradeHL_All": a["thl_all"] * sig_lrg,
                f"{pfx}37_SigTot14_x_AddSzRelStk": a["addsz_rel"] * sig_tot,
            }
        )
        if any(name.endswith("39_GateMI_x_TradeHL_All") for name in need):
            g_mi14 = gate_tanh(zscore(joint_mi(bars, a, day), z14, fill0=True))
            trade[f"{pfx}39_GateMI_x_TradeHL_All"] = a["thl_all"] * g_mi14
        feat.update(trade)
    out = {}
    for name in names:
        if name not in feat:
            raise KeyError(name)
        arr = np.asarray(feat[name], dtype=np.float64)
        arr = np.where(np.isfinite(arr), arr, np.nan).astype(np.float32).astype(np.float64)
        out[name] = arr
    return out


def engine_spec(engine, minutes):
    bph = 60 // minutes
    day = 24 * bph
    if minutes == 5:
        table = {
            "C14": {"kind": "cont", "ma": 48, "ma_min": 12, "z": 4032, "z_min": 1008, "ewm": 144},
            "C30": {"kind": "cont", "ma": 144, "ma_min": 36, "z": 8640, "z_min": 2160, "ewm": 288},
            "RA2": {"kind": "rule", "ma": 144, "ma_min": 36, "z": 4032, "z_min": 2688, "q": 8640, "q_min": 4320},
            "RA3": {"kind": "rule", "ma": 144, "ma_min": 36, "z": 8640, "z_min": 5760, "q": 17280, "q_min": 8640},
        }
        return table[engine]
    if engine == "C14":
        ma, z = 4 * bph, 14 * day
        return {"kind": "cont", "ma": ma, "ma_min": max(1, ma // 4), "z": z, "z_min": max(8, z // 4), "ewm": 12 * bph}
    if engine == "C30":
        ma, z = 12 * bph, 30 * day
        return {"kind": "cont", "ma": ma, "ma_min": max(1, ma // 4), "z": z, "z_min": max(8, z // 4), "ewm": 24 * bph}
    if engine == "RA2":
        ma, z, q = 12 * bph, 14 * day, 30 * day
        return {
            "kind": "rule",
            "ma": ma,
            "ma_min": max(1, ma // 4),
            "z": z,
            "z_min": max(16, int(round(z * 2 / 3))),
            "q": q,
            "q_min": max(12, q // 2),
        }
    if engine == "RA3":
        ma, z, q = 12 * bph, 30 * day, 60 * day
        return {
            "kind": "rule",
            "ma": ma,
            "ma_min": max(1, ma // 4),
            "z": z,
            "z_min": max(16, int(round(z * 2 / 3))),
            "q": q,
            "q_min": max(12, q // 2),
        }
    raise KeyError(engine)


def cont_weight(x, spec):
    s = pd.Series(x)
    smooth = s.rolling(spec["ma"], min_periods=spec["ma_min"]).mean()
    mu = smooth.rolling(spec["z"], min_periods=spec["z_min"]).mean()
    sd = smooth.rolling(spec["z"], min_periods=spec["z_min"]).std(ddof=1)
    z = (smooth - mu) / sd
    z = z.where(sd > 1e-12).clip(-3.0, 3.0)
    sm = z.ewm(halflife=spec["ewm"], min_periods=1, adjust=True, ignore_na=False).mean().fillna(0.0)
    return np.tanh(sm.to_numpy() / 1.5)


def ffill_lag(x):
    u = np.full_like(x, np.nan, dtype=np.float64)
    u[1:] = x[:-1]
    last = np.nan
    for i in range(u.shape[0]):
        if np.isfinite(u[i]):
            last = u[i]
        elif np.isfinite(last):
            u[i] = last
    return u


def two_step_z(u, window, min_p):
    s = pd.Series(u)
    mu1 = s.rolling(window, min_periods=min_p).mean()
    sd1 = s.rolling(window, min_periods=min_p).std(ddof=1)
    lo, hi = mu1 - 3.0 * sd1, mu1 + 3.0 * sd1
    clipped = s.clip(lower=lo, upper=hi)
    clipped = clipped.where(lo.notna() & hi.notna() & s.notna())
    mu2 = clipped.rolling(window, min_periods=min_p).mean()
    sd2 = clipped.rolling(window, min_periods=min_p).std(ddof=1)
    z = (clipped - mu2) / sd2
    z = z.mask(sd2 <= 1e-12, 0.0)
    return z.ffill().to_numpy()


def rolling_pct_pair(x, window, min_p):
    x = np.asarray(x, dtype=np.float64)
    n = x.shape[0]
    pos = np.full(n, np.nan)
    neg = np.full(n, np.nan)
    finite = np.isfinite(x)
    if not finite.any():
        return pos, neg
    vals = x[finite]
    order = np.argsort(vals, kind="mergesort")
    ranks_f = np.empty(vals.shape[0], dtype=np.int32)
    uniq = 0
    prev = None
    sorted_vals = vals[order]
    for i, v in enumerate(sorted_vals):
        if i == 0 or v != prev:
            uniq += 1
            prev = v
        ranks_f[order[i]] = uniq
    rank = np.zeros(n, dtype=np.int32)
    rank[finite] = ranks_f
    bit = np.zeros(uniq + 2, dtype=np.int32)

    def add(i, delta):
        while i <= uniq:
            bit[i] += delta
            i += i & -i

    def prefix(i):
        s = 0
        while i > 0:
            s += bit[i]
            i -= i & -i
        return s

    slen = 0
    for i in range(n):
        r = int(rank[i])
        if r > 0:
            add(r, 1)
            slen += 1
        if i >= window:
            old = int(rank[i - window])
            if old > 0:
                add(old, -1)
                slen -= 1
        if r > 0 and slen >= min_p and i + 1 >= min_p:
            le = prefix(r)
            lt = prefix(r - 1)
            pos[i] = le / slen
            neg[i] = (slen - lt) / slen
    return pos, neg


def hysteresis(q):
    out = np.zeros(q.shape[0], dtype=np.float64)
    pos = 0.0
    for i, qi in enumerate(q):
        if qi == qi:
            if pos == 1.0 and qi < 0.30:
                pos = 0.0
            elif pos == -1.0 and qi > 0.70:
                pos = 0.0
            if pos == 0.0:
                if qi > 0.90:
                    pos = 1.0
                elif qi < 0.10:
                    pos = -1.0
        out[i] = pos
    return out


def _smooth_rule(series, spec):
    raw = pd.Series(np.asarray(series, dtype=np.float32).astype(np.float64))
    smooth = raw.rolling(spec["ma"], min_periods=spec["ma_min"]).mean().to_numpy()
    return smooth.astype(np.float32).astype(np.float64)


def rule_weight(series, spec):
    smooth = _smooth_rule(series, spec)
    z = two_step_z(ffill_lag(smooth), spec["z"], spec["z_min"])
    qp, qn = rolling_pct_pair(z, spec["q"], spec["q_min"])
    return hysteresis(qp), hysteresis(qn)


def rule_weight_next(series, spec):
    """最新一根走完后，下一根 bar 要持有的 RA 仓位。用的是最新一根的特征。"""
    smooth = _smooth_rule(series, spec)
    lagged = np.full(smooth.shape[0] + 1, np.nan, dtype=np.float64)
    lagged[1:] = smooth
    last = np.nan
    for i in range(lagged.shape[0]):
        if np.isfinite(lagged[i]):
            last = lagged[i]
        elif np.isfinite(last):
            lagged[i] = last
    z = two_step_z(lagged, spec["z"], spec["z_min"])
    qp, qn = rolling_pct_pair(z, spec["q"], spec["q_min"])
    return float(hysteresis(qp)[-1]), float(hysteresis(qn)[-1])


def _day_returns(close, day, ret, mode):
    cuts = np.flatnonzero(day[1:] != day[:-1]) + 1
    ends = np.concatenate([cuts - 1, [close.shape[0] - 1]])
    starts = np.concatenate([[0], cuts])
    day_ret = np.full(ends.shape[0], np.nan)
    if mode == "sum":
        clean = np.nan_to_num(ret, nan=0.0)
        for i, (a, b) in enumerate(zip(starts, ends)):
            day_ret[i] = float(clean[a : b + 1].sum())
        day_ret[0] = np.nan
    else:
        last = close[ends]
        ok = (last[1:] > 0) & (last[:-1] > 0)
        day_ret[1:] = np.where(ok, last[1:] / last[:-1] - 1.0, np.nan)
    return day_ret


def _scale_from_sig(sig):
    vol = 0.60 if not np.isfinite(sig) else float(sig)
    vol = max(vol, 0.18)
    return float(np.clip(0.50 / vol, 0.30, 1.80))


def inverse_vol_scale(close, day, ret, mode):
    day_ret = _day_returns(close, day, ret, mode)
    sig = pd.Series(day_ret).rolling(30, min_periods=10).std(ddof=1) * np.sqrt(365.0)
    vol = sig.shift(1).fillna(0.60).clip(lower=0.18)
    scale = (0.50 / vol).clip(0.30, 1.80).to_numpy()
    cuts = np.flatnonzero(day[1:] != day[:-1]) + 1
    ends = np.concatenate([cuts - 1, [close.shape[0] - 1]])
    starts = np.concatenate([[0], cuts])
    bar = np.empty(day.shape[0], dtype=np.float64)
    for i, (a, b) in enumerate(zip(starts, ends)):
        bar[a : b + 1] = scale[i]
    return bar


def scale_for_next_bar(close, day, ret, mode, next_day):
    """下一根 bar 的 scale。同一 UTC 日沿用当日 scale；跨日则用刚结束这一日的收益更新。"""
    if int(next_day) == int(day[-1]):
        return float(inverse_vol_scale(close, day, ret, mode)[-1])
    day_ret = _day_returns(close, day, ret, mode)
    sig = pd.Series(day_ret).rolling(30, min_periods=10).std(ddof=1) * np.sqrt(365.0)
    return _scale_from_sig(sig.iloc[-1])


def exec_weight(weight, kind):
    if kind != "cont":
        return weight.copy()
    out = np.zeros_like(weight)
    out[1:] = weight[:-1]
    return out


def load_book():
    return json.loads(BOOK.read_text())


def symbol_target(symbol, book=None, end=None):
    book = book or load_book()
    rows = book["组合"][symbol]["因子"]
    minutes_frame = load_minutes(symbol, end=end)
    cache = {}
    held = []
    for row in rows:
        minutes = {"1h": 60, "15m": 15, "5m": 5}[row["频率"]]
        key = (minutes, row["库"])
        if key not in cache:
            bars = fold(minutes_frame, minutes)
            names = sorted({r["特征"] for r in rows if {"1h": 60, "15m": 15, "5m": 5}[r["频率"]] == minutes and r["库"] == row["库"]})
            feat = build_features(bars, minutes, row["库"], names)
            mode = "close" if row["库"] == "1408" else "sum"
            scale = inverse_vol_scale(bars["close"], bars["day"], bars["ret"], mode)
            cache[key] = (bars, feat, scale)
        bars, feat, scale = cache[key]
        spec = engine_spec(row["引擎"], minutes)
        x = feat[row["特征"]]
        next_day = int(bars["ts"][-1] + minutes * 60) // 86400
        if spec["kind"] == "cont":
            raw = cont_weight(x, spec)
            if row["符号"] < 0:
                raw = -raw
            held.append(float(raw[-1] * scale[-1]))
        else:
            pos, neg = rule_weight_next(x, spec)
            raw = pos if row["符号"] > 0 else neg
            held.append(float(raw * scale_for_next_bar(bars["close"], bars["day"], bars["ret"], mode, next_day)))
    target = float(np.mean(held)) if held else 0.0
    return {
        "symbol": symbol,
        "n": len(rows),
        "weight": f"1/{len(rows)}",
        "target": target,
        "bar_ts": {freq: int(fold(minutes_frame, {"1h": 60, "15m": 15, "5m": 5}[freq])["ts"][-1]) for freq in ("1h", "15m", "5m")},
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol")
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--end", help="日文件最后一天，YYYY-MM-DD")
    args = parser.parse_args()
    book = load_book()
    symbols = list(book["组合"]) if args.all or not args.symbol else [args.symbol]
    for symbol in symbols:
        got = symbol_target(symbol, book, end=args.end)
        print(f"{got['symbol']} n={got['n']} weight={got['weight']} target={got['target']:.6f}")


if __name__ == "__main__":
    main()
