#!/usr/bin/env python3
"""Pair decisions from two validated price probes and follow the retained orders."""
import argparse
from collections import Counter
from datetime import datetime, timezone
from html import escape
import json
from pathlib import Path
from statistics import median

import attribution as a


def identity(row):
    k = row["key"]
    return k["asset"], k["venue"], k["side"], row["quote_seq"]


def compare(base, retain):
    mb, eb, _ = a.load(base)
    mr, er, orders = a.load(retain)
    a.require(mb["mode"] == mr["mode"] == "price_probe" and not mb.get("retain_original")
              and mr.get("retain_original") and mr["run"] != mb["run"]
              and mr["assets"] == mb["assets"] and mr["revision"] == mb["revision"], "incompatible probes")
    cancels = {}
    for row in eb.values():
        if a.original_still_passes(row):
            a.require(identity(row) not in cancels, "duplicate origin")
            cancels[identity(row)] = row
    matched, rows, final = set(), [], {}
    for r in er.values():
        k = r["key"]
        if k["action"] != "retain":
            continue
        b = cancels.get(identity(r))
        if b:
            a.require(r["test"] == b["test"] and r["model"] == b["model"]
                      and k["time_us"] == b["key"]["time_us"], "different pricing evidence")
            if r["old_price"] != b["old_price"]:
                b = None
        if b:
            matched.add(identity(b))
        oid = k["order"]
        later = [x["key"] for x in orders[oid] if x["key"]["decision"] > k["decision"]]
        first = later[0] if later else {}
        end = later[-1] if later and later[-1]["action"] in ("cancel", "invalidate") else {}
        final[oid] = end.get("action", "open")
        rows.append(dict(symbol=mr["assets"][k["asset"]], venue=a.VENUES[k["venue"]], side=k["side"],
                         utc=datetime.fromtimestamp(k["time_us"]/1e6, timezone.utc).isoformat(timespec="milliseconds"),
                         quote_seq=r["quote_seq"], base_order=b["key"]["order"] if b else None,
                         base_decision=b["key"]["decision"] if b else None, retained_order=oid,
                         retain_decision=k["decision"], version_by=r["version_by"], original_price=r["old_price"],
                         touch=r["test"]["touch"], hedge_bp=r["test"]["hedge_bp"],
                         original_hedge_bp=a.at_rest(r)["rest_hedge_bp"], next_action=first.get("action", "open"),
                         next_reason=first.get("primary"), next_ms=(first["time_us"]-k["time_us"])/1000 if first else None,
                         end_action=final[oid], end_reason=end.get("primary"),
                         end_ms=(end["time_us"]-k["time_us"])/1000 if end else None))
    delays = [r["next_ms"] for r in rows if r["next_ms"] is not None]
    stats = dict(base=Counter(r["key"]["action"] for r in eb.values()),
                 retain=Counter(r["key"]["action"] for r in er.values()), matched=len(matched),
                 base_unmatched=len(cancels)-len(matched), retained_orders=len(final),
                 next_by_decision=Counter(r["next_action"] for r in rows), final_by_order=Counter(final.values()),
                 median_to_next_ms=median(delays) if delays else None)
    return rows, stats


def generate(base, retain, out):
    rows, s = compare(base, retain)
    out.mkdir(parents=True, exist_ok=False)
    for name, source in (("base", base), ("retain", retain)):
        a.generate(source, out/name)
    a.write_csv(out/"paths.csv", rows)
    (out/"comparison.json").write_text(json.dumps(s, indent=2)+"\n")
    names = dict(a.LABELS, open="样本末未决")
    actions = ("place", "amend", "cancel", "invalidate", "retain")
    def group(c):
        return "、".join(f"{n} 次{names[k]}" for k, n in c.items())
    html = ['<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">',
            f'<title>留原价还是撤回</title><style>{a.STYLE}a{{color:#075d65}}h1{{font-size:26px}}td,th{{padding:7px 9px}}</style>',
            '<h1>一档变化后，留原价还是撤回</h1>',
            '<p>仅用于历史行情校对。只在新一档的对冲余量不足、原挂价仍通过全部价格检查时保留。离开一档后队前量未知。此处没有撮合、成交或盈亏。</p>',
            '<p><a href="base/index.html">基准逐单</a>　<a href="retain/index.html">保留原价逐单</a>　<a href="comparison.json">汇总</a>']
    if rows:
        html.append('　<a href="paths.csv">逐次路径 CSV</a>')
    html.extend(['</p><article>', a.table(["规则"]+[names[k] for k in actions],
                 [[label]+[s[mode][k] for k in actions] for label, mode in (("基准", "base"), ("保留原价", "retain"))]+
                 [["变化"]+[f'{s["retain"][k]-s["base"][k]:+}' for k in actions]]),
                 '<p>每组从头独立回放。后续改价、撤回与再次入选会改变订单数量，保留次数不能直接当作减少的撤单数。</p></article>'])
    if rows:
        html.extend([f'<h2>{len(rows)} 次保留，涉及 {s["retained_orders"]} 张虚拟挂单</h2>',
                     f'<p>逐次看下一条动作记录，有{group(s["next_by_decision"])}。按订单去重后看最后状态，有{group(s["final_by_order"])}。</p>',
                     f'<p>按标的、场所、方向和行情序号找基准撤回，再核对时间、原挂价、价格检查与因子快照。共有 {s["matched"]} 次匹配。点击订单号查看报撤原因与因子。</p>',
                     '<article><table><thead><tr>'+''.join(f'<th>{h}</th>' for h in
                     ["标的 · 场所", "方向", "基准订单", "保留订单", "原价 → 新一档", "原价余量 bp", "追价余量 bp", "下一动作", "相隔 ms", "终态"])+'</tr></thead><tbody>'])
        for r in rows:
            def link(mode, oid):
                return f'<a href="{mode}/index.html#order-{oid}">#{oid}</a>' if oid else "—"
            cells = [escape(r["symbol"])+" · "+r["venue"], "买" if r["side"] > 0 else "卖",
                     link("base", r["base_order"]), link("retain", r["retained_order"]),
                     f'{r["original_price"]:.10g} → {r["touch"]:.10g}', a.fmt(r["original_hedge_bp"]), a.fmt(r["hedge_bp"]),
                     names[r["next_action"]], a.fmt(r["next_ms"], 1), names[r["end_action"]]]
            html.append('<tr>'+''.join(f'<td>{v}</td>' for v in cells)+'</tr>')
        html.append('</tbody></table></article><p>相隔时间按决策时钟计算，两次记录之间也可能经历未触发动作的复核。数据失效只说明后续无法定价。</p>')
    (out/"index.html").write_text("".join(html)+"</html>\n", encoding="utf-8")
    return s


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for arg in ("base", "retain", "out"):
        p.add_argument(arg, type=Path)
    args = p.parse_args()
    print(json.dumps(generate(args.base, args.retain, args.out), indent=2))
