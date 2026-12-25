# 2026-12-23 移除13个标的

BEL BAND ZRX KNC QTUM ONT 1INCH YFI KSM SNX THETA ENJ IOTA（均为USDT永续）。

- 10:14 UTC 通过 Config API 从 Prep01/02/03 删除 196 条规则（10 份配置），`last-20` 由 19 个变为 9 个成员。
  Spread01/02（Binance-OKX 跨所）没有这些标的的规则和仓位，未改。
- 启用中的表由 worker 自动下发 `clear`；暂停的表 worker 不再发布，所以用 `clear_paused.py`
  重发最后一次投递的完整目标，只把这些标的改为 `clear`，其他目标不变，表仍保持暂停。
- 前后配置和执行快照：JP `~/crypto_cta_manager/maintenance-backups/cta_symbol_removal_20261223T101430Z/`。
- 仓库 `config/cta_prep_binance_futures` 模板同步删除。

预览（不加 `--execute`）：

    ssh jp-meta-elvpn 'python3 -' < remove_symbols.py
    (sed '/^if __name__/,$d' remove_symbols.py; cat clear_paused.py) | ssh jp-meta-elvpn 'python3 -'
