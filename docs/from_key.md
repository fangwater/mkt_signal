# from_key 规则总览

本文档给出当前代码实现对应的 `from_key` 总览。逐字段拆分规则已过时并删除，以代码为准。

## fair_cross 离线决策

[逐单归因协议](../crates/fair_cross/ATTRIBUTION.md) 使用独立的 64 字节小端决策键。决策原始字节写入 `from_key.bin`，JSON 使用可逆的 `fck:` 十六进制。离线账户演练另用项目的 `UniformOrderRef` 保存核对过的成交，`uniform.bin` 原样携带生效报价的键。撤单与留价各有自己的决策号，不覆盖成交所属版本。未接入线上发布或生产存储。下文 UTF-8 约定继续用于原有策略。

## 重要说明

- `from_key` 与 `signal` **不是一一对应**。
- dump 强平复用 `ArbClose`，不存在单独的 `DumpClose` 信号类型。
- `time` 统一使用 `get_timestamp_us()`（微秒）。
- 浮点字段统一 `:.6` 精度。
- `from_key` 为 UTF-8 字符串，落地为 `Vec<u8>`。

## `tlen` 迁移

- 新产生的 `from_key` 不再写入逐档 `tlen`；实时 `tlen` 仍参与开仓 gate 和撤单判定。
- 批次/标的共享的 `tlen_thr` 保留在基础 `from_key` 中，并在拆单前只写入一次；阈值不可用时写为 `NA`。
- 历史 RocksDB / parquet 记录保持原样，不做回写；读取侧应同时接受带或不带 `tlen` 的旧、新记录。
- 新记录的 `tlen / backlen / inpos` 从 order queue position parquet 获取，优先按 `client_order_id + trading_venue` 与 uniform order 对齐。

## 协议更新（ArbHedge）

- `ArbHedgeSignalQueryMsg` 的数量字段为 `hedge_base_qty`（base 口径），用于向上游决策侧请求对冲报价。
- `ArbHedge` 信号上下文 `ArbHedgeCtx` 的量价使用 `qv`（tick/count）编码：
  - `hedge_qty_qv`
  - `hedge_price_qv`
- `fr decision` 在返回 `ArbHedge` 信号前已完成量价对齐；下游策略直接消费对齐后的 `qv` 值。

## 当前格式（按策略/信号）

### FR

- `ArbOpen` / `ArbClose`
  - `time:funding_ma:predicted_funding_rate:loan_rate:spread_rate`
- `ArbHedge`
  - `time:request_seq:spread_rate`

### MM

- `MMOpen` / `MMHedge` 的 `from_key` 目前由上游透传，仓库内未定义固定字段拼装格式。
