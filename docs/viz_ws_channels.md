# Viz WebSocket 消息格式

本文汇总 `viz_server` 当前通过 WebSocket 向前端推送的所有 JSON 报文类型及字段含义，方便前后端对齐接口。

## 链路概览
- `viz_server` 启动时会订阅 Iceoryx 中的 `binance_fr_signal_resample_msg`、`viz_pubs/pre_trade_exposure`、`viz_pubs/pre_trade_risk` 等频道。
- 所有订阅数据被编码为 JSON 字符串，通过同一个 WebSocket 广播给所有连接的客户端。
- WebSocket 地址为 `ws://<host>:<port><ws_path>`（`ws_path` 默认 `/ws`，可在 `config/viz.toml` 的 `http.ws_path` 中修改）。若 `http.auth_token` 配置了非空字符串，客户端需在连接 URL 中附带 `?token=<token>`。

> 当前实现未区分子频道，也没有额外的心跳/错误报文；一旦订阅失败或连接断开，客户端需自行重连。

## 通用约定
- 所有字段均使用 UTF-8 编码的 JSON 文本发送。
- 时间戳单位为毫秒（`ts` 或 `ts_ms`）并使用 64 位整型。
- 未出现的字段应当被视为“未知/留空”，前端解析时请保持容错以便后续扩展。

## 报文类型

当前 `viz_server` 为 relay 模式：仅转发带 `type` 字段的消息，不再生成周期性 Snapshot。

### 1. 资金费率切片 `fr_resample_entry`
- **触发来源**：`signal_pubs/binance_fr_signal_resample_msg` 新数据。
- **判别方式**：`type` 为 `fr_resample_entry`。

示例：
```json
{
  "type": "fr_resample_entry",
  "ts_ms": 1717496400456,
  "entry": {
    "symbol": "BTCUSDT",
    "ts_ms": 1717496400000,
    "funding_frequency": "8h",
    "spot_bid": 70000.4,
    "spot_ask": 70000.6,
    "fut_bid": 69995.3,
    "fut_ask": 69995.7,
    "bidask_sr": 7.3e-5,
    "askbid_sr": 8.5e-5,
    "funding_rate": 0.00012,
    "funding_rate_ma": 0.0001,
    "funding_rate_ma_lower": -0.0008,
    "funding_rate_ma_upper": 0.0008,
    "predicted_rate": 0.00015,
    "predicted_rate_lower": -0.0001,
    "predicted_rate_upper": 0.0001,
    "loan_rate_8h": 0.0002,
    "bidask_lower": -0.0003,
    "bidask_upper": 0.0006,
    "askbid_lower": -0.0002,
    "askbid_upper": 0.0005
  }
}
```

说明：
- `ts_ms`：服务器写入广播的时刻，可用于检测延迟。
- `entry` 字段与 `FundingRateArbResampleEntry` 结构一致；`predicted_*`、`loan_rate_8h` 等字段可能为 `null`。

### 2. 预交易敞口 `pre_trade_exposure`
- **触发来源**：`viz_pubs/pre_trade_exposure`。
- **判别方式**：`type` 为 `pre_trade_exposure`。

示例：
```json
{
  "type": "pre_trade_exposure",
  "ts_ms": 1717496400911,
  "entry": {
    "ts_ms": 1717496400000,
    "rows": [
      {
        "asset": "BTC",
        "open_qty": 0.8,
        "open_usdt": 56000,
        "hedge_qty": -0.65,
        "hedge_usdt": -45500,
        "net_qty": 0.15,
        "net_usdt": 10500,
        "is_total": false
      },
      {
        "asset": "TOTAL",
        "spot_qty": null,
        "spot_usdt": null,
        "um_net_qty": null,
        "um_net_usdt": null,
        "exposure_qty": null,
        "exposure_usdt": 28000,
        "is_total": true
      }
    ]
  }
}
```

说明：
- 每行对应 `PreTradeExposureRow`，将现货与合约资产折算为 USDT。
- 总计行（`is_total = true`）仅提供敞口合计，数量字段为空。

说明：
- `rows[]`：每个资产一行（最后一行 `is_total=true` 为汇总）
  - `open_qty/open_usdt`：open 侧净头寸及其 USDT 估值
  - `hedge_qty/hedge_usdt`：hedge 侧净头寸及其 USDT 估值
  - `arb_hedge_net_qty/arb_pending_hedge_qty/arb_due_hedge_qty`：Arb hedge 的净敞口、待对冲量、已到期待对冲量
  - `arb_hedge_time_ms/arb_hedge_is_taker/arb_hedge_ret_qtl`：Arb hedge 最近一次状态对冲查询/决策的时间、taker/maker 模式、ret 分位
  - `net_qty/net_usdt`：净敞口（open + hedge）及其 USDT 估值

### 3. 预交易风险指标 `pre_trade_risk`
- **触发来源**：`viz_pubs/pre_trade_risk`。
- **判别方式**：`type` 为 `pre_trade_risk`。

示例：
```json
{
  "type": "pre_trade_risk",
  "ts_ms": 1717496401042,
  "entry": {
    "ts_ms": 1717496400000,
    "total_equity": 120000,
    "total_exposure": 50000,
    "total_position": 60000,
    "borrowed_usd": 20000,
    "interest_usd": 1000,
    "leverage": 0.5,
    "max_leverage": 2.5
  }
}
```

说明：
- `total_equity` 为唯一净值口径（上游账户权益口径，已包含合约影响）。
- `leverage` 按 `total_position / total_equity(eq)` 计算，权益为 0 时置为 0。
- `max_leverage` 来源于风险管控配置，帮助判断是否逼近杠杆上限。

## 客户端接入建议
- 连接建立后即可开始接收上述多种报文，需按 `type` 判断具体处理逻辑；对没有 `type` 的报文，可通过是否包含 `account` 字段识别为账户快照。
- 若需要初始全量数据，前端应等待下一次重采样推送（当前实现不提供额外的历史补偿）。
- 建议在客户端记录 `ts_ms` 与本地时间的差值，用于绘制延迟或掉线提示。

### 4. Exec 目标仓位状态 `exec_pre_trade_state`

- **触发来源**：Exec namespace 下的 `viz_pubs/exec_pre_trade_state`。
- **判别方式**：`type` 为 `exec_pre_trade_state`。
- `entry.position_ready` 表示首次账户仓位快照已完成，且所有策略仓位分账已恢复。
- `entry.rows[]` 按 `strategy_name + symbol` 输出；同一个 symbol 可以同时出现在多个
  strategy 中。
- `current_qty` / `current_usdt` 是该 strategy 的分配仓位，成交按订单所属
  `strategy_name` 更新。
- `account_position_qty` / `account_position_usdt` 是交易所综合实仓，会在同 symbol 的
  多条 strategy row 中重复，聚合时只能取一份，不能逐行求和。
- `position_allocated` 表示该 strategy 的分账已经完成启动恢复；未完成时不会发单。
- `execution_complete=true` 表示该 strategy 已无活动 batch/子单，并已因达到目标、
  进入 `target_tolerance_usdt`，或剩余量低于交易所 `minQty/minNotional` 而结束执行。
  `completion_reason` 分别为 `target_reached`、`target_tolerance`、
  `exchange_minimum`；结束时尾差仍保留在 delta/pending 字段中。
- 其余字段包含目标、差额、live/pending 数量和金额以及 active batch 数量。

### 5. Exec 账户风险 `exec_pre_trade_risk`

- **触发来源**：Exec namespace 下的 `viz_pubs/exec_pre_trade_risk`。
- **判别方式**：`type` 为 `exec_pre_trade_risk`。
- `entry` 包含账户净值、long/short notional、net/gross notional 和杠杆率。

Exec 频道必须通过 `[servers.exec_pre_trade].namespace` 显式订阅，不继承普通
pre-trade 的 `servers.namespaces`。同时必须配置 `venue`，且一个 Exec Viz 只订阅
一个市场。JSON 外层的 `venue` 标明该市场；另一市场的仓位或风险样本会被拒绝。
U 本位和币本位分别使用独立页面，币本位数量按结算币展示，`*_usdt` 金额字段在
币本位中表示 USD 等值。统一账户的权益与风险包含共享抵押资产，仓位名义价值
仅包含该实例所属市场。

### 6. CQG Exec 观察 `exec_cqg_observation`

CQG Exec 的四个 venue 使用专用页面与 IPC 服务
`<namespace>/viz_pubs/exec_cqg_observation`。状态、风险和诊断随同一帧进入 `/ws`
与 `/snapshot`。示例配置中的账户 ID 必须匹配发布进程的 `CQG_ACCOUNT_ID`；
WebSocket 不包含该 ID。

```toml
[[servers]]

[servers.pre_trade]
enabled = false

[servers.exec_pre_trade]
enabled = true
namespace = "example_cqg_exec"
venue = "cme-futures" # 或 cbot-futures、nymex-futures、comex-futures
cqg_account_id = 42
```

| WS 路径 | 字段与语义 |
| --- | --- |
| 顶层 | `type`、`namespace`、`venue`、采集 `ts_ms`、`stale_after_ms`、`source_state`、`entry`。等待源为 `waiting_for_source` 且 `entry=null`，有效帧为 `live`，失效为 `stale`。 |
| `entry` | `observed_us`、`publisher_epoch`、`sequence`、`state`、`risk`。epoch、序号及流代次以十进制字符串表示。 |
| `entry.state` | `quantity_unit=contracts`（张）、`orders_stream` / `positions_stream`（`state`、`generation`）、`contracts_truncated`、`contracts[]`。两条流独立取 `unknown`、`loading`、`ready`、`stale`。 |
| `contracts[]` | 原生交割月 `symbol`、`quote_currency`、汇总 `target_contracts`（十进制字符串；没有目标或超过 256 个策略目标时为空）、`position`、`strategies[]`、`unallocated_contracts`。策略行包含名称、可空目标和整数账本净仓。 |
| `position` | `state` 为 `verified`、`unknown` 或 `stale`。仅 `verified` 有整数 `net_contracts` 与 `observed_us`。其中 `net_contracts=0` 是确认零仓。 |
| 合约诊断 | `orders[]` 保留 `client_id` / `public_id`（可空十进制字符串）、方向、状态、潜在数量 `potential_contracts`、`unconfirmed`。另有 `decision_code` / `decision_reason` / `decision_us`、`place_backoff_ms` / `cancel_backoff_ms`、`reconciliation`、订单与策略截断标记。 |
| `market` | 缺控制帧时为 `null`。已知动作及允许动作各为一组位图（`1=PLACE`、`2=CANCEL`、`4=MODIFY`、`8=MATCHING`）。另有行情 epoch / 代次 / 规则代次、`liveness_age_ms` / `liveness_deadline_us`、`bbo_usable`。动作位表达柜台控制状态，BBO 布尔值以采集时刻为准，表达至少一个方向能用该盘口形成限价；客户端用 `liveness_deadline_us` 判断回放后的时效。 |
| `entry.risk` | `funds_state`（`unknown`、`stale`、`absent`、`observed`）、`funds_observed_us`、`funds_currency`、`funds_fields`（最多 64 个原生字段）、`funds_fields_truncated`。当前字段 6、7、8、9、15、40 以原币计价，字段 4 可报告币种被清除或失败。字段内容为 `{state,value}`，`state` 取 `value`、`cleared`、`failed`，后两者的 `value=null`。缺字段表示未知。 |
| USD 风险 | `usd_purchasing_power` 和 `usd_notionals` 只使用已证实为 USD 的数值。现有 `*_notional_usdt` 名称在此表示 USD，同一帧给出多、空、净、总四项。覆盖不足则为空。没有当前权益时 `equity_usdt`、`leverage` 为空。 |

Viz 只接收绑定账户、挂牌所、当前注册的发布端，拒绝倒退的观测时间、epoch 或同 epoch 序号。
发布者离开或采集超过 5 秒会推送失效帧，保留最近合约行与账本用于诊断，同时将仓位与资金
标为失效并清空 USD 风险值。重连立即回放最新完整帧，慢客户端丢过中间帧时重新回放最新帧。
单帧发送超过 2 秒的连接会断开。CQG 页面实时显示链路与采集时间，资金保留自己的
采集时间。自定义 WebSocket 路径可通过页面查询参数 `?ws=/custom-ws` 指定。
