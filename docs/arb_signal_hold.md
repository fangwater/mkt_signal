# arb_spread 与 arb_spread_1min 混合交易

同一对账户（OKX 开仓、Binance 对冲）、同一套 trade_signal / pre_trade / engine 上跑两个策略：

| | `arb_spread` | `arb_spread_1min` |
|---|---|---|
| 触发 | 价差事件 | 规则入场或反手 |
| 开仓 | OKX `ArbOpen`，市价 taker | OKX `ArbOpen`，市价 taker |
| 标识 | 原有 `from_key` | `from_key` 以 `arb_spread_1min\|` 开头 |
| 对冲 | 成交后立即在 Binance 市价 taker 对冲 | 开这笔的规则持有期间不对冲，规则离场或断流才在 Binance 市价 taker 对冲 |

## 开关

三个进程设置同一个环境变量，表示这套部署同时跑两个策略；不设置时行为与原来完全一致：

```bash
ARB_SIGNAL_HOLD_STRATEGY=<因子仓位表的 Manager 策略名>
```

- 因子进程（`cta-factor-spread`）：该仓位表不再推送 Manager，改为每秒发布每条规则、每个币的仓位。其他仓位表不受影响。
- `trade_signal`：规则入场或反手时发一笔 `ArbOpen`，`from_key` 带规则名和 K 线时间。启动后每条规则的第一条消息只作基准，不开仓。没成交的入场不补。
- `pre_trade`：成交记在对应规则名下留住；规则离场后转入待对冲队列。

通道为 `factor_pub/signal_hold_<策略名>`，不带 `IPC_NAMESPACE`，因子进程和交易进程可以在不同命名空间。
换因子频率只需换仓位表，有效期按该表的 K 线周期计算。

## arb_spread 双边 taker

两套策略都固定为双边吃单，没有单独的参数，也不能盘中切换：`trade_signal` 启动时设置了
`ARB_SIGNAL_HOLD_STRATEGY`，`arb_spread` 就只发市价单；没有设置的其他部署仍走原来的挂单流程。

- `trade_signal`：开仓和 `ArbClose` 各发一笔 `order_type=Market` 的信号，信号格式不变。
- `pre_trade`：开仓单是市价单，成交后就直接在 Binance 发市价对冲。限价单的成交仍走原来的对冲流程。
- 触发改看两边都吃单能拿到的价差：

  | 方向 | 成交 | 价差 | 条件 | 默认阈值 |
  |---|---|---|---|---|
  | 正向 | 买 OKX ask，卖 Binance bid | `askbid` | 小于 | `askbid_10` |
  | 反向 | 卖 OKX bid，买 Binance ask | `bidask` | 大于 | `bidask_90` |

- Redis 里的阈值映射必须是上面的因子，否则阈值加载报错，启动后不会开仓。用 `sync_cross_spread_thresholds.py --taker` 写入。
- 不分档、不加波动率偏移、不查 tlen，也不再发价差撤单；其他开仓过滤和冷却不变。
- 任一边盘口超过 5 秒没更新就不下单。
- 市价单没有滑点上限，成交价可能差于触发时的盘口。
- 价差持续满足条件时，每个冷却周期会再开一笔，直到触及仓位限制。
- 阈值只是历史分位，不含手续费。上线前要确认该分位的价差足够覆盖开平共四次 taker 手续费。

## 对冲规则

沿用 lazy-taker：成交后由模型决定继续留（Hold）还是立即吃单（Take），按 `from_key` 选模型。

| | `arb_spread` | `arb_spread_1min` |
|---|---|---|
| 模型 | 原有 lazy-taker 模型；没打开就直接 taker | 开这笔的规则 |
| Hold | 模型分数支持当前方向 | 规则仍持有同方向仓位 |
| Take | 分数不再支持 | 规则离场或反手 |
| 模型未就绪 | 直接 taker | 直接 taker |

1. 每笔成交只看自己的规则。A 做多、B 做空同时持有时，两笔都留着，谁离场对冲谁。
2. 该对冲的数量先与待对冲队列里的反向数量相抵，剩余部分在 Binance 发 taker，没发出去会一直重试。
3. 还在留仓的数量不参与轧差，否则 `arb_spread` 的反向成交会提前结束 1min 持仓。
4. 对冲数量是实际成交量，没成交的入场不会产生对冲。

与旧 exec 仓位表的差别：旧表同一规则离场后再次同向入场，是在 Binance 平掉对冲腿，OKX 不动；
现在每次入场都在 OKX 新开一笔。两者的净敞口相同，但现在两腿持仓会累积，要靠 `ArbClose` 和 `max_pos_u` 控制。

## 异常

- 断流按模型更新时间判断：规则超过 3 根 K 线（1min 即 3 分钟）没有新决策就视为未就绪，直接 taker，没有配置项。
  成交后 3 分钟内收不到该规则的更新，同样处理。
- 因子进程重启要回放历史（2026-11-13 约 24.5 分钟），所以每次重启都会把 1min 留仓全部对冲掉。恢复后规则仍在持有也不会补开，要等下一次入场。
- `pre_trade` 重启：重启前的成交已经对不上规则，启动时账户上 10U 以上的裸敞口直接 taker 对冲。
- 价差撤单和 tlen 撤单不作用于 1min 订单；风控类撤单对两者都有效。

## 上线前检查

- 币种需要在 `trade_signal` 的开仓列表中。
- 1min 只做加密币。通过配置页面或 `--put-combination` 保存 1min 交易策略时，会按 Binance 合约类型自动移除 TradFi 币种的规则，
  并在 `excluded_symbols` 中以 `TRADFI` 列出；全部是 TradFi 则拒绝保存。直接改 JSON 文件不经过这项检查。
- 留仓计入单币种敞口和总敞口，`max_symbol_exposure_ratio`、`max_total_exposure_ratio`、`max_pos_u` 要按两者之和设置。
- 1min 入场是市价单，不占也不受 `arb_max_pending_limit_*` 限制；开仓下单频率限制仍与 `arb_spread` 共用。
- `ARB_HEDGE_LAZY_TAKER` 只作用于 `arb_spread`。打开后它的成交由自己的模型决定何时对冲；不打开就成交后立即对冲。
- Manager 中该策略的旧仓位表需要先清掉，避免 exec 继续按旧目标交易。
