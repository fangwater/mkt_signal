# Gate / Bitget 开仓限价单有效期

网络抖动或引擎排队时，迟到的限价单会以旧价格挂出。开启后，超过有效期才到达撮合的开仓限价单由交易所直接作废。

| 环境变量 | 说明 |
|---|---|
| `BITGET_ORDER_EXPIRY_MS` | 毫秒，10–60000；未设置或 `0` 为关闭（默认） |
| `GATE_ORDER_EXPIRY_MS` | 同上；仅 Gate 3.0 账户生效 |

- 变量由 `trade_engine` 启动时读取，非法值会阻止启动，修改后需重启。
- 计时起点是 pre-trade 生成下单请求的时间，IPC 与引擎排队也计入。
- 只作用于非 reduce-only 的限价新单。市价单、reduce-only、改单和撤单不带有效期，避免对冲或减仓单因迟到而丢失。
- RapidX 路径不受影响。
- 依赖本机时钟。启用前先核对本机与交易所的时差，窗口须大于时差加正常下单延迟。

过期后的表现：

- Bitget：下单先返回成功，随后订单频道推送撤单，`cancelReason=cancel_receiveWindow`。
- Gate：撮合拒绝请求，走普通下单失败路径。非 3.0 账户携带这些字段不会报错，也不会检查有效期。

来源：[Bitget 下单频道](https://www.bitget.com/docs/uta/websocket/private/Place-Order-Channel)、
[Gate 合约 WS](https://www.gate.com/docs/developers/futures/ws/en/)、
[Gate 现货 WS](https://www.gate.com/docs/developers/apiv4/ws/en/)
