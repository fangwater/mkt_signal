# Fair Cross 的委托路由、私报与查单

[配对、库存与收益](PAIR.md) · [交易策略](STRATEGY.md)

**首腿在 Gate 或 Bitget 挂 Maker，预留 Binance RX 反向承接能力。** 订单的归属、数量和原因由同一个 `FairCrossStrategy` 维护。能否发单由调用方、[组合风控](SIZING.md)和[策略约束](STRATEGY.md)共同决定。下文的离线演练不会发单。

## 一笔订单怎样走完

```mermaid
flowchart TD
    S[Binance 定价和卫星所 L1] --> D[策略复核价格、数量、风险和限频]
    D -->|报单、改价、撤单| I[Intent 和 from_key]
    I --> O[OrderManager 校验归属和版本]
    O --> P[PreparedTradeRequest]
    P -->|执行入口投递 IPC| E[cross_trade_engine]
    P -->|replay 本地编码校验| W[检查原生 WS 消息]
    E --> N[Bitget 原生、Gate 原生、Binance RX]
    E -->|64 字节受理结果| A[检查场所、请求类型、订单号]
    N --> M[cross_account_monitor]
    M -->|OrderUpdate| U[累计成交校验]
    M -->|独立订阅状态| H[组合开仓许可]
    H --> D
    A -->|失败或结果不明| Q[保留预占并查单]
    O -->|未决动作超时| Q
    Q -->|订单状态和累计量| U
    Q -->|查无记录或失败| Q
    U -->|有增量| F[更新持仓并复核尚未覆盖的净仓]
    U -->|确认终态| C[释放剩余预占并保存近期终态]
    F --> D
```

### 合约与交易通道

策略、定价、风险和交易记录用 Binance 合约名做索引。只有 `Order.symbol` 和报文编码按场所切换。Gate 的原生数量为张，允许小数张。盘口数量与下单数量的单位转换各做一次。

| 目的地 | 以铜为例的原生代码 | Maker / Taker | 数量与查单 |
|---|---|---|---|
| Bitget UTA | `COPPERUSDT` | `post_only` / `ioc` | `qty`，REST `/api/v3/trade/order-info` |
| Gate UA | `XCU_USDT` | `poc` / `ioc` | `size` 以张为单位，卖出为负。WS `futures.order_status` |
| Binance RX | `BINANCE_PERP_COPPER_USDT` | `GTX` / `IOC` | `orderQty`，RX REST `/api/v1/trading/order`，同时核对组合与场所 |

Gate 的 `COPPERUSDT` 对应 `XCUUSDT`，`NATGASUSDT` 对应 `NGUSDT`。Gate 通用编码器再插入下划线。报单携带 `text=t-<client_order_id>`。撤单带原生合约和订单号，改价和查单通过订单号识别，未取得交易所订单号时查单可用 `t-` 前缀的客户号。WS `req_id` 只关联传输请求，不代替策略的订单号。

[盘前计划](../../scripts/fair_cross/shadow_plan.py)、[费率校验](src/sizing/fees.rs)、[报单](../../src/strategy/fair_cross_strategy/execution.rs)、[私报](../../src/strategy/fair_cross_strategy/reports.rs)及[观察面板](../../src/bin/pre_trade/fair_observer.rs)按同一映射处理。两个启用品种映射到同一个 Gate 原生合约时，整份计划无法注册。新增别名要同时核对盘前表、费用和回报，不能只改发单字符串。

## 哪些消息会改变风险账本

| 消息 | 策略动作 |
|---|---|
| 发出报单 | 先预占，再把决策键、订单版本、价格和数量交给编码器。版本或数量变化后旧意图失效 |
| 报单、改价、撤单 ACK | 只确认请求受理。检查当前未决动作、场所和客户号。ACK 中的累计量不直接记仓 |
| 请求失败、已知订单号冲突、在途超时 | 进入 `Reconcile`，保留原预占并暂停新开。相同失败只登记一次 |
| 私报或可验证的查单 | 核对合约、场所、方向、原始委托量、成交步长和累计量。只把累计增加部分记入账本 |
| `TradeUpdateLite`、同一累计量的重复回报 | 不增加持仓，不重复对冲 |
| `N`、`E`、空查单、错误场所或过时回报 | 不能解除未决状态。重查按已有 Query Watchdog 调度 |
| 终态先后从私报、查单到达 | 先到的有效累计量更新账本，后到的同一事实只核对。近期 1,024 个终态保存在启动时分配的队列里，超出范围或数量冲突交给上层报错 |

**例子**　Gate 买 20 张，改价后发撤。查单先返回已撤且余 16 张，已成交 4 张。若合约乘数为每张 0.05 个基础单位，实际需处理的是 0.2 个单位。此后私报再报 4 张，不增加仓位。私报若改成 5 张，不能按普通重传丢弃。

Gate 用绝对委托张数减绝对余量。零成交的 `_update` 可代表改价，IOC 残量按取消处理。Bitget 限价部分成交保留挂单价，成交均价写到单独的成交价格字段。双路私报去重键包含价格，避免把相同毫秒内的改价吞掉。

[查询派发](../../src/strategy/fair_cross_strategy/query.rs)只采纳本策略已发起的相应查询。普通活动 Maker 不因等待过久被强制撤回。演练默认的 `ack_us=100000` 管理未决请求和 IOC 终态，需以各场所的真实确认延迟校准。

## 区分订单私流、下单通道和账户核账

| 来源 | 可以证明 | 尚需独立核对 |
|---|---|---|
| `account_pubs/bitget_orders_health`、`account_pubs/gate_orders_health` | 对应订单频道已订阅、连接仍处于运行状态 | 余额、库存、保证金和下单权限 |
| `account_pubs/{venue}_pm` | 订单、账户和仓位等实际事件 | 空账户可能长期没有订单事件。仅收到历史缓存不能推断当前健康 |
| `account_pubs/rapidx_binance_<portfolio>_pm` 中的 `RapidXFinancial` | 对应组合的 `recovery_ready`、发布时间与账户观察时间。断线发布恢复未就绪并使风险值失效 | 新鲜心跳不能延长旧账户观察时间 |
| `te_pubs/{venue}/health` | 各下单 WS 端点连接和路由状态 | 不代表订单私流已订阅。部分原生与 RX 端点的 `market_id` 为 0 |
| `order_reqs`、`query_reqs` | IPC 发送返回接收订阅数。三所零接收、超长请求或可重播的请求通道会报错 | IPC 投递成功仍须等待交易所回报 |

Gate 只有合约连接的 `futures.orders` 成功订阅才计入健康。Bitget 要求登录成功并确认 `instType=UTA, topic=order`。各所对应连接需完成握手，主备任一路有效即可。断连、取消连接任务、已有 ping/pong 检测到超时，都会清除对应路径。余额或仓位更新不参与订单订阅判断。

[健康通道](../account_monitor_common/src/order_stream_health.rs)与业务消息分离。同一命名空间内每所一位写者，状态切换马上发布，每秒补发。每条 16 字节，前四字节为 `OHS1`，第 5 字节为场所编号，第 6 字节为主备位，接着 2 字节保留位，最后 8 字节为小端微秒时间戳。消费者不重放历史心跳。状态保存和消费不新增热路径锁。

```rust
use account_monitor_common::order_stream_health::OrderStreamHealth;
let mut health = OrderStreamHealth::open()?;
let [bitget, gate] = health.poll()?;
let [bitget_ready, gate_ready] = [bitget.ready, gate.ready];
```

读取两个 IPC 缓冲后统一取时。若先取时，读消息途中刚发布的心跳可能比判定时钟晚几微秒，出现误停。消费者不放宽有效期。试跑进度、退出和只读检查的 `health.subscriptions` 或 `state.subscriptions` 按 Bitget、Gate 顺序保存 `mask`、`observed_us`、`age_us` 和 `ready`。主连接占第 0 位，备连接占第 1 位，3 表示两路都订阅成功。没有收到心跳时 `observed_us` 为 0。

首次打开后等下一次心跳。无心跳、心跳落后超过 3 秒、时间戳在未来均返回未就绪。服务打开失败或协议错误返回错误，调用方应阻止新开。**3 秒约束的是监控进程发出的状态心跳。** 卫星所底层原有 ping/pong 周期为 25 秒，静默网络中断要等底层发现，无法保证在 3 秒内检测到网络黑洞。连接显式关闭可立即上报。双路均断线时禁止新增敞口，已有订单仍要跟踪撤回、查单和成交。新的账户心跳不能单独解除核账限制。

## 离线验收与实盘校准

在仓库根目录执行下列命令。编译只生成二进制，路由验证工具只运行 `pre_trade --fair-cross replay`。环境变量 `PLAN` 和 `FEES` 分别指定本地盘前文件与已生成的费率快照。

```bash
cargo build --release --offline --locked --bin pre_trade --bin cross_account_monitor --bin cross_trade_engine
cargo test --release --offline --locked -p account_monitor_common --lib order_stream
cargo test --release --offline --locked -p mkt_signal --lib fair_cross_strategy
cargo test --release --offline --locked -p mkt_signal --lib zero_recipients_fail
for venue in gate bitget
do
    cargo test --release --offline --locked -p mkt_parsers --lib "$venue"
    cargo test --release --offline --locked -p trade_engine --lib "$venue"
done
export PRE_TRADE_BIN="${CARGO_TARGET_DIR:-target}/release/pre_trade"
python3 -B scripts/fair_cross/test_shadow.py
python3 -B scripts/fair_cross/verify_routes.py --pre-trade "$PRE_TRADE_BIN" --plan "$PLAN" --fees "$FEES"
```

2026-12-27 的盘前表有 154 个标的。[路由验收](../../scripts/fair_cross/verify_routes.py)逐个构造仅一家卫星所可见的情景，共 306 条首腿到 RX 对冲路径。按不同场所与合约去重，Bitget 152、Gate 154、Binance RX 154，合计 460 条映射。每条路径均检查 WS 原生代码、方向、Maker 属性、成交累计和配平后持仓。合约名、启用标记和费率来自本地盘前文件，盘口、余额、数量、成交和时钟为合成样例。

测试没有核验每个合约真实最小下单量、交易所权限、实测成交概率、实际延迟或收益。生产联调须使用含修复的监控、交易引擎和策略三个二进制。记录每个 `from_key` 的决策时刻、IPC 投递、ACK、首条私报、查单和最终累计量，按场所、动作、Maker 或 IOC 分开统计。若有未决订单，先核对交易所真实仓位和活单，保留全部相关预占。
