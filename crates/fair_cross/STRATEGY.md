# Fair Cross 交易策略

[限时实单与退出条件](TRIAL.md) · [执行路由与私报](EXECUTION.md) · [行情和 Shadow](SHADOW.md)

[放大架构图](STRATEGY.svg) · [订单与撤单归因](ATTRIBUTION.md) · [风控和数量](SIZING.md) · [只读监控](SERVERS.md)

**每标的一份 `FairCrossStrategy`，组合共享 `FairPortfolio`。** Gate 或 Bitget 挂 Maker 或发限价 IOC 捕获偏离，[共同 FairPrice](DISCOVERY.md) 汇总合约和映射现货。Binance RX 是唯一常规配对通道。[配对、库存与收益](PAIR.md)定义四腿、减仓边界和费后现金流。

![Fair Cross 交易与核账流程](STRATEGY.svg)

`pre_trade --fair-cross trial` 与 `fair_cross --pricing` 复用同一套市场数据和定价代码。`StrategyManager` 负责策略注册和回报路由。账户观察进程单独推送面板数据。

## 1　Intra 哪些地方能复用

| 层 | Intra 源码 | Fair Cross 的处理 |
|---|---|---|
| 市场 | [ArbHedgeStrategy::is_intra](../../src/strategy/arb_hedge_strategy.rs) 判断同一所的不同市场 | 三所 USDT 合约。只按统一标的数量对账，不能直接相加不同市场的原生张数 |
| 信号入口 | [SignalChannel](../../src/pre_trade/signal_channel.rs) 校验一个固定 `opening_venue` 和一个固定 `hedging_venue`，再做方向、限频、挂单上限等检查 | 使用与 MMOpen view 类似的类型化入口。`handle_price` 从现有 [Price](src/pricing.rs) 取得买卖两侧 FairPrice。双腿 `TradeSignal` 不触发三所交易 |
| 策略管理 | [StrategyManager](../../src/strategy/manager.rs) 按策略 ID 注册、维护 symbol 索引和周期队列 | 复用 `Strategy`、`insert`、`take`、`get` 和 `handle_period_clock`。新增强类型 `fair_cross_mut`，只在单写线程里投递信号 |
| 首腿 | [ArbOpenStrategy](../../src/strategy/arb_open_strategy.rs) 每单一个实例，借助 [OpenStrategyCommon](../../src/strategy/open_strategy_common.rs) 管理生命周期 | 每标的常驻，两个卫星所各一个订单槽。共用 [OrderManager](../../crates/order_common/src/lib.rs) 维护实际订单字段与活单计数。每张单附一个 `Ticket` 和一个 `OrderLink` |
| 对冲 | [ArbHedgeStrategy](../../src/strategy/arb_hedge_strategy.rs) 归集终态或配置允许的部分成交增量，用 [NetQtyQueue](../../src/strategy/net_qty_queue.rs) 和待对冲队列管理 | 同一策略直接从三所确认仓位计算剩余量。每个累计回报只入账一次，真实对冲单替换已有预留。无需再向同标的 `ArbHedgeStrategy` 移交成交 |
| 风控 | [UniMMR Open Lock](../../src/pre_trade/unimmr_open_lock.rs) 为 Intra 和 FR 提供开仓保护 | [AccountRisk](../../src/strategy/fair_cross_strategy/account.rs) 复用同一滞回判断与参数读取，固定三所风险位。用 [Portfolio](src/sizing/book.rs) 试算双腿预算。独立的 `UnimmrForceClose` 只在 FundingArb 初始化 |
| 回报 | [MonitorChannel](../../src/pre_trade/monitor_channel.rs) 按客户端订单号高 32 位找策略，核验归属后调用回调 | 复用 `OrderUpdate`、`apply_live_order_query`、`apply_order_amendment_result` 和 `TradeEngineResponse`。普通成交明细不再次更新累计仓位 |
| 交易与核账 | [TradeEngHub](../../src/pre_trade/trade_eng_channel.rs)、[QueryEngHub](../../src/pre_trade/query_eng_channel.rs)、[孤儿单](../../src/strategy/orphan_manager.rs)、PersistChannel | 复用报撤、改价和查单编码。演练只复核 WS 编码。限时实单直连已经存在的同一协议 IPC，单独写归因日志，尚未接入 Trade 和 Uniform 的持久化联结 |

`OpenStrategyCommon` 访问全局双腿 `MonitorChannel`，包含实际订单提交和孤儿单移交。直接复用整条路径会遇到固定交易对校验，也可能多开一个对冲策略。三所特有代码集中在 [Strategy 实现](../../src/strategy/fair_cross_strategy.rs)、[决策](../../src/strategy/fair_cross_strategy/policy.rs) 和 [回报](../../src/strategy/fair_cross_strategy/reports.rs)。不改变原有 Intra 信号格式、ArbMode 和账户命名空间。

### Signal 和 IPC 分别在哪里

| 链路 | 边界 | 当前入口 |
|---|---|---|
| 市场 | `tf_mkt/bn`、`tf_mkt/cross` 和可选 `mkt_us_sip` 通过共享内存 IPC 进入 Pricing | `fair_cross --pricing` 可订阅公共行情 |
| 定价 | `Price` 携带中心价和各所买卖两侧报价，`handle_price(&Price)` 与 `handle_quotes` 在单写线程共用 `refresh` | `FairCrossStrategy` 提供这个入口，双腿入口 `handle_signal(&TradeSignal)` 不产生三所订单。`pre_trade --fair-cross replay` 从文件送入 `handle_quotes`。单元测试另用 `Pricing::binance` 的实际输出驱动注册后的策略 |
| 账户 | `cross_account_monitor` 把账户、仓位和私报发到 `account_pubs/*`。RX 风险及恢复状态走 `AccountRisk` 和 `RapidXFinancial` 两类事件 | JP 上 `pre_trade --fair-cross observe` 订阅并生成 1 Hz 摘要，Viz 通过 WebSocket 发给浏览器 |
| 执行 | 策略产出 `Intent`。限时实单把已审批的意图按 `TradeEngHub` 相同的二进制协议投递，通过 `order_reqs/*` 和 `order_resps/*` 与交易引擎通信 | 仅 `trial --execute` 能发布。私报或主动查单确认累计量，单独的请求 ACK 不计成交 |

首个可用价格触发独立核空。配平或归零且终态齐全后由日志线程请求[辅助核账](TRIAL.md)。交易线程直接消费 `AccountRisk`，本地持仓只由私报与查单的确证增量推进。面板补查和摘要不参与交易决策。

### 风控究竟接在哪里

| 触发方 | 交给谁 | 改变什么 |
|---|---|---|
| 盘前启动 | `FairPortfolio::new` → `register` | 每标的只有一个策略所有者。不同标的共用一份权益，不能各自按整笔本金限额交易 |
| 行情 / 模型 | `handle_row_price` → `refresh` → `evaluate` | 先复核存续单，再处理净仓。常规首腿要求新报价和零净仓。[限时运行](TRIAL.md)允许同标的、同所、同方向的预算内尾量在新信号下累计 |
| 账户风险 | `account_risk` → `handle_period_clock` | 限制变化立即复核当前试跑标的，撤回增加库存的挂单。真正的硬风险才触发紧急减险 |
| 账户核账 | `refresh_flat_trial` 或 `refresh_pair_trial` | 与本地成交水位、实际持仓一致的独立快照可核销预扣。不得用快照或转账预期抵消已确认净仓 |
| 请求提交 | `Portfolio::preview` → `reserve` → `OrderManager::insert` | 在同一单写线程内扣减库存、分所保证金、组合预算和主所承接，成功才写出 `Intent` |
| 私报 / 明确查单 | `on_update` → `Portfolio::report` → `evaluate` | 只处理新增累计量。真实待对冲量与已在途的反向单一并复核。常规部分成交撤回余量。启用尾量预算后，未达 RX 门槛且信号有效的原单可在一档继续排队 |
| 周期时钟 | `handle_period_clock` → `review` | 检查行情、账户风险与未决请求。Live Maker 不因时长撤单。只收到 Live 的 IOC 仍要追查终态 |

`Portfolio` 按标的增量维护组合占用。报价事件只处理该标的的三个槽。全局风险变化后要立即调度所有常驻策略复核，不能等待每个标的的下一笔报价。`stop()` 是停开并安排保护退出，已确认敞口仍可按权限减险。`Reconcile` 期间暂停新单并保留风险额度，其他已确认存续单仍可发撤。映射错误时保留现场供人工核账。

### 预测窗口、数据有效期和请求时钟

| 时钟 | 何时更新 | 决策 |
|---|---|---|
| 账户私有 WS | 连接、断流与订阅状态变化，经 `set_ws_health` 输入 | 账户 20 秒没有成交或余额变化也可以正常报价。断流就停开并复核活单，重连后等待该所新核验 |
| 账户风险事件 | 三所独立记录事件时间及开仓限制，新事件才能解除本所限制 | 默认覆盖率低于 2.0 禁开，高于 2.2 恢复，等号保持原状态。实时账户无 REST 到期动作 |
| 独立核账 | `reconciled_us` 和 `fill_seq` 只在可信快照通过时推进 | 冷端建账、成交归零辅助复核和结束核空。离线数据另按录制区间校验 |
| 行情和定价 | 五路合格 BBO 即时重估共同价，RX 独立看 Binance | 100 ms 是滚动预测窗口。演练的 L1 在 500 ms 后过期。新数据持续送达时，挂单没有寿命上限 |
| 报撤回报 | 每次发送请求记录 `sent_us`，未决请求使用 `ack_us` | 演练中 100 ms 未决开始查单。只计新单未确认、改撤未确认和 IOC 未终结。查单不能推断已撤成 |

面板的 3 秒用于检查观察进程是否持续发布摘要。交易策略不以账户业务消息静默 3 秒作为撤单条件。此处只处理运行期间的连接变化，进程重启接管不在本期范围。

## 2　信号如何进入报单

1. **定价**　RX 使用 Binance 的 `fair_price_100ms`。首腿优先使用分侧 `decision_fair`，无 SIP 时使用共同价加本所 Basis 的 `fair_price`。未预热或价格失效就撤回依赖该输入的活单。价格对象按标的投递，调用方必须保证映射正确。试跑采用空矩阵在线启动，持有完整的行情表序号到策略编号映射。
2. **候选**　只考虑 Gate 或 Bitget 的本侧 L1。复用 [Test::evaluate](src/decision.rs)，要求 FairPrice 越过对侧、本所边际收益与报价对冲余量通过缓冲。优先选符合条件的减仓方向，同类按两条腿费后余量的较小值减去门槛排序。同向建仓机会接近时按[双向往返与振幅](SPREAD.md)择优。只减仓的配对可用两种 RX 情景下的整组费后价值替代反向裸价差，保留本所穿价和边际要求。任一所触发 Open Lock 时，禁止新增并撤回增加库存的委托。
3. **数量**　按[库存曲线](PAIR.md)计算 `signal_cap`，再 `preview` 和 `reserve`。对反向库存优先复核减仓条件。限时运行同时一组，已配平仅允许同一卫星所反向减仓。组合回放可测试两所同时占用。
4. **队列与归因**　[即时定价与动作规则](DECISIONS.md)定义每帧触发、提前预挂和主动开仓。`Intent.signals` 保存此次判断使用的因子、分格与预测。　`QueueL1` 只追踪 BBO 队前量情景。丢档变为未知，不能触发虚构成交。`Intent` 带 `Test`、`Decision`、`QueueL1` 和 64 字节 `from_key`。低位主因与全部命中位并存。行情探针、回放和限时实单的 source 分别为 1、2、3。
5. **成本口径**　[价格检查](src/decision.rs) 对两腿分别计费。`maker_buffer_bp` 控制本所与配对报价的余量，`ioc_buffer_bp` 控制经济退出。两者可按合约独立设置，研究初值均为 0.4 bp。已成交账单用来核实真实扣返。缓冲需要结合 Markout、到场滑点、未成交和实际配平结果校准，ACK 只能说明请求受理。

### 费率从哪里来

[只读费率工具](../../scripts/fair_cross/account_fees.py) 在盘前用三个 GET 请求取得普通合约费率，匹配 `tf_mkt` 原生代码和计划所需的场所。Binance RX 取 PERP 的显式标的分组。Gateway 或钱包通用默认值不替代合约明细。工具将小数费率乘一万转为 bp，只保存合约代码、费率及快照时间。需在已授权的账户环境使用，凭据不进入参数文件。

`pre_trade --fair-cross replay --fees <file>` 在加载时核对整批启用合约，缺失或错配就报错，不在热路径查询。只读演练允许把当前费率代入历史行情作对照，快照时效由盘前任务核验。省略 `--fees` 使用原计划，回放计划缺字段时使用 −0.5 / 1.75 bp 假设。限时实盘必须加载当日有效费率。独立 `fair_cross --replay` 和定价探针继续使用研究基线。不能把合约费率匹配等同于实盘原生代码和下单验证。

### 报单、改单与撤单限频

[参考配置](../../scripts/fair_cross/rate_limits.json) 用 `--rate-limits` 覆盖。每格依次表示最近 1 秒、10 秒、60 秒的硬上限。下表是本地演练预算。交易所调额、账户档位和其他进程使用量须另行核对。

| 通道 | 新报，含 Maker 与 IOC | 改价 | 撤单 | 新报与改价合计 |
|---|---|---|---|---|
| Bitget | 10 / 100 / 600 | 10 / 100 / 600 | 10 / 100 / 600 | 10 / 100 / 600 |
| Gate | 100 / 1000 / 6000 | 100 / 1000 / 6000 | 200 / 2000 / 12000 | 100 / 1000 / 6000 |
| Binance RX | 30 / 300 / 1200 | 10 / 100 / 300 | 60 / 600 / 1200 | 40 / 400 / 1500 |

[RX 新报](https://apidocliquidity.readme.io/reference/ws-place-order) 的永续上限是 300 次每 10 秒、1,200 次每分钟。[改价](https://apidocliquidity.readme.io/reference/ws-replace-order) 300 次每分钟，[撤单](https://apidocliquidity.readme.io/reference/ws-cancel-order) 1,200 次每分钟。各动作独立。附加秒级和合计上限是本地预算。Bitget `quota` 字段本身缺少窗口与动作口径，不直接换算成每秒可发量。

- [执行限频](../../src/strategy/fair_cross_strategy/rate.rs) 复用 [Intra 的滚动时钟](../../src/pre_trade/open_order_rate_limiter.rs)。每个组合单写者按所共享，跨标的计数。窗口左端开、右端闭，不在整秒或整分清零。使用预分配队列，无新增锁。
- 预留从新报及报改合计中扣除。首腿要为 Maker Hedge 和 IOC 同时留量，Maker Hedge 只给 IOC 留量，IOC 也不能超过硬上限。例子中 Bitget 每秒 10 次，普通首腿最多用前 7 次，对冲可用到第 9 次，最后 1 次留给 IOC。预留属于总额的一部分。
- 撤单独立计数。Bitget 和 Gate 各留 20% 的撤量给风险、断流、部分成交及对冲撤单。常规撤量用尽后阻止继续铺单。改单受限且已失档时尝试走独立撤单额度。撤单也被限制则旧单保持 Live，未成交量继续占用，下一次行情或周期回调重算。没有发送的撤单不会启动查单时钟。
- RX 限频时保留仍合规的 Maker，经济信号无法在 RX 执行时禁止改用卫星所回转。全部报撤受硬限额约束。
- 每次成功形成 `Intent` 后计一次，行情复核、被拒预检、重复 ACK 和成交回报不扣额度。`throttles` 每帧每所保留最近被拦截的尝试，包含动作、角色、订单、原因位、命中窗口、用量、上限和 `retry_us`。`throttled_total` 按 Bitget、Gate、Binance 排列，统计预检阻断次数。重试时间是当前约束最早释放时刻，恢复时仍要重新决策。
- 计数范围限当前 `FairPortfolio`，未与其他进程或交易所服务器同步。交易引擎实际提交、传输重试、Query 和行情订阅另行计数。限时实盘按组合内全部标的合计。

### 仍需核对的工程参数

| 限制 | 当前口径 | 依据 |
|---|---|---|
| 预测与预热 | 100 ms 滚动定价，16 ms 对照。慢 Basis 看最近 15 个分钟槽，常规至少 12 个有效值，限时测试默认 1 个，快 Basis 连续预热 10 秒。可选增量模型至少 256 个成熟样本 | 模型验证与实时覆盖率 |
| 可执行行情 | 样例 `book_ttl_us` 为 500 ms，定价侧卫星所最长 1.5 秒，策略还要过执行侧时效 | 分所按 L1 更新间隔、接收延迟和坏价损失复验 |
| 请求未决与核账 | `ack_us` 为 100 ms，未决后 6 秒复查 | 真实私报尾延迟、查询可靠性、WS 健康 |
| 数量与仓位 | 限时运行取单标的目标的 75%，首腿至多 45 U，每所毛仓至多 60 U，同时仅一组。组合杠杆上限 3 倍，分所上限 1 倍 | 订单可成交率、深度衰减、账户风险阶梯 |
| 订单槽 | 每标的每所一张存续或在途单。Maker 只挂 L1，保护 IOC 需冲突单终态 | 策略执行约束。没有 Maker 单龄上限 |

## 3　订单确认、撤回和对冲

`client_order_id` 高 32 位归属 `StrategyManager`，低 32 位是当前标的实例的本地计数。`OrderManager` 保存原生量、合约乘数、实际价格、累计量和交易所号。`OrderLink` 保存生效的决策版本，`Ticket` 管理组合占用，三者通过同一个订单号关联。

| 事件 | 订单状态和资金动作 |
|---|---|
| 发单 / 请求受理 | `New` 预占两腿，普通 ACK 不释放资金，也不确认新价格 |
| 确认存续 | `Live` 进入逐次复核。行情、账户快照、周期时钟均可触发复核，撤改在途不重复发送 |
| 改价 | `Amending` 仅在实际价格确认后切版本，未决期间有成交时价格归因留空 |
| 撤单 | `Cancelling` 保留未成交量，迟到成交按新增量入账。原挂单若只允许更小数量，先撤旧单，等待终态 |
| 部分成交 | 已成量转持仓，首腿剩余部分复核。已存在的反向承接继续占量。有净仓时只允许限时单组的受控累计，确认数量和待成交量共用原首腿额度 |
| RX 逐笔已足量、订单终态未到 | 按累计增量更新库存，保留订单槽并暂停新动作。等待终态，超过 `ack_us` 再按原客户号查单。重复的累计量不再入账 |
| 超时、拒绝不明、查无此单 | `Reconcile`，组合停止新增风险。等待明确查单事实或终态。无主动查单发送能力时保持禁开 |
| 冲突或错误映射 | 暂停新增意图，人工核账后用完整快照重建。不能按时间推断成交或撤成 |

$$
N_i=\sum_{v}p_{iv},\qquad h_i=\max(0,|N_i|-w_{i,-\mathrm{sign}(N_i)})
$$

先把同标的三所持仓换成共同份数。若 Gate 已买 2 份、Bitget 又买 3 份，已有 2 份卖出对冲在途，剩余要对冲 3 份。平仓和对冲的未成交部分在终态前仍占用，不能再次发出。

### Maker Hedge 可以挂多久

**常规净量对冲不设固定时长。** 只有待配平的 FIFO 预挂受 100 ms 窗口约束。首腿确认成交后立即评估未覆盖量。 每次收到新行情、私报、核账结果或周期复核时，都分别检查挂价和持仓风险。订单已挂多久只用于成交分析。盘口与风控条件不变时保留同一订单号和队列位置。

| 当前情况 | 对已有 Maker 的处理 | 对尚未覆盖净仓的处理 |
|---|---|---|
| RX 报价仍在 L1、余量通过且组合有额度 | 继续排队 | 只在 RX 补未覆盖量 |
| 本侧一档变了 | 新档通过则申请改价 | 确认新价后切换版本，重新估算队列 |
| 本所挂价失去优势，净仓方向仍安全 | 撤回不合格的 Maker | 重新找合格 Maker。没有合格报价就继续复核，不因一次失档强制吃单 |
| Binance 方向恶化，且有可行的费后优势路线 | 发撤并保留全部在途量 | 撤成后重算。风险消失可重新挂 Maker，信号仍成立才在 RX 发限价 IOC |
| RX 一档失效 | 撤无有效盘口的挂单，等待真实报价 | 恢复后按[分所正常定价差](PAIR.md)复核 `pair_edge` |
| UniMMR Open Lock | 只撤增加库存的首腿，已确认成交继续按真实净量对冲 | 保留合规的 RX 队列和原卫星所反向 ReduceOnly 机会。RX 比率未知或可用保证金耗尽时暂停新发 RX 增仓单 |
| 达到已配置回吐上限 | 撤冲突单 | RX 限价 IOC 配平 |
| 硬保证金风险、组合预算超限、停机退出、尾量超限、中心定价失效 | 撤回冲突挂单 | 仅有真实仓位的场所可 ReduceOnly 减险 |

**第一步，检查挂价。** 用 `s` 表示对冲方向，买为正一，卖为负一。`F` 是对应场所、对应方向的 FairPrice，`X` 是同侧一档，`f_m` 是 Maker 费率。当前 Rust 策略新挂和存续复核共用同一条门槛。

$$
M_v=10^4s\frac{F_v-X_v}{F_v}-f_{m,v}>b_{m,v}
$$

直觉是看如果这一档能成交，扣费后还剩多少。净多 2 份挂卖，卖一 100.02，FairPrice 100.01，Maker 返佣 0.5 bp，挂价余量约 1.50 bp，可以排队。若 FairPrice 降到 99.90，卖单的账面余量反而变大，净多风险却在上升。

**第二步，检查方向。** [review_exposure](../../src/strategy/fair_cross_strategy/hedge.rs) 用 Binance 的滚动中心价先判断方向。`P` 为当下可打到的对手价，净多卖出看 bid，净空买入看 ask。`f_t` 是该所的 Taker 费率。

$$
A_v=10^4s\frac{F_v-P_v(1+s f_{t,v}10^{-4})}{F_v}
$$

直觉是用立即成交的费后价格和未来参考价比较。以假设费率为例。净多时 Binance bid 为 100，卖出扣 1.75 bp 后剩 99.9825。中心价为 99.99 时优势约 −0.75 bp，继续复核 Maker。中心价降到 99.90 时优势约 8.26 bp，超过 0.4 bp，立即请求撤单。净空按买入加费镜像计算。

**第三步，检查回吐。** 每个标的可在盘前计划配置 `max_giveback_bp`，缺省关闭。记录净多期间 Binance mid 的最高值、净空期间的最低值，记作 `m*`。改价、撤单和同向部分配平均不重置，净仓归零后清空。

$$
G=10^4s\frac{m-m^*}{m}
$$

直觉是即使每次预测都跟着 mid 缓慢下移，持仓的累计回吐仍会增加。净多期间 mid 从最高 100.01 降到 99.98，回吐约 3.00 bp。若仅在测试中设 2 bp 上限，此时请求撤单并复核保护。2 bp 只用于测试，尚无实盘建议值。

该信号比较当前可成交价和预测价格。它尚未估计排队成交概率、成交后的条件损耗或资金费。回吐也未使用真实含费开仓均价和历史等待风险分位数。不能把委托限价当真实成交成本，或把演练结果当作收益验证。

**先确认 RX 有可行量。** 经济信号触发时，`can_protect_after_cancels` 在本地副本中假设本标的未成交量全部撤成，再试算主动单的权限、单量、原生步长和 L1 深度。该试算只返回能否执行，不能发单，也不释放任何额度。例如 Binance bid 可见量 0.05，只能用一半，最小单量 0.1，RX 数量不足时，保留仍合规的 Maker。硬风控不受这一步限制。

**保护退出**　[Policy](../../src/strategy/fair_cross_strategy/policy.rs) 等所有冲突订单终态，按最新净仓复核。经济性 IOC 只在 RX 执行。紧急减仓只允许持仓场所的 ReduceOnly，仍须通过 L1、权限、保证金、限频和步长检查。同一源时间每所最多使用一次。撤单在途成交 1 份，2 份缺口只剩 1 份。

**逐单复核**　回放的 `intent.hedge_review` 记录 `trigger`、对冲方向、Binance FairPrice、对手价、费率、退出边际、缓冲及回吐。`key.reasons` 在保护单上同时记录触发原因和 `protective_ioc`，`from_key` 保持 64 字节。`no_executable_ioc` 说明方向恶化但无可行路线，`adverse_fair` 与 `giveback` 分别表示经济信号和价格风险，`portfolio_risk` 表示组合预算或账户锁定，`residual_budget` 表示 RX 最小可报量以下的真实净仓已超过尾量预算。原始首腿信号、Maker 复核和保护单各有独立的决策号。

**断流期间**　例如 RX 断开，两张首腿先发撤。Gate 回报迟到成交 4 张，Bitget 仍在撤单途中，此时保留占用。Bitget 终态确认后，若 Gate 自身账户、行情、方向权限和规格均有效，仅可卖平 Gate 已确认的 4 张。Gate 自身也断流或禁止减仓时，保留敞口，不发新单。完整账户下，Binance 空仓卖出承接属于本所新开空仓，要通过本所开仓检查。

**交易编码**　[prepare_intent](../../src/strategy/fair_cross_strategy/execution.rs) 核对待发 `from_key`、订单版本、方向、价格和数量，复用 `PreTradeOrderRequestExt`。演练的 `wire` 是实际构建的 WS 报文摘要。它不代表交易所已收到请求。

| 通道 | Maker 首腿或对冲 | Taker 保护 | 数量 |
|---|---|---|---|
| Bitget UTA | `post_only` | `ioc` | `qty`，减仓带 `reduceOnly=YES` |
| Gate UA | `poc` | `ioc` | `size` 按张，卖出为负，减仓带 `reduce_only=true` |
| Binance RX PERP | `GTX` | `IOC` | `orderQty`，有对向本所仓位时才带 `reduceOnly=true` |

JP 的交易引擎和限时入口使用显式合约限价 IOC，仅覆盖上表三条路线。`fair_cross --replay` 是独立的单标的演练，保护动作仍为意图，编码核验使用 `pre_trade --fair-cross replay`。

**查单**　[查询适配](../../src/strategy/fair_cross_strategy/query.rs) 复用现有 `QueryWatchdog` 的 6 秒复查间隔。发单、改单、撤单或 IOC 未决时先按 `ack_us` 生成首个查询包。`queries` 显示所、请求类型和客户端订单号。只有归属匹配的累计成交与有效状态能推进账本。查无记录、空包、旧累计和重复结果均不释放余额。

## 4　复验和生产边界

在 `mkt_signal` 根目录执行。演练 tape 中的 `id` 是按报单顺序排列的测试引用，程序把它映射回真实格式的客户端订单号。日志里的 `positions` 按 Bitget、Gate、Binance 排列。

```bash
cargo test --locked --offline -p mkt_signal --lib strategy::fair_cross_strategy
cargo build --locked --offline -p mkt_signal --bin pre_trade
target/debug/pre_trade --fair-cross replay \
  --plan scripts/fair_cross/sizing_plan.json \
  --tape scripts/fair_cross/sizing_tape.jsonl --run-id 3290
```

[演练输入](../../scripts/fair_cross/sizing_tape.jsonl) 使用合成价格和账户。两家先各挂 5 份，Binance 可用量降到 6 份。两张订单在另一家仍占 5 份时都无法通过复核，均发撤。Gate 在途成交 2 份，重复回报不增加对冲量，最后仓位为 `[0,2,-2]`，净仓归零，Gross 仍有 40.4。

`pre_trade --fair-cross observe` 是独立旁路。它不启动 FR 或 Intra 的启动撤单逻辑，不创建订单发送端，不将账户增量当成初始完整仓位。JP 仅加开 Gate 统一账户权益的只读 Query，结果只供面板使用。`--fair-cross replay` 和 `observe` 互斥。这两个入口都不能打开自动交易。

## 5　按风险优先级验收

| 优先级 | 本地验证范围 | 接入后要核对 |
|---|---|---|
| P0 订单与资金 | 私有 WS 状态、逐所核验、开仓与减仓权限、原生部分成交、在途占用、限价 IOC、超时查单和终态去重 | 三所初始仓位与活单、当日规格、账户状态和 `fill_seq` 由真实源对齐。确认真实私报与 Query 回包同属该订单。核实交易限频及新编码的实际接收 |
| P1 信号与执行 | 100 ms 定价投递、单颗卫星入场、Maker 改撤、净敞口保护和 `from_key` 可在本地复验 | 限时入口保留单写者和独立查单、交易、私报端点。还需将 `from_key` 和 Trade、Uniform 对齐。面板、分析服务都不进入决策路径 |
| P2 参数校准 | 合成样例检查单位和时序。不能用它估计实盘成交概率或收益 | 按所、方向、时段分组复核实际延迟、等待价值、误撤和敞口。再决定是否接入 P40、提前对冲和资金费门槛 |

**合成检验**　把反转信号分别放在 Live 后 1 ms、1 秒和 20 秒，配合 20、100 ms 两种未决查单间隔。六组均在反转当帧发撤，撤单途中成交 1 份，最终只补 1 份 IOC。对照情形中信号在撤成前恢复，剩余 1 份重新挂 Maker。滚动 100 ms 定价和未决查单时钟可以独立改变，不给正常活单倒计时。

**校准顺序**

1. 公共行情先核对 L1 与 Trades 的源时间、接收时间和定价完成时间。分开统计 Gate、Bitget 原生和 Binance RX。实测的端到端路径已含柜台耗时就不再加 2 ms。
2. 有真实委托流水后，按 `run + client_order_id + version` 关联报单、ACK、首个私报、撤单和终态。分别统计 p50、p95、p99 和未决率。撤单请求到终态耗时与交易所撤单生效耗时分列，缺交易所时间时只报告本地耗时。
3. 用真实成交时刻区分发撤前已成交、在途成交、撤成后的新单成交。对照 QueueL1 预测、条件 Markout、保护滑点、未对冲金额和时长。用配对净收益、尾部回吐和未对冲金额检验退出缓冲与回吐上限。用确认耗时和查单比率单独校准 `ack_us`。

状态管理沿用单写线程与 `Rc<RefCell<_>>`，没有新增热路径互斥锁。定价与数量模块有独立零分配测试。订单表插入、字符串和注册表索引仍会分配内存。演练的 JSON 校验和展示仅在离线入口运行。
