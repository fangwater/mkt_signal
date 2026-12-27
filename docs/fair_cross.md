# fair_cross 三所套利

**Binance 是定价锚，首腿 maker 只在 Bitget、Gate 挂出。** 三所都可以承担 maker 或 taker 对冲。净仓为零时，Binance 也不先用 maker 释放已有的配对库存。Bitget 和 Gate 同向偏离时可以同时挂买，也可以同时挂卖。两份报价共用一个方向限额。按两单都成交预留额度，按收到回报后的合计净仓决定可用的反向 maker 数量。还要分别管三所毛仓、抵押品、资金费和跨所基差。净仓为零只说明方向风险已配平。

[两个只读服务与报单量计算](../crates/fair_cross/SERVERS.md) 包含本机启动、快照协议、Trade 与 Uniform 核对，以及盘前数量和实际委托量的区别。

## 当前可运行范围

**[Strategy 与 Intra 的逐层对照](../crates/fair_cross/STRATEGY.md)** · [高清架构图](../crates/fair_cross/STRATEGY.svg) · [风控算法和参数依据](../crates/fair_cross/SIZING.md)

`pre_trade --fair-cross replay` 已接入原 `StrategyManager` 和 `OrderManager`，按标的注册 `FairCrossStrategy`，所有标的共用 `FairPortfolio`。在本地复核报撤、改单、限价 IOC 和查单请求，输出 `wire` 与 `queries`。未接实盘发布。`jp-meta-elvpn` 使用 `pre_trade --fair-cross observe` 订阅原有三所账户流，由独立的 `fair_cross_viz` 推送。[直接打开 JP 面板](http://13.115.227.29:4191/cross/fair_cross/)，沿用 Delist 登录。详见[运行说明](../crates/fair_cross/SERVERS.md)。此入口没有开机撤单或订单发送端。JP 启用 `--gate-equity-query`，只在 Gate 权益停更时通过现有 Query IPC 补查。2026-12-27 01:06 UTC 三所引擎已允许接单，Fair Cross 未启动自动报价。

- [报单与撤单依据](../crates/fair_cross/ATTRIBUTION.md) 记录 `from_key`、报单和复核阈值、全部撤单原因、因子值与当时权重、原挂价对照和成交配对。使用 `--audit-dir` 时可离线生成逐单 HTML 与 CSV。可选 `--retain-original` 只用于文件演练，比较追价余量不足时撤回和留原价的后续路径。[逐笔对照](../../../tradfi_signal_research/research/fair-cross-pricing/order-control/index.html) · [原生消息演练](../../../tradfi_signal_research/research/fair-cross-pricing/order-control/account/index.html)

- [Pricing 定价核心与运行说明](../crates/fair_cross/README.md) 用 `--pricing` 读取历史 JSONL 或订阅本机公开行情。Gate、Bitget 任意一家可独立与 Binance 校价。保留 `fair_price` 的固定与在线预测、两段基准、分所 Basis 与传导。配置了 Spot 或美股截面时，增量经在线校准进入分侧 `decision_fair`。此入口不创建账户或交易服务。

- [离线单合约演练](../src/bin/fair_cross/paper.rs) 读取已可见三所报价、已算好的 fair 和模拟回报，调用现有订单编码器，向标准输出写动作。可以检查同向双挂、改价、撤单在途成交、重复回报、合并对冲和保护退出。
- [完整三所历史回放](../../../cross_arb_tradfi/research/fair-model-book/src/mix.md) 使用研究项目中的 bin、滚动参数、动态标的池、撮合、费用与资金费账本。历史收益来自那套引擎。Rust 演练已接入组合数量与风险预留，尚未复现历史撮合、组合损益和资金费。
- [只读入口](../src/bin/fair_cross.rs) 复用现有引擎、订单查询和账户服务。没有自动下单通道。只做过离线测试和编译检查，尚未验证交易所响应、限频、真实延迟或账户权限。

## HFT 落地设计

下图为组合的目标路径。行情定价和策略回放可分别运行。生产的实时投递、私报与交易路由仍待验收。以下相对链接按 el_dev 上 `project/mkt_signal` 与两个研究目录的位置解析。

[交互架构图](../../../cross_arb_tradfi/research/fair-pnl-web/site/book.html#architecture) · [模块接入原稿](../../../cross_arb_tradfi/research/fair-model-book/src/architecture.md) · [逐所校准面板](../../../cross_arb_tradfi/research/fair-pnl-web/site/book.html#calibration/s5) · [时钟、排队与验收](../../../cross_arb_tradfi/research/fair-model-book/src/calibration.md) · [只读校对工具](../../../tradfi_signal_research/research/shadow-readiness/README.md)

```mermaid
flowchart TB
  A["tf_mkt_bn · Futures / 映射 Spot"] --> S
  B["tf_mkt_cross · L1 / Public Trades"] --> S
  C["mkt_us_sip · 可选美股截面"] --> S
  D["cross_account_monitor · 三所私报"] --> S
  subgraph Hot["一个组合 · 一个策略线程 · 回放已接"]
    S["State · 映射、缺口、订单、持仓"] --> G["Risk · 权限和限额"]
    G --> P["Pricing · fair_price / basis / transmission"]
    P --> Q["Queue · 纯 L1 诊断 / Fill · 待接 P40、损耗"]
    Q --> A1["Policy · 净仓优先、撤改、开仓"]
    A1 --> R["同一 Risk 复核两腿与预留"]
    R --> O["只读意图及原因 · 无交易出口"]
  end
  O -->|预分配、满即返回| T["冷端 · 数据核对与回放"]
  T -->|已校验参数槽，事件间切换| P
```

**保留已有发布者。** 以 [cross 线程启动方式](../src/bin/cross/mod.rs) 和 [hot_core](../crates/runtime_common/src/hot_core.rs) 为参照。只订阅核实过的公共源与原实例 `account_pubs/*`，不重复启动 [账户进程](../src/bin/cross_account_monitor.rs) 或 [执行进程](../src/bin/cross_trade_engine.rs)。既有 [cross 配置](../src/bin/cross/config.rs) 和 [fair_cross 实例](../src/bin/fair_cross.rs) 有不同校验。只读消费者独立识别来源，不改原命名空间，不创建订单 IPC 发布端。

### 状态所有权与接入点

定价模型由 `crates/fair_cross` 持有，[适配层](../src/bin/fair_cross/pricing/mod.rs) 负责消息校验、轮询和有界输出。已实现逐单归因和只读 L1 排队。已接入组合预算、账户约束和意图回放。真实账户的许可、初始核账和生产交易仍待接入。入口在盘前完成分配、订阅校验、映射、预热与对账。模块间通过同线程借用顺序调用，无新增 Mutex、RwLock、SpinLock、等待式 Channel 或同步请求。风控禁开是状态字段。

| 模块 | 依据与输入 | 状态与输出 |
|---|---|---|
| [FairCrossStrategy](../src/strategy/fair_cross_strategy.rs) | [TfMsg](../src/tf_mkt/msg.rs)、[SIP](../src/mkt_us_sip/msg.rs)、[paper 状态机](../src/bin/fair_cross/paper.rs) | 管理标的行情、订单槽和回报。组合持有共享仓位。累计成交只记新增量。超时与接管进入核账 |
| [pricing.rs](../crates/fair_cross/src/pricing.rs) | [已有因子](../src/tf_mkt/factors.rs) 和 [发布逻辑](../src/tf_mkt/app.rs) | `micro_trend` 与 `cross_section` 提供两组输入，`fair_price` 联合拟合，各所独立计算 `basis`、`transmission`。执行回放基准分开记录 |
| [queue.rs](../crates/fair_cross/src/queue.rs) | 同侧最优价、显示量和源时钟 | 纯 L1 更新三种假设的队前量，失档未知。Public Trades 不进入队列 |
| [lifecycle.rs](../crates/fair_cross/src/lifecycle.rs) | 原始报价键、在途动作与确认价 | 订单槽独占生效版本。成交回报保留生效报价键及独立撤单号，无法定版时保留空值 |
| [decision.rs](../crates/fair_cross/src/decision.rs) | 买卖方向、分所价格、一档、费用与缓冲 | 记录实际判断、报价版本、最后一次通过的值与全部命中原因，单独标明行情失效 |
| [Portfolio](../crates/fair_cross/src/sizing/book.rs) | 三所单向仓、活单、在途和杠杆。[Open Lock](../src/pre_trade/unimmr_open_lock.rs) 原本适用于 FR 与 Intra | 先更新风险许可，再核对首腿和 Binance 承接。分配唯一预留，禁止穿零反开与在途资金提前入账 |
| [Policy](../src/strategy/fair_cross_strategy/policy.rs) | 同序号下的视图和权限 | 已确认敞口优先。原风控和策略撤单优先于额外撤单。空仓仅卫星所 Maker 入场。[Maker Hedge](../src/strategy/fair_cross_strategy/hedge.rs) 按滚动定价和风险复核，不设单龄上限。方向恶化或风险触发先撤，终态重算后决定恢复 Maker 或发限价 IOC。输出意图、主因和全部命中条件 |

**新增信号的例子。** Queue Depletion 独立声明所、价格、订单版本、源时间水位与可用性。由 `queue.rs` 增量计算，只记录新列。用同一批完整订单版本复算已有 42 列输入，比较加列前后可挡净开仓、条件成交量、误撤盈利和配平净额。设置关闭后逐条比对原有意图、原因和预留。通过旁路验证再单独审查是否接入 Policy。

### 接入前逐项核对

1. **协议**。TfMsg 的 asset 取自 [SymbolTable](../src/tf_mkt/symbols.rs) 顺序。行情侧 Bitget 2、Gate 3 映射至撤单接口 0、1。Trade 的价格和量在 bid 与 bid_size，Gate 乘数已由发布端处理。先验进程序号再过滤。SIP 时钟和 flags 独立解释。
2. **预热**。Binance 需要 32 个已提交的不同源毫秒、有效掩码和完整订阅。分所慢 Basis 用最近 15 个已闭合分钟内至少 12 个有效配对。公开成交特征需 300 秒完整覆盖。额外美股截面要求有效同伴或指数。账户缺口先禁增险。
3. **撤单研究，尚未接入策略**。每个原本愿留的普通同侧 L1 Maker 版本按行情事件最短 10 ms 复核。按实测可用时刻构造特征。P40 代表模拟撤单到场后 40 ms 内出现净开仓。零缓冲与 0.4 bp 独立观察，缺真实回报无法核实排队与撤成。Binance 经 RX 的回放指令 3.5 ms 已含一次 2 ms 附加。
4. **运行中核验**。开盘前及私有 WS 重连后核对三所持仓、订单、在途、各腿预留与可开余额。账户业务静默不单独触发禁开。进程重启接管不在本期范围。RX 的订单累计、逐笔成交、重连补数只能入账一次。对照实际运行制品检查回报合流方式。Gate 与 Bitget 的转入未确认不释放额度。
5. **HFT**。模型间没有并发共享写入。跨线程记录可用每方向独立的有界 SPSC，满即标缺口。盘前拟合和 IPC 写盘在冷端，在线预测用定长矩阵更新。回放基准和逐模块启用时分别测排队、决策 p50 / p99 / p99.9、最大停顿、热路径分配、阻塞调用和丢失。性能仍待实现后实测。

### 本地验证覆盖到哪里

2026-12-26 早先基线用离线构建运行 `fair_cross` 的 27 项测试、`queue_position_engine` 的 9 项测试及 `factors.rs` 的 2 项测试。另以 Cargo 测试构建的依赖直接编译运行 [tf_mkt_no_alloc](../tests/tf_mkt_no_alloc.rs) 和 [SIP 消息测试](../tests/mkt_us_sip.rs)，均通过。

- 五种行情输入各测 Quote 和 Trade。每组两路各 20,000 帧，前 100 对预热，其余 19,900 对计数。合计 398,000 次接收调用，分配和重分配计数均为零。测试包含双路重复帧，只证明现有模拟输入下的接收路径表现。未测策略开销、端到端锁等待或生产时延。
- 对 [Queue Position](../crates/inpos_engine/src/lib.rs) 做额外合成输入检查。队前 10 手、本方 2 手，只有 3 手主动成交，盘口由 12 变 9。只报成交时队前为 7，同时将同一变化作为原始盘口减量继续送入，按到达顺序得到 4.9 或 4。当前 fair_cross 采用独立纯 L1 估计，不叠加这套引擎或公开成交减量。真实成交量只由私报更新。

### 公开行情校对

在仓库根目录运行以下命令。样例创建新目录，重复校验时另选目录。

```bash
cargo build --offline --locked -p mkt_signal --bin fair_cross
python3 scripts/fair_cross/pricing_example.py target/fair-cross-gate
python3 scripts/fair_cross/pricing_example.py target/fair-cross-bitget --venue bitget
```

新 crate 的 10 项测试与 binary 的 33 项测试通过，包含隔离公共发布者、同毫秒替换、缺失同伴和仅有一家执行所。初始化后 10,000 轮联合定价测试中，核心计算堆分配与重分配计数为零。实际 IPC 端到端延迟和负载仍待测量。

[历史校对明细](../../../tradfi_signal_research/research/fair-cross-pricing/README.md) 使用 9 月 30 日开盘后的 15 分钟。对照 Python 研究实现核查 122,730 个有效中心预测起点、67,515 个分所预测值和 1,710 个美股方向调整。只核查定价与时序。真实账户成交和组合收益未在该入口验证。

## 离线复现

在 mkt_signal 目录下执行。默认不会读取账户密钥、创建交易 IPC 或连接交易所。

```bash
cargo build --offline --locked -p mkt_signal --bin fair_cross
target/debug/fair_cross
target/debug/fair_cross --replay src/bin/fair_cross/example.jsonl --symbol XAUUSDT --budget 10
```

两条演练命令应输出相同结果。[样例](../src/bin/fair_cross/example.jsonl) 使用合成价格和统一数量单位。Bitget、Gate 各买 5，分别对原单改价。两笔成交一起送达后，Binance 只挂一笔卖 10。成交后账户向量为 `[5,5,-10]`，净仓为 0。每次运行覆盖一个报价周期，结束时列出净仓和未终态订单数。不会自动伪造成交或平仓。

[分批回报与对冲换所](../src/bin/fair_cross/flexible.jsonl) 用同一个入口运行。

```bash
target/debug/fair_cross --replay src/bin/fair_cross/flexible.jsonl --symbol XAUUSDT --budget 10
```

Bitget 先挂买 5，Gate 随后加入。Gate 先成交，Bitget 仍有优势，保留排位。Binance 反向卖 5，撤单过程中成交 2，收到终态后改由 Gate 卖余下的 3。Bitget 后来成交再补 5，最终仓位为 `[5,-3,-2]`。动作里的 `purpose` 区分 entry 和 hedge。

输入为按策略收到的先后次序排列的 JSONL。每行是一条事件，成交量使用订单累计值。文件提供方需要预先对齐三所价格、合约乘数、数量步长、最小金额和行情时钟。演练用 Binance STANDARD 的报文格式，所有数量按相同整数单位编码。

| event | 所需信息 | 处理 |
|---|---|---|
| book | bitget、gate、binance 各给 bid、ask、fair | 每家独立判断。固定 `--budget` 对照每家最多半份，奇数向下取整。动态量用 `--sizing`。首次方向冲突时仅选本所费后优势更大的一侧 |
| priced_book | row 传带有 origin 的原始定价行 | 在三所价格有效时按买卖方向复核，保留当时因子和权重 |
| account | [账户二进制帧与显式乘数](../crates/fair_cross/ATTRIBUTION.md#项目账户消息的离线接入) | 按订单累计回报记仓，TradeLite 去重核对成交价，配平费用完整后输出净额 |
| report | 缓存在本地的 id、累计 filled、state | 按新增成交量记账，重复回报不增加仓位 |
| batch | reports 数组，每项与 report 的内容一致，省略 event | 同一批内先全部记账，再计算一次净仓 |
| protect | 风控层发出的退出指令 | 撤可操作余单，收到终态并取得新行情后，按最优可见价输出剩余量的限价 IOC 意图 |

`accepted` 表示只收到受理。 `live` 和 `reconciled` 需提供实际 price 和 exchange_id，后者只用于已明确完成在途动作核对的查询结果。 `done` 表示已确定最终累计成交量的终态。撤单、改单未决时仍保留全部未知余量。累计量回退、超量或终态后增量使演练报错停下。

## 订单与风险

1. 样例要求买入时该所 fair 高于卖一，卖出时低于买一。买挂买一，卖挂卖一。报价对 fair 和 Binance 反向挂价均须留有余量。采用 maker −0.5 bp、缓冲 0.4 bp。Binance 即时 taker 深度不作为入场硬条件。
2. 第一笔首腿成交后，撤该笔未成部分。另一家未成交的余单只在原价仍为同侧最优且优势仍成立时保留。已知净仓绝对值扣除反向未终态余量，只补剩余缺口。新挂对冲在三所中按本所 fair 下的费后优势选择，同分优先 Binance。已挂对冲仍有优势时保留或改价。若原对冲失去优势，撤单时仍预留未知余量，收到终态后重选。样例只处理一个单向报价周期。历史回放另按盘前参数、仓位、排队和风控选所。
3. 当前只做确认成交后的对冲。无成交回报的预测性抢 taker 未开启。演练中的 protect 由输入显式触发，保护限价只是动作输出。历史回放另外模拟 IOC 到达后的实际可成交量和成本。
4. [改价编码](../src/pre_trade/order_manager.rs) 使用原有订单请求、量化价格和 WS 路由。Gate 合约走 [futures.order_amend](https://github.com/gateio/gatews/blob/master/go/_examples/futures_order_test.go)，须有交易所订单 ID，[不改总数量](https://github.com/gateio/gateapi-python/blob/master/docs/FuturesOrderAmendment.md)。Bitget UTA 走 [modify-order](https://www.bitget.com/docs/uta/websocket/private/Modify-Order-Channel)，优先使用 orderId，缺失才使用 clientOid，关闭自动撤单与自动调价。两所都只改限价。
5. Gate 第一帧 ACK 不确认价格。Bitget 异步受理或 Gate 缺少有效在挂结果时，用 202 标出待核对。断线、发送结果不明和超时进入待核对状态，不能重发相同改价或释放库存。接回写入前还需把查单、限频和实际账户回报接到统一状态机。

## 进程和隔离

`fair_cross` 保留独立名称，私有 IPC 使用 `fair_cross`、`fair_cross_test01` 或 `bitget-gate-binance_fair_cross_arb01` 这类实例名。原双所入口拒绝误用这些实例。不配 OPEN_VENUE、HEDGE_VENUE、EXEC_VENUE、EXEC_START_VENUE 或 VENUE。

`jp-meta-elvpn` 上使用已有 `cross_tradfi` 账户流，不能再启动下述独立实例。显式指定 `fair_cross --observe` 会连接账户，默认不会执行。[进程管理](../src/bin/fair_cross/supervisor.rs) 使用一个 PID、每所一个单线程 Tokio runtime 和 LocalSet。每个 runtime 各运行一个 TradeEngine 和一个账户监听，三个 runtime 共用退出信号。任一顶层服务退出会触发整组关闭，单条私有流重连仍由原监听处理。可选绑核变量为 FAIR_CROSS_BITGET_CORE、FAIR_CROSS_GATE_CORE、FAIR_CROSS_BINANCE_CORE。每所接入同一实例下原有的 order_reqs、order_resps、query_reqs、query_resps 和 account_pubs。

观察模式强制拒绝交易请求，环境变量不能解除。Bitget、Gate 用原生账户。Binance 可用原生账户或已有 RapidX 后端，后者仍依赖原有交付存储、回执和 portfolio 绑定。回测的固定 2 ms 柜台附加延迟只是情景参数，不能据此推断供应商或认定链路已经实测。
