# fair_cross 三所套利

**Binance 是定价锚，首腿 maker 只在 Bitget、Gate 挂出。** 三所都可以承担 maker 或 taker 对冲。净仓为零时，Binance 也不先用 maker 释放已有的配对库存。Bitget 和 Gate 同向偏离时可以同时挂买，也可以同时挂卖。两份报价共用一个方向限额。按两单都成交预留额度，按收到回报后的合计净仓决定可用的反向 maker 数量。还要分别管三所毛仓、抵押品、资金费和跨所基差。净仓为零只说明方向风险已配平。

## 当前可运行范围

- [离线单合约演练](../src/bin/fair_cross/paper.rs) 读取已可见三所报价、已算好的 fair 和模拟回报，调用现有订单编码器，向标准输出写动作。可以检查同向双挂、改价、撤单在途成交、重复回报、合并对冲和保护退出。
- [完整三所历史回放](../../cross_arb_tradfi/research/mkt-signal-review/ANCHOR.md) 使用研究项目中的 bin、滚动参数、动态标的池、撮合、费用与资金费账本。历史收益来自那套引擎。Rust 演练未接入组合模型。
- [只读入口](../src/bin/fair_cross.rs) 复用现有引擎、订单查询和账户服务。没有自动下单通道。只做过离线测试和编译检查，尚未验证交易所响应、限频、真实延迟或账户权限。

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
| book | bitget、gate、binance 各给 bid、ask、fair | 每家独立判断。每家最多半份，奇数向下取整。首次方向冲突时仅选本所费后优势更大的一侧 |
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

显式指定 `--observe` 会连接账户，默认不会执行。[进程管理](../src/bin/fair_cross/supervisor.rs) 使用一个 PID、每所一个单线程 Tokio runtime 和 LocalSet。每个 runtime 各运行一个 TradeEngine 和一个账户监听，三个 runtime 共用退出信号。任一顶层服务退出会触发整组关闭，单条私有流重连仍由原监听处理。可选绑核变量为 FAIR_CROSS_BITGET_CORE、FAIR_CROSS_GATE_CORE、FAIR_CROSS_BINANCE_CORE。每所接入同一实例下原有的 order_reqs、order_resps、query_reqs、query_resps 和 account_pubs。

观察模式强制拒绝交易请求，环境变量不能解除。Bitget、Gate 用原生账户。Binance 可用原生账户或已有 RapidX 后端，后者仍依赖原有交付存储、回执和 portfolio 绑定。回测的固定 2 ms 柜台附加延迟只是情景参数，不能据此推断供应商或认定链路已经实测。
