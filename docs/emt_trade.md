# 东方财富 EMT 柜台（A 股）接入设计

最后更新：2026-12-22

状态：**L2 桥接、交易桥接、账户监控，以及 `exec-pre-trade` 上的股票、ETF 买卖和申赎执行已实现，仅用假 SDK 离线测试；未登录柜台，未加载官方库。** 信号进程、历史持久化扩展和自动补数尚未实现。接口事实来自官方 C++ SDK 包内的头文件、手册和 FAQ；标注“待核实”的条目须在联调时逐项确认。

## 0. 结论与范围

- 行情和交易都使用**官方 SDK**，通过 C++ 桥接接入 Rust，方式与 `crates/cn_futures/cpp/ctp_bridge.cpp` 相同。不自行解析组播报文。
- 行情使用 L2 组播：沪深逐笔委托、逐笔成交、快照。用逐笔自建订单簿。
- 交易第一期：**普通现金账户，沪深 A 股与 ETF 二级市场买卖，以及 ETF 申购赎回（正股与 ETF 互换），只做多**。两融、期权、港股通、北交所不在第一期。
- 新建 `crates/cn_equity`。不复用 `cn_futures` 的 `TradingCore`：其开平、今昨仓、按手保证金是期货语义。执行部分与 CQG 共用 `lot_exec` 核心，见第 5 节。

## 1. SDK 事实

### 1.1 SDK 包

- 来源：`https://zqcdn.eastmoneysec.com.cn/emt/TraderAPI/EMT_API_CPP.zip`，2026-12-22 下载，SHA-256 `a16b57baa84d9a1b54656b094cf4a8b14dc52370a79ad4cd9b6950f2cb0b7a8e`。
- L2 只有 Linux 版：`libemt_quote_api_lv2.so`。SDK 文件放在仓库外，不提交。
- 手册与头文件不一致时**以头文件为准**。例如 `CreateTraderApi` 的 `client_id`，手册为 `uint16_t`，头文件为 `uint8_t`。

### 1.2 L2 行情（`quote_api_lv2.h`，命名空间 `EMQ::API`）

- 流程：`CreateQuoteApiLv2` → `RegisterSpi` → `Login`（同步阻塞，返回 0 成功）→ `SetChannelConfig` → `Start`。
- 每路行情一条 `EMQConfigLv2`：行情类型、网卡名、组播地址和端口、接收核、处理核、接收内存和队列长度。
- 接收模式：`kNormal`（普通网卡）和 `kEFVI`（Solarflare）。
- 回调收到的是字段已展开的 1 字节对齐定长结构体，不是 SBE。

| 项 | 深交所 `EMQSzeTick` | 上交所 `EMQSseTick` |
| --- | --- | --- |
| 形式 | 类型标记加**指针**，指向委托或成交结构体 | 单一结构体，72 字节 |
| 新增委托 | `EMQSzeTickOrder`：`'1'` 市价，`'2'` 限价，`'U'` 本方最优 | `m_tick_type='A'` |
| 撤单 | `EMQSzeTickExe`，`m_trade_type='4'` | `m_tick_type='D'` |
| 成交 | `EMQSzeTickExe`，`m_trade_type='F'` | `m_tick_type='T'` |
| 产品状态 | 不在逐笔中 | `m_tick_type='S'` |
| 价格缩放 | ÷ 10000 | ÷ 1000 |
| 数量缩放 | ÷ 100 | ÷ 1000（注释写“手”，单位待核实） |
| 时间 | `YYYYMMDDHHMMSSsss` | `HHMMSSss`，百分之一秒，无日期 |
| 连续性 | 按频道的序号 | `m_tick_index`，按通道从 1 连续 |

- 上交所 `A` 消息的 `m_trade_value` 表示**已成交的委托数量**，`T` 消息中同一字段表示成交金额。
- 缺口补数：`RebuildQuoteSze(channel, begin, end)`、`RebuildQuoteSse(category, channel, begin, end)`，走单独的地址和端口。单次条数、频率限制待核实。
- 建树行情（`EMQSzeTree` / `EMQSseTree`）是柜台侧建好的订单簿，仅用于校验。
- `GetPacketHardwareRXTs` 返回网卡接收时间戳（ns），只能在对应回调内调用。
- 仿真环境**没有 L2**。

### 1.3 交易（`emt_trader_api.h`）

- `TraderApi` 是进程内单例，不支持过夜，每个交易日开盘前重启。FAQ 写明实盘 8:35 开始服务。
- `Login` 同步阻塞，返回 `session_id`，0 为失败。FAQ 写明 API 登录按 **IP 白名单**鉴权。仿真只支持 TCP，实盘支持 TCP 和 UDP。
- 同一账户同一 `client_id`（1–127）只能有一个会话。UDP 不允许同账户多点登录。
- `SubscribePublicTopic` 必须在 `Login` 前调用：`RESTART` 重推当日全部回报，`QUICK` 只推登录后的回报，`RESUME` 暂未支持。
- `InsertOrder` 同步返回 `order_emt_id`，0 为发送失败。该 ID **只在当个交易日内唯一**。`order_client_id` 为 `uint32_t`，会在回报中带回。
- `CancelOrder` 只接受 `order_emt_id`。成功由 `OnOrderEvent` 回报，失败由 `OnCancelOrderError` 回报。
- `OnOrderEvent` **不推送部分成交状态**，部成只能由 `OnTradeEvent` 累计。
- 查询回调串行；委托、成交、撤单错误回调可能来自另一条内部线程。回调阻塞严重时会触发断线。
- 成交去重：头文件给出的唯一键是 `report_index + market`，但**两地分仓模式下 `report_index` 不保证唯一**。`exec_id` 相同表示沪市自成交，不能单独作为去重键。
- 股票价格类型：限价、最优五档剩撤、本方最优、对方最优剩余转限价等。**股票没有限价 IOC/FOK**：`EMT_PRICE_LIMIT_OR_CANCEL` 仅限期权。
- `QuerySecurityInfo` 返回数量单位、价格单位、涨跌停价，以及是否支持当日回转（`day_trading`）。
- 超过流控时返回错误（FAQ 211008，错误码表另有 6112）。具体阈值未公开。

## 2. 进程与线程

```text
dat_pbs（emt-l2）──逐笔、快照──▶ signal ──目标（Redis）──▶ exec-pre-trade ──请求──▶ emt_engine ──SDK──▶ 柜台
        └──────────逐笔、快照────────────────────────────▶      ▲  ◀──应答──            ▲
                                                               └──委托、成交、资金、持仓── emt_account_monitor ──SDK──▶ 柜台
```

| 进程 | 职责 | 状态 |
| --- | --- | --- |
| dat_pbs（`emt-l2`） | 加载 L2 SDK，去重和检查缺口，原样发布逐笔委托、逐笔成交和快照 | 代码完成 |
| signal | 单线程，用 `LocalBooks` 本地建簿，产生目标 | 只有 `LocalBooks`，没有进程 |
| `exec-pre-trade --venue cn-equity` | 与加密货币、CQG 相同的程序：目标、分仓账本、拆单、T+1、风控、申赎 | 代码完成 |
| `emt_engine` | 报撤单和查询的柜台连接，只转发 | 代码完成 |
| `emt_account_monitor` | 只读登录，发布委托、成交、撤单错误，并定时查询资金和持仓 | 代码完成 |

逐笔委托和逐笔成交在同一个服务 `dat_pbs/emt/tick` 中，按 `record` 和 `tick_type` 区分。两者在交易所共用一套通道序号，分成两个服务会丢失先后顺序，无法正确建簿。

行情和交易分成两个进程：行情可独立重启，不影响在途订单；一份行情可供多个消费者使用；厂商库崩溃互不影响。代价是多一跳共享内存，联调时实测。若这一跳成为瓶颈，再评估同进程布局。

`emt-l2` 数据流：

```text
SDK 回调（只拷贝）→ 沪、深逐笔及快照各一条有界队列 → 一条业务线程：
  序号去重 → 原样发布到 dat_pbs
策略线程：LocalBooks 订阅逐笔 → 本地建簿 → 直接查询
```

| 服务（全机共用，不加 `IPC_NAMESPACE`） | 载荷 |
| --- | --- |
| `dat_pbs/emt/tick` | `RawTick`，交易所原始缩放；`Tick::from_raw` 可换算成统一单位 |
| `dat_pbs/emt/snap` | `RawSnap`，交易所快照 |

- **不发布订单簿。** 与 `trade_signal` 的 local 模式相同，订单簿由策略线程自己计算，跨进程的只有逐笔和快照。
- 以精简和速度为先：热路径不做格式转换，不写日志。
- 配置 `business_cpu`（行情）或 `cpu`（下单）后线程绑核并忙轮询；不配置则空闲时休眠 50 微秒。
- 队列满时丢弃并计数，不阻塞 SDK 回调。

## 3. 类型与标识

- 沪深共用一个 `TradingVenue::CnEquity`（编号 90，参数名 `cn-equity`）。跨市场 ETF 的篮子同时含沪深股票，须在同一个进程和同一本账中。港股设计预留的 96–103 段不受影响。
- 合约键：`SSE:600000`、`SZSE:000001`，六位代码保留前导零。
- 目标单位为**股**，使用 `int64`。

归一化事件使用同一结构：

| 字段 | 说明 |
| --- | --- |
| `kind` | `Add` / `Cancel` / `Trade` / `Status` |
| `channel`、`seq` | 缺口检查的依据 |
| `buy_id`、`sell_id` | 交易所委托号；深市委托号即该委托消息的序号 |
| `price`、`qty` | 定点整数，沪深统一到同一缩放 |
| `side`、`order_type` | 沪深编码统一 |
| `exchange_ts`、`nic_ts`、`recv_ts` | 交易所时间、网卡时间、回调时间 |

系统其他部分使用微秒。逐笔内部保留 ns 时间戳用于延迟统计，对外接口仍输出微秒。

## 4. 本地订单簿（`src/emt/local.rs`、`book.rs`）

- `LocalBooks::open` 传入需要的证券，只为它们建簿；`poll` 在策略线程内处理逐笔并回调；`book` 随时查询，可取最优价、各档和指定价位的数量。不建线程，不依赖 EMT SDK。
- 须在开盘集合竞价前启动，之前错过的逐笔按丢包处理。
- 深市：委托入簿，成交同时减少买卖双方，撤单删除。市价单按对手方最优价、本方最优单按本方最优价入簿；对应一侧为空时不入簿，交易所会撤销。市价单的剩余部分因此是近似，直到成交或撤单。
- 沪市：`A` 为剩余挂单。成交引用未知委托号属正常情况，直接忽略。该规则待真实数据核实。
- `crossed()` 为真时最优价不可用于交易：集合竞价期间，或委托已到而成交未到。
- **丢包只标记，不补**：通道出现跳号后，该通道当天的订单簿 `gap()` 都为真，继续更新但可能不准，策略应改用快照。盘中启动同样会带此标记。
- 买卖用的最优价取 `LocalBooks::quote`：有缺口或缺少一边时改用最近快照；两边交叉时没有报价。
- 官方没有补数流程说明。`Native::rebuild` 已封装补数函数，但没有自动调用；待券商答复后再做。
- 速度：合成数据、release 构建约 70 ns/笔（`book_speed`，不含 IPC 和 SDK）。真实行情未测。

## 5. 执行

### 共用核心

`src/strategy/batch_exec_strategy/lot_exec.rs` 是整数数量市场的执行核心：每个标的一条车道，负责多策略目标合并与内部轧差、分仓归因、仓位核对、委托生命周期、退避和落盘记录。市场差异都在 `Backend` 接口后面，`cqg.rs` 和 `emt.rs` 各实现一份。CQG 的行为没有变化，仍只有吃单。

加密货币的 `BatchExecStrategy` 没有并入。它的 Paced TWAP 排程（`PacedState`）由 EMT 直接使用。

### 目标（Redis）

键和索引与现有 Batch 相同，前缀为 `<环境名>:cn-equity:`，例如 `batch_exec:<策略名>`：

```json
{
  "targets": {"SSE:510050": 900000, "SZSE:000001": 200},
  "algorithm": "paced_twap", "twap_minutes": 30,
  "convert": ["SSE:510050"],
  "updated_at_us": 1797818400000000
}
```

- 数量是目标持仓股数，不能为负。任何一项不合法时**整份拒绝**，沿用上一份。文档中没有列出的标的保持原目标，清仓须写 0。
- `algorithm` 支持 `batch`（默认，立即吃单）和 `paced_twap`。其他算法拒绝。
- `convert` 中的 ETF 只通过申购和赎回达到目标，见第 6 节。要在二级市场买卖同一只 ETF，去掉 `convert` 后重新发布。
- 目标涉及的标的必须在 `config/emt_exec.toml` 的 `stocks`、`etfs` 或这些 ETF 的篮子中。
- **账户须由本进程独占。** 有目标的标的按整个账户的持仓对齐，手工买入的股票会被当作多余持仓卖出。

### 下单规则（`emt.rs`、`emt/plan.rs`）

- 每个标的同时最多一笔在途委托，只在连续竞价时段（9:30–11:30、13:00–14:57）下新单。
- 吃单：对手方最优价加 `slippage_ticks`，不超出涨跌停；`taker_ttl_ms` 后撤掉剩余部分，再按新报价重报。
- Paced TWAP：按现有排程每 10 秒一槽释放，在本方最优价挂单，槽末撤单；到期后剩余部分吃单。时钟只计连续竞价时间，午休不消耗时长。没有使用加密货币版本的穿价概率撤挂和多策略合单。多个策略推动同一方向时，取最短时长；其中一个是 `batch` 时整笔立即吃单。
- 买入取整到数量单位，科创板至少 200 股；卖出不超过当日可卖数量，零股只能一次卖完。单笔上限为 100 万股，科创板 10 万股，创业板 30 万股。
- 首次就绪时撤掉账户在这些标的上的全部旧挂单，与加密货币的启动撤单一致。运行中出现其他客户端的委托时，该标的暂停。
- 分仓账本保存在 Redis；申赎引起的持仓变化只写入账本和日志，尚无历史持久化记录。

### 账本与风控（`crates/cn_equity`，`desk.rs`、`account.rs`）

`Desk` 在 `exec-pre-trade` 内维护证券参数、篮子和 `Account`。参数加载完成、账户流正常、对账通过三者齐备才能报单；撤单不受限制。证券参数和篮子只在启动时加载，**进程须每个交易日重启**。

- 持仓 = 柜台昨日持仓 + 当日成交，成交按订单、市场、`report_index`、类型去重，因此查询和回报的先后顺序不影响结果。`differences` 可与柜台总持仓核对。
- 可用数量分两种，在途订单已扣除：

| 来源 | 可卖出 | 可用于申购（股票）或赎回（ETF） |
| --- | --- | --- |
| 昨日持仓 | 是 | 是 |
| 当日买入 | 股票按 `day_trading`；ETF 按清单标志 | 股票是；ETF 按 `buy_to_redemption` |
| 当日赎回所得股票、当日申购所得 ETF | 股票是；ETF 按 `creation_to_sell` | 股票否；ETF 按 `creation_to_redemption` |

- 股票一行依据交易所的一般申赎规则，**未向券商核实**，跨市场 ETF 可能不同。
- 报单前检查：价位、涨跌停、数量单位、零股、可用数量、资金、单笔金额上限、在途订单数、每秒订单数、订单号重复。证券参数来自 `QuerySecurityInfo`。科创板等的最小申报数量不在检查范围内。
- 资金：以 `QueryFund` 的可用资金为准，发单时扣减，撤单或被拒后要到下一次查询才恢复，偏保守。
- 申购须附带 `CreationPlan`，每只成分股按当前可用数量重新核对并预留。被现金替代而没有成交回报的股票会一直预留到当日结束。

### 报单

- `order_client_id` 为随机的 32 位数。回报先于应答到达时，用它关联委托。
- 本地持久身份包含交易日，不能只用 `order_emt_id`。
- 只有明确的本地拒绝才视为未发送；其余按结果未知处理，**该标的在查明前不再报单**。
- 只使用限价单。A 股没有改单接口。
- 本地限频独立于柜台流控，阈值在拿到券商书面数值后配置，默认留出余量。

### 启动、重连与恢复

1. `emt_engine` 默认只校验配置；`--connect` 只读登录和查询；`--execute` 才转发报撤单。
2. 两个登录都使用 `RESTART`，重放当日回报；`Desk` 再分页查询资金、持仓、委托和成交。
3. 连续两轮查询一致且期间没有新回报，才放开交易。
4. SDK 会自动重连。收到 `OnDisconnected` 立即阻断新报单；`OnConnected` 后重新对账，不直接恢复。
5. 登录后检查 `IsServerRestart`。
6. 退出和重连都不自动撤单；下次启动时撤旧单。

## 6. ETF 申赎（正股与 ETF 互换）

### 接口事实

- 申赎使用普通的 `InsertOrder`，没有单独的下单函数：

| 字段 | 取值 |
| --- | --- |
| `business_type` | `EMT_BUSINESS_TYPE_ETF`（3） |
| `side` | 申购 `EMT_SIDE_PURCHASE`（7），赎回 `EMT_SIDE_REDEMPTION`（8） |
| `ticker` | ETF 的二级市场代码；结构体注释写明买卖、申赎统一使用该代码 |
| `price`、`price_type` | 0，限价类型 |
| `quantity` | ETF 份额，必须是最小申赎单位的整数倍 |

- 清单：`QueryETF` 返回最小单位、是否允许申购/赎回、现金替代比例上限、预估现金，以及当日买入能否赎回、当日申购能否卖出等标志。`QueryETFTickerBasket` 返回成分股、数量、替代标志、溢价比例和必须现金替代的金额。
- 一笔申赎产生多条成交回报：ETF 份额（`'3'`）一条，成分股（`'2'`）若干条，现金替代（`'1'`）一条，其数量固定为 1、金额为替代总额。
- `QueryMaxTradableQty` 的请求带业务类型和方向，可用来向柜台查询最大可申购数量；是否支持 ETF 业务待核实。
- 相关错误码：6028 申购数量不合法、6031 成份股不足、6043 无申赎权限、6098 替代金额超限。

### 实现（`src/emt/etf.rs`）

- 申购：缺少的成分股自动加到该策略的目标中，由普通车道买入；买齐后发出申购单。ETF 份额和成分股的变化记在发起的策略名下。
- 赎回：直接发出赎回单。策略本来就要持有的成分股，按赎回将得到的数量少买。
- 一次最多 `max_etf_units` 个最小单位，更大的目标分多次完成；不足一个单位的差额保留不动。
- 申赎单在途时，这只 ETF 和全部成分股暂停买卖。失败后按 1 秒起、最长 300 秒的间隔重试。
- 进度由目标、持仓和账户中的在途申赎单推出，重启后自动继续，不会重复申赎。进程停止期间到达的申赎份额先记为未归属，再分给还缺这部分的策略。
- 科创板成分股的需要量不足 200 股时无法自动买入，须事先持有。
- `Basket::creation_plan` 列出每只成分股的需要量、可用量、缺口，以及必须支付的现金。
- `CreationPlan::order` 在**任何成分股不足时都不生成申购单**，包括允许现金替代的股票。否则柜台可能按溢价自动用现金补足。允许现金替代须另做显式配置。
- 持仓变化按订单方向计算：申购时 ETF 增加、成分股减少；赎回相反。现金以柜台资金查询为准。
- 成分股在沪深以外市场且不是必须现金替代时，拒绝生成申购单。

### 消息接口（`src/emt/msg.rs`、`sdk.rs`、`engine.rs`）

柜台的原生接口是 C++ 函数调用加回调，**没有 REST API**。`emt_engine` 只把它搬到 iceoryx2 上：一条请求对应一次 SDK 调用，一条应答对应一次返回值或一次回调，消息体就是 SDK 结构体的原始字节，字段名和取值都不改。

```text
请求：u32 kind | u32 len | i64 create_time_us | i64 request_id | SDK 请求结构体
应答：u32 kind | u32 len | i64 request_id | u32 last | EMTRI（128 字节）| SDK 返回结构体
```

| kind | SDK 函数 / 回调 | 请求体 | 应答体 |
| --- | --- | --- | --- |
| 5701 | `InsertOrder`（买卖和申购赎回） | `EMTOrderInsertInfo` | `u64` 订单号 |
| 5702 | `CancelOrder` | `u64` 订单号 | `u64` 撤单号 |
| 9601 | `QueryETF` | `EMTQueryETFBaseReq` | `EMTQueryETFBaseRsp` |
| 9602 | `QueryETFTickerBasket` | `EMTQueryETFComponentReq` | `EMTQueryETFComponentRsp` |
| 9603 | `QueryPositionByPage` | `EMTQueryByPageReq` | `EMTQueryStkPositionRsp` + `PageInfo` |
| 9604 | `QueryFund` | 无 | `EMTQueryFundRsp` |
| 9605 | `QueryMaxTradableQty` | `EMTQueryMaxTradableQtyReq` | `EMTQueryMaxTradableQtyRsp` |
| 9606 | `QueryOrdersByPage` | `EMTQueryByPageReq` | `EMTOrderInfo` + `PageInfo` |
| 9607 | `QueryTradesByPage` | `EMTQueryByPageReq` | `EMTTradeReport` + `PageInfo` |
| 9608 | `QuerySecurityInfo` | `EMTQuerySecurityInfoReq` | `EMTQuerySecurityInfoRsp` |
| 5751 | `OnOrderEvent` | — | `EMTOrderInfo` |
| 5752 | `OnTradeEvent` | — | `EMTTradeReport` |
| 5753 | `OnCancelOrderError` | — | `EMTOrderCancelInfo` |
| 5754 至 5756 | `OnConnected`、`OnDisconnected`、`OnError` | — | 断线原因为 `i32`，其余为空 |

- 5751 至 5757 由 `emt_account_monitor` 发送，`request_id` 是连续编号，跳号表示丢失。5757 `AccountStream` 是它自己的消息，体为 `u32`：1 表示已连接，0 表示断开，每秒一次。3 秒没有消息视为中断。
- 委托、成交和持仓只提供分页查询：SDK 注明不分页的接口超过 1000 条会报错甚至崩溃。每页最多 200 条。`PageInfo` 是回调的三个分页参数；`last=1` 且 `sequence` 等于 `req_count` 时，以 `query_reference` 继续查下一页。
- 查询每行一条消息，`last=1` 表示结束。查询的 `request_id` 直接作为 SDK 的请求号，须为正的 `i32`；多个客户端共用时自行避免重复。
- 先看 `error_id`。出错时柜台可能仍带一个全零的结构体。
- `-9901`：**结果未知，订单可能已经发出**，查清之前不得重发。`-9902`：`emt_engine` 没有调用 SDK，订单未发出。其他值为柜台错误码。
- SDK 升级后若结构体布局变化，启动时的布局检查会失败，不会按旧格式转发。

iceoryx2 服务，名称前加 `IPC_NAMESPACE`：

| 服务 | 方向 | 载荷 |
| --- | --- | --- |
| `order_reqs/emt`、`query_reqs/emt` | 入 | `[u8; 256]` |
| `order_resps/emt`、`query_resps/emt` | 出 | `[u8; 1024]` |
| `account_pubs/emt_pm` | 出，来自 `emt_account_monitor` | `[u8; 1024]`，5751 至 5757，以及 9603、9604 的查询结果 |

**`emt_engine` 不做业务检查。** 申购前的缺口检查由 `Desk::convert` 完成；绕过它直接发送时，柜台可能对允许现金替代的股票自动用现金补足。风控、T+1 和重复订单号检查也不在这里。

### 对账（`src/emt/reconcile.rs`）

启动、断线恢复或账户流丢消息后，`Desk` 分页查询当日全部委托和成交，与收到的回报比较。**连续两轮一致才报单**，断线立即停止。查询结果直接补入账本，因此漏掉的回报会被补齐。

- 比较内容：委托号集合、委托状态、成交集合（委托号、市场、`report_index`、成交类型）和数量；普通买卖还核对委托已成交量与成交之和。
- 不一致、查询失败或 10 秒无应答时，每 0.5 秒重试，原因写入日志，期间保持禁止下单。
- 撤单不受对账限制。退出和重连都不自动撤单。
- 范围是整个账户，包括其他客户端的订单。其他客户端持续频繁成交时，可能迟迟不能放开。
- 持仓和资金不参与比较；持仓差异写入日志。
- 待仿真核实：被拒订单和现金替代成交在查询与回报中是否一致；`IsServerRestart` 为真时回报是否会重放。若不一致，表现为一直不放开，而不是误放开。

### 待核实

- **当日买入的股票能否立即用于申购，柜台用哪个字段表达。** `sellable_qty` 不一定包含这部分；只有持仓变动通知中出现 `avl_component_change_qty`。这决定“买篮子 → 申购 → 卖 ETF”能否当日完成，联调时最先验证。`Account` 目前按交易所一般规则允许。
- 申赎单能否撤单、确认时延、跨市场 ETF 的处理差异。
- 成交回报的顺序，以及是否可能只到达一部分。对账前不能把部分到达的篮子当作完成。
- 仿真环境是否支持申赎；账户是否已有申赎权限。

## 7. 延迟

### 7.1 厂商公开数据

**均为厂商或其平台内容的自报数字，没有测试方法、负载和硬件说明，不能作为设计依据或 SLA。**

| 数字 | 对象 | 来源 | 核对情况 |
| --- | --- | --- | --- |
| P99 < 5 µs | 柜台“端到端穿透” | 2026-04 财富号文章 | 已读原文 |
| 150 ns，其中内部处理 48 ns | FPGA 行情“端到端穿透” | 同上 | 已读原文 |
| 5 µs 以内，P99，往返双向，吞吐 20 万 | 柜台 | 2021-01 发布稿 | 仅搜索摘要 |
| 上行 5 µs，另计 API 发单 267 ns | 柜台、SDK | 2023-12 文章 | 仅搜索摘要 |
| 260 ns，抖动 2 ns 以内 | FPGA 行情 | 同上 | 仅搜索摘要 |

同一个“5 µs”，一处为双向，一处为单向；行情为 150 ns 或 260 ns。口径不一致，须由券商书面说明。SDK 手册、FAQ 和头文件中没有延迟指标。

这些数字都不含本系统的行情处理、策略、风控，也不含交易所撮合。

### 7.2 自测

| 区间 | 测量方式 |
| --- | --- |
| 网卡 → SDK 回调 | `GetPacketHardwareRXTs` 与回调时刻。须先用 PTP/PHC 对齐网卡时钟与系统时钟 |
| 回调 → 盘口发布 | 本机单调时钟 |
| 盘口发布 → 调用 `InsertOrder` | 本机单调时钟 |
| `InsertOrder` 调用耗时 | 调用前后 |
| 报单 → 柜台确认 | `INSERT_SUBMITTED` 回报 |
| 报单 → 交易所确认 | `INSERT_ACCEPTED` 回报，包含交易所处理 |
| 报单线上时刻 | 交换机镜像或网卡抓包；第一期可不做 |

统计 P50、P99、P99.9 和最大值，开盘、盘中、收盘竞价分别统计。TCP 与 UDP 分别测量。

## 8. 持久化与部署

- 复用 [国内订单持久化](cn_order_persistence.md) 的 uniform order / trade update，新增 A 股扩展段，历史记录字节不变。
- 成交去重键：交易日、账户、站点、market、`report_index`。两地分仓开启前须核实站点能否从回报中识别。
- 执行主机**尚未指定**。在用户指定前，不在开发机上登录柜台或运行 SDK。产物在本地 `arbmm` 工作树构建，校验 SHA-256 后发布。
- 当前开发机的网卡为 Intel 82599ES / X550T，不支持 `kEFVI`；如在此类网卡上接收，只能使用 `kNormal`。
- 账号、柜台地址、组播通道表放在仓库外。
- 程序化交易报告等合规手续由用户与券商确认，完成前不启用 `--execute`。

## 9. 代码与构建

| 文件（`crates/cn_equity`） | 内容 |
| --- | --- |
| `cpp/emt_l2_bridge.*`、`src/emt/native.rs` | L2 SDK 桥接，含补数接口 |
| `src/emt/feed.rs`、`sequence.rs` | 行情发布、按通道序号检查 |
| `src/emt/local.rs`、`book.rs` | 策略线程内的本地订单簿 |
| `src/emt/normalize.rs` | 原始逐笔和快照换算成沪深统一单位，供订阅方使用 |
| `src/emt/desk.rs`、`account.rs` | `exec-pre-trade` 内的账户：参数加载、就绪判断、账本、T+1、风控 |
| `cpp/emt_trade_bridge.*`、`src/emt/trade_native.rs` | 交易 SDK 桥接：登录、报撤单、回报、ETF 与持仓资金查询 |
| `src/emt/trade.rs`、`etf.rs` | 订单和成交类型、申赎逻辑 |
| `src/emt/sdk.rs`、`msg.rs` | SDK 结构体的逐字节定义、消息头 |
| `src/emt/reconcile.rs` | 启动和恢复后的对账 |
| `src/emt/monitor.rs`、`src/bin/emt_account_monitor.rs` | 账户监控进程 |
| `src/emt/engine.rs`、`engine_config.rs`、`src/bin/emt_engine.rs` | 交易进程：iceoryx2 收发与配置 |
| `src/bin/emt_l2.rs` | 行情进程；默认只校验配置 |
| 主库 `src/strategy/batch_exec_strategy/emt.rs`、`emt/` | 执行：目标、下单规则、申赎 |

```bash
EMT_SDK_DIR=/path/to/emt_api/include cargo test -p cn_equity --features emt-sdk
EMT_SDK_DIR=/path/to/emt_api/include cargo build --release -p cn_equity --features emt-sdk --bin emt-l2
emt-l2 --config PATH                                  # 只校验配置
emt-l2 --config PATH --connect --duration-seconds 60  # 登录、发布行情并输出统计
emt_engine --config PATH                              # 只校验配置
IPC_NAMESPACE=NAME emt_engine --config PATH --connect # 登录并提供查询，不下单
IPC_NAMESPACE=NAME emt_engine --config PATH --execute # 允许报撤单
IPC_NAMESPACE=NAME emt_account_monitor --config PATH --connect
IPC_NAMESPACE=NAME exec-pre-trade --venue cn-equity   # 读取工作目录的 config/emt_exec.toml
```

- 官方库在运行时按配置路径加载。测试使用由官方头文件编译的假库，不加载官方库。
- `emt-l2` 的统计包含各通道缺口数和 `amount_mismatch`。后者比较沪市成交金额与价格×数量，用来判定数量单位是股还是手。
- 交易桥接的 `allow_orders` 默认由调用方显式给出；为假时报单和撤单都被拒绝。只有 `emt_engine --execute` 会启用。
- 回报队列溢出后拒绝后续报单，须重新对账。
- 交易使用独立进程 `emt_engine`，不并入 `trade_engine`：厂商库崩溃不影响加密货币交易，也不改动现有枚举。
- `emt_engine` 默认只校验配置；`--connect` 只读，报单和撤单一律拒绝；`--execute` 允许报撤单。`exec-pre-trade` 没有只读模式：引擎不加 `--execute` 时，它的报单全部被拒绝。

## 10. 实施阶段

| 阶段 | 内容 | 验收 |
| --- | --- | --- |
| 1（已完成） | `crates/cn_equity`、L2 桥接、归一化事件 | 结构体尺寸和偏移静态断言；假库测试 |
| 2（代码已完成，不含补数） | 逐笔发布、本地建簿 | 合成逐笔单测；官方回放数据与快照对比 |
| 3（代码已完成） | 账本、T+1、风控 | 离线单测，含部成、撤单、重复和乱序成交、申赎 |
| 4（代码已完成，待仿真验证） | 交易桥接、账户监控、对账、目标接入、买卖与申赎执行 | 假库测试；仿真环境 TCP 只读，再报撤单 |
| 5 | A 股持久化扩展 | 历史记录可区分申赎 |
| 6 | 生产 L2 与延迟测量 | 指定主机上全天无未恢复缺口 |
| 7 | 实盘最小数量 | 用户逐步授权 |

沪深逐笔可与公司内网二级 feeder 的股票 L2 路（见 [国内期货统一行情](cn_futures_pbs.md)）做事后对比。其字段和覆盖范围待核实。

## 11. 需要向券商确认

- 延迟数字的测量起止点、分位、负载、硬件和协议，能否提供书面指标。
- 每秒报单、撤单上限，查询限频，超限后的处理。
- 组播通道表、是否有 A/B 双路、补数的条数和频率限制、L2 费用。
- 托管机房、网卡和操作系统要求，UDP 交易的开通条件。
- 是否启用两地分仓，回报如何区分站点。
- L2 回放程序和数据包的获取方式。
- 程序化交易报告流程和测试验收要求。
- 第 6 节列出的 ETF 申赎问题，以及申赎权限的开通条件和费用。

## 来源

- [下载页](https://emt.eastmoneysec.com/down)、[C++ SDK](https://zqcdn.eastmoneysec.com.cn/emt/TraderAPI/EMT_API_CPP.zip)、[测试指引](https://emt.eastmoneysec.com/article/article-info/87436563)
- 延迟：[2026-04 财富号](https://caifuhao.eastmoney.com/news/20260428173339086620230)、[2023-12 天天基金网](https://fund.eastmoney.com/a/202312192937466780.html)、[2021-01 界面新闻](https://www.jiemian.com/article/5534552.html)
