# 港股（富途 / 老虎）交易接入设计

最后更新：2026-12-04

状态：**设计稿，未实现，未连接任何券商。** 本文中的券商接口事实已于 2026-12-04 对照官方文档及 SDK 源码核对（见文末来源）；标注"待核实"的条目须在模拟账户上逐项验证后才能进入实现。

用户已确认（2026-12-04）：富途、老虎账户均已开通；策略为**日内交易、非高频**，程序化执行目标即可；第一期只支持**现金账户**；OpenD 与 Exec 同机部署在 `hk_dev`；先做富途，再做老虎。待核实事项见第 11 节。

## 0. 结论与范围

- 形态对齐 CTP：Manager 推送完整的策略目标仓位，单一 Exec 进程持有策略账本、风控和订单状态，始终执行最新目标（与 [cn-exec 常驻目标](cta_cn_futures.md) 语义一致）。**Exec 没有日内、收盘或清仓逻辑**：策略要平仓时，由 Manager 推送零目标；事实与证据经 iceoryx2 异步交给同目录 `persist_manager`，不回 ack。
- **不复用 `cn_futures` 交易核心。** `crates/cn_futures/src/core.rs` 的开平（`Offset::Open/CloseToday/CloseYesterday`）、今昨仓、按手保证金和合约乘数是期货语义，股票没有这些概念。港股另建 `crates/hk_equity`，复用 `cn_futures` 中与市场无关的模块（`poll`、`restart`、`placement`、`deadline`、`persist`）及 `cn_futures_target` 的目标接收与 `Ledger` 归因。
- 交易标的：**香港交易所主板/创业板普通股票与 ETF**，HKD 计价，现金账户，只做多。窝轮、牛熊证、期权、期货、卖空、融资、碎股交易、新股认购不在第一期范围。
- 券商后端：富途（经 FutuOpenD）与老虎（直连 OpenAPI），实现同一个会话接口，每个进程绑定一个券商、一个账户。**第一期先做富途**，老虎随后。
- 延迟与频率：两家都是零售券商 API，往返在数十毫秒量级且有严格限频（第 5 节），因此不采用 CTP 的单核 busy-poll 布局，默认 `poll = { mode = "sleep" }`；单线程、单账本、不在业务循环里阻塞的原则不变。

## 1. 券商协议事实

### 富途 OpenAPI（FutuOpenD）

- 程序不直连富途服务器，必须连接本机运行的官方闭源网关 **FutuOpenD**（提供 Linux 版）。OpenD 以富途账号登录；本系统只作为 OpenD 的 TCP 客户端。
- 线路协议公开：44 字节小端包头 `"FT"` + `nProtoID(u32)` + `nProtoFmtType(u8, 0=protobuf)` + `nProtoVer(u8, 0)` + `nSerialNo(u32, 递增)` + `nBodyLen(u32)` + `arrBodySHA1[20]`（解密后正文的 SHA1，必须正确）+ `arrReserved[8]`，正文为 protobuf。官方明确支持非官方语言自行实现。
- 连接流程：`InitConnect` → 业务请求/推送 → 按 `InitConnect` 返回的间隔发送 `KeepAlive`（协议号 1004）。
- 加密：OpenD 配置 `rsa_private_key` 后，`InitConnect` 用 RSA（1024 位 PKCS#1，100 字节分块加密）传输，之后全部协议用 `InitConnect` 返回的 AES 密钥（ECB，尾部 16 字节记录余数）。官方建议实盘开启，本设计**强制开启**，即使 OpenD 与 Exec 同机。
- proto 文件随 [py-futu-api](https://github.com/FutunnOpen/py-futu-api/tree/master/futu/common/pb) 发布（约 150 个文件）。与 CQG 相同，固定一个版本 vendored 到 `crates/futu/proto/`，记录来源提交和 SHA-256，`prost-build` 编译。
- 下单协议 `Trd_PlaceOrder` = 2202，改单/撤单 `Trd_ModifyOrder` = 2205；支持按账户全部撤单（`forAll=true`），但模拟交易不支持全部撤单。其余协议号（账户列表、解锁、资金、持仓、订单、成交、订单/成交推送、订单费用）以 vendored proto 为准，实现时逐一登记。
- **真实账户下单和改撤单前须先解锁交易**（`unlock_trade`，交易密码）；模拟账户无需解锁。
- 港股订单类型（`OrderType`）：`Normal=1`、`Market=2`、`AbsoluteLimit=5`（仅精确价成交）、`Auction=6` 与 `AuctionLimit=7`（仅开市前竞价和收市竞价有效）、`SpecialLimit=8`（部分成交后剩余由交易所撤销，等价于 FAK）、`SpecialLimit_All=9`（须全部成交否则撤销，等价于 FOK）。**模拟交易只支持 `Normal` 和 `Market`。** 港股市价单只支持当日有效。`Normal` 在港股上的具体撮合语义（是否即"增强限价盘"、可跨几个价位）待核实。
- `TimeInForce`：`DAY`、`GTC`（最长 90 天）、`GTD`；`IOC` 仅适用于加密货币市价单，港股的 FAK/FOK 由 `SpecialLimit*` 订单类型表达。
- 订单状态包含 `FillCancelled=24`（已成交被撤销），必须作为事实冲正处理，不能忽略。
- 行情权限按 **OpenD 登录 IP** 区分：境内 IP 港股证券免费 LV2；**境外 IP（包括香港主机）仅免费 LV1，LV2 须购买"港股 LV2 高级行情"**。订阅额度按资产/交易量分档：100 / 300 / 1000 / 2000（每个"股票 × 订阅类型"占 1 个额度）。

### 老虎 OpenAPI

- 交易与查询为 HTTPS REST：`https://<domain>/gateway`，请求参数按键排序拼接后用开发者 **RSA 私钥（PKCS#1）做 SHA1withRSA 签名**，Base64 编码（来源：官方 SDK `signature_utils.py`）。
- 推送**不是 WebSocket**（SDK README 的 "WebSocket streaming" 说法不准确）：它是 SSL 上的原生 TCP 长连接（SDK 默认 `ssl,<domain>,9883`），每帧为 **varint 长度前缀 + protobuf**（`tigeropen/push/network/transport.py` 的 `encode_frame`/`decode_varint`），连接时用 `tiger_id` 和 RSA 私钥认证，双向心跳默认 10 秒。消息定义见 `tigeropen/push/pb/*.proto`（`SocketCommon`、`Request`/`Response`、`OrderStatusData`、`OrderTransactionData`、`PositionData`、`AssetData`、`QuoteBBOData`、`QuoteDepthData` 等）。旧版 STOMP 推送不实现。与富途一样，将这些 proto 固定版本后 vendored 到 `crates/tiger/proto/`，用 `tokio-rustls` 和 `prost` 原生实现，不嵌入 Python。
- 认证要素：`tiger_id`、账户号、RSA 私钥。不涉及本地网关。
- API 行情权限与 App 行情权限分开购买，港股 API 行情档位待核实。

## 2. 进程与线程

| 组件 | 职责 |
| --- | --- |
| `FutuOpenD`（运维托管） | 富途官方网关，自身登录富途账号。只监听 127.0.0.1，开启 RSA。由环境的 supervisor 管理，不由 Exec 拉起。 |
| `hk-trader --broker futu\|tiger` | 一个账户的 Exec：目标接收、策略账本、风控、订单状态、执行算法、行情消费、券商会话。 |
| `persist_manager` | 同目录独立进程，接收订单/成交/控制事件，写 RocksDB 与 trader log。 |
| `hk-md`（可选） | 独立行情观察工具，与 `ctp-md` 对应；交易所需行情在 `hk-trader` 同进程订阅。 |

`hk-trader` 只有一个业务线程，运行 `cn_futures_target::IoLoop`（current-thread Tokio + `LocalSet`）。券商连接（富途 TCP、老虎 HTTPS 与推送 TCP）都是该 `LocalSet` 上的任务，解码后的事件经有界队列进入业务循环；没有厂商 SDK 线程，也就没有 CTP 那样的 SDK 核。CPU 放置复用 `placement`，只要求业务核 + 后台核两个域。`placement_audit` 照常输出。

## 3. Venue、合约与规则

- 新增 `TradingVenue::HkexStock = 96`，`is_hk_equity()` 判定 96..=103 段（为后续港股期货/期权预留）。venue 表示挂牌所，**券商是部署后端，不进入 venue**，与 CQG "按挂牌所分 venue" 的做法一致。
- 合约键：`HKEX:00700`，五位数字代码，保留前导零；券商侧代码在适配层转换（富途 `HK.00700` / `Qot_Common.Security{market=HK, code}`，老虎 `00700`）。`cn_futures_target` 的 `validate_market` 需放开 `HKEX` 前缀。
- 目标单位为**股数**（`i64`），必须是当时每手股数的整数倍。现有 `Vector = BTreeMap<String, i32>` 是手数；港股按股数传输以避免每手股数变更（拆合股）时目标语义漂移。wire 层新增 `int64` 字段，CN 原字段保持不变。
- 每手股数、停牌、上市状态从券商静态信息读取（富途 `Qot_GetStaticInfo`），启动时及每日开市前刷新；不维护本地每手常量表。读不到或不一致的标的失去新报单权限。
- 价位（tick）：港交所价差表按价格区间分档。优先使用券商提供的价位信息；若券商不提供，则内置港交所价差表并带版本号，启动时用当日实际行情的价格格点抽样校验。**数据来源待核实。**
- 碎股：目标、报单量只允许整手。因送股、合股产生的碎股记为 `odd_lot_residual` 并在 trader log 中打印，不自动交易；第一期不接碎股市场。

## 4. 账本、风控与执行

### 持仓与资金模型

- 持仓：每个标的一个有符号股数（第一期只允许 ≥ 0），可卖数量 = 持仓 − 在途卖单冻结。港股 T+0 可回转、T+2 交收，当日买入的股票可当日卖出；可卖数量以券商持仓查询的"可卖数量"为准，本地冻结只收紧不放宽。
- 资金：现金账户，购买力取券商资金查询返回的值；开仓按报单价 × 股数 + 预估费用预占资金，每 5 秒刷新一次资金快照，只用来收紧预算，完整对账才可恢复额度（与 CTP 相同）。
- 费用：港股费用包括佣金、平台费、印花税、交易征费、交易费、交收费等，各项费率因券商和套餐而异。估算费率放在配置中，**不在代码中写死数值**；事实费用以券商回报为准（富途有订单费用查询，老虎订单回报带佣金字段），取不到时保留未知，不分摊、不虚构。
- 策略归因：直接复用 `cn_futures_target::Ledger`，单位从手换成股；`__unallocated__` 目标恒为 0，人工持仓或公司行动产生的差异进入该行。

### 订单与身份

- 每笔订单在本地登记客户端 ID（稳定 63 位哈希，与 CN 一致），并写入券商备注字段（富途 `remark`；老虎对应字段待核实）。券商订单号返回后与本地订单绑定。
- 下单请求超时或连接中断导致结果未知时，该标的立即阻断新报单，通过订单查询定论后才恢复；**结果未知期间绝不补发。**
- 撤单只按券商订单号撤；退出和重连都不自动撤单，与 CTP 一致。

### 执行算法（第一期）

- 只有 Batch/taker：在盘口对价加上有限的价位偏移，生成可成交限价单，DAY 有效。富途实盘用 `SpecialLimit`（FAK），模拟盘只能用 `Normal`，所以算法要能处理挂单残留后的撤单。老虎用 `LMT`。
- 每个标的同时最多一笔在途订单。挂单残留需要追价时**优先改单而不是撤单重下**：富途的改单计入改撤单额度（30 秒 20 次），不占用更紧的下单额度（30 秒 15 次）。
- 单笔数量的上限由配置控制（按股数或金额）。目标差额大于上限时，按限频预算分批执行，不一次性打穿盘口。
- 不使用市价单、竞价单、止损/触发单和券商算法单。
- 不支持竞价时段（开市前竞价、收市竞价）下单，也不在后续计划中。Exec 只负责执行目标，何时推送目标由 Manager 决定。

### 交易时段

- 港交所时段：开市前竞价 09:00–09:30、上午持续交易 09:30–12:00、下午持续交易 13:00–16:00、收市竞价 16:00 起；半日市只有上午时段。另有台风/黑雨停市和市场波动调节机制（VCM）。
- **以券商的市场状态为准**（富途全局状态中的港股市场状态；老虎 `market_state`），本地交易日历只用于预判和日志。第一期只在持续交易时段报单；状态未知或不是持续交易时一律阻断，不靠人为放开。
- 个股停牌、VCM 冷静期由券商状态或拒单回报识别，识别到后对该标的阻断并在日志中打印。

## 5. 限频

### 官方限制（2026-12-04 核对）

| 券商 | 接口 | 官方限制 | 计数主体 |
| --- | --- | --- | --- |
| 富途 | 下单（含组合下单） | 每 30 秒 15 次，相邻间隔 ≥ 0.02 秒 | 每个 `acc_id` |
| 富途 | 改单/撤单 | 每 30 秒 20 次，相邻间隔 ≥ 0.04 秒 | 每个 `acc_id` |
| 富途 | 查询资金、持仓、未完成订单、当日成交 | 各自每 30 秒 10 次，**仅在 `refresh_cache=true` 时计数**；读 OpenD 缓存不受限 | 每个 `acc_id` |
| 富途 | 行情快照 | 每 30 秒 60 次 | 每个账号 |
| 老虎 | 高频接口：下单、改单、撤单、订单查询等 | 每个接口每 60 秒滚动窗口 120 次 | 每个 **TigerId** |
| 老虎 | 中频接口：持仓、K 线等 | 每个接口每 60 秒 60 次 | 每个 TigerId |
| 老虎 | 低频接口：市场状态、标的列表等 | 每个接口每 60 秒 10 次 | 每个 TigerId |
| 老虎 | 下单 + 改单合计 | 每秒 5 次 | 每个账户，与上面的限制同时生效 |

老虎超限时返回 HTTP 429 / 业务码 5（旧文档为 4），**持续超限可能被自动拉黑**，拉黑后该账号无法调用 API。老虎资金查询属于哪一档待核实，实现时先按中频处理。

### 本地限频器

- **每个限制对应一个独立的闸门**，用滑动窗口记录发送时刻（单调时钟，环形缓冲），同时检查窗口内次数和相邻最小间隔。滑动窗口对服务端的固定窗口和滑动窗口都偏保守，不会超限。一个请求必须通过它涉及的所有闸门（例如老虎下单要同时通过"下单 120 次/分钟"和"账户下单+改单 5 次/秒"）。
- **发送前扣减**：请求一经发出就计入窗口，失败、超时、被拒的请求同样计数（服务端按请求计数）。不依靠服务端报错来发现超限。
- **默认只用官方额度的 80%**，可在配置中调低，不可调到超过官方值（配置校验拒绝）：

| 闸门 | 默认本地额度 |
| --- | --- |
| 富途下单 | 每 30 秒 12 次，间隔 ≥ 50 ms |
| 富途改撤单 | 每 30 秒 16 次，间隔 ≥ 60 ms；其中 4 次只给撤单使用 |
| 富途刷新缓存查询（每类） | 每 30 秒 8 次 |
| 老虎下单 / 改单 / 撤单 / 订单查询（各自） | 每 60 秒 96 次 |
| 老虎账户下单+改单 | 每秒 4 次 |
| 老虎中频查询（各自） | 每 60 秒 48 次 |

- **老虎额度按 TigerId 计算**：同一 TigerId 下的多个账户和多个进程共用这份额度。配置项 `tiger_id_share`（0 < x ≤ 1，默认 1）表示本进程分到的比例；同一 TigerId 部署多个进程时，各进程的比例之和必须 ≤ 1，由部署检查脚本核对。
- **优先级**：撤单 > 减仓卖出 > 买入。同一优先级内，各标的轮流使用额度，避免一个标的的大目标占满预算。额度不足时只延后，不丢弃目标；目标更新后，过期的待发动作直接作废。
- **查询走推送和缓存**：订单和成交以推送为主。富途周期性读取资金、持仓时用 `refresh_cache=false`，不消耗额度；只在启动/重连对账和订单结果未知时使用 `refresh_cache=true`，两轮对账共 8 次刷新查询，在额度内。老虎资金、持仓每 5 秒查一次（12 次/分钟），订单查询只用于对账和定论。
- **服务端仍报超限时**（说明本地计数有偏差）：该闸门冻结一个完整窗口，在 trader log 中打印；同一交易日累计 3 次即阻断该账户全部新报单并告警，人工确认后才恢复，以免老虎账号被拉黑。
- **观察**：观察帧和 trader log 输出各闸门当前占用、排队动作数，以及 `budget_backlog`（按当前额度在剩余交易时段内发不完的动作数），供 Manager 和运维判断额度是否够用。

### 容量估算

富途下单按 12 次/30 秒计，约每小时 1440 笔新单，每个交易日（5.5 小时）约 7900 笔；改单另有 16 次/30 秒。老虎按 4 次/秒计，单账户上限更高，但 TigerId 级的 96 次/分钟（约每小时 5760 笔）通常先触顶。对日内、非高频的程序化执行足够；如果单账户同时跑几十个标的且频繁追价，应先用 `budget_backlog` 评估。

## 6. 启动、对账与恢复

- 默认只校验配置：不读取凭据、不建立连接。`--connect` 只做读操作：连接、获取账户列表、资金、持仓、当日订单和成交，不解锁、不下单。`--execute` 才允许解锁和报撤单。
- 启动和重连时先阻断交易，连续两轮查询（订单、成交、持仓、资金）结果一致且期间没有推送，才发布 `reconciled` 并允许交易（与 CTP 相同的保守收敛检查）。
- 订阅订单和成交推送必须先于第一轮查询，防止漏掉中间的事件。
- **富途模拟账户不支持查询当日成交**（只支持实盘）。模拟盘对账改用订单的累计成交数量；实盘用成交列表。
- 富途：OpenD 断开或 `InitConnect` 失败时，按退避间隔重连；收到明确的认证失败、解锁失败（密码错误）时停止进程，不循环提交密码。OpenD 本身与富途服务器断开时，从其全局状态中识别并阻断交易。
- 老虎：REST 请求无状态，推送连接断开后重连并重新对账；签名或认证错误时停止进程。
- 需要重建会话时，沿用 `cn_futures::restart`：输出 `restart_required`，以退出码 75 冷启动。

## 7. 行情

- 富途：同进程订阅持仓标的和目标标的的报价与摆盘（具体订阅类型的 proto 待登记），占用订阅额度。额度不足时拒绝新增目标标的并报警，不静默降级。
- 行情有效性：订阅存活且会话在持续交易时段才视为有效；盘口长时间不变不代表行情过期。这一点与 CQG 的处理相同。
- 老虎：使用推送中的 `QuoteBBOData`/`QuoteDepthData`；API 行情权限需另行购买。
- 第一期不把港股行情接入 crypto 的 `dat_pbs`/`depth_pub` IPC，也不做历史数据和 CTA 预热，等到出现消费者再做（与 CQG 4b 的处理相同）。

## 8. 持久化与观察

- 复用 [国内订单持久化](cn_order_persistence.md) 的两路 uniform order / trade update 记录，新增 HK 扩展段，用新的扩展标签与 CN 区分。字段包括：券商、券商账户 ID、券商订单号、成交 ID、每手股数、券商回报的事实费用（可空）。crypto 与 CN 记录字节保持不变。
- 持仓观察：复用 `position_ipc`，业务线程定时发布，供 Manager 拉取；Manager 侧读取方式与 cn-01 相同。
- trader log 打印每笔执行结果、拒单、限频退避、碎股残留和阻断原因，不能只写审计。

## 9. 部署

用户于 2026-12-04 指定 **`hk_dev`**（`ssh hk_dev`）作为港股部署与券商连接的主机。仓库只记录 SSH 别名，不保存实际地址或凭据。

- FutuOpenD、`hk-trader`、`persist_manager` 都运行在 `hk_dev` 上。OpenD 只监听 127.0.0.1。
- release 产物在本地 `arbmm` 工作树构建，经 SHA-256 校验后发布到 `hk_dev`，不在远端编译（与 CTP 发布 `sh_dev` 的方式相同）。
- 连接券商（OpenD、富途模拟/实盘、老虎）只在 `hk_dev` 上进行。开发机只编辑、编译和运行针对假网关的离线测试。
- `hk_dev` 为境外 IP，富途港股行情为免费 LV1。Exec 只需要买一卖一来给可成交限价单定价，LV1 足够，不购买 LV2。
- 指定主机不代表已部署。首次部署前，须核对实际 CPU 拓扑，并将 OpenD 登记到 supervisor。

## 10. 实施里程碑

| 阶段 | 内容 | 验收 |
| --- | --- | --- |
| 1 | `crates/futu`：vendored proto、包头编解码、RSA/AES、`InitConnect`/`KeepAlive`；假 OpenD（127.0.0.1）单测 | 离线单测；包头/SHA1/加解密与官方 Python 实现的向量一致 |
| 2 | `crates/hk_equity` 核心：股数账本、整手/价位校验、资金预占、令牌桶、时段状态机、订单状态机（含 `FillCancelled`） | 离线单测 |
| 3 | `hk-trader --broker futu`：对账、推送、`--connect` 只读、`--execute` 报撤单；`TradingVenue::HkexStock`；`cn_futures_target` 放开 `HKEX` 键和 `int64` 股数 | 对假 OpenD 的集成测试；CN/crypto 回归不变 |
| 4 | 持久化 HK 扩展段、`position_ipc`、trader log | `persist_common` 往返测试；CN 历史记录读取字节不变 |
| 5 | 富途**模拟账户**联测（`TrdEnv_Simulate`，只能用 `Normal`/`Market`） | 用户授权的主机上手动验收 |
| 6 | 富途实盘只读 `--connect`，随后用户授权的最小手数实盘订单 | 用户逐步授权 |
| 7 | 老虎后端：REST 签名、protobuf 推送、限频，复用阶段 2–4 | 老虎模拟账户验收 |
| 8（可选） | 港股行情接入 crypto IPC、历史数据 | 出现消费者时再做 |

## 11. 待核实与已确认事项

### 向券商核实

- 富途 `Normal` 订单在港股上的撮合语义和可成交价位范围；`SpecialLimit` 在实盘是否对本账户开放。
- 富途是否提供标的价位表（tick 档位）；`remark` 字段的长度和字符集限制。
- 老虎港股可用的订单类型（限价、FAK 是否支持）、客户端备注字段、API 港股行情权限档位、资金查询的限频档位。
- 两家订单回报里事实费用的完整度。

### 已确认（2026-12-04）

- 富途、老虎账户已开通。
- 策略：日内交易，非高频，程序化执行 Manager 目标。
- 第一期只支持现金账户（只做多，不融资、不卖空）。
- OpenD 与 Exec 同机部署在 **`hk_dev`**（`ssh hk_dev`）。
- 先做富途，再做老虎；限频按第 5 节设计。
- Exec 只是交易执行基础设施：不含日内、收盘、清仓逻辑，不支持竞价时段下单；行情用 LV1。

## 来源

- 富途：[查询资金](https://openapi.futunn.com/futu-api-doc/trade/get-funds.html)、[查询未完成订单](https://openapi.futunn.com/futu-api-doc/trade/get-order-list.html)、[查询持仓](https://openapi.futunn.com/futu-api-doc/trade/get-position-list.html)、[查询当日成交](https://openapi.futunn.com/futu-api-doc/trade/get-order-fill-list.html)、[权限与额度](https://openapi.futunn.com/futu-api-doc/intro/authority.html)、[底层协议](https://openapi.futunn.com/futu-api-doc/ftapi/protocol.html)、[下单](https://openapi.futunn.com/futu-api-doc/trade/place-order.html)、[改单撤单](https://openapi.futunn.com/futu-api-doc/trade/modify-order.html)、[交易枚举](https://openapi.futunn.com/futu-api-doc/trade/trade.html)、[py-futu-api proto](https://github.com/FutunnOpen/py-futu-api/tree/master/futu/common/pb)
- 老虎：[请求频率与限制](https://docs.itigerup.com/docs/ratelimit)、[openapi-python-sdk](https://github.com/tigerfintech/openapi-python-sdk)（`tigeropen/common/util/signature_utils.py`、`tigeropen/tiger_open_config.py`、`tigeropen/push/network/transport.py`、`tigeropen/push/protobuf_push_client.py`、`tigeropen/push/pb/`）
