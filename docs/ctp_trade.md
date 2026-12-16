# CTP 国内期货行情与交易

最后更新：2026-12-15

**运行地点限制：禁止在当前开发机和所有内网机器运行 CTP，包括实盘、仿真、只读、离线 SDK、连接探针及执行 CTP 的测试/基准。** 本机仅可编辑、静态检查、格式化和编译；本页运行、SDK 版本查询及测试命令仅可在用户明确指定并授权的外部主机执行。历史本机测试记录不构成继续运行的授权，完整规则见 [AGENTS.md](../AGENTS.md#ctp-execution-location-restriction)。

**指定部署环境：`ssh sh_dev`。** 用户于 2026-11-13 指定该腾讯云 CVM 承载 CTP 部署及执行验证。仓库仅记录 SSH 别名，不保存实际地址或凭据；release 产物在本地 `arbmm` 工作树构建，经 SHA-256 校验后发布到该主机，不在远端编译。2026-11-16 已部署 `/home/ubuntu/ctp_chuangyuan01`，以同进程 Trader/Md 只读连接创元生产柜台，不确认结算、不报撤单；行情已扩展到上期所 20 个品种、238 个有效期货合约，另保留原有其他交易所 5 个测试订阅。环境、CPU 放置和验证收据见 [运行说明](sh_dev_ctp.md)，主机访问见 [主机清单](mkt_signal_host_access.md)。

`crates/cn_futures` 直接使用上期技术官方 **CTP 6.7.11**，提供 `ctp-trader` 和 `ctp-md`。交易核心、风控、订单状态和持久化与易达共用；SDK 网络线程只投递有界原始事件，业务状态由单一线程维护。不使用第三方 CTP 兼容柜台作为运行时替代。

支持 CFFEX（中金所）、SHFE（上期所）、INE（能源中心）、DCE（大商所）、CZCE（郑商所）、GFEX（广期所）的普通投机期货。执行合约使用 Manager 目标中的交易所和原生月合约，或人工指令中的同一组字段，并由柜台校验。除中金所外，CTP Exec 可通过挂牌原生价差委托执行两条普通期货腿，仓位仍按月合约记账。CTP 期权、套保账本和人工组合指令未开放。

单元测试和合成 SDK 联测不能证明柜台已接受实盘登录或订单。2026-11-11 的历史拒绝连接记录见后文；2026-11-16 在 `sh_dev` 完成创元生产认证、账户对账、费率查询及行情订阅验证，没有提交测试订单。

## 合约与交易所语义

交易 TOML 已删除 `[[symbols]]`。升级时删除整组旧表。Manager 使用 `SHFE:sn2612` 这样的具体合约键。换月时，在仍持仓的旧合约上发送显式零目标，同时写新合约的目标手数。

大商所和广期所投机持仓查询可能同时返回 `SP` 或 `SPC` 汇总行和两条单腿记录。
每次查询结束时，按组合方向累计第一腿、反向累计第二腿，逐合约逐方向与单腿的
`CombPosition` 核对。单腿的 `Position` 已包含参与组合的手数，仓位和成本只取单腿。
缺腿、方向或数量不符时，启动对账失败，后台估值查询则保留上次完整成本。
持仓汇总行只用于核对保证金组合。创元目录查询中，`SPC j2701&jm2701` 出现在组合腿资料中，但没有对应的可交易合约，因此不能据此发单。

郑商所保留三位交割月代码，不自动改写成四位；其他交易所保留原生大小写。合约存在性、活跃状态、到期日、乘数、tick size、限价单最小和最大手数均读取官方 `ReqQryInstrument`。不维护产品乘数常量表，不用 `1` 填补缺失乘数。完整快照遗漏或标记不活跃的合约失去新报单权限；另须实际收到交易所连续交易状态，不能人为放开。

- SHFE / INE 使用独立的平今、平昨指令；通用 `close` 由共享核心按实际今昨仓和 `close_priority` 拆分，逐子单返回结果、预占仓位并跟踪事实成交。
- CFFEX / DCE / CZCE / GFEX 使用通用平仓，不向它们发送上期所式日期指令。今昨仓在各市场账本内分别核算。
- 下单和撤单的 `ExchangeID` 来自意图中的交易所，不再写死 CFFEX；撤单保留原始 FrontID、SessionID、OrderRef 与 OrderSysID。
- 支持限价 GFD、撤单及 FAK/FOK 参数映射。示例配置的风控开关默认关闭，启用 Exec 须打开该开关。柜台能否接受取决于具体交易所、品种及账户，须在相应仿真逐项验证。CTP 市价单仍不开放。
- 普通限价单没有 post-only 保证。maker/taker 角色取决于实际成交，不由有效方式推定。没有自动定价、追价或撤单重挂策略。

## 双腿 ctaker 原生套利单

CTP Exec 的两种 ctaker 策略默认在大商所、上期所、能源中心、郑商所和广期所启用原生套利单。上期所和能源中心的 FAK、FOK 均可直接使用，成交方式由下单策略决定。中金所、`chase` 和易达保持原执行方式。仍须满足 `[risk]` 的 `enable_fak_fok`、交易权限、结算确认和对账要求。

| `[exec]` 的 `algorithm` | 上期所、能源中心组合 | 大商所、郑商所、广期所组合 | 普通单腿 |
| --- | --- | --- | --- |
| `ctaker`（省略时默认） | FAK | FAK | FAK |
| `ctaker_spread_fok` | FOK | FAK | FAK |

只使用已有的 `algorithm` 选择策略。`[exec]` 的 `native_spreads`（默认 `true`）是总开关：设为 `false` 时不登记任何组合合约，所有目标按普通单腿执行，用于柜台或交易所拒绝组合委托时。若用过上一版待发布包的配置，须删除 `dce_spreads`、`shfe_spread_tif` 和 `ine_spread_tif`，配置解析会拒绝未知字段。已有默认 ctaker 配置无需修改。

2026-12-16 夜盘（交易日 20261217）创元首次实盘报出大商所展期组合 `SP v2701&v2705`（买入、第一腿平仓、`IsSwapOrder=1`、FAK），14 次全部被拒：`40035:已撤单报单被拒绝DCE:定单状态检查不合法`。CTP 文档的大商所套利单与互换单示例都只用当日有效（GFD），未说明组合能否附加 FAK；在仿真确认之前，创元设置 `native_spreads = false`。

策略在生成两腿委托时决定成交方式。原生组合委托沿用两腿一致的属性。两腿属性冲突或交易所不支持时，组合在本地拒绝，两个单腿都不发送。柜台拒绝后遵守原有退避。重启查询按柜台回报中的实际属性恢复历史订单。

Manager 仍下发普通月合约的同一批目标。例如持有 5 手 `DCE:j2701` 多仓，新目标为 `DCE:j2701` 0 手、`DCE:j2705` 3 手。若 `SP j2701&j2705` 可交易，先卖出 3 手价差，第一腿卖平、第二腿买开。回报确认成交 3 手后，剩下 2 手旧仓按普通 ctaker 处理。省略仍有仓位的旧月时，其目标按已有规则视为零。

- **配对条件** 只采用同一交易所 `ReqQryInstrument` 中有效的挂牌组合，再按两条月合约查询 `ReqQryCombLeg`，校验腿序、方向和 1∶1 比例。候选中优先跨期，同类按原生代码排序。只配对账户净缺口方向相反的两腿。无挂牌组合、腿资料不匹配或手数低于组合下限时沿用普通单腿执行。
- **行情和风险** 已匹配的两腿须有同一目标版本、行情连接和交易日内的有效最新报价，且均处于连续交易、无未决委托并已过重试间隔。等待另一腿就绪期间不拆单。数量取两腿可执行手数和组合限量的最小值，每腿单独预占可平仓位或开仓资金。任何一腿失败都不向柜台报单。
- **原生报单** 以第一腿方向提交一次 `ReqOrderInsert`。限价为第一腿 ctaker 限价减第二腿限价，按组合 tick 买入向下、卖出向上取整，允许零或负价差。各腿成交价以柜台回报为准。
- **上期所、能源中心** 逐腿填写 `CombOffsetFlag` 与投机 `CombHedgeFlag`，`IsSwapOrder=0`。每腿独立选择开仓、平今或平昨。按 `close_priority` 分配今昨仓。FAK 用 `IOC + AV`，最小成交量为 1，单次只报两腿首个可用日期的共同手数，成交核对后重新计算余量。FOK 用 `IOC + CV`，最小成交量为本笔报单手数。若本笔需要跨今昨仓拆单，两腿均不发送并记录风控拒绝。FOK 约束每笔原生委托，整批目标仍受盘口和每笔限量约束。若 FOK 终态出现部分成交，停止放行并核对。
- **大商所、郑商所、广期所** 写入第一腿开平和投机标志，一开一平时设 `IsSwapOrder=1`，双开或双平时设为 `0`。报单回报和委托查询均按该标志还原第二腿开平，若柜台同时返回第二腿标志则核对一致性。
- **回报与恢复** 父委托共用一个 `OrderRef` 和 `OrderSysID`，第二腿在内部会话键追加 `:L2`。只用各腿事实成交更新仓位、策略归属和费用估算。部分成交撤余须等两腿成交数量都与父单一致才释放配对。结果未知时查询父单并同时处理两腿，拒单后遵守重试退避。重启后即使切换下单策略，仍按查询回报恢复原有组合的两腿。未对平的回报会阻断交易并保留证据。

### 各交易所原生价差指令核对

2026-12-15 创元 CTP 只读查询返回以下 2,206 条在交易状态的组合。数量是当次目录快照。程序只处理两腿均符合现有普通月合约规则、通过逐腿校验的组合，未硬编码品种或月份。其中大商所 81 条组合含 `l2701F` 这类带大写 `F` 后缀的腿，超出当前普通月合约范围，程序会跳过。柜台挂牌和离线测试均不能证明账户可下单，组合 FAK、FOK 的受理和实际成交回报仍需仿真验证。

| 交易所 | 当次挂牌数量 | 原生代码示例 |
| --- | --- | --- |
| 上期所 | SP 122，SPC 4 | `SP cu2702&cu2703`、`SPC hc2701&rb2701` |
| 能源中心 | SP 38 | `SP sc2702&sc2703` |
| 大商所 | SP 736，SPC 82 | `SP j2701&j2705`、`SPC a2701&m2701` |
| 郑商所 | SPD 1,128，IPS 66 | `SPD TA701&TA705`、`IPS TA705&PF705` |
| 广期所 | SP 30 | `SP si2701&si2703` |

| 市场 | 文档依据与可用范围 | 对双腿 ctaker 的影响 |
| --- | --- | --- |
| 大商所 DCE | [CTP 6.7.11 大商所特殊指令](https://ctpdoc.jedore.top/6.7.11/QTYWGZ/GJYSTSZL/#12)列出互换单与套利单。[大商所套利交易问答](http://www.dce.com.cn/dce/content/2014/cjwt00/1500377.html)涉及跨期展期。创元只读目录曾列出焦炭跨期 `SP j2701&j2705`、黄大豆一号与豆粕跨品种 `SPC a2701&m2701`。 | [ReqOrderInsert](https://ctpdoc.jedore.top/6.7.11/JYJK/CTHOSTFTDCTRADERAPI/REQORDERINSERT/#2) 规定互换单标志填 1。CTP 示例使用当日有效，不能据此确认创元支持组合 FAK。 |
| 上期所 SHFE、上期能源 INE | [交易指令问答原文](https://www.shfe.com.cn/services/trading/tas/202606/W020261127562302729301.docx)、[上期所交易管理办法第三十二条](https://www.shfe.com.cn/regulation/exchangerules/otherrules/202609/t20260914_833388.html)及[能源中心交易细则第十五条](https://www.shfe.com.cn/regulation/ineregulation/businessmethods/trade/202609/t20260914_833389.html)明确允许套利指令附加 FAK、FOK。 | 连续竞价，允许负价差、独立选择两腿开平和一开一平。支持按腿处理平今、平昨。 |
| 郑商所 CZCE | [CTP 特殊指令示例](https://ctpdoc.jedore.top/6.7.11/QTYWGZ/GJYSTSZL/#14)列有 PTA 跨期 `SPD TA109&TA110` 及互换单。 | 月份为三位。[ReqQryCombLeg](https://ctpdoc.jedore.top/6.7.11/JYJK/CTHOSTFTDCTRADERAPI/REQQRYCOMBLEG/) 对郑商所的查询有专门说明。本次创元按腿查询 `TA705` 有返回，运行时仍须验证两腿。 |
| 广期所 GFEX | [跨期套利交易指令使用说明](http://www.gfex.com.cn/gfex/ywlcyzl/202212/a1d729767aa8418a9b611a4a7d57cab0.shtml)以工业硅 `SP si2308&si2309` 演示双开、双平和四种展期方向。 | 挂牌组合、最大手数和 tick 见[套利合约明细](http://www.gfex.com.cn/gfex/tlhymx/ywcs.shtml)。[交易管理办法](http://www.gfex.com.cn/gfex/ywbf/202206/6314a140640140cb801493d0981817f4.shtml)第四十五条列明市价和限价指令的附加属性，尚未确认组合 FAK。 |
| 中金所 CFFEX | [交易细则](http://www.cffex.com.cn/cn/ssxz/20200301/43077.html)和[CTP 示例](https://ctpdoc.jedore.top/6.7.11/QTYWGZ/GJYSTSZL/#13)未确认可直接报入同类挂牌价差合约。 | 示例中的套利投保属性不能证明两个合约会同时成交。 |

上期所《交易指令问答》列出的挂牌月份分组如下。首 5 行指交易所按到期顺序排列的前 5 个月份合约，不能自行跳过中间月份凑足 5 个。

- **首 5 行互相组合**，覆盖铜、铝、锌、铅、镍、锡、氧化铝、铸造铝合金、螺纹钢、热轧卷板、不锈钢、天然橡胶、丁二烯橡胶、石油沥青、纸浆、胶版印刷纸、国际铜、20 号胶、集运指数（欧线）。
- **首 5 个偶数月互相组合**，覆盖黄金、白银。
- **第 2 至第 6 行互相组合**，覆盖原油、燃料油、低硫燃料油。该组在近月合约交割月前两个月的最后一个交易日到期，前两组在交割月前一个月的最后一个交易日到期。
- **跨品种**，热轧卷板与螺纹钢按同月配对。线材不在问答所列范围内。

## 账户、手续费与保证金

`ReqQryTradingAccount` 的 **44 个数值字段**全部进入当前账户快照，包括权益 `balance`、可用资金 `available`、占用/冻结保证金、冻结资金、手续费及冻结手续费、持仓/平仓盈亏、出入金、可取资金、交割保证金、特殊产品字段和期权市值。`state` 同时返回 `account`、`settlement_confirmed` 和交易核心状态；尚未查询或已断线时账户快照不可用。账户更新每 5 秒查询一次，交易核心仅据此收紧已有资金预算，只有完整对账可恢复额度。

合约元数据包含 `contract_multiple`、`expiry_date`、`price_tick`、数量约束及有效状态。启动只拉取柜台的合约目录和账户事实。收到需要执行的目标或人工报单指令后，逐合约查询：

1. `ReqQryInstrumentCommissionRate`：开仓、平仓、平今分别保留按金额与按手费率，两项相加。
2. `ReqQryInstrumentMarginRate`：保留多头与空头按金额/按手参数。
3. 若 `IsRelative=true`，另查 `ReqQryExchangeMarginRate`，将经纪商加收部分与交易所基础参数相加，得到绝对投资者保证金率。缺少基础参数不能当作已知保证金率。

费率响应按请求 ID、交易所、合约和投资者范围核对。柜台若以产品代码返回费率，只接受已查询到的该合约 `ProductID`，不按字符串猜产品。空结果、重复歧义、错误或不匹配均不能放开交易。查询间隔至少 1 秒。登录和对账时完整查询合约目录；盘中后台每 30 分钟刷新一次（全量约 2.9 万条回报，不再每分钟冲刷回调队列）。失效或规则变化的合约即时撤下旧规则，仍使用的合约按请求间隔补查费率。成功的目录回报只更新内存规则，不写审计。目标接收方在准备期间返回待就绪原因，Manager gRPC 订阅端在租约有效期内重试。

估算费用为 `手数 × (价格 × 合约乘数 × 按金额费率 + 按手费用)`；保证金按多空各自参数使用相同金额/手数结构计算。`CommissionRate::estimate` 与 `MarginRate::estimate` 提供显式估算方法；未区分日期的通用 `close` 按普通平仓与平今两者较高费用估算，只有明确的日期指令才使用对应费率。开仓按报单价、柜台投资者保证金率和开仓费率预占资金，仍受账户最低剩余资金、单笔手数和仓位上限限制。

**费率估算不是柜台已收的逐笔费用。** CTP 成交回报没有独立逐笔手续费字段，事实成交的费用保留未知；不能把账户累计手续费分摊或虚构成某一笔成交的事实费用。

## 只读查询、结算确认与恢复

默认只校验配置，不读取凭据、不创建 SDK 对象、不连接网络。`--connect` 认证、登录并查询结算确认状态、合约目录、资金、委托、成交和持仓，默认不确认结算，不下单、不撤单。只有显式 `--confirm-settlement` 或配置 `confirm_settlement=true` 才允许调用结算确认。`--execute` 另行允许人工下单/撤单指令；当日结算未确认时即使带此开关，新交易仍被阻断。

启动及重连保留交易阻断，重新认证和登录，并要求两轮无并发委托/成交回报且内容一致的委托、成交、持仓查询。原生查询间没有原子快照屏障，这只是保守收敛检查。SHFE/INE 按 PositionDate 合并今昨仓；其他交易所使用 Position 与 TodayPosition，不误用开盘时的 YdPosition 代替剩余昨仓。

SDK 注册主/备用前置并负责传输重连，每次重新连接仍重新认证、登录和对账。传输或控制响应超时需要重建对象时，运行时经与易达共用的 `cn_futures::restart` 输出 `restart_required`、阻断交易并以状态码 75 退出，由环境 drop-in `10-cold-restart.conf` 冷启动（见[易达冷启动](yida_trade.md#冷启动)）；业务循环不执行 Release/Init。退出前记录所有已交付的交易尾部事件。明确的认证/登录错误、歧义事件及审计故障同样停止运行，不循环提交密码。退出、重连均不自动撤销交易所挂单。

回报队列和审计故障显式阻断；未知订单、非数字交易所身份、强制平仓等事实先保留原始证据，再对账，不杜撰策略归属。订单、成交和原始审计统一进入嵌入式 RocksDB，可按需导出 JSONL。存储、掉电与恢复边界见 [国内订单持久化](cn_order_persistence.md)。

## 持续行情服务

`ctp-md` 使用官方 MdApi，不创建 TraderApi。它连接配置中的多个前置，登录后订阅显式合约，并持续向 stdout 与私有 journal 输出同一套 JSON 行消息；`tick` 中包含五档买卖价量、最新价、成交量/额、持仓量、涨跌停价、柜台交易日/业务日期/更新时间及本机微秒接收时间。行情权限只有一档时其余档位按原始可用值保留，不补造五档。CTP 无效浮点哨兵转换成 `null`。

断线立即清除登录和订阅完成状态，输出 `gap=true`。重连必须重新登录并重新订阅全部配置合约，`connection_generation` 随会话增加。连接、登录或订阅长时间未完成时重建 SDK 并退避重试；已经完成订阅的连接不会因休市无 tick 就被判定掉线。明确的错误密码响应停止进程，不循环提交密码。

原生回调只投递固定结构体到有界队列，后台线程写 journal 和 stdout；队列溢出或输出失败会显式结束不完整流。SIGINT/SIGTERM 或指定运行时长结束后释放 SDK 并排空输出。带 `--duration-seconds` 的测试若结束时未完成登录和订阅，返回失败。收到行情回调也不一定表示实时更新，需检查原始日期时间与本机接收时间。

行情服务不包含自动交易策略，也未添加现有加密市场行情 IPC 的兼容层。库中的 `market_data::Tick` 为同进程消费者提供原生行情契约；进程消费者可读取 stdout 的 JSON 行。

## CPU、NUMA 与热路径

行情驱动交易采用[固定四核布局](ctp_layout.md)：行情消费、策略、风控、OMS 和报撤单调用共用一个业务核，Trader/Md SDK 各一核，后台 I/O 一核。两个配置的业务核、后台核和 NUMA 节点相同，SDK 核不同；合并检查四个域不共享 SMT 物理核。配置字段 `sdk_cpus` 和 `background_cpus` 均只允许一个 CPU。仍强制 `MPOL_BIND | MPOL_F_STATIC_NODES`，失败退出，不放宽策略。

CTP 是单线程业务循环，与 crypto pre_trade 的 fast-poll 一样提供两种部署：`poll = { mode = "busy", spin = 2048 }`（默认）用于独占隔离核，空闲先自旋 `spin` 轮、再 `sched_yield` 一次，从不休眠；`poll = { mode = "sleep", idle_us = 64000 }` 用于共享主机：整轮无工作时挂起在交易回报与行情的 SDK 回调队列上，回调一到立即唤醒（不消费，循环照常排空），否则最多等 `idle_us`（1–100000 µs）。因此行情、回报、成交不受 `idle_us` 影响；它只约束不能唤醒循环的输入：Manager gRPC 目标、stdin 命令和超时检查。实现与易达共用 `poll::Idle`，busy 模式不构造等待集合。旧的 `idle_sleep_us` 会被拒绝。`sync_before_send` 与交易端 `reconnect_backoff_ms` 已移除。持久化由同目录的独立 `persist_manager` 进程完成（与 crypto 对齐，异步推送、不回 ack，见[持久化说明](cn_order_persistence.md)）；完整对账后即发布 `reconciled` 并可交易，不等待落盘。

高频回报仍使用 328 字节紧凑事件，928 字节控制响应池化，后台审计持有槽引用至序列化结束；尺寸为编译期结果。报撤单复用不可变模板，避免逐笔构造固定字段字符串。请求 ID 使用每页 1024 项直接索引，`preallocated_requests` 默认 16384，只是初始容量提示，仍保留迟到响应和跨会话歧义检查。

行情接口提供固定 `TickRecord`，同进程策略直接消费它，不经过 stdout JSON。独立 `ctp-md` 的后台输出保留为观测工具，不构成自动交易的数据交接。默认 `NoStrategy` 不产生订单，显式配置 exec 时按 Manager 目标执行。应用业务循环不等待队列、磁盘或消费者；厂商 SDK 同步调用内部是否阻塞尚未实测，启动/关闭仍有生命周期 I/O。详见布局文档的边界说明。

## SDK 与本地构建

SDK 必须在仓库外，头文件和动态库均使用匹配的 Linux x86-64 官方 6.7.11 版本：

```text
ThostFtdcTraderApi.h
ThostFtdcMdApi.h
ThostFtdcUserApiStruct.h
ThostFtdcUserApiDataType.h
libthosttraderapi_se.so
libthostmduserapi_se.so
```

运行时动态加载配置中的库，并拒绝不匹配的版本。`production_mode` 是 SDK 工厂的生产/测评选项，应与提供方要求一致。

```bash
CTP_SDK_DIR=/absolute/path/to/ctp/6.7.11 \
  cargo build --release -p cn_futures --features ctp-sdk --bin ctp-trader --bin ctp-md
cargo build --release -p persist_manager --features embedded --bin cn_order_export

# 以下即使不连接网络，也仅限用户指定并授权的外部主机
target/release/ctp-trader --config config/ctp_trade.example.toml --check-config
target/release/ctp-md --config config/ctp_market_data.example.toml
target/release/ctp-md --sdk-version /absolute/path/libthostmduserapi_se.so
```

历史验证使用 [vnpy_ctp 固定提交所附官方 SDK](https://github.com/vnpy/vnpy_ctp/tree/1be9bfb5292208e5c258cc769c90be4abe83f9a9/vnpy_ctp/api)，没有使用其 Python 运行时。交易库 SHA-256 为 `ad4da95953ea5d0f4ed28ac746462ddba1f3434d0df1727919ae0d97591b4085`；行情库为 `9c6d321f3d880e1c91ec225cc46950f8aa1502f43fc9f41d1d92f10ee04d190a`。历史离线版本查询记录为 `v6.7.11_20250617 16:22:00.10369`；本轮没有加载 SDK 或重做版本查询。

## 配置与命令

无凭据示例为 `config/ctp_trade.example.toml` 与 `config/ctp_market_data.example.toml`。交易示例的 `front`/`fallback_fronts`、行情示例的 `fronts` 均是本地占位地址，运行前须复制到私有目录填写。合并运行可按目标自动订阅，行情 TOML 的显式订阅或 Market Replay 主力订阅用于基础观察。独立 `ctp-md` 需要显式订阅。Md 与 Trader 使用独立的 flow；合并到同一进程时也不共享 SDK 状态目录。独立行情工具写自己的 journal，合并模式的控制状态和交易证据经 `PersistChannel` 写入独立 `persist_manager`，tick 直接交给策略接口。

交易凭据从配置指定的 `CTP_USER_ID`、`CTP_PASSWORD`、`CTP_APP_ID`、`CTP_AUTH_CODE` 读取；InvestorID 不同时使用 `investor_id_env`。MdApi 只使用账号密码及 BrokerID，没有交易端的 `ReqAuthenticate`，不能用行情登录证明交易端 AppID/AuthCode 授权有效。

```bash
# 使用私有配置指定的柜台，只读查询交易端资料
target/release/ctp-trader --config /absolute/private/trade.toml --connect

# 同一显式行情目标：登录、订阅并持续输出行情；20 秒未就绪会失败
target/release/ctp-md --config /absolute/private/md.toml --connect --duration-seconds 20
```

`ctp-trader --config /absolute/private/trade.toml --market-data-config /absolute/private/md.toml --connect` 在同进程启用行情接入，默认 `NoStrategy`，不会自动下单；完整布局和库策略接口见 [ctp_layout.md](ctp_layout.md)。

交易 stdin 接收单行 JSON。`state` 返回完整账户及已加载的报单规则；`reconcile` 重新获取目录与账户对账；`shutdown` 退出而不撤单。仅交易模式在 EOF 时退出；合并行情模式在 EOF 后继续运行，可用 `shutdown` 或 SIGINT/SIGTERM 正常停止。

`query_rates` 为 1–64 个不重复的活跃期货（`交易所:合约`）排队查询本账户手续费和保证金，`--read-only` 下也可用，不下单、不撤单。立即回复 `rates_requested`；查询按 CTP 流控逐个完成，结果出现在之后 `state` 的报单规则中。合约不在当日目录时整条拒绝。环境内 `scripts/ctp_query_rates.py 交易所:合约 …` 经私有 FIFO 向运行中的 trader 发送该命令，从 `logs/trader.log` 读取结果，把 `cn-reference import-account-rates` 可导入的回执写到 `data/rate_queries/`，不需要停机。易达拒绝该命令。

```json
{"op":"state"}
{"op":"reconcile"}
{"op":"query_rates","contracts":["SHFE:hc2705","CZCE:SA701"]}
{"op":"shutdown"}
```

在已获授权的测试柜台，开启 `--execute` 后可显式提交。某合约首次触发费率查询或新行情订阅时，收到待就绪响应后可重试同一指令。

```json
{"op":"submit","intent":{"venue":"SHFE","symbol":"rb2701","side":"buy","offset":"open","lots":1,"price_ticks":3500,"time_in_force":"day"}}
{"op":"cancel","key":{"session":"ctp:7:11","order_ref":"101"}}
```

合约、档位及订单身份仅为示例，实际限价等于 `price_ticks × PriceTick`，撤单必须使用真实回传的完整 key。逐子单回执中的 `submitted_locally` 只表示 SDK 同步接收，不表示柜台接受或已成交。

## 创元生产资料与首次连接记录

完整资料位于本机仓库外：

- `~/.config/mkt_signal/chuangyuan_ctp/access.md`：生产通知、线路、端口及私有接入资料。
- `~/.config/mkt_signal/chuangyuan_ctp/env.sh`：凭据与接入变量，文件权限 `600`；目录权限 `700`。

密码沿用会话中先前提供的值，尚未核对是否为最新短信密码。实际账号、密码和授权码不复制到仓库文档、示例或提交中。`source env.sh` 只导出变量，不连接柜台；地址、BrokerID 等仍须填写到对应私有 TOML，不会自动覆盖程序配置。

2026-11-11 北京时间 17:16–17:17，本机逐一测试 8 个行情入口及 8 个交易入口，TCP 全部返回 `ECONNREFUSED`；官方 MdApi 对两组端口各取一个代表入口，等待 15 秒均无 `OnFrontConnected`，没有提交登录、订阅、结算确认或订单请求。此时为收盘后时段，但不能据此确定拒绝原因。完整结果位于私有 `probes/20261111T091644Z/summary.json`。

最初的短时探针 `scripts/ctp_md_probe.cpp` 仍可用于独立排查；它在断线时退出，不承担持续行情服务的重连职责。持续运行使用 `ctp-md`。

## 验证命令（仅限获准的外部主机）

合成 SDK smoke 脚本需要 Python 3.11 或更新版本。独立 placement 文件只含 `numa_node`、`business_cpu`、`sdk_cpus`、`background_cpus` 四个顶层字段，不加 `[placement]` 表头。被忽略的官方 SDK 构造/释放用例同样需要通过 `CTP_TEST_PLACEMENT_CONFIG` 指向该文件，并通过 `CTP_TEST_SDK_LIBRARY` 指向官方库。

```bash
CTP_SDK_DIR=/absolute/ctp \
  cargo test -p cn_futures --features ctp-sdk
cargo test -p persist_common
cargo test -p persist_manager --features embedded --lib cn_futures

# 合成行情 SDK：独立 ctp-md 的五档、断线 gap 与重新登录/订阅
python3 crates/cn_futures/tests/ctp_md_bridge_smoke.py \
  --sdk-dir /absolute/ctp --binary target/release/ctp-md \
  --placement-config /absolute/private/ctp_placement.toml
```

行情联测覆盖五档、断线 gap、重新登录/订阅和错误密码只尝试一次。原交易桥接联测脚本已删除（依赖已移除的进程内审计与 JSON 存储），交易路径以 `cn_futures` 单元测试为准。这些合成 SDK 不发起网络连接，不能代替真实柜台仿真或实盘验证。


### 扩展实现后的只读复测

2026-11-11 北京时间 18:12（UTC 10:12），使用新构建的 `ctp-trader` 和 `ctp-md`，覆盖六交易所合约样本，配置 `confirm_settlement=false` 且未开启 `--execute`。行情运行 20 秒，交易查询运行约 30 秒后正常退出。

16 个 TCP 入口仍全部拒绝连接。行情进程进行了带退避的重建尝试，最终因限时内未就绪返回失败；交易进程同样记录超时重连，未完成认证、登录或账户对账，账户快照为空。行情回调为 0。没有结算确认、下单或撤单；这次不能验证实盘账户、费用或订阅权限。

完整报告位于私有 `probes/20261111T101205Z/summary.json`。官方 SDK 已持久保存至本机 `~/.local/share/ctp/6.7.11/`；该记录当时未部署远程服务。后续部署见 [sh_dev 创元 CTP](sh_dev_ctp.md)，旧私有配置包含已废弃字段，不应原样启动。
