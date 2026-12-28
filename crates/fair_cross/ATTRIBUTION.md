# 报单与撤单依据

**复盘单位是一笔订单的一次决策。** 先按 `run + order` 看完整生命周期，再看每个 `decision` 当时可见的输入、阈值与后果。可以将三类问题分开回答。

| 想知道什么 | 应看的证据 | 可作出的判断 |
|---|---|---|
| 为什么报 | 首次报单、实际检查、同侧候选价、分侧 FairPrice、各因子贡献 | 当时哪条门槛通过，去掉某一组贡献会不会失去报价资格 |
| 为什么撤 | 当前生效版本、上次通过、这次复核、主因及全部原因 | 是定价变化、一档移动、对冲条件变化、成交状态变化，还是风险停开 |
| 结果如何 | 交易回报、确认版本、撤单在途、成交明细、对冲配对 | 已经成交并配平的金额可核对。未成交挂单的机会成本需独立回放 |

```mermaid
flowchart LR
    F[Binance micro_trend 与 cross_section] --> B[100 ms FairPrice]
    B --> P[共同 FairPrice]
    G0[Bitget / Gate / Bybit 去 Basis] --> P
    P --> V[分所 Basis]
    S[Spot 去基差残差] --> P
    U[美股截面相对同名模型的增量] --> W
    B --> W
    V --> D[分所分侧 decision_fair]
    W --> D
    D --> G[穿价 · 本所余量 · 对冲余量]
    L[本所和 Binance 一档] --> G
    G --> I[报单 · 保留 · 改单 · 撤单]
    R[演练的回报与风险状态] --> I
    I --> K[决策键与快照]
    L --> Q[纯 L1 队前量诊断]
    Q -.只记录.-> K
    K --> T[逐单复盘]
    R --> T
    H[独立成交价、数量与费用] --> P[按成交配对]
    T --> P
```

[带原始定价的 XAU 订单](../../../../tradfi_signal_research/research/fair-cross-pricing/order-control/linked/index.html#order-1) · [三所合成账户演练](../../../../tradfi_signal_research/research/fair-cross-pricing/order-control/account/index.html#order-3) · [留原价与撤回的逐笔对照](../../../../tradfi_signal_research/research/fair-cross-pricing/order-control/index.html)

[直接打开 AAPL 订单 464](../../../../tradfi_signal_research/research/fair-cross-pricing/attribution/market/index.html#order-464) 可以查看初报、第一次改价和最终撤单。此次撤单时，按新买一复核时对冲余量为 0.3990 bp，原挂价仍有 1.3005 bp。默认按最新一档复核。离线对照保留了原价，1,390 ms 后定价失效，无法从这段行情推断该订单能否成交。

## 从一笔订单开始

例子取 2026-09-30 XAU 的 Bitget 买单，行情来自历史切片，订单回报与费用为人工构造。选取三帧说明机制，不能将它当连续回测。

| 读数 | 初报 | 最后一次通过 | 撤单复核 |
|---|---:|---:|---:|
| Binance 行情序号 | 398100 | 398225 | 398241 |
| 分所 FairPrice | 4191.750720 | 4191.745981 | 4191.754561 |
| 本所 bid | 4191.64 | 4191.64 | 4191.90 |
| 本所 ask | 4191.65 | 4191.65 | 4191.91 |
| Binance 对冲 ask | 4191.54 | 4191.54 | 4191.54 |
| 穿价 bp | +0.2403 | +0.2290 | −0.3708 |
| 本所费后余量 bp | +0.7641 | +0.7528 | +0.1530 |
| 对冲余量 bp | +0.7614 | +0.7614 | +0.1412 |

**为什么报。** 当时 FairPrice 高于 ask，买一的本所余量和 Binance 被动卖出余量都高于 0.4 bp，触发 `entry_edge`。

**为什么撤。** FairPrice 略涨，但本所 ask 涨得更多，穿价条件失效。按最新 bid 重新参与的两道余量也降到阈值以下。主因是 `fair_reversed`，同时命中 `local_edge` 和 `hedge_edge`。这一帧看不出三者在帧内的先后。

**如何归因。** 原挂价仍为 4191.64。用它单独重算余量可以判断是否只需放弃追价。这笔即使用原价也不再满足穿价条件。构造撤单在途成交 2 份后，收益归给生效的报单决策，另保留撤单决策号。撤单没有独立收益。

## 报单与撤单的数学口径

记买方向为正一、卖方向为负一。用 \(s\) 表示方向，\(F\) 为该方向的参考价，\(p\) 为最新同侧一档，\(o\) 为本所对侧一档，\(h\) 为 Binance 用作反向 Maker 的报价，\(c\) 为本所 Maker 费率，另一腿为 \(c_B\)，单位 bp。下文旧例两腿均用 −0.5 bp 和 0.4 bp 的缓冲。常驻策略可读取逐合约费率，分别记录 `maker_bp` 与 `hedge_maker_bp`。

**穿价** 要求 FairPrice 严格越过对侧一档。实现另留八倍浮点精度的相对容差。

$$
C = 10^4 s \frac{F-o}{F}
$$

例如初报的 FairPrice 比 ask 高约 0.10072，穿价约 0.2403 bp。

**本所余量** 衡量以当前一档提供流动性后，相对参考价还有多少优势。

$$
L = 10^4 s \frac{F-p}{F}-c
$$

例如初报价格优势约 0.2641 bp，加上 0.5 bp 的演练返佣得到 0.7641 bp。

**对冲余量** 按两腿被动成交价格扣两次 Maker 费用。它只表示报价条件，未承诺对冲成交。

$$
H = 10^4 s \frac{h-p}{p}-c-c_B\frac{h}{p}
$$

例如买入 4191.64 后按 4191.54 卖出，裸价差为负，加入两腿演练返佣后约为 0.7614 bp。更改费率可能直接改变报单资格。

| 决策 | 实际参与判断的条件 |
|---|---|
| 主动首腿 | `taker_first` 保存真实可吃价差、还原 Basis 后价差、IOC 门槛与费用 |
| 提前预挂 | `early_maker` 关联父单，记录队前量、成交消耗、足量概率与收益误差。`parent_changed` 记录预挂撤回 |
| 存续订单 | `peer_cancel`、`maker_value` 和 `joint_fill` 区分截面逆向、条件损耗与双成压力。查 `Intent.signals` 复算 |
| 首腿 Maker | 穿价、两项费后余量、[库存和资金费门槛](PAIR.md)、双腿风控共同通过。限时运行同时一组 |
| 复核首腿 | 最新一档、信号数量与状态均通过则保留，价格变化时申请改价。部分成交撤余量，合规的小额尾量可继续在原档排队 |
| 被动对冲 Maker | 已确认净量扣除在途反向量，只在 Binance RX 复核本所余量和状态 |
| 保护 IOC | 方向恶化、回吐、失去队列后的配对优势走 RX。紧急减险限已持仓所 ReduceOnly，单独归因 |
| 行情失效 | 行情缺口、过期或参考价不可用单独记 `invalidate`，只读探针在下一次报价复核记录，不能当作成功撤单 |

`price_checks` 记录角色使用的价格检查位。`test.failed` 记录实际价格判定，`test.hedge_bp` 保留即时跨所余量，`key.reasons` 才是本次真实决策的原因。例子中被动对冲只用本所余量，不能把未参与的穿价条件解释为撤单原因。演练中的 `risk_stop` 来自显式 Protect 事件，尚无真实账户 UniMMR 输入。

### 实单如何从原因追到盈亏

[配对账本与页面](SERVERS.md)将每条 `from_key` 和 `intent.key` 对齐。初报决策号 `opened_by` 串联改撤和成交，库存事件的 `decision` 指向可归属的生效版本。每条 `intent.pair` 留下三所仓位、容量、已占用格数、使用率、资金成本、最低边际和信号允许量。`risk_stop` 是控制位。盘口超过有效期、风控允许量下降和信号允许量低于挂单余量分别看 `limit`、`lots` 和 `signal_cap`，不把撤单控制位一概解释为账户接近强平。

`intent.pair.open_lock` 保存 `unimmr`、`no_margin` 和 `unknown` 三个原因。每个整数按位表示来源，1 为 Bitget、2 为 Gate、4 为 Binance RX，多所取按位并集。例如 `unimmr=2` 且 `no_margin=1` 表示 Gate 覆盖率触发禁开、Bitget 无可用保证金。`risk` 事件记录原生比率、时间、触发线、恢复线及硬风险标记。面板的 `risk_detail` 标明实际撤回原因，信号允许量为零可能由风控引起。对冲是否转 IOC 另查 `hedge_review.trigger`。

`intent.pair.spread` 给出 `slow_bp`、`deviation_bp`、`width_bp`、`regime` 和五日表的 `selected`。`intraday` 标识冷启动窗口。`intent.pair.round_trip` 分解建对现金、反向两种 RX 成本、资金费预留、全组余量和深度。`clears` 表示两种情景均过线，`applied` 表示此次以整组检查替代单笔 `hedge_edge`。`round_trip_checked`、`round_trip_extra`、`round_trip_passed` 分别统计可估值、仅因整组具备追加资格和启用替代检查的候选次数。重复报价可多次命中，后续仍可能被风控或等待建议挡住。实际成功报单查 `delivered` 和账户回报。

成交取交易所明细，私报与查询只推进累计水位。确认时点用于测量可感知的方向暴露，交易所时间用于核账。账本把跨所自然平仓、配平后紧急退出、停机后人工收尾、未配平退出、在持库存分开。跨资金费结算或 RX 存在未确认返佣时，保留分项并将净额留空。

### 常驻策略的对冲归因

`pre_trade --fair-cross replay` 在挂价检查之外，还单独记录 [净仓复核](STRATEGY.md) 的 `intent.hedge_review`。例如净多时 `local_bp` 很高，仍可能因为 `exit_edge_bp` 触发 `adverse_fair` 而撤回卖出对冲。该原因使用 `fair_reversed` 位，和首腿的同名原因通过 `role`、`trigger` 区分。回吐上限、组合风控与显式停开均使用 `risk_stop` 位，明细分别为 `giveback`、`portfolio_risk` 和 `stopped`。保护性报单同时带 `protective_ioc` 位。单龄不触发任何退出位。

### 如何判断因子有没有改变决策

按 [五路共同定价](DISCOVERY.md) 查看 signals.csv 的 shared_center、shared_fair 和 shared_adjustment_bp。每个来源都有 weight、normalized_bp、trend_bp、width_bp、age_us、error_bp、prior_ratio。归因工具校验五路权重非负、和为一，并从 Binance mid 重算两个几何均值和最终增量。RX 的保护价格单独记录。

主模型把 Binance 的 12 列 `micro_trend` 与 2 列 `cross_section` 联合拟合。使用决策时的权重，保留每列输入和限幅前的贡献。每个已成熟的标签从下一次预测开始生效。

$$
z_t=\operatorname{clip}\left(\sum_{i=1}^{14}x_{i,t}\beta_{i,t},-10,10\right)
$$

例如两列贡献分别为 0.3 和 −0.1 bp，其余为零，主模型产生 0.2 bp。若合计达 11 bp，实际只使用 10 bp。

分所定价只加一次 Basis。共同价增量是相对独立 Binance 预测的差。Spot 已计入五路权重，独立叠加项为零。以下价格尚未叠加策略层 IVP。

$$
F_{v,s}=m_{\rm BN}\left(1+10^{-4}\left[z_t+\Delta_{\rm shared}+B_v+A_{\rm Spot}+A_{\rm US}\right]\right)
$$

例如 Binance mid 为 100，Binance、共同增量、Basis、独立 Spot、美股贡献依次为 0.2、0.1、1.0、0、−0.3 bp，决策价格为 100.01。

[增量校准](src/overlay.rs) 的目标是截至 100 ms 的 Binance mid 收益扣除起点主预测。

$$
y_t=\operatorname{clip}\left(10^4\log\frac{m_{t+100\,\mathrm{ms}}}{m_t}-z_t,-10,10\right)
$$

例如未来收益是 0.8 bp，主模型已预测 0.5 bp，可用的增量模型学习剩余 0.3 bp。

- Spot 使用明确映射和单位转换后的偏离，扣除闭合分钟 Basis。美股使用完整模型与同名对照的差，先转回价格方向，限制在正负 25 bp。500/1000 ms 描述美股模型自身时距，不能直接加到 100 ms 主预测。
- 只有关闭共同价的对照才允许独立 Spot 叠加。此时两列同时可用时联合拟合。单路、双路、交易所、买卖方向分别维护。每所间隔至少 100 ms 取一个起点，按 30 分钟半衰期更新。Ridge 对角增量取对应平方和的 2.5% 再加 1，权重限于正负 1。两路合计超出正负 10 bp 时按比例压缩。
- 至少 256 个已确认样本才启用。确认要求 Binance 源时钟严格越过终点，按截止终点的最后有效价结算。超过 30 分钟没有更新的权重暂不使用。未就绪时保持分所基础价。以上为本轮工程初值，未按利润寻优。
- `changed_gate` 每次只移除一组贡献，保留其余输入和当时权重，重新计算限幅及角色适用的价格条件。各组可能重叠。未改变门槛也可能改变余量或选所排序。该试算不重新拟合，不改变后续路径，不给单个因子分配已实现利润。

## 不追价时，为什么还留原单

[Policy::review](src/decision.rs) 同时用于公共行情探针和纸面订单复核。默认关闭保留原价对照。加上 `--retain-original` 后，只有普通首腿可以进入下列分支。该选项只允许文件演练，必须开审计，不能用于 `--observe` 或 `--ipc-seconds`。

$$
\text{Retain}=\mathbf{1}\left\{
\begin{aligned}
&s(p-p_0)>0,\quad R=0,\quad C>C_{\min},\\
&L(p)>b,\quad H(p)\le b,\\
&L(p_0)>b,\quad H(p_0)>b
\end{aligned}
\right\}
$$

这里 \(p_0\) 是当前生效价，\(p\) 是最新同侧一档，\(b\) 是缓冲，\(R\) 是状态约束的位集合。直觉是追价会丢掉对冲余量，而留在原价仍有优势。AAPL 从 332.77 追到 332.80 时，余量从 1.3005 bp 降至 0.3990 bp，刚好跨过 0.4 bp 的阈值。两种价格使用同一时刻的 FairPrice 和对冲盘口。

- 风控停开、部分成交、另一首腿已成交且本单离档、自成交风险等均优先。行情失效结束探针跟踪。对冲单沿用自身判定。
- `retain` 仅在进入状态时记一次，不输出交易请求，不产生新版本，不释放预留。后续按新行情继续复核。离开 L1 后不沿用或重建旧排位，返回一档也不能恢复已丢失的队列信息。
- `place`、`amend`、`cancel`、`invalidate`、`retain` 分别编码为 1 至 5。保留的 `hedge_edge` 表示新价不通过。`old_price` 给出原挂价，`proposed_price` 为空，`version_by` 仍指向最后一次生效的报价。
- 同一批 15 分钟历史行情出现 16 次保留，按订单去重为 15 张。其中 13 张最后因穿价条件消失撤回，2 张因定价失效结束跟踪。基准和对照各有 485 和 480 次策略撤回。未估计两条路径上的虚拟成交收益。

## 决策键与订单版本

[Key](src/decision.rs) 为 64 字节定长小端编码。文件每条记录一个键，JSON 中 `fck:` 后接十六进制，便于复制、核对。键中不保存浮点数、字符串或指针。完整证据按同一决策号关联。

| 偏移 | 内容 |
|---|---|
| 0–3 | 固定字节 F、C、K、0 |
| 4–7 | Action、venue、带符号的 side、role 各 1 字节 |
| 8–39 | run、decision、order、opened_by 各为 u64 |
| 40–47 | 决策时间 i64，UTC 微秒。纸面演练无真实决策时钟记 0，使用 paper.event 排序。定价来源时钟另存 |
| 48–55 | 生效版本 u32、asset u16、primary u8、source u8 |
| 56–63 | 全部命中位 reasons u32、盘前参数标识 revision u32 |

`source` 为 1 表示行情探针，2 表示纸面演练，3 表示限时实单。venue 从 0 到 2 依次是 Bitget、Gate、Binance。方向为正一买、负一卖。每次启动分配唯一的非零 run，参数改变时另开运行并更新 revision。目录必须新建。资产号、各位定义及列序以目录内的 `manifest.json` 为准。

- `opened_by` 永远指向初报。改单记录申请前的生效版本，`version_by` 是该版本的来源决策。演练中 Accepted 不改版本，确认新价后才切换。撤单请求不覆盖原始决策。行情探针无回报，假设虚拟改价立即生效。
- `previous_pass` 与 `previous_pass_seq` 是上次通过时的数值与行情序号。探针按 Binance 闭合起点复核，L1 变化只增量更新队列。不会为每次留单写一条日志。多条件以最低有效位为主因，各角色未使用的价格条件不会写入原因。
- [纯 L1 排队](src/queue.rs) 将虚拟加入前的外部同侧显示量作为起点。补量排在后方，缩量维护前方先减、同比例、后方先减三种估计。失档、无效量、时间回退和行情缺口使队位未知。只在新挂或重新排队时初始化。未根据盘口缩量认定本方成交，未使用 Trade、L2、MBO。Public Trades 仍可用于主定价与分钟成交预热。
- [记录器](../../src/bin/fair_cross/audit.rs) 用预分配 4096 槽 SPSC 传定长快照。公共行情路径单写者，无新增锁，消费者编码和落盘。满环或写入失败使只读校对失败。成功结束才产生 `complete`，包含决策数和逐文件字节数。读取端还要交叉校验键、模型复算和回报量。该校验可识别截断，不提供防篡改认证。
- 演练使用 JSON 和模拟回报，允许动态分配。旧线上文本链路不传原始二进制键。这里没有启动账户服务或发交易请求，也没有把这些判定接到生产交易引擎。

### 哪个决策拥有这次成交

[OrderLink](src/lifecycle.rs) 由订单槽独占，记录生效价、原始决策、在途动作与最近决策号。订单创建后先确认生效，后续动作必须匹配运行、标的、场所、方向、角色、订单、盘前参数和版本。热路径只更新固定大小的值。订单金额由累计回报账本单独维护。

| 发生什么 | 生效价格的归属 | 额外证据 |
|---|---|---|
| 初报已发，先收到成交 | 初报 | 不等待单独的挂单确认 |
| 改单申请仅受理 | 原生效版本 | 不在受理时切换 |
| 改价已确认，无同时成交 | 改单决策 | 版本加一。失败并核实旧价时不变 |
| 改单在途或确认同帧带成交 | 未确定 | 记录真实增量，`from_key` 留空，禁止猜版本 |
| 撤单在途新增成交 | 当前生效的报单或改单 | `cancel_pending` 指向撤单。撤单键不替代报价键 |
| 原价保留 | 当前生效的报单或改单 | 保留动作有独立决策号，不重复归集利润 |

### 项目账户消息的离线接入

[适配器](../../src/bin/fair_cross/paper_account.rs) 读取 [合成 JSONL](../../scripts/fair_cross/account_synthetic.jsonl) 中的 `account` 事件。封装只用于离线文件。`frame_hex` 是包含完整头的 `BasicAccountEventMsg` 十六进制，内部仍用项目原有解码器、`OrderUpdate` 和 `TradeUpdateLite`。不连接账户、不发布 IPC、不写生产数据库。

| 字段 | 含义 |
|---|---|
| `recv_us` | 本地收到时刻，微秒，输入顺序不能倒退。交易所事件、成交时钟由原项目接口从毫秒转换一次 |
| `native_per_lot` | 一份共同数量对应的原生数量，逐所固定。样例中 Gate 为 2，Bitget 和 Binance 为 0.1 |
| `base_per_lot` | 一份共同数量对应的标的数量，三所必须相同。样例中 5 份为 0.5 标的单位。乘数均为合成值 |
| `fee` | 仅成交明细可传，使用统一计价单位的该笔实际费用。缺失时不计算净额。返佣为负 |
| `report_event` | 仅成交明细可传。精确指定对应的累计回报行号，从 1 开始。若该订单只有一条原生正增量，可自动匹配 |

**校验顺序。** 支持 Bitget UTA、Gate Unified、Binance Unified 的 UM 回报和标准 UM 回报。按同一演练的 client order ID 精确找订单，检查账户范围、所、合约、方向、交易所订单号、限价、数量和状态。Gate 接受对应的 `_USDT` 形式。拒绝非整份、类型错配、超量、累计量回退和冲突成交号。使用真实录制文件时需要与演练 ID 同源，不能凭时间和价格接到无关订单上。

**成交与仓位。** 4001 的累计量是唯一仓位来源。4006 允许先到或后到，只提供成交事实，不触发报撤和对冲。同所同标的同成交号去重。多条累计增量且无明确关联、缺少明细、改单时版本不明，均保留证据并停止归集整轮净额。缺费用不会被当作零。不能混用 `--fills` 与已提供的 TradeLite。

**落盘。** `reports.jsonl` 保存累计回报和版本切换，`executions.jsonl` 保存去重后的明细。只有数量核平、能确定版本且成交符合限价的记录才用 `persist_common::UniformOrderRef` 写入 `uniform.bin`。每条由小端 u32 长度和项目的 stored uniform order 组成，包含 64 字节原始报价键，成交量按标的数量写入。写出时由项目的解码器回读。文件中不填虚构的报单时戳。费用与成交号从关联明细读取，`executions.csv` 可直接查看。离线解码、明细汇总与 JSON 允许分配，未放入策略热路径。

## 盈亏只由成交配对产生

演练的 `reports.jsonl` 保存报告事件、累计量、增量、是否终态、版本来源和在途撤单。回报时点在撤单请求之后，只能说明策略此时收到累计增量，真实成交时点是否晚于发撤还需核对撮合时间。

可选成交 CSV 的列为 `run,order,version,event,trade_id,qty,price,fee`。事件号对应收到该新增量的报告。数量已换成共同经济单位，价格与费用统一使用同一计价单位，费用支出取正，返佣取负。相同报告内部按输入顺序配对。相同所、标的和成交号的完全重复记录只记一次，冲突、数量不符或改单时成交版本不明会拒绝输出配对利润。

$$
\Pi_{ij}=q_{ij}s_i(P_j-P_i)-f_{i,ij}-f_{j,ij}
$$

这里的数量为实际标的数量。成交明细按共同份数配对，再乘以 `base_per_lot` 得到 `base_qty`。旧纸面回报每份为一个标的单位。例如先买 2 份 4191.64，再卖 2 份 4191.91，两次费用各 0.01，配对净额为 0.52。该例全部成交信息为模拟值。

每个演练 run 只有一个标的，按 FIFO 匹配反向成交。多笔对一笔按数量拆分费用。净额只在开仓版本汇总一次，平仓版本和在途撤单仅保留关联。未配平部分连同其费用列入 `residual.csv`。无成交明细时净额留空。没有使用委托价补成交价，也不包含资金费、转账、持仓重估或组合杠杆收益。评价撤单价值需从相同挂单状态分支，分别重放保留与撤单后的重挂、排位、成交和对冲。

## 在仓库根目录复现

```bash
cargo build --locked --offline -p mkt_signal --bin fair_cross
work="$(mktemp -d)"
target/debug/fair_cross --replay src/bin/fair_cross/flexible.jsonl \
  --symbol XAUUSDT --budget 10 --audit-dir "$work/paper" --run-id 2752
python3 scripts/fair_cross/attribution.py "$work/paper" "$work/report" \
  --fills scripts/fair_cross/flexible_synthetic_fills.csv
python3 -Werror scripts/fair_cross/test_attribution.py -v
```

另可直接跑三所合成账户演练，查看每一笔回报和二进制键的对应关系。

```bash
target/debug/fair_cross --replay scripts/fair_cross/account_synthetic.jsonl \
  --symbol XAUUSDT --budget 10 --audit-dir "$work/account" --run-id 2973 --retain-original
python3 scripts/fair_cross/attribution.py "$work/account" "$work/account-report"
```

打开报告目录中的 `index.html`。每笔都可展开查看生效版本、费用、触发条件及原始证据。`decisions.csv` 按决策导出，`factors.csv` 按决策和列名展开，`pairs.csv` 保存配对明细。只生成有数据的表。例子使用固定合成标识 2752 以匹配样例 CSV。

```bash
target/debug/fair_cross --pricing config.json --events events.jsonl \
  --audit-dir "$work/probe" --run-id 2801 --revision 1 > "$work/rows.jsonl"
python3 scripts/fair_cross/attribution.py "$work/probe" "$work/price-report"
```

对照两条独立行情路径时，复用完全相同的输入和盘前参数，分配两个不同的 run。

```bash
target/debug/fair_cross --pricing config.json --events events.jsonl \
  --audit-dir "$work/retain" --run-id 2802 --revision 1 --retain-original > /dev/null
python3 scripts/fair_cross/compare_retention.py "$work/probe" "$work/retain" "$work/comparison"
```

行情命令需准备[盘前文件和公开行情](README.md)。只读探针支持 Binance 加任一已配置执行所，分所分侧独立观察，不共享预算，不模拟实际订单。行情流不允许导入模拟成交来冒充真实订单。

如需从原定价进入演练，将一条带 `origin` 的完整定价行作为 `{"event":"priced_book","row":...}` 的 row 值，按可见顺序插入 [演练回报](../../src/bin/fair_cross/flexible.jsonl)。通过 `--replay` 使用另一 run 和相同 revision。当前三所演练需要同一标的的三所报价均有效，依据原行分别取买卖价格，原始证据保存在 `origins.jsonl`。旧 `book` 事件只给外部 FairPrice，不能反推当时因子。

[测试案例](../../scripts/fair_cross/test_attribution.py) 包含合成 Spot 与美股截面联动、成交在途、合并对冲、错版、冲突成交、截断和重复终态。实际研究切片和可直接打开的报告见[逐单复盘记录](../../../../tradfi_signal_research/research/fair-cross-pricing/attribution/README.md)。
