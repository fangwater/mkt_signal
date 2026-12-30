# fair_cross 定价与行情校对

**[模型总图、平价与完整往返收益](MODELS.md)**　从同一标的、行情时钟与分所定价追到报撤、对冲、库存和核账。区分代码中能做的动作、回放已启用的输入及正在验证的研究假设。

[共同 FairPrice 与 Maker 等待成本](DISCOVERY.md) · [即时定价与动作](DECISIONS.md) · [配对、库存与收益](PAIR.md) · [交易策略](STRATEGY.md) · [跨所价差与自动选标的](SPREAD.md) · [执行模型与时钟](EXECUTION_MODELS.md)

[限时实单与退出条件](TRIAL.md) · [执行路由与私报](EXECUTION.md) · [行情和 Shadow](SHADOW.md)

[Intra 与 Fair Cross 架构对照](STRATEGY.md) · [策略全图](STRATEGY.svg) · [跨所风控与动态单量](SIZING.md) · [只读账户推送](SERVERS.md)

`fair_cross --pricing` 只读公开行情，启动时与 `--observe`、`--replay` 互斥。在任何账户配置和 Tokio runtime 初始化前选择入口。没有下单、撤单、划转或订单查询接口。试跑的共同 FairPrice 汇总五路行情。Gate、Bitget 至少配置一家，Binance RX 负责配对，Bybit 只参与定价。

[组合监控与订单归因服务](SERVERS.md) 分别展示 NAV 与三所联合风控、离线成交配平与报撤原因，包含共同份数、交易所张数和组合单笔数量的计算。

## 先看订单为什么报、为什么撤

[逐单归因、二进制 from_key 与复盘方法](ATTRIBUTION.md) 包含判定公式、改价版本、在途成交和配对盈亏。用 `--audit-dir` 和 `--run-id` 开启。行情路径记录各所各侧的虚拟意图，订单演练可通过 `priced_book` 直接读取同一时点的原始定价行。两者都不向交易所发单。可选的离线留价对照、[生效版本归属](src/lifecycle.rs) 和[原生账户消息演练](../../src/bin/fair_cross/paper_account.rs) 已接入。可从[带历史因子的报单实例](../../../../tradfi_signal_research/research/fair-cross-pricing/order-control/linked/index.html#order-1) 追到模拟成交及配平。

## 一次离线演练

在仓库根目录运行。样例需要 Python 3 标准库，输出目录应为新目录。示例数据、时钟、系数均为合成数据，盘前文件带 `historical_fixture=true`。

```bash
cargo build --locked --offline -p mkt_signal --bin fair_cross
python3 scripts/fair_cross/pricing_example.py target/pricing-gate
python3 scripts/fair_cross/pricing_example.py target/pricing-bitget --venue bitget
target/debug/fair_cross --pricing target/pricing-gate/config.json \
  --events target/pricing-gate/events.jsonl > target/price.jsonl 2> target/price.log
```

每组生成 241 个合约预测起点。前 32 个预热，209 个有预测。映射的 Spot 和卫星所各另有 241 次即时报价复核。脚本重复运行同一输入并比较全部输出，检查单所、Spot 与双向美股调整。历史实测步骤和证据见 [研究校对](../../../../tradfi_signal_research/research/fair-cross-pricing/README.md)。

## 模块和调用顺序

```mermaid
flowchart LR
  BN[tf_mkt/bn] --> V[序号与身份检查]
  B[tf_mkt/cross] --> V
  C[mkt_us_sip 可选] --> U[美股 L1 缓存]
  V --> F[目标 Binance BBO 逐条定价]
  V --> L[分所 L1 与已闭合分钟]
  F --> M[micro_trend · 本合约盘口和成交]
  F --> X[cross_section · Binance 相关合约]
  M --> Z[两段基准]
  X --> Z
  M --> D[fair_price · 联合定价]
  X --> D
  D --> W[共同价 · 五路动态权重]
  W --> P[分所参考价]
  L --> B1[basis · 分所常态价差]
  B1 -->|Bitget、Gate、Bybit、Spot 到达即复核| W
  D --> H[transmission · 分所 bid / ask / mid 预测]
  B1 --> H
  L --> H
  Z --> E[基准加本所 Basis]
  L --> E
  E --> Q[同名对照与完整截面估值]
  U --> Q
  P --> A[分所分侧 decision_fair]
  A --> T[首腿价格检查]
  T --> K[报改撤决策和因子快照]
  K --> O[只读输出]
  E --> O
  H --> O
  Q --> R[100 ms 在线残差校准]
  L --> S[Spot 残差]
  S --> W
  R --> A
```

- [行情接入](../../src/bin/fair_cross/pricing/feed.rs) 维护每进程序号、每资产水位、可见性和预热。IPC 复用 `TfMsg` 内现成因子。原始文件回放调用 `tf_mkt::factors::Book`。两个入口共用 `Engine`。
- [Pricing](src/pricing.rs) 一标的一实例。`Pricing::binance` 每条有效合约 BBO 调用一次。`quote` 和 `trade` 只更新对应市场，`bar` 接受已闭合配对分钟。新增定价列需同步训练列序、模型校验和回放对照。保留 `COLUMNS` 的历史字段与顺序，按 `micro_trend` 和 `cross_section` 分组。
- [fair_price](src/fair_price.rs) 以 Binance mid 为锚，将 `micro_trend` 的本合约信号与 `cross_section` 的相关合约信号一起拟合。当前分别有 12 列、2 列。主窗口 100 ms，独立对照 16 ms。显式设置 `"online": true` 可从当日空矩阵开始，两个窗口各自累积 256 条成熟标签后发布。也可以选择之前 5 个合格日的先验。两种路径互斥，Online Ridge 的半衰期均为 30 分钟。每次先预测，再用本次确认的标签更新固定尺寸矩阵。两段 u16 基准以 microprice 为锚，微观和截面各限幅 5 bp，独立输出。
- [Basis](src/basis.rs) 每所取 15 个闭合分钟，常规至少 12 个有效。卫星所 Online 可用 `basis_min_periods` 调整最低有效数，[限时测试](TRIAL.md)默认 1 个。两种模式均要求上一分钟须有实际成交和 Binance 分钟末 5 秒内的报价。自动收盘留 500 ms 接收余量。30 秒平滑使用上个可见价差，连续热身 10 秒，任一盘口超过 1.5 秒重新预热。仅当本所行情年龄至多 500 ms 才输出分所价格。Spot 按明确的 symbol 和 scale 换算，记录去 Basis 偏离和不可用原因，按权重计入共同价。[试跑](TRIAL.md#spot-与-sip-如何加入定价)按行情表默认启用 Spot，单独配置 `spot_min_periods`。SIP 可按当日发布文件启用。
- [Transmission](src/transmission.rs) 每所最多每 50 ms 取一起点。每个窗口的 bid、ask、mid 独立估计截距、Mean Reversion 和 Transmission。半衰期 5 分钟，至少 256 个有效样本，低波动和共线会继续等待。用自身后续行情验证，交叉盘口单列。[执行层](EXECUTION_MODELS.md)按实测时钟选用分所预测，显式区分记录与离线干预。
- [美股截面](src/cross_section.rs) 读取预先计算的两个排名分组。只看严格早于决策及回看时刻的可见行情。先按映射正负方向汇总，再按 Maker 买卖方向签名。两侧假设在本所 L1 挂单，比较 16 列同名对照和 22 列完整模型。两段基准保留原有对照，校准层只使用完整模型与同名对照差值。通过定价增量影响分所参考价，独立的报撤和风险检查仍由策略完成。
- [增量校准](src/overlay.rs) 将美股截面增量（关闭共同价的独立对照还可用 Spot 残差）按当时可见来源组合、场所、方向分别校准到 100 ms。输出 `decision_fair`，按买、卖顺序。缺路或预热不足时可用 `fair_price`，两者都缺失则记录失效。模型启用和实际贡献分别看 `weights` 与 `spot_bp`、`us_bp`。
- [纯 L1 队列](src/queue.rs) 跟踪外部显示量。[决策判定](src/decision.rs) 输出实际价格条件和原因位。队列只作诊断。

商品同样有 Binance 截面。XAU 读取 XAG，CL 读取 BZ。两者都只用已送达的相关永续合约 L1。美股 SIP 按盘前映射接入，目前 8 个商品均没有配置该路径。[截面因子清单](../../../../cross_arb_tradfi/research/fair-model-book/src/cross_section.md)按用途列出公式和经济含义。商品名单与历史增量见[截面映射与分所 Basis](../../../../cross_arb_tradfi/research/fair-model-book/src/peer.md)。

## 盘前文件

以下为配置结构示例。各路径相对配置文件解析。`symbols` 直接使用行情进程的同一份 [SymbolTable](../../src/tf_mkt/symbols.rs)。交易日、上市状态、单位和时段须在盘前按实际快照校对。Gate 已由发布端换算数量。资产号和原始代码不匹配会使该发布流失效。代码不从名称推断现货映射。

```json
{
  "day": "2026-09-30",
  "symbols": "symbols.json",
  "targets": [
    {"asset":"XAU","center":"XAU-prior.json","baseline":"XAU-baseline.json",
     "spot":{"symbol":"PAXGUSDT","scale":1.0}},
    {"asset":"AAPL","center":"AAPL-prior.json","baseline":"AAPL-baseline.json"}
  ],
  "us":{"release":"us.json","mapping":"mapping.json"}
}
```

| 文件 | 来源与约束 |
|---|---|
| `center` | [fair_price 的盘前参数 Prior](src/fair_price.rs) 读取研究端 `train_forward` 对应的 Gram 矩阵、双列交叉矩、列名、方向映射、合约和可用时段。必需输入不一致时拒绝该配置。省略 center 只观察行情和输入。保留历史文件标识 `direct14-decision-v1` 和原始列序。历史样例只可用于 `--events` |
| `baseline` | 可选。研究端 `train` 发布的同日 u16 两段系数。缺失或不兼容时关闭两段基准及美股增量，保留 `fair_price`。不能把联合输出拆成两列 |
| `shared_price`、`bybit_reference` | 手写配置需显式启用。Bybit 要求共同价和原生代码映射，试跑包自动配置。详见[五路权重](DISCOVERY.md) |
| `spot` | 可选。必须出现在该资产的 `spot` 列表中且倍数为正。Spot BBO 用推送时刻标注，无法获得撮合时间 |
| `bars` | 可在单个 target 下按时间升序预加载 `{"venue":"gate","end_us":1790775000000000,"close":100.01,"anchor":100.0,"turnover":1000.0}`。市场用 `gate`、`bitget` 或 `spot`。收盘价按该市场原单位输入。每档截止时刻必须已过，不补空分钟 |
| `us` | 可选。沿用 `peer_strategy_v1.fit.compile_release` 的当日名单和成对模型，以及含 `ric` 和 `routes` 的签名映射。盘前排名由 `policy.freeze` 计算。Online 启用 SIP 时另需 `us.baselines` 作为 u16 输入。盘前包校验交易日、历史和映射。启动时若 SIP IPC 不可用，保留中心与 Spot 定价 |

盘前参数不在交易日内换版。`day` 为 UTC 日期，模型的 `start_ms`、`stop_ms`、`available_ms` 为 Unix 毫秒，美股 `open_us` 和 `close_us` 为当日 UTC 零点起算微秒。盘前名单与训练只能读取之前已结束的交易日。实测延迟按行情读取与定价耗时分别统计，按新的决策时钟重建先验。勿将归档文件改日期或改历史标志充当当日模型。

## 行情输入和时钟

### 用实时行情检查输入

只检查实时行情时，使用发布进程的原始 `symbols.json` 和当日 UTC 日期，每个 `target` 只填 `asset`。原表中资产的顺序决定 IPC 编号，不能按交易范围删行或重排。定价目标与直接截面成分的原生代码仍须完整放入 16 字节。其余无关标的允许较长的代码，启动时逐所检查完整别名和 IPC 前 16 字节的唯一性，冲突时拒绝启动。此检查在加载时完成。

只读运行可在独立目录执行 `fair_cross --pricing probe.json --ipc-seconds 180`。没有加载 `center` 且未选择 `online` 时，`missing_prior` 表示该时点的输入已经就绪，无法生成模型预测。没有预载配对分钟时，3 分钟无法满足常规定价至少 12 个有效分钟的要求。配置 `"online": true, "basis_min_periods": 1` 可在同一窗口验证快速启动。两项都应独立核对。不能用此模式的零意图推断机会数量，面板的账户快照也不能授予下单权限。

### 行情时间戳

只读本机已存在的公共服务可使用 `target/debug/fair_cross --pricing config.json --ipc-seconds 900`。默认不开 IPC。支持 `FAIR_CROSS_PRICING_CORE`。该入口仅打开 `tf_mkt/bn`、`tf_mkt/cross` 和可选 `mkt_us_sip` 订阅端。只在公共发布者已启动、映射一致且有适用当天文件的环境运行。

回放格式见 [可执行样例](../../scripts/fair_cross/pricing_example.py)。按 `visible_us` 非降序输入，一行一个 JSON。行情的 `match_us`、`send_us`、`recv_us`、`publish_us`、`visible_us` 为 UTC Unix 微秒，`sip_ns` 为 Unix 纳秒。文件可省略接收和发布时间，按可见时刻取值。省略 `send_us` 时用 `match_us`，Spot BBO 需显式给出推送时刻。

| stream | 含义 |
|---|---|
| `tf` | `seq` 对 Binance 合约与 Spot 共用，对 Bitget、Gate、Bybit 另共用。`venue` 分别为 0、1、2、3、4。`asset` 为 SymbolTable 零基序号。`symbol` 为原代码。`kind=1` 给 `bid/ask/bid_size/ask_size`，`kind=2` 给 `bid/bid_size/side` 表示价格、数量和主动方向。两者都有 `update_id`。Binance 合约报价可统一携带 `flags`、`factor_mask`、14 列 `factors`，或全程从原始行情复算 |
| `sip` | 单独连续的 `seq`，美股 `symbol`、`sip_ns`、`recv_us`、四个 L1 值和可选 `flags`。锁盘、交叉、不合规或时钟无效会撤销相应缓存。IPC 的 SIP 成交只查连续性。回放只接收已选好的报价序列 |
| `timer` | 推进本地时钟及到期清理，无市场水位。文件末尾不会用虚构报价补齐标签 |

**定价不等待。** Binance Futures 每条有效 BBO 直接产生定价行。同源毫秒内更高更新号可立即修正价格及因子。两个预测头的未成熟样本按末帧替换，严格越过终点才结算，已发动作保持原样。Gate、Bitget、已启用的 Bybit 和映射的 Spot BBO 在同一轮触发分所复核，不增加中心样本。Public Trades 独立处理。IPC 与逐帧回放使用同一事件引擎。

**复核沿用原时钟。** 16 ms 和 100 ms 的预测从 Binance 盘口首次可见时分别计时，达到各自时距即失效。SIP 使用的 u16 基准另看 Binance 盘口的撮合时间。盘口年龄超过 500 ms 或交易时段结束时，清空基准与双向 SIP 估值。新到的卫星所、Spot 或 SIP 行情不能延长这些期限。即使 u16 仍可用于对照，过期的 100 ms 预测也不能用于开仓。

`seq` 是合并读取顺序，对应原始行情的 `trigger_seq`、`trigger_source_us`、`bn_seq` 和 `bn_visible_us` 随行输出。`close` 取 `binance`、`same_ms`、`bitget`、`gate` 、`spot` 或 `bybit`。`visible_us` 为触发帧到达策略的时间。数据源变化、序列间隙与身份错误清理对应缓存。回放要按进程可见顺序依次输入，不能先取同毫秒末帧再回填首帧时间。

## 验收读数

已有脚本读取历史输出时，参见[字段迁移表](../../../../tradfi_signal_research/research/fair-cross-pricing/README.md#旧版读取脚本如何迁移)。

1. 先看日志中的 `streams` 和 `output_lost`。按发布者先查身份和序号再过滤标的。发布者变化、跳号会清理相关状态及未确认窗口。IPC 单写者只投递预分配的 4096 槽 SPSC，满时记录丢失并在结束时报错。序列化和写盘由单独线程完成。JSONL 离线读取不用于 HFT 性能测试。
2. 按 `summary.peers` 的顺序解释 `coverage.observed`、`active` 位图。目标要有至少 32 个已提交更新、有效掩码、预热标志和成交证据。每个必需同伴至少见过 9 个不同源毫秒，当前成员要满足 8 次变动及 5 秒期限。没有成员合格时跳过。实际收到过流量仅能证明所见覆盖，`TfMsg` 没有逐路订阅 ACK，需结合发布端重连记录验收。
3. 每行按 `asset` 和 `seq` 对齐，`price.decision_us` 为本次动作检查起点，`bn_visible_us` 为中心预测起点。看 `price.inputs`、`baseline`、`fair_price_100ms`、`fair_price_16ms`、`spot`、`us`、`bitget`、`gate`。`us_buy` 和 `us_sell` 含方向化的 `us_adjustment_bp` 和调整后 `fair`。`price.gate.fair_price` 和 `price.bitget.fair_price` 为 100 ms 主预测按该所 Basis 换算的价格，`baseline_fair` 为两段基准。空值表示相应输入或模型未就绪。`status` 说明降级路径。
4. [Window](src/window.rs) 要求目标市场的源时刻严格越过终点，用终点及以前最后一档结算。终点价超龄、等待超过 2 秒、容量溢出、重置及未决样本分别计数。`models.fair_price_100ms` 和 `models.fair_price_16ms` 各给计数与误差两项，`unchanged` 是当前价，`reference` 是固定系数，分所 `reference` 是只做回归的模型。以 `sse/n` 开平方得到 RMSE，`absolute/n` 得到 MAE，方向命中只在 `moved` 为正时统计。
5. 校对数据不含真实排队、成交回报或资金费率。报价误差只能说明定价表现，完整组合收益另行验证。
