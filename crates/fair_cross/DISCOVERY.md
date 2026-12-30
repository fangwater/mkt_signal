# 共同 FairPrice、Price Discovery 与 RX 对冲成本

**每个标的只有一个共同价，各所的可执行价格单独计算。** 当 Bitget 率先上涨且获得较高权重时，模型会降低把它当成卖出机会的倾向，同时可能抬高 Gate 的买入参考价。实际收益取决于两腿成交、费用与库存退出。

[共同定价](src/shared.rs) · [分钟校准](src/discovery/minutes.rs) · [盘口行为](src/discovery/behavior.rs) · [对冲预测](src/discovery/risk.rs) · [报撤估值](src/order_value.rs) · [逐日证据](../../../../tradfi_signal_research/research/anchor-role/README.md)

## 从行情到委托

~~~mermaid
flowchart TD
  B["Binance Futures · L1 + Trades"] --> Z["Micro Trend + Cross Section"]
  V["Bitget · L1 + Trades"] --> M["Bitget Micro Trend"]
  B --> K["逐所去 Basis · 闭合分钟和即时盘口"]
  V --> K
  G["Gate / Bybit / 映射 Spot"] --> K
  K --> Q["报价年龄、宽度和 100 ms 在线误差"]
  E["外盘历史 T−7 · 可选"] --> P["分交易对贴近度和在线回归"]
  K --> P
  B --> N["Binance、Bitget 分别识别调量和补量"]
  V --> N
  N --> Q
  P --> W["分标的逐帧归一权重"]
  Q --> W
  W --> F["共同 FairPrice · 几何加权"]
  Z --> F
  M --> F
  F --> L["加本所 Basis、可用 SIP 和 IVP"]
  B --> C["RX 真实 bid / ask"]
  Z --> H["RX 分侧报价恶化 16 / 100 ms"]
  N --> H
  P --> H
  M --> H
  C --> H
  B --> S["同价失衡变化 · 一秒与 160 ms 复投影 · 32 ms Haar"]
  S --> U["识别增强或衰减 · 对比时域、长窗和短窗的误差"]
  N --> U
  E2["同名美股可见变动 · 缺失时标记卫星所代理"] --> U
  C -->|同价一档退量| U
  H --> U
  U -->|验证通过且显式开启| A
  H -->|100 ms 同组验证通过| A["新增 Maker 只扣未覆盖风险"]
  C -->|一档数量和已占额度| T["核算两腿价差、费用和可配平量"]
  L --> T
  T --> A
  A --> D["报改撤 · Fill Fraction / Markout / FIFO / 库存 / 风控"]
  T -->|双腿可吃且满足风控| I["Taker First"]
  D --> R["私报和查单确认净量 · RX 配对"]
  I --> R
  R --> X["持有与反向退出 · KWW / GMM / Holding Value"]
  X --> T
  D --> J["from_key、逐笔贡献、成交与费用核账"]
  R --> J
~~~

- 每个目标至少需要 Binance Futures 和 Bitget、Gate 中的一家。Bybit 复用 tf_mkt/cross 的 venue 4，独立处理 BBO、Public Trades、Basis、断流和重新预热。没有 Bybit 订单槽、账户、资金预留或 FIFO。
- 五路合格 BBO 均立即触发复核。额外行情不会延长 Binance 预测的有效期。成交更新分钟、流动性解释和对应队列。单写线程预分配状态，定价期间无新增锁和动态分配。定价回放与 pre_trade 使用同一个 Engine。Shadow 的 intraday 对照仅重建 Binance 预测。
- 股票、ETF 和商品均使用共同价。Spot 通过单位、价宽、偏离和新鲜度检查后只参与一次。股票和 ETF 另有 Bitget 本所预测、行为识别、分钟参考侧和 RX 风险模型。外盘和 SIP 均可缺省。

## 共同价格怎样产生

固定列顺序为 Binance Futures、Bitget、Gate、Binance Spot、Bybit。记 Binance 当前 mid 为 \(m_B\)，用它统一报价单位。合约使用 15 分钟中位数启动的 30 秒 Fast Basis，Spot 使用闭合分钟中位数。Binance Futures 的 Basis 取零。

\(\displaystyle x_i=10^4\log\frac{m_i}{m_B(1+10^{-4}B_i)}\)

**直觉**　只计入超出常态升贴水的部分。**例**　Binance 为 100，Bitget 为 100.08，常态贵 5 bp，归一偏离为 2.998 bp。原始 8 bp 仍在实际报价中。

\(\displaystyle h_i=\sqrt{(1-p_i)/p_i}\ \sqrt{(1+[a_B]_0^1)/(1+[a_i]_0^1)}\)

**直觉**　更贴近外盘、较少自行回归的来源可获得较大权重。**例**　两所回归相同，Binance 更近的概率为 20%，另一所乘数为 2。概率裁剪在 10% 至 90%，只在最近合格分钟与当前同向且当前至少偏离 3 bp 时使用。回归项只在估计有效且两斜率和为正时使用，方括号表示裁剪。每项缺失独立取 1。仅 Bitget、Gate 的股票与 ETF 交易对有此项。

\(\displaystyle q_i=\frac{h_i\max(0,1-\mathrm{age}_i/500\,\mathrm{ms})}{0.5+\mathrm{width}_{i,\mathrm{bp}}/2+\mathrm{MAE}_{i,\mathrm{bp}}},\qquad w_i=q_i/\sum_j q_j\)

**直觉**　较新、较窄、近期误差较小的报价权重更高。**例**　同先验且刚到达的两路，宽度均为 1 bp，误差为 0 与 1 bp，权重约为 67% 与 33%。缺价、无有效 Basis 或年龄达到 500 ms 的来源权重为零。仅 Binance 有效时返回 Binance 预测。Binance 预测失效则不放行新开仓。

\(\displaystyle F=m_B\exp\left(10^{-4}\sum_i w_i(x_i+z_i)\right),\qquad z_i=10^4\log(1+10^{-4}\widehat r_i)\)

**直觉**　先合并价格水平和独立趋势，再换回价格。**例**　两路归一价 100 与 100.04，权重 75% 和 25%，趋势均为零，共同价约 100.0100。Binance 和已预热的 Bitget 采用各自 100 ms Online Ridge。其余来源只贡献当前价格水平。剔除趋势所得为 shared.center，带趋势的结果写入 shared.fair。

\(\displaystyle F_{v,s}=F+10^{-4}m_B(B_v+A_{v,s}^{\rm SIP}+\Delta_{\rm IVP})\)

**直觉**　把同一经济价格换回待交易市场的正常报价。**例**　共同价 100.01，Binance 为 100，Gate 常态贵 2 bp，其他项为零，Gate 参考价 100.03。价格层的 fair_price 已含本所 Basis，decision_fair 可含分侧 SIP，IVP 由策略层另加。RX 的独立 100 ms 预测、Transmission 的 bid/ask 标签及真实对冲深度均保留。

### 在线误差实际学什么

\(\displaystyle y_D=\operatorname{median}_{i\in S_D}\left[x_{i,D}+10^4\log(m_{i,D+100\mathrm{ms}}/m_{i,D})\right]\)

**直觉**　冻结起点成员和 Basis，观察 100 ms 后各所是否跟随。**例**　两路起点偏离为 0 和 4 bp，后续各变动 2 和 −1 bp，终点为 2.5 bp。这个代理包含被评价的来源，两路时就是两者的均值。它天然偏好居中的预测，不能用它证明更贴近外盘或提高盈亏。

每 10 ms 最多一个起点，要求至少两路。只用本地已经收到且不晚于终点的快照。越过终点的那一帧先出分再学习。缺任一路、断流或超过 500 ms 才能确认的样本舍弃。单点绝对误差上限 20 bp，半衰期 300 秒。按来源维护总体误差和常态、两侧净量变化不等、双侧反向调量三种条件误差。总体向零、分组向总体各收缩 32 个样本。连续 30 秒没有成熟样本退回先验。0.5 bp 底噪、收缩强度、衰减和先验变换是工程初值。没有固定交易所份额。


## 1　Venue Price Discovery

### 去掉常态 Basis

记 B 为 Binance，V 为当前卫星所。分钟末采用最近 5 秒内各自的 L1 mid，OHLCV 由已收到的 Public Trades 聚合。收盘后留 500 ms 供分钟数据到达，第一笔行情开始时的残缺分钟不用。该余量只影响分钟更新。历史不足时仍可进行即时定价。

\(\displaystyle g_k=10^4\log(m_{V,k}/m_{B,k}),\qquad x_k=g_k-\operatorname{median}(g_{k-30},\ldots,g_{k-1})\)

直觉是先减去这对合约平常就存在的价差。若 Bitget 常态贵 6 bp，当下贵 10 bp，异常偏离只有 +4 bp。前 30 分钟至少 15 个有效点，当前分钟不参与自身的中心。收盘成交价另算一组同口径偏离。没有成交的分钟不前填。

**几种 Basis 的用途不同。** [交易定价](SPREAD.md) 的 Kline Basis 和 Fast Basis 继续服务于实际报价。此处的 30 分钟同口径中心专用于判断参考侧。实时风险预测使用刚封口的中位数，尚未形成时借用交易用 Slow Basis 并转成对数 bp。

### 外盘只用于历史监督

在两所分别减去对同一外盘的常态 Basis 后，令剩余偏离为 \(e_B,e_V\)。监督日要求参考资产和单位已核对，外盘有效，且 \(|x_k|\geq 3\) bp。

\(\displaystyle y_k=\mathbf{1}\{|e_B|<|e_V|\}+\tfrac12\mathbf{1}\{|e_B|=|e_V|\}\)

直觉是实际观察谁更接近外盘。Binance 偏离 +4 bp、Bitget 偏离 −1 bp，标签为 0。平局给 0.5。输出 `bn_closer` 表示在这一分钟 Binance 更近的条件概率，不代表下一次外盘涨跌。

\(\displaystyle p_k=\operatorname{sigmoid}(\alpha_{\rm symbol,hour}+\beta^\top z_k)\)

直觉是让标的、时段与当前行情共同决定参考侧。若线性得分为 −1.10，Binance 更近的估计约为 25%，Bitget 约为 75%。不按交易所固定分配定价权。

\(\displaystyle \min_{b,w}\ \sum_k\left[\log(1+\exp(\eta_k))-y_k\eta_k\right]+10\lVert w\rVert_2^2,\qquad \eta_k=b+w^\top z_k\)

直觉是惩罚对错误判断过度自信。若观察到 Binance 更近，预测 80% 的单点损失约为 0.223，预测 20% 约为 1.609。训练时标的和五个小时段用 One-hot，正则化不含全局截距。导出时把固定项折入每个标的五个截距。

**27 个输入。** 收益和偏离用对数 bp。K 类有向变化以成交价偏离的符号为正向，Q 类以 L1 偏离的符号为正向。有向收益和偏离经 asinh 压缩，非负振幅、金额、年龄和宽度用 log1p。标准化采用训练均值和标准差，下限 0.05，裁剪至 ±5。缺项在标准化后取零。完整列序由 Rust 启动校验。

| 类别 | 字段 | 含义 |
|---|---|---|
| 成交价差 5 列 | K_gap, K_ret, K_ret_sat, K_change, K_range_diff | 成交价偏离绝对值、两所 1 min 收益、价差变化、两所压缩后振幅之差 |
| 分所 K 线 8 列 | K_b_range, K_b_body, K_b_vol, K_b_5m 及对应 K_s 四列 | 高低振幅、开收实体、收盘价乘成交量、5 min 收益 |
| 成交覆盖 2 列 | K_both, K_history | 是否有双边收盘成交和有效历史偏离 |
| 报价偏离 4 列 | Q_gap, Q_agree, Q_return, Q_return_sat | L1 偏离大小、成交与报价偏离是否同向、两所 1 min mid 收益 |
| 报价质量 6 列 | Q_b_age, Q_s_age, Q_b_width, Q_s_width, Q_b_last, Q_s_last | 源报价年龄以 ms 计、bid–ask 宽度、mid 对最后成交的偏离 |
| 方向 2 列 | Q_invert, sign | 去 Basis 后是否翻转原始价差方向、当前偏离的符号 |

[训练脚本](../../../../tradfi_signal_research/scripts/anchor_role/release.py) 按 UTC 交易日 T 减七个自然日作为最后可用日期，取最近十个有标签的研究日，Bitget 与 Gate 分开训练。每对至少 100 行，两类有效权重各至少 5。最新标签日须晚于 T−14，给交易日历和交付缺档留出一周。这个时效约束是工程初值。

按交易日历处理夏令时，监督概率只在美东 09:30 至 14:30 前使用。预设日历仅覆盖已核定的 2026 年完整交易日。映射缺失、无合格日历、无历史文件或偏离不足时，概率为空，在线部分可以独立工作。显式指定了错误日期、错列序或过期文件会在加载时被拒绝。最后一份 10 月样例仅供同日复算。

### Online Mean Reversion

\(\displaystyle a_B={\sum w_k x_{k-1} r_{B,k}\over\sum w_k x_{k-1}^2},\qquad a_V={-\sum w_k x_{k-1} r_{V,k}\over\sum w_k x_{k-1}^2}\)

直觉是分开观察哪一腿追上了另一腿。若 Bitget 相对偏贵 4 bp，下一分钟 Binance 涨 1 bp、Bitget 跌 2 bp，单点对应 0.25 与 0.50。两边合计收窄 75%。共同冲击也会影响估计，这个量既参与先验乘数，也作为风险预测的条件变量。

只用相邻闭合分钟和上期至少 3 bp 的偏离，偏离和收益分别限幅 15、50 bp。半衰期 1,500 分钟，有效权重至少 10，系数和为正才形成方向特征。运行态在当日内积累，美股开盘时清除盘前分钟历史，不跨进程保留。研究端长历史统计的权重可能更高。

## 2　Bitget Micro Trend 与被动流动性

Bitget 独立用本所 L1 和主动成交预测本所未来 mid。复用 [Book](../../src/tf_mkt/factors.rs) 与 [Online Ridge](src/fair_price.rs) 的 12 个 Micro Trend 输入。前四列是 imbalance、cube、micro_bps、imb_pulse，接着是 ofi8、ofi32、mid8、mid32，最后是 net_trades、micro_move、fast_pulse、spread_imb。Binance 的两个 Cross Section 输入只在 Binance 拟合一次。Bitget 两个窗口独立等满 256 个成熟标签，半衰期 30 分钟。冷启动时不会用 Binance 分数伪装 Bitget 预测。

\(\displaystyle u_{\rm bid}={Q_{\rm bid,new}-Q_{\rm bid,old}+V_{\rm sell@bid}\over Q_{\rm bid,old}}\)

直觉是同价队列被主动卖单吃掉后，显示数量变化中还有一部分来自被动补量。bid 原有 10，成交 4，当前仍有 8，则净补量为 2，归一值 0.2。ask 同理，用主动买单解释。两侧差值限幅 ±2。只有观察到同价消耗时，正剩余量才列为 refill。

| 同一交易所 bid 与 ask 价格均不动 | Rotation | 需要关注的首腿 |
|---|---|---|
| bid 增、ask 减 | +1 | 先卖，RX 买回的 ask 可能变贵 |
| bid 减、ask 增 | −1 | 先买，RX 卖出的 bid 可能变低 |

Binance、Bitget 分开识别。每所须见过公开成交，两帧源时刻跨毫秒且相距不超过 500 ms，两侧数量各反向变化至少 10%，区间含两端毫秒无已送达成交。每自然秒仅首个合格事件计入。强度为两边变化率绝对值较小的一项，上限 1 后加 1，再乘方向。提示到本所下一帧或源时间后 100 ms 截止。报价落后于已收到的成交时跳过无法拆分的量。迟到成交使后续提示失效，保留已发出的决策。L1 不能还原订单身份、单笔撤单或做市商库存。

## 3　Binance RX 对冲价格风险

首腿买入对应索引 0，首腿卖出对应索引 1。令 D 为本地决策时刻，h 分别为 16 和 100 ms。当前价取 D 已收到的一档，终点取源时间不晚于 D+h 的最后一档。只有后续源时刻严格越过终点才学习。盘口最多 500 ms，待确认样本最多等待额外 2 秒。

\(\displaystyle Y_{\rm buy}=10^4{bid_D-bid_{D+h}\over mid_D},\qquad Y_{\rm sell}=10^4{ask_{D+h}-ask_D\over mid_D}\)

直觉是正数表示对冲成本上升。当前 mid 为 100，bid 从 99.99 降到 99.97，先买的首腿继续等待会少拿 2 bp。这里没有假设一定排到、能按显示量成交、或订单已经到达 RX。

\(\displaystyle \widehat Y=R+\operatorname{clip}(w^\top X,-10,10)\)

直觉是估计中心预测尚未解释的报价变化。若中心认为 bid 将下跌 0.5 bp，残差模型再预测 0.3 bp 恶化，输出为 0.8 bp。基准 R 按首腿方向转换 Binance 预测。100 ms 可包含已生效的分侧 SIP 增量。SIP 默认关闭。RX 风险预测不回写共同价。

| 回归输入 | 计算 | 归因字段 |
|---|---|---|
| 常数与 Binance 预测 | 截距、同窗口中心预测 | common_bp |
| 分所条件 | 实时偏离 g 限幅 ±15、参考侧特征、回归特征、Bitget 同窗口 Micro Trend | venue_bp |
| 逐笔行为 | Binance 与 Bitget 各自的净量压力和有向 Rotation 强度 | flow_bp |

\(\displaystyle X_{\rm role}=g(1-2p),\qquad X_{\rm response}=g\operatorname{clip}(a_B-a_V,-1,1)\)

直觉是看谁更可能追价。若 Bitget 贵 4 bp，Binance 更近的概率只有 25%，参考侧输入为 +2。回归系数为 0.25 和 0.50 时，回归输入为 −1。两个量都要经过学习才产生预测。参考侧要求上个闭合分钟与当前偏离同向且当前至少 3 bp，失效输入取零。

按标的、卫星所、时距分别拟合，bid 与 ask 共用一次 Cholesky 分解，两个输出各有系数。标签为 Y 减 R，训练限幅 ±10 bp，评估保留原始值。指数加权半衰期 300 秒，Gram 对角线上加 2.5% 的自身值和 1。常规训练起点至少隔 10 ms，调量事件到达立即入样。前 256 个成熟标签完成预热，此后每 16 个标签更新一次。连续 30 秒无成熟标签重置该头。所有起点先出分再学习。

**决策验证独立分组。** 普通报价、仅 Binance 调量、仅 Bitget 调量、两所同时调量分组计算误差。每组每侧只看之前已经出分并成熟的结果。至少 256 个起点且以 0.995 逐样本衰减的绝对误差同时低于报价不变和中心基准，才有 `validated=true`。该标记仅代表近期报价误差通过条件，不能代替独立交易收益验证。

### 同价调量的频谱和能量

[频谱](src/discovery/spectrum.rs)与[增量模型](src/discovery/risk/residual.rs)使用已收到的 Binance 一档。令 \(I=(q_b-q_a)/(q_b+q_a)\)，\(d_j=I_j-I_{\rm prev}\)。只保留买卖价格均不变的非零变化。同一源毫秒以当前已到达的最后一笔替换，期间观察过换档则跳过。源间隔超过 500 ms 重新积累。该序列保留成交与撤单共同引起的数量变化，不能据此识别某一做市商。原有双侧反向调量仍独立剔除已见成交。

设 \(t\) 为决策毫秒，\(j\) 为源毫秒，窗口均左开右闭。短窗取 33 ms 的 \(\sum d_j^2\) 和 \(\sum d_j\)。前者反映调量强度，后者保留方向。另在最近 1 秒的 \(n\) 个非零变化上计算

\[
 Z_P(t)=\frac{\sum_j d_j\exp(2\pi i(t-j)/P)}{\sqrt{n\sum_j d_j^2}},\qquad P\in\{50,53\}\ {\rm ms}.
\]

按此顺序取两个频点的实部、虚部与模平方。模平方衡量同方向冲击在该频点的相位集中程度。固定响应时延与持续周期需分开检验。非零点少于 4 个、能量不超过 \(10^{-16}\)、报价过期或无效时，整组特征缺失。定价对两个卫星所共享一次计算。

每个场所和时距在相同起点拟合两组残差 \(Y-\widehat Y\)。第一组用短窗两列，第二组加六个频域分量。两组沿用上文的训练和重置规则，不另加截距。输出 energy_worse_bp 与 full_worse_bp 均为完整预估成本，修正后相对中心的总偏移限幅 ±10 bp。原模型先预热，残差模型再积累 256 个成熟标签，随后按调量分组至少复核 256 次。每侧要求原模型先合格，完整预测的衰减绝对误差还须同时小于原模型、短窗模型、中心预测和报价不变。失败即沿用原估值。

## 4　如何影响报撤

共同价直接进入首腿机会和存续报价复核。RX 等待成本独立控制。未指定 --apply-discovery 时只记录 `waiting` 和 `alternative_value_bp`。显式启用时，只有未成交的新增库存 Maker 进入估值。原有价格、Funding、库存、限频、保证金、队列和成交复核仍然生效。16 ms 仅对照，100 ms 才能计入成本。

\(\displaystyle C_{\rm extra}=\max(0,\widehat Y-\max(0,R-s\,IVP+\max(0,-s\,\Delta_{\rm shared}))-B-L)\)

直觉是只扣尚未覆盖的等待风险。首腿买入取 s 为 +1，卖出取 −1。若风险为 4 bp，Binance 预测、IVP 和共同价不利增量合计已覆盖 1.5 bp，缓冲 B 为 0.4 bp，超出缓冲的 Conditional Markout 损耗 L 为 1 bp，额外成本为 1.1 bp。历史行为统计的组间差值不直接扣费。

\(\displaystyle V_{\rm alt}=w_{\rm size}\,f_{\rm fill}\,(E-C_{\rm extra})\)

直觉是只对预计成交份额计价。边际 E 已含既有损耗、同成压力和存续单容差。若 E 为 1 bp、额外成本 1.1 bp、权重为 1、Fill Fraction 为 25%，候选价值为 −0.025 bp。

- 分数过期、该组验证未通过或原成交格不足 200 个样本时，额外成本为零。只有原策略允许且显式启用时，才将候选价值用于报单和存续复核。同价原单沿用 FIFO 存在且存续至少 50 ms 的复核条件。价格已变化时走现有改撤检查。
- `MakerValue` 保留原撤单原因。`discovery_zero_crossings` 是评分由正转非正的次数，包含候选评估，不能当成撤单数。成交后的 `HedgeReview.waiting` 仅供归因。模型不直接转 Taker，不更换配对所，不影响减仓和紧急风控。
- 沿用二进制 `from_key`。按订单版本从 price.shared、`price.discovery`、`signals.maker` 和 `hedge_review` 取证。[pair_ledger.py](../../scripts/fair_cross/pair_ledger.py) 在 `signals.csv` 展开原方向、调量、补量、参考概率、回归、两种时距的预测与通过状态。三个贡献字段是限幅前的值，实际成本以 `worse_bp` 和 `discovery_penalty_bp` 为准。

### 可选频谱增量

默认只记录。令 \(K\) 为上式已覆盖的风险，\(C_0=(\widehat Y-K)_+\)，\(C_1=(\widehat Y_{\rm full}-K)_+\)。仅当同一侧在 100 ms 通过全部验证且原成交格至少 200 个样本时，生成 \(C_{\rm spec}=(C_1-C_0)_+\)。例如已覆盖 2.9 bp，原估计 4 bp，完整估计 5 bp，原模型扣 1.1 bp，频谱再扣 1 bp。两次合计 2.1 bp。完整估计回落到 3 bp 时，原扣费仍保留。

盘前开关 --apply-spectrum 要求 --apply-discovery 和已应用执行模型。新项只影响新增库存 Maker 的机会估值，不能批准 FIFO、修改 RX 深度额度、增加可执行量或直接发出命令。spectrum_value_bp 是扣完两层后的候选估值。spectrum_penalty_bp 也会在只记录时产生，实际是否生效看 spectrum_applied。spectrum_zero_crossings 仅计额外扣减使正边际降至零及以下的估值次数。

回放统计 rx[].spectral.matched 使用三个模型均有预测的同一批成熟标签。rotation 是其中发生调量的子集，qualified 是起点已通过独立验证的方向子集。每个分组依次输出买入和卖出首腿。误差与告警向量内部顺序为原模型、短窗、完整频谱、只在通过验证时取原模型与完整预测较高者。告警和实际恶化均以不低于 1 bp 计。实发改撤须另按订单核对。详见[同源回放与成本归因](../../../../tradfi_signal_research/research/spectral-risk/README.md)。

### 短时频谱、退量和外盘共用一次估值

[时频特征](src/discovery/spectrum.rs)与[条件预测](src/discovery/risk/localized.rs)使用同一个 Binance 行情流。按毫秒保留失衡变化，任一侧换价就跳过该增量。只累计已到达且未过期的数据。两侧同价退量独立计算，换价后不沿用上一档峰值。

| 可观察量 | 计算与边界 |
|---|---|
| 局部复投影 | 将同一秒历史分出相邻两个 160 ms 矩形窗，各算 50 和 53 ms 的复投影。实部和虚部按非零增量数与能量乘积的平方根归一。两频点平均模平方之差为 `power_delta`。至少预热 320 ms，每窗至少 4 个非零点且能量充分才估计，单窗不足按零计，两窗都不足则缺失 |
| Haar 对比 | 最近和上一段 32 ms 的平方和为 E₀、E₁，净增量为 D₀、D₁。能量对比为 (E₀−E₁)/(E₀+E₁+ε)，有向投影为 (D₀−D₁)/√(64(E₀+E₁)+ε)，ε 为 1e−16 |
| 局部状态 | 能量对比 ≥ 0.6 且功率差 ≥ 0.10 记为增强。两者分别 ≤ −0.6、−0.10 记为衰减。只有一项过线或方向冲突记为混合，其余为平稳。短窗只能刻画该频带的变化，无法分开相距 1.13 Hz 的两个频点 |
| 退量 | 按首腿方向看对应的 Binance bid 或 ask。当前量相对同价 32 ms 峰值回落至少一半时标记。实际对冲预算另按可见数量、步长和已占用额度核算 |
| 方向核对 | Binance 调量加该腿可用的 Bitget 调量取符号，Gate 腿只用 Binance。100 ms 同名美股中价同向变动至少 0.5 bp 才作确认。两个端点均须严格早于各自观察时刻，源报价年龄不超过 500 ms。缺失才可使用卫星所变动代替，并单独标为 `venue`。美股未动、反向或两所调量相抵时不算确认 |

短时模型和局部时域对照均拟合原预测的残差。时域对照有 9 列，含 33 ms 能量与净变化、Haar 两列、两侧退量、卫星所与美股变动、确认方向乘能量对比。完整模型再加 6 列短时复投影、功率差、功率差乘确认方向与两侧退量差之和。只有起点有固定一秒预测且终点标签成熟才更新。时距、场所和方向分别检验。验证再按四种局部状态及是否调量分组，至少 256 次历史检查，衰减绝对误差须同时优于原风险、长窗、局部时域、参考价和报价不变。

仅在增强或衰减时，且该侧退量或方向核对至少一项成立，才可选短时模型。原风险必须合格，固定窗预测必须可用。验证通过时用它替换上文公式的完整预测，`WaitingCost.local_selected` 记为真。否则沿用通过验证的固定窗或原风险。两窗共用一个 `spectral` 字段和一笔未覆盖成本。16 ms 只评价。深度预算不足、FIFO 未批准、减仓和紧急处理的路径保持原规则。

`rx[].localized` 的每组按首腿买、卖分别输出原预测、固定窗、局部时域与深度、再加短时谱的结果。`matched` 可拆成四种状态。`rotation`、`retreat`、`us`、`venue` 和 `eligible` 为可交叠的子集。`selected` 表示预测起点通过检验的方向。估值计数 `localized_ready`、`localized_penalized`、`localized_zero_crossings` 包含在对应的 spectrum 计数中。实际改撤取自订单流水。参见[短时谱、外盘与深度回放](../../../../tradfi_signal_research/research/localized-risk/README.md)。

## 5　运行与校对

[trial_plan.py](../../scripts/fair_cross/trial_plan.py) 对标记为 EQUITY 或 ETF 的配置自动生成分钟与行为清单。试跑包默认启用 shared_price 和有映射的 bybit_reference。--no-bybit-reference 只移除 Bybit。--no-shared-price 供独立 Binance 对照使用。直接使用手写的 `online.json` 需要显式配置 `discovery.assets`。文件缺少整个 discovery 节时仅关闭美股附加模型。`--no-discovery` 关闭美股附加模型，`--discovery-release` 选择盘前监督文件，缺省使用纯在线路径。`--apply-discovery` 还要求已应用执行模型并加载动作表。这些参数都不授予下单权限。

只读检查使用 `fair_cross --pricing online.json --events input.jsonl`。运行汇总的 optional_pricing.shared_price 按标的输出入选次数、权重和、绝对调整和以及同起点两套误差。included 和 weight_sum 按五路顺序。比较实际参与时权重需除以该路的入选数，按全时段比较则除以 prices。标准错误按标的输出 `models.discovery`。`pairs` 的顺序是 Bitget、Gate，`rx` 的顺序是 100、16 ms。`by_rotation` 的顺序是普通、Binance、Bitget、同时。`score` 按两侧记录未裁剪误差总和，`qualified` 是当时可通过验证的预测数量。限时运行的 `optional_pricing.discovery` 只汇总覆盖和通过次数。

运行环境可独立缺少外盘、Spot、Bitget 或 Gate。至少保留 Binance 和一家可比卫星所。首次校对先核实按时到达的成交、分钟覆盖和冷启动样本，随后看分方向误差与报价不变基准，最终以同一交易限制下的订单回放或真实配对现金流评估。行情预测误差和已成交订单损益分开列示。


## 6　离线校对

2026-10-07 的 TER、NFLX、SQQQ、AAPL 共 864,474 条历史行情。三所按 2、6、2 ms 代理到达，未加入 Spot 和 Bybit。734,187 次即时定价中 663,816 次形成有效预测，111,589 次多路共同参与。212 个可对照分钟的 Rust 和研究端参考概率最大绝对差小于 1e-12。

| 同一批 39,469 个 100 ms 起点，MAE 为 bp | Binance 当前 mid | Binance 预测 | 共同预测 |
|---|---:|---:|---:|
| 多所去 Basis 后的中位数 | 0.736 | 0.736 | 0.521 |
| Binance 未来 mid | 0.290 | 0.398 | 0.597 |

共同价对两个目标的表现不同。不能用共同价代替真正可成交的 RX 报价。独立公开行情样本中，Bitget 在 8,574 帧取得正权重并改变了首腿参考价，逐帧检查 Binance 的独立预测保持一致。均为开发期校对。

本地 Release 的合成检查每轮含三次定价、两次成交更新。128 轮批均值的 p50 为 9.47 µs，p99 为 9.75 µs，仅保留基础预测的对照为 4.52 和 4.89 µs。计时不含 IPC、网络、提交订单或序列化。独立分配计数测试覆盖预热后的定价、队列、估值和风险检查。
