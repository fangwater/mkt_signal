# fair_cross · 组合监控、订单归因与报单量

[配对、库存与收益](PAIR.md) · [交易策略](STRATEGY.md)

[真实行情 Shadow 联调与实单边界](SHADOW.md)

[JP 三所账户](http://13.115.227.29:4191/cross/fair_cross/) · [本机合成演示](http://127.0.0.1:18741/) · [本机订单归因](http://127.0.0.1:18742/) · [校验结果、截图与数量表](../../../../tradfi_signal_research/research/fair-servers/README.md)

本机两页可分别停止、重启。浏览器只连自己的服务。el_dev 的 `--demo` 使用五帧合成划转，jp-meta 的只读账户面板单独运行。归因端按 Run 隔离，历史公开行情的虚拟决策与合成成交分开列示。服务都没有交易、转账、查询账户、修改参数的接口。

```mermaid
flowchart LR
  A[脱敏账户与持仓全量快照] --> G[外部进程 · MarginGuard]
  G --> S[原子替换小型摘要]
  S --> V[viz-server · 每秒一次]
  D[合成快照 · 显式 demo] --> V
  V --> W[WebSocket · NAV 与联合风控]
  T[已关闭 Trade 与 Uniform 导出] --> C[离线启动核对]
  O[已封口 journal · 含决策和因子] --> C
  C --> R[analysis-server · 内存分页]
  R --> B[订单归因与 FIFO 配平]
```

两个服务都没有订阅交易 IPC。Rust 的 `watch`、文件读取和 JSON 只存在于独立的监控进程，离线配平与 Parquet 解析只在分析进程执行。无需修改或启动交易进程。两页均不引入外部字体、CDN 或统计脚本。

## 配对归因与逐笔库存

账户页点击「配对与库存」进入 `/cross/fair_cross/pairs.html`。该页只读已封口的 `pairs.json`，时间按北京时间显示。行情和交易进程不为页面构造图形，不引入同步锁。逐笔成交增量决定库存阶梯，账户 1 Hz 摘要只用于展示 NAV 与风控。

1. [成交采集](../../scripts/fair_cross/trial_fills.py)在封口目录读取 `session.json`、`trial.jsonl` 和签名 GET 模块 `read.py`。只有显式 `--read-account` 才访问账户。凭证通过受控账户环境注入，原始订单号仅在核对进程内关联。Bitget 使用 `createdTime`，Gate 在最近成交内按实际时间筛选，RX 对照组合、标的及交易归属。分页不完整、重复成交或归属冲突会拒绝生成。
2. [配对账本](../../scripts/fair_cross/pair_ledger.py)重新解码二进制键，校验决策与原始订单归属、库存序号、增量方向、共同单位与交易所逐单成交合计。新仓、反向、RX、强退分别验证场所和 ReduceOnly。`trial.after.json` 必须来自同次运行结束后的独立空仓核验。旧报告、委托 ACK 与重复累计回报均不生成成交。对账失败时不覆盖已发布账本。
3. `pairs.csv` 给出分组成本收益，`inventory.csv` 保留确认时点与共同数量，`signals.csv` 关联初报和每次改撤。`pairs.json` 只含分析字段。网关不发布账户核验、原始日志、签名工具或交易标识。仅在离线环境用以下命令复算。

```bash
python3 scripts/fair_cross/pair_ledger.py "$CLOSED_TRIAL" "$EXPORT"
python3 scripts/fair_cross/analysis_server.py --pairs "$EXPORT/pairs.json"
```

独立核账可向私有封口目录提供 `settlement.json`。它包含同一次运行号 `run`、开始前与结束后独立签名读取的时间 `before_us`、`after_us`，以及按 Bitget、Gate、Binance RX 排列的 USDT 余额变动 `delta_usdt`。仅在无跨期资金费且 RX 逐笔净额与 RX 余额变动精确一致时，确认其成交记录中的返佣。各所差额独立显示，不能相抵。

停机后若有人工 ReduceOnly 收尾，在同一私有文件中附 `sent_us` 和经签名查询、按人工订单号核过的 `fills`。每条只需 `venue, symbol, side, time_ms, qty, price, charge, rebate, liquidity`。账本核对原委托全部终态、逐笔只减仓、两所各自归零和末次签名账户核验。仅当实际成交数量全部匹配才接入曲线。相同毫秒的人工成交合成一个库存点，决策号留空，策略结束时的 `complete`、`flat_local`、`requires_query` 和原始日志保持不变。

可重复指定 `--include "$CLOSED_HISTORY"` 将独立封口窗口加入页面。历史账本须已核空仓且与主窗口及彼此不重叠。交易窗口菜单切换明细，各次运行独立统计，CSV 只导出主窗口。点击撤单分类可跳到该类决策，再次点击切换样本。

`CLOSED_TRIAL` 包含计划、封口日志、脱敏 `fills.json` 和最终核验。浏览器打开 `http://127.0.0.1:18742/pairs.html`。加上 `--journal` 或 `--export` 可在同一个只读服务查看订单演练与 Trade / Uniform。页面的「按时间」保留真实等待时长，「按成交」等距展开毫秒变化。箭头键可查看每笔确认时刻。周期表点击编号可单独核对一个标的，成交行点击决策号可检查信号门槛和 14 项价格贡献。点差、费用、资金费和返佣的计算见[现金流](PAIR.md)。

## jp-meta 的只读面板

[策略架构](STRATEGY.md) · [动态数量](SIZING.md) · [账户订阅](../../src/bin/pre_trade/fair_observer.rs) · [推送检查](../viz_server/src/bin/fair_cross_viz/accounts.rs) · [环境脚本](../../scripts/fair_cross/service/)

直接打开 [Fair Cross 三所账户](http://13.115.227.29:4191/cross/fair_cross/)。沿用 4191 网关的 Delist 登录。首次访问若跳到登录页，登录后重新打开上面的链接。无需 SSH 转发。网关使用 HTTP，仅通过可信网络访问。

[网关配置](../../config/nginx/fair_cross.conf) 在现行 `crypto_proxy_4191.conf` 中紧随 `delist_access.conf` 引入。`/var/www/fair_cross/` 发布账户入口、`pairs.html`、对应 CSS 与 JS 和脱敏 `pairs.json`。账户文件保留在私有运行目录。页面、快照、健康检查与 WebSocket 握手均要求登录，握手另验浏览器同源。网关验证后不向 Viz 透传登录 Cookie。静态资源及 WebSocket 均采用相对路径。

| 浏览器路径 | 上游 |
|---|---|
| `/cross/fair_cross/` | 已鉴权静态页面 |
| `/cross/fair_cross/pairs.html` | 逐笔库存、真实成交和信号归因 |
| `/cross/fair_cross/ws/fair-cross` | `127.0.0.1:18741/ws/fair-cross` |
| `/cross/fair_cross/api/snapshot` | `127.0.0.1:18741/api/snapshot` |
| `/cross/fair_cross/healthz` | `127.0.0.1:18741/healthz` |

[本地网关测试](../../scripts/fair_cross/test_gateway.cjs) 使用独立的本机 Nginx、合成数据和测试会话。`NGINX_BIN`、`FAIR_VIZ_BIN` 和 `CHROMIUM_BIN` 可指定程序位置。以 `node scripts/fair_cross/test_gateway.cjs` 验证无会话时拒绝读取、拒绝跨源连接、同源推送与静态资源路径。更新页面时同步上述三个静态文件并重编内嵌资源的 `fair_cross_viz`，修改路由时先运行 `nginx -t` 再平滑重载。单独回退入口时只移除 Fair Cross 的 include，保留其他路由及账户服务。

```mermaid
flowchart LR
    P[既有 cross_account_monitor] -->|account_pubs| O[pre_trade --fair-cross observe]
    O -->|Gate 权益停更时只发固定 GET 查询| Q[既有 cross_trade_engine]
    Q -->|仅匹配本次查询的回包| W
    O -->|有界 SPSC| W[独立写线程]
    W -->|1 Hz 原子替换| F[run/accounts.json]
    F --> V[fair_cross_viz --account-state]
    V -->|/ws/fair-cross| G[4191 网关 · Delist 会话]
    G -->|/cross/fair_cross/| B[浏览器]
```

`~/fair_cross` 的常驻进程是观察进程与可视化进程，各使用共享 CPU 0–5。`cross_tradfi` 的账户进程使用 CPU 38，交易引擎使用 CPU 37。自 2026-12-27 01:06 UTC 起，三所引擎允许接单。`observe` 仍强制只读，`trading=false` 描述此入口的权限。该字段不能用于判断引擎开关。`observe` 只打开现有 IPC，早于旧初始化入口分支，不触发启动撤单。环境脚本清理继承变量，只读取 RX 组合选择器。可视化服务不需要选择器、密钥或 IPC。两个进程都没有订单发送端。

### 读面板

- 顶栏显示 WebSocket 和当前画面的 UTC 时间。净值曲线只在浏览器内存中保留最近一小时收到的有效样本，可切换 5 分钟、15 分钟和 1 小时，移动指针可查看时点净值。缺口断开，断线重连或参考本金变化后重新积累。
- 分所卡片区分 Gate 与 Bitget 的首腿角色和 Binance RX 对冲角色。色条是权益占组合的比例。状态点只反映权益是否有效。RX 恢复数据未就绪、权益超时、负可用保证金和已知覆盖倍数不高于 1 均单独提示。面板不审批交易。
- 合约、订单号和交易所筛选只作用于明细。隐藏零仓默认开启。部分成交且未结束的订单同时属于“存续中”和“有成交”。暂停保留画面最多 60 秒，缺数或断线立即退出暂停。浏览器不写入本地账户历史。

### Binance RX 的恢复条件

`cross_tradfi` 只做 USDT 永续。RX 组合没有借贷权限时，`loan/info` 会返回 `406019`。在借贷模式下，少了这份回包，`LoanInfo` 始终未完成。JP 在[部署配置](../../scripts/cross_tradfi/env.sh.example)显式使用无借贷模式，既不申请借贷权限，也不把权限错误解释为零负债。

1. [Monitor](../../src/bin/rapidx_account_monitor.rs) 每 5 秒轮取一类完整快照，按 `Assets → Positions → Accounts` 循环。三个来源须全部完成，组合和交易所要匹配。资产列表必须非空，各币种须明确上报 `debt=0`。已报告的 `borrow`、`loan` 及账户级贷款字段也必须为零。断连后重新恢复。
2. [账户解析](../trade_engine/src/ltp_account.rs) 对 `NORMAL` 状态的 Binance `Accounts` 按 [RX Portfolio Overview](https://apidocliquidity.readme.io/reference/get-portfolio-overview) 取 `availableMargin`、`maintainMargin`、`validMargin` 和 `uniMMR`。只使用原生可用额，保留负值，缺字段留空。维持保证金为零时隐藏覆盖倍数，`999999` 是占位值。
3. [Observer](../../src/bin/pre_trade/fair_observer.rs) 在同一账户 IPC 收到 `RapidXFinancial`（4020）和 `AccountRisk`（4007）。只有恢复标志、Accounts 观测时间、财务发布和有效的原生风险数据均通过 60 秒检查，`rx_recovery` 才为真。断连、负债不明或只收到 `ratio_only` 时不展示可用保证金。若财务权益仍新鲜，仍可展示参考净值。

`rx_recovery=true` 只说明面板拿到了所需账户数据。开仓前仍须验证方向、账户全量对账、活单和在途预占、杠杆、压力后覆盖倍数与各所交易权限。WebSocket 和 1 Hz 文件不进入交易决策。

### Gate 空仓时的权益

实测平仓后 `unified.assets` 停更，30 秒的持仓快照仍在继续。持仓时间不能刷新权益。[补查](../../src/bin/pre_trade/fair_gate_equity.rs) 由 `--gate-equity-query` 显式启用，仅在写摘要的线程打开既有 `query_reqs/gate` 与 `query_resps/gate`。WebSocket 账户消费线程、交易策略和浏览器都不会发起请求。

推送缺失或超过 30 秒时，最多每 20 秒发送一次 `GateUnifiedUsdtAvailableSnapshot`，固定 `GET /unified/accounts?currency=USDT`。一次只等一笔，超时 5 秒，校验回包类型和请求号。只接收支持的多币种账户，使用 `refresh_time` 和 `unified_account_total_equity`，查询与推送按源时间选新，整行使用同一份数据。`locked=true` 时可用额记零，缺字段留空。查询覆盖倍数取 `total_margin_balance / total_maintenance_margin`，分母非正时留空。任何超时、解析失败或无效时间戳都不能延长旧数据有效期。此查询无订单操作，不将结果写进策略风控。

| 数据 | 口径与边界 |
|---|---|
| 账户权益 | 默认取 `BasicAccountRiskMsg.actual_equity_usd`。RX 原生风险权益不可用时，只在同一组合和 Binance 范围内取 `RapidXFinancial.equity_usdt`。这个历史字段名中的 `usdt` 容易混淆，实际值来自 `Accounts.equity`，是 USD 估值。USDT 数量不变时，估值也可能变化。参考净值汇总按 1 USDT 约等于 1 USD 处理。财务权益有效性取 `accounts_observed_ms`，不随心跳延长。`rx_recovery=false` 单独警示 |
| 保证金 | 显示该所同一数据源的可用金额、MM 和覆盖倍数。未知值留空。RX 财务快照不能代填保证金。页面不计算开仓许可 |
| 净值 | 三所权益均为正且各自不超过 60 秒才显示，合计权益除以参考本金 6,000。没有对申赎、在途划转或汇率波动做精确调整。权益可用与交易就绪分别判断 |
| 持仓 | 逐所按合约、方向保留最近记录，页面默认只列非零，可取消隐藏零仓。区分交易所更新时间与本机收到时间。后者含历史重发与周期快照，缺消息不代表空仓。每所最多 512 条 |
| 订单 | 按交易所、合约及原生订单号保留最近的累计量，不允许累计倒退或终态倒回存续。订单号以字符串传输。每所最多 256 条，优先移除最早终态。属于账户范围内的更新，尚不能区分所有策略归属 |

`GET /api/snapshot` 和 `/ws/fair-cross` 同源。`/healthz` 的 200 只证明三所参考权益可用。缺任何一路时返回 `partial` 和 503。3 秒只检查面板摘要发布，策略独立使用私有 WS 健康、恢复标志与分所风险事件。摘要超过 3 秒、格式错误、时间倒退、权益不一致时返回 `unavailable`，浏览器清空旧快照。发布端身份变化会清空对应所的本地缓存。SPSC 满或写线程退出时观察进程报错退出。RX 的现有 IPC 使用不可覆写队列，消费线程长期停顿仍会影响上游发布者，生产交易接入前须压力测试和验证隔离方案。

### 运行与回滚

在 `jp-meta-elvpn` 的 `~/fair_cross` 环境目录执行。以下命令分别用于校验、检查服务、停止、启动，勿与其他环境的脚本混用。状态正常时无需重启。

```bash
sha256sum -c SHA256SUMS
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:18741/healthz
```

停止只使用 `./scripts/stop.sh`。脚本只删除本环境登记的两个旁路，并用 pidfd 核实同一路径和只读命令，防止误停其他 `pre_trade`。启动只使用 `./scripts/start.sh`。它会检查文件摘要、原账户服务与交易引擎的进程身份、工作目录、三所配置、RX 路由、命名空间、合法开关值、监听端口和重名进程。引擎可为 0 或 1，旁路始终为 1。回滚时先停这两个旁路，再从已验证的完整发布包恢复程序、环境文件、脚本与校验表，逐文件校验后用相同脚本启动。无需动 `cross_tradfi`。不要以 `fair_cross --observe` 另开一套账户和交易引擎。

展示层用 `node scripts/fair_cross/test_state.cjs` 验证 64 位订单号、部分成交、持仓、NAV、快照失效和 WebSocket。设置 `FAIR_VIZ_BIN` 可指定本地已构建的 release 程序。只使用合成账户数据。

## 本机启动

在 `mkt_signal` 根目录按需分别运行。仅监听 IPv4 loopback。以下路径按 el_dev 上的目录结构解析。

```bash
cargo build --locked --offline -p viz_server --bin fair_cross_viz
target/debug/fair_cross_viz --demo
```

```bash
logs=../../tradfi_signal_research/research/fair-cross-pricing/order-control
python3 -B scripts/fair_cross/analysis_server.py \
  --journal "$logs/linked/journal" --journal "$logs/account/journal" \
  --journal "$logs/retain/journal" --journal "$logs/base/journal"
```

离线 journal 只需 Python 3.10+ 标准库。Parquet 路径额外使用 `pyarrow`。两者均支持 `--port`。在其他电脑看页面，可在浏览器所在机器上运行 `ssh -N -L 18741:127.0.0.1:18741 -L 18742:127.0.0.1:18742 el_dev`。浏览器使用本页顶部的两个本机链接，JP 账户面板有独立入口。

如果只有仓库自带的合成账户消息，可以创建一个临时 journal。此命令只走本地 replay。

```bash
cargo build --locked --offline -p mkt_signal --bin fair_cross
work=$(mktemp -d)
target/debug/fair_cross --replay scripts/fair_cross/account_synthetic.jsonl \
  --retain-original --run-id 2973 --audit-dir "$work/journal" --symbol XAUUSDT \
  > "$work/actions.jsonl"
python3 -B scripts/fair_cross/analysis_server.py --journal "$work/journal"
```

## 单手与单笔报单量

### 当前 Strategy 的动态量

详见 [SIZING](SIZING.md)。首腿通过 `Portfolio` 动态核准，单所可拿整批，两所共享承接。真实格式的订单表写入 `native_atoms` 换算的原生量。`fair_cross --replay` 配合 `--sizing` 可以单标的复核原生请求编码。两种入口都不发送真实委托。

### 仅固定 `--budget` 的单合约对照

[命令行](../../src/bin/fair_cross.rs) 的 `--budget` 是共同整数份的方向预算，默认 10，最小 2。[首腿与对冲](../../src/bin/fair_cross/paper.rs) 使用不同的数量规则。

$$
n_{\rm entry,v}=\left\lfloor \frac{\text{budget}}{2}\right\rfloor
$$

每家入选卫星所只拿自己的半份预算。预算为 10 或 11 时，每家新挂 5 份。只有一家通过时也只挂 5 份。同方向两所最多合计 10 份。冲突方向按本所优势选择。这里没有乘三倍杠杆。

$$
(Q_{\rm base}, Q_{\rm native,v})=n\,(b,\ c_v)
$$

一份对应 `base_per_lot` 个标的单位和 `native_per_lot` 个场所原生单位。Run 2973 的合成映射中，5 份代表 0.5 标的，Gate 为 10 张，Bitget 和 Binance 为 0.5 原生单位。用订单 2 可以看到换算。实际交易需使用当日合约规格、数量步长与最小名义额。**固定预算对照仍以共同份数编码，以上映射仅用于事后核对，禁止用该路径发单。**

$$
n_{\rm hedge}=|n_{\rm net}|-n_{\rm reserved,opposite}
$$

只补已确认净仓中尚未由反向委托覆盖的部分。例如净多 5 份，已有 2 份卖单在途，可再报 3 份。预留超过净仓会触发一致性检查。停止开仓后的 IOC 还需等待原委托终结及可用报价。

### 42 日组合回放

盘前先为各标的计算 `unit`。它是同一方向的计划用量，单位是共同标的数量。它和 Rust 的 `--budget` 没有直接换算关系。

1. [风险分配](../../../../cross_arb_tradfi/research/fair-portfolio/release.py) 根据历史波动、价格、最小量、收益与 Basis 协方差计算等风险贡献权重。以原始标的集确定规模，按目标权重换算数量，用波动预算限制并取整，得到初始量。
2. [容量缩放](../../../../cross_arb_tradfi/research/fair-capacity/capacity.py) 把全组合 Gross 目标设为本金的 3 倍，按原组合 Gross 限额等比放大。合约上限取三所最小值，步长取三所最大值，先校验该步长是各所步长的整数倍。
3. [盘前发布](../../../../cross_arb_tradfi/research/fair-turnover/study.py) 将结果写到 `symbols.txt` 第三列。[联合风控回放](../../../../cross_arb_tradfi/research/fair-maker/margin/portfolio_margin.py) 读取同一批数量，再对每笔委托动态缩量或拒单。

$$
U_i = \Delta_i \left\lfloor \frac{\min\{q_i^0\,(3E/G_0),\,C_i\}}{\Delta_i}\right\rfloor
$$

杠杆决定整个组合的缩放系数。2026-09-30 初始本金 200,000，Gross 目标 600,000，缩放系数 84.83428828。XAU 初始量 0.05，乘系数得到 4.2417，按 0.01 向下取整为 4.24。

$$
q_{\rm other}=\Delta\left\lfloor\frac{U}{2\Delta}\right\rfloor,\qquad
q_{\rm lead}=\Delta\left\lfloor\frac{U-q_{\rm other}}{\Delta}\right\rfloor
$$

单所通过时可以从完整的 `unit` 开始。同向双挂时两家共享它。AAPL 的 32.23 可以先拆成 16.12 和 16.11，第二家须在第一家预占后重新检查。若另一家已有挂单，只能使用剩余额度。

还有几层约束决定最终数量。首腿要满足 Basis 库存预算、Binance 同方向可承接的一档剩余量、退出能力及账户资金约束。联合风控再同时检查首腿、Binance 预留腿和组合 Gross。首腿预留 1% 容量余量，两腿都新增毛仓时按两腿占用，平仓不能越过零仓反开。各处缩量按相关腿兼容步长向下取整，最小量、名义额或其他审批不通过会拒单。

| 9 月 30 日，联合限开组 | 盘前 `unit` | 计划双挂 | Maker 初报笔数 | 初报中位数 | 实际最大 |
|---|---:|---:|---:|---:|---:|
| AAPL | 32.23 | 16.12 + 16.11 | 60,768 | 4.36 | 16.11 |
| XAU | 4.24 | 2.12 + 2.12 | 7 | 0.05 | 4.24 |

统计来自回放订单，剔除改单子版本、对冲和 Taker。XAU 当天仅 7 笔，不宜据此决定实盘规模。[逐日标的量](../../../../tradfi_signal_research/research/fair-servers/units.csv) 和 [9 月 30 日分所分布](../../../../tradfi_signal_research/research/fair-servers/maker_orders.csv) 可复查。以上两套数量逻辑都未接入自动实盘报单。

## viz-server

[服务入口](../viz_server/src/bin/fair_cross_viz.rs) · [冷端适配器](../../scripts/fair_cross/risk_summary.cjs) · [五帧样例](../../web/fair_cross/margin_demo.jsonl) · [上游账户与划转口径](../../../../cross_arb_tradfi/research/fair-maker/margin/README.md)

`--demo` 每 4 秒切换一帧，曲线画完整五帧，圆点标出当前帧。`--input` 只读本地小文件，每秒采样一次。两种模式互斥，文件缺失时不会替换成演示。WebSocket `/ws` 只向浏览器推送，慢连接跳过旧帧，发送阻塞超时后关闭。曲线最多保留 300 个采样点。`GET /api/snapshot` 返回当前状态，`GET /healthz` 在快照、净值与净敞口均可用时返回 200。触发限开仍可表示数据健康。

### 快照输入

冷端可用 Node.js 22 读取逐行全量快照，调用现有 `guard.js` 后原子替换摘要。适配器可单独停止。两个服务自身均不写入数据文件。

```bash
margin=../../cross_arb_tradfi/research/fair-maker/margin
node scripts/fair_cross/risk_summary.cjs "$margin" --stream /tmp/fair-summary.json < frames.jsonl
target/debug/fair_cross_viz --input /tmp/fair-summary.json --ttl-ms 3000
```

输入每行包含 `frame`、`units` 和可选的 `receivable`。`frame` 遵循上游完整协议，账户时间和账本时间均为 UTC 毫秒，三个账户按 Gate UA、Bitget UTA、Binance RX PM 的单向持仓处理。`units` 是归一后存续基金份额，初始 1，外部申赎由上游按申赎前净值调整。`receivable` 必须给出相同流水 `id`、`verified=true` 与已核验的 `net`，建议转账金额不能作为确权依据。摘要不下发流水号或账户明细。使用文件演示时，旧时间戳和停止更新的文件都会过期。连续运行须由外部快照源持续供给，重启适配器须恢复完整状态与未结流水。

| 指标 | 计算口径 |
|---|---|
| NAV | 三所含未实现盈亏的权益之和，加已扣未到的确权净应收，再除以存续份额。冻结时不额外加款，到账后只认余额。应收不明时净值留空 |
| Gross | 每标的按各所持仓和双向在途订单的最坏方向预占，除以压力后 Gross 上限展示占用率。划转应收不释放风险额度 |
| 净敞口 | 按标的合并三所带符号持仓后分别取绝对名义额再相加。缺共同换算价时留空，跨标的多空不互抵 |
| 覆盖率 | Gate 的 R 除 100，Bitget 以保证金除维持需求，Binance 读取 uniMMR。压力覆盖率还要扣减冻结和损失、计入附加维持需求 |
| 限制 | 本所额度、组合限开、降杠杆、接管和资金复核来自上游风控器。面板无审批能力 |

完整 JSON 摘要最大 16 KiB。`ts`、各所 `ts`、`book_ts`、`valid_until` 都要满足时钟和有效期检查。时间倒退、同一时间戳内容冲突、缺所、过期或摘要损坏会清除当前展示并标为未知。浏览器断线或 3.5 秒无心跳也会清除旧状态。上述规则只保护展示质量。**联合风控在研究回放中运行，Rust `fair_cross` 的真实报撤路径尚未接入，`--observe` 也不会自动产生这份摘要。**

## analysis-server

[离线索引](../../scripts/fair_cross/analysis_data.py) · [只读接口](../../scripts/fair_cross/analysis_server.py) · [订单版本与归因](ATTRIBUTION.md)

`--journal` 只接收有 `complete` 的封口目录。启动时核对文件长度、FCK、报价版本、累计回报、TradeLite 与 Uniform 二进制帧。成交时刻、方向、场所、订单、成交价格、标的增量、流动性角色和决策键必须一致。按实际生效的报价版本归因，撤单在途另记。按回报事件排序，同事件按成交时刻、原记录次序处理。费用按配平量分摊，负费用为返佣。缺费用或无法唯一对应时，整批不出配平净额。配平净额不代表总账户净值、撤单避损或因子独立收益。

`--export` 读取已关闭、覆盖完整订单周期的单策略 Parquet 导出。每个目录应只包含一个账户范围和一组不会复用的订单号。可重复传入不同目录，不跨目录拼接。

```bash
python3 -B scripts/fair_cross/analysis_server.py --export /path/to/closed/export
```

- `trade_updates.parquet` 取订单累计成交量峰值。只给 `trade_updates_unmatched.parquet` 会拒绝加载。
- `uniform_orders.parquet` 汇总正增量。两表分别按存储键去重，冲突拒绝加载。按场所、映射后标的、客户端订单号与方向核对，保留 64 位订单号。交易所订单号冲突、数量不符或缺少一侧的记录进入待核对。
- `quantity_map.json` 显式把 Trade 数量换成 Uniform 的标的单位。即使倍率为 1 也要声明。示例 `{"GateFutures:XAU_USDT":{"symbol":"XAUUSDT","base_per_trade_unit":0.05}}` 仅说明格式。未声明时不认定数量吻合。
- 该标准导出缺逐笔费用、可靠成交标识，Uniform 价格还可能是委托价。页面只给订单数量核对和已保存的 FCK 原因。完整因子、未成交撤单、真实费用与版本关联需要对应 journal。

启动完成后从内存查表，每页 20 条，新增文件需重新启动分析服务。建议按已核对的日或批次切分，内存随所加载的记录数增长。`GET /api/runs` 列出账本，`GET /api/rows?run=0&tab=orders&page=1` 返回决策列表。`tab` 可取 `orders`、`fills`、`pairs`、`issues`。`id` 取单条详情，`symbol`、`venue`、`order`、`action` 筛选列表。页首汇总始终覆盖当前账本。

## 复验

```bash
cargo test --locked --offline -p viz_server --bin fair_cross_viz
cargo build --locked --offline -p viz_server --bin fair_cross_viz
cargo build --locked --offline -p mkt_signal --bin fair_cross
node scripts/fair_cross/test_viz.cjs ../../cross_arb_tradfi/research/fair-maker/margin
(cd scripts/fair_cross && python3 -B -m unittest -v test_servers test_attribution)
```
