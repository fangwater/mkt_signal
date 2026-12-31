# cross_tradfi：多交易所单核 monitor 与 engine

| 进程 | 核 | 作用 |
|---|---|---|
| `cross_account_monitor` | 38 | 所有交易所的账户私有流 → `account_pubs/*` |
| `cross_trade_engine` | 37 | `order_reqs/*`、`query_reqs/*` → 各交易所下单连接 → `order_resps/*`、`query_resps/*` |

用 `CROSS_EXCHANGES`（即 `--exchanges`）选择启用哪几家：`binance`（原生或 RapidX）、`okex`、`bitget`、`gate`、`bybit`。全部只做 USDT 合约。
IPC 的服务名和消息格式与单交易所版本相同，pre-trade 和 persist_manager 不用改。

## 线程模型

- 热线程只有一个，由 `--core` 绑定，跑所有交易所的 WebSocket 和 IPC，持续轮询，从不休眠。
- 日志、REST（含 TLS 和读取响应体）、DNS、RapidX 补数在其他线程，留在进程启动时的 CPU（`taskset -c 0-5`）。
- 单家出错、退出或 panic 时只重启那一家，间隔 5 秒起、最长 60 秒，稳定运行 5 分钟后重新从 5 秒开始。其他家不停。
- SIGTERM / Ctrl-C 正常退出。**引擎退出不会撤掉挂单。**
- 实现：`crates/runtime_common/src/hot_core.rs`、`src/bin/cross/`。

## JP 的当前状态

2026-12-27 04:35 UTC，Binance RX 只做 USDT 永续，`cross_account_monitor` 和 `cross_trade_engine` 使用相同的无借贷配置。`loan/info` 返回 `406019`，原来的借贷恢复一直缺少 `LoanInfo`。现已显式设置 `RAPIDX_EXEC_DISABLE_LOAN=1` 和 `RAPIDX_BINANCE_CASH_BUSINESS_TYPE=SPOT`。后者只控制现金路由，未启用现货交易。Gate、Bitget 不受影响。

- RX 仍需完成 `Assets`、`Positions`、`Accounts` 三类全量恢复。资产清单必须非空，每个币种必须明确报告零负债。若缺证据、出现债务或断线，风控需重新恢复。只有 `NORMAL` 的 Binance `Accounts` 会映射原生 `availableMargin`。
- `AccountRisk` 与 `RapidXFinancial` 通过 `account_pubs/*` 交给 `pre_trade --fair-cross observe`。面板每秒展示一次，`rx_recovery=true` 只说明新鲜风险字段可用。定价信号由 `handle_price(&Price)` 在策略线程处理，未通过旧双腿 `TradeSignal` 报单。详见 [Signal 和 IPC](../crates/fair_cross/STRATEGY.md#signal-和-ipc-分别在哪里)。
- 更新了监听和观察程序。交易引擎沿用现有二进制，加载新配置后仍允许接收 IPC 委托。04:40 UTC 核验三所零仓、无普通单和条件单。此次没有发送交易请求。

2026-12-27 01:06 UTC，`jp-meta-elvpn` 的 `~/cross_tradfi` 已将 `TRADE_ENGINE_READ_ONLY` 切到 `0`。先按交易所原生口径核清三所合约仓位、普通单和条件单，再仅通过环境脚本重启 `cross_trade_engine`。三所交易连接登录成功，独立核验引擎运行值为 0。账户监听未重启。早先的人工减仓走交易所接口，这次没有通过引擎发送测试单。

2026-12-28 06:18–06:21 UTC，JP 通过独立的 [Fair Cross 实时决策预览](../crates/fair_cross/TRIAL.md) 核对报撤路径。限时进程使用本地零成交 ACK，未创建交易或查询发布端，退出后没有常驻自动报价。引擎本身仍可接受 IPC 委托。`~/fair_cross` 的账户观察仍强制只读，Gate 账户权益停更时可使用既有 Query 服务补查。旁路的 `trading=false` 不表示引擎的开关值。详见[面板与部署边界](../crates/fair_cross/SERVERS.md)。

## 配置

- 工作目录必须有 `trade_engine.toml`，`local_ips` 至少两个。
- 必须设置独立的 `IPC_NAMESPACE`；`OPEN_VENUE`、`HEDGE_VENUE`、`EXEC_VENUE`、`EXEC_START_VENUE`、`VENUE` 必须为空。
- 启用的任何一家缺少 key时，进程直接拒绝启动。
- `TRADE_ENGINE_READ_ONLY=1` 时引擎只应答查询，拒绝所有订单。脚本默认就是 1，改成 0 才能交易。

```bash
cargo build --release --bin cross_account_monitor --bin cross_trade_engine
# 部署目录：两个程序、trade_engine.toml、env.sh（模板 scripts/cross_tradfi/env.sh.example）、
# key 文件（权限 600）、scripts/{lib,run,start,stop}.sh
scripts/start.sh [进程…]   # 不带参数时是 cross_account_monitor 和 cross_trade_engine
scripts/stop.sh  [进程…]
```

同一套脚本也管理 `persist_manager`、`pre_trade`、`trade_signal`、`viz_server`，需要时写出进程名。核在 `env.sh` 里设置。`TRADE_SIGNAL_NO_EMIT=1` 时 trade_signal 只记录信号，不发给 pre_trade。

同一台机器可以有多套部署：各用一个目录、`IPC_NAMESPACE` 和两个核，并设 `CROSS_PROCESS_SUFFIX` 区分 pmdaemon 进程名。启停脚本只认工作目录是本目录的进程。

- 一套部署的所有交易所共用 `trade_engine.toml` 的 `local_ips`，每把 key 都要允许这些地址。
- 同一个 Binance 账户换到这里之前，先停掉它原来的 account monitor：monitor 退出时会删除账户共用的 listenKey，另一个 monitor 的推送会断。

## okex-binance-cross-arb01

JP 的 `~/okex-binance-cross-arb01`：OKX 开仓（`okex_exec_trade01`）、Binance USDT 永续对冲（`binance_exec_spread01`），两腿都是 taker。核分配见 [core_allocation.md](core_allocation.md)。

- 两种策略按 `from_key` 区分：`arb_spread_1min|…` 是 1min 因子信号，其余是 `arb_spread` 价差信号。
- 1min 因子在 `~/cta-signal-1min` 单独运行，重启后要先回放约 15 分钟历史，这段时间没有 1min 信号。
- 因子进程、trade_signal、pre_trade 的仓位消息格式必须一致，更新时三个程序一起换。

## OKX TradFi 行情

`spread_pbs` 默认只发布有对应现货的 OKX 永续。`mkt_cfg.yaml` 的 `data_types.okex_tradfi_perps: true` 额外发布股票、商品、外汇等合约（2026-12-31 为 269 个，其中 212 个与 Binance 同名），订阅频道与加密币相同，含 `books` 深度增量。所有 `books` 请求每 50 个品种一批、间隔 150ms 发送：488 个品种的快照一起请求时，OKX 会在 0.3 秒左右重置连接；分批后同一条连接在 JP 实测稳定，不需要拆连接。只验证过 JSON 传输（`SPREAD_PBS_OKX_TRANSPORT=json`）。
同名不代表同一口径：`JDUSDT` 两边价格差约 2 倍，`OPENAIUSDT` 差约 10 倍，不能进交易白名单。

## 日志

每 30 秒：

- `hot thread passes=… p50 p99 p99.9 max`：热线程转一圈的时间，即新消息最多要等多久。`max` 变大说明有工作卡住了热线程。
- `<交易所> orders=… engine … total …`：`engine` 是引擎收到 IPC 到写进 socket；`total` 从订单创建算起。只有引擎有。

monitor 默认不打印逐条账户事件，需要时设 `RUST_LOG=info,account_event=info`。

## 历史验证记录

`cargo test --release -p trade_engine --test cross_engine --test cross_engine_rapidx -- --nocapture`：五家同核对本机模拟服务器，每家 200 单；Binance 原生和走 RapidX 各跑一遍。

- `engine` p50 约 12–16µs，p99 约 20–29µs（开发机，未隔离的核，不含 TLS）。
- 重启一家时，另一家最慢的一单约 0.2–4ms。
- 绑在热核上的线程只有一个。

2026-12-31 加入 OKX。04:17 UTC 在 JP 用 `okex_exec_trade01` 的 key 只读运行 45 秒（源地址 `172.31.35.228`，核 22、23，临时目录已删）：账户模式和单向持仓检查通过，两条交易连接和两条账户流登录成功，风险、余额、仓位事件正常转发。没有发送订单，真实回报和成交推送未测。

断网环境中，两个程序的启动、单家重试、绑核和 SIGTERM 退出已验证。

2026-12-24 起部署在 jp-meta 的 `~/cross_tradfi`，只读模式，最初启用 Gate + Bitget，key 来自 `bitget-gate-cross-arb01`：

- 两家的交易连接和账户流都登录、订阅成功，账户风险、余额事件正常转发。
- 热线程一圈：engine p50 1.8µs、p99.9 2.6µs、最大约 30µs；monitor p50 1.0µs、p99.9 1.3µs、最大约 0.2ms（不含启动后的第一个 30 秒，启动时约 125ms）。
- 2026-12-25 10:02 UTC 起加入 Binance（RapidX），仍为只读；RapidX 的交易连接和账户流登录成功。`local_ips` 两槽都是 `172.31.35.228`，原因见 `docs/jp-meta-elvpn_ip_binding.md`。
- 12 月 25 日的只读检查只覆盖连接与账户流，未测试实际报单和成交推送。

## 已知限制

- 启动或重启某一家时，建立 IPC 等工作仍在热线程上，会让其他家停顿几毫秒。
- 引擎重启期间发来的订单没有接收方，会丢失，由 pre-trade 按超时处理，与单交易所引擎相同。
