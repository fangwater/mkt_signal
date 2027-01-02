# sh_dev 创元 CTP

最后更新：2026-12-18

## 2026-12-18 创元按目标订阅行情和执行告警

12 月 18 日 07:55 冷启动后，Manager 已重新连接，行情登录仍在等待经反向隧道取得的
上期所主力名单。交易日 20261218 共记录 517 次主力 HTTP 请求失败。09:00 开盘后
郑商所 FG703 也无法执行。北京时间 10:05:54 本机主力隧道服务启动，10:06:02
执行端接收 revision 8380，10:06:03 FG703 买开 1 手成交。隧道此前中断的根因未确认。

20:01 用环境脚本的 `stop trader`、`start trader` 切换为下文的按目标订阅模式。
沿用 12 月 16 日的 trader 和 persist_manager，交易配置、策略和账户账本保持原样。
交易日 20261221 登录后，收到 17 个策略组的 revision 8380，重启前后 10 条持仓、
16 手及成本逐条相同，未结委托为 0。原配置、候选配置、切换前日志与账户快照位于
环境私有目录 `data/ops/target-md-20261218T1201Z/`。

10.61.10.32 的 `/mnt/data/fanghaizhou/cn-execution-watch-01`（2026-12-24 从 172.16.30.38 迁入）由 PM2 独立托管，避免与用户级 systemd 隧道同时停止。
只读检查用该环境的 `scripts/watch.sh check`，启停用 `scripts/watch.sh start --execute`
和 `scripts/watch.sh stop --execute`。状态在 `data/watch.json`，日志在 `logs/`。
程序源文件见 [cn_execution_watch](../scripts/cn_execution_watch/)。本机放置 `watch.sh`、
`watch.py`，环境根目录的 `python` 指向安装 psycopg 的解释器。私有 `config/watch.toml`
指定 `host`、`environment`、`source`、`viz_source`、`viz_port`、`manager_port`、
`dominant_port`、`cta_port` 和文件路径 `manager_env`、`notification_env`、`sender`。
`sh_dev` 创元目录的 `scripts/observe.py` 通过回环 Viz、日志和 HTTP 检查服务，不加载 SDK。

- 每 15 秒从 Manager 只读查询净目标，从策略状态取得各品种是否开市。交易时段比较
  执行端接收的修订号和每个开市品种的合约净仓，覆盖换月时目标归零的旧合约。
- 手工平仓后 Exec 以 `manual_close_held` 表示该合约只缺手工平掉的手数，此时持仓少于目标不告警。
  其他终端的开仓成交推送“手工开仓”，每笔一次，不受休市静音影响。
- 检查主力 HTTP、Manager HTTP 和交易端订阅。交易时段检查账户新鲜度与交易就绪。
  存在开市的持仓或非零目标时，用每分钟的 `md_latency` 检测整体行情停更，
  连续 100 秒没有新窗口后再观察 30 秒。单个合约缺行情导致的执行偏差由逐合约检查覆盖。
- 其余异常持续 60 秒后走国内期货钉钉通道，同一异常 30 分钟提醒一次，恢复后清除计时。
  投递失败 60 秒后重试。告警不改变交易状态。
- 所有品种休市时，Viz 快照异常只写日志、不推送：柜台盘后和盘前初始化期间 trader 会反复冷重启。
  工作日 08:45–15:15 和 20:45–21:05 照常推送；策略交易时段状态未知时也照常推送。
- 法定节假日按柜台登录返回的交易日判断：交易日跳过了工作日，则节前夜盘和跳过的日期按休市处理，
  不检查就绪、修订号、持仓和行情，Viz 异常不推送；隧道和服务检查照常。交易日及首次看到它的日期
  存在 `data/watch.json`。节前当晚柜台未登录成功时仍按工作日报警。

## 2026-12-16 夜盘关闭原生组合委托

cn-01 当晚 18:40 换装后，V（只有日频规则）按主力展期 `v2701` → `v2705`。21:00 起 ctaker 以
`SP v2701&v2705` 买入组合（第一腿平仓、`IsSwapOrder=1`、FAK）展期，21:00–21:29 报单 14 次全部被大商所拒绝：
`40035:已撤单报单被拒绝DCE:定单状态检查不合法`，其余品种的普通单腿正常成交。CTP 文档的大商所套利单、互换单示例
只用当日有效，未说明组合能否附加 FAK，原因待仿真确认。

12-15 的 `e25787ec` 已删除 `dce_spreads`，新增 `[exec] native_spreads`（arbmm `bc96a1c2`，默认 `true`），
创元设为 `false`：不登记组合合约，所有目标走单腿。21:42:52 停、21:42:56 启（环境脚本），ctp-trader
`fb255e9f…`，同时把 11-24 的 persist_manager 换成同源 `d1bc0f46…`：旧版把 `HotEvent` 中
`time_condition`/`is_swap_order` 两字节当作一个 `i32`，日志里组合委托显示为 305（`'1'` + 1×256），只影响显示。
21:43 `v2705` 卖开 1 手成交，21:44 `v2701` 买平 1 手于 4963 成交，V 展期完成。备份与回滚文件在
`data/ops/dce-spreads-off-20261216T134016Z/`。

## 2027-01-02 手工平仓上线

休市期间换装 `ctp-trader`，arbmm `e361dee2`，SHA-256
`51b6e331219a55db8df4e338289ef2c4f022356ab097faca9a65492759ac685f`，规则见
[native_exec](native_exec.md) 的 Manual close。相对线上旧版（`fb255e9f…`，`bc96a1c2`）国内执行端只多这一项。
持久化记录格式未变，`persist_manager` 不换；线上 `trade.toml` / `md.toml` 原样通过配置校验。
`sh_dev` 上 cn_futures 240 项库测试通过。旧程序和旧 `observe.py` 在
`data/ops/manual-close-20270102T082710Z/`。监控 `watch.py` 同时更新，旧版在监控目录
`data/watch.py.before-manual-close`。CN Manager 同日发布 `20270102T082757Z-manual-close`（`e2a6399`）。

- 起因：2026-12-31 11:11:00 手工卖平 IM2703 1 手，旧程序因其他会话的委托停止交易。当日 13:29 信号归零，
  所以 2027-01-04 开盘收到有效行情后应只做一次中间价内部对齐，不发委托。此项待开盘确认。
- 休市日柜台没有交易日，`ctp-trader` 每分钟冷重启，Viz 快照时好时坏；`watch.sh start` 会先自检，
  撞上快照过期就不启动，需在快照正常时重试，并用 `pm2 pid` 确认已启动。

## 2026-12-16 价差路由上线与只读费率查询

15:01（日盘收盘后）用环境脚本换装 `ctp-trader`，arbmm `d11e8d93`，SHA-256
`cca826ad8639b43cb614291ab51ed04499c7feb49a4033cc84012e63d5b7e887`。同时上线 12-14 部署后的
`90f5b91a`、`01a18d6c`、`afb7b79a`、`a22b22e2`、`e25787ec`（CTP ctaker 原生价差单路由，
大商所默认启用；五个商品交易所价差，上期所／能源中心 FAK/FOK；策略自选价差 FAK 或 FOK），
以及新的只读 `query_rates` 命令。持久化记录格式未变，`persist_manager` 不换；线上
`trade.toml` / `md.toml` 原样通过新程序的配置校验。`sh_dev` 上 cn_futures 232 项库测试通过。
换装前后柜台交易日 `20261216`，13 个持仓逐条一致，无未结委托；夜盘为价差路由首次实盘运行。

费率查询不再停机：`scripts/ctp_query_rates.py 交易所:合约 …` 经 `run/commands.fifo` 发送
`query_rates`，从 `logs/trader.log` 读结果，回执写到 `data/rate_queries/<UTC>/result.json`，
可直接 `cn-reference import-account-rates`。当日查到并导入 `hc2705`、`SA701`、`SF703`、`SH703`。
依赖 `[[symbols]]` 并要求停 trader 的旧脚本 `query_sn_rates` / `query_small_rates` /
`query_linear_rates` 与临时 `bin/ctp-trader-rates` 已退役。旧程序、换装前后状态和退役文件在
`data/ops/query-rates-deploy-20261216T064226Z/`。

## 2026-12-14 创元大商所组合持仓恢复

12 月 11 日 17:41（北京时间）启动对账将 `SPC j2701&jm2701` 当作普通期货校验，进程退出。
12 月 14 日夜盘只读查询确认组合与两条单腿同时返回，焦炭多、焦煤空各 1 手，
各自的 `CombPosition` 均为 1。处理规则见[持仓查询](ctp_trade.md#合约与交易所语义)。

本地 `arbmm` 基线 `be8fb987` 加本次修复编译，`sh_dev` 通过 212 项库测试和单独的官方 SDK 构造释放测试。
22:03 通过环境脚本启动创元 trader，沿用现有配置、持久化和 Viz。运行文件 SHA-256 为
`da0adf9db0488b9c9b71945551f9dfedea05765c9cbe7ea29c3e93656dd9c58b`。
旧程序、故障日志和测试结果保存在环境内 `data/ops/spc.m7ymWrFm/`。

交易日 `20261215` 启动恢复 14 个市场账本，对账 14 条单腿、0 笔委托。
截至 22:04，Manager 目标修订号 8227，5 笔成交、3 笔撤单，无未结委托。
15 条非零持仓与柜台成本逐条匹配。唯一目标差异为 `SF703` 空 1 手，目标 0 手，夜间只有日盘快照。

部署主机为用户指定的腾讯云 CVM `ssh sh_dev`，独立环境为
`/home/ubuntu/ctp_chuangyuan01`。使用上期技术官方 CTP 6.7.11，
`ctp-trader` 在同一个进程内接入 TraderApi 和 MdApi。

创元实盘以 `--connect --execute` 启动。执行端订阅 Manager gRPC，
按各策略的具体合约目标执行。`confirm_settlement = true` 使 Trader
在登录后查询柜台确认状态，并在当日尚未确认时调用 CTP SDK 的结算确认接口。
移除 `[exec]` 并关闭结算确认后，环境脚本以 `--read-only` 启动账户查询。

## 合约范围

创元实盘的 `config/md.toml` **同时省略** `shfe_dominant_url` 和 `[[symbols]]`。
合并运行的 trader 在 MdApi 登录后接受 Manager 目标，按需向柜台查询规则并订阅目标、
已有归因和待平持仓所需的合约。重连后按常驻目标重新申请。仍检查账户对账、行情订阅
回执、交易日、盘口、合约规则和交易状态。账户委托、成交和持仓查询覆盖全账户。

主力选择仍由 CTA 完成。仅在独立观察场景按需启用主力名单。再次给创元实盘添加
`shfe_dominant_url` 会使全账户行情就绪重新依赖主力查询。独立 `ctp-md` 仍需显式订阅。

2026-11-19 已通过完整空仓对账，将 Manager 的 `cn-futures-01-rb` 七个
小时因子绑定到 `SHFE:rb2701`。信号实例按组发布目标，Manager 按账户汇总并
经 gRPC 交付目标向量。创元已部署按 Manager 净目标和交易所下单规格确定委托
手数的版本。北京时间 10:04 核验 SDK 已确认结算，柜台完成 0 持仓、0 委托对账。
Manager 的螺纹净目标为 0 手，执行订阅已连接。

## Exec 策略账本与独立持久化（历史切换）

`exec-strategy-ledger` 分支把策略归因从 Manager 移回 Exec，持久化拆成独立
`persist_manager` 进程，与 crypto 一致（见[持久化说明](cn_order_persistence.md)
和 [Strategy ledger](native_exec.md#strategy-ledger)）。上线需同时满足：

- 环境内新增 `persist_manager` 服务，与 `ctp-trader` 同目录运行，写 `data/persist_manager`；
  两者设置相同的 `IPC_NAMESPACE`。`persist_manager` 先于 `ctp-trader` 启动。
- Manager 与信号发布端同版本切换：Manager 计划改为各策略完整目标，信号批次不再带 BBO。
- 切换时删除旧库（`data/persist_manager`）与 Manager 的旧同步副本，全部按新格式部署；新库只有
  `cn_uniform_orders` / `cn_trade_updates` 两张二进制表。Exec 账本为空，账户持仓整体是 `__unallocated__`。
- 创元账户的旧持仓归属已知策略：`ctp-trader` 对账完成后、Manager 开始下发目标前，用
  `assign_position` 命令按策略和成本价逐合约记入（见 [Strategy ledger](native_exec.md#strategy-ledger)），
  命令拒绝超出未归属余量的手数。其余未指定的持仓留在 `__unallocated__`，由内部对冲按 mid 转给目标策略；
  没有策略目标的合约会被 Exec 平掉。
- trader 日志（订单、成交、exec 决策、账本事件）改由 `persist_manager` 输出，环境脚本须一起拉起并收集它的日志；`ctp-trader` 进程内只剩业务线程与 SDK 线程。
- 交易 TOML 的 `idle_sleep_us` 改为 `poll`：独占隔离核用 `{ mode = "busy" }`，共享主机用 `{ mode = "sleep", idle_us = 64000 }`。
- 部署前在 `sh_dev` 运行 `cn_futures` 的 exec / algo / persist / runtime 测试；开发机只编译。

2026-11-20 夜盘完成切换（北京时间约 23:00）。切换前创元交易进程已在 17:24 收盘断线时退出，无未结委托。
sh_dev 上先运行 `cn_futures` 全部 188 项库测试并通过，再安装同一提交 `d978b86e` 的 `ctp-trader`、
`persist_manager` 与新环境脚本：`ctp_env.sh install` 新增 `ctp_chuangyuan01-persist.service`（CPU 3，
stdout 即 trader 日志），`start` 先起持久化再起交易，`IPC_NAMESPACE=ctp_chuangyuan01`；交易配置
`[ctaker]` 改为 `[exec]`，`poll = { mode = "sleep", idle_us = 1000 }`。旧库移至
`data/pre-exec-ledger-20261120T143221Z/`。对账为交易日 `20261123`、rb2701 空 1 手昨仓，随后
`assign_position` 以原成本 3007 记入 `cn-futures-01-rb-1h`。Manager 以 rebase 在新流水上重设锚点
（revision 34，分钟收盘 2997 估值）。云端导出器同步更新并重置导出状态，8811 Viz 同步更新。

2026-11-21 两项调整：启动恢复只读打开 RocksDB 时会留下 flush/compaction 线程，原先在业务线程上创建，
`placement_audit` 列出 `rocksdb:low` / `rocksdb:high` 两个入侵线程；现在恢复在后台 CPU 域内执行，线程落在 CPU 3，
审计为空。云主机部署把 `poll` 改为 `{ mode = "sleep", idle_us = 100000 }`（100 ms，上限）；同日 sleep 改为挂起在 SDK 回调队列上、事件到达即唤醒，行情与回报不再等 100 ms。周六 08:52 换装重启，
前置未开放时进程等待重连。

## 目标常驻执行（2026-11-23）

11-23 上午创元 TA 等合约有目标却未执行：10:00 一批目标下 AP、SA 成交后，SM 第三笔触发本地
`max_actions_per_second = 2` 被拒，Exec 全局 halt；10:15 的新目标落在盘中休息，60 秒 lease
在 10:30 开盘前过期。用户要求任何时候都直接执行推送仓位，午休（北京时间约 12:40）部署
arbmm `551831fc` 与 Manager `4658e51`：

- 目标无 lease、无交易日，直到新批次替换；Exec 重启后重新接收当前目标。无本地限速。
- 拒单或被扣住的单只暂停该合约，按 `retry_interval_ms` 重试；行情重连保留目标。
- 无合约白名单；准入不等费率查询和行情订阅回执，缺规则的合约单独等待并每秒补请求。
- 报单/撤单 SDK 结果不确定时只将该单标为未确认，3 秒后后台 `ReqQryOrder` 结算。
- `trade.toml` 删除 `max_actions_per_second`、`target_max_age_ms`、`contracts`；环境脚本不再要求合约范围。
  ctp-trader sha256 `98a532a5…`，persist_manager `00d7e73e…`；旧二进制、配置和脚本备份在
  `data/ops/no-lease-20261123T043717Z`。sh_dev 上 cn_futures 193 项测试通过。
- 易达 paper 随后同版本换装，见 [易达记录](sh_dev_yida_paper.md)。
- 13:30 开盘 9 笔中 8 笔一秒内成交；lc2701 买开 1 手被广期所以 40024（自 2026-09-22 LC2610–LC2709
  每次最小开仓 2 手，CTP 合约最小下单量仍报 1）拒绝，并按 1 秒重试被拒 141 次，13:33 停机。
  修复 arbmm `c6b776af`：交易所／柜台拒单后只退避该合约（从 `retry_interval_ms` 翻倍至 5 分钟，
  成交或该合约净目标变化时清零，同净目标的新批次不再重置）。CTA 的 `lots_per_rule` 改为 v1 每方向手数
  （`a97d7c5e`），可在配置中心 JSON／表单修改，保存后若目标变化立即推送；14:13 经配置中心把 LC 设为 2，
  Manager 确认 rev 84，lc2701 一笔买开 2 手成交。13:49 换装 ctp-trader `dbadc078…`（备份 `data/ops/backoff-20261123T054938Z/`），
  重启后 lc 拒单间隔按 1、2、4… 秒退避，其余合约均到达目标。
- 15:24（日盘收盘后、夜盘前）为 Manager 按交易日显示权益换装：`AccountFunds` 增加资金行交易日、
  `pre_balance`、入金／出金（arbmm `86b21d5b`）。ctp-trader `8d5ae252…`（`--features ctp-sdk`，
  SDK 桥接静态编入，官方 6.7.11 `.so` 仍运行时 dlopen）与同主机 Viz `78979c9b…` 同时替换，
  备份在 `data/ops/broker-equity-20261123T072328Z/`（含旧 `account-observation.bin`）。易达 trader 未换：
  其 `account` 恒为 `None`，帧编码不变，新 Viz 照常解码。重启后柜台就绪、11 个持仓合约，
  Viz `/account-funds/sh_dev_chuangyuan01_ctp` 返回交易日 `20261123` 资金；云端导出器
  `cn_futures_sync` 换装为 CN Manager `9a826b4` 并配置 `account_funds_url`，配置备份在
  `cn_futures_sync/run/backup-broker-equity-20261123T072328Z/`。
- 21:10 夜盘前补换装：17:23 收盘后 Trader 前置断线重连，`ReqAuthenticate` 返回 7「CTP:还没有初始化」，
  原代码按普通错误以状态码 1 退出（`Restart=no`），21:00 夜盘未运行（11-20 17:24 同因）。现在该错误按
  `ColdRestartRequired::VenueNotInitialized` 退出 75，systemd 60 秒后冷启动直至柜台初始化完成。trader.log 新增
  `trader_connected` / `trader_disconnected`（含原因码）、`trader_bootstrap_step`（认证、登录交易日、结算），
  `restart_required` 记录请求阶段与柜台错误文本，`runtime_stopped` 增加 `outcome` / `error` / `exit_status`。
  sh_dev 上 cn_futures 197 项测试通过；ctp-trader `7a476a0a…`，备份在 `data/ops/notinit-restart-20261123T131009Z/`。
  启动后交易日 `20261124`，ni2701 平仓，其余 10 个合约持仓与 Manager rev 106 目标一致。
  AP、SM、lc 无夜盘，交易日切换后 CTP 快照无有效价格；21:20 Viz 改为回退上一交易日分钟盘口，AP、SM、lc 恢复估值，见[易达记录](sh_dev_yida_paper.md)。

## 解除全部策略绑定（2026-11-25 夜盘）

用户要求解除 sh_dev 全部策略绑定并平掉创元旧仓。原先国内 Manager 只能增加组和成员，Exec 不平目标外持仓，
两者与 crypto 不一致，本次一并修复：

- Exec（arbmm `f1fe0fa5`）：目标未列出、但账户有净持仓／未完成委托／策略归属的合约按隐式零目标执行（同 crypto
  `SYSTEM_POSITION_CLOSE`），接纳时与每秒刷新时纳入；空名单目标合法，即全部平仓。易达同版本。
- CN Manager（`e9d408f`）：两步退役 `netting/stop`（停止并清仓，目标强制为 0 并立即下发计划）与 `netting/retire`
  （删除配置，仅限已停止且 Exec 账本为 0 的策略；组空则删组并撤销发布令牌）。国内账户绑定页开放两个按钮。
  线上库先执行 `scripts/apply_native_netting_retirement_schema.sql`，执行前 netting 表备份在
  Manager `run/cn-futures/migration/retire-20261125T135013Z/`。
- 发布端：Manager 已删除的策略不再发布，不再整组停发。

17:25 收盘后冷启动时成交查询返回错误 90「查询未就绪，请稍后重试」，原代码只对资金查询重试，以状态码 1 退出，
今晚夜盘未运行。修复（`65252002`）：其他查询的错误 90 按冷启动 75 退出。

21:50 起：换装前 sh_dev 上 cn_futures 204 项测试通过。Manager 先对两个账户全部 29 个策略执行 stop（创元 rev 367、
易达 rev 26），再换装 ctp-trader `11476985…`、yida-trader `d4f337c4…`（备份 `data/ops/retire-20261125T135134Z/`、
易达 `data/ops/retire-20261125T135447Z/`）后启动，两者以全零目标恢复。创元夜盘平掉 pg、hc、rb、sp，随后删除 12 个
已平策略（rev 379）；易达 9 个策略全部删除，名单为空（rev 35）。

郑商所夜盘 tick 的 TradingDay 是自然日（20261125）而非下一交易日，MD 层按“交易日不符的旧快照”全部丢弃，
Exec 夜盘从未交易郑商所。修复（`b3c63ff2`）：郑商所 tick 交易日早于会话交易日且更新时间在 20–23 点时按会话交易日放行，
15:00 日盘快照仍拒绝。22:23 换装 ctp-trader `08c064fd…`（sh_dev 205 项测试通过，备份 `data/ops/czce-night-20261125T142313Z/`），
FG、SA、TA 夜盘平仓并删除三组。

待处理：创元 IC、IM、AP、SM、lc 各组仍持仓（无夜盘），目标常驻为 0，下一日盘开盘后平掉，再对这 5 组执行 retire。易达账户在 Manager 范围外
的 10 个期货与 20 个期权旧仓不在 L1 订阅内，Exec 无行情，不会平。

## Manager 计划超过 16 KiB 后停止下发（2026-11-27 夜盘修复）

16:40 部署 29 品种名单（32 个成员 × 39 个合约）后，Manager 计划为稠密向量，约 19 KB，超过 Manager
`netting_plan.rs` 编码上限和 Exec `MAX_WIRE_SIZE` 两处 16 KiB 限制。每次下发都报
`manager_plan_transport_error`（`encoded message length too large … 16384`），Exec 一直停在 rev 1524 的旧目标上，
柜台与 Manager 目标不一致。两处上限都改为 8 MiB，覆盖 `validate_shape` 允许的最大形状（512 策略 × 128 合约，
测试 `the_largest_valid_target_fits_the_wire_limit`）；Manager 入站请求上限仍为 16 KiB。

22:10 换装 ctp-trader `d7e8601e…`（sh_dev 上 cn_futures 199 项、cn_futures_target 17 项测试通过，备份
`data/ops/wire-limit-20261127T141021Z/`）。22:16 Manager 换为 release `20261127T142000Z-3d7c4de+plan-wire-8m`
（仅替换 `cn_futures_web`，前端与 sync-server 沿用上一版），Exec 随即收到 rev 1923 并成交；rev 1941 时 39 个合约
全部与柜台一致。易达 trader 未换装（名单为空），绑定策略前须同版本换装。

`exec_quote_decision` 中的 `contract_rule_missing` 也出现在零目标、空仓、无需交易的合约上（这类合约不查费率），
不代表执行受阻。

## 操作入口

```bash
ssh sh_dev
cd /home/ubuntu/ctp_chuangyuan01
./scripts/ctp_env.sh status
./scripts/ctp_env.sh state
./scripts/ctp_env.sh stop
./scripts/ctp_env.sh start
```

所有启停通过环境内 Bash 脚本。`stop` 先归档日志，systemd 再发送 `SIGTERM`，
Rust 运行时排空 SDK 回报并关闭持久化写入。
`state` 只排队读取状态，响应留在私有日志。`status` 显示进程状态，
不将进程存活等同于柜台就绪。

Ubuntu 用户 systemd 服务为 `ctp_chuangyuan01-trader.service`，已启用开机启动和
user linger。组合进程在前置离线时等待 SDK 重连。资金查询超时、连续三次重试仍未
就绪，柜台连接或控制请求响应超时，或行情登录成功但前置尚未返回有效交易日时，进程排空审计后以状态码 75
结束，systemd 按 drop-in `10-cold-restart.conf` 在 60 秒后冷启动（与易达 paper 相同）。等待行情交易日期间，Viz 显示「等待行情交易日」。其他退出
保持 `Restart=no`。环境脚本根据 `[exec]` 选择运行模式，实盘配置要求明确的
来源和 Manager gRPC 订阅。

## 文件与资源

- 环境目录权限 0700；`env.sh` 和两份私有 TOML 权限 0600。
- `config/trade.toml` / `config/md.toml` 保存环境专属配置；凭据从 `env.sh` 读取。
- 官方库位于 `sdk/6.7.11/`；主程序为 `bin/ctp-trader` 和独立诊断工具 `bin/ctp-md`。
- Trader/Md 分别使用 `data/trade-flow` / `data/md-flow`，主库为 `data/persist_manager`。
- 交易记录保存在 RocksDB `cn_uniform_orders` / `cn_trade_updates`（只有这两张二进制表）；原始回报只在 `logs/trader.log`。停机前仅将 `logs/trader.log` 归档到 `data/stops/`。2026-11-18 核验新版只读对账后，清理旧 `data/events.jsonl` 和 12 份停机副本，释放约 34.5 GB。RocksDB 使用原库。
- 账户资金和持仓观察使用独立 IPC namespace `ctp_chuangyuan01`，接入创元独立的 8812 Viz；CTP／易达独立切换，不合并资金或持仓。

按该主机实际拓扑配置 NUMA 0、业务 CPU 0、Trader SDK CPU 1、
Md SDK CPU 2、后台 CPU 3。主机暴露四个不同 core ID，没有 SMT 兄弟。
现有易达 Viz 仍在 CPU 3；没有空闲的独立 housekeeping 核，也未修改
IRQ 或内核隔离设置，因此这次是只读接入部署，不宣称独占核或低延迟验收。
部署前易达 trader 已失败；本次更新其匹配当前 IPC 的二进制但不启动它，
通过环境脚本更新并重启现有 Viz。

## 发布与验证

程序在本地维护的 `arbmm` 工作树构建，上传临时文件后逐文件验证
SHA-256 并原子安装；远端没有编译。CTP 程序、SDK 版本检查、探针和
回归测试均只在 `sh_dev` 执行，本机只做静态检查和编译。

首次登录暴露两个问题，原始证据均已保留：

1. 初始全量合约目录约 2.94 万条回报，原 8192 队列不足。新环境的
   Trader/Md `event_capacity` 设为 131072，继续保留有界队列、完整审计和溢出停止行为。
2. 创元 Md 登录成功回调使用 `request_id=0`。仅在当前连接有一个待决
   登录时接受该响应，继续核对错误、响应存在性、交易日和完整订阅；
   不匹配的非零 ID、重复或未请求的响应仍被忽略。

`sh_dev` 上的 5 项行情状态测试和 2 项配置测试通过。官方 SDK 版本
检查通过；固定 release 的独立行情验证完成 6 个订阅并收到 6 条行情回调。
交易端认证、登录、合约、手续费、保证金、资金及两轮完整账户对账通过，
原生交易日为 `20261116`，当时持仓为空。行情原生时间保留，收到回调
不等于该时刻处于连续交易或价格刚发生更新。

私有本地收据：`data/ops/ctp_sh_dev_20261116T035821Z/`（Git 忽略）。
远端发布清单为 `data/deployment-manifest.json`；初次目录故障的配置
保存在 `data/initial-catalog-failure/`，行情修复前二进制保存在
`data/before-md-login-fix/`，原始日志在 `data/stops/`。

上期所扩展的私有收据为 `data/ops/ctp_shfe_20261116T045446Z/`。
远端 `data/shfe-subscription-catalog.json` 保存筛选依据和完整合约清单，
`data/shfe-md-validation.json` 保存独立行情验收，
`data/shfe-deployment-verification.json` 保存组合进程恢复及账户前后核对结果。
发布前归档日志，通过环境脚本停止原进程；新配置完整验证后再启动组合进程。
独立行情验收确认上期所 **238/238** 订阅成功，收到 238 个合约的当日
午休前快照，原生时间为 `11:30:00`；不将其称为盘中连续更新验收。
组合服务恢复行情就绪和完整账户对账，持仓、委托均为 0，与发布前一致。

## 冷启动文件描述符

上期所扩展时，已有审计库积累了超过 1100 个 SST 文件。原 RocksDB
无限表文件缓存会在冷启动时打开大量文件，随后原生 SDK 无法正常建连。
SSH 临时诊断的 `nofile` 软限制为 1024，直接报 `Too many open files`；
常驻 systemd 服务的软、硬限制均为 65536，系统文件句柄总量没有耗尽。

在 `sh_dev` 用相同 `nofile=65536` 做 MdApi 对照：低编号描述符下
243 个订阅正常；预先继承 1100 个描述符后无法建连。两份官方 SDK
均使用 `select`，该结果与其高编号描述符处理限制一致。没有修改
系统 `file-max`、Unix socket 队列或 systemd 上限。

`NativeStore` 现通过 `RocksDbTuning.max_open_files=128` 限制表文件缓存，
保留审计、订单、成交和同步 WAL。其他持久化调用者默认行为不变。
用包含 1204 个 SST 文件的原账户库冷启动，实际打开 48 个描述符、
最高编号 47，组合进程行情订阅恢复。没有删库或清除事实记录；
诊断时备份的 SDK flow 已恢复。

早期构造失败还遗留了本环境的孤立 IPC 静态描述符；核对无对应动态资源
及存活 CTP 进程后，仅归档并移除该描述符，未清理易达 Viz 的 IPC。
对照测试和冷启动记录分别位于远端 `data/md-fd-budget-diagnostic.json`
和 `data/fd-fix-preflight.json`。

最终常驻服务启动并完成账户对账后，打开 75 个描述符、最高编号 74，
`nofile` 仍为 65536。`sh_dev` 上 150 项 `cn_futures` 测试与 15 项
嵌入式持久化测试通过，2 项原有测试保持忽略；本地 runtime 持久化
调用方静态编译通过。本次没有提交订单或确认结算。

## 逐笔浮盈与独立 Viz（2026-11-24 午休换装）

北京时间 12:20 左右在午休期间换装（arbmm `c8607301` 及其后的 viz 取价修复），staging `staging-bytrade-20261124T041944Z`，
备份 `data/ops/bytrade-20261124T041944Z/`（旧 ctp-trader、persist_manager、ctp_env.sh、account-observation.bin）。
换装前 sh_dev 上 `cn_futures` 204 项测试通过，`--check-config` 通过；创元当时有 11 条持仓，Manager rev 189。

- ctp-trader `d4c2cb8c…`：CTP 桥接事件 952 字节，每 5 秒做一次只读持仓查询，发布 `position_costs`；persist_manager `a857fe2f…`。
- 本环境改用自己的 Viz：`ctp_env.sh install` 新增 `ctp_chuangyuan01-viz.service`，配置 `config/viz.toml` 只保留创元柜台，
  监听 `0.0.0.0:8812`（公网直连，L1 隧道、`cta_signal_port` 随之迁入）。云端导出器 `cn_futures_sync` 的 `account_funds_url`
  改为 `http://127.0.0.1:8812`（备份 `cn_futures_sync/run/backup-bytrade-20261124T041944Z/`）。8811 只服务易达。
- 重启后对账完成：`can_trade=true`，11 条持仓与换装前一致；约 1 分钟后 `position_costs` 11 行，开仓均价与柜台一致。
  午休时逐笔浮盈合计 −2,705 元，柜台盯市 +3,030 元；差异主要来自昨仓，例如 pg2701 开仓 5416，逐笔 −2,280、盯市 +300。

## 收盘断线后 MD 未就绪退出（2026-11-24 夜盘前修复）

17:24 日盘收盘断线后两次 `ReqAuthenticate` 返回 7，按 75 冷启动；17:26 第三次启动登录成功（交易日 `20261125`）、
对账完成，随后前置断开 MD。常驻目标每秒补请求合约规则和行情，`request_ctp_target` 只看账户就绪就调用
`subscribe_contracts`，MD 离线时 `ensure!(ready)` 报 `MD subscription acknowledgement pending`，以状态码 1 退出
（`Restart=no`），21:00 夜盘未运行。现在 MD 离线、登录中或订阅回执未齐时补订阅不做任何事，重连后行情订阅恢复为基线、
由每秒请求重新补齐；手工下单的 `prepare_ctp_contracts` 仍按未就绪拒绝。

21:18 换装 ctp-trader `e0f1b753…`（备份与故障日志在 `data/ops/mdoffline-20261124T131655Z/`），换装前 sh_dev 上 `cn_futures`
205 项测试通过。重启后交易日 `20261125`、对账完成；pg2701 卖开 1 手 5328 成交，11 个合约与 Manager rev 226 目标一致。

## 账户资金与五档快照

CTP 资金来自柜台 CNY 资金查询，展示权益、可用、可取、保证金、冻结、
持仓盈亏、平仓盈亏与手续费，持仓保留全账户事实。
资金查询有独立时间戳；超过 30 秒保留最后事实并标记延迟，
IPC 心跳不使旧余额变新。结算未确认不会使健康的只读查询失效。
明确的资金查询临时错误 90（“查询未就绪，请稍后重试”）在对应请求尚无资金行时
延时至少 2 秒重试，最多 3 次。首次命中后暂停报单，查询恢复后完成完整账户对账
和持久化，再进入交易就绪。离线和冷启动等待在 Viz 单独显示。认证拒绝、订单错误、
回报丢失或审计故障依旧进入原有异常路径。资金时间戳取最后成功查询。

本账户已收到具有买卖五档的 MdApi 深度快照；既有 238 个 SHFE 样本中，
各档存在正价格的合约数依次为 235／229／212／203／187。
这证明实际接入有五档快照，不代表完整逐笔委托、逐笔成交或全深度 L2。

## 2026-11-18 只读发布记录

2026-11-18 已在 `sh_dev` 发布按柜台交易日直连 HTTP 的版本（功能提交
`2eda27d7`）。`ctp-trader` 以只读模式登录，使用柜台的 `20261118` 请求
主力名单。本次收到 19 个上期所合约的订阅确认，实际名单与 HTTP 响应一致，
Trader 在同一交易日完成账户对账。

环境服务改用 Bash 启动和 systemd 停机，旧 Python 启动入口及生成的名单
文件移入发布备份。171 项原生回归在 `sh_dev` 通过，2 项忽略。运行验收、
二进制校验和及维护前备份在远端 `data/ops/dominant-http-20261118/`。
二进制由共享工作区构建，保留了已有的文件描述符上限修复。

2026-11-16 账户 IPC、资金面板和首次主力接入的历史记录保存在本地
`data/ops/ctp_dominant_viz_20261116T082201Z/`（Git 忽略）。

## 创元日终结算单采集

自 2026-12-02 起，`ctp-settlement.timer` 在外网 `sh_dev` 的用户 systemd 运行，工作日北京时间 20:45 收集结算，09:10 复核。程序入口在 `scripts/ctp_settlement/`，使用独立的只读登录，通过 `ReqQrySettlementInfo` 指定原生交易日。配置校验外网主机、经纪商、投资者、SDK 摘要和 Manager 来源身份。开发机与内网只允许编译 CTP 程序。

服务从 2026-11-19 起补缺，复查最近一周的结算单。原件按交易日与 SHA-256 留存在账户目录的 `data/settlements/YYYYMMDD/`。采集器核验正文的户号、日期、币种、收支、逐笔手续费以及期初至期末的资金等式，区分银期出入金、利息返还和手续费返还。来源专用上传凭据保存在主机私有文件中。验证后的回执通过现有回环隧道同步到 CN Manager；服务重跑时比较远端摘要，并补传缺失或有修订的回执。核对任务状态可使用 `systemctl --user list-timers ctp-settlement.timer` 和 `systemctl --user show ctp-settlement.service -p Result -p ExecMainStatus`。

发布目录包含用相同版本官方头文件编译的 `ctp-statement-query`、两个 Python 文件、`run.sh` 和两个 systemd 单元。采集器的私有 `collector.toml` 指定 `source`、`start_date`、`account_root`、`archive`、`binary` 和回环 `manager_url`。将 `external_machine_id` 绑定到已授权外网机，`sdk_sha256` 绑定到目标 SDK，`account_sha256` 为经纪商代码、一个 NUL 字节和投资者代码的 SHA-256。脚本读取账户已有的 `config/trade.toml` 和 `env.sh`；上传令牌只从 `config/settlement-upload.env` 中的 `CN_STATEMENT_UPLOAD_TOKEN` 提供。发布文件摘要核对后原子切换 `data/settlement-releases/current`。

## Viz 列出全部品种的因子信号（2026-12-25）

15:42 收盘后只替换 `ctp_chuangyuan01-viz.service` 的二进制（SHA-256 `cf080d99…`），交易与持久化进程未重启。
页面读取 19401 `/state` 的 `frequencies`，列出 21 个品种、106 条因子信号，含未持仓品种。
回滚文件在 `data/ops/viz-all-signals-20261225T154252/`。

## Viz 开平仓判断（2026-12-28）

15:40 收盘后只替换 `ctp_chuangyuan01-viz.service` 的二进制（SHA-256 `3eeb9e88…`），交易与持久化进程未重启。
每个品种列出均值与开平阈值的大小比较。回滚文件在 `data/ops/viz-decision-20261228T154007/`。
