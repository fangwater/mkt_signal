# CTA 因子计算与仓位表

最后更新于 2026-12-29 UTC。

## Perp 信号配置

jp-meta 使用一个 `cta-perp` 程序和一个 `cta-factor-config` 服务。各账户分开运行，独立保存参数、
分钟数据、回执和审计。原有仓位与历史成交保留原始标识。配置目录为 `config/cta_perp/`。

| 账户 | 目录和进程 | Manager 策略 | 份数 | 5m / 15m / 1h | 本机配置端口 |
| --- | --- | --- | ---: | --- | ---: |
| RX01 | `cta-perp-s41` | `cta-perp-s41-bn-pos` | 0 | 68 / 63 / 89 | 19227 |
| RX02 | `cta-perp-top6` | `cta-top6-bn-pos` | 0 | 39 / 44 / 34 | 19226 |
| RX03 | `cta-perp-s41-btc-eth-sol-bnb` | `cta-perp-s41-btc-eth-sol-bnb-bn-pos` | 0 | 53 / 52 / 44 | 19228 |

S41 的 18 个品种共 220 条因子。RX03 按清单选取 BTC 89、ETH 14、SOL 37 和 BNB 9，
共 149 条。两套部署从同一份 `s41_symbol_deploy.json` 读取因子，各自独立计算。
Top6 沿用原有 `top6_symbol_deploy.json`、Manager 标识、持仓和 Kafka 配置。
三个策略固定使用仓位算法 v4，不能切换：每条因子按清单指定的 C14、C30、RA2 或 RA3 算出仓位，
乘波动缩放 `clip(0.5/vol, 0.3, 1.8)`，再按品种跨 5m、15m、1h 等权平均。连续引擎取当根缩放，
RA 取下一根缩放。参考计算见 `docs/reference/` 下的两个单品种脚本。其中 S41 脚本的 `mode` 只在缓存
未命中时更新，跨 UTC 日后的第一根 bar 会让部分 RA 因子用错日收益口径；实现按每条因子自己的库取值。

S41 从 2021-01-01 UTC 读 H5 和逐日文件至 2026-12-24，在线保留 176 个完整 UTC 日和当日分钟，
12 月 25 至 27 日用 Binance Tardis 逐笔成交和增量盘口按清空口径补齐，成交分档用 11 月整月阈值。
Top6 使用已核验的 110 天窗口。部署前核对历史文件哈希、UTC 连续分钟、行情接续和各频段因子。
运行时从 Kafka 重放盘口，跳过已落盘分钟，断档即报错。追上启动时的末端、全部品种已计算完
当前收盘边界且行情新鲜时才按开关发布。预热期间不会发送历史目标。

在本机执行 `cargo build --release --bin cta-perp --bin cta-factor-config`。
每个环境安装同一版 `cta-perp`，二进制按进程命名。环境内用
`scripts/cta_perp_process.sh start` 预演，核验后加 `--execute`。使用
`--config config/<profile>.toml --once` 可在独立分钟快照上离线验算。
只从当前环境读取发布地址和权限，地址限定为本机 4191 的 Manager API。

可调参数只有两项，存在本机 Redis，信号进程每 2 秒读取，`<env>` 是 TOML 里的 Kafka `group_id`
（`cta-perp-s41`、`cta-top6`、`cta-perp-s41-btc-eth-sol-bnb`）：

- `<env>:cta_v4:symbol_max_pos_u`：`{"BTCUSDT":1000,...}`，目标系数为 1 时该品种持有的 USDT。必须包含本策略
  全部品种，0 表示平掉该品种。系数绝对值最大 1.8，Exec 的单品种上限要按 1.8 倍留足。
- `<env>:cta_v4:thresholds`：`{"open_long":0.9,"open_short":0.1,"close_long":0.3,"close_short":0.7}`，
  RA2、RA3 的开平分位，严格比较，先平后开。不存在时用这组研究默认值。C14、C30 没有阈值。

目标数量 = 系数 × `symbol_max_pos_u` / 该品种最短因子周期的最近完整收盘价。信号端没有最小调仓金额，小额差异由
Exec 的 `target_tolerance_usdt` 和交易所最小下单量处理。参数缺失、无效或 Redis 不可用时暂停发布，
Manager 保留上次目标。数量只由分钟历史和参数决定，进程不保存持仓账本；旧的 `positions.json`、
`holdings.json` 不再读取。

按环境名访问 `/cta/<环境名>/config/`。网关生成器的 `--perp` 为每个账户配置独立的
Manager configure 鉴权。服务用重复的 `--perp-config` 加载各自的 TOML。
页面 `web/cta_factor_config/perp.html` 只能修改 `symbol_max_pos_u`、四个阈值和账户最大杠杆，并显示各品种的
系数、目标数量和发布状态。两个 Redis 值一起写入，保存时校验版本并记录参数审计。因子清单随版本发布，
不能在线修改。停止策略使用 Manager 的份数和停止并清仓操作。

### 用 Tardis 校对成交

`lgq_backtest_verify` 从 Tardis 逐笔成交和增量盘口重建分钟，用线上 v4 引擎和额度算目标，按信号 bar 收盘后
3 分钟 VWAP 成交，输出汇总、分频段、分品种三张 PnL 图（`report.html`）和 CSV。手续费默认单边 0.0002。
`--live-config` 目录放 `<环境名>.json`（两个 Redis 值和 Exec 的 `target_tolerance_usdt`）、`market_rules.json`
和 `amount_thresholds.json`。S41 预热从回放起点前 134 天起结果不再变化，110 天不够。

### 盘口快照口径

Perp 默认与 lgq 的研究数据一致：收到完整快照（任一侧超过 20 档）就清空旧盘口再写入。`cta-perp` 的 TOML 写
`merge_book_snapshots = true`、`cta-perp-minutes` 和 `lgq_backtest_verify` 加 `--merge-book-snapshots`，
可切回只合并。Prep 和 Spread 不受影响，仍然合并。2026-12-02 的 18 个品种，清空口径的全深度金额和档数与
lgq 分钟文件完全相同。

线上 Kafka 目前不带快照：2026-12-27、28 日抽查约 27 小时、3.6 亿条盘口更新，`is_snapshot` 全为 false。
因此这个默认值暂时不改变实时结果，实时盘口仍只在 UTC 零点截到每侧 1000 档。2026-12-01 至 27 日按实盘额度回放
的净收益（USDT）：

| 分钟历史 | S41 | Top6 | S41 四品种 |
| --- | ---: | ---: | ---: |
| 全部清空口径（lgq） | 1203 | 272 | 170 |
| 当天合并，之前清空 | 1212 | 232 | 172 |
| 当天和前一天合并，之前清空 | 1207 | 247 | 169 |
| 12 月全部合并 | 1041 | 89 | 179 |

## 券池维度

Prep 和 Spread 现在按 `strategy_group × symbol_group × 市场 × interval` 维护独立策略。
券池使用英文名称 `top-5`、`top-20`、`last-20`；它们是显式成员清单，不会自动按市值排名。
同一标的可以出现在多个券池，各券池分别维护规则、开关、额度、开平仓阈值、仓位账本和
Manager 归属。比如 `cta-top-5-prep02-bn-1min-pos` 与
`cta-top-20-prep02-bn-1min-pos` 是两个策略，公共因子计算仍只进行一次。
带券池的 Spread 可使用 `cta-top-5-spread01-okx-bn-1min-pos`；当前 Spread01 按用户要求不设券池，
使用 `cta-spread01-okx-bn-{1min,5min,15min,1h}-pos` 四张表。

每个计算进程的组合目录内新增 `symbol_groups.json`，直接接受组名到完整 USDT 币对数组的 JSON：

```json
{
  "top-5": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT"],
  "top-20": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "BNBUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT", "ETCUSDT", "DOTUSDT", "BCHUSDT", "FILUSDT", "NEARUSDT", "AXSUSDT", "ATOMUSDT", "AAVEUSDT", "TRXUSDT", "UNIUSDT"],
  "last-20": ["1INCHUSDT", "EGLDUSDT", "YFIUSDT", "KNCUSDT", "RSRUSDT", "KAVAUSDT", "ZENUSDT", "QTUMUSDT", "BELUSDT", "RLCUSDT", "DASHUSDT", "KSMUSDT", "ZRXUSDT", "IOTAUSDT", "ONTUSDT", "BANDUSDT", "SKLUSDT", "IOSTUSDT", "BATUSDT"]
}
```

组名以小写字母开头，长度 1–32，仅含小写字母、数字和 `-`；`all` 保留给未限定券池的旧配置。
组内不接受重复标的，组间可以重叠。组合顶层设置 `"symbol_group":"top-5"`，
规则和逐币阈值覆盖必须属于该券池；不属于券池、引用未知组或删除仍被引用的组都会拒绝保存。
新增券池不会自动生成交易规则。原来没有 `symbol_group` 的 Prep01 / Spread01 配置
在页面标为 `all`，保留原策略名与账本归属。已有带 `signal` 的组合不允许原地修改券池。

页面在策略组旁增加券池选择，可分别切换频段；未配置的券池频段以空规则和关闭开关开始，
填写规则后保存。折叠的“券池定义 JSON”支持校验和保存。定义、规则都通过整份清单校验、
共享文件锁和内容摘要处理并发冲突；Prep 与 Spread 分别保存定义，各自热加载。
Delist 的只读清单和备份也包含券池定义。

2026-11-09 按用户要求，RX03 / Prep02 的整个1min频段已下架：三个券池共58条规则移除，
三条 Manager 绑定删除，原策略目标清零并执行完成。保留六条5min/15min绑定及41条规则；
RX01 / Prep01 1min 保持。22条低于交易所最小下单量的真实分仓尾量约35.33U仍保留历史归属，
无活动委托或批次。仓库内三份 Prep02 1min 模板同步移除；1h 参数按用户标准清单独立维护。
详见 [RX03 1min 下架回执](../artifacts/cta_rx03_1min_retirement/README.md)。

2026-11-04 用户清单已写入 Prep02 模板并部署到 JP。20 项输入中两个空标的项不展开，
跨券池重复规则分别保留；12:11 UTC按用户要求删除ICX的3条规则后，
现为99条规则、9张表（3券池 × 3频率）。`last-20`保留名称，成员现为19个：

| 券池 | 1min 规则 | 5min 规则 | 15min 规则 |
|---|---:|---:|---:|
| `top-5` | 5 | 2 | 7 |
| `top-20` | 27 | 0（保留空策略） | 10 |
| `last-20` | 26 | 5 | 17 |

文件名示例 `top-5_prep02_binance-futures_1min.json`。所有模板发布开关为 false，
金额和阈值沿用原 Prep02 同频段配置。原三张未分券池的 Prep02 模板已替换；
Prep01三张及Spread01一张保留，总计13张活动表，Prep现为404项共享计算。
线上保留发布前实际参数：九个Prep02均开启、每规则100U、RX03 shares=1及原grid模板；
Prep01 / Spread01参数保留。09:47:31.222 UTC完成存量分仓，10:45 UTC核验两worker
回放与发布确认完成、执行端position_ready=true。历史盈亏不重写，归属守恒校验通过。
12:11 UTC已从Prep两份规则与Prep/Spread券池定义清理ICX，计算408→404，代次和进程保持；
ICX实际仓位与挂单为0。部分Prep窗口仍未就绪，Spread50项均就绪。
RX03九条grid/shares=1绑定正常，真实新策略成交已确认，全部分仓总量与交易所一致，
无未完成执行行、活动批次或委托。见 [ICX清理与RX03核验](../artifacts/cta_icx_cleanup_20261104/README.md)。
部署回执见 [九策略上线记录](../artifacts/cta_symbol_groups_20261104/README.md)。
用户已确认自动迁移口径：唯一匹配的旧规则直接归组；跨券池重复的旧规则等分数量和入场金额，
总仓不变。历史盈亏保留在旧策略，切换后按九个新策略统计。空策略保留身份和零目标，
不会自动补齐规则。`cta-symbol-group-migrate` 会准备信号、Exec 和 Manager 的迁移包，
详见 [券池迁移](cta_symbol_group_migration.md)。工具本身不执行线上切换。

CLI 替换券池定义默认仅预览；加 `--execute` 才写入当前进程的组合目录：

```bash
cta-prep-binance-futures --config config/cta_prep_binance_futures.toml --put-symbol-groups /path/to/groups.json
cta-factor-spread --config config/cta_factor_spread.toml --put-symbol-groups /path/to/groups.json
```

## 按频段维护仓位表

因子计算继续共享输入与预热状态，仓位和 Manager 归属按 `strategy_group`、`symbol_group`、市场与频段独立。
同一进程可同时维护 `prep01` / `prep02` 或 `spread01` / `spread02`，每组有自己的
因子规则、NQ 条件、开平仓阈值、USDT 额度及各频段 `signal.enabled`。例如：

| 仓位策略名 | 频率 | 单份 USDT 配置 |
|---|---|---|
| `cta-prep01-bn-1min-pos` | 1min | `binance-futures_1min.json.signal.max_pos_u` |
| `cta-prep01-bn-5min-pos` | 5min | `binance-futures_5min.json.signal.max_pos_u` |
| `cta-prep01-bn-15min-pos` | 15min | `binance-futures_15min.json.signal.max_pos_u` |
| `cta-spread01-okx-bn-1min-pos` | 1min | `cta_factor_spread/okex-futures_binance-futures_1min.json.signal.max_pos_u` |
| `cta-spread01-okx-bn-5min-pos` | 5min | `cta_factor_spread/okex-futures_binance-futures_5min.json.signal.max_pos_u` |
| `cta-spread01-okx-bn-15min-pos` | 15min | `cta_factor_spread/okex-futures_binance-futures_15min.json.signal.max_pos_u` |
| `cta-spread01-okx-bn-1h-pos` | 1h | `cta_factor_spread/okex-futures_binance-futures_1h.json.signal.max_pos_u` |

组合文件名必须与 `name` 一致；用 `prep02_binance-futures_1min` 等名字区分同频段配置。
每份 JSON 显式填写 `strategy_group`（1–32 位小写字母、数字或下划线，以字母开头）。
Manager 策略名为 `cta-<strategy_group>-<市场缩写>-<频段>-pos`，Spread 增加参照市场缩写。
同一策略组/券池/市场/频段只允许一份带 `signal` 的组合；不同组可同时配置同市场同频段。
同一组可包含 1min / 5min / 15min / 1h 四个 Prep 频段，Spread 支持相同四个频段。
两个计算进程各持有自己的单实例运行锁。
共享完整因子 ID 的定义必须一致；各组可以有不同符号权重、NQ 门槛及交易参数。

每个 symbol × factor / NQ 规则仍独立开平仓、冻结入场 qty、持久化和观察；
现有 v0/v1 算法选择保持。发布时将本频段所有子仓位按币种相加，向 Manager
一次提交该策略的完整绝对目标表。不同频段分别发布，不在信号层互相抵消。
Spread 的方向腿和对冲腿按各自 venue 分别求和，保留已退出规则的两腿库存。
删除最后一个 Prep 规则仍显式 clear；从 Spread 整体移除币种仍对两腿发布 taker clear。
某因子退出只撤销自己的贡献，不会清掉同币种其他因子的目标。

USDT 额度仍按当前单份口径使用：v0 每条规则一份，v1 每个标的一份，
Spread 每个 symbol × factor 一份；不是整个频段共享一个总金额上限。
修改某组某频段的额度只影响该表之后的新开仓。Manager 按组及频段的独立策略身份
配置跟随份数、观察成交、PnL 和资金费；内部子仓位明细继续留在信号状态和日志。
停用或删除一组不修改其他组的仓位与配置；只要仍有一组引用，因子计算就继续。
已有仓位组合不允许原地修改组、市场或频段，须建立新的组合并明确处理原归属。

仓位表由因子进程内的 `cta_factor_calc::positions` 模块维护，不再启动独立
`cta-signal` / `cta_*_signal` 进程。Prep 进程持有各策略组配置的四个频段表，Spread 进程
持有各策略组的 OKX–Binance 1min / 5min / 15min / 1h 表。仓位直接读取当前有效计算代次的结果，无需通过
IPC 订阅自己的因子流；原因子 IPC 仍可供其他只读消费者使用。

每张表在 `<history_dir>/positions/<仓位表名>.json` 持久化完整组合、子仓位、
最后决策时间及退役状态；状态先原子写入并 fsync，再向 Manager 提交完整目标。
`<history_dir>/state.json.position_tables` 包含当前仓位表、目标及投递状态，
`positions_error` 单独报告仓位故障。配置页只维护参数和因子 JSON，不展示仓位表。
备份会包含这些持久化表；子仓位变更记录写入同目录的 `.events.jsonl`，Manager
成功投递记录写入 `.deliveries.jsonl`。仓位决策和目标提交每秒检查一次。

首次历史预热以及候选回放都不改仓；新代次接管时更新决策边界，只处理之后的
新 bar。控制参数即时按统一组合读取，新增或改定义的因子在当前有效代次尚不
包含相同定义时暂停该表决策与发布。暂停发布保留子仓位，不生成模拟仓位。
移除 `signal` 或删除组合时以原表名发布清零目标，持久化后持续重试，直到
所有 Manager 确认后才完成退役；重启恢复尚未完成的清零任务。
Spread 因子与 NQ 使用同一根最新封闭 bar；NQ 不额外滞后，入场价差仍使用上一根 bar
（1min 取前一分钟，1h 取前一小时）。上一根价差来自同一个
计算代次保存的前值。依赖缺失最多等待 5 秒，之后仍允许因子退出。

切换部署须先停旧独立信号进程，核对并明确迁移旧因子策略的账本、目标和
Manager 绑定，再启用新表；不会自动导入旧目录、叠加发布或重写历史归属。
2026-11-03 已按用户授权完成 RX01 USDT 永续 taker 清仓与 91 个旧因子绑定移除。
旧 Prep/Spread 信号、因子和配置服务已停止；新单组产物曾安装并启动，随后按用户
“先开发再上线”的纠正于 04:25 UTC 停止两个新计算进程。四个开关均关闭、执行绑定为 0，
Exec 下单进程保持停止。用户随后确认将 Prep02 的 `TD_MI_040` 修正为 `TD_MT_040` 并授权部署。
05:08 UTC，多组版本 `fa63d6e4` 已发布：Prep01/Prep02 各三个频段，408 项共享计算，
Prep 进程 CPU17 运行并预热，七张表开关均关闭、无绑定；Spread 产物同步升级但计算不启动。
四个未启用旧表的空账本已备份，Manager 旧定义替换为七个带组名的新定义；无历史仓位迁移。
81 个受保护进程保持，页面预览与权限边界通过，见 `artifacts/cta_prep02_deploy_20261103/`。

`cta_factor_calc` 是公共计算核心，提供两个独立运行入口：

- `cta-prep-binance-futures`：默认读取 `config/cta_prep_binance_futures.toml`。
- `cta-factor-spread`：默认读取 `config/cta_factor_spread.toml`。

`cta-prep-binance-futures` 统筹下列三份频段配置的 Binance 永续因子需求：

| 组合名称 | 频率 | 普通因子条目 | NQ 条目 |
|---|---|---:|---:|
| `binance-futures_15min` | 15min | 145 | 35 |
| `binance-futures_1min` | 1min | 45 | 16 |
| `binance-futures_5min` | 5min | 48 | 15 |

Prep01 三份配置合并为 304 个计算条目；加入 Prep02 三个频段后合并为 408 项。
仍仅订阅一份 `binance-futures` Kafka 流。
三份 JSON 分别从原 RX01/15min、RX03/1min、RX04/5min 配置整理，因子行和
信号参数保持原值。RX 编号不再作为组合或策略身份；`rx01` 仅为账户别名。
初始清单从各自的 `cta_perp_symbol_factors.json` 和策略规则导入；现在以统一四列组合 JSON 为
唯一配置源，NQ 依赖由规则推导。15min 配置的
SKL × factor_170 存在两条不同 NQ 条件的交易规则，因子只计算一次；原策略的
146 条规则保留，不能把合并计算误当作合并交易持仓。仓库内模板的
`enabled=false` 不代表线上策略已停；运行关系按用户给定的现状维护。

两个入口分别维护组合清单、进程生命周期和输出流；Spread 同样支持普通单市场
因子、NQ、跨市场 spread。两个入口各自独立回放所需 Kafka；
同一进程内被多份组合引用的因子只算一次，两个独立进程的重叠条目各自维护状态。
不再按 RX 编号或 1m/5m/15m 启动不同的因子程序。因子进程兼任仓位表维护和
Manager 目标发布；交易账户绑定、份数与订单执行仍由下游 Manager/Exec 负责。

## Prep02 券池拆分前的用户清单（2026-11-03）

2026-11-03 用户提供 18 组规则，按标的展开 102 条，移除 3 条完全重复规则后为 99 条。
频率 `1m` / `5m` / `15m` 分别规范为 `1min` / `5min` / `15min`，标的补 `USDT`。
相同因子但不同 NQ 条件保留为独立规则，例如 DOGE 1min 的 baseline_141。

| 频率 | 标的数 | 规则数 | 单份 USDT | 配置状态 |
|---|---:|---:|---:|---|
| 1min | 37 | 59 | 100 | `prep02_binance-futures_1min.json`，发布关闭 |
| 5min | 6 | 7 | 200 | `prep02_binance-futures_5min.json`，发布关闭 |
| 15min | 24 | 33 | 200 | `prep02_binance-futures_15min.json`，发布关闭 |

额度及开平仓参数暂沿用 Prep01 同频段模板，均保留各因子独立持仓。已部署，发布保持关闭。
研究库 `final_factor_pool_update20260817.py:4286` 定义 `TD_MT_040` 为最近 10 根
bar 的 `high-close` 之和，与 Rust 实现一致。用户确认将 SOL/DOGE 15min 的两条
`TD_MI_040` 改为 `TD_MT_040`，99 条规则均通过计算器计划校验。
原始输入、去重及名称修正回执在 `artifacts/cta_prep02_config_20261103/`。

## Manager 线上仓位策略目录（2026-11-03 快照）

2026-11-03 完成目录整理后，Manager 全局保留 13 个仓位策略：

| 类别 | 数量 | 策略 |
|---|---:|---|
| Prep01 | 3 | `cta-prep01-bn-{1min,5min,15min}-pos` |
| Prep02 | 3 | `cta-prep02-bn-{1min,5min,15min}-pos` |
| Spread01 | 4 | `cta-spread01-okx-bn-{1min,5min,15min,1h}-pos` |
| PRC RBF | 3 | `rbf_big`、`rbf_mid_1min`、`rbf_small` |
| PRC funding | 1 | `funding` |
| PRC CTA | 2 | `CTA_TOP_V1`、`CTA_TOP_V2` |

七个新策略已注册为零目标，发布开关为 false，执行绑定为 0；不开交易阶段不会实时更新仓位。
229 个旧因子目录定义及 virtual02/virtual03 两个无人跟随的旧模板已先备份再移除，
PRC 的真实账户绑定、权限、令牌和 virtual01 保留。没有发送目标更新或订单。
完整私有备份在远端，脱敏回执见 `artifacts/cta_catalog_cleanup_20261103/verified.json`。

## 统一配置入口和 JSON

`/delist/` 提供 CTA Prep 和 CTA Spread 两个配置链接；Manager 账号卡片、账号概览及
策略卡片也提供「信号配置」，策略链接直接选择对应频段。
链接通过 `?worker=cta-prep-binance-futures` / `?worker=cta-factor-spread` 选择清单；
配置页也提供“返回 Delist”。Spread 的便捷入口 `/cta/cta-factor-spread/config/`
跳转到同一编辑器的 Spread 清单，保留各自独立的计算与回放状态。

新的页面路径为 `/cta/cta-prep-binance-futures/config/`，由独立
`cta-factor-config` 提供（默认仅监听 `127.0.0.1:19220`）。这是源码中准备的
入口。页面沿用旧 CTA Perp 配置中心的深色样式，先选择 Prep/Spread、策略组与券池，
再用 1min/5min/15min/1h 标签切换当前频段；Spread 展示 1min / 5min / 15min / 1h。每个频段独立维护
开关、USDT 金额、开平仓阈值和因子 JSON；页面没有仓位表、计算窗口参数、逐行编辑器
或其他因子输入格式。配置服务器只写组合 JSON，不直接发布持仓或订单。

2026-11-10，统一编辑器网关改为沿用 Manager 会话，并检查共享编辑器涉及全部账号的
`configure` 权限，不再额外要求 Delist 登录。匿名返回401、无配置权限返回403；
非GET/HEAD请求必须携带与网关一致的Origin。Nginx覆盖客户端审计身份头为
`manager_session`，日志保留会话指纹；此标记不是已解析的用户名。
修复仅平滑重载Nginx，没有重启Manager、计算或交易进程，也未修改策略文件。
回执见 `artifacts/cta_factor_config_auth_20261110/`。

配置预览、保存及 worker 的 `--put-combination` / `--import-symbol-factors`
会先查询 Binance USD-M 完整合约目录，仅保留 `status=TRADING` 的 Binance
因子来源及交易腿标的；`SETTLING`、暂停、未上市和目录已移除的标的自动剔除。
页面及命令行的 `excluded_symbols` 列出标的、原状态和删除的规则数，连同失去引用的
NQ、参数和该标的阈值覆盖一起清理。其他市场来源的独立计算规则不受影响。
目录成功结果在配置服务进程内复用最多 60 秒；请求或目录解析失败时编辑报错，
不把失败当作空目录保存。此过滤只发生在显式配置编辑期间，不在因子运行层检查
小时数据完整性，也不在读取配置或运行时自动删除现有规则。

旧策略的可编辑 Config 路由在新网关模板中直接返回 410；历史信号面板保持
原身份。新配置不再依赖各策略的 `cta_perp.json`、磁盘 symbol-factor 表或
`<env>:cta_symbol_factors` Redis 键。

页面唯一的因子输入为四列规则数组：`标的` 是字符串，`nq` 使用小写字段名：

```json
[
  {"标的":"1INCH","nq":"0.50","符号":-1,"因子":"TP_VPI_005"},
  {"标的":"1INCH","nq":"关闭","符号":1,"因子":"baseline_100"}
]
```

频率由页面选中的 1min/5min/15min/1h 统一指定，JSON 不包含频率字段；`标的` 数组、
大写 `NQ` 或其他字段都会被拒绝。每条规则单独配置该标的的 NQ 和因子方向。
完全重复的规则去重；不同 NQ 条件继续独立保留。页面读写时保留未修改规则的顺序、
Spread 因子来源市场以及既有内部计算参数和阈值覆盖。校验预览不写盘；保存只写当前频段，
并发冲突保留草稿。新界面不会读取或展示仓位明细。

以下是进程内部持久化格式，不是页面提供的另一种输入方式。

每份组合一份 JSON，文件名与 `name` 相同。沿用最新的四列因子行，仅在组合层
补充 `strategy_group`、`venue`、`interval`。例如：

```json
{
  "name": "binance-futures_15min",
  "strategy_group": "prep01",
  "venue": "binance-futures",
  "interval": "15min",
  "factor_rules": [
    {"标的": "SKLUSDT", "nq": "关闭", "符号": -1, "因子": "factor_170"},
    {"标的": "SKLUSDT", "nq": "0.50", "符号": -1, "因子": "factor_170"}
  ],
  "signal": {
    "enabled": false,
    "max_pos_u": 200,
    "position_algorithm": "v0",
    "symbol_overrides": {},
    "entry": {
      "factor_long_quantile": 0.9,
      "factor_short_quantile": 0.1,
      "nq_change_enabled": true,
      "nq_long_quantile": 0.5,
      "nq_short_quantile": 0.5
    },
    "execution": {
      "factor_exit_quantile_long": 0.3,
      "factor_exit_quantile_short": 0.7
    }
  }
}
```

单 venue 可用 `binance-futures`、`okex-futures`、`binance-margin`；内部标的
使用 `BTCUSDT` 或 `BTC`。频率为 `1min`、`5min`、`15min`、`1h`。程序自动生成
`binance-futures-btcusdt-1min-factor_036` 这样的计算 ID；NQ 不为“关闭”时，
自动加入相同市场、币种、频率的 NQ 依赖，不再手工维护第二份因子字典。
同一计算可被不同规则和组合引用。完全相同的因子/符号/NQ 行会被拒绝；同因子
的不同 NQ 规则保留各自的策略持仓。零权重行不创建计算。

跨市场 spread 行使用 `因子=spread` 和 `reference_venue`。同一组合需要另一
市场或频率时，可在具体行显式覆盖 `venue`、`interval`；普通单 venue 行仍只有
原四列。`config/cta_factor_spread/okex-futures_binance-futures_1min.json` 为正式 Spread 清单：
Spread01 当前为12币、209条普通因子规则：1min 28条、5min 56条、15min 18条、1h 107条。
四份 `okex-futures_binance-futures_<interval>.json` 使用同一 `spread01` 策略组、不设券池，
`symbol_groups.json` 为空。保留每行符号及NQ，自动补齐NQ和价差后合并为215项计算。
原34条规则及旧账本已整体退役；仓库模板均关闭，线上状态及归档见
`artifacts/cta_spread01_replacement/`。
`cta-prep-binance-futures` 只接受 Binance 永续输入；OKX 和混合市场计算由独立
`cta-factor-spread` 承担，可用同一个配置服务程序的 `--spread --config ...`
入口维护。也可在主配置服务增加 `--spread-config /path/cta_factor_spread.toml`，
在同一页面切换两个独立计算进程；环境脚本使用 `CTA_SPREAD_FACTOR_CONFIG`。
两份目录、回放状态和并发保存摘要保持独立。Prep 仓位表仅支持 Binance 永续；
Spread 仓位表支持 OKX–Binance 永续 1min / 5min / 15min / 1h、v0，并要求显式填写
`signal.spread.long_quantile` 与 `short_quantile`。普通因子行的 `venue` 可指向 `binance-futures` 或 `okex-futures`，
同一仓位表的普通因子必须使用同一来源市场，NQ 也读取该市场。组合的
`venue` / `reference_venue` 分别为 OKX / Binance，执行腿不随因子来源改变；
程序自动补齐每个标的的 spread 依赖，无需手工重复添加计算行。

`signal` 可省略，表示只维护因子计算。
已有组合移除 `signal` 或删除组合时，信号撤销完整目标，等待所有 Manager
确认后将该表标记为已退役；计算进程和其他频段继续运行。
保留 `signal` 而设置 `enabled=false` 仍是暂停发布。
`v0` 按因子规则独立持仓，`v1` 对每个
标的的有符号因子值等权取均值。`v1` 要求所有行使用共同 NQ 条件。
NQ 在 1min、5min、15min、1h 使用同一套包含边界的判断，不再配置 `nq_mode`。
默认开多要求买入变化不低于自身 Q50，开空要求卖出变化不高于自身 Q50；
Q50 按变化值与线性中位数比较，避免相等值被排名中的重复样本误拒绝。
行内显式的其他 NQ 条件及“关闭”保留，其他分位按排名包含边界判断。
`max_pos_u` 的含义分别为每条因子规则、每个标的的单份 USDT
额度。现有非零持仓仍会阻止信号在运行中切换持仓算法；市场/频率需创建新组合。

`parameters` 仍可按完整计算 ID 固定窗口定义。默认普通因子归一化窗口为 1 天、
分位窗口为 2 天，最少样本随频率换算；同 ID 的定义冲突会拒绝保存。
Prep 和 Spread 的所有频段普通因子共用当前窗口全量截断算法：每次计算当前根时，
先对包含当前根的原始窗口计算均值和样本标准差（`ddof=1`），再用同一组
`均值 ± 3 × 标准差` 边界重新截断窗口内全部有效原始值，最后对这批截断值
重算均值、样本标准差和当前根的 z-score。窗口保存原始值，不保存各根当时的
截断值；已经输出的历史 z-score 不回写。零方差仍输出 0，无法计算时仍仅向前填充。
本次算法调整保留已有窗口、缺失值和交易规则；NQ 与原始价差不经过普通因子标准化。

1h 使用 Kafka period 数据时间驱动。`PeriodMessage.ts` 是
已完成 period 的结束时间，`post_ts` 是发送时间；精确落在结束边界的事件属于
正在结束的 period。小时聚合须沿用这套边界归属和完成进度，以 period 数据
推进收线与决策，本机时钟到整点或消息抵达时间均不能单独触发收线。
1h 直接聚合 period 中的盘口和成交，在 `period.ts` 越过小时结束时间时收线，
边界归属为 `(t-1h,t]`，精确整点的事件属于正在结束的小时。因子层不检查小时内
数据是否齐全，不要求收足 60 分钟或足量 period，不丢弃首次不足一小时的输入，
也不要求末分钟有报价；使用该小时实际收到的最后一份盘口 mid。
完全没有输入的小时不补造，也不推进因子、标准化、交易分位或 NQ 的样本窗口。
原因子公式的 N 根参数保持原值，每根对应一个实际聚合出的小时 bar。

1h 的默认参数为：

| 层 | 窗口 | 最少有效样本 | 口径 |
|---|---:|---:|---|
| 原始因子标准化 | 24 根 | 16 根 | 当前窗口统一 ±3σ 截断后重算 z |
| 标准化因子交易分位 | 48 根 | 24 根 | `count(z ≤ 当前 z) / count(有效 z)`，含当前根 |
| NQ 极值 / 变化值分位 | 120 根 / 120 根 | 60 个有效变化值 | Tardis 小时 BBO mid 预热，Kafka 部分使用封闭 bar 的 mid，无额外滞后 |

加密 CTA 包含 1h 因子的部署、配置变更与新计算代次，都必须先导入对应市场的本地
Tardis 历史。Kline 是有效的输入格式：从 Tardis 成交聚合小时 OHLC、成交量与
大小单字段；盘口因子、BBO NQ 和价差另外使用 Tardis L2。普通因子、NQ 与价差
沿用线上窗口和样本门槛。不能拿 Binance 历史预热 OKX 因子，也不再以 Binance
REST Kline 作为小时 NQ 的独立启动兜底。历史种子不生成持仓或发布历史因子点。
具体构建和启动校验见下文“1h 原生输入历史包”。国内期货启动使用国内行情 gRPC，
实时接续使用公司 ZMQ，见 [国内期货 CTA](cta_cn_futures.md#数据接续)。

交易分位不足 24 个有效 z 或当前原始因子无效时输出未知并保持仓位。1h 的开多 / 平多
默认阈值为严格高于 0.90 / 严格低于 0.30；开空 / 平空为严格低于 0.10 / 严格高于 0.70。
同一根可以先退出再反向开仓；NQ、Spread 价差或报价不允许新开仓时，仍完成因子的退出。
因子方向由配置行的 `符号: +1/-1` 决定：正号使用 `q`，负号使用 `1-q`。
NQ 0.50 的线性中位数比较、0.20/0.80 的包含边界判断及 Spread 额外价差过滤沿用现有行为，
相关性筛查不在本次处理范围。原始因子为空时，标准化内部保留上一根 z，但该根交易分位
仍为空并保持仓位；原始因子有效而标准化暂时算不出时，若有上一根 z 则前填后参与分位，
若没有则继续未知。保留这一原有口径，不把原始因子为空的 bar 当成有效交易分位样本。

Prep 的因子退出独立于同根 NQ 是否存在或就绪。缺失、旧时间戳或不足 60 个样本的 NQ
均只阻止新开仓；不使用旧 NQ 替代当前根。空仓等待当前 NQ 时保留同根的入场机会，
1h 已退出的反向入场也可在同根 NQ 到达后继续判断；相同等待状态不重复记账或写盘。

配置页可从现有策略组新建 1h，默认为关闭、空规则、v0，独立维护金额及开平仓线。
未限定券池的 1h 也允许保存空规则作为零目标策略。不会自动复制其他频段的规则。
策略名使用 `cta-<组>-bn-1h-pos` 或 `cta-<组>-okx-bn-1h-pos`，券池前缀沿用既有规则。

NQ 使用 120 根有效 bar 的极值窗口和 120 个有效变化值的分位窗口，60 个有效变化值就绪。
1min / 5min / 15min / 1h 全部使用有效样本窗口，包含最新封闭 bar 的 mid；
数值、分位、Q50 和就绪状态直接对应同一根封闭 bar，不再额外后移。
当前 mid 无效时立即输出未知且不消耗有效样本窗口，下一根有效 bar 可立即使用。
默认 0.50 / 0.50；买入变化为 `(mid - 窗口最低 mid) / 窗口最低 mid`，
卖出变化为 `(mid - 窗口最高 mid) / 窗口最高 mid`。Prep 和 OKX/Binance Spread
的 NQ 均取该币种 Binance 永续价格：Kafka 部分使用 mid，1h 回放起点之前以历史
小时 K 线 close 补充；普通因子的无效当前值保持未知。
Spread 同一闭合 bar 的原值为 `(第一个市场 - 第二个市场) / 第一个市场`，
任一路输入缺失即未就绪；因子自身没有额外信号滞后。

页面保存和预览均校验整份合并清单。保存带当前清单的内容摘要，CLI 与
Web 共用跨进程文件锁和原子替换；并发修改返回 409，保留页面未保存的草稿。
删除组合保留其他组合引用和历史记录；切换后的信号读取到文件删除后，以原
策略身份发布零目标，不创建新身份清仓。

## 独立输入与数据契约

一个市场/币种维护一份原始分钟基线，再分发至所需 1/5/15min 状态；1h 从同一份
period 输入直接聚合原生小时基线，不经分钟补空路径。同一
市场/币种/周期的普通因子共享基线历史求值器，各因子维护自己的归一化和排名。
NQ、价差共享对齐后的盘口收盘数据。分钟路径保留现有末分钟盘口要求；1h 使用该小时
实际收到的末份盘口 mid（无效则未知），不检查覆盖完整性。数量沿用现有 PeriodMessage 的市场原生单位：
Binance 为基础资产数量，OKX 永续为原始合约张数，采集端不乘 `ctVal`。
大小单统计与实时分类统一使用 `price * amount`，阈值按市场和币种独立维护；
OKX 阈值的单位是 `price_x_contracts`，不能当作真实 USDT 成交额。

依赖成交大小分类的公式需要真实 `amount_thresholds`。配置键是
`市场:内部币对`，值为 `[medium_notional_threshold, large_notional_threshold]`。
缺失时仅这些公式未就绪，其他公式照常计算；不会填造分类阈值或有效零值。
这些主进程参数和 Kafka 配置在启动时读取；修改它们需要重启。组合目录支持热更新。

两个计算进程使用一份当前 IPC 格式和不同的服务名：

```text
factor_output/cta-prep-binance-futures
factor_output/cta-factor-spread
```

标量观测的事件示例：

```json
{
  "event": "point",
  "generation": "replay-generation-id",
  "point": {
    "factor_id": "okex-futures-binance-futures-btcusdt-1min-spread",
    "ts_ms": 1800000060000,
    "fields": {
      "value": {"raw": 0.001, "value": 0.001, "quantile": 0.6, "median": 0.0008, "ready": true}
    }
  }
}
```

字段统一为 `raw`、`value`、`quantile`、`median`、`ready`；未知值使用 null。普通因子的
`value` 是因果标准化结果，NQ/spread 的 `value` 为原值。NQ 的 `fields` 包含
`long`、`short`，各字段结构相同。删除不再被引用的因子发出 `removed` 事件。
回放代次更换会使消费者丢弃旧代次缓存，也允许同一数据时间的新定义替换旧值。
Rust 消费端使用 `cta_factor_calc::client::FactorFeed`，按 ID/字段选择需要的输入；
`fresh()` 检查就绪、未来时间和新鲜度，`poll()` 仅返回当前代次最新观测。
信号层仍须自行配置组合算法、决策周期、过滤阈值及仓位规则。

## 配置、删除与回放

只读检查合并计划，不连接 Kafka、不创建 IPC 或历史文件：

```bash
cta-prep-binance-futures --config config/cta_prep_binance_futures.toml --check
cta-factor-spread --config config/cta_factor_spread.toml --check
```

新增/替换和删除默认只打印计划；`--execute` 只修改指定组合文件：

```bash
cta-prep-binance-futures --put-combination /path/momentum.json
cta-prep-binance-futures --put-combination /path/momentum.json --execute
cta-prep-binance-futures --delete-combination momentum
cta-prep-binance-futures --delete-combination momentum --execute
```

原有 `symbol -> factor -> signed weight` 格式可在导入时补市场与频率：

```bash
cta-prep-binance-futures --import-symbol-factors /path/symbol_factors.json \
  --name binance-futures_15min --strategy-group prep01 --market binance-futures --interval 15min --include-nq
```

检查计划后加 `--execute` 保存。正负权重不变。旧 `_positive`/`_negative` 后缀
映射到实际公式，导入结果也是四列行格式；若两份旧 sleeve 碰到同一个 ID，导入
会拒绝，须明确拆分。`--include-nq` 将导入行的 NQ 设为 0.50。

进程每秒检查组合目录，非法/冲突配置保留原计划。只改权重或删除条目时保留
仍需使用的预热状态；一个因子直到最后一个非零引用消失才停止计算。新增条目
或改变定义时创建独立候选回放，原输出继续服务。候选追上所有所需 topic 的
最新 head 后统一交接；失败保留原运行代次并记录错误。必要 topic 为空不会
被当作回放成功。回放追上与因子窗口就绪分别记录，不伪造历史覆盖。

`--replay-only` 回放一个固定 Kafka head，写历史后退出，完全不创建 IPC。
历史位于配置的 `history_dir/generations/<generation>/`，观测按日期 JSONL 保存，
每代保留自己的初始计算计划。根目录 `state.json` 是当前计划、候选计划、代次、
最新观测和错误的原子快照。删除组合不删除历史，不拼接不同代次来重复计算信号。

环境内运行 `scripts/start_cta_prep_binance_futures.sh --execute` /
`scripts/stop_cta_prep_binance_futures.sh --execute`；Spread 使用对应同名脚本。
脚本默认 dry-run，读取环境自己的 `env.sh`；CPU 可设置 `CTA_PREP_BINANCE_FUTURES_CORE` /
`CTA_FACTOR_SPREAD_CORE`。生产构建、上传校验和安装仍须遵守 arbmm 和本地构建约束。

现行仓位表与券池分仓已按上述部署记录上线。原独立仓位信号入口已从
`Cargo.toml` 的二进制清单中移除，旧停止脚本保留用于切换前关闭历史进程。
统一 `start_cta_signal.sh` 拒绝再启动独立信号；启停因子进程即同时管理其仓位表。
模板 `enabled=false` 不能覆盖线上实际启用状态，发布前应核对运行快照和完整账本。

本地只读检查：

```bash
cta-factor-config --config config/cta_prep_binance_futures.toml --check
cta-prep-binance-futures --config config/cta_prep_binance_futures.toml --check
cta-factor-spread --config config/cta_factor_spread.toml --check
```

配置环境内 `scripts/start_cta_factor_config.sh --execute` 启动统一编辑服务，默认
监听 loopback。因子环境内通过对应 `start_cta_prep_binance_futures.sh` /
`start_cta_factor_spread.sh` 管理运行，脚本默认 dry-run；`env.sh` 配置
`CTA_MANAGER_API_URLS` / `CTA_MANAGER_API_URL` 和发布凭据，脚本仅传递所需变量。

Nginx 模板由 `scripts/render_cta_factor_config_nginx.py --source-ids <完整账户ID范围>`
生成；安装时替换旧 Config locations，不能与旧编辑路由同时保留。认证沿用
Manager 会话，要求完整账户范围的 configure 权限；同时部署 Manager 的
`X-CTA-Access: configure` 校验。旧单账户查看权限不能获得跨组合写权限。

## 1h 原生输入历史包

2026-11-09，RX01/RX03 的34个标的已完成31天合成：每币744根，合计25,296根。
JP 共享路径为 `/home/ubuntu/cta-hourly-history/current/data`；原压缩包为
`/home/ubuntu/cta-hourly-history/rx01_rx03_1h_20261108.tar.gz`（29,689,568字节）。
逐文件校验及 JP 原生引擎导入通过：233个普通因子中232个就绪，32个所需NQ均预热744根。
DASH `depth_imb_bps1` 的最近48根在中间价±1bp内没有挂单，原值为空；保留未知和原门槛。
规则内的符号与NQ参数原样保留。匹配的worker和校验二进制在 `current/bin/`，
上午上传阶段仅发布独立历史包；同日14:25 UTC已完成下述同进程小时策略启用。
全清单实际接续验证读取58,118条Kafka记录，从2026-11-07 09:58:21 UTC到
2026-11-09 10:24:12 UTC，生成9,010个种子截止后的小时因子点；无重复、无时间回退、无缺失计算。
最新265项计算中264项就绪，唯一未知仍为上述DASH因子。JP公共入口另做单标的完整接续，
58,142条记录通过。上传与接续回执见 `artifacts/cta_history_continuation_audit/verification.json`，
JP副本在 `~/cta-hourly-history/receipts/`。

`cta-hourly-history build` 从只读 Tardis `trades` / `incremental_book_L2` 合成
对应市场的小时输入，支持 Binance 永续、OKX USDT 永续与 Binance 现货。
配置通过 `--config` 读取实际 worker 的合并计划，自动包含小时公式、NQ 与价差的
两条腿。它复用线上成交、盘口聚合器及因子引擎，不导入预计算因子或仓位。
每币保存小时 Kline、成交与大小单字段，以及需要时的盘口和小时末 BBO mid。
这些是本地合成数据，不是交易所或 Tardis 官方小时产品。

大小单因子读取上个自然月的完整成交，按现有小时 KLL 方法生成历史月份阈值；
当前月使用共享阈值的只读快照。OKX 数量保留原始合约张数，阈值仍按 price × contracts
分类，不能乘 ctVal。逐币文件包含来源事件数、月份阈值和 SHA-256。
无输入小时不补造；事件沿用 Kafka 的 `(t-1h,t]` 归属，原始参数 N 不变。

历史包采用单一目录结构，市场之间隔离且具有共同截止小时：

```text
history/
  binance-futures/manifest.json + SYMBOL.bin.gz
  okex-futures/manifest.json + SYMBOL.bin.gz
```

```bash
cta-hourly-history build --config /path/to/cta_factor_spread.toml --market okex-futures \
  --source-root /mnt/nfs/30.133_xt_crypto/TardisSource \
  --from 2026-10-08 --until 2026-11-11 --output /path/to/history/okex-futures \
  --control-snapshot /path/to/current_control_snapshot.json --workers 6
# 对计划涉及的另一市场使用同样范围构建到其市场子目录。
cta-hourly-history check --history /path/to/history --config /path/to/cta_factor_spread.toml
cta-hourly-history kafka-start --config /path/to/cta_factor_spread.toml
```

`--until` 是不含当天的 UTC 日界。构建会验证首个可用日之后的原始日文件连续性。
相同参数的逐币完成文件可续跑，复用前重新校验。上面的日期只是命令示例，不能当成
当前 Kafka 留存已被覆盖。Prep/Spread 通过 `--hourly-history /path/to/history` 或
`CTA_HOURLY_HISTORY_DIR` 读取整个包；计划没有小时计算时无需历史包。
所有小时依赖都必须在其市场目录内，缺失、市场错误、校验和不符或截止不一致时报错。
Kline-only 普通公式可以只用 Tardis trades；需要 BBO/盘口的依赖必须有实际 L2。

种子恢复原始公式、标准化、交易分位、NQ 和双市场价差窗口，保留当前持仓账本。
Kafka 使用不订阅消费组的历史客户端，直接指定每个实际保留分区最早 offset，
不提交 offset，避免 JoinGroup 竞态阻塞历史读取；重叠历史只用于恢复盘口，
不会重复推进已导入小时。历史末尾必须覆盖每个分区第一条源数据所属小时的起点。
有衔接缺口时先补数据，不能跳过缺口或降低就绪门槛。
可用 `cta-hourly-history extend --history /path/to/market --append /path/to/append --output /path/to/new-market`
合并同市场、同币种集合、截止连续且月份阈值一致的输入，输出必须是新目录。

环境本地启动脚本在操作 supervisor 或现有进程前执行：

```bash
cta-factor-spread --config /path/to/cta_factor_spread.toml --check \
  --validate-hourly-history --validate-kafka-continuity --hourly-history /path/to/history
```

任一预检失败，都保留原进程。单独 `--check` 仅检查配置；加 `--validate-hourly-history`
可离线验证及播种窗口；再加 `--validate-kafka-continuity` 才会只读检查各 Kafka 分区。
`state.json.hourly_history_warmup.active/candidate` 和
`generations/<代次>/hourly_history_seed.json` 按市场记录根数、就绪状态与截止点。
旧的单市场根目录需先整理到上述市场子目录，不能直接替换正在运行的环境路径。

```bash
cta-hourly-history replay --history /path/to/history --config /path/to/cta_factor_spread.toml \
  --control-snapshot /path/to/current_control_snapshot.json
```

`replay` 只读导入历史并回放到启动时捕获的 Kafka 末尾，验证因子时间递增且不重复
导入历史小时，输出未就绪与缺失因子。它不连接 Manager/Exec、不改策略或 Kafka offset。
安装替换前先验证真实输入与回放，保存运行日志和持仓账本，再通过环境本地脚本切换。
禁用的 Spread02 继续禁用，历史预热不构成启用发布的授权。

## 共享 worker 的普通分钟窗口续接

小时输入始终按前述 Tardis 规则加载。共享 worker 重启还需保留已在线普通分钟因子的
标准化与排名窗口，避免 Kafka 留存足以算出原始因子、却不足以重新积累完整交易分位。
当前文件是各 worker `history_dir/minute_formula_state.json`，只包含普通 1min/5min/15min
公式的有限窗口与最近事实点，不包含小时输入、NQ/价差状态、目标仓位或持仓账本。

运行代次接管后每 60 秒原子保存该文件。恢复只接受相同计算参数；大小单公式还要
对应市场/标的的阈值一致。Kafka 重建原始公式输入，但不重复推进检查点覆盖期间的
标准化/排名；超过该因子的检查点时间后，重新按实际 raw 推进。未知 raw 仍不可交易。
检查点与保留 Kafka 之间存在缺口则拒绝续接，不能用旧分位掩盖缺失数据。

首次迁移可由本 worker 自己的完整事实日志提取，逐条重算并比对既有输出后才保存：

```bash
cta-hourly-history minute-state --config /path/to/cta_factor_spread.toml \
  --generation /path/to/history_dir/generations/GENERATION_ID \
  --control-snapshot /path/to/current_control_snapshot.json \
  --output /path/to/minute_formula_state.json
```

这是本进程计算状态的延续。加密 CTA 的 1h 因子仍须导入 Tardis 历史，历史持仓不重建。
`--minute-state /path/to/file` 可用于离线预检/回放时明确指定检查点；生产默认读取
`history_dir` 下的文件。`state.json.minute_formulas_restored.active/candidate` 给出恢复数量。

## Spread01 / Spread02 双市场小时预热上线

2026-11-13 08:06 UTC，JP共享 `cta-factor-spread` 已追平，PID1140614、CPU18。
两市场各17个小时标的使用Tardis合成历史，统一截止11/12 00:00 UTC；
最初缺失的11/11 OKX trades已补齐，68个原始文件完整gzip校验通过。
Spread01小时109/109、Spread02小时130/130就绪；227个普通分钟窗口从本进程
原代次事实记录恢复，8份仓位账本保留，三条既有分钟规则未因重启重新冷启动。
Spread01配置保持开启，实时新bar及Manager确认已验证；Spread02继续100U/规则、
发布关闭，整体326/341就绪，其余15项分钟因子保持原有效样本门槛。
两个Exec、Prep/配置服务等受保护进程未变化，source IP/ENI/监听均未变化。
回执见 `artifacts/cta_spread02_tardis_warmup_20261113/continuation_verification.json`。

## 同进程小时策略

1h按用户最终确认并入现有`cta-prep-binance-futures`，继续使用Prep01/Prep02策略组、
原config server和原组合目录。Prep01四频段，Prep02为三券池×5min/15min/1h，1min保持下架。
小时模板位于`config/cta_prep_binance_futures/`，仓库默认关闭：Prep01每规则50U，
Prep02三个券池每规则100U，符号及NQ使用用户标准清单。线上沿用grid模板和跟随1份。

临时独立小时实例已停用并归档；小时计算与原分钟计算共用原Prep进程及CPU17，
没有新增独占CPU。切换保留各频段持久化仓位账本；程序更新后重新回放Kafka，
小时窗口先导入已上传历史，分钟频段按实际留存数据恢复，长窗口不足时继续等待。
历史回放不模拟仓位，接管后只决策新的封闭bar。

2026-11-09 14:25 UTC，四张小时表已启用，Manager发布确认及Exec策略索引/grid配置
核验通过。RX01共4条绑定，RX03共9条绑定，均跟随1份；原分钟配置与绑定保持。
主进程回放完成，启用没有改变计算代次。14:28 UTC核验小时264/265项就绪，唯一未知
仍为DASH `depth_imb_bps1`；分钟260/331项就绪，其余继续等待实际有效输入。
小时从15:00 UTC新封bar开始决策，不追开历史仓位。RX03 1min继续下架，零目标、
无活动委托/批次；16条低于最小下单量的尾量约32.35U保留真实归属。
部署与脱敏回执见 `artifacts/cta_independent_1h/README.md`。

单独运行小时实例仍是可选能力：`--hourly-config`用于配置服务合并展示两个物理目录，
`--output-service`用于独立因子输出，但本次最终部署不使用这两个选项。
