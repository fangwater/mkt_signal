# 国内期货 CTA 目标手数进程

最后更新：2026-12-25

> **2026-12-24 起全部实例在 10.61.10.32（用户 `u171`）的 `/mnt/data/fanghaizhou/<实例>` 运行**，行情 gRPC、Manager 和云端隧道也在那台机器上。接口、路径对照和运维见 market_replay 仓库的 `docs/cn_production_host.md`。172.16.30.38 上的同名目录只作留底，不得再启动，否则会重复发布目标。下文按日期记录的旧路径保持原样。

国内 CTA 按类型和编号隔离，每个实例一个目录和同名 PM2 进程：

| 实例（PM2 / 目录 `/mnt/data/fanghaizhou/<实例>`） | 程序 | 端口 | 面板 | Manager 账户 / 策略组 |
| --- | --- | --- | --- | --- |
| `cn-futures-time-series-01` | `cta-cn-futures` | 19401 | `/cta-cn-futures/time-series/01/` | 创元实盘 `sh_dev_chuangyuan01_ctp` / `cn-futures-time-series-01-<品种>`，成员 `<组>-summary` |
| `cn-futures-time-series-02` | `cta-cn-futures` | 19403 | `/cta-cn-futures/time-series/02/` | `cn-futures-paper02` / `cn-futures-time-series-02`（IF）与 `…-<品种>` |
| `cn-futures-cross-sectional-01` | `cta-cn-linear` | 19402 | `/cta-cn-futures/cross-sectional/01/` | `cn-futures-paper01` / `cn-futures-cross-sectional-01`，成员 `<组>-<品种>` |
| `cn-futures-index-option-01` | `cta-cn-index-option` | 19404（仅本机 `/state`） | 无 | 不发布；2 个因子由时序 01 的 IM 读取并投票（2026-12-29 起） |

控制脚本 `scripts/cta_cn_futures_ctl.py -i time-series/01|time-series/02|cross-sectional/01`。

## 股指 1 分钟：IC、IM期货、IM期权（2026-12-24）

用户给定的“股指1分钟 0.7相关过滤最终版”，上创元实盘。三个袖子各自取因子仓位的等权均值，
目标 = round(均值 × 满仓手数)，恰好一半时向远离 0 的方向取整，不再过第二次开平阈值。满仓每袖子 1 手，IF、IH 不交易。

| 袖子 | 因子数 | 进程 / 成员 | 规则 |
| --- | --- | --- | --- |
| IC | 13 | 时序 01 / `cn-futures-time-series-01-ic-summary` | [IC_corr07_1min.json](../config/cta_cn_futures_rules/IC_corr07_1min.json) |
| IM 期货 | 7 | 时序 01 / `cn-futures-time-series-01-im-summary` | [IM_corr07_1min.json](../config/cta_cn_futures_rules/IM_corr07_1min.json) |
| IM 期权 | 2 | `cn-futures-index-option-01` / `cn-futures-index-option-01-im` | [cn_futures_index_option_01.json](../config/cta_cn_index_option/cn_futures_index_option_01.json) |

- **合成方式 `mean`**：`aggregate.algorithm` 新增的取值，其他品种不变。1 手时均值绝对值到 0.5 才有仓位：
  2026-09-01 至 12-23，IC 约 5% 的分钟持仓，IM 期货约 22%，IM 期权（12-23 止 75 个交易日）约 67%。
- **`lv0_pskew_turn360` 的原子数学上恒为 0**（卖一、买一到中间价等距），符号只是浮点舍入。按规格保留，
  只有复权价格逐位一致时才能复现。
- **期权引导**：用上一交易日收盘后锁定的月份（现为 IM2701），价格取该月期货；下单仍用 IM 主力合约。
- **期权行情**：Redis `mdl.13.78.*` 为主，同一数据的落盘文件 `mdl_13_78_0.csv` 每 3 秒续读补齐；期货分钟由五档行情合成，
  缺失时用 gRPC 补。一分钟的合约到齐即决策，最迟分钟结束后 20 秒。15:00 那根约 27 分钟后才到，只影响下一交易日。
- **期权仓位无账本**：每次决策从归档状态重放当天全部分钟，迟到数据和重启自动得到同一结果。
  归档最后一日不是上一交易日时不交易并报错。`data/position.json` 只记录已发布的目标和待清零的旧合约。
- **核对**：与用户脚本 `index_corr07_calc.py` 加规格流程逐根比较，IC、IM 期货 1.8 万根、期权引导 17,779 根，
  原值误差在浮点精度内，仓位差异 0。重放命令：
  `cta-cn-index-option --config <配置> --replay out.csv [--through YYYYMMDD] [--vendor-file mdl_13_78_0.csv]`。

### IM 期权因子并入 IM 投票（2026-12-29）

用户要求把 2 个期权因子当成 IM 的普通因子：与 7 个期货因子一起等权，9 票合成一个均值，再过 IM 的开平阈值，只持一个仓位。
上文“IM 期权”单独的袖子和 Manager 策略组 `cn-futures-index-option-01` 停用。

- `cta-cn-index-option` 仍计算因子，配置 `publication` 为 `null`，不再推送目标；其 `/state` 里的 `target` 只是参考。
- 时序 01 的 IM 配置增加 `option_votes`：`{"url":"http://127.0.0.1:19404/state","factors":["qlib158_STD60","oi_corr60"]}`。
  只在 IM 的 1 分钟频段交易时计票。`/state` 的 1 分钟 `rules` 末尾列出这 2 个因子，Viz 因此显示 9 票，无需改动。
- 期权票比分钟收盘晚约 4 至 9 秒到，票变化时立即重新合成；在此之前沿用上一分钟的票。
- 期权进程停止、超过 60 秒不更新或缺少因子时，沿用最后一次的票（`data/products/IM/option_votes.json`）并写错误日志；
  从未收到过票时 IM 保持原仓。期权进程日内重启，在它重算出当天分钟之前也沿用旧票。
- **归档缺日检查**：12-28 的 `cn-daily` 因供应商文件不完整失败，期货归档和主力表一起停在 12-25，期权进程 12-29 少算了一天。
  现在期权归档已有某日而期货归档没有时，期权进程报错并不再决策。
- 切换 2026-12-29 16:00（收盘后）：9 票为 5 多 2 空 2 平，均值 3/9，目标 +1 手；旧策略组已在 Manager 停止并删除。
  回滚文件在时序 01 的 `data/ops/im-option-votes-20261229T160022/`。

## 国债 T 1 分钟 12 条（2026-12-25）

用户给定的“10年期国债T 1分钟 12条”，上创元实盘（时序 01，成员 `cn-futures-time-series-01-t-summary`），只交易 T，TF、TL、TS 不交易。
规则：[T_dec12_1min.json](../config/cta_cn_futures_rules/T_dec12_1min.json)；合成方式与股指相同（`mean`，round(均值 × 手数)），满仓 1 手。

- 三个因子原值 × 不同平滑窗口共 12 条，规则 id 为 `<因子>_ma<平滑窗口>`。`fl_med_run1440` 的连续段长度从段起点累计，可超出 1440 根窗口。
- **原值大部分时间缺失**：最高价等于最低价的分钟、没有中单的分钟都会让整个窗口缺失。2026 年 `px_cloc_trend720` 约 5% 的分钟有原值，
  两个中单因子约 20%，其余按规格沿用上一值。`px_cloc_trend720` 最长约 115 个交易日没有原值，所以 `history_days` 用 240。
- **核对**：2026-06-01 至 12-23 共 35,955 根与用户脚本 `bond_t_dec12_calc.py` 加规格流程逐根比较，12 条仓位差异 0。
- 起始因子仓位取自 12-24 收盘的重放（均值 +2/12，目标 0 手）。

## 化工、橡胶 1 分钟（2026-12-28）

用户给定的“化工、橡胶 1分钟单品种”：27 个因子原值、13 个品种 101 条规则，上创元实盘（时序 01）。MA 不交易。
RU、NR、BR 原有的小时规则和日频规则全部删除，由新规则替换；TA、PX、PR、EG、PF、L、PP、V、PG、PL 为新增。

- 规则文件 `config/cta_cn_futures_rules/<品种>_1min.json`，规则 id 为 `<因子>_ma<平滑窗口>`。合成方式 `mean`，每品种 1 手，`history_days` 120。
- 国内五档，规格中的 10 档、20 档量等于前五档的量。`sr_5660d133e7` 的 `lv4_imb` 只要求第五档价格有效且盘口不倒挂，
  与要求全部五档有效的 `lv4_imb_turn90` 原子不同。
- 与规格的差别：手数是固定整数手，不按资金折算；合约是按日确定的主力；成交由执行端完成，不是 3 分钟 VWAP。
  1 手时 RU、NR、BR 约 13%–17% 的分钟有仓位。
- 规格“填充后仍缺失超过 8% 则仓位为 0”没有在引擎中实现；2026-09-01 至 12-23 的 101 条最高为 5.7%。
- 核对：2026-09-01 至 12-23 共 2,617,605 行与用户脚本加规格流程逐根比较，仓位差异 0。
  运行 `PARITY_RULES='{}_1min.json'` 的 `index_minute_parity_dump`，参考脚本在 `/mnt/nvme-raid0-28t/fanghaizhou/chem_rubber_1min/`。
- 起始因子仓位取自 12-28 收盘的重放（当天分钟取自 18312 gRPC，同一映射在 12-25 与复权文件逐字段一致）。
  首批目标：EG、PP、PL 多 1 手，TA、PR、L、V 空 1 手，其余 0。
- 换装 15:57，回滚文件在时序 01 的 `data/ops/chem-rubber-20261228T155720/`。
- 踩坑：账本里的郑商所合约必须是原生三位年月（`TA703`），写成 `TA2703` 时 Manager 返回 400。
  推送只在仓位变化时触发，直接改账本后要让 `positions_summary.json` 的方向为 0，再执行 `ctl recompute <品种>`。

## 橡胶、黑色、国债 1 分钟（2026-12-31）

用户给定的“橡胶、黑色、国债 1分钟”，47 个因子、144 条规则，直接替换时序 01 上这三个板块的原规则；化工 9 个品种同时下线平仓，规则保留。
RB、HC、I 各 4 条，JM 3，J 1；RU 37，NR 32，BR 33；T、TF、TL 各 7，TS 5（TF、TL、TS 为新增品种）。

- 只换因子：合成仍是 v3（0.3 开 / 0.1 平），原有品种手数不变，TF、TL、TS 各 1 手。规格是均值直接作仓位并按资金折手，
  “缺失超过 8% 仓位为 0”没有实现；回放中各规则填充后的缺失都低于 8%。
- 新增 15 个因子，在 `newlib.rs`、`newlib/formula.rs`、`newlib/session.rs`。
- 1 分钟分位的并列容差由 0 改为 1e-12。`wq101_095`、`cn_features_baseline_136` 等离散因子的 z 只差舍入误差，
  精确比较时分位由误差决定：TS `cn_features_baseline_136_ma30` 在 19380 根中有 2940 根仓位因此不同。
- 核对：2026-09-01 至 12-23 与用户脚本加规格流程逐根比较，用 `index_minute_parity_dump`，
  参考脚本在 `/mnt/nvme-raid0-28t/fanghaizhou/rubber_black_bond_1min/`。
  参考按同一容差计算时仓位差 100 行，都来自 `wq101_018`（RU 99、NR 1）原始值里的排名并列。IF、IH、IC、IM 现有规则改容差前后逐根相同。
- 上线：2026-12-31 16:00 收盘后，程序 `cd1fa900`，备份 `data/ops/rubber-black-bond-20261231T160020`；化工下线前的备份是
  `data/ops/chem-pause-20261231T152315`。起始仓位用 HFQ 加当天行情算到收盘，两个起始日结果相同。

## 化工、黑色、橡胶 1 分钟（2026-12-30）

用户给定的“化工、黑色、橡胶 1分钟”，66 个因子，用于时序 01，只替换因子，合成与手数沿用线上（v3，0.3 开 / 0.1 平，每品种 1 手）。
化工 9 个品种各 2 条（新增 MA、EB），黑色 RB、HC、I、J、JM 各 3 条（新增 I，原小时规则删除），RU、NR、BR 各 62 条。
PR、PL、PG、AO、FG、SF、SM 不在规格中，保持原规则。

- 规则文件 `config/cta_cn_futures_rules/<品种>_1min.json`。K 线与 wq101 / gtja191 公式在 `newlib/formula.rs`；
  `cn_features_*` 老库因子在 `newlib/session.rs`，只用买一卖一有效的 bar，历史在每个小节断开处清空。
- `cn_features_td_ti_033` 要求小节内满 100 根，日盘小节最长 90 根，所以只在 22:39–22:59 有新值，其余时间沿用。
- `bk20_ntl_tail240` 按用户脚本，每根 bar 用自己当时的滚动均值和标准差判断离群（`RunningTail`），与 `Tail` 不同。
- 与规格的差别：规格是均值直接作仓位并按资金折手；“缺失超过 8% 仓位为 0”没有实现（回放中只有 RU 的 `fl_small_trend720` 超过，16%）。
- 核对：2026-09-01 至 12-23，219 条规则约 569 万行与用户脚本加规格流程逐根比较，化工、黑色仓位差异 0；
  橡胶 112 行不同，来自相等值的末位舍入和 RU 一个收盘价不变的相关窗口。参考脚本在
  `/mnt/nvme-raid0-28t/fanghaizhou/chem_black_rubber_1min/`。
- 橡胶每品种预热约 80 秒；回放中 1 手每天约 68 手换手。

## 板块分类（2026-12-30）

用户给定的唯一分类，8 个板块 48 个品种；`src/cta_cn_futures/sectors.rs`、Manager 的 `nav/sectors.rs` 与截面 01 的组合都用它。

| 板块 | 品种 |
|---|---|
| 能源 | SC FU LU BU PG |
| 化工 | TA PX EG PF MA L PP V EB |
| 黑色 | RB HC I J JM |
| 有色 | CU BC AL ZN PB NI SN SS LC AU AG |
| 油脂 | A B M Y P OI RM |
| 橡胶 | RU NR BR |
| 股指 | IF IH IC IM |
| 国债 | T TF TL TS |

- 表外品种（SI、PS、FG、SA、AO、SH、SF、SM、PR、PL、AD、PT、PD 等）没有板块，面板显示「其他」。
- 原「贵金属」「硅」取消。主配置 `sectors` 仍写「硅」时程序拒绝启动，时序 02 换装时须把阈值写进 LC、PS、SI 自身配置。
- 截面 01：硅组合取消，全商品为 40 个品种，能源没有单独组合。Manager 组里已不在配置中的成员由发布程序发 0 手。

## 上线记录：新因子与板块分类（2026-12-30 午休）

生产机 10.61.10.32，均在 12:41–12:57 完成，程序为 `a6540dad`。

| 部分 | 内容 | 备份 |
|---|---|---|
| 时序 01 | 化工、黑色、橡胶 17 个品种换成新 1 分钟规则，新增 MA、EB、I，v3 0.3/0.1，每品种 1 手 | `data/ops/chem-black-rubber-20261230T124110` |
| 时序 02 | 换程序；`硅` 阈值移到 LC、PS、SI 自身配置，数值不变，账本不变 | `data/ops/sectors-20261230T124531` |
| Manager | 发布目录 `20261230T044200Z-sectors` = 线上 `dc30d3c` 只加 `c7521dc`；main 上 12-28 之后的其他改动没有带上 | 回退到 `20261228T022320Z-nav-open-inventory` |
| 截面 01 | 新组合；`silicon` 组在 Manager 停用 | `data/ops/sectors-20261230T125610` |

- 时序 01 各规则的起始仓位用 HFQ 加当天行情算到 11:30（两个起始日结果相同），原有品种沿用切换前的方向。NR 当天换到 `nr2703`，历史价按两合约收盘价差平移。
- 重启会让仍在运行的品种改用归档分钟重算历史：AO `baseline_058` 分位由 0.125 变为 0.875，旧程序重启后同样如此。
- 午休重启会丢掉下午第一根分钟（股指 13:00、商品 13:30），01、02 都出现；多数品种几分钟内由 Market Replay 补齐。
  RU、NR、BR 每分钟都在换仓，回补重算期间账本已变，被拒收（`historical repair would replace the current target ledger`）。
  短窗口因子因此暂时偏离，13:38 与独立重算的均值差在 0.07 以内。以后尽量在 15:15 之后重启。
- 截面旧 `silicon` 组当天停用后 retire。

## 用归档校对成交（2026-12-30）

`cn_futures_backtest_verify` 是 `lgq_backtest_verify` 的国内期货版，报告页共用：读一个时序实例的配置，用 HFQ 分钟归档
跑线上因子引擎和 v3 合成，每次目标变化按信号后 3 根交易分钟的 VWAP 成交，输出 `report.html`
（汇总、分频段、分板块、分品种）、`trades.csv`、`targets.csv` 和 `pnl.csv`。

    cn_futures_backtest_verify --config <主配置副本> --minutes <baseline_data_1min_hfq> \
      --days <baseline_data_1day_hfq> --dominant <roll/result> --fees fees.json \
      --option-votes im_options.csv --start 2026-12-01 --end 2026-12-30 --output <目录>

- 成交口径与 Manager 的 Paper 账户相同：每次目标变化各用自己的窗口，先平后开、先开先平，区分平今和平昨。
  换月按新主力价收平、开两笔手续费，不计换月滑点。
- 只回放在线品种，且只支持 1 分钟规则、日频规则和 IM 期权票；含小时、5/15 分钟规则或日频动量的品种直接报错，不会跳过。
- `im_options.csv` 由 `cta-cn-index-option --config <配置> --replay im_options.csv` 生成。
- `fees.json`：品种 → `multiplier`、`source`、`open`、`close_today`、`close_yesterday`（`per_lot`、`rate`）。
  创元费率等于 OpenCTP 公布值的按金额部分减 0.74e-6，已查询的 18 个品种全部吻合。
- 整段回放都用当前的规则和手数，期初空仓，所以结果不是账户实际盈亏。
- 输入、独立复算脚本 `check.py` 和结果在 `/mnt/nvme-raid0-28t/fanghaizhou/cn_verify/`。

## 实例命名与板块参数（2026-12-17）

用户要求时序、截面分开并统一命名，清理旧编号：

- 时序程序的实例名 `cn-futures-time-series-NN` 直接作为策略组名（附加品种 `-<品种>`）；截面程序只接受
  `cn-futures-cross-sectional-NN`（配置 `config/cn_futures_cross_sectional_01.json`）。旧名 `cta-cn_futures-NN`
  只为测试样例保留解析。面板、nginx 与 ctl 不再接受 `01/02/03`。
- 主配置新增 `sectors`（化工、黑色、有色、油脂、贵金属、橡胶、硅、股指、国债），每个板块可设 v3 组合阈值
  `combination` 与手数 `lots`；品种自身 `aggregate` 优先，其次板块，最后默认。`GET /api/products/<品种>` 返回
  `sector`、`sector_settings`、`product_combination`。修改 `sectors` 需改主配置并重启。时序 01 设 `油脂` 0.3/−0.3/0.1/−0.1，
  时序 02 设 `油脂`、`硅`、`股指` 同值；各品种手数仍在自身 `aggregate.lots`。
- 迁移（12:19–12:24 午休）：时序 01 停 worker，创元 41 个旧组 `cn-futures-01*` 全部 stop，33 个无持仓的随即 retire；
  目录改名、只保留名单上 17 个品种（其余配置移到 `config.retired-rename-20261217/`）；新 worker 绑定 17 个新组。
  当时发现两处缺陷并修复（arbmm `76091d89`）：只有日频规则的 v3 品种不绑定成员；绑定后新启动的发布器不立即推送。
  修复前用新组令牌按 worker 当前仓位手动推送，账户逐合约净目标与迁移前一致（版本 8260 → 8368）。8 个有持仓的旧组
  在 13:30 开盘后由执行端内部对冲（旧成员买回、新成员卖出，同价，无柜台委托和成交），13:35 账本为 0 后 retire；
  创元账户剩 17 个新组，净目标与迁移前一致。Manager 策略目录里 12 个未被引用的旧名字删除，133 个被历史引用的保留。paper01、paper02 按新名改写自身事件后重建并回填（保留 12-01 起历史），
  备份在 Manager `run/cn-futures/run/rename-20261217/`。缺口告警改为 `cta-cn-futures-gap-alert@time-series-01`。

## 01 日频投票

2026-12-13，01 在原来的 36 个配置品种、25 个在线品种中启用下表的 18 个日频因子。
截至 2026-12-11 的原始值、z、五个信号及投票均与独立计算一致。部署前后 36 个品种的合成仓位不变。
预检和上线核对收据位于 `data/ops/cn-day-20261213/`（Git 忽略）。日频就绪和实时接续分别检查，
后者以各品种的 `live_ready` 和 `error` 为准。

`day` 是品种 v3 合成的一票。日频仓位按原值参与所有启用因子仓位的等权平均，缺失时不计入分母。
不创建独立 Manager 成员，手数和开平阈值沿用品种设置。下表的配置文件可用于
`POST /api/products/<品种>/factors` 的 `dry_run`。API 用 `frequencies.day`，品种配置文件用
`"day": {"enabled": true, "factor": "ts_mom_3d"}`，与小时、分钟开关独立。

| 板块 | 品种 | 日频规则 |
|---|---|---|
| 化工 | V | [行为动量 20 日](../config/cta_cn_futures_rules/V_day.json)，截面只有 V，波动率不会低于中位数 |
| 黑色 | RB、HC、J、JM、FG、AO、SF、SM | [时序动量 3 日](../config/cta_cn_futures_rules/RB_HC_J_JM_FG_AO_SF_SM_day.json) |
| 油脂 | A、B、M、Y、OI、RM | [时序动量 40 日](../config/cta_cn_futures_rules/A_B_M_Y_OI_RM_day.json) |
| 橡胶 | RU、NR、BR | [稳健动量 10 日](../config/cta_cn_futures_rules/RU_NR_BR_day.json)，有收益的品种按日截面平均秩标准化，再取完整 10 日均值 |

- 数据来自 `CTA_MINUTE_ROOT` 下各品种原生 `baseline_data_1min` Parquet。逐合约以成交量加权正 VWAP 的有效分钟，
  按昨日成交量最大合约计算同合约收益。非橡胶品种对完整窗口内的收益按下限 −0.999 计算复利。
- 全合约 20 日均量需达到 10,000 手。AO、BR 屏蔽前 120 个有收益日。过滤只作用于原始因子。
  z 使用最近 48 个交易日内至少 24 个真实值的样本标准差，不截断，NQ 关闭。
  当天缺失只替换本次分子中的观测值，取窗口内最后真实值。标准差为零时信号缺失。
- 日频投票取前 5 个交易日 z 符号的均值，缺一则无票。休市时可预热下一交易日投票，尚未接上实时行情时不据此发布。
  交易日切换时不沿用旧日投票。等待日频输入期间保留已有合成目标，读失败自动重试。
- 用 `./cta_cn_futures_ctl.py status RB` 或 `/products/rb/state` 查看 `frequencies.day.vote`，
  其中 `signal_day` 是最后一个信号日，`signals` 按时间正序，`position` 是对下一交易日的投票。
  `recompute RB --freq day` 异步重读，完成后查看 `factor_ready` 和 `error`。运行环境的控制脚本从
  `data/config-access-token` 读取写入凭据。

## 01 新库因子：日频 3 条、小时 15 条（2026-12-15 上线）

按研究公式文档实现，在 v3 合成中作为新增票，与已有因子、动量日频票并列。品种合成、手数和开平阈值不变。
实现位于 `src/cta_cn_futures/newlib.rs`（原子、共用算子、收盘 NQ、滞回）和 `day_rules.rs`（日频规则）。

| 频率 | 板块 | 品种 | 配置文件 |
|---|---|---|---|
| 1h | 股指 | IF（14 条，含 `fl_ls_tail240`） | [IF.json](../config/cta_cn_futures_rules/IF.json) |
| 1h | 股指 | IH、IC、IM（13 条） | [IH_IC_IM.json](../config/cta_cn_futures_rules/IH_IC_IM.json) |
| 1h | 硅 | LC：现有 8 条加 `lv4_pskew_skew5`，2 手 | [LC.json](../config/cta_cn_futures_rules/LC.json) |
| 1h | 硅 | PS：`lv4_pskew_skew5` | [PS.json](../config/cta_cn_futures_rules/PS.json) |
| day | 油脂 | A、B、M、Y、OI、RM：动量 40 日加 `px_oc_signcorr15` | [A_B_M_Y_OI_RM_day.json](../config/cta_cn_futures_rules/A_B_M_Y_OI_RM_day.json) |
| day | 橡胶 | RU、NR、BR：稳健动量 10 日加 `bk20_ntl_mean15` | [RU_NR_BR_day.json](../config/cta_cn_futures_rules/RU_NR_BR_day.json) |
| day | 硅 | LC、PS、SI：`sr_cb388dfcc7` | [LC_PS_SI_day.json](../config/cta_cn_futures_rules/LC_PS_SI_day.json) |

SI 不配小时 `lv4_pskew_skew5`（2026-12-15 确认去掉）：工业硅五档逐档相邻，`(卖五 − 中间价) − (中间价 − 买五)` 恒为 0，
5 根偏度方差为 0，2025-10-30 以后再无因子值。回测中的 z 沿用至今，仓位冻结；实盘预热无法就绪。

2026-12-15 17:30 起部署：新二进制先对 36 个现有品种预检并重启，重启前后仓位与推送目标一致；随后经控制接口
修改 A、B、M、Y、OI、RM、RU、NR、BR、LC 的规则，`add` 并 `online` IF、IH、IC、IM、PS、SI（`history_days` 240）。
收据位于 `data/ops/newlib-deploy-20261215T093215Z/`（Git 忽略）。

**小时规则**：因子名不属于 cn_features 时按新库解析。
只允许 1h 且 `v2`。原始值先乘方向再做 z（120 根、至少 60 个、截断 ±3σ、缺失沿用），分位为最近 48 根内至少 24 个 z
中小于等于当前值的比例，差值不超过 1e-9 的视为相同（离散因子的相同 z 只差末位，不容差会被舍入决定）。
开平用频段的 0.90/0.10、0.30/0.70。NQ 用后复权收盘，第 t 根用第 t−1 根收盘的结果：最近 120 个有效收盘的
涨离最低 / 跌离最高，与各自 120 个有效值的线性插值分位比较，不足 60 个两闸关闭。小时 bar 新增 TWAP，
取各分钟 TWAP 的均值，与 `baseline_data_1h_hfq` 一致。规则加入时从空仓开始，下一根实时 bar 起按信号开仓。
预热需覆盖最长窗口和完整 z / 分位窗口，校验按每天 4 根要求 `history_days`（240 根窗口需 164 天）。
运行中新增的品种默认 240 天。

**日频规则**：`day.rules` 与动量 `day.factor` 并存，API 的 `frequencies.day.rules` 中动量因子名解析为动量票，
其余为新库规则。读取 `CTA_DAY_HFQ_ROOT`（默认 `baseline_data_1day_hfq`）下全部日线，从首日空仓重放，
z、分位、滞回同上，NQ 用当日收盘。第 t 日的仓位自下一交易日起作为一票，文件约在当日 18:00 生成。
研究清单中黑色板块的 `factor_trades_018` 未采用：老库落盘列存的是上一根的 `small_order / amount`，
回测输入比实盘可得的当日值晚一天，两者不是同一信号。黑色日频仍只有时序动量 3 日。

**一致性核对**：`new_library_parity_dump`（`PARITY_OUT=<dir> cargo test --lib new_library_parity_dump -- --ignored`）
经引擎与日频重放输出逐根原始值、z、分位和仓位。按公式文档独立实现的 Python 对 IF、IM、LC、SI 小时
和 LC、PS、A、RU 日频逐根比对，缺失位置一致，数值差不超过 1e-10（多为 1e-14 量级），仓位完全一致。
沙箱预检经 gRPC 分钟线实时路径对 IF 14 条和 LC 新规则得到与研究小时文件相同的末根原始值、z 和分位。

## linear-01：黑色截面期限结构（2026-12-14）

`cn-futures-linear-01` 是独立的盘后进程（`cta-cn-linear`），不依赖 Redis、gRPC 或 01 的二进制。
它位于 `/home/fanghaizhou/cta-cn_futures-linear-01`，PM2 名为 `cta-cn_futures-linear-01`，HTTP 端口为 `127.0.0.1:19402`。
暂不连接 Manager，也不执行。

- 品种固定为 RB、HC、J、JM、FG、SA、AO、SH、SF、SM。数据来自 `CTA_MINUTE_ROOT` 的原生分钟 Parquet，
  同一个交易日 10 个品种的文件都到齐后，才计算下一交易日的仓位。
- 合约日价为成交量和 VWAP 都为正的分钟的成交量加权价。可交易合约须未过交割月 15 日，
  且成交量至少为当日最活跃合约的 1%。
- 五个因子：近月次近月对数年化；主次简单展期的 20 日、60 日均值；主次对数的 90 日均值；近月次近月日值的 90 日均值。
  窗口须完整。20 日均量不足 1 万手时因子为空。首笔开盘收益晚于 2021-01-10 的品种（AO、SH），
  前 120 个有收益的交易日因子为空。
- 信号为 sign(因子 − 当日 10 个品种中有值者的中位数)。单因子仓位为前 5 个交易日信号的均值，缺一天则为空。
- 品种手数 = round(k × 五个因子仓位之和)，空仓位按 0 计，0.5 远离 0 取整。
  下单合约为信号日成交量最大、价格为正、未过交割月 15 日的合约。
- 可配置的只有每个品种的 k 和开关。k 写在 `config/cta_cn_futures_linear_01.json` 的 `lots` 中，初始值均为 2。
  `disabled` 列出关闭的品种：它们的目标为 0，但仍参加截面中位数。
  修改文件后一分钟内自动生效，不用重启；配置无效时沿用原值，`/state` 的 `config_error` 会给出原因。
- 只读面板为 `http://124.223.189.200/cta-cn-futures/02/`，与 01 使用同一页面，复用原 02 的公网路由和 19402 反向隧道。
  每个品种在 `day` 频段列出 5 个因子及其因子值、当日中位数、近 5 日信号、仓位和折算手数（k × 仓位）。
  品种合成为「线性」，「品种手数」即 k；标题旁显示目标手数、下单合约和信号日。
  与 01 不同，02 的「策略开关」和「品种手数」可在面板上修改：`POST api/config` 写入配置文件，立即重算。
  写入凭据为 `data/config-access-token`，用 `…/02/#access=<凭据>` 打开一次后浏览器会记住。
- `scripts/cta_cn_futures_ctl.py -i 02` 控制本实例：`list / show / status / online / flatten / roster / aggregate --lots`。
  u171 的交付副本（`/home/u171/cn_futures_ctl/`）在安装时嵌入 01 与 02 的凭据，仓库副本的 `EMBEDDED_TOKENS` 保持为空。
  任一实例的凭据更换后需要重新安装这份副本。
  2026-12-14 云端 nginx 放行了只读的 `GET api/products/<品种>`（备份 `cta-cn-futures.bak_20261214T083629Z`）；此前 01 的公网面板也因缺少这个路径而读取失败。
- 运行时只读接口：
  - `/targets`：`VENUE:合约 → 手数`。
  - `/state`：各因子的原始值、近 5 日信号、仓位和中位数。
- 落盘文件：
  - `data/positions.json`：当前决策。
  - `data/positions_history.jsonl`：每次决策变化追加一行。
  - `data/daily/`：逐合约日汇总缓存。
- `--replay <目录>` 输出 `combo.csv`（品种等权组合与各品种日收益）和 `sleeves.csv`（50 条因子×品种 sleeve）。
  每条 sleeve 按自身仓位变动付 5 个跳点，没有仓位的日子记 0。

## 01 名单收缩与油脂换用 cn-02 配置（2026-12-17）

用户要求创元实盘的时序只保留黑色、油脂和橡胶。10:2x 经控制接口（先试算再写入）：

- 名单 17 个：黑色 AO、FG、HC、J、JM、RB、SF、SM（SA 原已下线、SH 未配置），油脂 A、B、M、Y、OI、RM，橡胶 RU、NR、BR。
  FU、IC、IF、IH、IM、LC、NI、PB、SI、SN、SS、V、ZN 下线，目标归零；PB、SN、V 各空 1 手被平。
  BR 曾被一并下线（空 1 手归零），随即恢复上线，按规则从空仓重新决策。
- 油脂六个品种删除 1h 规则和日频动量 `ts_mom_40d`，换成 cn-02 的两条日频规则
  `cn_features_factor_trades_018`（多，关）与 `px_oc_signcorr15`（空，关），组合阈值 0.3/−0.3/0.1/−0.1，
  手数 A 2、B 2、M 3、Y 1、OI 1、RM 4。写入时恰逢大商所 10:15 小节休息，10:30 后 M 开空 3 手、Y 开空 1 手，B 为空 2 手。
- 修正（arbmm `5c6cd9c5`）：下线的只有日频的品种曾把 v3 合约退回旧小时账本的合约（V 退回 `v2701`，目标仍为 0）；
  现在只采信仍在交易的频率的决策合约。01/02 同时换装，重启前后 55 个品种的目标不变。
  配置备份 `~/cta-cn_futures-01/config.bak_20261217T021631Z`。

## Manager paper 账户：linear-01 与 cn-02（2026-12-16）

linear-01 与 cn-02 都把决策推给国内 Manager 的 **paper 账户**（无执行端，Manager 按理论 TWAP/VWAP 模拟成交，见
crypto_cta_manager `docs/paper_accounts.md`）。推送方式与 01 相同：配置 `publication` 段用 Manager 登录自动绑定、
领取组推送令牌，失败自动重试。

| 实例 | 目录 / PM2 | HTTP | 面板 | Manager 账户 / 策略组 |
| --- | --- | --- | --- | --- |
| linear-01 | `cta-cn_futures-linear-01` | 19402 | `/cta-cn-futures/cross-sectional/01/` | `cn-futures-paper01` / `cn-futures-linear-01`（每品种一个成员 `<组>-<小写品种>`） |
| cn-02 | `cta-cn_futures-02` | 19403 | `/cta-cn-futures/time-series/02/` | `cn-futures-paper02` / `cn-futures-02`（IF）与 `cn-futures-02-<小写品种>`，成员 `<组>-summary` |

linear-02（paper02 上的 linear-01 副本）当天退役：PM2 删除，目录改名 `cta-cn_futures-linear-02.retired-20261216`。
同名目录里 11-24～11-27 推送易达 paper 的旧 cn-02（19402，已停用）曾归档到 `~/cta-cn_futures-02.yida-20261127`，2026-12-17 按用户要求删除。

### cn-02

与 01 同一程序（`cta-cn-futures`），时序 v3：每个品种一个仓位，日频规则与小时规则的仓位**等权一起求均值**
（日频决策从下一交易日起计入，小时每根 bar 收盘更新），组合阈值 `aggregate.combination` 为开多 0.3、开空 −0.3、
平多 0.1、平空 −0.1，先平后开。因子分位滞回 0.9/0.1/0.3/0.7，NQ 只挡开仓；原始因子值先前向填充再做 120 根截断 z。
品种手数（`aggregate.lots`）：A 2、B 2、M 3、Y 1、OI 1、RM 4、LC 6、PS 10、SI 12，股指固定 1。

| 品种 | 日频规则 | 小时规则 |
| --- | --- | --- |
| A、B、M、Y、OI、RM | `cn_features_factor_trades_018`（多，NQ 关，取上一根日线的小单金额/成交额）、`px_oc_signcorr15`（空，关） | 无 |
| LC、PS、SI | `cn_features_factor_trades_018`（多，0.20/0.80）、`fl_lnet_turn15`（多，0.20/0.80）、`sr_2a6f599dd6`（空，0.50/0.50）、`bk20_dist_lead5`（多，0.50/0.50）、`sr_cb388dfcc7`（空，0.50/0.50）、`fl_ms_pos5`（空，0.20/0.80）、`px_low_acf5`（多，0.50/0.50）、`fl_lm_updown15`（多，0.20/0.80）、`px_cloc_corr5`（空，关）、`sr_27d9b3f6f1`（多，0.50/0.50） | `lv4_pskew_skew5`（空，关；SI 去掉：五档太密，2025-10-30 起无值）、`bk5_dist_acf60`（多，0.50/0.50） |
| IF、IH、IC、IM | `p_bk_spread_px_vwap_w60`（空，关）、`sr_e79941736f`（多，关）、`x_ls_sl_skew5`（多，关）、`bk5_ent_acf15`（多，关）、`bk5_slope_skew60`（空，0.20/0.80）、`sr_3bb3a5cd63`（空，关）、`sr_3688a59eea`（空，关）、`bk5_dist_corr15`（空，关）、`fl_ls_share_skew60`（空，关） | `px_mid_corr240`（空，0.50/0.50）、`px_mid_acfslow240`（空，关）、`fl_logavg_std15`（多，0.50/0.50）、`bk20_near_turn30`（多，0.20/0.80）、`px_tr_skew15`（多，关）、`fl_lnet_signcorr15`（空，0.20/0.80）、`lv4_imb_turn90`（空，0.50/0.50）、`px_twap_acf60`（空，0.50/0.50）、`c_px_gap_bk20_qty_w240`（多，0.50/0.50）、`x_sml_b20_skew60`（空，0.20/0.80）、`fl_snet_tail60`（多，0.50/0.50） |

因子口径按 2026-12-16 部署文档：`safe_div`（分母为 0 或非有限为空）、`logabs(x)=log(1+|x|)`、盘口 5 档整本有效、
中间价用买一卖一。`cn02_parity_dump`（`#[ignore]`）导出研究 HFQ bar 上的逐 bar 原始值、z、分位和仓位；
与独立 Python 参考实现对比 13 个品种、119 条规则序列全部一致；同日预检的 gRPC 路径与研究文件最后一根 bar 一致。
`cn_features_factor_trades_018` 研究库落盘列（到 2026-08-26）只有部分日子等于上一日小单占比，无法逐日复现，按用户决定采用上一日口径。

paper02 从交易日 20261201 回填：用导出的逐 bar 规则仓位按 v3 时间线重放（小时 bar 收盘、下一交易日第一分钟计入日频、
每交易日主力合约），39 个批次经 `cn_futures_paper_backfill` 写入（账本锚点 11-30 20:59:59），
各品种 `positions_summary.json` 与小时引擎 `positions.json`（逐规则滞回仓位）预写为回放终态后启动实盘，
回放与输入备份在 Manager `run/cn-futures/run/paper02-cn02-backfill-20261201/`。
`scripts/cta_cn_futures_ctl.py -i time-series/02`（旧写法 `-i 03`）控制 cn-02，命令同 01。

## 历史配置

2026-12-08，创元 `01` 通过环境的 `cta_cn_futures_ctl.py` 上线了两套小时规则。
A、B、M、Y、OI、RM 各追加 13 条，RU、NR、BR 各追加 2 条，共 8 个新公式、84 条品种规则。
Y 保留原有的 `baseline_095`，现有 14 条。9 个品种均使用 1h 逐规则 v2、品种合成 v3，每个品种每个方向 1 手。
此次上线后配置共 36 个品种，25 个在线。创元账户在国内期货 Manager 登记 36 个组、46 个成员，组数上限为 64。
当前名单以环境的 `ctl list` 为准。[油脂油料规则](../config/cta_cn_futures_rules/A_B_M_Y_OI_RM.json) · [橡胶规则](../config/cta_cn_futures_rules/RU_NR_BR.json)

2026 年 11 月的 01 小时配置覆盖 23 个品种、196 条规则：

| 交易所 | 品种 |
|---|---|
| CFFEX | IC、IM |
| SHFE | AG、HC、NI、RB、SN、SP、SS |
| INE | BC |
| CZCE | AP、FG、OI、PF、SA、SM、TA |
| DCE | EB、J、JM、PG、Y |
| GFEX | LC |

燃料油 FU 已排除。各品种配置保留研究表的方向和 NQ。锡的 `td_pr_012` 有两个方向，
每条规则有独立的 `id` 和目标仓位。
中证500 IC 有 25 条规则，中证1000 IM 有 24 条。两者均无夜盘，连续交易时段为
北京时间 09:30–11:30、13:00–15:00。IC 的 `td_pr_002` 正反向分别保留独立规则 ID。
每个品种支持 `1min / 5min / 15min / 1h`，分别维护因子窗口、分钟接续和绝对手数账本。
所有品种的 1min / 5min / 15min 均关闭、空规则。新增频率默认关闭、空规则。
每个品种的每个频段独立输出 `-1/0/+1` 手。复用 CN 原始因子、Prep 小时归一化、
百分位和开平仓判断。可通过组级发布凭据整批推送 Manager。
该进程使用公司 Redis；本机禁止执行 CTP SDK 的约束保持有效。

2026-11-19，原生单合约历史预检曾卡在国际铜的买五档和高低价窗口。
改用正式 HFQ 后，21 个品种的 147 条规则全部通过预检，随后切换进程并核对原有账本。
当时的运行代在休市期间加载了历史，等待各品种下一交易时段的 ZMQ 接续。

因子替换前用候选配置通过环境本地 `preflight`；仅替换规则，不修改开平阈值、
手数或事实仓位。历史预热不产生目标；接上实时行情后，最新一根未决策的 bar 补做一次决策（见「Manager 发布」），之后按实时 bar 更新。

## 02：易达仿真镜像（2026-11-24）

`cta-cn_futures-02` 位于 `/home/fanghaizhou/cta-cn_futures-02`，HTTP `127.0.0.1:19402`。它复制 01 中上期所品种的 1h 规则（SN 14 条，
AG 6、HC 5、NI 6、RB 6、SP 6、SS 4），从空账本启动，发往易达官方仿真 `sh_dev_yida_paper01`。
策略组为 `cn-futures-02`（SN）和 `cn-futures-02-<品种>`，成员为 `<组>-1h`。各组令牌在 02 环境的 `env.sh` 中，
变量名为 `CN_CTA_02_PUBLISH_TOKEN[_品种]`。Manager 登记用 `~/.config/cn-futures-cta-manager/admin-login.env` 会话，
通过 `extend-scope` 完成（revision 8，原 `yida-paper01-rb` 组和 Exec 账本不变），收据在 `data/ops/yida-cta02/`（Git 忽略）。
易达执行白名单扩至 sn2701、ag2702、hc2701、ni2701、rb2701、sp2701、ss2701，单笔和绝对目标仍为 1 手。
国际铜 BC 未纳入：仿真账户 bc2612 有 5 手历史多仓，纳入后 Exec 会按目标平掉。
预检全部规则就绪。下一时段行情接续后，最新一根 bar 补做决策并立即发布。

## Manager 发布与策略归因

`01 / 02` 各自使用环境目录、配置、数据目录、HTTP 端口和进程名。生命周期脚本从配置读取实例名并核对目录，禁止用 `01` 的目录启动 `02`。`config/cta_cn_futures_01.json` 维护锡规则与 `additional_products`；`config/cta_cn_futures_02.json` 是关闭、空规则的独立实例模板。

- 按品种与频段生成一个策略，如 `cn-futures-01-1h`、`cn-futures-01-sa-1h`。
- 同品种的策略组成独立发布组，每次提交该品种的完整策略批次。01 实例的 SN 沿用
  `cn-futures-01`，附加品种 RB、SA、SM 分别使用 `cn-futures-01-rb`、
  `cn-futures-01-sa`、`cn-futures-01-sm`。各品种共用 Redis 入口，独立封 bar、触发发布和重试。
  Manager 把账户全部策略的完整目标交给 Exec；与 crypto 一致，由 Exec 轧差、内部对冲并归因成交。
- 01 的每个品种使用一个 `1h` 策略，纯碱为 `cn-futures-01-sa-1h`。
  `/state` 的 `factor_signals` 展示各因子的 `-1/0/+1` 方向，最终手数见 `positions`。
  `publication.retire_hourly_factor_members` 用于已登记旧因子的组。切换前核对并结清旧批次，随后在原组登记聚合策略。
  下一次有效实时决策在同一批次提交聚合目标和旧成员的零目标；旧成员的持仓由 Exec 内部对冲转给聚合策略，归因记录在 Exec 的 uniform order 流水。

2026-11-20 午休，01 按品种启用小时聚合。21 个品种的 147 条规则通过预检，切换前后的工作进程账本校验一致。Manager 对账后结清 11:30 已过租约的纯碱外部需求，并为锡、螺纹和纯碱登记各自的小时聚合策略。Viz 验收确认纯碱显示 10 条因子信号。发布收据位于 `data/ops/cta-hourly-live.df06r6ya/`（Git 忽略）。

发布由 `publication.enabled` 显式开启，仓库模板默认关闭。配置示例：

```json
{
  "enabled": false,
  "manager_url": "http://127.0.0.1:18202/api",
  "source_id": "native-account",
  "token_env": "CN_CTA_01_PUBLISH_TOKEN",
  "per_factor_intervals": [],
  "retire_hourly_factor_members": true,
  "products": ["RB", "SA"]
}
```

`products` 选定可发布的品种。2026-11-23，01 的实盘配置发布 19 个品种。锡 SN 继续计算本地信号，Manager 保留停发前的目标，锡持仓由人工处理。
附加品种继承 Manager 地址、源账户和归因配置，
令牌环境名在根变量后附品种后缀，例如 `CN_CTA_01_PUBLISH_TOKEN_RB`。
各组在 Manager 单独登记成员及令牌。已有 SN 归因可通过 Manager 的 `extend-scope` 注册附加品种组，
保留原组和已归属仓位。同账户的批次共享 revision；新批次随时替换目标，不等待旧批次成交或归因。

2026-11-23 收盘后，`cn-futures-01-ic-1h` 与 `cn-futures-01-im-1h` 在创元 CTP 账户分别绑定
`CFFEX:IC2612` 和 `CFFEX:IM2612`。柜台最近一次完整对账中两品种为空仓，Manager 以零手初始化，
原有目标版本 106 和 Exec 归因保持一致。gRPC 每个股指提供 38,400 根分钟、640 根小时 bar，49 条新规则全部通过预检。
切换后两个品种均完成历史预热，等待下一个日盘的 Redis 接续。实盘发布与账本校验收据由
`data/ops/cta_ic_im_latest.txt` 指向（不提交到 Git）。

`manager_url` 使用部署网关实际地址，不包含凭据；组级发布令牌只从环境变量读入，不进入配置面板、状态、出站日志或 outbox。先在 Manager 创建子策略、核对账户事实持仓并初始化 `strategy_groups`，再通过原会话授权的 `POST /api/native/sources/{id}/netting/publish-token` 为该组生成令牌。每个发布组使用独立令牌，令牌绑定对应源账户和组名。

发送端先读取 `netting/publication?strategy_group=cn-futures-01` 的组名单、完整合约范围和 revision，补齐合约零目标后，原子 POST `target-batches`。
绑定以 Manager 为准：本地计算但 Manager 已删除（退役）的策略不再发布，每批记录一条警告；Manager 名单里有而本地不计算的成员仍拒绝发布。
已“停止并清仓”的成员仍在名单内，发送端照常发送，Manager 强制其目标为 0。批次含 `strategy_group / batch_id / expected_revision / decision_us / signal_times / strategies`。`signal_times` 留存各子策略的真实 bar 决策时间；外层 `decision_us` 是整批发布时点。批次不再携带 BBO：内部对冲由 Exec 用自己的实时行情定价。

准备由 Exec 执行的账户启用 `publication.include_trading_day`。发布批次附带本次实时决策的原生交易日，Exec 接纳目标时与柜台交易日核对；Manager 接收批次不读取 Exec 副本。执行侧配置见 [Manager 目标交付](native_exec.md#manager-delivery)。

历史预热本身不发目标。2026-11-24 起，预热完成且实时行情首次新鲜可用时，最新一根已完成但未决策的 bar
补做一次决策（日志 `catch_up_decision`），按当前原生交易日立即推送。例如收盘后启动时，当日 15:00 的最后一根 bar
在下一时段开盘时决策。效果与进程整日在线时一致：收盘 bar 当场决策，目标常驻，开盘执行。
更早的历史 bar 只用于预热；账本中已决策过的 bar 不会重复决策。断网时保留最新完整目标；已派发但结果未知的请求在 `data/manager_publication.json` 中持久化，重启后逐字重试原批次，不能改写它的 revision 或部分策略。附加品种在各自
`data/products/<品种>/manager_publication.json` 保存待确认批次。拆分旧发布组前须结清旧组待确认批次。Manager 409 表示该请求未接纳，才重新获取 CAS；过期且已明确拒绝的信号不重放。任何未落盘的待发请求不得发送。

01 组首次启用逐因子发布时，已核对 Manager 只有空仓初始化记录，并归档旧的 +3 手本地信号目标。2026-11-18 从空信号账本启动，历史分钟和小时只用于因子预热，目标从接续完成后的首个有效实时小时决策开始计算。后续例行重启继续从已保存的实时决策接续。

`/state` 和 `/targets` 的 `strategy_group / strategies / manager_publication` 对应主品种，
附加品种状态在 `products`，也可从各自的 `/products/<小写品种>/state` 和 `/targets` 读取。已有 `positions` 是本地聚合展示，消费端不能把它与 `strategies` 再求和。发布状态显示待确认批次、已确认批次和错误，不暴露令牌。

执行与归因边界与 crypto 一致：Manager 只路由策略目标并读取 Exec 证据计算策略 NAV；Exec 的策略账本见 [Strategy ledger](native_exec.md#strategy-ledger)。环境切换必须另行完成真实输入预热、归因初始化与存量持仓核对，不能直接把旧聚合策略的真实归属改名。

## 数据接续

国内期货 CTA 使用按交易日主力拼接的 `baseline_data_1min_hfq` 预热因子窗口，
原生合约分钟用于接续公司 Redis 和发布目标。复权基准采用已完成档案交易日；
若下一交易日换主力，用已确认的上一日参考价差调整历史价格，保持新主力原生价格基准。
成交额、手数和大小单分桶保持原生单位。

1. 启动后立即订阅公司 Redis `10.61.20.11:9380`，在内存中持续接收。订阅连接每 5 秒发送一次 PING，5 秒未收到 PONG 时断开重订，重新校验分钟接续。
2. 从 REST `http://127.0.0.1:18313/api/v1/dominant` 按交易所和品种选择主力。郑商所参考代码如 `SA2701` 转为 `SA701`，用于 Redis 匹配和 Manager 目标。
   下一原生交易日只采用明确的 `scheduled_next`，不推算交割月份。
3. 从 `http://127.0.0.1:18312` 的 `cn_market.v1.CnFuturesMarket` 分页获取同一代 HFQ，
   再请求档案收尾和之后的原生分钟，以及阈值和时段。参数未齐时暂存原始 Redis；
   参数齐后复用共享 `cn_futures_core`，持续合成
   1min baseline。首次接入的残缺分钟丢弃，第一根完整分钟固定为接续边界。
4. 启动预热依次消费 HFQ、已完成的原生历史分钟和完整的 Redis 分钟。Redis 首根完整分钟
   固定为两者的取舍边界。因子达到就绪后即可接实时，gRPC 的水位可以落后于这条边界。
5. 盘中发生缺口，记录合约、交易日和缺口起点，保留成熟的因子窗口和已发布目标。重新收到
   有效 Redis 分钟后继续决策，丢弃受缺口影响的未闭合 bar。`redis_gap_since_ms` 表示待修复缺口。
6. 2026-11-24 起盘中也回补：缺口出现后立即请求 Market Replay，它在 NFS MDL 之后用 ZMQ 分钟缓存补齐，
   通常一分钟内就能提供缺失分钟。后台重算期间新封口的实时分钟，在采纳结果后按序重放；
   重算区间内结束、没有实时决策的最新 bar 按补做决策处理一次。缺口未修复时，小时 bar 不做实时决策，
   否则会从缺口后的第一分钟起算、错位成 13:31–14:30 这样的 bar。下面描述的休市回补规则仍然适用。
   原规则：只在该品种的交易时段结束后请求 Market Replay 回补，午休和收盘均可处理。后台重算核验
   缺口内每根交易分钟，沿用缺口外已接收的 Redis 完整分钟。结果只在交易时段外、事实账本和配置
   仍一致时采用。历史重算只更新因子状态，后续有效实时策略 bar 才能发布新目标。
   回补不足时保留待修复状态和 `history_repair_error`，供下一个休市窗口重试。
7. 交易分钟的判定是时段窗口加星期规则：06:00 前算前一晚夜盘，周六白天、周日、周日夜盘不算。
   无行情时的超时缺口只检查当前交易日（当日 18:00 前）的分钟，下一交易日从它的首笔行情开始。
   2026-11-21 曾把周六 09:00 记为 ni/ss 等合约的缺口，Market Replay 无法回补，`live_ready` 一直为 false；
   11-22 修复后重启。节假日仍无日历：假期前最后一晚的夜盘时段可能在首根分钟时记为缺口，不影响 `ready`。

### 行情缺口钉钉

`cta-cn-futures-gap-alert@01.timer` 每约 15 秒运行一次独立检查。首次从 CTA
回环 `/state` 补报当前未修复缺口，之后读取环境目录 `logs/worker.error*.log` 中的
`redis_minute_gap` 事件。缺口按交易日、合约和起始分钟去重，同一批缺口合并发送。
本地 `data/redis-gap-alert.sqlite3` 保存读取位置和通知回执。钉钉确认接收后记录已发送，
发送失败保留记录并退避重试。
2026-11-24 起只报**未修复**的缺口。重启后残缺的首分钟、主力行情静默等缺口属于常态，CTA 会在盘中从
Market Replay 回补。脚本记录缺口后不立即发送：CTA `/state` 显示该合约已无缺口（`redis_gap_since_ms`
为空或晚于该缺口）时，静默关闭；10 分钟后仍未修复才发钉钉。`/state` 读不到时，30 分钟后再保守发送。

将 `scripts/cta_cn_futures_gap_alert.py` 安装到 CTA 环境的 `scripts/`，将
`scripts/systemd/cta-cn-futures-gap-alert@.{service,timer}` 安装到用户 systemd 目录。
为服务实例设置 `CTA_GAP_DINGTALK_SEND` 为已部署的 Market Replay
`dingtalk-send` 绝对路径。服务加载该渠道现有的私有环境文件
`~/.config/market_replay/env`。先在 CTA 环境目录运行
`python3 scripts/cta_cn_futures_gap_alert.py --dry-run`，再启用对应实例的 timer。

### 分钟闭合和恢复

网络请求期间 Redis 捕获持续运行；控制器先排空排队的数据和 reset 标记，再对齐。
期货 L2 接收器支持同时运行双订阅。备用连接保留各交易所按接收顺序排列的短窗口，
用交易日、自然日、合约及 SeqNo 查找最后已交付快照，核对字段后仅消费后续记录。
两条连接都断开、缺少重叠或字段冲突时，把行情 reset 传给策略记录缺口。双订阅只在内存保留快照。
分钟由交易所时间戳确认闭合，不能仅因 gRPC 请求耗时、本机时间推进，
就将滞后来源中的残缺分钟当作完整分钟。主力和次主力（market replay
`GetContractSelections(SECONDARY_OI)`，随主力一起获取）都已送出 M 分钟最后一个
快照切片时立即封 M：各合约自身实测的最小快照间隔（SHFE 500ms、CZCE 250ms，
至少观测 20 次后才启用）加上最新快照时间达到 M+60s。切片内行情无变化时交易所
不推送，此时退回主力下一分钟快照确认；拿不到次主力时同样退回。封口后若再收到
该分钟的主力快照，判为来源异常并走 gRPC 追平，不静默丢弃。

**交易所时钟兜底（2026-11-24）。** 接收线程按交易所记录全部合约（含未订阅品种）的最新交易所时间，
每条行情先放入所属品种队列，再推进该时钟；品种循环先读时钟、再排空队列。同一交易所的 Redis 推送是有序的，
所以时钟越过 M+60s+1s 时，主力不会再有 M 分钟的快照到达。此时用已收到的快照封 M（日志 `by:"venue_clock"`），
主力在分钟末的静默不再被判成缺口。
只封主力已有快照的分钟；整分钟都没有快照的仍按缺口处理。时段末尾（午休、收盘）同理：
墙钟超过结束时间 2 秒，且同交易所的行情到达最后 1 秒、5 秒内仍有推送，即可收尾，不再要求主力自己有末秒快照。
起因：当天 j2701 在 09:18:59.335–09:19:06.085 交易所无推送，PF701 在 11:29:58.500 后午休前无推送，
旧的 5 秒超时和末秒规则分别误报缺口，丢掉相邻分钟和所在小时的决策。

2026-11-18 全天与 11-19 上午的 MDL 归档统计：两者都有最后切片的分钟占比，
SN 99–100%、RB 93–97%、SA 54–57%、SM 46–53%（CZCE 次主力与 SM 主力常缺末切片）。

初始化期间，断连、身份冲突、队列丢失或缓冲耗尽会重置接续边界；gRPC 暂时失败
或落后不会清除本地分钟缓存。初始化完成后，普通交易日切换继续使用 Redis 和已预热的因子窗口。
worker 在后台每 30 秒刷新市场参数。时段窗口相同的快照升级可直接接续，窗口变化时重新对齐行情并保留账本。
来源 reset 后从完整的 Redis 分钟恢复实时决策，
Market Replay 由休市时段的后台任务处理。主力 REST 查询继续独立运行。

1h 沿用既有研究口径：连续源分钟从片段第一分钟起每 60 根一组，保留时段短尾。
末分钟提前封口时，小时 bar 等到自己的结束时间才推进因子并触发决策。
1min 直接使用源分钟；5min / 15min 按整点时钟边界聚合，首次历史的残缺组丢弃。
真实零成交分钟占用时间槽；休市和源缺行不凭空补分钟。mid 使用行情提供的值；
1h 缺少或无效时使用 close，分钟频率缺少或无效时暂停并保留目标。实时阈值缺少当前月时沿用
同品种最近一套较早的有效阈值，随后自动使用新阈值。没有任何可用阈值、缺少五档或分桶时保留现行暂停规则。

## gRPC 契约

- `GetHfqMinuteBars`：按产品和归档代分页读取历史。国际铜和锰硅请求 240 天，其余品种
  使用各自配置的历史长度。跨页校验档案代、复权基准日和乘数。
- `GetMinuteBars`：响应 `contract / bars / data_state`，用于 HFQ 归档后的原生分钟接续；
  `include_empty_minutes=true`；分钟暂态数据可反复更新，覆盖查询区间时删除已消失的行。
- `GetSizeThresholds`：按交易所与品种查询，按 `applies_month` 使用产品 P50/P90。
  2026-12-01 起适用月按成交所属交易日的月份计算（`trad_day_from_ts`，与 Market Replay 一致）：
  夜盘归下一交易日，11-30 夜盘过零点前后都用适用 202612 的阈值，一个交易日不会混用两个月。
  实时分钟使用不晚于该月的最近有效条目。`/state` 和分钟封口日志提供实际使用的适用月。
- `GetTradingSessions`：查询该交易所与品种的时段；快照日期必须与分钟数据一致。
- 归档分钟为最终数据。暂态分钟须满足 `open_time_ms + 60000 <= live_through_ms`
  才能作为 gRPC 接续边界。来源尚未补到边界时继续等待并积累本地分钟。

从 2026-11 起，服务端分桶采用前一完整上海自然月、逐交易日主力合约合并后的
成交区间金额阈值；更早归档保留服务端定义的旧分类。大小指快照推断成交区间，
不是交易所提供的逐笔订单大小。相比旧部署的前月全合约阈值，口径发生变化，
应从服务端数据重新预热，不能宣称新旧分桶相同。

策略不再调用 `StreamIntradayFrames`，不读写历史 PB 页、行情 JSONL、会话文件或
阈值文件，也不承担市场服务的落盘工作。保留的文件是事实 `positions.json`、
`targets.json`、配置及其审计、访问凭据、进程锁和运维验证收据。


## 固定窗口

分钟频率沿用 Prep 参数；国内商品 1h 独立使用下列参数。单位为实际形成的该频率 bar，而非连续自然时钟：

| 频率 | 因子 z-score 窗口 / 最少有效值 | 因子分位窗口 / 最少有效值 | NQ 极值 / 分位 / 最少有效变化值 |
|---|---|---|---|
| 1min | 1440 / 1000 | 2880 / 1440 | 120 / 120 / 60 |
| 5min | 288 / 200 | 576 / 288 | 120 / 120 / 60 |
| 15min | 96 / 67 | 192 / 96 | 120 / 120 / 60 |
| 1h | 120 / 60 | 48 / 24 | 120 / 120 / 60 |

因子自己的原始公式还有各自定义的窗口；先在 z-score 窗口内用样本标准差
（ddof=1）计算均值±3σ，再统一截断该窗口全部有效原值并重算均值、标准差及当前 z。
零方差为 0；1h z-score 缺失时前向填充上一个有效值，分钟频率当前原始值缺失时不输出有效交易分位。1h 分位用小于或等于当前值的数量排名，其他频率对相同值取中点排名。NQ 对最近 120 个有效价格算最高／最低，
多侧为 `(mid - 最低) / 最低`，空侧为 `(mid - 最高) / 最高`；对两侧各自最近
120 个有效变化值求分位，不做 z-score。1h 使用 mid，缺失时使用 close；NQ 只限制新开仓。

## 仓位算法与切换

每个品种和频段配置 `position_algorithm`，缺省为 `v0`。01 的 21 个商品期货小时频段使用 `v1`，IC、IM 使用 `v0`，使各规则的 NQ 参数参与开仓判断。

- `v0` 用 `[0, 1]` 分位、逐规则 NQ 和逐规则开平状态判断方向。对各规则的 `-1/0/+1` 求和取符号，
  正数为多一手，负数为空一手，零为空仓。
- `v1` 将方向修正后的分位映射为 `2q-1`，对同一根已闭合策略 bar 的所有规则等权平均。
  重复公式按规则 ID 分别参与平均。开多 `> 0.5`、平多 `< -0.2`、开空 `< -0.5`、平空 `> 0.2`。
  开仓用该频段 `entry` 的统一 NQ 开关和阈值。

配置面板切换到 `v1` 时填入上述阈值，切回 `v0` 时填入对应分位 `0.75 / 0.40 / 0.25 / 0.60`（开多、平多、开空、平空）。
直接编辑 JSON 时同时设置 `entry` 与 `exits` 中的四个因子阈值。未配置算法的旧文件沿用原 `v0` 阈值。
保存配置和历史预热保留上一笔目标与决策时钟，下一根有效实时 bar 采用新算法。
切到 `v1` 时从原目标方向继续判断。切回 `v0` 时各规则从空状态开始判断。
旧账本若保存了多手目标，首根有效实时 bar 会将其更新为新的单手目标。

## 配置面板与状态

公网配置面板按类型分开（2026-12-17）：`http://124.223.189.200/cta-cn-futures/<类型>/<编号>/`，
类型为 `time-series`（时序）或 `cross-sectional`（截面），各自编号：

| 面板路径 | 实例 | 本机端口 |
| --- | --- | --- |
| `time-series/01` | `cn-futures-time-series-01`，创元实盘 | 19401 |
| `time-series/02` | `cn-futures-time-series-02`，paper02 | 19403 |
| `cross-sectional/01` | `cn-futures-cross-sectional-01`，paper01 | 19402 |

`/cta-cn-futures/` 跳到 `time-series/01`；旧编号路径不再提供。写入凭据按面板路径分别保存在浏览器中。
主品种在实例根路径，附加品种在 `products/<小写品种>/`。
页面顶部为「实例」「板块」下拉框，板块下方是该板块的品种按钮，在页面内切换品种（2026-12-17）：板块按 `GET /api/products` 返回的 `sector`（表外为「其他」）分组，时序实例同时显示该板块的 `sectors` 参数；切换板块跳到该板块第一个在线品种。实例列表来自
Nginx 的 `/cta-cn-futures/<类型>/instances.json`，只列同类型实例。切到另一实例时保留同一品种，没有则回到该实例主品种；目标实例
不可达时停留在原页并提示。每个面板按频率配置因子、方向、NQ、开关、仓位算法及开平阈值。
GET `/api/config` 无需授权；POST `/api/preview`、`/api/config` 需要实例凭据 `data/config-access-token`。
同一实例的所有品种共用这一份凭据（2026-11-25 起，`data/products/<品种>/config-access-token` 不再使用），
浏览器按实例分别记住授权。
配置读取不包含连接地址、路径或凭据。公网继续使用现有反向隧道，云端 Nginx
配置为 `config/cta_cn_futures_public.nginx.conf`，通过环境本地的
`scripts/cta_cn_futures_public.sh` 管理。

保存前校验 revision、字段和实际已观测小时上的因子就绪状态。保存重建公式窗口，
不改事实仓位，不补历史目标。关闭策略停止新决策，保留旧目标。外部直接改配置
需要经环境脚本重启。

内部只读接口仍为 `127.0.0.1:19401/state` 和 `/targets`，不通过公网面板转发。
`/state` 提供因子就绪、实时就绪、错误、`initialization_complete` 和 `restart_required`；
初始化期间额外提供 gRPC 水位、固定首分钟和缓存分钟数。`frequencies` 按频率返回
独立因子状态和目标，原顶层 `positions`、`interval` 保留 1h 口径；`/targets` 同时
提供这两种视图。附加品种在 `products` 下各自报告，`strategies` 展示当前品种的策略。
锡的 1h 继续使用 `positions.json / targets.json`，附加品种分别在 `data/products/<品种>/` 下保存；分钟频率分别使用
`positions_<频率>.json / targets_<频率>.json`。单个分钟频率的数据错误只暂停该频率，
保留其事实目标，不阻止正常的其他频率。
消费 `/targets` 必须检查 `factor_ready / live_ready / decision_ms`。换主力后的
首次有效决策同时输出旧合约目标 0 和新合约目标，重复读取不产生增量交易。

进程读取 gRPC 时段后，休市期间状态为 `market_closed`。交易时段内，历史读完后
使用 `waiting_live` 等待新鲜 Redis 输入。因子预热与实时新鲜度共同决定就绪。

## 运维和发布

仅通过环境本地脚本：

```bash
# 在 10.61.10.32 上，用户 u171
cd /mnt/data/fanghaizhou/cn-futures-time-series-01
./scripts/cta_cn_futures_process.sh status
./scripts/cta_cn_futures_process.sh preflight --execute
./scripts/cta_cn_futures_process.sh restart --execute
```

省略 `--execute` 只打印计划。preflight 在临时目录使用各频率事实账本的副本，通过国内行情 gRPC
验证历史分钟、交易时段、分桶阈值和启用频率的因子就绪。预检失败时保留现有进程。支持
`preflight --binary <候选文件> --config <候选配置> --execute`，便于安装前检查。
停止或重启前保存日志与账本，不使用裸 PM2 命令操作环境。

网络接续改造使用已推送的 `market_replay` 正式协议提交
`5ee7d1d793e1fd02f78280c224d710390767aa59`，proto 和共享 core 固定到同一个 rev，
不依赖临时 proto 或路径覆盖。部署仍须先验证生产服务提供新参数方法、历史输入
和实时分钟接续；预检失败则保留当前代。环境配置只移除旧
`session_url / size_thresholds` 两项，保留用户参数、凭据和事实账本。
本次发布更新 worker、环境本地生命周期脚本和配置；保留配置访问凭据及事实账本。
源码和构建校验收据位于 `data/ops/cta_cn_grpc_refactor_check/`，发布收据由
`data/ops/cta_cn_futures_01_latest.txt` 指向（均不提交到 Git）。

本次实测 gRPC 预热 `sn2612` 10/10、`rb2701` 7/7、`SA701` 9/9、`SM701` 12/12。
锰硅的 `td_mt_043` 使用 360 根原始小时成交量，后续还需归一化与分位预热；
将历史请求扩到 240 天后，该品种形成 805 根小时，原有公式和窗口参数沿用。
四个品种的预检及加载收据由 `data/ops/cta_cn_futures_scope_latest.txt` 指向（不提交到 Git）。
2026-11-18 盘后，四个品种的 gRPC 历史均通过收盘 15:00 的预检。四品种版本已拉起，
当时的运行时已读取全部历史分钟，等待各自首根完整 ZMQ 分钟进行接续。锡的目标账本保留。
Manager 已创建新增品种的 28 个目录策略。创元 CTP 当前只读进程登录超时，
新增品种组的归因登记和发布令牌待当前运行代完成对账。盘后部署收据由
`data/ops/cta_cn_futures_postclose_latest.txt` 指向。
因子表替换的预检、配置备份和加载核验由
`data/ops/cta_cn_futures_user_factors_latest.txt` 指向（不提交到 Git）。
盘后启动先保留已有目标和预热因子，等待下一交易时段的 Redis 行情；
`initialization_complete / live_ready` 以内部接口实际返回为准。

2026-11-20 午休，01 的实时源切换到公司 Redis 二级 feeder。21 个品种的 147 条规则
通过 gRPC 预检，21 份持仓账本校验和一致。CTA 直连 Redis，8811 Viz 经
`market-redis` 穿透，两个进程均收到六所五档订阅确认。实盘进程在内存中处理实时快照。

同日午休，01 启用了双 Redis 订阅和休市回补。13:30 开盘后 21 个品种进入 `live`，
13:32 前后各封出第一根完整 Redis 分钟。切换后首个未验证的 13:30 分钟记为待回补，
因子与实时信号继续推进。上线时 21 份策略配置和 21 份持仓账本的校验和一致。
