# jp-meta-elvpn IP 绑定

最后更新于 2026-12-28 UTC。**分配、改写 `trade_engine.toml local_ips`、新开或下线任何用独立 source IP 的环境时，请同步更新本文件。**

2026-12-28 UTC，`cta-perp-s41`、`cta-perp-top6` 和 `cta-perp-s41-btc-eth-sol-bnb`
各自消费 Binance 永续 Kafka，经本机 4191 网关向 Manager 发送模板。
配置服务仅在回环地址监听 19226、19227、19228，分别鉴权 RX02、RX01、RX03。
交易源 IP、ENI 和 EIP 保持不变，未增加公网监听。

2026-12-27 04:35 UTC，`cross_tradfi` 的两只服务仅对 Binance RX 启用无借贷配置。
账户风险经原有 IPC 进入 Fair Cross 观察进程，面板沿用 4191 网关。
`local_ips`、源 IP、ENI 和 EIP 均未变，未新增公网端口或常驻账户连接。

2026-12-27 01:06 UTC，`cross_tradfi` 的 Binance（RX）、Gate 和 Bitget 交易引擎已允许接单。
01:19 UTC 更新 Fair Cross 面板，Gate 权益补查复用已有引擎的 Query 通道。
`trade_engine.toml`、`local_ips`、ENI、EIP 和 4191 入口均未变，未新增公网监听或独立账户连接。

2026-12-27 00:16 UTC，JP 新增 `~/fair_cross` 只读账户观察和监控面板。
仅消费本机 `cross_tradfi` 账户 IPC，`fair_cross_viz` 仅监听 `127.0.0.1:18741`，00:53 UTC 已通过 4191 网关 `/cross/fair_cross/` 提供直接访问。
页面、快照及 WebSocket 握手使用既有 Delist 登录，未新增公网端口。
没有新增 ENI、EIP、交易所连接或 `local_ips` 槽，原账户和交易引擎的出站源地址不变。

2026-12-25 10:02 UTC，`~/cross_tradfi` 启用 Binance（RapidX 柜台）+ Gate + Bitget，仍为只读模式。
`local_ips` 由 `172.31.46.92/172.31.46.93` 改为两槽 `172.31.35.228`（公网 `13.115.227.29`，与其他环境共用）。
逐一实测本机 11 个地址的签名只读 REST，`.35.228` 是唯一三家 key 都接受的地址：

- RapidX key 接受 `.35.228`、`.35.230`–`.35.234`，拒绝 `.35.229`、`.46.90`–`.46.93`（错误 2001）。
- Gate key 接受 `.35.228`、`.46.90`–`.46.93`，拒绝 `.35.229`–`.35.234`。
- Bitget key 全部接受。

RapidX 私有 WS 登录不检查白名单，11 个地址都能登录，不能用来判断地址是否可用。

2026-12-24，新部署 `~/cross_tradfi`（`cross_account_monitor`、`cross_trade_engine`，Gate + Bitget，只读模式）。
`local_ips = ["172.31.46.92", "172.31.46.93"]`，账户流、交易连接和账户 REST 都从这两个地址出口。

2026-12-17 08:10 UTC，JP 冷部署 `binance_fr_arb05`（`ltpinvestment02`），
`trade_engine.toml local_ips` 两槽 `172.31.35.231`，与其他 Binance FR 共用。绑定该地址的
签名只读请求成功（API 限 IP），账户监控连接均从该源地址发出；NAV 登记相同 REST 出口占用。
交易链路处于停止状态。[部署记录](core_allocation.md)

2026-12-11 09:20 UTC，JP 的 `binance_fr_arb01`（`ltp048_virtual`）启用 Binance PM FR 实盘。
交易引擎沿用两槽 `172.31.35.231`。验收时交易引擎和账户监控至 Binance 的连接
均使用该源地址。[启用记录](core_allocation.md)

2026-12-04 15:11 UTC，`binance_exec_lgq_rx02_27` 经 Manager 启用 Prep03 1min 实盘。
RapidX 交易继续绑定 `172.31.35.228`（`ens41` 表 100）。Exec Viz / Config 监听回环
`10067` / `18187`，经已有 4191 网关 `/exec_trade27/` 和 `/exec_trade27/config/`
提供 LGQ 鉴权入口。验收见 [隔离核心分配登记](core_allocation.md)。

2026-12-04 09:23 UTC，JP 冷部署 `binance_exec_lgq_rx02_27`，将
`trade_engine.toml local_ips` 设为旧 RX02 RapidX 账户使用的共享交易地址
`["172.31.35.228"]`。绑定该地址的 RapidX 签名只读请求成功，返回匹配的
Binance 账户，源策略路由为 `ens41` 表 100。部署状态见 [隔离核心分配登记](core_allocation.md)。

2026-11-27 07:14 UTC，`binance_fr_arb01`（`ltp048_virtual`）和 `bybit_fr_arb02`
（`LTbybit528`）各自启动账户监控。NAV 登记对应的 REST 出口占用，Binance 为
`172.31.35.231`，Bybit 为 `172.31.35.232/172.31.35.233`。NAV 通过本机 IPC
订阅风险信息，CTA Manager 通过原有只读 HTTP 来源接收权益。交易链路处于停止状态。

2026-11-27 07:01 UTC，JP 冷部署 `binance_fr_arb01`（账户别名 `ltp048_virtual`）和
`bybit_fr_arb02`（账户别名 `LTbybit528`）。Binance 沿用 `ens41` 上共享出口
`172.31.35.231`，配置两槽同址；Bybit 与 `bybit_fr_arb01` 共用
`172.31.35.232/172.31.35.233`。从配置的地址发出签名只读请求均成功，源策略路由为
`ens41` 表 100。两套环境均保持停止。端口和回执见 [隔离核心分配登记](core_allocation.md)。

2026-11-24 06:12 UTC，JP `binance_exec_sbh12` 启用实盘，继续使用
`172.31.35.229/172.31.35.230`。启用时与 `binance_exec_sbh11` 的 `trade_engine.toml`
逐字节一致，账户模式和启动后仓位核验见 [隔离核心分配登记](core_allocation.md)。

2026-11-24，JP 新增 Binance USD-M `binance_exec_sbh12`，与 `binance_exec_sbh11`
共用本地出口 `172.31.35.229/172.31.35.230`。绑定两个地址的币安只读签名请求均成功，
Manager 的 Kline 和 funding 出口排除配置纳入该环境。账户监控已上线，交易进程未启动。

2026-11-18 09:20 UTC，JP 跨所账户启用 Spread01 和 Spread02。OKX `okex_exec_trade01`
从 `172.31.35.229/172.31.35.230` 执行，Binance `binance_exec_spread01` 从
`172.31.35.228/172.31.35.228` 执行。进程和成交核验见 [隔离核心分配登记](core_allocation.md)。

2026-11-18 05:56 UTC，JP `binance_exec_sbh11` 启用实盘，使用原配置的
`172.31.35.229/172.31.35.230`。启动回执见 [隔离核心分配登记](core_allocation.md)。

2026-11-17，新增 Binance USD-M `binance_exec_sbh11` / `ba503d02`，使用现有
`172.31.35.229/172.31.35.230`，公网分别为 `52.193.90.33/54.238.72.43`。
按用户要求逐一绑定四个指定出口进行公网和签名账户只读查询，均成功；账户监控
已建立两地址连接。地址与 OKX 环境共享，没有更改 ENI、EIP 或路由；交易执行
进程仍停止。部署和权限记录见 `docs/core_allocation.md`。

2026-11-16 08:29 UTC，JP跨所账户两腿已taker清仓并下线交易：
`okex_exec_trade01` / `binance_exec_spread01`的exec-pre-trade、trade_engine、trade_signal
均停止，8条Manager执行绑定保留为零份；两侧交易所持仓与普通/算法挂单均0。
Spread01/02共享计算进程、代次与配置保持，账户监控、持久化、Viz/Config继续运行。
OKX `172.31.35.229/172.31.35.230`、Binance `172.31.35.228/172.31.35.228`
的原绑定保留，不释放地址，不改ENI/EIP、路由或监听。回执见核心分配登记
`cta_cross_stop_20261116`条目。

2026-11-16 05:18–05:21 UTC，仅更新Delist与CTA Config以编辑RX01/RX03的Redis
账户杠杆阈值；保留现有loopback监听及Nginx鉴权网关。两账户仍1倍，交易执行继续运行；
没有修改交易source IP、`trade_engine.toml local_ips`、ENI/EIP或路由。配置服务的账户
范围显式限定为`binance_exec_rx01` / `binance_exec_rx03`。回执见核心分配登记
`exec-leverage-config-20261116T051036Z`条目。

2026-11-16 04:12–04:14 UTC，仅发布 LGQ `binance_exec_rx01` / `binance_exec_rx03`
的账户杠杆限制并分别设 `max_leverage=1`，通过环境本地脚本重启 exec-pre-trade。
两环境 `env.sh` 及全部10份配置文件指纹保持；没有修改 `trade_engine.toml local_ips`、
ENI、EIP、路由或监听，其他交易/监控/行情进程保持。回执及备份见核心分配登记
`account-leverage-20261116T041018Z` 条目。

2026-11-16，`bitget_fr_arb03` 全部服务停止；其 `local_ips` 配置保留为
`.35.231/.35.231`。该地址仍与其他运行环境共享，未修改 ENI、EIP 或路由。

2026-11-12 11:02 UTC，JP 新增独立 `~/ltp_transfer_server`，LTP私有HTTPS请求显式绑定现有控制网卡
`ens41` 的 `172.31.35.228`（公网 `13.115.227.29`）；不经公共API缓存。
服务仅监听 `127.0.0.1:8788`，浏览器复用4191网关 `/delist/transfers/` 与Delist登录。
未改交易环境 `trade_engine.toml local_ips`、ENI/EIP、路由或IRQ；未新增公开端口。
主用户/子用户LTP账户权限由专用密钥决定；当前只读可见Binance和OKX两个DMA账户。
回执 `artifacts/ltp_transfer_server/`，运行说明 `docs/ltp_transfer_server.md`。

2026-11-12 10:33–10:43 UTC，JP `gate_fr_arb01–04` 信号已按授权恢复；
`bitget_fr_arb01` 完成 `05425d6e` 发布并恢复全部8服务，02在安装前按用户指令
终止发布并恢复原版8服务，03未变更。Gate 01/03/04与Bitget系列继续使用`.35.231`，
Gate 02继续`.35.232/.35.233`；环境配置、源IP、ENI/EIP、路由和监听均保持。
后续发布暂停；新的异常执行保护仍是本地修改。回执见
`artifacts/gate_fr_on_repair_20261112/README.md`。

2026-11-12 10:13 UTC，JP `gate_fr_arb01–04` 发布 `293f6352` 并恢复全部7个非signal服务；
四盘 `trade_signal` 只更新二进制，保持停止。01/03/04继续 `172.31.35.231`，
02继续 `172.31.35.232/172.31.35.233`；`env.sh`、`trade_engine.toml`及配置哈希保持。
未更改source IP、ENI/EIP、路由和监听；既有持久化同步50040/50050/50080均通过验收。
发布前后交易所现货/合约数量一致，挂单0。回执与备份见
`artifacts/gate_fr_on_repair_20261112/README.md` 的 scheduler publication 记录。

2026-11-12 08:33 UTC，JP `gate_fr_arb01–04` 完成全币合约对齐并恢复非signal服务。
四盘`trade_signal`只更新文件，均未启动；Delist同步更新。01/03/04继续`.35.231`，
02继续`.35.232/.35.233`，未改环境私有配置、source IP、ENI/EIP或路由。原有持久化
同步监听50040/50050/50080已核验；01的瞬时绑定冲突通过本环境脚本重启恢复，未改端口；
04保持未配置同步监听。其他环境及共享IP分配保留。详见核心登记和
`artifacts/gate_fr_on_repair_20261112/README.md`。

2026-11-12，JP `gate_fr_arb01–04` 全套服务已停止，随后按用户授权以合约对齐敞口，
未恢复策略。01/03/04 的 `.35.231` 和 02 的 `.35.232/.35.233` 继续保留原分配；
与其他环境共享的地址仍在使用，不能当作空闲 IP。未修改 `local_ips`、ENI/EIP、
路由、杠杆或 Redis 风控。执行及初始现货操作错误记录见
`artifacts/gate_fr_on_repair_20261112/README.md`。

2026-11-12 06:50 UTC，Delist CTA配置接入自身登录，新增Spread02直达入口；
只更新现有4191网关的路径与静态页，没有新增监听、网卡、源IP、ENI/EIP或路由。
原Manager配置入口授权保持，全部计算/交易进程及Spread02关闭状态保持。
回执`artifacts/cta_spread02_delist_access/`。


2026-11-12，Spread02作为独立策略组加入现有`~/cta-factor-spread`，18币319规则、
每规则100U、四频段发布均关闭，不新增执行绑定或账户；Spread01四份配置和账本保留。
复用`okex_exec_trade01`与`binance_exec_spread01`，交易出口仍为
OKX `172.31.35.229/172.31.35.230`、Binance `172.31.35.228/172.31.35.228`。
只发布共享计算/配置与配套Delist解析产物；CPU18/housekeeping/CPU28保持，
本地小时历史包更新及OKX月度阈值补数不新增交换机/ENI出口。
未改`trade_engine.toml`、ENI/EIP、策略路由、网关监听或其他账户凭据。
详情与回执见核心分配登记及`artifacts/cta_spread02_deployment/`。


2026-11-11 09:04 UTC，Delist 的 SG 连接及隧道已停用，JP 本地 Bybit 快照保持可用；
交易 source IP 与网络配置未变。

2026-11-11 08:57 UTC，SG 剩余旧行情、intra 页面、bridge 及旧管理服务停止；
JP Bybit FR 与行情保持运行，交易源 IP 配置未变。详见核心分配登记。

2026-11-11，`bybit_fr_arb01` 交易链路由SG迁至JP，`local_ips` 使用
`172.31.35.232/172.31.35.233`，与 `gate_fr_arb02` 共用；两条账户及交易WS
均认证成功，NAV来源隔离表已登记。SG全套停止，JP账户监控、引擎、风控和持久化
运行；EDGE净差已按用户确认对冲，重建预交易状态后交易信号已恢复。当前杠杆
高于原配置上限，新开仓受限；详细过程及状态见核心分配登记。

2026-11-11，JP NAV `bybit_fr_arb01` 改用 JP 本地凭据读取并完成成交、资金费、
利息增量同步；7个 `.35.228` 至 `.35.234` 的NAV候选出口均从JP通过认证。
这不是交易环境迁机：SG FR继续交易，NAV实时快照仍走原SG通道；交易迁机时需
重新核验行情、交易出口及快照。原JP历史保留并已备份；详见核心分配登记。

2026-11-11，JP 新增 Bybit 现货及永续行情，主备外连使用行情网卡
`172.31.46.90/172.31.46.91`；socket 和真实发布量已核验。该配置与下方
FR 迁移规划的交易出口 `.35.232/.35.233` 独立；SG FR 仍是现有交易实例。

2026-11-11，规划 SG `bybit_fr_arb01` 迁至 JP 后与 `gate_fr_arb02` 共用
`local_ips=["172.31.35.232","172.31.35.233"]`（公网分别为
`54.238.97.67`、`54.64.165.84`）。两条源地址均在 `ens41`，策略路由走表100；
使用现有 Bybit FR 密钥从 JP 分别签名查询账户信息均返回成功。此为规划，JP 尚无
该环境，现有 SG 配置和进程未变；切换前还须核验 Bybit 行情依赖及 REST/WS 实际
源地址，并避免 SG 与 JP 同时对同一账户交易。

同日早前盘点 SG 和 JP 顶层运行目录的 `env.sh`，SG 共有3把不同 Bybit key；当时 JP 未查到
Bybit key。以下为迁移候选清单，**全部待定，尚未在 JP 部署或切换**：

| Key组 | SG 使用环境 | JP 迁移安排 |
| --- | --- | --- |
| FR | `bybit_fr_arb01`、`bybit-intra-arb01` 共用 | FR 规划 `.232/.233`；intra 是否迁移及源 IP 待定 |
| Intra/Exec | `bybit-intra-arb02`、`bybit_exec_trade02` 共用 | 是否迁移、源 IP、时间待定 |
| Cross | `bybit-binance-cross-arb01` | 是否迁移、源 IP、时间待定；另核验 Binance 凭据和依赖 |

三把 key 均通过 SG 交易网卡只读认证，查询的白名单均覆盖 JP 下单网卡地址；
只有 FR key 已从 JP `.232/.233` 实际签名认证。其他 key 选定出口后须从对应 IP
单独验证，再核对行情、账户归属及策略依赖；共用 key 的环境不得据此同时在两地
交易同一账户。本清单不代表交易所中所有历史或其他 key。

2026-11-10 09:25–09:35 UTC，补齐 `okex_mm_83777` 的NAV成交/资金费采集和
CTA净值展示。NAV本地release上传校验后原子安装，仅重载NAV（PID483448/CPU24），
CTA及MM交易进程保持。补采184条成交、0条资金费并记录成功水位；两币费率已
采集，CTA通过既有HTTP provider自动发现账户，lgq可见、prc隔离保持。
只读OKX补采使用原 `.229` 出口；`trade_engine.toml local_ips` 仍 `.229/.230`，
ENI、EIP、路由、监听及其他账户出口未改。证据
`data/ops/okex_mm_nav_20261110/`，远端回退与元数据
`~/crypto_nav_manager/maintenance-backups/okex_mm_onboard_20261110/`。

2026-11-10 08:42 UTC，补齐 `bitget_fr_arb01` 恢复时遗漏的Delist私有快照目标
`http://127.0.0.1:20151/snapshot`；其余10目标保持，只经部署脚本重载Delist，
PID379033仍CPU28。CTA/NAV活动登记及查看授权已复核，Delist实时报告fresh/
complete=true、风险ok。110个采样交易/行情/NAV/CTA进程身份及CPU保持，
`local_ips`、ENI/EIP、路由、公开监听及新订单source/bind均未改。证据：
`data/ops/bitget_fr_arb01_restore_20261110/delist_snapshot_fix/`。

2026-11-10 08:16–08:28 UTC，按操作员要求划转20,000 USDT至 `bitget_fr_arb01`
统一账户并启用21币正套建仓，HUSDT因4倍合约上限不参与。08:21:50信号开启，
引擎334847、pre_trade334958、signal335050均CPU0-5；其他5组件及112个非目标
采样进程保持，未改ENI/EIP、路由、IRQ或监听。原 `trade_engine.toml` 字节保持，
`local_ips=["172.31.35.231","172.31.35.231"]`；新source/回环50082及6382预留不变。
交易所确认现货及永续均有真实成交，风险free_trade，敞口在原风控上限内；
新NAV起点及旧历史隔离保持，转入资金不作为交易收益。证据：
`data/ops/bitget_fr_arb01_restore_20261110/go_live/`。

2026-11-10 07:55–08:08 UTC，`bitget_fr_arb01` 沿用原账户恢复为新盘，7组件运行，
引擎只读、信号停止，等待入金；新订单库及NAV统计起点均独立，旧盘历史保留归档。
恢复原 `local_ips=["172.31.35.231","172.31.35.231"]`，两条配置连接均核验使用`.231`；
另有一条引擎HTTPS连接走默认`.228`，未在本次改写其实现。未变更ENI/EIP、路由或IRQ。
原Config/Viz/dashboard端口20051/20151/20161恢复，NAV/Delist/CTA目录及授权恢复。
新同步source `bitget_fr_arb01_20261110` 仅监听回环50082，6382预留而未开转发；
旧source/50057保持历史状态，center collector未修改。目标主线程均在CPU0-5；
NAV291158继续CPU24，Delist291287及原SG隧道CPU28，CTA3909484继续CPU24。
新净值起点 `2026-11-10 07:56:36.692 UTC`，实测累计盈亏0、零持仓/挂单/负债。
证据 `data/ops/bitget_fr_arb01_restore_20261110/`，私有回退及维护包位于
`~/maintenance/bitget_fr_arb01_restore_20261110/`。

2026-11-10 08:01–08:07 UTC，按操作员指令开启独立UID556411065144578537的
`okex_mm_83777` BTC/ETH USDT永续实盘，解除引擎只读及信号禁发；仅经环境本地
脚本重启引擎PID291094/CPU32和signal PID291515/CPU30，其他MM进程保持。
两币杠杆及内部上限5，vol70分位门限开启、Tlen关闭；交易所已确认真实挂单和
maker成交，对冲query/reply正常。`trade_engine.toml` 及 `.229/.230` 两个出口保持，
ENI/EIP、路由、监听和共享行情未改；与 `okex_exec_trade01` 属于不同子账户。
回退凭据文件仅保留远端私有目录 `~/okex_mm_83777/backups/go_live_20261110/`，
回执 `run/go_live_20261110/`，本地核验 `data/ops/okex_mm_live_20261110/`。

2026-11-10 07:54–07:57 UTC，`okex_mm_83777` 关闭Tlen，BTC/ETH USDT永续
cross杠杆及内部上限均设为5；只发布空仓保证金率解析修复至账户监控，经环境本地
脚本重启后PID275138/CPU29，线上风险恢复 `free_trade`。仍只读且信号不发布，
未开启交易；`env.sh` 与 `trade_engine.toml` 哈希保持，`local_ips` 仍为
`172.31.35.229/172.31.35.230`，ENI、EIP、路由及其他进程绑定未改。
本地构建/核验记录：`data/ops/okex_mm_readiness_20261110/`；回退二进制及核验
元数据：`~/okex_mm_83777/backups/readiness_20261110/`。

2026-11-10 04:36 UTC，CTA Prep/Spread配置网关改为Manager会话鉴权，修复账号入口401。
仅平滑重载Nginx；未改local_ips、ENI、EIP、路由或监听端口。两侧Exec及计算进程
保持原PID/绑核，配置文件哈希未变，回执见 `artifacts/cta_factor_config_auth_20261110/`。

2026-11-10 04:01 UTC，Spread01整体替换为12币、209条规则，按1min/5min/15min/1h
维护28/56/18/107条规则及四张仓位表，不设券池；215项共享计算仍在CPU18。
旧两侧仓位及IOTA -0.1尾仓已按用户确认全部成交平掉，交易所确认挂单/仓位为0；
旧订单库、Redis分仓和因子账本已归档后重置。Manager定向移除1246条旧目标记录，
核对同范围其他1,342,639条目标未变；共享服务恢复后已完成缓存初始化。
12币×768根（9216根）原生小时输入已安装，导入检查88/88项普通因子就绪，
worker已从保留Kafka追平，1h109/109、1min35/35、5min46/49、15min21/22项就绪；
四张表均已开启，两侧8条绑定各跟随1份，每规则100U，执行模板仍为ctaker。
OKX/Binance两侧执行进程已恢复且position_ready=true。source ID、namespace及
local_ips沿用：OKX `.229/.230`，Binance `.228/.228`。完整回执与最终启用状态见
`artifacts/cta_spread01_replacement/`。

2026-11-10 02:29 UTC，FR账户目录查询与远端环境凭据读取解耦，仅发布NAV和Delist。
NAV PID3764734 仍CPU24；Delist PID3773328与既有SG隧道PID3773302仍CPU28。
沿用4191网关、8787回环、既有SG监控转发及全部Viz目标；未修改ENI/EIP、
`local_ips`、策略源IP、路由或公开监听。10套FR快照完整；核验、回退见
`docs/core_allocation.md` 与 `data/ops/fr_catalog_20261110/`。

2026-11-09 14:28 UTC，1h已并入现有 `cta-prep-binance-futures` 并启用。
主进程PID2168358继续使用CPU17，13份组合包含原9份分钟配置与4份小时配置，共596项计算；
原仓位账本保留，Kafka回放完成，小时另导入34标的×744根历史，264/265项就绪。
临时独立小时进程已通过环境脚本停止并归档，CPU19未占用，没有新增独占核。
原config server PID2169023继续使用19220，小时配置与分钟配置位于同一目录；
四张小时表已启用，RX01每规则50U、RX03每规则100U，grid跟随1份；绑定分别4条/9条。
原分钟配置与绑定保持，260/331项计算就绪，其余继续等待；启用未再次回放，
小时从15:00 UTC新封bar开始决策。RX03 1min继续下架，无活动委托/非零目标，
16条低于最小下单量的真实尾量约32.35U保留。交易仍使用原账户与source IP。
备份和回执：`~/cta-hourly-history/merged-deployment/`，脱敏核验见
`artifacts/cta_independent_1h/verified.json`；临时目录归档在
`~/retired_data/cta-prep-binance-futures-1h_20261109T140207Z/runtime/`。

2026-11-09 10:14 UTC，JP RX03 / `binance_exec_rx03` 的 Prep02 三券池1min已下架。
58条规则、三份组合与三条跟随绑定移除，六条5min/15min绑定及其他组合保持。
原策略完整clear目标执行完成，无活动委托、批次或非零目标；22条低于交易所最小下单量的
分仓尾量约35.33U及原归属保留，未伪造平仓。进程未重启，CPU、source IP、`local_ips`、
ENI/EIP、路由、监听及env.sh保持。备份和脱敏核验见
`artifacts/cta_rx03_1min_retirement/README.md`。

2026-11-09 09:47 UTC，JP Delist内部监控改为直连私有Viz，进程PID1609111、配套SSH隧道PID1609083，
均CPU28。JP九套FR继续使用原Viz端口；SG Bybit新增回环转发
`127.0.0.1:24141 -> sg:127.0.0.1:20141`，同时保留16379 Redis和14191网页转发。
SG Viz仍只监听自身127.0.0.1；未开放公网端口，未改Nginx登录/单账户授权、ENI/EIP、
策略路由或任何交易环境的source IP。10套账户namespace及实际直连TCP连接均确认，
快照完整、目录current，下架扫描源正常。CPU、构建/回退与参数核验见
`docs/core_allocation.md`，明细：`data/ops/delist_direct_viz_20261109/verification.json`。

2026-11-09 08:06 UTC，JP `binance_fr_arb02/03/04` 已统一重发完整7组件并恢复信号。
3套 `local_ips=["172.31.35.231","172.31.35.231"]`、env.sh、配置与Redis参数指纹保持；
3套AccountRisk解码、实时UniMMR及运行文件校验通过。FR04原OPEN在途净多以maker收尾，
成交1163枚、3条maker成交，净差约0.057U；未发送taker。Gate/Bitget本轮保持运行。
未改ENI/EIP、路由、共享监听或源IP绑定；CPU/回退见 `docs/core_allocation.md`，
前后审计和构建清单：`data/ops/fr_full_release_ecd0c24f_20261109/`。

2026-11-09 07:12 UTC，JP `binance_fr_arb01` 退役，活动路径已移至私有
`~/retired_data/binance_fr_arb01_20261109/runtime/`，128个运行文件核验；16个订单文件
归档回传本机并完成SHA-256核验。旧FR网页入口均410，NAV读取授权和source-IP环境归属移除，
禁用monitor source及Manager两条旧配置路径移除；Manager PID1276059、CPU24。
该FR与 `binance_exec_trade02` 共用标准账户，账户资产及Exec六个进程/配置保持；未清仓或发单。
原`.231`继续供FR02–04和其他账户共用，不解绑、不改ENI/EIP或策略路由。
核验：`data/ops/binance_fr_arb01_retire_20261109/`。

2026-11-09 06:34 UTC，JP `gate_fr_arb02/03`、`bitget_fr_arb02/03` 已滚动发布修补版pre_trade并
恢复正常交易；各自风险参数、配置文件及原有网络进程保持。Gate02继续使用
`local_ips=["172.31.35.232","172.31.35.233"]`；Gate03及Bitget02/03继续使用
`local_ips=["172.31.35.231","172.31.35.231"]`。未改ENI/EIP、策略路由、监听或隔离核。
Bitget01保持退役；剩余两套运行目录及新进程已核对。CPU/回退登记见
`docs/core_allocation.md`；核验：`data/ops/fr_remaining_patch_bf3f5698_20261109/summary.json`。

2026-11-09 06:04 UTC，`gate_fr_arb04` 已完成净差对齐并按原始风险参数恢复正常交易，
通过环境本地脚本启动引擎、修补版pre_trade、信号；另补齐同版本Viz以恢复风险快照解码。
`local_ips=["172.31.35.231","172.31.35.231"]`、配置文件及整份风险参数摘要保持；
未改变共享源IP、ENI/EIP、路由、监听地址或隔离核分配。进程及回退记录见
`docs/core_allocation.md`，本地核验：`data/ops/gate_close_patch_bf3f5698_20261109/restarted_arb04.json`。

2026-11-09 05:52 UTC，`gate_fr_arb01` 通过环境本地脚本恢复引擎、修补版pre_trade和信号，
交易WS四路登录通过；原 `local_ips=["172.31.35.231","172.31.35.231"]` 保持。
`gate_fr_arb04`继续停止交易。未改变共享源IP、ENI/EIP、路由或监听配置；进程及执行
核验见 `docs/core_allocation.md` 和本地 `data/ops/gate_close_patch_bf3f5698_20261109/`。

2026-11-09 05:39 UTC，`gate_fr_arb01` / `gate_fr_arb04` 仅更新 `pre_trade` 为
`arbmm bf3f5698` 的配对平仓修复，原交易进程继续停止、账户监控等常驻进程保持。
两套 `trade_engine.toml` 的 `local_ips=["172.31.35.231","172.31.35.231"]` 及文件SHA-256
均保持；共享源IP、ENI/EIP、路由和监听配置未改。两套原生现货/合约挂单复核均为0。
发布、回退位置及进程核对见 `docs/core_allocation.md`，本地证据：
`data/ops/gate_close_patch_bf3f5698_20261109/verification.json`。

2026-11-09 02:35–02:50 UTC，JP `bitget_fr_arb01` 全套8个进程停止移除，
21个永续仓位及可交易ZBT现货以22笔市价单清理，53条成交全部taker；永续、挂单、
负债复核为0，20种低于数量步长的现货零头约0.0966 USD仍保留。
原环境同盘移至 `~/retired_data/bitget_fr_arb01_20261109/runtime/`；订单tar.gz已回传
本机并完成归档/187个文件SHA-256校验。NAV、Delist和CTA活动入口移除，
网页返回410，20051/20151/20161及6357/50057监听关闭。
CTA Manager的K线及资金费率出口隔离清单同步删除旧环境配置路径，其他FR环境
继续覆盖共享`.231`交易出口；Manager重载为PID718583/CPU24。
原交易出口`.231`仍由其他FR账户共用，未解绑IP或修改ENI/EIP、策略路由。
证据：`data/ops/bitget_fr_arb01_retire_20261109/`。

2026-11-06 07:26 UTC，`okex_mm_83777` 改用独立 OKX 子账户
UID `556411065144578537`，`.229/.230` 两个出口均鉴权成功，全部8个进程恢复观察。
引擎只读且信号不发布；按操作员要求删除旧 MM 观察订单库并重建，Redis 配置保持。
当前 MM 与运行中 `okex_exec_trade01`（UID `241049181320564736`）为不同子账户，
只共用现有源 IP；保留 `local_ips=["172.31.35.229","172.31.35.230"]`，未改 ENI/EIP、
路由、Nginx、监听配置或 Manager 排除路径。Config/Viz/snapshot 均HTTP200，
零仓位/挂单及启动后零成交已核验；未操作资金划转或交易。核验记录：
`~/okex_mm_83777/run/observe_account_20261106T071851Z/result.json`。

2026-11-06 06:54 UTC，`okex_mm_83777` 已按操作员要求替换三项 OKX 凭据，全部
MM 进程经环境本地脚本停止；只读及不发布信号开关保留。新凭据在 `.229/.230`
查询均返回 IP 白名单错误 `50110`，新 UID 未确认，待授权出口验证后再恢复。
`local_ips` 仍为 `.229/.230`；运行中 `okex_exec_trade01` 及已停止 Intra 的凭据未改，
不得再根据旧 MM 别名假定新凭据与 Exec 属于同账户。旧 MM 数据保留，恢复前须隔离
不同账户历史。未改 ENI/EIP、路由或 Manager 排除路径；备份及核验在
`~/okex_mm_83777/backups/credential_rotation_20261106T065308Z/`。

2026-11-06，`okex_mm_83777` 全套以观察模式启动，交易引擎只读且信号不发布；
继续使用 `.229/.230`，与同账户的运行中 Exec 共用，不修改 ENI/EIP 或路由。

2026-11-06 02:32 UTC，旧 `okex_mm_alpha` 订单库及清仓证据归档从 JP 迁至
`/mnt/nvme-raid0-28t/fanghaizhou/order_archives/okex_mm_alpha_20261029T071005Z/`，
26 个文件逐项校验通过后删除 JP 原归档目录；未变更 IP 或进程。下方旧日期
记录中的 JP 归档路径为历史位置。

2026-11-06 02:24 UTC，Manager 的 K 线和 funding IP 排除配置由旧 MM 路径改为
`okex_mm_83777/trade_engine.toml`，保留 `.229/.230` 的排除及其他路径；只重启
Manager，未修改交易出口、ENI、路由或交易进程。原配置已备份到 Manager 的 config/backups。

2026-11-06，`okex_mm_83777`（账户别名 `okex_83777`）取代停止中的
`okex_mm_alpha`（旧目录已移除），配置 `local_ips=["172.31.35.229","172.31.35.230"]`，与仍运行的
同账户 `okex_exec_trade01` 共用原地址；新 MM 当时全部进程停止，不与 Exec 同时管理现货。
未修改 ENI/EIP 或路由。新环境 namespace 和订单库独立，旧订单归档保留。

2026-11-04 12:55–13:02 UTC，Gate arb01对冲收尾后完成最后一套ADL修复发布并恢复信号。
三套`local_ips`全部保持：arb01/03为`.231/.231`，arb02为`.232/.233`；
交易/账户WS沿用原绑定，REST等既有默认路由`.228`外连保持。env.sh、全部已采样配置、
账户设置、CPU分配、监听端口、ENI/EIP和路由未改，Bitget/Gate arb04受保护进程保持。
三套原生仓位、小数张数/乘数及主备ADL订阅均核验通过；当前CPU/PID和最终验收见
`core_allocation.md`、`../artifacts/gate_fr_adl_release_20261104/README.md`。

2026-11-04 12:44–12:49 UTC，待Gate arb02的既有对冲收尾后发布ADL修复并恢复信号。
`local_ips`仍为`["172.31.35.232", "172.31.35.233"]`；实际引擎/账户连接可见
两条绑定地址及既有默认路由`.228`外连，未改出口逻辑。env.sh、全部已采样配置、
账户设置、CPU分配、监听端口、ENI/EIP和路由保持。arb03继续运行新版本，arb01尚待对冲收尾；
Bitget/Gate arb04受保护进程保持。CPU/PID与验收见`core_allocation.md`和同一份
`../artifacts/gate_fr_adl_release_20261104/README.md`。

2026-11-04 12:28–12:42 UTC，仅完成JP `gate_fr_arb03` 的ADL修复发布及信号恢复；
arb01/02继续等待在途对冲，未发布。arb03 `local_ips`保持
`["172.31.35.231", "172.31.35.231"]`，引擎/账户WS沿用既有绑定，另有既有默认路由
`.228`外连；arb02配置仍为`.232/.233`，arb01仍为`.231/.231`。
env.sh、全部已采样配置与账户设置保持，无ENI/EIP、策略路由、网卡、监听端口或CPU分配变化。
Bitget及Gate arb04的24个交易进程身份保持。CPU/PID、备份及原生仓位核验见
`core_allocation.md`、`../artifacts/gate_fr_adl_release_20261104/README.md`。

2026-11-04 12:11–12:13 UTC，经Config API热更新移除Prep02的3条ICX规则和
Prep/Spread券池成员，Prep计算408→404，九条RX03绑定保持grid/shares=1。
ICX无持仓及挂单，完整Exec分仓与交易所逐币一致；进程/代次、CPU、原执行参数保持。
未修改env.sh、主TOML、source IP、`local_ips`、ENI/EIP、路由或监听；未启停任何进程。
详情见 `core_allocation.md` 及 `../artifacts/cta_icx_cleanup_20261104/README.md`。

2026-11-04 10:14–10:45 UTC，依次发布并恢复 JP `bitget_fr_arb01/02/03` 的 ADL
现货修复与原有信号。本地同步 arbmm `516116fa` 构建6个 release 二进制，经SCP
临时路径、SHA-256核对和原子安装发布；env.sh、全部已采样配置及账户设置保持。
三套 `trade_engine.toml local_ips` 仍为 `["172.31.35.231", "172.31.35.231"]`，
主备交易WS日志及账户流外连确认使用 `.231`；交易引擎另有既有默认路由 `.228`
外连，本次未改动REST/WS出口逻辑。无ENI/EIP、源策略路由、网卡、监听端口或CPU
分配变化。Gate未发布/重启，24个既有Gate进程身份保持。最终CPU/PID、原生净尾差、
备份及健康检查见 `core_allocation.md`、
`../artifacts/bitget_fr_adl_release_20261104/README.md`。

2026-11-04 10:45 UTC，JP Prep02 切换为三券池×三频段九策略，RX03绑定及执行配置
由原三项替换为九项，仍shares=1 / grid / `lgq_grid_prep`。存量分仓按确认口径迁移，
账户总数量与FIFO/盈亏守恒，历史保留；Prep01和Spread01原绑定及参数保留。
Prep PID2970444 / CPU17，Spread2970968 / CPU18，Config2968323；
RX03 pre-trade3016803 / trade_signal3016920，Delist3033546及原SG隧道3033518已由环境脚本恢复。
两worker回放与发布确认完成；ICX无行情及部分Prep窗口未就绪继续跳过。
未修改env.sh、主TOML、交易source IP、`local_ips`、ENI/EIP、路由或监听端口。
CPU/产物及迁移校验见 `docs/core_allocation.md` 和
`../artifacts/cta_symbol_groups_20261104/README.md`。

2026-11-04 10:04 UTC，JP Delist 发布独立FR钉钉、计划内建仓差额及明确现货尾差排除，
源码 `b77e5da1`，后端 PID `2922632`、既有SG隧道 PID `2922607`，CPU均 `0-5`。
保留8787/4191监听及16379/14191回环隧道；四份私有配置、线上启动脚本与原有参数保持。
无交易源IP、`local_ips`、ENI/EIP、路由或核心分配变化，92个受保护进程核对未变。
11个FR检查均新鲜，忽略13项已确认尾差后无数据不完整；旧4条提示撤销且不发恢复。
构建、通知和界面验收见 `docs/delist_risk_server.md` 及
`../artifacts/fr_dingtalk_20261104/README.md`。

2026-11-04 06:32 UTC，JP Delist 接入11个FR的只读敞口检查，后端 PID `2469971` / CPU `0-5`。
沿用8787/4191与现有16379/14191的SG回环隧道；未改动交易源IP、`local_ips`、ENI/EIP、路由、
监听及核心分配。仅原子更新Delist二进制、页面与敞口参数，并经环境本地脚本重启该服务/隧道；
服务/鉴权配置及原自动下架处理参数保持，92个既有交易/行情/CTA进程核对未变。
构建/覆盖范围/数据缺口及验收见 `docs/core_allocation.md`、`docs/delist_risk_server.md`
与 `../artifacts/fr_exposure_check_20261104/README.md`。

2026-11-04 03:35 UTC，仅重启Manager以发布跨所账户今日盈利汇总修复，账户
展示名改为 `okex_binace_cross`。交易进程、所有local_ips、ENI/EIP、路由和
监听保持，未新增环境或IP使用者。CPU/PID及验收见 `docs/core_allocation.md`。

2026-11-03 15:41 UTC，按要求重发 JP `binance_fr_arb03` 的 USDT购买能力/51042退避修复并恢复信号。
6个二进制由本地同步arbmm工作区构建，上传SHA-256校验后原子安装；前端新增现金/可借
额度展示，并保留远端已有币名处理。`trade_engine.toml local_ips` 仍为
`["172.31.35.231", "172.31.35.231"]`；env.sh、交易/Viz配置哈希均保持，
没有变更ENI/EIP、路由、监听或共享因子进程。CPU/PID与验收见 `core_allocation.md`、
`../artifacts/binance_fr_arb03_capacity_fix_20261103/README.md`。

2026-11-03 15:18–15:36 UTC，Bitget档位sidecar恢复至独立目录
`~/bitget_position_tier_sidecar`，仅连接本机Redis和已部署的公共API缓存
`127.0.0.1:28902`；三个FR原 `local_ips`、交易进程及账户连接未由本次修改。
15:33另发布并重启Delist当前CTA映射，沿用8787/4191及既有SG loopback隧道，
监控配置与鉴权哈希保持；无新增公共端点、交易源IP、ENI/EIP、路由或核心分配。
当前7个CTA组合与真实Manager/Exec绑定只读核对通过；CPU/PID和备份见
`core_allocation.md`。证据 `../artifacts/bitget_tier_restore_20261103/` 与
`../artifacts/delist_strategy_alerts_20261103/`。

2026-11-03 15:30 UTC，仅发布Manager的RapidX占用保证金/占比及UniMMR展示。
复用现有账户监控本地快照，无新增私有REST、IP绑定、路由或监听变化；
交易及账户监控进程、全部local_ips保持。CPU/PID与验收见 `docs/core_allocation.md`。

2026-11-03 15:01 UTC，Manager当前Funding查询优先及FR主面板更新完成。
Gate arb04仅展示/授权变化，OKX MM仅停用NAV目录；NAV、SG、交易进程保持。
公开费率和分钟行情仍使用原出口，全部交易local_ips、网卡、路由及监听不变。
完整核验及最终Manager CPU/PID见 `docs/core_allocation.md`。

2026-11-03 14:41–14:56 UTC，按要求重发JP `binance_fr_arb03`，本地同步arbmm构建、
上传SHA-256核验和原子安装后，通过环境本地脚本恢复原运行进程；未执行人工平仓或还款。
`trade_engine.toml local_ips` 保持 `["172.31.35.231", "172.31.35.231"]`，env.sh及
交易/Viz配置哈希保持；没有新增IP、改变ENI/EIP、路由或监听端口。14:56另恢复缺失的
共享Binance Futures trade_flow_feature_pub，仅消费本地行情IPC，沿用原二进制和配置，
没有新增交易源IP。CPU和PID见 `core_allocation.md`，发布证据在
`../artifacts/binance_fr_arb03_republish_20261103/README.md`，远端备份为
`~/binance_fr_arb03/run/republish_20261103T143605Z/`。

2026-11-03 14:35 UTC，发布 Manager Funding 当前区间加载与重试修复；公开费率
客户端仍用原出口和限流，交易配置全部 local_ips、ENI/EIP、路由及监听不变。
仅 Manager 重启，交易与账户流保持；CPU及检查记录见 `docs/core_allocation.md`。

2026-11-03 13:52 UTC，仅发布并重启 Manager 的跨所账户实时权益订阅修复。
OKX/Binance账户流及交易进程继续运行，全部 local_ips、专用行情出口和网络配置保持。
权益汇总、权限与进程核验见 `docs/core_allocation.md`。

2026-11-03 13:21 UTC，仅发布并重启 Manager 的 OKX 分钟确认处理修复，行情继续
使用 `172.31.46.93` / `18.181.48.65` 专用出口；交易进程及所有 local_ips 保持。
净值核验、受保护进程及CPU登记见 `docs/core_allocation.md`。

2026-11-03 10:35 UTC，OKX 合约乘数刷新修复及仓位账本核对完成，两侧 Spread
pre-trade 已恢复；OKX `.229/.230`、Binance `.228/.228` 保持。详细状态见
`docs/core_allocation.md`。

2026-11-03 09:38 UTC，启用 `binance_exec_rx01` / `binance_exec_rx03` 的六份Prep
策略：shares=1、六频段enable=true，交易引擎/pre-trade/信号转发运行在0-5。
修复LocalSet后仅恢复Prep计算并重新回放，PID3956979 / CPU17；核验其全部线程仅17，
Spread PID3960454全部线程仅18，启动配置持久化。六份目标成功到达Manager/Exec，
两账户及全部六频段已有成交。本次未改任何source IP、`local_ips`、ENI/EIP、网卡、
路由或监听；并行Spread操作独立保留。完整配置/进程/成交及CPU核验见
`artifacts/cta_prep_live_20261103/`，绑核登记见 `docs/core_allocation.md`。

2026-11-03，启动 OKX/Binance CTA Spread 计算及两所执行进程；OKX 继续使用
`.229/.230`，Binance 继续使用 `.228/.228`。完成回放后仓位推送开启、两侧绑定
各1份；未更改 local_ips、网卡或路由。具体 CPU 和启动状态见 `docs/core_allocation.md`。

2026-11-03 08:33 UTC，补齐 Binance Futures 51币的2026-11大小单阈值并发布源码
a0d39e69 的共享阈值读取修复（月份/单位校验、180秒复查、变化后重新回放）。
仅通过环境脚本重启 `~/cta-prep-binance-futures`，PID3855958 / CPU17；Spread
产物同步更新但计算保持停止。Config/Manager及87个受保护进程身份保持；四套Exec
下单进程停止，七份推送false、八条绑定shares=0。此次未改 `local_ips`、源IP、
ENI/EIP、网卡、路由或监听地址。完整阈值/就绪回执及哈希见
`artifacts/binance_order_size_202610_20261103/`，CPU记录见 `docs/core_allocation.md`。

2026-11-03 08:13 UTC，`gate_fr_arb04` 交易链路已启用，Gate 现货及合约
trade_engine 均继续使用 `172.31.35.231`；该地址与 Gate FR arb01/03 共用，
未改变网卡、路由或其他环境的地址。运行状态及启动检查见 `docs/core_allocation.md`。

2026-11-03 07:23 UTC，完成 CTA Kafka / NQ 健康修复及 ICX 下线清理，源码44fe891c。
Kafka PARTITION_EOF 正常返回空轮询，后续有效记录清理旧Kafka错误；NQ允许从保留的增量
盘口重建有效双边报价，显式不完整snapshot仍保持缺失侧无效。Period库19项、主库1448项
测试通过（3项忽略），本机release构建后上传并校验SHA-256，再原子替换两个计算程序。
仅通过环境脚本重启Prep，PID3729504 / CPU17；Spread程序同步更新但计算仍停止，
Config、Manager和82个其他受保护进程未重启。全部配置、执行参数和绑定保持，源IP未改。
用户要求移除ICX：Prep02的1min删1条、15min删2条规则，计算408→404；Manager两份
ICX零目标及停止执行配置同步移除，其他标的、额度及NQ规则保持。回放追上实时后404项
都有输出，94项NQ全部ready，Kafka/仓位表错误为空。核验时288项ready；另60项缺大小单
阈值、35项归一化/排序样本不足、21项公式原始值缺失，仍保持未就绪，不降低就绪要求。
七份仓位推送保持false，八条绑定shares=0，四套Exec下单进程停止。回执及诊断：
`artifacts/cta_factor_health_20261103/`；发布私有备份
`~/crypto_cta_manager/maintenance-backups/cta_factor_health_20261103T070200Z/`。
ICX规则/目标另有私有备份，临时发布目录和Kafka诊断程序已清理。

2026-11-03 06:43 UTC，RX01 / RX03 按要求切换为全新执行账户 `binance_exec_rx01` /
`binance_exec_rx03`，分别绑定 Prep01 / Prep02 的1min、5min、15min，六条绑定均shares=0。
原Exec06/07各观察进程通过环境脚本停止后，整个运行目录同盘归档；新namespace、空订单库
和空账户journal不导入旧订单/仓位/盈亏锚点。旧PostgreSQL不可变历史仍隔离在退役source下，
旧入口、绑定及Redis前缀移除，新账户累计盈亏与策略目标为0，实际永续仓位及挂单均0。
`ff6d0575` 已删除RapidX监控自动历史成交补抓及回看参数，实时成交继续落库；新账单从
当前会话采集。381项测试与格式检查通过，本机release上传并核对SHA-256后原子安装。
仅启动新账户监控/persist/Viz/Config，并重启Manager；原4191路径、loopback端口、
源IP与风控保留，Nginx鉴权头及LGQ configure权限改指新source。其余15条账户绑定及
77个受保护进程身份保持。七份signal.enabled=false，所有下单进程仍停止。
检查发现Prep计算输出持续更新，但404项最新输出仅194项ready且保留Kafka No more messages
状态错误；Spread计算停止。未启用推送或交易。RX01现货零碎余额未出售或登记为新Prep初仓。
私有备份/旧运行目录在 `~/crypto_cta_manager/maintenance-backups/cta_prep_fresh_20261103T063500Z/`；
脱敏回执、发布哈希与开关检查见 `artifacts/cta_prep_fresh_20261103/`。临时发布目录已清理。

2026-11-03 06:19 UTC，按用户要求完成停止状态的 CTA 绑定：RX01 / Exec06 对应
Prep01 的 1min/5min/15min，RX03 / Exec07 对应 Prep02 的 1min/5min/15min，
现有 OKX–Binance 组合账户对应 Spread01 的 1min。七份策略、八条物理绑定全部
shares=0；Manager 正常保存同名零目标，后续自动推送排除停止绑定。七个 signal.enabled
保持 false，四套 Exec 下单进程保持停止，Prep / Spread 沿用原执行模板。
恢复 Exec07 原 source 与 LGQ 查看入口，不恢复旧因子、virtual04 或 Funding 出口例外，
RX04 / 旧 LTP 入口仍移除。仅重启 Manager，PID3642376 / CPU24；83 个受保护进程
身份、全部因子/Exec运行配置、执行模板及 PRC 的13条账户绑定保持。源IP、ENI/EIP、
local_ips、端口和CPU分配均未改动。API/数据库/Redis复核绑定、零目标及跨所投影通过。
私有备份 `~/crypto_cta_manager/maintenance-backups/cta_disabled_bindings_20261103T061615Z/`；
脱敏回执 `artifacts/cta_disabled_bindings_20261103/verified.json`。

2026-11-03 05:50 UTC，cross01执行页直接订阅两所原生数据，合成一个账户汇总及一张执行表，
移除iframe，公共账户仍为 `okex_binace_cross_1min`。仅切换Manager前端静态文件，
Manager和87个受保护进程未重启，API/配置、执行参数及快照/绑定均保持。
OKX `okex_exec_trade01`继续使用`.229/.230`，Binance `binance_exec_spread01`继续使用`.228/.228`；
未改ENI/EIP、路由、`trade_engine.toml local_ips`、端口或Nginx。两侧风险独立、交易/信号仍关闭。
两路鉴权WebSocket均101；缺失或过期执行数据不补零。回执 `artifacts/cross01_unified_viz_20261103/`。
以下05:19的嵌入Viz布局已被本次替换，单账户映射保留。

2026-11-03 05:40 UTC，按用户补充的四列 JSON 规范，更新 Config 产物 `212a531e`：
因子每行只含 `标的` 字符串、小写 `nq`、`符号`、`因子`，频率统一取页面所选频段。
仅通过环境脚本重启 Config（PID3578063，loopback19220）；Prep PID3522829
及 start_ticks137144251 保持，81 个受保护进程身份保持，全部运行配置哈希/revision 保持。
未替换或修改现有因子清单、金额、开关或执行绑定。回执 `artifacts/cta_config_rows_20261103/`。

2026-11-03 05:31 UTC，按用户要求精简 CTA 配置页，发布 `38c037e9` 的 Config 产物。
页面恢复旧 CTA 深色风格，按策略组和频段标签分别配置；因子仅使用
`频率/NQ/因子/符号/标的数组` JSON，移除仓位展示、计算参数及逐行/替代格式输入。
仅替换并通过环境脚本重启 `cta-factor-config`，新 PID3562496，仍监听 loopback19220。
Prep PID3522829 / CPU17 / start_ticks137144251 保持，81 个受保护进程身份一致；
两套环境全部因子 JSON、主 TOML、env.sh 哈希和配置 revision 均保持，没有修改开关、
额度、交易绑定或源 IP。七份配置的桌面/手机验证及仅校验不写盘检查通过。
审计 `artifacts/cta_config_simplify_20261103/`；原配置 URL 保持。

2026-11-03 05:19 UTC，cross01恢复为一个Manager账户，别名 `okex_binace_cross_1min`，
内部 `okex_exec_trade01`（`.229/.230`）与 `binance_exec_spread01`（`.228/.228`）
保持两套独立执行。账户内同页拼接Viz，两个Exec别名不再作为独立账户入口。
仅恢复Manager公共账户映射、更新前端并重启Manager；两源namespace、订单库、风控及
`trade_engine.toml local_ips`保持，未修改ENI/EIP、路由、监听端口或Nginx。
87个受保护进程身份与全部执行配置核验一致，交易/信号仍关闭，Funding使用公开预估。
回执 `artifacts/cross01_single_account_20261103/`。下方旧两账户展示记录仅为历史。

2026-11-03 05:08 UTC，用户确认 Prep02 两条 SOL/DOGE 15min 规则使用
`TD_MT_040` 后，发布 `arbmm` 的 `fa63d6e4` 多策略组产物。Prep01 / Prep02
各自 1min/5min/15min，共六张表、408 项合并计算；Spread01 配置和产物同步升级，
其计算进程保持停止。Prep PID3522829 固定 CPU17，Config PID3522750 使用 housekeeping，
监听 `127.0.0.1:19220`。Prep 已开始历史预热；七张表 `enabled=false`，Manager
按新组名注册的七个策略均为零目标、无执行绑定，四个未启用的旧表定义已移除。
旧版空账本及替换前产物/配置均先备份，未覆盖其他操作员的配置；Exec06 与跨所两腿
下单进程保持停止，RX01 USDT 永续仓位/挂单仍 0，81 个受保护进程身份保持。
七份页面的真实 Chromium 预览、组选择、行数、额度、桌面/手机检查通过，预览未修改开关。
配置入口 `/cta/cta-prep-binance-futures/config/?worker=cta-prep-binance-futures#prep02_binance-futures_1min`。
没有改动交易源 IP、ENI/EIP 或路由。远端审计
`~/crypto_cta_manager/maintenance-backups/cta_prep02_deploy_20261103T050422Z/`；
脱敏回执 `artifacts/cta_prep02_deploy_20261103/verified.json`。

2026-11-03 04:25 UTC，按用户“先开发，再上线”的要求，停止新
`~/cta-prep-binance-futures` 和 `~/cta-factor-spread` 计算进程，实际进程扫描均为 0。
此前已完成 RX01（Exec06）USDT 永续 taker 清仓：实际合约仓位、普通/算法挂单均 0，
91 个旧因子账户绑定、virtual06 跟随及 Exec 活跃策略索引均已移除。
旧 RX01/03/04 和跨所 Spread 的 signal/publisher/config/dashboard 已停止；不恢复旧交易。
两个新运行目录和单组策略定义保留，四个仓位开关均关闭且无执行绑定；Exec06 及跨所
两腿下单进程保持停止，监控/持久化/Viz/Config 保留。新统一配置服务仍监听 loopback19220，
4191 CTA 网关及导航已安装，旧配置 URL 返回 410；多策略组功能仅本地开发，后续不自动上线。
CPU17/18/19/28 当前无 CTA 因子进程；源 IP、ENI/EIP、路由、其他交易进程保持。
回执：`artifacts/rx01_taker_clear_20261103/`、`artifacts/cta_factor_replace_20261103/user-paused.json`。

2026-11-03 04:18 UTC，cross01只调整Manager账户入口与拼接执行Viz：
两个普通账户别名 `okex_exec_cross01` / `binance_exec_cross01`，移除旧逻辑聚合入口。
真实source/namespace/持久化仍为 `okex_exec_trade01`（`.229/.230`）与
`binance_exec_spread01`（`.228/.228`），风险参数独立。两套原生Viz通过现有4191鉴权
网关拼接，不改Nginx、监听端口、ENI/EIP、路由或 `trade_engine.toml local_ips`。
仅重启Manager，87个受保护进程身份和全部执行配置保持，下单链路及信号仍关闭。
Funding实际采集均关闭，使用公开预估。回执 `artifacts/cross01_exec_viz_20261103/`。
下方较早的单账户展示描述保留为历史。

2026-11-03 03:42 UTC，Spread只更新预估Funding界面，两源实际采集保持关闭；没有变更任何交易IP、
ENI/EIP、路由或执行进程。官方OKX公开数据样本校验显式绑定Manager行情出口`.46.93`
（`172.31.46.93`），不使用凭据或私有API；回执
`artifacts/cta_spread_data_audit_20261103/official_okx_samples.json`。

2026-11-03 03:10 UTC，Spread仅更新普通账户页前端，OKX/Binance在同一账户内按交易市场选择，
不再展示双Exec管理卡片；所有源IP、ENI/EIP、路由、namespace和执行风控保持。
未重启任何进程，也未更改运行配置。前端/浏览器回执见
`artifacts/cta_spread_alias_20261103/multi-market-browser-verification.json`。

2026-11-03 02:45 UTC，移除旧 `lgq_ltp_81857` / `binance_exec_trade08` 的Manager入口。
仅从Manager配置移除旧source及对应source_viewers，并重启Manager；旧环境继续停止，
历史source记录、symbol索引、仓位快照和日净值指纹保持。新跨所组合
`okex_binace_cross_1min`及两腿 `okex_exec_trade01`（`.229/.230`）、
`binance_exec_spread01`（`.228/.228`）保持，87个受保护进程PID及启动时间一致。
旧Exec08的 `.228/.228` 配置、共享IP、ENI/EIP和路由保留；交易所下单/撤单/清仓调用数0。
证据 `artifacts/ltp_81857_manager_remove_20261103/verified.json`；私有备份
`~/crypto_cta_manager/maintenance-backups/ltp_81857_manager_remove_20261103T024033Z/`。

2026-11-03 02:41 UTC，Spread账户的展示别名改为 `okex_binace_cross_1min`，内部仍为
`okex_exec_trade01`（`.229/.230`）和 `binance_exec_spread01`（`.228/.228`）两套Exec。
两腿显示名为 `okex_exec_cross01` / `binance_exec_cross01`，真实目录和source ID不变。
Manager账户ID、两套namespace/风控/持久化及所有交易配置保持；本次只更新Manager别名元数据、
API和前端。没有变更ENI/EIP、源IP或路由，没有启动交易；89个受保护进程PID及启动时间不变。
账户及策略启用入口只显示一个账户，内部切换两腿配置，桌面/手机检查通过。
证据 `artifacts/cta_spread_alias_20261103/verification.json`。

2026-11-03 02:28 UTC，补齐 RX03 / RX04 的Manager入口移除：从运行配置移除
`binance_exec_trade07` / `binance_exec_rx04_5m05` 及其source_viewers、RX03 funding出口例外，
并在备份后删除无跟随者的virtual04/virtual05配置；账户页、总览、虚拟账户列表均无残留。
仅重启Manager；87个受保护交易/监控/因子进程保持原PID和启动时间，历史source记录和
仓位快照保留，永续持仓/普通挂单/算法挂单均0。两套Exec的
`local_ips=["172.31.35.228"]`、ENI/EIP、路由和CPU19/28因子publisher未变。
私有备份 `~/crypto_cta_manager/maintenance-backups/rx03_rx04_manager_entries_20261103T022116Z/`；
回执 `artifacts/rx03_rx04_taker_clear_20261102/manager_entries_verified.json`。

2026-11-02 15:05 UTC，RX03 / RX04 已 taker 清仓并从执行链路移除。
`binance_exec_trade07` / `binance_exec_rx04_5m05` 的 `local_ips=["172.31.35.228"]`
保持；没有修改ENI/EIP、源地址或路由。两份信号禁用并停止，两套Exec的
exec-pre-trade/trade_engine通过环境本地脚本停止。28/35个Manager绑定、
virtual04/virtual05跟随及全部活跃Exec策略索引已移除；签名复核两账户的永续持仓、
普通/算法挂单均为0。按账户实际数量补充的12/8笔 reduce-only MARKET全部成交并对账为0。
CPU19/28的因子publisher、账户监控及历史持久化保留；两套Exec各保留监控/persist/Viz/Config。
完整私有审计 `~/crypto_cta_manager/maintenance-backups/rx03_rx04_taker_clear_20261102T144523Z/`；
脱敏回执 `artifacts/rx03_rx04_taker_clear_20261102/final_verification.json`。

2026-11-02 14:59 UTC，JP `cta_cross_spread_rx01` 已作为单一Manager账户关联两条执行源，
替换此前两个普通账户加独立组合页的展示。`okex_exec_trade01` 仍使用 `.229/.230`，
`binance_exec_spread01` 仍使用 `.228/.228`；namespace、持久化库及风控保持独立。
本次仅更新Manager/API/前端，未改动ENI/EIP、路由、任何交易配置或账户监控进程；
93个受保护进程及源配置校验一致，下单和信号仍关闭。净值0，未导入历史或创建初始仓位。
81857此前观察到的IOTAUSDT -0.1尾仓未交易、未种入新账本。
证据 `artifacts/cta_cross_spread_deploy_20261102/managed-account-verification.json`。

2026-11-02 14:07 UTC，只读复核 `gate_fr_arb04` / `gate_fr_arb05`：当前分别
绑定 `GateAM36_LTP` / `GateAM40_LTP`，两环境的 `trade_engine.toml` 均仍为
`local_ips=["172.31.35.231","172.31.35.231"]`。13:47 UTC 从 `.231` 发起
Gate 签名 GET，两者均为 `multi_currency`，且 `usdt_futures=true`；arb04
可用 USDT 约 1,000,000，arb05 为 0。arb04 仅运行账户监控（PID4175337），
arb05 全部停止。

2026-11-02 13:57 UTC，新组合账户只读部署完成：`okex_exec_trade01` 使用
`local_ips=["172.31.35.229","172.31.35.230"]`，`binance_exec_spread01` 使用
`local_ips=["172.31.35.228","172.31.35.228"]`。两环境独立namespace/订单库/风控，
仅启动账户监控、persist、Viz及Config；下单链路和信号发布关闭。
OKX监控私有REST已复用显式绑定client；实机socket检查仅使用 `.229/.230`，
Binance仅使用 `.228`。无ENI/EIP/路由变更，旧MM与trade08配置校验未变且继续停止。
新Binance环境仅复用81857凭据，不加载trade08历史订单或初始快照；新组合NAV实测0。
13:05交易所查询仍有原IOTAUSDT -0.1尾仓，未下单、未将尾仓记入新策略初始持仓。
新监听均为loopback：OKX10049/18169，Binance10050/18170，CTA配置19184；
通过原4191网关鉴权访问。仅lgq可见两账户与组合，prc网关请求已验证403。
证据：`artifacts/cta_cross_spread_deploy_20261102/`；维护备份在
`~/crypto_cta_manager/maintenance-backups/cta_cross_spread_20261102T131916Z/`。

2026-11-02 10:26 UTC，配置新原生OKX `okex_exec_trade01` 作为
`okex-binance-cta-spread-rx01` 的开仓腿，`local_ips=["172.31.35.229","172.31.35.230"]`。
凭据来自已停机 `okex_mm_alpha`，旧MM env及配置保持；新Exec独立namespace/订单库，
仅准备配置脚本，未安装二进制或启动进程。Binance平仓腿复用停止中的
`binance_exec_trade08` / 81857，继续使用 `172.31.35.228`，原配置未改。
10:23 UTC私有GET分别显式绑定各账户原交易IP：OKX持仓/挂单/借款0，仅USDT；
Binance仍有IOTAUSDT -0.1（约0.004 USDT），各类已查挂单0，未提交平仓单。
未分配或释放ENI/EIP，未修改路由；10049/18169/19184均无监听。
Manager仅在维护目录保存双source禁用候选配置，未改线上配置或重启Manager。
证据：`artifacts/cta_cross_spread_prepare_20261102/`。

2026-11-02 按操作员要求下线 RX02 与 `binance_exec_trade08`。Exec08 原有
`local_ips` 均为共享地址 `172.31.35.228`；该地址、ENI、EIP及路由保留供其他
环境使用。未提交平仓或资金划转；停机前 Exec08 有 IOTAUSDT -0.1 的微小尾仓。
Manager 禁用 Exec08 并移除其跟随和执行绑定，RX02 运行目录归档至
`~/retired_data/rx02_retired_20261102/`，Delist 不再发现 RX02。

2026-10-30 10:59–11:03 UTC，RX01发布器更新为`ec539eb9`本地release，
SHA-256核验后原子安装；CPU17 PID3716037。38币各672根闭合15min baseline由
2026-10-22至28连续Tardis原始成交/L2复用线上聚合生成，真实月度分类阈值保持；
历史长窗口原始公式不变，缓存随实盘闭合bar持续保存，重启不再只依赖Kafka留存。
当前正在追平Kafka，`enabled=false`，15min signal停止，尚无Manager绑定；
旧的部分预热观察仓位和历史已归档，不作为新目标恢复。
Dashboard PID3648167（10195），Config PID3716937迁至空闲19195，避免旧RX03入口串用。
Exec06仍停止；11:00前只读核验永续、普通/算法订单、全部资产债务（含USDT）及显式贷款为0，
55笔现货尾差约3.61 USDT且数量均低于lot step。1407项Rust库测试及转换测试通过。
本次未改动交易source IP、ENI/EIP或路由。

2026-10-30 10:24 UTC，新RX01 Perp 15min按操作员清单进入观察预热：38币、89因子、
145个计算组合、146条独立仓位规则，SKL/factor_170的NQ关闭和0.50分别维护。
经确认排除ICX/STORJ八条；原始清单保留。源提交`31a7e358`，本地release上传校验
SHA-256并原子安装；CPU17 publisher PID3646786，Config PID3647069（19185）、
Dashboard PID3648167（10195）、signal PID3648834；`enabled=false`，未向Manager发布目标。
完整BTC/ETH Kafka验收各194根15m bar，23/23深度因子于第162根全部就绪，末bar10:00 UTC。
6币完整2026-09 Tardis成交补算P50/P90阈值，用于2026-10；合约金额表43→49，
已有值、现货表及公共factor-plan均保持。Exec06仅发布当前程序，进程仍停止；
账户永续、借贷及普通/算法挂单为零，55笔现货尾差约3.58 USDT，全部数量向下取整为零。
旧Exec Redis账本仍待归档重置，不能恢复为新策略仓位；旧Spread归档保持。
本次安装57个受保护进程保持；source IP、ENI/EIP和路由未改。
证据：`artifacts/rx01_new_factor_readiness_20261030/`。

2026-10-30 09:41 UTC，按操作员确认修正RX01两个净流量因子分母为
`abs(bid_net)+abs(ask_net)`，源提交`dc8d82f6`。本地release构建后仅更新
`~/binance-cta-perp-rx01/cta_perp_factor_model_15m_pub`及说明，SHA-256核验并原子替换。
7项Rust及3项Python针对性测试通过；195根合成回放中两项按原96/67、192/96门槛就绪。
本次未重复完整Kafka回放，下方09:05的22/23结果属于修复前版本。
57个受保护进程保持，env、空清单、`enabled=false`及关闭端口保持；CPU/IP分配不变。
空universe启动保护通过，未开启常驻进程或交易。证据：`artifacts/rx01_depth_net_fix_20261030/`。

2026-10-30 08:46 UTC，更新 `~/binance-cta-perp-rx01` 的15min待清单框架，
本地arbmm release产物及因子校验文件经SHA-256核验后原子安装，新增23个
`depth_*` 因子，Kafka消息直接复用`depth_pub::OrderBook`维护全部收到的档位。
源提交`36ce1491`，边界精度修正`6f49c3e9`。操作员的env、空universe、空币种因子表和交易配置哈希保持，
`enabled=false`、无Manager绑定、四个常驻服务均未启动，10195/19185继续关闭。
CPU17仅用于BTC/ETH独立`--replay-only`验收，不创建IPC发布器或交易信号；
正式CPU/IP分配不变，未改动source IP、ENI、路由或其他RX/Exec。
BTC/ETH各195根15min回放追至09:00，22/23项就绪；`depth_flow_net`按原公式因有效样本不足未就绪。
验收时57个受保护进程PID和启动时间保持，临时上传目录已清理。证据：`artifacts/rx01_depth_factors_20261030/`。

2026-10-30 03:47 UTC，旧 `binance-cta-spread-rx01` 已按要求退役：环境本地脚本停止
signal/publisher/dashboard/config，残留三个常驻进程及 supervisor 登记已移除，
10186/19174 监听关闭，旧别名和 Spread 网页入口均返回410，Manager旧配置链接移除。
原环境及历史整体同盘重命名至 `/home/ubuntu/retired_data/rx01_spread_20261030T033029Z/binance-cta-spread-rx01`，
364个文件的inode、大小及mtime逐项保持，历史数据未删除。
共享 Binance 执行 Vol 已迁入 `~/exec_volatility_binance`，
`exec_volatility_pub` PID2865016固定CPU20，保留原两条IPC服务和算法；
先旁路预热及BTC/ETH两市场数值核对，再交接发布权。
80个受保护交易/行情进程的PID及启动时间保持。
新 `~/binance-cta-perp-rx01` 已准备独立15min框架，空币种/因子/逐组NQ清单、
`enabled=false`、无Manager绑定，四个进程均未启动；CPU17及loopback10195/19185预留。
未改动ENI/EIP、source IP或路由。证据：`artifacts/rx01_spread_retirement_20261030/`。

2026-10-29 07:34 UTC，Bybit退役账户进一步从CTA/NAV管理移除：SG删除
`bybit_exec_trade01`的source配置、零份额绑定及权限；JP移除`sg-cta`
汇总provider并停用Exec/MM两项外部目录。NAV停用`bybit_mm_alpha`及
旧CTA登记`bybit-intra-arb02`，关闭自动对齐，管理服务已重载。
历史schema、不可变快照及订单归档保留；Bybit FR和其他NAV登记保持。
本次只改变管理目录及服务，未变更ENI/EIP、source IP、路由或交易进程。
管理备份在两地主机
`~/crypto_cta_manager/maintenance-backups/bybit_management_remove_20261029T073240Z/`。

2026-10-29 07:13–07:24 UTC，SG `bybit_exec_trade01`（CTA）及
`bybit_mm_alpha` 已按要求停止全部环境进程、归档订单并删除部署目录。
撤销MM 7笔挂单，13个永续仓位使用reduce-only市价单完全平仓；70/11条成交
均为taker，最终现货、永续、各类挂单、借款及利息均为0，仅保留USDT余额。
私有查询、撤单及清仓全部绑定原下单地址 `172.31.7.124`；两个目录内的
`trade_engine.toml local_ips` 随部署删除，该地址继续由FR等环境共享，
未删除网卡地址、释放EIP或修改路由。专用CTA行情publisher停止，FR及共享行情
14个PID保持。CTA Manager的virtual01跟随解除、10条绑定份额归零，source及
overview export禁用，历史库路径改指归档；Manager服务正常运行。
MM网关返回410，移除 `172.31.10.217:6352 -> 127.0.0.1:50052` 同步监听，
其余6351/6353映射保留；Exec/MM的Viz、Config及persist监听均已关闭。
订单RocksDB与清仓请求/成交/快照保存在SG
`~/retired_data/bybit_cta_mm_20261029T071314Z/`，原订单库移入归档目录，
两个tar.gz不含env.sh或凭据，目录0700、文件0600；逐文件清单、大小及SHA-256
均核验通过。本地副本在 `data/order_archives/bybit_cta_mm_20261029T071314Z/`：

- `bybit_exec_trade01_orders_20261029T071314Z.tar.gz`：742058字节，
  SHA-256 `08e55261434693f4e21d809ef427afef4f069786cd1d29cb736675d925fad8c7`。
- `bybit_mm_alpha_orders_20261029T071314Z.tar.gz`：479564135字节，
  SHA-256 `48befec252667f5d9a4653de897941bcaa68a21ff184d37ead0dbaece1842102`。

两份本地压缩包与SG整包校验一致；详情见归档目录内
`archive_verification.json`、`final_account_verification.json`及`retirement_result.json`。

2026-10-29 07:12 UTC 按要求停止 JP `okex_mm_alpha` 全部7个进程，并撤销
引擎停止后剩余的53笔OKX SWAP挂单，复核挂单为0。停机时账户14个币种的
永续持仓曾保留，随后已按追加要求清仓，见下文。`trade_engine.toml local_ips` 仍为
`172.31.35.229, 172.31.35.230`，两个地址继续预留给该停机环境；
未释放EIP、删除网卡地址或修改路由，env.sh及配置校验一致。
Viz/Config/persist sync监听10212/18112/50055均已关闭；原映射及中心采集
配置保留，未重启其他环境。订单归档及核验目录为
JP `~/retired_data/okex_mm_alpha_20261029T071005Z/`，原订单库保留。
07:15 UTC 完成该目录内 `okex_mm_alpha_orders_rocksdb.tar.zst` 归档，664个
文件共9,440,184,779字节，压缩后1,507,597,216字节，SHA-256为
`9dd57df7b26a963da3b5be4f60acb61fb2907e94991cfdf39135d03939946288`。
解压流逐文件校验清单、大小及SHA-256全部通过，且原库在归档期间未变化。
归档只含 `okex_mm_alpha/data/persist_manager`，不含env.sh、配置或凭据；
归档、`.sha256`、`file_manifest.json`、`files.sha256`及账户/停机核验记录
权限0600，目录0700。
07:25 UTC 完成追加清仓：14笔SWAP市价平仓单均已成交，18笔成交数量与
原持仓逐币相符；ETH/DOGE借款已偿清，现货尾差（含还款后尾差）已全部兑换
USDT。最终交易账户只有USDT，全部品种持仓、普通挂单及查询的conditional/
oco/trigger/move_order_stop挂单均为0，非USDT余额和借款均为0。
环境全部进程继续停止，配置和两个预留source IP保持不变。
同目录新增 `okex_mm_alpha_flatten_evidence.tar.zst`，10个核验文件共10,557字节，
SHA-256为`e3b513b3df56783b358f0c9d68efd1b21930eaafd3c03f52276aee3666209718`；
逐文件清单、大小及SHA-256校验通过，权限0600，不含凭据。
此补充归档保留清仓成交、还款、兑换及最终账户事实；原RocksDB及其归档未改写，
原归档为07:12停机时快照，不能将其单独视为包含后续清仓成交。

2026-10-29 02:21 UTC 恢复RX03 / `binance_exec_trade07`交易：16币/26因子/
45组合就绪，保留现场200 USDT、`lgq_grid_prep`和virtual04倍率1；
补齐23个新因子，保留2个退役因子发送clear，共28份Manager绑定。
启动signal发布，核对旧组合显式clear已到Exec配置后再启动Exec pre-trade；
BTC/ETH/SOL/ADA/UNI/XLM配置外持仓获得零目标，按现有执行参数退出。
继续使用原交易IP `172.31.35.228`，未改TOML、env.sh、ENI/EIP、路由或网关。
因子publisher仍绑CPU19，原Exec其余进程未重启；证据在RX03
`run/resume_20261029/`及本地`artifacts/rx03_resume_20261029/`。

2026-10-28，RX03 `binance-cta-perp-rx03` / `binance_exec_trade07` 暂停交易，
signal和pre-trade停止、发布关闭，使用原交易IP `172.31.35.228` 显式绑定
查询并撤销10笔遗留挂单，复核普通/算法挂单为零，未提交平仓单。
更新45条标的×因子NQ配置并重启Config Server及CPU19的独立因子publisher；
保留300 USDT和全局开平参数，不改Manager绑定、交易TOML、env.sh、ENI/EIP、
路由、共享阈值或网关。既有持仓保留；signal和pre-trade继续停止。
备份在RX03环境 `run/nq_backup_20261028T094509Z`。

2026-10-28，JP RX01 / `binance_exec_trade06` 交易及 Exec 进程已停止，Spread
signal 已停止并关闭发布；账户已市价清仓，订单归档并移出原数据目录。
`local_ips` 和网络配置未改，清仓与账户只读核查均绑定原地址 `172.31.35.228`；
该地址仍由其他运行中的环境共享。

2026-10-23，新增RX04 5min的独立账户环境 `binance_exec_rx04_5m05`，
复用原RX02的 `/exec_trade05/` 入口及保留端口10045/18165，别名 `RX04 5min`。
凭据对应新RapidX portfolio，因此使用全新namespace、Redis前缀和数据目录；
旧 `binance_exec_trade05` 的source、私有配置和历史数据保留，继续停用，移出其
gateway/Exec URL配置。Nginx仅将05入口鉴权source改为新账户，保留原鉴权门禁。
`local_ips=["172.31.35.228"]`，只读鉴权、余额及空仓/空挂单校验通过。
新交易IP配置已加入Manager Kline排除清单；没有ENI/EIP、路由或CPU绑定变更。
05:57 UTC已开启Manager账户监控，跟随virtual05倍率1，RX04策略开启；单份100 USDT，
既有模拟仓位已按当前配置重算，采用lgq_grid_prep。Exec六个进程在线，
loopback10045/18165已监听；策略配置页19188保持在线。
证据：`artifacts/rx04_5min_slot05_20261023/`。

2026-10-22 15:00–15:06 UTC，`binance_exec_trade08` 已作为RX02的JP Grid执行账户
运行，STANDARD USD-M多资产模式、单向持仓，跟随virtual02倍率1。
交易源IP沿用`172.31.35.228`，`local_ips`仍为两项`.228`；没有ENI/EIP或路由修改。
现有Viz/Config监听`127.0.0.1:10048/18168`，入口继续为
`http://13.115.227.29:4191/exec_trade08/`和`/exec_trade08/config/`。
Manager、Exec08 executor/Config已更新Grid兼容支持，RX02页面关联新账户。
首批8笔成交均Maker、5仓位完成，旧trade05继续停用。验收见
`artifacts/rx02_exec08_grid_20261022/verification.json`；以下为各时点历史记录。

2026-10-22 13:57–13:59 UTC，按用户明确要求以 taker 清理旧 RX02：
JP `binance_exec_trade05` 的24个非零永续仓位通过 RapidX MARKET / reduceOnly
全部成交归零（含FIL/XRP/LINK小额尾仓）；普通挂单、条件单及未决平仓单均0。
旧交易进程和Manager source继续停止/禁用，未启动旧策略。SG只读Exec快照确认
旧仓位归零，现有非零仓位均属于新版 `lgq_cta_symbol_mean`，未手动干预新版持仓。
同次将新账户 `lgq_ltp_81857` / trade08 的20000 USDT从全仓杠杆钱包直接划至
USD-M合约钱包（`MARGIN_UMFUTURE`）。单次POST回执tranId `423596580418`，
划转历史CONFIRMED；13:59复核合约wallet/equity/available均20000 USDT，
Margin及Spot均0、借款/锁定均0。trade08仍仅观察进程，无策略绑定、未启动交易。
无CPU、local_ips、ENI/EIP、路由或监听变更。清仓和划转证据分别在
`artifacts/rx02_old_positions_cleanup_20261022/`、`artifacts/lgq_ltp_wallet_transfer_20261022/`。


2026-10-22 13:43:58 UTC，RX02 Perp 新版恢复JP、SG双Manager仓位推送
（23币/22因子/69组合，68/69就绪，RLC继续预热并保持空目标）。默认出口`.228`、
loopback19186/10196与已有4191入口保留。两边旧虚拟绑定移除，旧目标清空；JP无
跟随，SG保留Bybit倍率1。旧Special、Exec05继续停机，trade05残留账户绑定已清理，
其旧真实仓位未操作。13:23 UTC，`lgq_ltp_81857` / trade08 替换私有 Key，并按新 Key
实际可访问接口改用 STANDARD 读取；账户监控及 Config 重启，FAPI/Spot 鉴权、
账户快照与 UM WS 轮询正常。监控连接仍绑定 `.228`，local_ips、ENI、EIP、路由
及网关监听均保持。trade08 未提交资金划转或交易，仍无 Manager 策略绑定。
证据：`artifacts/lgq_ltp_key_rotation_20261022/verification.json`。

2026-10-22 10:18 UTC，RX01 因子替换已上线（18币/15因子/153组合；ICX、STORJ排除），
因子publisher PID3973994仍固定CPU17，signal、Exec06及Manager均正常。现有
`172.31.35.228` / Kafka默认出口保留，无local_ips、ENI、EIP、路由或监听变更。
153组合全部就绪、Manager目标核验一致；单组合10 USDT及现场交易阈值保持。
证据：`artifacts/cta_spread_rx01_factor_update_20261022/verification.json`。

2026-10-22 09:49 UTC，trade08 经原 ens41 / `.228` 绑定调用 PAPI，成功将 USD-M
持仓模式改为单向并回读确认；无 source IP、进程或监听变更。账户仍为 PM/UNIFIED，
尚未切换经典账户，未提交划转；20000 USDT 保留在 PM，Spot 和 UM 钱包余额均0。
经典模式需先在账户后台完成切换，并核验原生 Key 的普通合约权限后才能继续部署对齐。

2026-10-22，RX02 的 Perp、旧 Special 和 `binance_exec_trade05` 全部停止并归档，
不向新账户迁移策略。Manager 禁用 trade05 并解除跟随，原配置/历史保留；
完整归档在 JP `~/retired_data/rx02_20261022T091913Z/`，原目录保留归档标记。
旧账户只读核验普通/条件挂单均0，24个非零永续持仓保留，未平仓。
`.228` 是共享出口，未释放；没有改动 ENI/EIP、路由或 IRQ。

新增原生 Binance PM USD-M Exec `binance_exec_trade08`，显示名 `lgq_ltp_81857`。
`trade_engine.toml local_ips=["172.31.35.228", "172.31.35.228"]`，
account_monitor 已建立的认证连接实测均使用 ens41 / `.228`（公网 `13.115.227.29`）。
与当前 `binance_fr_arb02` 为不同账户；凭据仅保存在新环境权限0600的 `env.sh`。
本机 `arbmm` 提交 `d3aedea0` release 构建，scp 上传并校验 SHA-256 后原子安装；
只运行账户监控、持久化、Viz 和 Config，没有策略绑定/跟随，交易进程全部停止。
Viz/Config 仅监听 `127.0.0.1:10048/18168`，已有4191鉴权网关新增 `/exec_trade08/`，
配置持久化于 `/etc/nginx/snippets/crypto_cta_manager.conf`，`nginx -t` 通过后 reload；
`lgq` 已获配置权限，页面、快照和配置入口通过鉴权访问均HTTP200。
Manager 为 trade08 生成独立 Binance futures 规则缓存，未添加 COIN-M 或 RapidX cash。
其余账户 source IP 与监听保持；证据：`data/ops/exec_trade08_rx02_retire_20261022/`。

2026-10-21 09:51 UTC，仅替换并重启RX04的5min因子publisher以调整
TP_VPI_006内层min_periods=280。仍使用默认出口；env.sh、loopback10198/19188、
4191网关、ENI/EIP和交易source IP均保持，未绑定Manager/Exec，观察模式不变。

2026-10-21 09:11 UTC，新增 `binance-cta-perp-rx04` 5min 观察环境，15币、
35因子、48组合，`enabled=false`，未绑定Manager/Exec。Kafka和公开K线沿用
默认出口 `172.31.35.228`，未分配额外EIP/ENI地址或交易source IP。
页面仅监听loopback10198/19188，经已有4191网关提供仓位表、`signals/`和`config/`：
`/cta/binance-cta-perp-rx04/`。新增持久化snippet
`/etc/nginx/snippets/cta_perp_rx04.conf`，由 `sites-available/crypto_proxy_4191.conf`
include；`nginx -t`通过后reload。既有RX02/RX03配置哈希及62个进程身份保持。
证据：`artifacts/cta_perp_rx04_deployment/`；网关修改前后副本保留在新环境 `run/`。

2026-10-21 08:14–08:15 UTC，仅替换 RX01 Exec06 执行器和 Viz 以恢复大仓位
快照推送。全部交易IP、env.sh、trade_engine.toml、ENI/EIP、路由和监听端口保持，
118份配置哈希核对一致；交易引擎、账户监控和信号发布器均未重启。
Manager 模板拆分仅改变算法绑定及prep合约参数，不涉及网络绑定。见 `docs/exec_grid.md`。

2026-10-21 07:20 UTC，全symbol Vol 发布及三个Exec订阅容量升级完成，release
`20261021T064822ZGridAllSymbols`（Exec `d3b724af` / Manager前端 `82f58cb`）。
交易IP、trade_engine.toml、ENI/EIP、路由和监听端口全部保持；53份配置哈希不变。
factor env.sh仅新增 `CTA_SPREAD_FACTOR_PROCESS_NAME=cta_spread_factor_binance_futures`，
用于后台回放后的单实例交接，不涉及网络或账户参数。156个受保护进程身份、87个实账户
及77个虚拟账户绑定保持，Manager/Config/Viz/trade_engine未重启。详见 `docs/exec_grid.md`。

2026-10-21 05:33 UTC，Grid 执行框架发布到 Exec05/06/07、RX01 共享因子 publisher
和 Manager，release `20261021T053158ZGridControls`，Exec `bf9d0ad8` / Manager `d5c3cc1`。
仅更换执行器、Config、因子 publisher、Manager API/前端；所有 env.sh、trade_engine.toml、
source IP、ENI/EIP、路由、监听端口和CPU绑定保持原样，54份配置哈希核对一致。
87个实账户与77个虚拟账户绑定不变，当前策略未切换Grid。详见 `docs/exec_grid.md`。

2026-10-19 13:10 UTC，只补发Exec06执行器以保留普通拒单退避，已恢复RX01原推送配置。
账户查询与交易仍显式绑定 `172.31.35.228`，其余网络及监听配置保持。
最终回执：`~/binance_exec_trade06/run/borrow_stop_20261019T130500Z/`。

2026-10-19 12:54–12:55 UTC，RX01 `binance_exec_trade06` 已发布借币不足终止执行修复，
RapidX Exec 默认杠杆改为4倍，BEL/ZIL按场内上限3倍，BAND实际回读为4倍。
仅更新exec-pre-trade和Viz，环境本地脚本重启后恢复原仓位推送设置；source IP继续为
`172.31.35.228`，env.sh、trade_engine.toml、ENI/EIP、路由和监听端口保持。
启动后11个借币不足目标均无剩余执行批次或挂单，未触发429。
备份及回执：`~/binance_exec_trade06/run/borrow_stop_20261019T125000Z/`；
本地证据：`artifacts/rapidx_borrow_stop_20261019/`。

2026-10-19 10:02–10:20 UTC，RX01 Spread / Exec06 完成taker清仓及新账户、策略快照，
10:17:05 UTC恢复交易。快照时永续、负债和挂单为0，仅约2.7593 USDT现货零头归inventory。
沿用 `~/binance_exec_trade06/trade_engine.toml` 的 `local_ips=["172.31.35.228"]`，
账户查询及交易继续显式绑定该地址；原env.sh、交易配置、ENI/EIP和路由保持。
Viz/Config仍为loopback10046/18166，Spread dashboard/config为10186/19174。
本次SSH临时使用本机bashrc的HTTP代理访问现有公网SSH端点；常规 `jp-meta-elvpn`
恢复并验证后，临时代理配置及控制连接已删除。未改写永久SSH配置。
备份及快照回执：`~/binance-cta-spread-rx01/run/reenable_20261019/`；
本地核验：`artifacts/rx01_reenable_20261019/verification.json`。

2026-10-19 07:26–07:30 UTC，仅发布 RX01 Spread 的退出默认值0.7/0.3及配置页说明，
signal和配置服务经环境本地脚本重载。publisher及Kafka预热保持，794条内部仓位为0，
发布关闭、Exec06停机；Perp配置未改，公网4191配置入口HTTP200。
env.sh、Exec账户文件、source IP、local_ips、ENI/EIP和路由均保持。
发布回执及核验：`artifacts/rx01_corr50_warmup/spread_exit_defaults/validation.json`。

2026-10-19 07:10–07:12 UTC，RX01 Spread Kafka回溯已追实时，48币/794组合，
762个因子组合就绪，21个缺大小阈值及11个factor_114未就绪；发布保持关闭，
Exec06及dashboard停机。配置页公网4191入口验证HTTP200。未改动source IP、
local_ips、env.sh、Exec交易配置、ENI/EIP或路由；线上exit现场修改0.7/0.3已保留。
最终核验：`artifacts/rx01_corr50_warmup/final.json`、`final_config.json`。

2026-10-19 07:03 UTC，RX01 Spread 按用户要求删除 ICXUSDT、STORJUSDT 的79个组合，
当前48币/57组/794组合内部零仓。配置文件及Redis清单同步，signal经本地脚本重载，
publisher保留当前Kafka预热，发布关闭、Exec06停机；无source IP、local_ips、
env.sh、交易配置、ENI/EIP或路由变更。备份及回执：
`~/binance-cta-spread-rx01/run/corr50_remove_symbols_20261019T065917Z/`。

2026-10-19 06:47 UTC，RX01 Spread 经环境本地脚本启动因子预热及发布关闭的signal，
旧内部状态备份后重置为57组/873组合零仓；配置服务继续运行，dashboard和Exec06停机。
29币缺少成交大小阈值，按用户要求保持空缺，相关组合保持未就绪。
未修改 env.sh、Exec06交易配置、共享TLen阈值、source IP、local_ips、ENI/EIP或路由。
备份及发布回执：`~/binance-cta-spread-rx01/run/corr50_warmup_20261019T064500Z/`；
本地核验：`artifacts/rx01_corr50_warmup/`。

2026-10-19 06:04 UTC，仅更新 RX01 Spread 的50币/57组/873组合配置、双过滤程序
及配置页面，配置服务在原loopback19174恢复健康；signal、publisher、dashboard和
Exec06继续停机，发布关闭。env.sh、Exec06 `trade_engine.toml` 和原仓位状态哈希
均保持，未更改source IP、local_ips、ENI/EIP、路由或网关。
发布与核验记录：`artifacts/rx01_corr50_deploy/`。

2026-10-19 05:09–05:18 UTC，按用户要求暂停 RX01 Spread 和 Exec06 全套进程，
随后保留现货/负债，以USDT永续对齐RX01逐币净敞口，仅剩交易规则以下尾差。
通过环境本地停止脚本操作；未改动 `local_ips`、ENI/EIP或路由，原source IP配置保留供恢复。

2026-10-18 JP 重启恢复 Exec01–07 及 RX01 Spread / RX02、RX03 Perp 信号链路。
CTA Manager user service 已自动恢复。沿用所有环境现有 env.sh、trade_engine.toml、
Exec01–07 的10041–10047/18161–18167及CTA看板/配置入口，无IP、ENI/EIP、
路由、网关或二进制变更。三套 Redis 因子配置及 Exec06/07 缺失的风险配置按
本地部署证据恢复。09:19–09:20 UTC 三套factor已完成3天Kafka预热，
RX01/02/03分别46/47/34项实时就绪，signal→Exec的92/47/34项目标一致，
Manager health=ok、7个source、待投递和错误队列均0。
远端配置/仓位备份及启动日志：`~/backups/jp_exec_signal_recovery_20261018/`；CPU见核心分配登记。

2026-10-15 13:59 UTC RX02/RX03 Perp 静默回放完成并恢复最终目标发布；RX02 为
v1/17因子/47币，RX03 保持 v0/原14币。仍使用4191网关及
loopback19186/10196、19187/10197。Manager 已更新显式 clear 支持，
RX02 旧9策略55条 clear 经 Exec Redis 核验，旧绑定份额归零。
Exec05 配套更新 pre-trade 与 trade_engine，以支持 RapidX 明确的较低杠杆上限
及新运行时所需账户快照查询；实际执行已恢复。RX02 新策略发布令牌仅保存在
远端 env.sh。交易配置、local_ips、ENI/EIP、路由及监听端口均保持原值，
Exec05/07 继续使用原有交易出口。证据：`artifacts/cta_perp_replay_cutover/`。

2026-10-15 06:13 UTC Exec04 / prc 的 BNB 对冲恢复仅配套更新 pre-trade、Viz、
账户监控，复用 Exec03 已验证的 `8a263e04` release。继续保留
`local_ips=["172.31.35.228", "172.31.35.234"]`，新账户监控启动日志确认认证
账户查询显式绑定 `.228`。未改写 env.sh、交易 TOML、ENI/EIP、路由、网关或
Manager 配置；其余133个受保护进程保持。原三组件及 Viz TOML 的备份在
Manager 主目录 `backups/prc-bnb-20261015T060515Z`，BNBUSDC 空头已完成。

2026-10-15 03:47 UTC 仅替换 Exec06 / RX01 的 RapidX 账户监控（PID2309899），
修复账单可用余额极小尾差触发的恢复循环。沿用 `local_ips=["172.31.35.228"]`，
认证账户查询继续显式绑定该交易地址；env.sh、交易TOML、ENI/EIP、路由、网关
以及Manager均未改动。实时权益及账单追赶已恢复，其他190个受保护进程保持。

2026-10-14 08:05 UTC RX03 CTA Perp 已接入独立 `binance_exec_trade07` 实盘，
Manager source `trade07 / lgq_cta_RX03` 跟随 `virtual04 / cta_perp_rx03`，
倍率1，五因子各1份，14币/34组合，每组合100 USDT。启用前账户为空仓、无挂单；
新Exec使用独立namespace、Redis键及RocksDB，没有迁移旧持仓或历史。
执行模板 `binance_cta_perp_rx03_ctaker` 复制RX02当前 `lgq_cta_ctaker`，
五份实际运行参数逐项相同；买卖各最多10个挂单，10秒200单、每分钟400单。
Maker费率-0.00002、Taker 0.000175、理论TWAP 0.0004。
34个实时目标与Exec一致，账户position_ready、发布日志健康，Manager无待发布项。
证据：`artifacts/cta_perp_rx03_activation/`。
Exec07交易与认证账户查询固定使用 `172.31.35.228`，沿用RX03原RapidX白名单；
未新增EIP/ENI/路由。该环境trade_engine.toml加入Manager Kline交易IP排除清单。
4191网关新增带Manager鉴权的 `/exec_trade07/`、`config/`；对应loopback10047/18167。
信号页面继续使用 `/cta/binance-cta-perp-rx03/` 和loopback10197/19187。
信号路由持久化为 `/etc/nginx/snippets/cta_perp_rx03.conf`，由
`~/nginx_locations.txt` 的单条external映射生成；Exec07路由仍归Manager鉴权snippet。

此前观察部署记录：
2026-10-14 07:10 UTC 新增 `binance-cta-perp-rx03` 观察环境，14币/34组合、
单份100 USDT、发布关闭。Dashboard/Config分别监听loopback10197/19187，
已有4191 Nginx网关新增 `/cta/binance-cta-perp-rx03/`、`signals/`、`config/`；
保留RX01/RX02及旧RX03路径。独立Kafka因子publisher使用默认出口，
没有LTP凭证、Manager连接或执行账户绑定，无新 `local_ips`、EIP、ENI或路由变更。
原50个相关进程和55份配置哈希核对保持；07:26已完成预热，34/34组合实时就绪。
仓位发布始终关闭。publisher实测两条Kafka连接源地址均为 `172.31.35.228`。
网关修改前后配置保留在新环境 `run/`；证据：`artifacts/cta_perp_rx03_deployment/`。

2026-10-14 04:38 UTC 仅部署Exec06现货市价买入quoteOrderQty与精度修复，
exec-pre-trade最终PID448295，CPU0-5；交易绑定仍为 `172.31.35.228`。
认证账户查询重读live TOML并固定绑定该地址；未改local_ips、env.sh、ENI/EIP、路由或网关。
其余44个受保护进程与15个配置/环境哈希不变，Spread实盘发布继续。
证据：`artifacts/rapidx_cash_market_buy_fix/`。

2026-10-14 04:12 UTC 按操作者要求开启RX01 Spread实盘推送，先重建五因子
46组合最近一次100 USDT的完整绝对目标，signal PID176562、CPU0-5。
source IP、env.sh、交易TOML、ENI/EIP、路由、网页与网关不变，Exec未重启。
`binance_exec_trade06` 交易绑定仍为 `172.31.35.228`；92个目标逐项核对一致。
下方04:01关闭状态为当次部署历史。证据：`artifacts/cta_spread_rx01_live_enable/`。

2026-10-14 04:01 UTC 仅重新部署 `binance-cta-spread-rx01` 的signal目标累加修复，
signal PID46021，46/46组合就绪。该时刻发布仍关闭，04:12恢复见上文。
未改source IP、交易绑定、env.sh、ENI/EIP、路由、网页监听或网关路径；
`binance_exec_trade06` 继续使用原 `172.31.35.228`，Exec及其他发布器未重启。
已有累计目标和账户仓位未清理。证据见
`artifacts/cta_spread_rx01_absolute_target_deploy/`。

2026-10-13 13:42 UTC `binance_exec_trade06` 正式接管RX01现货/永续，使用已有
`local_ips=["172.31.35.228"]`；未新增EIP/ENI或修改路由。
Manager source06 别名 `lgq_cta_RX01`，跟随 `virtual03/cta_spread_rx01` 倍率1。
Viz/Config分别监听loopback10046/18166，通过4191鉴权网关 `/exec_trade06/`
和 `/exec_trade06/config/` 访问；lgq 已获配置管理权限。
Spread 发布已启用、46/46组合实时就绪，旧库存独立承接。下方预部署状态为历史。

2026-10-13 09:20 UTC Spread RX01清单更新为16币/46组合，publisher在CPU17
重新预热；仓位发布保持关闭，未变更独立Redis环境、网页监听、网关路径、
source IP、local_ips、ENI、EIP或路由。RX02 Perp和Exec配置保持。09:40 UTC
新清单46/46组合实时就绪。

09:39 UTC预部署RX01专用 `binance_exec_trade06`，采用RapidX执行后端；
凭据与旧RX01在远端内部核对一致，与RX02不同。复制旧RX01的
`trade_engine.toml local_ips=["172.31.35.228"]`，无新IP分配。运行包已校验安装，
所有Exec进程保持停止，Manager source/virtual尚未建立，未开始承接库存。
10046/18166为本环境保留端口，尚未启动监听。

2026-10-13 09:14 UTC 旧 special 因子发布器已停并归档部署文件，旧 RX02/RX03
均无运行进程。新 Perp 通过 virtual02/lgq_cta 组合、由 trade05 倍率1跟随；
Manager与Exec的绑定/目标一致、投递队列为空。Exec及新Perp/Spread未重启，
没有更改source IP、local_ips、ENI、EIP、路由或监听地址。下方旧publisher
保留记录为历史状态。

2026-10-13 08:57 UTC 操作者完成 RX02 切换，09:03 UTC 核验新 Perp 发布已启用。
旧 special 配置/页面服务已停，Nginx 已安装切换配置；新页面沿用
`/cta/binance-cta-perp-rx02/` 和 loopback19186/10196，旧页面路径跳转新入口。
执行仍由 `binance_exec_trade05` 使用既有 `.228` 地址完成；没有改变 source IP、
`local_ips`、EIP、ENI 或路由。旧共享因子 publisher 保留。

08:25 UTC 新 Perp publisher 已在 CPU18 完成预热（PID 4133794）。四进程在线，
发布保持关闭；本次只调整 CPU/预热超时，没有改变任何 source IP、EIP、ENI
或路由。公网 4191 的新状态页、配置页和 B/S 页均已验证 HTTP 200。

2026-10-13 07:52 UTC 新 RX02 配置页/观察页已启动，监听 loopback
19186/10196，4191 网关新增 `/cta/binance-cta-perp-rx02/`；旧 special 路径
及 19182/10192 保留。观察信号 enabled=false，不调用 Manager 发布目标。
Dashboard 直连既有 Binance Futures 公共 Klines，不新增公共 API 缓存端点。
没有新增独立 source IP、`local_ips`、EIP、ENI 或路由调整。

2026-10-13 07:35 UTC 新增 `binance-cta-perp-rx02` 预备目录，仅启动 Kafka
因子预热；仓位发布保持关闭。它不部署交易引擎、不复制 LTP 凭证、不申请独立
source IP，没有 `local_ips`、EIP、ENI 或路由变更。旧 RX02 与 trade05 原配置
保持不变；新页面 Nginx 候选文件仅验证、尚未安装。

2026-10-13 06:49 UTC 更新 Spread 只读 Dashboard，增加 signals 页面及现货
公共 K 线后台。Spot API 默认路由实测仍经 `ens41` / `172.31.35.228`，
未配置交易连接、独立 source IP、ENI、EIP 或新监听；10186/19174 与 4191
网关路径继续沿用。RX01 发布关闭，Kafka publisher、RX02 和 trade05 未重启。


2026-10-13 06:28 UTC 新增独立观察环境 `binance-cta-spread-rx01`，
发布关闭；因子进程读取 Kafka 的两条 TCP 连接现场源地址均为 `172.31.35.228`。
新配置/观察页仅监听 `127.0.0.1:19174` / `127.0.0.1:10186`，经现有 4191
网关的 `/cta/binance-cta-spread-rx01/` 访问，旧 RX01 入口跳转到新入口。
未新增交易连接、EIP、ENI 或路由；旧 RX01/RX02 的 env.sh 和 trade_engine.toml
哈希保持一致。旧 RX01 保留账户监控、持久化和 .228 配置，未迁移账户持仓。
RX02 及 trade05 未重启、未改配置。新环境独立使用 Spread universe/Redis 清单，
未写入 RX02 或 TLen 的共享因子计划。

2026-10-13 USD-M bookticker 增加双连接自动选优：启动仍使用现有 .90/.91 双路；
候选 source pool 仅为 `172.31.46.90` / `172.31.46.91`，远端取实时 DNS。
晋升后两条连接允许来自同一 source IP、不同远端；实际分配查看
`binance_bbo_selection` 状态日志，不再把固定 primary/secondary 当作永远不变的 socket。
不新增/重分配 EIP、私网 IP、ENI，不改路由、IRQ 或交易环境的 `local_ips`。
COIN-M 与 market 角色继续原连接策略；详见 `docs/binance_futures_latency.md`。

2026-10-13 04:04 UTC Binance futures 行情延迟观测发布：仅替换 spread_pbs、
BBO relay 二进制及启动脚本中的观测开关透传；env.sh、ENI、EIP、路由、
`local_ips` 与源 IP 分配未修改。三个进程继续使用既有环境；绑核见 core_allocation。

绑核登记见 `docs/core_allocation.md`。本文件只记公网/私网 IP 与策略环境的对应关系。

2026-10-13 03:09 UTC RX01 的 trade_engine、trade_signal、pre_trade 已通过
环境内脚本停止并核验退出，账户监控和数据/页面服务保留。环境及 source IP
配置保留，`172.31.35.228` 未释放；ENI、EIP、路由与 `local_ips` 均未修改。
只读核验挂单为 0，未执行仓位中性化交易。

2026-10-13 02:39 UTC RX02 图表 B/S 恢复仅更新历史导入脚本并重启 dashboard，继续使用本机 `127.0.0.1:10192` 和既有 4191 代理；source IP、`local_ips`、ENI、EIP 及路由均未变更。

不要把公网 IP 直接加到 Linux 网卡上。验证出口用：

```bash
curl --interface <private-ip> https://checkip.amazonaws.com
```

## 约定

`ens41`（主网卡，metric 100）上的 `172.31.35.228/20`–`.234/20` 对应 7 个公网 IPv4：

- `.228` / `13.115.227.29`：主 IP、默认出口、SSH/管理入口；**套利**固定 IP。
- `.229` / `52.193.90.33` 与 `.230` / `54.238.72.43`：运行中 `okex_exec_trade01` 使用；不同子账户的 `okex_mm_83777` 使用相同出口，BTC/ETH永续实盘已开启。旧 `okex_mm_alpha` 已移除，原共用的 `binance_mm_alpha` 已退役。
- `.231` / `52.69.78.134`：资金费率固定 IP。
- `.232` / `54.238.97.67` 与 `.233` / `54.64.165.84`：`gate_fr_arb02`。
- `.234` / `54.64.228.233`：Exec `trade02`、`trade03`、`trade04` 的第二个 source IP 配置。

`ens42`（第二块网卡，metric 200）上的 `172.31.46.90/20`–`.93/20` 已绑定。无 `trade_engine.toml` 引用，但现场行情/`ipc_bridge` 已有 socket。不要在未更新本表前改作交易 source IP。

## 主机

- SSH 别名：`jp-meta-elvpn`
- hostname：`ip-172-31-35-228`
- `ens41` MAC：`06:52:65:8f:d7:37`；DHCP 主地址 `.228`，其余为 secondary
- `ens42` MAC：`06:17:74:aa:b2:f9`

## ens41 映射

| 私网 IP | 公网 IP | 状态 | 当前用途 |
| --- | --- | --- | --- |
| `172.31.35.228` | `13.115.227.29` | 已使用 / 固定 | 套利；SSH/默认出口。`binance-cta-rx01`、`okex-intra-arb01`；RX01/03分别接Exec06/07，Exec02–04的首地址；新 `binance_exec_spread01` 为81857独立只读环境。旧trade08/RX02停止，IOTA尾仓未动；trade05已归档 |
| `172.31.35.229` | `52.193.90.33` | 已使用 | `okex_exec_trade01 local_ips[0]`；不同子账户 `okex_mm_83777`、`binance_exec_sbh11 local_ips[0]`、`binance_exec_sbh12 local_ips[0]` 共用 |
| `172.31.35.230` | `54.238.72.43` | 已使用 | `okex_exec_trade01 local_ips[1]`；不同子账户 `okex_mm_83777`、`binance_exec_sbh11 local_ips[1]`、`binance_exec_sbh12 local_ips[1]` 共用 |
| `172.31.35.231` | `52.69.78.134` | 已使用 / 固定 | 资金费率。`binance_fr_arb01`–`04`、`gate_fr_arb01`/`03`/`04`/`05`（01/03/04于11-12恢复含signal的全部服务，05继续停止）、`bitget_fr_arb01`/`02`/`03`；Bitget 01于11-12发布，02/03保持原版运行 |
| `172.31.35.232` | `54.238.97.67` | 已使用 | `gate_fr_arb02`（11-12恢复含signal的全部服务）、`bybit_fr_arb01` 和 `bybit_fr_arb02`（冷部署）的 `local_ips[0]` |
| `172.31.35.233` | `54.64.165.84` | 已使用 | `gate_fr_arb02`（11-12恢复含signal的全部服务）、`bybit_fr_arb01` 和 `bybit_fr_arb02`（冷部署）的 `local_ips[1]` |
| `172.31.35.234` | `54.64.228.233` | 已配置 | Exec `trade02`、`trade03`、`trade04` `local_ips[1]` |

## ens42 映射

| 私网 IP | 公网 IP | 状态 | 当前用途 |
| --- | --- | --- | --- |
| `172.31.46.90` | `52.69.209.108` | 已使用 | 现场 socket：`ipc_bridge`、各 `spread_pbs`、`spread_bbo_zmq_pub`（未写入 `trade_engine.toml`） |
| `172.31.46.91` | `54.199.82.56` | 已使用 | 少量 `spread_pbs` |
| `172.31.46.92` | `52.192.54.88` | 已使用 | `rclone mount` |
| `172.31.46.93` | `18.181.48.65` | 已使用 / 非交易 | CTA Manager 1 分钟 K 线 REST 缓存；少量 `ipc_bridge` socket |

`ens42` 没有策略 `local_ips` 引用；行情和 IPC 连接已使用这块网卡。
2026-12-24 新增 `~/tf_mkt`：`tf_mkt_bn`（CPU42）、`tf_mkt_cross`（CPU43），
主源 IP `172.31.46.92`，备源 IP `172.31.46.93`。同日下架下面的 `gate-bitget-futures-bbo`。
2026-12-28 `tf_mkt_cross` 同进程的 `tf_funding` 线程（CPU 0–5）使用 `TF_MKT_PRIMARY_IP` 连接 Bitget ticker，使用 `TF_MKT_SECONDARY_IP` 连接 Gate ticker 和公开合约接口。Binance 复用本机 derivatives IPC。沿用行情网卡和路由。
2026-12-25 新增 `~/mkt_us_sip`，进程 `mkt_us_sip`（CPU 0–5）：到 Alpaca 的一条连接，源 IP `172.31.46.92`；ZMQ PUB 监听 `127.0.0.1:6321`。

2026-12-24 08:09 UTC 新增 `~/paced_cdf/{binance-futures,okex-futures}` 成交采集（CPU44、45），
primary 绑定 `172.31.46.90`、secondary 绑定 `172.31.46.91`。
2026-10-09 03:04 UTC 新增 `~/spread_pbs/gate-bitget-futures-bbo`（CPU16）：
Gate 和 Bitget USDT 合约各两条 BBO 连接，primary 绑定 `172.31.46.90`、
secondary 绑定 `172.31.46.91`。现场 `ss` 核验共四条 TLS 连接均使用这两个源 IP，
`ip route get` 均经 ens42 / table 101。复用现有行情源地址，未新增 IP 或路由规则。
2026-10-05 部署 CTA Manager 分钟 K 线缓存：`[kline].local_ip = "172.31.46.93"`，
`public_ip = "18.181.48.65"`，请求 Binance USDⓈ-M `/fapi/v1/klines?interval=1m`。
通过 IMDSv2 与绑定私网地址的外部请求核验映射；检查全部 24 份现场
`trade_engine.toml` 后确认 `.93` 未用于下单。Manager 排除所有交易私网地址和
`ens41` 的 7 个交易公网地址；`0.0.0.0` 交易绑定按默认路由 `.228` 处理。
`.93` 保留给非交易请求；不要同时用作交易 source IP。此次未修改任何交易配置。

本机 `ip -br addr`（2026-08-16）：

```text
ens41  172.31.35.229/20 172.31.35.230/20 172.31.35.231/20
       172.31.35.232/20 172.31.35.233/20 172.31.35.234/20
       172.31.35.228/20 metric 100
ens42  172.31.46.91/20 172.31.46.92/20 172.31.46.93/20
       172.31.46.90/20 metric 200
```

## 当前 `trade_engine.toml local_ips`

2026-10-04 15:11 UTC 核验并重新发布 `gate_fr_arb03`（`322c482c`，Gate WS 保证金
恢复解锁）：两个交易连接仍绑定 `172.31.35.231`，部署前后 `trade_engine.toml`
校验一致。

2026-10-07 15:38 UTC 按 publish FR 流程重新发布 `binance_fr_arb03`（`d35f67ea`）：
两个交易连接的 `local_ips` 仍为 `172.31.35.231`，trade_engine / account_monitor
启动日志已核验该 source IP；部署前后 `trade_engine.toml` 和 `env.sh` 校验一致。

2026-10-14 22:46 UTC 重新发布并恢复 `binance_fr_arb04`：两个连接的
`trade_engine.toml local_ips` 仍为 `172.31.35.231, 172.31.35.231`；
环境根目录 `trade_engine.toml`、`env.sh` 与 `config/viz.toml` 部署前后 SHA-256
一致。共享 `delist_risk_server` 同步发布并恢复健康，未修改监听配置、源 IP、
EIP、ENI 或路由。精确发布清单与核验记录见
`artifacts/binance_fr_arb04_republish/20261014T2227Z/`。

2026-10-08 06:00 UTC 完成 `gate-intra-arb01`、`bitget-intra-arb01` 退役，
RocksDB 归档并逐文件校验后删除部署目录及 `local_ips` 配置；共享出口 `.228`
仍由其他环境使用。`bitget-gate-cross-arb01` 的 Bitget 凭据已独立写入其 `env.sh`，
与原 `bitget-intra-arb01` 相同，Gate 凭据保持一致；Cross 配置服务已重新加载，
交易栈仍停止，不依赖已删除的目录。

```text
binance-cta-rx01             172.31.35.228                  RapidX/LTP（仅账户监控与持久化保留）
binance-cta-spread-rx01      已退役                         全环境归档；旧10186/19174监听及网页入口移除
binance-cta-special-rx02     172.31.35.228                  已停止并归档，原配置保留
binance-cta-perp-rx02        默认出口 / 172.31.35.228       已下线，运行目录归档
binance-cta-perp-rx03        默认出口 / 172.31.35.228       全部旧因子/信号/页面进程停止；Exec07已清仓解绑，旧配置410
binance-cta-perp-rx01        默认出口 / 172.31.35.228       全部旧进程停止；Exec06永续仓位/挂单0，91旧绑定及virtual06跟随移除，旧配置410
cta-prep-binance-futures     默认出口 / 172.31.35.228       CPU17运行，Prep01四频段+Prep02三券池×5min/15min/1h共13张活动表；Config loopback19220，发布开启，分钟260/331、小时264/265项就绪
cta-factor-spread           默认出口 / 172.31.35.228       CPU18计算并发布Spread01/02各四频段，小时项分别109/109和130/130就绪
exec_volatility_binance      默认出口 / 172.31.35.228       共享Kafka执行Vol；CPU20，无私有交易请求或独立监听
binance-cta-perp-rx04        默认出口 / 172.31.35.228       全部旧因子/信号/页面进程停止；5min已清仓解绑，旧配置410
binance-cta-special-rx03     172.31.35.228                  RapidX/LTP（停盘，无运行进程）
okex-intra-arb01             172.31.35.228, 172.31.35.228
okex_mm_83777                172.31.35.229, 172.31.35.230   UID556411065144578537；BTC/ETH永续实盘开启，vol70分位、杠杆5、Tlen关闭
okex_exec_trade01            172.31.35.229, 172.31.35.230   LTOKEx656（UID577437828112804477），Spread01/02各四频段每表1份
binance_exec_spread01        172.31.35.228, 172.31.35.228   81857独立source，Spread01/02各四频段每表1份
okex-binance-cta-spread-rx01  两腿由独立Exec交易             旧signal/publisher/config停止，旧配置410；新Spread计算及发布开启
binance_fr_arb01             172.31.35.231, 172.31.35.231   ltp048_virtual，12-11启用 Binance PM FR 实盘
binance_fr_arb02             172.31.35.231, 172.31.35.231
binance_fr_arb03             172.31.35.231, 172.31.35.231
binance_fr_arb04             172.31.35.231, 172.31.35.231
gate_fr_arb01                172.31.35.231, 172.31.35.231
gate_fr_arb03                172.31.35.231, 172.31.35.231
gate_fr_arb04                172.31.35.231, 172.31.35.231   GateAM36_LTP；multi_currency，11-03交易运行，启动时可用约100万USDT
gate_fr_arb05                172.31.35.231, 172.31.35.231   GateAM40_LTP；multi_currency，11-02余额0；全部停止
bitget_fr_arb01              172.31.35.231, 172.31.35.231   新盘；20,000 USDT入金后21币正套建仓运行
bitget_fr_arb02              172.31.35.231, 172.31.35.231
bitget_fr_arb03              172.31.35.231, 172.31.35.231   全部服务停止，配置保留
gate_fr_arb02                172.31.35.232, 172.31.35.233
bybit_fr_arb01               172.31.35.232, 172.31.35.233   SG 迁入；与 gate_fr_arb02 共用
bybit_fr_arb02               172.31.35.232, 172.31.35.233   LTbybit528；冷部署
bitget-gate-cross-arb01      0.0.0.0, 0.0.0.0
binance_exec_trade01         0.0.0.0, 0.0.0.0
binance_exec_trade02         172.31.35.228, 172.31.35.234
binance_exec_trade03         172.31.35.228, 172.31.35.234
binance_exec_trade04         172.31.35.228, 172.31.35.234
binance_exec_trade05         172.31.35.228                  RX02 RapidX，全部停止并归档，Manager禁用且解除跟随；原配置保留
binance_exec_lgq_rx02_27      172.31.35.228                  RX02 独立实盘，Prep03 1min、5min、15min、1h 各 1 份，lgq_cta_ctaker，Viz/Config 经 /exec_trade27/
binance_exec_rx04_5m05       172.31.35.228                  RX04 5min已清仓至0，Manager账户和虚拟账户入口已移除；下单停止，监控/persist/Viz/Config保留
binance_exec_trade06         172.31.35.228                  RX01旧运行目录已归档，Manager入口及绑定移除；新账户binance_exec_rx01
binance_exec_trade07         172.31.35.228                  RX03旧运行目录已归档，Manager入口及绑定移除；新账户binance_exec_rx03
binance_exec_rx01            172.31.35.228                  Prep01四频段shares=1/grid，1h每规则50U；Exec与监控/persist/Viz/Config运行
binance_exec_rx03            172.31.35.228                  Prep02三券池×5min/15min/1h九策略shares=1/grid，1h每规则100U；1min已下架，Exec及监控/persist/Viz/Config运行
binance_exec_trade08         172.31.35.228, 172.31.35.228   旧环境继续停止，lgq_ltp_81857 Manager入口已移除；历史保留，新组合另走binance_exec_spread01
```

`0.0.0.0` 表示不绑独立 source IP，走默认出口（`.228`）。

## 已退役 intra RocksDB 归档

以下两份 intra RocksDB 数据归档及各自 `.sha256` 文件位于 JP `~/retired_data/`，
权限为 `600`；归档不含 `env.sh`、配置、凭据或程序。两份归档均已核对完整文件清单、
文件大小与逐文件 SHA-256，回收两个部署目录约释放 4.28 GB。

| 环境 | tar.gz 文件 | 压缩后字节数 | SHA-256 |
| --- | --- | ---: | --- |
| `gate-intra-arb01` | `gate-intra-arb01_rocksdb_20261008T055407Z.tar.gz` | 150730111 | `093066d7667078c3f04158254e353df996794a4e042ce6316d959f7dda1bca8f` |
| `bitget-intra-arb01` | `bitget-intra-arb01_rocksdb_20261008T055407Z.tar.gz` | 519207764 | `c5968d1ba61241ed6584a6ca4a69ac0c1d14ba75ba91f5248b676859a1e00b4d` |

## 现场 socket 快照（2026-08-16）

| 私网 IP | 已建立 socket 数 |
| --- | ---: |
| `172.31.35.228` | 78 |
| `172.31.35.229` | 203 |
| `172.31.35.230` | 10 |
| `172.31.35.231` | 195 |
| `172.31.35.232` | 5 |
| `172.31.35.233` | 5 |
| `172.31.35.234` | 0 |

## 使用规则

1. 改 `local_ips`、给环境分配新 EIP、或下线占用 IP 的环境后，立刻改本文件的日期、表格和引用列表。
2. `.228` 不要改作他用。
3. `ens42` 的四个地址在写入任何 `trade_engine.toml` 之前先占表；`.234` 已由 Exec 环境共用配置。
4. `.229/.230` 供运行中的 `okex_exec_trade01` 与不同子账户的 `okex_mm_83777` 共用；MM的BTC/ETH永续实盘已开启，两者UID分别为241049181320564736/556411065144578537。不得同时启动两套策略管理相同账户库存（原共用的 `binance_mm_alpha` 已下线退役）。

2026-10-10 06:42 UTC 有符号权重与 rx02 Kafka 仓位回放发布沿用现有本机服务和 Nginx
4191 网关，未更改 source IP、ENI、local_ips 或路由。rx02/rx03 均继续关闭真实交易。

2026-10-10 10:30 UTC 两个 special 环境改为独立因子策略，新增准备目录 `binance-exec-cta-special-rx02/rx03`，其 env.sh 引用原环境，trade_engine.toml 也引用原配置；执行进程没有启动。不分配额外 EIP 或 source IP，不改写 `.228`、ENI、local_ips、路由及既有 4191 Nginx 代理。真实交易关闭，零持仓/挂单，CPU 仍为 housekeeping 0-5。

2026-10-11 RX02 执行迁入独立 `binance_exec_trade05`，只有一个 source IP `.228`，沿用既有 RapidX 账户白名单。Manager 的 RapidX sym/info 是签名私有请求，绑定该 source 的 trade_engine.toml 首地址；`.93` 仍只供非交易行情请求，未加入 RapidX 请求。新 trade05 配置加入 Manager Kline 交易 IP 排除清单。RX03 停止，原配置和历史保留。没有新增 EIP、ENI 地址、策略路由或 CPU pin。

2026-10-11 05:46 UTC trade05 待执行量及权益修复只更新 exec-pre-trade、Viz 和 Manager 程序，未改动账户 source IP、ENI、EIP 或路由；RX02 执行继续使用 `.228`。

2026-10-11 07:07 UTC trade05 完成状态修复仅替换 exec-pre-trade/Viz，source IP 继续使用 `.228`，未变更 ENI、EIP 或路由。

2026-10-11 NAV 行情监控迁入独立 `fr_monitor`（只读 IPC/Viz/RocksDB，回环 18180），停用 `public-infra-monitor` 与常驻 BPF。未分配交易 source IP，未修改 ENI、EIP、trade_engine local_ips 或路由；NAV 中 RX02/RX03 退役数据由 `binance_exec_trade05`（别名 `lgq_cta`、既有 RapidX `.228`）替代。原交易目录及 RocksDB 保留。

## SG Bybit Exec 预部署

2026-10-23 10:49 UTC，`bybit_fr_arb01` 完成授权撤单、全账户市价清仓与还款后
重新启用实盘。重启前永续、挂单、借款均为0，仅保留约52.15 USDT不可交易零头。
新trade_engine PID1603071的3条外连及持续运行account_monitor PID1581248的4条外连
均使用 `172.31.7.124`；ENI/EIP/路由及 `local_ips` 不变。8进程在线，
开仓/UniMMR名单均为指定19币，反套/dump/pos_dump均为空。详见
`docs/delist_risk_server.md` 和SG `~/bybit_fr_arb01/run/reset_20261023/`。
下段保留首次切换验收记录。

2026-10-23 10:15 UTC，`bybit_fr_arb01` 已接替原 intra01 实盘交易。
新 trade_engine PID1580489 的3条外连、account_monitor PID1581248 的4条外连
均确认使用 `172.31.7.124`；`local_ips` 仍为重复的下单网卡地址，未改ENI/EIP/路由。
新 FR 8进程在线，原 intra 的4个交易/监控进程停止，Config/Viz/persist 保留历史。
原 intra 的 NAV 记录停用，新 FR 已启用；JP delist 可读取新环境的实时暴露快照。
19币正套、27币dump，参数参考Binance FR arb02；详细验收和现存告警/集中度限制
见 `docs/delist_risk_server.md`。新持久化使用独立本地RocksDB，旧6351同步源保留
原历史及身份，没有将旧订单重标为FR，也未分配新的同步端口。

2026-10-23，新增待切换 FR 环境 `bybit_fr_arb01`，凭据在 SG 本机从原 intra01
复制，`local_ips=["172.31.7.124", "172.31.7.124"]`。FR dashboard 的私有利率请求
和从 JP 经 SSH 调用的 `flatten_bybit_pm.py --symbols BTCUSDT --mode clear`
dry-run 均确认使用该下单源 IP；没有执行清仓、撤单、还款或新策略交易。
原 `bybit-intra-arb01` 保持运行，ENI/EIP、路由及隔离核分配不变。
新 Config/Viz/FR dashboard 仅绑定 `127.0.0.1:20041/20141/20151`；
SG 4191 的 `/fr/bybit_fr_arb01/` 全部只允许回环。
JP delist 原有 SG Redis SSH 隧道增加 `127.0.0.1:14191 -> SG 127.0.0.1:4191`，
JP 同名 FR 路由复用 delist 登录/授权门禁；快照只允许真实 JP 回环请求免登录读取。
SSH 仍经既有 `sg` 入口，未新分配源 IP；新 FR 的 NAV 记录保持停用。
详细准备状态与切换条件见 `docs/delist_risk_server.md`。

2026-10-21 01:04–01:15 UTC，`bybit-intra-arb01` 中性对齐后恢复全部进程，
`local_ips=["172.31.7.124", "172.31.7.124"]` 及 env.sh 哈希保持。
恢复共享 IPC 时同步重启共享 Bybit 行情链路和 `bybit_mm_alpha`；两账户的交易/监控
外连源 IP 均实测为 `172.31.7.124`，共享 spread 的 12 条行情连接均为
`172.31.10.217`。独立 Exec publisher PID 3818626 / CPU 6 未重启，其 14 条行情
连接同样使用 `172.31.10.217`。未分配新 IP，未改动 ENI/EIP、路由或监听端口。
intra arb02 仍停止；CPU 和恢复记录见 `core_allocation.md`，证据见 SG
`~/backups/bybit_intra_arb01_restore_20261021/socket_sources.json`。

2026-10-19 08:21–08:28 UTC，原 intra arb02 的预备Exec 02迁至
`/home/ubuntu/bybit_exec_trade01`（`bybit-01`），LGQ configure、follow virtual01。
新目录 `trade_engine.toml local_ips` 仍为 `["172.31.7.124", "172.31.7.124"]`，
沿用同一账户凭据和下单ENI公网出口 `47.131.162.78`；四条账户监控外连均核验为
`172.31.7.124`，未新增IP或修改ENI/EIP/路由。原20份非Manager配置哈希不变。
仅账户监控、persist、Viz、Config及Manager运行0–7；新Exec执行进程、旧Exec 02、
两套intra全停。公共规则继续使用行情ENI，未接RX02实时推送。
用户取消旧订单归档要求，旧数据留在原目录；08:22:01.653 UTC新快照包含6条现货净仓、
6条USDT永续及余额/借币审计依据，未增加现货下单范围。服务和CPU见`core_allocation.md`，
证据见独立Manager仓库 `artifacts/sg_exec01_20261019/`及`docs/sg_deployment.md`。

2026-10-19 08:02 UTC 复核：仅升级 SG CTA Manager，release
`20261019T080045Z`、checkout `6e422e1`，健康及LGQ鉴权入口通过。
当时 `bybit_exec_trade02`（别名 `bybit-02`）归LGQ配置管理；后续已迁至Exec 01，见上文。
账户监控4条外连源地址均为`172.31.7.124`，`local_ips`、env.sh及21份配置哈希一致，
没有新增源IP或调整ENI/EIP/路由。Exec交易进程、旧intra保持停止，未接RX02实时推送。
旧arb02约551 MiB数据仍保留原路径，后续用户明确不再要求归档，未做历史迁入；既有
`runtime-before.tar`不含订单数据。完整核验见独立Manager仓库
`artifacts/sg_manager_20261019/`及`docs/sg_deployment.md`。

2026-10-16 10:15 UTC 新增 `/home/ubuntu/bybit_exec_trade02`，lgq 管理、别名
`bybit-02`。`trade_engine.toml local_ips` 为 `["172.31.7.124", "172.31.7.124"]`，
沿用原 arb02 的下单 ENI / 公网出口 `47.131.162.78`，没有新增 IP 或更改路由。
账户监控全部外连已核验使用 `172.31.7.124`；trade_engine、exec-pre-trade、
trade_signal 保持停止，旧 Bybit intra01/02 也保持停止。Manager 公共规则缓存使用
行情 ENI，独立 namespace / Redis 前缀 / RocksDB，未搬迁旧 intra 持仓与历史。
服务与 CPU 清单见 `core_allocation.md`；证据见
`artifacts/sg_bybit02_exec_deploy/20261016T100107Z/validation.json`。

新 `cta-prep-binance-futures` / `cta-factor-spread` 无私有交易 API 或独立交易源 IP；
Prep 计算进程已启动预热，Spread 计算保持停止。统一配置服务在 Prep 目录监听 `127.0.0.1:19220`，Manager 发布目标为
`http://127.0.0.1:18201/api`；不更改 Exec 的现有 `local_ips`。
