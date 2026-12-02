# CQG WebAPI 交易与行情接入设计

最后更新：2026-12-02

CQG WebAPI 2.303 接入 crypto 执行栈，覆盖 CME、CBOT、NYMEX、COMEX 的单腿月合约交易，以及 L1、L2、历史 tick 和 K 线。交易使用现有 `trade_engine` 和 `exec-pre-trade`。协议与场所适配公共代码放在 `crates/cqg`。国内期货实现的参考范围是合约月、整数张、换月和休市语义。

### 当前可用入口

每个执行环境绑定一个 FCM 账户和一个挂牌所。四个可选的 `EXEC_VENUE` 是 `cme-futures`、`cbot-futures`、`nymex-futures` 和 `comex-futures`。订单使用原生 CQG WebAPI 的 Batch/taker、可成交限价 FAK 和单链撤单。交易引擎支持订单状态和历史订单查询。历史逐笔行情、历史 K 线和 CTA 预热在第 8 节列出设计，尚待实现。

| 组件 | 环境中的入口 | 数据来源 |
| --- | --- | --- |
| 行情 | `cqg_md --config config/cqg_md.toml` | 行情专用登录、挂牌所目录和明确月份的合约；配置样例见 [cqg_md.example.toml](../config/cqg_md.example.toml)。 |
| 交易和仓资 | `scripts/start_exec_trade_engine.sh`、`scripts/start_account_monitor.sh` | 同一账户及挂牌所的独立订单、持仓和资金订阅。 |
| 执行和归档 | `scripts/start_exec_pre_trade.sh`、`scripts/start_exec_persist_manager.sh` | 同命名空间的行情和账户 IPC、Manager 发布的合约规则与整数张目标。 |
| 观察 | `scripts/start_exec_viz_server.sh` | 配置与执行端一致的账户和挂牌所，读取 CQG 观察帧。 |

向已准备好的 `cqg_exec_<suffixNN>` 环境发布程序时，用 `scripts/publish-exec.sh` 的 `--venue` 指定挂牌所；`--check-only` 可先核对目标。发布清单包含 `cqg_md` 和安装为 `account_monitor` 的 CQG 仓资程序。行情配置和各进程凭据由环境提供。CQG 使用上表的组件入口，现有 Crypto 一键启动器依赖的 Config 服务尚未支持 CQG。接入真实账户还需核实第 11 节的权限和柜台验收项。

## 1. 协议与依赖

- 官方 proto 固定在 [crates/cqg/proto](../crates/cqg/proto/SOURCE.md)。`WebAPI/webapi_2.proto` 的 `PROTOCOL_VERSION_MAJOR/MINOR` 为 2/303。生产包 SHA-256 为 `5b65d54fa631d476d8b83863660061977e0235d74708359ea6327b89193153cb`，Demo 包为 `c9bbee4b4b364502803fd1336795fb1bd0fe2df56dcac8b2b81d9f56854190d8`。两包的 27 个 proto 已与本地逐字节核对，包的构建标识见 [version.txt](../crates/cqg/proto/version.txt)。下文的 `*_2.proto` 均指 vendored `WebAPI/` 下的文件。
- `crates/cqg/build.rs` 用 `prost`、`prost-build`、`prost-types` 0.14（锁文件已有 0.14.6）和 `protoc-bin-vendored` 3（已锁 3.2.0）。通过 `prost_build::Config::protoc_executable` 指定 vendored 编译器，以 `proto/` 和 vendored Google include 为 import 根，从 `WebAPI/webapi_2.proto` 编译完整依赖闭包，生成到 `OUT_DIR`。按 package 装配模块，跟踪所有输入的 `rerun-if-changed`。`google.protobuf.Timestamp` 使用 `prost_types::Timestamp`。同时检查 proto2 optional presence、默认值、required 字段的解码行为和未知枚举值。源码保留原样，项目实际消费的公开字段用描述符和样本验证。仓库根 crate 的 `prost = "0.13"` 继续服务其原有依赖。参考 [Cargo.toml](../Cargo.toml)、[Cargo.lock](../Cargo.lock)、[persist_manager/build.rs](../crates/persist_manager/build.rs)。
- WSS 选已有的 `tokio-tungstenite-v030`（0.30.0，`rustls-tls-native-roots`）。它已用于 `src/spread_pbs/adapter.rs` 的 `Message` 接口，二进制消息可沿用 `Bytes`，TLS 使用系统信任根。0.20.1 对应现有 native-tls 交易客户端，0.24.0 用于 Viz。CQG 使用 TLS 校验证书与主机名，并限定消息与帧大小。每条完整 WS binary message 解码一个 `ClientMsg` 或 `ServerMsg`，WebSocket 层负责分片重组。处理同一 `ServerMsg` 中同时出现的多个字段与 repeated 元素。Proto 封套见 `webapi_2.proto: ClientMsg, ServerMsg`。参考 [CQG Getting Started](https://help.cqg.com/apihelp/Documents/gettingstarted.htm)。

## 2. 进程、连接与路由

| 组件 | 职责 |
| --- | --- |
| `exec-pre-trade` | 读取 Manager 下发的 Redis 目标、合约规则、行情 IPC 与账户 IPC。持有订单意图、策略仓位、风控和算法。通过 `TradeEngHub` 的派单入口和 `query_eng_channel` 发起请求。 |
| `trade_engine --exchange cqg` | CQG 交易 WSS 的唯一所有者。先订阅 ORDERS，再处理该连接的报、改、撤和订单查询。将动作结果与订单、成交事实分别转给 pre_trade。 |
| CQG account monitor | 独立 WSS 订阅 POSITIONS 和 ACCOUNT_SUMMARY，用 `PmForwarder` 发布仓位、资金和快照状态。 |
| CQG 行情进程 | 按挂牌所接入 `spread_pbs`、`dat_pbs`、`depth_pub` 的行情链路。Exec 的 BBO 走该进程的 iceoryx2 IPC。历史读入口可独立运行。 |
| `persist_manager` 与 Exec Viz | 沿用 crypto 持久化订阅与 Exec 观察通道。Manager 读事实、发布规则和目标。 |

`exec-pre-trade` 通过 [二进制入口](../src/bin/exec_pre_trade.rs) 引用 [`pre_trade.rs`](../src/bin/pre_trade.rs)，使用 current-thread Tokio 和 [`runner.rs`](../src/pre_trade/runner.rs) 的有界 fast poll。 `trade_engine` 也有独立的 [current-thread 入口](../src/bin/trade_engine.rs)；连接、心跳、读写和解析在 `TradeEngine::run_with_shutdown` 的本地任务上运行。按现有 fast poll 选择忙轮询或空闲休眠。CPU 绑定沿用 crypto 两个入口现有的部署方式，本期不新增 `placement_audit` 等 CN 专有的线程放置审计。参考 [`TradeEngine::run_with_shutdown`](../crates/trade_engine/src/engine.rs)、[`runtime_flags.rs`](../src/pre_trade/runtime_flags.rs)。

### 交易请求路径

- **现状。** [`TradeEngHub` 的 `publish_prepared_order_request_for_venue`](../src/pre_trade/trade_eng_channel.rs) 按 venue 选 IPC slot。[`engine.rs`](../crates/trade_engine/src/engine.rs) 的 `exec_trade_request_allowed`、`exec_query_request_allowed` 和请求路由分流后台。[`TradeRequestMsg / PreparedTradeRequest`](../crates/trade_engine/src/trade_request.rs) 带内部 client ID。[`Dispatcher::dispatch(OrderRequestEvent)`](../crates/trade_engine/src/dispatcher.rs) 是 HTTP 签名请求路径，[`OrderRequestEvent`](../crates/trade_engine/src/order_event.rs) 含 endpoint、method、params、req_id 和计数属性。原生 WSS 由 engine 路由给 [`ws_client.rs`](../crates/trade_engine/src/ws_client.rs)。[`ExecBackend`](../crates/runtime_common/src/execution_backend.rs) 当前只有 `Native` 和 `Ltp`。
- **扩展。** 四个挂牌所映射同一个 `Exchange::Cqg` 路由，`ExecBackend::Native` 选择 CQG 的原生 WSS，`Ltp` 拒绝 CQG。增加 `cqg_ws.rs`、`cqg_precheck.rs`、`cqg_query.rs` 和 CQG 的 `TradeRequestType/QueryRequestType`，复用现有 request/response 封套、router、内部联系 ID、发送诊断和策略分派。保留 `OrderRequestEvent.req_id/counts_toward_order_limit` 对应的事件语义与日志字段，在 WS 分支携带类型化 CQG 动作，直接生成 protobuf。HTTP `Dispatcher::dispatch` 的签名、IP 权重及 REST 降级不适用于 CQG。配置绑定账户、所辖挂牌所、请求类型和权限。启动走 CQG 的只读 precheck 与订单快照核对。现有针对特定交易所的批撤和杠杆初始化跳过 CQG。参考 [`trade_type_mapping.rs`](../crates/trade_engine/src/trade_type_mapping.rs)、[`query_type_mapping.rs`](../crates/trade_engine/src/query_type_mapping.rs)、[`trade_response_handle.rs`](../crates/trade_engine/src/trade_response_handle.rs)。
- 单账户只有一个 CQG 交易写入者。首批按现有 `EXEC_VENUE` 配置一个挂牌所，四个挂牌所都可选。同一 FCM 账户需要同时执行多个挂牌所时，扩展 [`exec_market::runtime_venues`](../crates/runtime_common/src/exec_market.rs) 的显式多市场归属，在同一执行环境共用交易连接、资金预留和账户事实，各挂牌所仍分别建表。避免以不同 env 并行写同一账户。是否首批就开多挂牌所由用户决定。

### 连接归属与回报

`order_2.proto: OrderRequest`（第 1085 行附近）要求先做 `TradeSubscription`。`ModifyOrder.order_id/orig_cl_order_id`（第 1218/1228 行附近）和 `CancelOrder.order_id/orig_cl_order_id` 要用**同一连接**订单订阅里的最近已接受值。WSS 登录后，`trade_engine` 在该连接订阅 ORDERS，完成快照，再发报改撤。改单 ACK 切换活动订单 ID。换连接时重订，重新建立原始 cl ID、链 ID 与活动 ID 的映射。`OrderStatusRequest` 的查询结果可用作定论，实际发送改撤时仍取得该连接订阅的当前活动身份。account monitor 的仓位快照无需提供改撤 ID。参考 `trade_routing_2.proto: TradeSubscription.SUBSCRIPTION_SCOPE_ORDERS, TradeSnapshotCompletion`。

现有 Gate 的 [`GateAccountEventParser / DirectAccountEventSink`](../src/bin/gate_account_monitor.rs) 由私有 user stream 提供订单和成交，经 `PmForwarder` 送进 [`MonitorChannel::dispatch_lifecycle_order_update_generic / dispatch_trade_update_generic`](../src/pre_trade/monitor_channel.rs)。CQG 改由 `trade_engine` 从原连接解码并发布规范化 `OrderUpdate/TradeUpdate` 与 recovery 标记。使用现有 `account_pubs/<source>_pm` 和 BasicAccountEvent 封套。订单源用 `cqg_orders`，仓资源用 `cqg`，都校验同一账户绑定。MonitorChannel 为 CQG 分别订阅这两个来源。两个服务都使用禁用安全覆盖的 [`PmForwarder::new_non_overflowing_bounded`](../crates/account_monitor_common/src/pm_forwarder.rs)，发送队列满时向发布方返回失败。严禁两个连接把同一成交当作两份实时事实。`trade_resp` 只表达请求接收、确定拒绝、额度延期或结果未知。不能把动作响应再当一条成交。账户及订单快照、增量、历史查询按同一事实去重规则合并。IPC 丢失或代次切换撤销相应源的就绪，完整追平后恢复。

每个执行环境建议 **三条独立 Logon 的 WSS**，分别用于交易、仓资、实时行情。历史一般使用获配额度的第四条或离线专用登录。额度有限时，可让历史与行情共享数据侧连接，按实际预算调度；也可在 CQG/FCM 确认后，用 Join 分离三条连接。Join 属于同一服务端 session，共享 session 配额，token 支持范围、同 IP、注销影响和并发上限需要实测。若只能开更少连接，保持订单订阅与下单同连接，先评审仓资订阅同交易连接转发的备选。完整行情继续由行情进程发布。不能用多连或轮换登录规避账户和 IP 限额。依据 `api_limit_2.proto: ApiLimit.API_LIMIT_CONNECTION_RATE/API_LIMIT_CONCURRENT_SUBSESSIONS/API_LIMIT_CONNECTIONS_PER_IP`、`user_session_2.proto: Logon.session_settings, RestoreOrJoinSession`。

## 3. 会话生命周期与额度

| 阶段 | 协议与处理 |
| --- | --- |
| 登录 | WSS 握手后首条且唯一子消息为 `ClientMsg.logon`。发送 `Logon.protocol_version_major=2`、`protocol_version_minor=303`、`client_version` 和下述认证字段，显式 `drop_concurrent_session=false`。收到 `LogonResult.result_code=SUCCESS` 后才发业务请求。核对服务端主版本和最低已验收 minor，记录 `server_time`、`base_time` 和 `inactivity_timeout`。协议不匹配、登录失败、密码过期、需要额外认证或账号冲突，记录类型、退出交运维处理。重定向只接受事先确认的 CQG WSS 主机。依据 `webapi_2.proto: ClientMsg.logon`、`user_session_2.proto: Logon, LogonResult`。 |
| Restore / Join | `Logon.session_settings` 分别授予断线恢复与并行加入。获准启用时，`ClientMsg.restore_or_join_session` 独占新连接首条消息，填 `RestoreOrJoinSession.session_token, client_app_id, private_label, protocol_version_major/minor`。token 仅保留在内存，默认独立登录的交易连接无需启用。CQG 文档要求同 IP，恢复或加入后重建订阅，使用 `RestoreOrJoinSessionResult.base_time`。`UNKNOWN_SESSION` 走新的 Logon；`ACCESS_DENIED/INVALID_PARAMS` 报错并核查授权和配置。处理旧连接上的 `LoggedOff.REASSIGNED` 以及 `ConcurrentConnectionJoin.is_same_app_type` 通知。交易连接需要重建时由 trade_engine 输出 `restart_required` 并退出，由 supervisor 重启并完整登录和对账，首版无需跨进程传 token。依据 `user_session_2.proto: Logon.SessionSetting, RestoreOrJoinSession, RestoreOrJoinSessionResult, ConcurrentConnectionJoin, LoggedOff`。 |
| 心跳与时间 | 对 `ServerMsg.ping` 优先发送应用层 `ClientMsg.pong`，原样回送 `token, ping_utc_time`，填写本端 `pong_utc_time`。主动 Ping 用 token 关联 Pong，超时以单调时钟判断。WS control Ping/Pong 由传输层单独处理。普通 `*_time` 按 `base_time + ms`，`*_utc_timestamp` 用 Unix seconds/nanos 转微秒，标注 date-only 的字段只使用其日期含义。每条记录分开保留本机接收微秒和原生时间，缺失的行情时间标为未知。按 `inactivity_timeout` 的用户活动语义处理会话到期。依据 `user_session_2.proto: Ping, Pong, LogonResult.base_time/inactivity_timeout`、`trading_session_2.proto: SessionTimeRange.trade_date`。 |
| 退出与被踢 | 正常停机停止产生新指令，有界排空已到达的订单事实、记录未决动作并发 `ClientMsg.logoff`，等待 `LoggedOff` 或截止。Logoff 与 close 都不能当撤单证明。强制下线看 `LoggedOff.logoff_reason/forced_logoff_reason/redirect_url`，`ServerMsg.user_messages` 按 `UserMessage.message_type/source` 处理。遇传输断开、已登录会话被踢、可靠回报损坏或控制响应超时且需要重建，输出 `restart_required` 并用退出码 75，由外部 supervisor 重启。订阅级 `DISCONNECTED` 先按柜台约定等待自动恢复，涉及合约的事实标过期，超时无法恢复才退出。单订单未定结果走第 6 节查询。本地证据发布失败为锁定故障，退出码 1，优先于自动恢复退出码。依据 `user_session_2.proto: Logoff, LoggedOff, UserMessage`、`trade_routing_2.proto: TradeSubscriptionStatus.StatusCode`、`market_data_2.proto: MarketDataSubscriptionStatus.StatusCode`。 |

拟使用进程环境变量 `CQG_USERNAME`、`CQG_PASSWORD`、`CQG_CLIENT_APP_ID`、`CQG_PRIVATE_LABEL`，一次性口令若经批准使用 `CQG_ONE_TIME_PASSWORD`。OAuth/SSO 若获准，`CQG_ACCESS_TOKEN` 与用户名、密码、OTP 互斥。Partner token、多步骤认证与 FCM 账户额外登录按开通条件独立评审。部署环境分别注入 trade_engine、account monitor、行情和 History 的权限与凭据，WSS 地址单独配置。认证字段、session token 以及含凭据的原始报文不进入日志、IPC 或 RocksDB。依据 `user_session_2.proto: Logon.user_name/password/one_time_password/access_token/partner_token/private_label/client_app_id`，及 `trading_account_2.proto: Account.account_connection_status`。时间与恢复参见 [CQG Logon](https://help.cqg.com/apihelp/Documents/logon.htm)、[CQG FAQ](https://help.cqg.com/apihelp/Documents/frequentlyaskedquestions.htm#time_conversion)。

### 以 CQG 实际额度为准

登录后查询并订阅 `InformationRequest.api_limit_request`。读取 `InformationReport.api_limit_report` 返回的 `ApiLimitReport.limit_entries`。每项使用 `ApiLimitEntry.limit/status_code/value/period_sec`。 `FAILURE` 用 proto 默认值，`NOT_FOUND` 表示该项未受限。默认注释列出每 10 秒 1,000 个 ClientMsg、每 session/10 秒 300 个订单请求、每账户/每 session/秒 10 个订单请求、200 个行情订阅和 10 个并发历史处理。运营值按报告及权限核对。依据 `webapi_2.proto: ClientMsg, InformationRequest.api_limit_request, InformationReport.api_limit_report`，`api_limit_2.proto: ApiLimitEntry, ApiLimitEntryStatusCode`，`order_2.proto: OrderRequest`，`market_data_2.proto: MarketDataSubscription`，`historical_2.proto: TimeBarRequest, TimeAndSalesRequest`。

`trade_engine` 按 CQG 报告维护 session、账户、请求类的发送窗口及 processing / 订阅槽位。一个 `ClientMsg` 可以装多条请求，同时扣 envelope 与实际子请求额度。应用层 Pong 优先保活。订单动作中，撤单优先于新单、改单，并为对账查询保留实际预算。用单调时钟、窗口到期和可用槽位算出最早可发时间。临到发送重新验证目标代次、合约状态和报价，已过时意图结束为未发送。

现有 [`OrderRateLimiter`](../src/pre_trade/open_order_rate_limiter.rs) 的 `check_limit/next_available_at_us` 和按策略退避可复用通知与调度形态。其固定 10 秒/60 秒窗口及共用开单上限不叠加在 CQG 上。 [`OkexQueryRateLimiter`](../crates/trade_engine/src/okex_query_rate_limiter.rs) 与 [`BitgetQueryRateLimiter`](../crates/trade_engine/src/bitget_query_rate_limiter.rs) 的 `should_block/record` 提供按请求占用窗口的模板，使用 CQG 的实际 period、scope 和额度。只在真正提交给 socket 时记发送。额度耗尽返回同一内部请求 ID、明确 `未发送` 和 `retry_at`，让被延后合约重新排程。若整个 session 配额暂满，所有需要该额度的动作分别延后，回报、查询的其他配额、目标和账本照常处理。明确拒单仅结束该请求。合约动作延期仅采用实际额度返回的 429 和 `retry_at`。发送边界无法确认时走第 6 节对账。依据 `api_limit_2.proto: ApiLimit.API_LIMIT_CLIENT_MESSAGES_RATE/API_LIMIT_ORDER_REQUESTS_RATE/API_LIMIT_ORDER_REQUESTS_ACCOUNT_RATE/API_LIMIT_ORDER_STATUS_REQUESTS_RATE`、`order_2.proto: OrderRequestReject`。退避语义参考 [`ctp/algo.rs` 的 `on_rejected`](../crates/cn_futures/src/ctp/algo.rs) 与提交 `c6b776af`。

## 4. TradingVenue、合约和定点规则

### venue 与穷举分支

| 编码 | 身份 |
| --- | --- |
| 0–15，已占用 | Binance Margin/Futures、OKX Margin/Futures、Bybit Margin/Futures、Bitget Margin/Futures、Gate Margin/Futures、Aster Margin/Futures、Hyperliquid Margin/Futures、Binance Coin Futures、Bitget Coin Futures，依 enum 顺序。 |
| 64–69，已占用 | 64 CFFEX、65 SHFE、66 INE、67 DCE、68 CZCE、69 GFEX。 |
| 80–83，已确认 | 80 `CmeFutures` / `cme-futures`，81 `CbotFutures` / `cbot-futures`，82 `NymexFutures` / `nymex-futures`，83 `ComexFutures` / `comex-futures`。 |

[`TradingVenue`](../crates/symbol_utils/src/symbol_util.rs) 的显式映射按以下规则更新。 `trade_engine_exchange()` 四所都返回 `cqg`。 `data_pub_slug()` 分别返回挂牌所 slug；`market_data_pub_slug()` 保留原接口，CQG 四所各自发布。 `exchange_name()` 采用各所 `*_futures` 形式供相应消费者使用。 `as_str()`、`from_u8/to_u8`、`describe_u8`、`TryFrom<u8>` 和 serde/CLI 做四所往返。 `venue_type()` 为 `futures`；`is_futures()` 和完成接入后的 `supports_pre_trade_stack()` 为真；`is_domestic()`、`is_spot()`、`is_inverse_futures()` 为假。 `market_data_venue_for_symbol` 对 CQG 保留传入的 venue。 `domestic_venues!()` 仍只覆盖 64–69。新增 [`Exchange::Cqg`](../crates/symbol_utils/src/exchange.rs) 仅作为连接路由，分别补 `as_str/from_str/from_u8`、配置和 [`ExecBackend::resolve/supports_exchange/account_stream_slug`](../crates/runtime_common/src/execution_backend.rs)。

| 现有穷举或封闭分发 | CQG 处理 |
| --- | --- |
| [`trade_eng_channel.rs`](../src/pre_trade/trade_eng_channel.rs) 的 `TradeEngExchangeSlot::from_venue/parse/as_str`、槽容器；[`engine.rs`](../crates/trade_engine/src/engine.rs) 与 [`query_eng_channel.rs`](../src/pre_trade/query_eng_channel.rs) 的 exchange / request 分类 | 四 venue 路由到 CQG slot；派单、查询、响应仍检查挂牌所与账户。 |
| [`quote_plan::common::Venue`](../crates/quote_plan/src/common.rs) 双向 `From`、`is_futures_venue/venue_qty_is_contracts`；[`venue_min_qty_table::provider_for_venue`](../crates/signal_common/src/venue_min_qty_table.rs)、[`MinQtyTable`](../crates/signal_common/src/min_qty_table.rs) 及 [旧规则表](../src/common/min_qty_table.rs) | 增加四所的合约量与定价分支。规则提供者读 Manager 缓存。通用交易所 REST provider 对 CQG 明确不适用。 |
| [`MonitorChannel`](../src/pre_trade/monitor_channel.rs) 的 `exchange_from_venue`、订单构造和数量、资金、风险、仓位分支；[`symbol_mapper`](../src/pre_trade/symbol_mapper.rs)、[`ExecVenue`](../src/bin/pre_trade.rs)、[`exec_market`](../crates/runtime_common/src/exec_market.rs) 与 [`order_query_builder`](../src/strategy/order_query_builder.rs) | 增加合约映射、整数张的下单构造和净仓路径。审查默认返回 Binance、USDT、1 倍乘数、未知 scope 或 `unreachable!` 的分支。 |
| [`mkt_pub/cfg.rs`](../src/mkt_pub/cfg.rs) 两处 venue 分派、[`sub_msg.rs`](../src/mkt_pub/sub_msg.rs)、[`connection/factory.rs`](../src/connection/factory.rs)、[`mkt_manager.rs`](../src/connection/mkt_manager.rs)、[`spread_pbs/app.rs`](../src/spread_pbs/app.rs) 和 [`depth_pub/general.rs`](../src/depth_pub/general.rs) | CQG 从自己的 protobuf adapter 进入公共发布器。各入口按 venue 标识注册，JSON 交易所订阅分支显式分流。 |
| [`trade_signal/rate_fetcher.rs`](../crates/trade_signal/src/rate_fetcher.rs) 与 symbol/funding 路由、[`delist_schedule.rs`](../src/common/delist_schedule.rs)、[`trade_flow_feature_pub/app.rs`](../src/factor_pub/trade_flow_feature_pub/app.rs) 的 venue delay match、[`trade_error_code.rs`](../crates/order_common/src/trade_error_code.rs) 的错误分类 | CQG 无 crypto funding、借贷和 REST delist provider，相关模式显式不适用。通用行情消费者明确给定 CQG 语义，不能默默继承默认。拒单按原生 code/detail 处理，不套其他交易所错误号。 |
| [`trade_signal/common.rs::venue_pair_for_exchange`](../crates/trade_signal/src/common.rs)、[`rate_fetcher.rs`](../crates/trade_signal/src/rate_fetcher.rs) 的 exchange 枚举、[`symbol_list.rs`](../crates/trade_signal/src/symbol_list.rs) | 拒绝把 CQG 路由映射为一组现货/永续币对。调用端需传播不支持，而不是构造占位币对或 funding。 |
| [`batch_exec_config.rs`](../src/pre_trade/batch_exec_config.rs)、[`chase_exec_config.rs`](../src/pre_trade/chase_exec_config.rs) 的场所/杠杆配置分派、[`leverage_guard.rs`](../src/pre_trade/leverage_guard.rs)、[`ltp_init_leverage.rs`](../crates/trade_engine/src/ltp_init_leverage.rs)、[`ltp_ws.rs`](../crates/trade_engine/src/ltp_ws.rs) | 库存、目标和配置接纳 CQG，跳过 crypto 杠杆设置。RapidX 保持明确拒绝 CQG。 |
| 场所专用的 [Binance spread](../src/spread_pbs/binance.rs)、[OKX spread](../src/spread_pbs/okex.rs)、[RapidX spread](../src/spread_pbs/rapidx.rs) 与 [`depth_pub::general::spawn_snapshot_ws`](../src/depth_pub/general.rs) | 这些匹配只处理各自原生 wire。CQG 由行情入口显式交给 protobuf adapter，再走公共发布和深度订阅。 |
| [`viz_server/src/subscribers.rs`](../crates/viz_server/src/subscribers.rs)、[`persist_manager/src/parquet.rs`](../crates/persist_manager/src/parquet.rs) 及 [`bbo_spread.rs`](../crates/persist_manager/src/bbo_spread.rs)、Manager 的市场配置 | 扩展只读 venue 识别、BBO 服务映射、导出 venue 字符串和可读合约。每处按角色识别或明确拒绝。 |

实现评审以两种 enum 的 workspace 编译清点所有无 wildcard 的 match，包含宏展开的 arm。国内 `Venue::from_trading_venue` 已拒绝非国内码，保持原边界。参考 [`persist_common/cn_futures.rs`](../crates/persist_common/src/cn_futures.rs)。另用四个 venue 的路由表测试覆盖有 wildcard、字符串名单和默认回退的分支。重点核对 `domestic_venues!()` 的全部调用点，确保 CQG 走各自的显式分支。编译只做静态检查，CTP/Yida 目录的业务代码不改动。

### 稳定合约与规则

**现状。** [`exec_market::runtime_symbol/target_symbol/validate_symbol`](../crates/runtime_common/src/exec_market.rs) 面向币对。[`symbol_util::normalize_symbol_for_internal/min_qty_symbol_key`](../crates/symbol_utils/src/symbol_util.rs) 会做币对式大小写及分隔符规整。[`PriceTable::init/mark_price`](../src/pre_trade/price_table.rs) 使用 Binance 数据初始化，按 symbol 查，过滤非正价。[`ManagerMarketRulesReloader::connect/reload` 与 `ManagerMarketRulesSnapshot::into_tables`](../src/pre_trade/manager_market_rules.rs) 限定既有交易所。规则目前是十进制字符串，经 `positive_decimal` 装入 `MinQtyEntry` 和乘数表。 [`runner.rs`](../src/pre_trade/runner.rs) 的启动快照和定价更新也按现有场所分支处理。

**扩展。** Manager 面向策略使用 `CME:<CQG 完整月合约符号>` 这样的市场键。进 Redis 的目标先验证挂牌所与合约身份，内部拆为 `(TradingVenue, 稳定月合约 symbol)`，规则、仓位、报价、订单、成交和账本统一使用该元组。已由 venue 隔离的 Redis 表只存 symbol 部分。原样保留经目录验证的合约拼写；通用数字/USDT 尾缀、现货资产识别和 crypto 规整不介入。[`MktChannel::get_quote`](../crates/trade_signal/src/mkt_channel.rs) 已按 venue 和 symbol 查询，补 CQG 键规则。CQG 估值用该 venue 的有效 BBO mid 或明确的可用事实标记，并保持时点；接入 `PriceTable` 和 `MonitorChannel` 的 venue 查询，跳过 Binance 初始化与正价缺失判断。

Manager 仍是规则快照唯一发布者，按原有 `market_rules` key 每 60 秒发布完整版本，沿用 venue 和 backend 来源校验。扩充同一规则契约以表达报价币种、整数张数步长、确切价格尺度、分段 tick、金额乘数、挂牌/到期状态及单量规则。热加载原子替换完整表。更新后的快照标记无效或漏掉合约时，保留最后目标，停止该合约开新单。交易和行情各连接订阅自己所用的 CQG 原生元数据，以取得本会话 ID/尺度并校验规则一致性；这不会成为第二个 Manager 规则发布源。依赖字段缺失或尺度世代不一致时局部暂停定价。历史数据请求使用所属连接的尺度和具体月合约。

- 协议身份以 `交易所:规范交割合约` 中的具体合约为准。发送 `InformationRequest.symbol_resolution_request`，用 `InformationReport.id/status_code/is_report_complete` 收齐 `SymbolResolutionReport.contract_metadata/deleted`。校验 `ContractMetadata.contract_symbol`、`dialect_contract_symbol`、`exchange_id` 和已确认的交易所映射。用 `metadata_2.proto: ExchangeMetadataRequest/Report, ExchangeMetadata.exchange_id/abbreviation/name` 验证挂牌所。 `ContractMetadata.mic` 可能是多个市场共用的 segment，如 GLBX，不能单独决定 venue。trade_engine、account monitor、行情和 History 分别解析各自会话的 `contract_id`；重建时重新解析。IPC 与持久化只用稳定键。同一会话只维护一份字段订阅与转换缓存。CQG 订阅承担本会话必需的 ID 与价格尺度绑定，Manager 继续负责目标与证据。首批使用已挂牌合约。`instrument_definition_2.proto: InstrumentDefinitionRequest.instrument_definition` 用于定义用户合约，例如 flex option。订单或持仓中出现陌生 ID 时，先汇入同一 `ServerMsg` 中 `OrderStatus.contract_metadata` 与 `PositionStatus.contract_metadata`，必要时用 `ContractMetadataRequest.contract_id` 查询后重放受影响事实。依据 `webapi_2.proto: InformationRequest.symbol_resolution_request/contract_metadata_request`，`metadata_2.proto: SymbolResolutionRequest.symbol/resolution_dialect_id, SymbolResolutionReport, ContractMetadata.contract_id/contract_symbol/dialect_contract_symbol/deleted`，`order_2.proto: OrderStatus.contract_metadata`，`trade_routing_2.proto: PositionStatus.contract_metadata`。
- 订阅使用中的 `ContractMetadata` 变更，按合约原子切换价格和数量规则。字段包括 `correct_price_scale`、`tick_size`、`tick_value`、`tick_sizes_by_price`、`trade_size_increment`、`currency`、`contract_size_in_units`、`contract_size_unit`、`quoted_in`。合约张数、交割单位和金额乘数是三个概念。名义估值需用经验证的报价和交割单位换算；对线性单腿期货可用相应档的 `tick_value / tick_size` 交叉核对每价格单位的货币价值。缺单位或不一致时显示未知估值，依赖该估值的动作按合约暂停。依据 `metadata_2.proto: ContractMetadata, TickSizeByPrice.tick_size/tick_value/boundary_price`。
`SymbolResolutionRequest.symbol` 的根符号、`?0` 和近月别名可用于行情观察。实盘目标始终展开为可交易月合约，展期由目标生产者明确推送旧月零仓与新月目标。已有活单与归因按旧月保留。目录用 `ContractMetadata.first_notice_date/last_trading_date2/expiration_date/expiration_utc_timestamp/is_most_active` 和 `SymbolResolutionReport.deleted` 区分可交易期、交割风险和别名变化。交易时段按 `ContractMetadata.session_info_id` 查询 `SessionInformationRequest`、`SessionTimeRangeRequest` 和 `TradingDayTimeRangeRequest`，会话时间用于行情与风控，目标跨交易日继续有效。研究使用独立的主力选择与连续序列。`cme_roll_metadata` 按 [Cargo.toml](../Cargo.toml) 固定 rev，[cme_features_1min_hfq.rs](../src/bin/cme_features_1min_hfq.rs) 用 `read_daily` 和 `dominant.csv` 检查因果换月与覆盖；CQG 的 `TimeBarParameters.continuation_parameters`、`ContinuationParameters.continuation_type/equalize` 和 `TimeBar.continuation_segments` 是另一种数据口径。上线前验证 CQG 符号、原生月份和研究合约的映射，连续价只用于分析。参考 [instrument_snapshots.md](instrument_snapshots.md) 的元数据来源和时间覆盖处理。

### 阶段 5a 的 Manager 规则缓存

仍用 venue scope 内的 Redis 字符串键 `<env>:<venue>:market_rules`。JSON 外层字段与现有 Manager 缓存一致，CQG 使用 `venue` 的挂牌所 slug、`execution_backend: "native"`、缺省或 null 的 `portfolio_id`、单调递增的 `fetched_at_us` 和完整的 `symbols` 对象。示例使用一个 CME 合约，金额和格点字段为示意值。

```json
{
  "venue": "cme-futures",
  "execution_backend": "native",
  "fetched_at_us": 1795600000000000,
  "symbols": {
    "EPZ26": {
      "status": "trading",
      "expires_at_us": 1797615000000000,
      "trade_size_increment": 1,
      "max_order_qty": 25,
      "quote_currency": "USD",
      "amount_multiplier": "50",
      "correct_price_scale": "0.25",
      "tick_size": "0.25",
      "tick_value": "12.5",
      "tick_sizes_by_price": [],
      "price_band": {
        "lower": "6000",
        "upper": "7200",
        "valid_until_us": 1795603600000000
      }
    }
  }
}
```

- `symbols` 的键是 Manager 已据 CQG 合约目录核验的原生月合约 symbol，大小写和分隔符原样传输。`status` 接受 `trading`、`inactive`、`expired`，到达 `expires_at_us` 后停止报单。
- `trade_size_increment`、`max_order_qty` 是正整数张。上限须是步长的整数倍，且不超过 2⁵³。`quote_currency` 是三位大写币种。每单位价格的每张金额用 `amount_multiplier` 表达。
- `correct_price_scale`、`tick_size`、`tick_value`、`amount_multiplier` 使用可无损还原为 CQG double 表示的十进制字符串，支持负价和分数 tick。非空 `tick_sizes_by_price` 逐档提供 `boundary_price`、`tick_size`、`tick_value`，边界口径沿用 CQG。默认及各分段的 `tick_value / tick_size` 均须等于金额乘数。
- `price_band` 来自 Manager 已确认的挂牌所价格上下限，按 CQG 原生价格尺度填写十进制字符串和 UTC 微秒有效期。上下界可处于 tick 之间，但须能无损投影到原生价格尺度。没有有效价格带时，规则仍可用于识别目标合约，该合约暂缓报单。
- 校验外层身份后，消费者原子替换整张表。有效空表和缺行都会撤销相应旧规则。无法解析或校验的单行从新表移除，其他合约各自使用新规则。Redis 读取失败、外层不合法或时间倒退时保留最后成功应用的快照。规则有效性只约束报单，撤单沿用实时动作与活动链检查。

### 整数张与价格格点

**现状。** [`Order` / `OrderQuantizedValue`](../crates/order_common/src/lib.rs) 同时保存 `f64` 和有整数 count、十进制 tick 的定量字段。[`quote_plan::common::QuantizedValue`](../crates/quote_plan/src/common.rs) 与 [`order_align::align_final_order_qty`](../crates/quote_plan/src/order_align.rs) 提供现有量化边界。[`MonitorChannel::order_qty_to_base_checked`](../src/pre_trade/monitor_channel.rs) 对 Gate/OKX 通过规则表把 contracts 转为 base qty。[`BasicPositionMsg` / `OkexOrderMsg`](../crates/mkt_parsers/src/msg/basic_account_msg.rs) 已有仓位消息及 contracts 口径示例。Gate 的 Decimal 数量说明现有合约场所未必只接受整数。CQG 采用同一分层思路，并显式选择整数张语义。

**扩展。** CQG 的目标、策略归因、仓位、成交量与发送量以张为统一单位。兼容公共 `f64` 字段时，限制数量到可精确表示的整数范围，并校验每次加减、分配和投影。派单过 `OrderQuantizedValue`，基数为张，按 `trade_size_increment` 做整除检查；最后的 WSS 编码器重验并生成 `Order.qty`。内部按权重分配的现有分支须改为 CQG 整张确定性分配，零头归 `__unallocated__`。数量转换口径为一张对应一策略单位，金额乘数独立进入 notional 函数。CQG 的 trade update、uniform order 与公开成交都保留张数，跳过 `PersistChannel` 对其它场所的 base 量归一化。参考 [`persist_channel::normalize_symbol_and_qty`](../src/pre_trade/persist_channel.rs) 和 [`ExecPositionLedger`](../src/pre_trade/exec_position_ledger.rs)。

`common/decimal.proto: Decimal.significand/exponent` 的值为 `significand × 10^exponent`。外围字段缺失与显式零各自保留。已挂牌的首批 Exec 只交易能无损投影到整数张的产品，行情和历史可保留完整 Decimal。依据 `order_2.proto: Order.qty, Trade.qty`、`metadata_2.proto: ContractMetadata.trade_size_increment`、`trade_routing_2.proto: OpenPosition.qty`、`market_data_2.proto: Quote.volume`。

订单和 DOM 使用原生 `sint64` 格点及有理数尺度。冷路径把元数据 double 转成可往返十进制，结合产品规则核对 tick、分段边界与尺度能精确表示。用 checked `i128` 完成乘除。入场价必须能整除 `correct_price_scale`，并符合价格区间对应的 tick。通用 BBO 与算法 `f64` 候选只作定价输入：按合约尺度唯一恢复原格点，并保留误差界和方向；边界不唯一或规则代次不一致时不发单。正负价格分别按买卖和风险方向取档。编码层不使用 `f64` 除法再四舍五入。 `Trade.price_correct` 可能比 `scaled_price × scale` 更精细，事实记录保留两种原始值，估值使用经核验的金钱单位和精度。依据 `metadata_2.proto: ContractMetadata.correct_price_scale/display_price_scale/tick_sizes_by_price/expect_off_tick_prices`、`order_2.proto: Order.scaled_limit_price, Trade.scaled_price/price_correct`、`market_data_2.proto: RealTimeMarketData.correct_price_scale`。

现有 [`Quote::is_valid`](../crates/quote_plan/src/common.rs)、[`PriceTable::mark_price`](../src/pre_trade/price_table.rs) 和风险/成交代码存在 `price > 0` 与 `qty × price` 假设。CQG 采用有 presence 的有效报价、价差方向与合约可用范围，明确区分负价、零价和未知。名义金额、PnL、预算与算法水位分别调用按产品验证的乘数函数。现有 `align_order_with_table` 用 `min_notional / price` 推最小量，CQG 路径改用整数张和经验证的每张金额。风险用最坏情形金额，不能用负价直接冲减总预算。参考 [`align_order_with_table`](../crates/quote_plan/src/order_align.rs)。未完成负价、零价和分数 tick 验证的产品保留事实与持仓观察，受影响动作局部延后。

## 5. account monitor、账户快照与资金

`cqg_account_monitor` 为配置的 CQG 账户独立 Logon，仓资消息经 `PmForwarder` 发布到 `account_pubs/cqg_pm`（含 IPC namespace）。订单与成交事实继续由交易连接发布到 `account_pubs/cqg_orders_pm`。两个连接没有共同序号，仓资消息不能作为订单或成交事实重复记账。 [监控入口](../src/bin/cqg_account_monitor.rs) · [PmForwarder](../crates/account_monitor_common/src/pm_forwarder.rs)

### 会话与快照

- 与 trade_engine 共用 CQG 配置、WSS、账户绑定、应用层心跳和发送额度。使用 `IPC_NAMESPACE`、`EXEC_VENUE`、`CQG_WSS_URL`、`CQG_ACCOUNT_ID`、`CQG_EXCHANGE_ID`、`CQG_EXCHANGE_ABBREVIATION` 和第 3 节的认证变量。可用 `--core` 或 `ACCOUNT_MONITOR_CORE` 绑定 CPU。 [CQG 配置](../crates/cqg/src/config.rs)
- 从 `AccountsReport` 的 brokerage / sales series 层级中唯一匹配正数 `account_id`。允许 view-only。缺失、重复、未授权或须另行登录的账户绑定失败。账户级订阅 3 只包含 `POSITIONS=2` 和 `ACCOUNT_SUMMARY=4`，显式使用 `confirmed_positions_only=false`。仓位范围为配置挂牌所的单腿挂牌期货，挂牌所 ID 和缩写由 `ExchangeMetadataReport` 核实。资金范围为整个绑定账户。
- 各 scope 在订阅成功且收到各自的 `TradeSnapshotCompletion` 后才发布完整状态。同一帧先处理元数据和数据行，再处理完成标记。完成前到达的实时更新在对应 scope 的快照行之后按到达顺序应用。命中其他订阅的消息不进入账本，命中本订阅却属于其他账户则视为流故障。
- `PositionStatus.open_positions` 在每个合约下按 `OpenPosition.id` 合并，`qty=0` 删除，`is_short` 决定符号。更新省略 `qty` 时沿用该明细已知数量。首次可见明细的数量仍未知时，仓位无法提交。已配对的 `purchase_and_sales_groups` 不计入净仓。陌生 `contract_id` 先查本连接的内联元数据，再发送有额度和时限的 `ContractMetadataRequest`。存在尚未识别的合约时，仓位 scope 保持失效或等待初始快照，资金 scope 可以独立发布。
- 新连接从柜台快照重建，状态只在内存中。订阅级 `DISCONNECTED` 撤销两个 scope 的有效性并保留合并基线，等待服务端自动恢复。与阶段 2 的 B6 一致，处理 `SUCCESS` 同帧的更新后，以保留的 completion 发布替换快照，后续恢复更新继续按增量合并。服务端只对每个 scope 发一次 completion。传输中断、心跳或恢复超时会发布失效并以 `restart_required`（75）退出。IPC 发布失败会终止发布，尝试发出两个失效标记，以故障码 1 退出。

### IPC 契约

`CqgAccountMsg` 使用现有 12 字节 `BasicAccountEventMsg` 头，事件号 `4022`，外层账户 scope 为 `Unknown=0`，payload 为 UTF-8 JSON。每条含 `account_id`、发布器 `epoch`、两 scope 共用且由 1 递增的 `sequence`、本机观察 UTC 微秒 `observed_us`，以及 `scope` 和 `update.kind`。合并行中的旧字段沿用原值，本机观察时间对应整条消息。 [消息编解码](../crates/mkt_parsers/src/msg/cqg_account_msg.rs)

| `scope` | `update.kind` | 消费语义 |
| --- | --- | --- |
| `positions` | `snapshot_begin`、`snapshot_row`、`snapshot_complete` | Begin 携带 `venue`（如 `CmeFutures`）。在同一账户、epoch、连续序号上缓冲各行，到 complete 后原子替换该挂牌所的仓位。行的 `contract` 为稳定 `ContractKey`（如 `CME:EPZ26`），`net_contracts` 为有符号 JSON 整数，按 i64 解码。 |
| `positions` | `delta` | 按合约键替换为新的净张数。显式零为该合约已确认平仓。 |
| `account_summary` | `snapshot`、`delta` | `summary` 是该账户最新的完整合并结果。空快照是 `summary: null`。`delta` 携带更新后的整行，消费者整体替换。 |
| `account_summary` | `deleted` | 删除当前资金行并撤销资金可用性。之后收到的新行重新累积。 |
| 两个 scope | `invalidated` | 对应 scope 的旧值只可作为最后已知观察，未完成的快照作废。 |

`snapshot_complete.missing_is_zero=true` 表示缺行的范围内合约确认零仓。此标志要求账户启用 `cleared_by_statements`，且账户无 omnibus、分组、managed、care 或外部账户路由能力。其他账户缺行表示未知，包括成功但柜台没有返回持仓行的空快照。显式零仓行仍可使用。消费者须在新 epoch、共享序号跳号或发布器离线后撤销旧就绪，分别等收到有效的替换快照。IPC 序号仅证明本地发布序列，柜台两个业务流仍按各自事实与切面核对。晚接入时若 history 缺快照起点，该 scope 仍未知。

`AccountSummaryParameters.requested_fields` 为 `[4,6,7,8,9,15,40]`，分别是 `currency`、`total_margin`、`position_margin`、`purchasing_power`、`ote`、`current_balance`、`cash_reserve`。原币种为 `summary.currency`，缺失币种时金额不可用于预算。金额按原字段号存入 `summary.fields`，每项 `state` 是 `value`、`cleared` 或 `failed`。缺失字段表示未知。增量省略字段时保留其当前状态，同一帧字段同时出现在两种清单时以 `failed_fields` 为准，之后仅收到 `cleared_fields` 即恢复为已清空。币种切换或清除时丢弃旧币种金额，仅采用本次字段。CQG proto 目前预期 USD，实际返回的非 USD 币种仍按原样发布。

阶段 3 的资金统一使用 4022 原生事件。当前字段和现有 `BasicAccountRiskMsg` 的 USD 权益、初始/维持保证金、开仓额度及强平比率之间缺少已验证的等价定义。后续投影仅适用于定义和币种都已验收的字段。阶段 5a 的 `MonitorChannel` 保留原币种及字段状态，并提供 `Unknown`、`Stale`、`Verified` 三态净仓查询。持仓替换只提供账户基线及对账证据。与策略归因合计不一致时，阶段 5b 在对应合约拒绝扩大风险的动作。

## 6. trade_engine 请求、订单状态和查询

### 请求与身份

| 动作 | 协议字段和本地语义 |
| --- | --- |
| 新单 | `order_2.proto: OrderRequest.request_id/new_order/is_automated, NewOrder.order, Order.account_id/contract_id/cl_order_id/when_utc_timestamp/order_type/duration/side/scaled_limit_price/qty/exec_instructions`。会话先完成订单订阅。trade_engine 发正整数张，按 `order_side_2.proto: OrderSide` BUY/SELL 设方向。限价 `LMT` 用格点，taker 默认对手价 `DURATION_FAK`，chase 默认 `DURATION_DAY`。`OrderEntitlementRequest`、`OrderEntitlementReport`、`OrderEntitlement.order_type/duration/exec_instruction/is_synthetic/algo_strategy_required` 用来核对可用组合。普通新单不期待 `OrderRequestAck`。 |
| 改单 | `order_2.proto: OrderRequest.modify_order, ModifyOrder.order_id/account_id/orig_cl_order_id/cl_order_id/when_utc_timestamp/scaled_limit_price/qty`。仅填变动项；`qty` 是整单新总量，含已成交量，chase 初期只改价格。要使用此连接订单订阅中最新已接受的 `OrderStatus.order_id` 和 `Order.cl_order_id`。收到 `ACK_MODIFY` 后换活动订单 ID、活动 cl ID 与规则，同时保持原链与累计成交。首批 chase 先用撤单重挂，原生改单在 Demo 验收后启用。 |
| 撤单 | `order_2.proto: OrderRequest.cancel_order, CancelOrder.order_id/account_id/orig_cl_order_id/cl_order_id/when_utc_timestamp`。每个操作单独关联。以链上的 `ACK_CANCEL`、`CANCELLED` 或其他可证的终态处理剩余预留；取消拒绝保留原订单事实，必要时查询。 |
| 批量撤单 | `order_2.proto: OrderRequest.cancel_all_orders, CancelAllOrders.when_utc_timestamp/cl_order_id/account_order_filters, AccountOrderFilter.account_id/mine/suspended/side/contract_id/current_day_only`。只为经批准的运维入口设计，必须显式约束账户、`mine=true` 和合约，启用前验证 `mine` 的 trader 范围是否还包含其他客户端订单。`OrderRequestAck.request_id` 只确认开始处理，逐条订单仍以订单流定论。启动、展期、退出不自动发批撤。 |

CQG 新单的 `cl_order_id` 由账户与部署命名空间派生的前缀和 pre_trade 的正 `client_order_id:i64` 确定。订单流可反解属于本部署的 ID 并恢复高位策略路由。撤单 ID 使用同一前缀，结合原订单链、撤单请求的 client ID 及其原始创建微秒派生。重复提交同一个请求时 ID 保持稳定，独立撤单重试使用新的请求身份。所有 ID 均不超过 64 字节。CQG 的 pre_trade 生产者需要在同一账户和部署命名空间内对新单 ID 保持跨进程唯一。未知结果通过查询恢复。依据 `order_2.proto: Order.cl_order_id, CancelOrder.cl_order_id`。

单连接 `request_id` 只关联 `OrderRequestReject` 或适用的 `OrderRequestAck`。内部 `client_order_id` 和原生字符串独立保存。持有最近及历史 `order_id`、原始 cl ID、请求 cl ID。 `Order.cl_order_id` 可能是已接受撤单的 cl ID。通过 `TransactionStatus.cl_order_id/orig_cl_order_id` 回查原链。依据 `order_2.proto: OrderStatus.order_id/chain_order_id/exec_order_id/account_id, TransactionStatus.cl_order_id/orig_cl_order_id/trans_id, OrderRequestReject.request_id, OrderRequestAck.request_id`。

公共 [`TimeInForce`](../crates/order_common/src/lib.rs) 目前只有 GTC、IOC、FOK、GTX。新增 DAY 的独立编码并检查所有枚举消费方，保留已有编码。CQG 的 `DURATION_FAK` 投影为 IOC，`DURATION_DAY` 为 DAY。`EXEC_INSTRUCTION_POSTONLY` 在 CQG 可和时效分别表达，显式保留此标识。避免把日单存成跨日有效的 GTC。依据 `order_2.proto: Order.Duration, Order.ExecInstruction, Order.duration/exec_instructions`。

### 状态映射

`order_2.proto: OrderStatus.status` 和 `TransactionStatus.status` 的枚举实际定义在 `order_statuses_2.proto` 的 `shared_1.OrderStatus.Status` 与 `shared_1.TransactionStatus.Status`。表中的公共状态采用 [`order_common::OrderStatus`](../crates/order_common/src/lib.rs) 和 [`persist_common::UniformOrderRef`](../crates/persist_common/src/unified_order.rs)。生命周期 `amount_update=0`，实际增量来自成交事实。公共状态 `New/PartiallyFilled/Filled/Canceled/Expired` 在 uniform 中分别为 1/2/3/4/5。与国内持久化一致，原始新单拒绝投影为 `Expired`，在扩展和 trader log 保留拒绝原因、阶段和错误码。运行中的 `OrderExecutionStatus` 另保留 Commit、Create、Rejected、Cancelled 和 Filled。部分成交用累计事实和当前余量单独表示。参考 [`OrderExecutionStatus`](../crates/order_common/src/lib.rs) 和 [`uniform_order_helper.rs`](../src/strategy/uniform_order_helper.rs) 的 `status.to_u8()`。未知状态保持最后已知事实并触发局部查询。快照与增量用 `trans_id` 在订单链内排序归并，事件时间用于观察与日志，不能用跨订单 timestamp 删除事实。

| `OrderStatus.Status` | uniform lifecycle 与 Exec 行为 |
| --- | --- |
| `IN_TRANSIT` (1) | 首报 `New`，仍为在途预留，等待确认。 |
| `REJECTED` (2) | 确认为原单拒绝时 `Expired`，释放该单未成预留。 |
| `WORKING` (3) | `fill_qty=0` 为 `New`，有已核实累计成交为 `PartiallyFilled`；缺明细仍查询。 |
| `EXPIRED` (4) | `Expired`，保留已成交部分，结清后按剩余目标继续。 |
| `IN_CANCEL` (5) | 保留此前 `New/PartiallyFilled`，撤单在途。 |
| `IN_MODIFY` (6) | 保留此前 `New/PartiallyFilled`，原工作单及保守预留仍有效。 |
| `CANCELLED` (7) | `Canceled`，含 FAK 部分成交后的余量撤销，收到全部应有成交后释放。 |
| `FILLED` (8) | `Filled`，核对有效 `fill_qty` 与逐笔事实，差额仍预留并查询。 |
| `SUSPENDED` (9) | 原生停放，保持最后已知状态和潜在敞口，观察或查询。 |
| `DISCONNECTED` (10) | 保持最后已知状态，标记该订单不确定，等待订单事实或异步查证。 |
| `ACTIVEAT` (11) | 原生等待激活，保留潜在敞口并查询。 |
| `APPROVE_REQUIRED` (12) | 交叉单观察，保留原状态及实际敞口，不生成审批指令。 |
| `APPROVED_BY_EXCHANGE` (13) | 交叉单观察，审批本身无成交。 |
| `APPROVE_REJECTED` (14) | 交叉单观察，确认最终拒绝才写 `Expired`。 |
| `MATCHED` (15) | 交叉单观察，实际成交齐全且链完全执行时可投影 `Filled`。 |
| `PARTIALLY_MATCHED` (16) | 交叉单观察，已核实部分投影 `PartiallyFilled`，等待其余事实。 |
| `TRADE_BROKEN` (17) | 交叉单观察，按关联的成交撤销事实冲正，重新核对有效状态。 |
| `MANAGED` (18) | 托管单观察，将潜在敞口保留并局部查证实际执行单。 |

| `TransactionStatus.Status` | uniform lifecycle 与 Exec 行为 |
| --- | --- |
| `IN_TRANSIT` (1) | 按链记 `New` 在途。 |
| `REJECTED` (2) | 原单拒绝，按 `Expired` 处理。 |
| `ACK_PLACE` (3) | 确认报单，`New` 或已知 `PartiallyFilled`。 |
| `EXPIRED` (4) | `Expired`，核对已成交事实及剩余量。 |
| `IN_CANCEL` (5) | 保留工作态并标记撤单在途。 |
| `ACK_CANCEL` (6) | 撤单确认，`Canceled`，与同链成交合并。 |
| `REJECT_CANCEL` (7) | 撤单动作被拒，保留原单状态和预留；按需查询该单活动链。 |
| `IN_MODIFY` (8) | 保留工作态和保守余量，标记改单在途。 |
| `ACK_MODIFY` (9) | 切换活动 ID 与已接受参数，按剩余事实保留工作态或应用同链终态。 |
| `REJECT_MODIFY` (10) | 保留上一次已接受参数与状态；针对该次改单操作结束或查证。 |
| `FILL` (11) | 应用唯一 `Trade` 记录，按已成交和剩余投影 `PartiallyFilled/Filled`，保留同链真正终态。 |
| `SUSPEND` (12) | 记录原生停放状态，保留潜在敞口。 |
| `FILL_CORRECT` (13) | 用 `ref_trans_id` 冲回旧事实和归因，追加更正，重新核对数量、价格、费用和状态。 |
| `FILL_CANCEL` (14) | 用 `ref_trans_id` 撤销对应原成交和归因，重新核对。 |
| `FILL_BUST` (15) | 用 `ref_trans_id` 冲销对应原成交和归因，重新核对是否重开剩余订单。 |
| `ACTIVEAT` (16) | 记录安排激活，保留敞口，不当作已工作。 |
| `DISCONNECT` (17) | 沿用事实状态，订单转未确认并查询。 |
| `SYNTHETIC_ACTIVATED` (18) | 观察合成订单进入执行系统，关联实际子单。 |
| `UPDATE` (19) | 合并可用状态或属性，不产生虚构成交。 |
| `SYNTHETIC_FAILED` (20) | 观察并查明各腿敞口，不因失败删除已知成交。 |
| `SYNTHETIC_OVERFILL` (21) | 观察超额腿，核实所属合约事实后局部对账。 |
| `SYNTHETIC_HANG` (22) | 观察悬挂量与未决订单。 |
| `APPROVING` (23) | 交叉单待对手批准，观察。 |
| `APPROVE_REQUESTED` (24) | 交叉单待客户端批准，观察。 |
| `APPROVED_BY_EXCHANGE` (25) | 交叉单审批观察，无成交。 |
| `REJECTED_BY_USER` (26) | 交叉单拒绝观察，按链有效终态投影。 |
| `MATCHED` (27) | 归并交叉单实际成交，待链证据再投影终态。 |
| `TRADE_BROKEN` (28) | 交叉单冲正，获取完整交易事实。 |
| `TRADE_AMENDED` (29) | 交叉单更正，获取完整交易事实。 |
| `FILLS_ALLOCATION` (30) | 观察账户分配变动，核对有管辖权的成交和仓位，避免父子单重复。 |
| `ACCESS_REMOVED` (31) | 标记该账户订单可见性丢失，保留已存证据，相关合约对账。 |
| `ACCESS_RESTORED` (32) | 重新获取订单历史，按身份去重并校验账户净仓后继续。 |

`OrderStatus.fill_qty` 和 `remaining_qty` 用于有效成交数量与剩余量对账，`remaining_qty` 可能因 bust 不等于委托量减累计。`fill_cnt` 记录成交事件数，可包含已冲正或更正的事件。迟到的 `FILL` 即使随终态一同送达，也要先记成交；事件不能让已知终态因旧回报倒退，柜台明确的更正或重开户除外。订单范围内未实现的交叉、托管、合成及分配事件若带账户事实，按可校验的实际单腿事实入证据；不能拆清时暂停关联市场做对账。使用 `TradeSubscription.include_algo_strategy_child_orders` 的场景须处理父子填报重复，首版默认不订该额外数据。依据 `order_2.proto: OrderStatus.fill_qty/fill_cnt/remaining_qty/transaction_statuses, TransactionStatus.trades/strategy_leg_fills/ref_trans_id, Trade`，`trade_routing_2.proto: TradeSubscription.include_algo_strategy_child_orders/include_cross_orders`。

### 成交事实与身份投影

普通成交去重键为 `(环境, account_id, Trade.trade_id)`。协议保证 trade ID 在账户内唯一。事务用 `(account_id, chain_order_id, trans_id)` 去重，用 `ref_trans_id` 找到被更正的成交。先归并快照、实时和查询的事实，再送进现有策略幂等入口。部分成交按 `Trade.qty/side/scaled_price/price_correct/trade_utc_timestamp` 入账。事件时间分别用 `OrderStatus.status_utc_timestamp` 和 `TransactionStatus.trans_utc_timestamp`。不能用累计数量差凭空造一笔成交。更正、取消和 bust 写已有二进制扩展中的引用事实；uniform 按原归因反向冲回、再入替代量，新增且无归属的张数放 `__unallocated__`。读端理解修订，避免重复成交量。依据 `order_2.proto: TransactionStatus.trans_id/ref_trans_id/trades, Trade, OrderStatus` 及 [现有 trade update 幂等规则](trade_update_idempotency.md)。

[`Order::set_exchange_order_id`](../crates/order_common/src/lib.rs) 只接受稳定的 `i64`，重复报另一个 ID 会保留原值。CQG 回报用稳定的 `(环境, account_id, chain_order_id)` 生成带域的正 63 位公共关联值并检查冲突。原始字符串独立保留，改单后的 `order_id` 只进入 trade_engine 会话内活动映射及证据扩展。pre_trade 的 client ID 由派单侧持有，与原始 cl ID 一对一。外部订单按账户和准确的链身份归入 observed，不抢占策略 ID。依据 `order_2.proto: OrderStatus.order_id/chain_order_id/exec_order_id/account_id, Order.cl_order_id, TransactionStatus.orig_cl_order_id/cl_order_id`。

### 未确认订单的定论

**现状。** [`order_query_builder::build_order_query_request`](../src/strategy/order_query_builder.rs) 构造业务查询。 [`ws_client.rs` 的 `QueryInflightMeta/track_inflight_query`](../crates/trade_engine/src/ws_client.rs) 将服务端请求关联至 `client_query_id`，再经 [`publish_query_response`](../crates/trade_engine/src/query_response_handle.rs) 和 [`query_eng_channel` 的策略/孤儿分派](../src/pre_trade/query_eng_channel.rs) 返回。 [`response_reconcile.rs`](../src/pre_trade/response_reconcile.rs) 将动作/查询回包转成订单更新。 [`OrphanOrderTracker::record_order_query_not_found`](../src/strategy/orphan_order_common.rs) 只对 Commit、无累计成交、无柜台 ID 的 Exec 单使用多次未找到与至少 15 秒的 grace。CQG 增加一类有完整覆盖证据的查询定论，复用原有 response 封套和策略回调，有关该次查询的 `InformationReport.id` 映射到原 `client_query_id`。

| 证据 | 定论与后续动作 |
| --- | --- |
| 本地明确未发送，或 `OrderRequestReject.request_id` 明确拒绝了该次动作 | 结束该次动作。新单可释放预留并按退避重算；撤改拒绝保持原工作态和成交事实。额度延期走同一请求结果，保留目标。 |
| 已知任一 `order_id` | 用 `InformationRequest.order_status_request` 发 `OrderStatusRequest.order_id/account_id`，取含完整事务的 `OrderStatusReport.order_status`。吸收 fill 与改单链，明确原动作已接受/拒绝、订单是否仍工作。已确认有效的原单按实际剩余预留。改撤动作只有确认已无旧动作在途后才可用该连接订阅里的最新 ID 重试。 |
| 只有 `cl_order_id`，或已知承诺单需校验完整链 | 等发送超时和采用的最小传播 grace 后，获取一次新会话未过滤的 ORDERS 完整快照，并用 `TradeSnapshotCompletion` 核对范围。随后取得同账户、包含发送时刻对应的 FCM 营业日及跨界两侧的 `HistoricalOrdersRequest`。须成功、完整、未截断，两个 `*_limit_reached` 均未置位，有权限看见该链类型的在途、工作和终态。检查 `Order.cl_order_id`、历史 `TransactionStatus.cl_order_id/orig_cl_order_id` 和已知 ID。任一路找到则归并后定论。 |
| 完整快照与完整历史皆没有该新单 cl ID | 对从未见已受理或成交证据的新单，在已验收的传播窗口与账户权限下，采用带覆盖记录的 `not_received` 规则。记录快照会话、完成时刻、营业日范围和源账户，释放该单的预留。按最新目标重新评估，若仍需报单使用新 cl ID。曾见受理/成交或正在查撤改时，双空结果不能抹除原单事实。 |
| 没有完整覆盖、权限不符、报告失败，或已知单身份冲突 | 到下一预算时重新查询，默认从 1 秒起，退避上限 5 分钟。查询单轮到期结束，转换为明确的合约对账故障并告警，立即发起标准对账任务或交由值守补证。旧订单风险预留继续计入该合约，其他合约照常。该动作已结束等待自动回包，由对账任务产出事实定论。恢复覆盖后必须应用上述存在/缺失规则，退出故障并重算 standing target。历史已经过保留窗时，改用 FCM 订单审计或明确的人工定论。 |

`OrderStatusRequest` 只接受柜台 `order_id` 与账户，缺失报告不能单独释放。新会话完整快照可使用独立、获准的只读对账连接，避免为单笔订单重建正常交易连接。也可由生产交易连接自身真正发生重建后提供。CQG 需要确认等价的同会话完整重订方案及权限。如果新连接额度暂缺，等待调度或由运维补证，只涉及对应合约。 `HistoricalOrdersRequest.from_date` 默认最多回溯 30 天。报告截断、清算日跨界或市场权限有歧义时，不能应用缺失定论。依据 `order_2.proto: OrderStatusRequest, OrderStatusReport`、`webapi_2.proto: InformationReport.id/is_report_complete/status_code`、`trade_routing_2.proto: TradeSubscription.skip_orders_snapshot, TradeSnapshotCompletion, HistoricalOrdersRequest, HistoricalOrdersReport.order_status_limit_reached/transaction_status_limit_reached`。

残余风险是两份报告可能同时漏掉尚在网关队列的订单、超迟延成交、权限外或归档的链。Demo 用同账户做两组证据对照，授权后才允许发送受控 Demo 委托。第一组在 socket 写之前阻断请求，应满足双空且释放。第二组让服务端受理、成交或跨营业日后丢回包，应在至少一份报告找到。测定最小传播 grace、报表新鲜度及路由最迟可见边界。也需模拟旧单在缺失定论后迟到的情况：先记实际成交、恢复风险预留并重新核对该合约，撤掉可能重叠的替代工作单。上线前确认允许用双空作定论的产品、账户和发送窗口。参考 [`order_reconcile.rs`](../src/strategy/order_reconcile.rs) 的 unknown/cancel-rejected 触发机制。

## 7. pre_trade 的目标、策略与动作门控

### Manager 目标和账本

**现状。** crypto Manager 按策略和 venue Redis scope 发布 `batch_exec:<strategy>` 或 `chase_exec:<strategy>`，并维护 `*:strategy_names`。[`BatchExecRedisValue`](../src/pre_trade/batch_exec_config.rs) 与 [`ChaseExecRedisValue`](../src/pre_trade/chase_exec_config.rs) 的 `targets` 是 symbol 到绝对净量及可选 signal 的映射。`updated_at_us` 用于观察。Exec 由 `reload` 热加载。 [`exec_position_ledger.rs`](../src/pre_trade/exec_position_ledger.rs) 提供按策略和合约的归因持久状态、跨家族内部对冲；填量由策略的 `apply_trade_update` 和迟到/孤儿回报归还。国内 [`position_target.proto`](../crates/cn_futures_target/proto/position_target.proto) 则是 `PositionTargets.Push / ManagerPlans.Watch`，带 source、revision 和完整策略向量。国内 `ContractTarget.market` 的挂牌所和原生月份定义是 CQG 目标键参考。参考 [native_exec.md](native_exec.md)、[ctp_trade.md](ctp_trade.md)。

**扩展。** CQG 走 crypto 的 Redis 入口。Manager API 和目标生产者使用 `交易所:原生月合约`，发布端进入对应 venue scope 后投影为现有 `targets` 的合约 symbol，`qty` 为绝对有符号张数。旧月仍持仓时显式写零，新增新月目标。同一配置行里的策略参数、目标和源时间一并替换，重启按已发布的最后目标重放。重复目标保持幂等，乱序文档按已知源时间验证，清零须显式写入。CQG 无需国内 gRPC target 服务，也无需借用国内交易日或 admission receipt。刷新失败时保留最后已知目标，收取新目标与柜台/行情就绪分开。

现有 `target_tolerance_usdt`、批次金额水位和目标容差写死了 USDT。CQG 在同一策略配置契约增加显式计价币种及相应名义值参数。数量以张表达，使用资金币种运行的量化和预算要核对价格、乘数与换汇。已有 USDT 参数保持原语义。参考 [`BatchExecConfig`](../src/strategy/batch_exec_strategy.rs) 与 [`ChaseExecStrategy::effective_batch_usdt`](../src/strategy/chase_exec_strategy.rs)。

继续使用现有 [`ExecPositionLedger`、`cross_family_unexecuted_targets`](../src/pre_trade/exec_position_ledger.rs) 与 [Batch/Chase reload](../src/pre_trade/batch_exec_config.rs) 的策略归因路径。CQG 把账户净仓减各策略净仓的差额保留为 `__unallocated__`。内部相反目标在可证的中间价按整张转移，双方各写一条 `ttype=2`。它们没有柜台成交 ID。自有成交在发生时归给实际拥有订单的策略，迟到成交归于原订单的事实所有者，再用最新目标重算。外部单和无法确认所有者的恢复成交保持未分配。Manager 不代替 Exec 分配。若清算、交割或确认失效调整了账户事实，保留可核实原因和原始 IDs，失效月不发反向补单。现有 [Batch](../src/strategy/batch_exec_strategy.rs) / [Chase](../src/strategy/chase_exec_strategy.rs) 的算法切换、净仓重分配和争用路径都要覆盖整数张。

### 阶段 5b 的 Redis 目标与合约风控

Manager 或目标生产者用 `交易所:原生月合约` 标识目标，例如 `CME:EPZ26`、`CME:EPH27`。发布前核对挂牌所和合约目录。Redis 进入挂牌所 scope 后，`targets` 只存原样的原生月合约名。下例是 CME Exec 从 12 月展到次年 3 月的两个 Redis JSON 值。

```text
<env>:cme-futures:batch_exec:strategy_names = ["alpha"]
<env>:cme-futures:batch_exec:alpha = {"algorithm":"batch","updated_at_us":1795600000000000,"targets":{"EPZ26":{"qty":0},"EPH27":{"qty":-4}}}
```

- `qty` 是范围为 `[-2⁵³, 2⁵³]` 的有符号 JSON 整数。整数简写如 `"EPH27":-4` 也可用。兼容的 `signal` 字段不参与 CQG 模式选择。只接受 Batch/taker，启动读取到 Chase 索引或其他算法配置时明确报错。运行中拒绝不支持的配置并保留上一份有效目标。启动或重载时，格式无效的普通策略文档只影响该策略。
- 策略目标按合约逐条应用。未知合约、错挂牌所和非法数量只丢弃该条，记录策略键和合约。合约拼写区分大小写。已有带时间戳的目标会拒绝时间倒退的策略文档。`updated_at_us` 缺省可用，时间戳没有到期语义。
- 缺项、删除 Redis 键或 Manager 暂时离线均保留上次目标。换月须同时发布对旧月的显式整数 0 和新月目标。发布空对象不会清仓。
- Exec 在内存按策略和合约以整数张归因，账户净仓与策略归因之间的差额记为 `__unallocated__`。现有 `batch_exec_state:position_allocations` 保存异步快照。恢复时用账户快照重核净张数，逐笔成交和未确认订单继续走 ORDERS 流及 5a 查询。仓资与订单流没有共同序号。Exec 记录已采用仓位观察的 UTC 微秒水位，水位内迟到成交只补充事实，净仓已包含该部分。静止旧仓位与事实投影不一致时进入合约对账。已无在途风险时，可用覆盖已知事实的已验证仓位直接对齐，差额记入 `__unallocated__`。未通过身份或数量校验的事实不更新投影、账本和成交记录。对账期间保留符合原生 CLOSE 规则的减仓。
- 自有成交复用 `cn_futures_target::ledger::Ledger`，按策略名依次填满同向缺口，剩余整张归 `__unallocated__`。外部和首次恢复发现的成交归 `__unallocated__`。内部对冲也复用共享账本，`__unallocated__` 和已无目标的历史策略持仓均参与配对，在有效 mid 写两条 `ttype=2`，合计净仓不变。缺少有效 mid 或仓位未核对时只跳过内部对冲，继续评估合约报单。
- 每个合约最多一个本地未结 FAK。已知的其他活单计入两侧最坏成交界。翻仓先发至多减到零的数量，再以已确认的净仓计算增仓。仓位源失效时，使用仍有事实依据的减仓方向和数量，并由 trade_engine 校验原生 CLOSE 权限。减仓和撤单无需资金观察。
- 报单量取净差量、Manager 的 `max_order_qty`、Exec 每单张数上限及风险容量中的最小值，再向下对齐 `trade_size_increment`。买单从卖一上移最多 `max_slippage_ticks` 个最小 tick，再与有效价格带相交，从上界向下选可成交的合法格点。卖单从买一下移并从下界向上取档。负价同样按数轴方向处理，分段规则以实际格点为准。没有可成交格点时等待，trade_engine 会在原生规则上原样重验限价。
- 柜台或场所拒单后，该合约的报单退避按 1、2、4 秒起倍增，最多 5 分钟。自有成交或净目标改变时清零。相同净目标、reloader 重读以及 Manager 单独断线均保留退避。429 沿用 5a 返回的最早重试微秒。同一净目标、价格和数量的 FAK 零成交结束后，等待报价代次或 BBO 变化，或等待该合约的 `retry_interval_ms`。

Exec 在启动时读取可选的 `config/cqg_batch.toml`。共同默认值逐合约应用，`contracts` 仅覆盖指定合约的限制与资金参数。下面的保证金数值是格式示例。

```toml
[defaults]
max_order_contracts = 1
max_position_contracts = 10
max_slippage_ticks = 0
retry_interval_ms = 1000

[contracts.EPZ26]
max_order_contracts = 2

[contracts.EPZ26.margin]
currency = "USD"
per_contract = 15000.0
budget = 60000.0
```

`margin` 无默认值。增仓需要本合约配置的每张保证金与总预算，以及 5a 资金源发布的同币种 `purchasing_power`。三者使用规则中的 `quote_currency`，不作币种换算。持仓预算按合约的最坏净仓计张。购买力按账户共享，先预留所有合约在途单、未确认单和资金快照尚未确认的增仓，再逐笔预留本轮新增的增仓。购买力约束只用于增仓。`retry_interval_ms` 范围为 100–60000 毫秒，可按合约覆盖。现有 USDT 水位、金额容差和 maker 参数对 CQG 不生效。

### 算法及交易时段

**首批范围（用户 2026-11-25 确认）：只开放 Batch 的 taker（可成交限价 FAK）。** Chase、Grid、POV 不在首批，下表对应行保留为后续设计；首批实现与测试只覆盖 Batch/taker，CQG 配置下选择其他算法须明确拒绝。

| 现状 | CQG 扩展 |
| --- | --- |
| [`BatchExecStrategy`](../src/strategy/batch_exec_strategy.rs) 的批次和 taker 提交已有新单、余量、超时与撤单状态。现有 taker 可用 Market。 | 复用策略调度。首批 taker 选经 `OrderEntitlement` 验证的可成交限价 FAK，基于对手价和价格带，按最大单量切分。保持未成余量继续由 standing target 推进。 |
| [`ChaseExecStrategy`](../src/strategy/chase_exec_strategy.rs) 有已确认未成交余量、maker/cancel/amend 与降级 taker。 [exec_chase.md](exec_chase.md)。 | 近端 Day 限价。显式验证 post-only 权限后启用。原生改价完成同连接身份、成交竞态和队列优先级验收后可用；此前用已确认撤单后的重挂。 |
| [`GridConfig`](../src/strategy/grid_exec.rs) 和 Batch grid 共用下单生命周期。当前价格/金额、重报价与波动率输入带有币对假设。 [exec_grid.md](exec_grid.md)。 | 四所走统一整数张、分段 tick、风险和撤单路径。补当日数据、波动率、休市前后重挂及薄簿测试。 |
| [`PovState::expired`](../src/strategy/pov.rs) 与 [`ExecVolumeChannel`](../src/pre_trade/exec_volume_channel.rs) 用 `duration_ms` 和公开逐笔交易量决定批次额度。当前到期可停留在尚有剩余的目标。 [exec_pov.md](exec_pov.md)。 | POV 用已核实的原始张数与连续性。休市和缺口停止积累。执行窗口结束只处理该窗口的活单，恢复后由相同 standing target 启动新的有界窗口。保留 POV 参与率，不自动扫完余量。不能证明逐笔连续时仅暂停对应合约的 POV。 |

**现状。** [`BatchExecStrategy::maybe_start_or_requote_batch`](../src/strategy/batch_exec_strategy.rs) 依赖仓位、报价和规则 tradable，普通阈值与超时一直按墙钟推进。 [`ChaseExecStrategy`](../src/strategy/chase_exec_strategy.rs) 有同类 maker 时限。两者没有会话日历，长期无行情会被判 stale。部分初始化、轮询和默认风险只处理 USDT 类资产。

**扩展。** CQG 用 `trading_session_2.proto: SessionTimeRange.open_utc_time/close_utc_time/trade_date, TradingDayTimeRange` 预知时段，用 `market_data_2.proto: TradingState.exchange_state/allow_place_order/allow_modify_order/allow_cancel_order/matching_enabled, MarketState.exchange_specifics` 确定当前允许动作。下单、改单、撤单分别判断。闭市和 halt 只冻结对应合约的受限动作。可撤时按策略意图撤单，即使报价过期；不可撤则保留风险与挂单。时间表用于唤醒和切换日历，实时动作以相应市场状态和已验证场所规则为准。恢复后要有有效新 BBO，重算差量和档位。常规窗口、maker timeout、日单到期与风险限制不清空目标。请求发送前由 trade_engine 再验可交易性和队列请求代次。 `Order.Duration.DURATION_DAY` 是柜台订单有效期，和目标生命周期无关。

场所校验与策略风控覆盖价格带、tick、每合约最大单量、资金和保证金、部分成交后的未决余量。跨零拆分减仓和增仓的风险影响。目标刷新和 Manager 断开不清除已收到的额度延期。合约规则按场所事实加载。目标无租约、交易日绑定、本地全局限速、交易白名单、全局 halt 或附加准入等待。市场状态、单量或资金不足时保留目标，只延后相关合约；会话级故障才走重新登录和完整追平。参考 [`order_manager.rs`](../src/pre_trade/order_manager.rs)、[`account_open_block.rs`](../src/pre_trade/account_open_block.rs) 与第 3 节。

## 8. 行情发布、历史与 CTA

### L1 与 L2

1. 用 `MarketDataSubscription.contract_id/request_id/level` 订阅。L1 选 `LEVEL_TRADES_BBA_VOLUMES=3`，L2 选 `LEVEL_TRADES_BBA_DOM=4`，默认 `DOM_TYPE_COMBINED`。L2 已含 L1，同一 CQG 会话中的同合约只保留一个有效级别。需要分开研究时可请求 `DOM_TYPE_IMPLIED_AND_COMBINED`，两本簿分开维护。逐订单 MBO 是 `LEVEL_TRADES_BBA_DETAILED_DOM=7`，另有 `DetailedDOM.is_last`、`DetailedDOMAtPrice.is_snapshot` 和 `DetailedDOMOrder.operation`，本次 L2 以全价位聚合为验收目标。用 `include_market_state` 取得市场状态，按逐笔消费需要启用 `include_trade_attributes`。以 `MarketDataSubscriptionStatus.status_code/level/actual_dom_subscription_type/market_state_included` 验证实得权限。级别降级、延迟数据或 EOD 只在适用观察口径显示。依据 `market_data_2.proto: MarketDataSubscription, MarketDataSubscriptionStatus, DetailedDOM, DetailedDOMAtPrice, DetailedDOMOrder`，`metadata_2.proto: ContractMetadata.market_data_delay/end_of_day_delay`。
2. 各合约按 WSS message 顺序应用。首条及后续 `RealTimeMarketData.is_snapshot` 清除之前的 quotes、market values、DOM 和市场状态，完整应用这一批之后再对外发。行情价格用快照 `correct_price_scale`，缺失则沿用该会话已知尺度；新代次未取得有效尺度时维持未知。尺度和下单规则切换未核对时暂停该合约定价。`TYPE_BESTBID/BESTASK` 走独立 BBO 缓存，`TYPE_BID/ASK` 写 Combined DOM，`TYPE_IMPLIED_BID/ASK` 写 Implied DOM。用价位键、绝对新量更新，显式零删除，未知量保留未知，买降卖升；不从 BBO 更新深度，二者允许短期不一致。按 `Quote.quote_utc_time` 的列表内省略语义继承前值，首项缺时间则未知。同一时刻不同 tick 都保留。快照和 `Quote.INDICATOR_PAST` 的 last/settlement 可用于观察；只有实时增量成交计入新版行情窗口。`RealTimeMarketData.corrections` 按 insertion/deletion 和价量时刻应用更正，无法唯一对应时重新回补相应窗口。依据 `market_data_2.proto: RealTimeMarketData, Quote.Type, Quote.quote_utc_time/scaled_price/volume, Quote.Indicator, MarketValues, MarketState`。
3. `RealTimeMarketData` 没有交易所连续序号。TCP 能按序提供已收到的消息，不能证明柜台没有合并或缺口。推荐行情会话以 `Logon.max_collapsing_level=NONE` 申请逐笔真实覆盖，收到 `RealTimeMarketData.collapsing_level` 仍按实际等级降级：DOM 被折叠时可以用新快照重建当前簿，逐笔 DOM 历史已不连续；BBA 或 trades 分别被折叠时撤销相关连续性，必要时历史补齐。断开、订阅级失效、无基线的增量、本地队列丢帧、BBO 撤空或不合法、规则代次变化都要显式失效。消费者用进程 epoch、合约 feed generation、每 IPC 流本地单调序号与会话存活时间检测断流；本地序号只证明 IPC 连续性。服务端标记 `DISCONNECTED` 时等 `SUCCESS` 与后续快照，避免重复请求；终止、删除和本地重订阅用新的合约行情代次。依据 `user_session_2.proto: Logon.max_collapsing_level, RealTimeCollapsingLevel`、`market_data_2.proto: MarketDataSubscriptionStatus.StatusCode, RealTimeMarketData.is_snapshot/collapsing_level`。代次和本地序号的边界可参考 [国内 `MarketDataMsg`](../crates/cn_futures_pbs/src/msg.rs)。发布使用下述 crypto 契约。

### iceoryx2 发布与消费

| 通道 | 现状和 CQG 接入 |
| --- | --- |
| `spread_pbs/<venue>/ask_bid_spread` | [`AskBidSpreadMsg`](../crates/mkt_parsers/src/msg/mkt_msg.rs)、[`SpreadPublisher`](../src/spread_pbs/publisher.rs)，固定 `[u8; 128]`。Exec 通过 [`MktChannel::init_bbo_singleton_readonly/get_quote`](../crates/trade_signal/src/mkt_channel.rs) 从此进场。新增 venue 键、缺失与非正价语义。本机接收时刻、规则代次与动作可用性用控制消息或公共状态字段传递。 |
| `dat_pbs/<venue>/trade` | [`TradeMsg`](../crates/mkt_parsers/src/msg/mkt_msg.rs)、[`SpreadTradePublisher`](../src/spread_pbs/publisher.rs)，固定 `[u8; 128]`。以张和 UTC 微秒发布。方向由 `Quote.sales_condition` 有效标识决定。 `TradeAttributes.match_id` 可缺省或是字符串，声明原生 ID 是否可用。需让原同时间的不同事件都进入 POV。使用发布代次内有序事件号，并让 `ExecVolumeChannel` 理解代次切换，超出可验证部分显式标记未知。 |
| `dat_pbs/<venue>/incremental` | 现有 [`IncMsg`](../crates/mkt_parsers/src/msg/mkt_msg.rs) 类型对应的增量簿二进制及 [`SpreadIncrementalPublisher`](../src/spread_pbs/publisher.rs)。按 CQG 给出的所有价位及零量删价转码，按 IPC 消息上限切片并用已有快照/结束标记。序号是发布器本地序号。读取端全量换代后再应用增量。 |
| `depth_pubs/<venue>/depth25` | 现有 [`DepthMsg::depth25`](../src/depth_pub/depth_msg.rs) 和 [`DepthMsgPublisher`](../src/depth_pub/publisher.rs)，固定 `[u8; 1024]`。保留全 L2 在行情适配和公共增量簿通道，25 档服务按相同规则投影，多余档位留给全簿。少于 25 档填充表示缺档。 |
| `dat_pbs/<venue>/kline` | [`KlineMsg`](../crates/mkt_parsers/src/msg/mkt_msg.rs) 用于口径经验证的实时收盘 bar。CTA 完整历史与实时拼接由 History 入口返回。 |

行情传输复用 [`IceOryxForwarder`](../src/mkt_pub/iceoryx_forwarder.rs) 的固定载荷和 `TPReset` 思路。CQG 需要扩充 `MktChannel::spawn_askbid_listener`、`process_askbid_payload`、`ExecVolumeChannel` 与 depth 消费端，明确处理恢复的基线、行情代次、按合约 reset、源断流和会话存活。建议在现有行情服务上增加固定大小的控制消息类型，以原子状态标记市场允许动作、source sequence、规则代次与会话存活时间。公共 BBO/成交/depth 负载继续走现有类型。缺源时间的报价保留本地接收时刻与来源标志。执行时效依据最近一次确认会话存活的时间。控制消息不可用时，这份合约报价不可用于自动执行。原生纠正、unknown direction、零量、交易属性等无法透传的事实必须增加现行事件扩展或由历史/因子数据入口保真读取，不能冒充已有 `TradeMsg` 的有效方向。依据 `market_data_2.proto: Quote, TradeAttributes, RealTimeMarketData`。

### 阶段 4a 的运行配置与 IPC

`cqg_md --config config/cqg_md.toml` 独立登录。配置样例见 [cqg_md.example.toml](../config/cqg_md.example.toml)。每个 `[[exchanges]]` 使用 CQG 目录对应的 `exchange_id` 和 `abbreviation`，每个 `[[contracts]]` 给出具体月合约的稳定键、`level = "l1"` 或 `"l2"`。L2 可设 `implied = true`。配置顺序决定额度不足时的排队顺序。环境使用 `CQG_WSS_URL`、第 3 节的认证变量及共享连接配置要求的 `IPC_NAMESPACE`。行情服务名与公共发布器一致，沿用同一 iceoryx2 配置。行情不绑定交易账户。

独立会话申请 `max_collapsing_level=NONE`，先订阅额度报告。未收到报告时使用协议默认值。默认最多 200 个挂起、活动、临时断开或退订待确认的行情订阅。超额合约保持排队，随服务端额度或空出的槽位推进，不建立额外连接。行情订阅发送速率也受已报告的额度约束。每个合约先校验解析出的挂牌所和规范月合约键，再订阅其元数据及行情。临时行情 `DISCONNECTED` 保留槽位并等待服务器 `SUCCESS` 和新快照。退订中的 `DISCONNECTED` 只有在匹配本次退订请求且有效级别为 `LEVEL_NONE` 时才确认释放。状态仍不确定时保留槽位，超时后仅重试该合约的退订。元数据返回 `DISCONNECTED` 时，仅暂停对应合约的行情，等待服务器 `SUBSCRIBED`。超过 10 秒后经额度调度用同一信息订阅 ID 重试，并在元数据恢复后等待行情新快照。无可用基线、元数据换代或 DOM 折叠后，先给新快照留出 1 秒，再按额度有序退订并重订。连续 `Malformed` 触发的重订按合约从 1 秒起倍增至 5 分钟，基线恢复并连续 5 分钟未再因坏行情失效后恢复初始间隔。失去 WSS、会话心跳超时或合约解析超时返回 `restart_required`（75），本地发布故障返回 1，退出前尽力发布失效状态。驱动串行解码、合并和发布，内部没有会丢帧的行情队列。

发布 slug 分别是 `cme-futures`、`cbot-futures`、`nymex-futures`、`comex-futures`。CQG BBO 可以发布有效的负价和零价，消费者用控制状态和盘口价量判断。仍需正价的成交和 DOM 投影沿用 4a 的限制，非正价成交记为成交覆盖缺口。版本 2.303 的整数数量字段名为 `Quote.scaled_volume`，按元数据的非单位 `volume_scale` 精确乘算。优先使用已是正确张数的 `Quote.volume`（Decimal）；单位尺度或未提供固定尺度时整数数量视作未知。未知 DOM 数量使该簿失效，覆盖恢复后用全簿重建。Combined DOM 才发布到 `incremental` 和 `depth25`，Implied DOM 在内存独立维护。L2 应答省略 `actual_dom_subscription_type` 时，按 proto2 未指定显式默认值的 `uint32` 读取为 0，即 `MarketDataSubscription.DomType.DOM_TYPE_COMBINED`。请求 Implied+Combined 时据此报告 Implied 降级。见 [market_data_2.proto](../crates/cqg/proto/WebAPI/market_data_2.proto) 的订阅 DOM 类型与状态字段。降级后仍可按实得级别发布可用的实时流，延迟或 EOD 数据只体现为控制状态。若快照尺度与已订阅的元数据不一致，暂停该合约投影，直到规则与新快照一致。

CQG `RealTimeMarketData` 在订阅后给出首个快照，后续增量只携带新增或变化的行情。因此，只要会话存活、合约订阅有效且已取得所需基线，安静合约的 BBO、DOM 和成交流状态就继续有效。折叠、断线、本地丢失等实际缺口仍按各流撤销覆盖或连续性。已删除 `stale_after_ms`，原配置须移除此键。报价源时间未知时，公共负载的源时间字段写 0。[CQG RealTimeMarketData](../crates/cqg/proto/WebAPI/market_data_2.proto)

`heartbeat_interval_ms` 默认 500，行情会话通过 Control 额度定期发 CQG 应用层 Ping，并回复服务端的 Ping。收到并解码任意 CQG 服务端消息（包括 Ping 或 Pong）时，以本地 UTC 微秒更新 `liveness_us`。连续 `heartbeat_timeout_ms`（默认 10000）没收到服务端消息时撤销所有合约并要求重启。`control_publish_interval_ms` 默认 250，每个仍占用有效订阅槽的活动或临时断开合约定期发布控制快照，复用最近确认的 `liveness_us`。默认 200 合约的定时负载约为每秒 800 条控制消息，行情或状态变化另行发布。调整间隔时，应让心跳间隔、控制发布间隔及链路延迟之和落在执行端的存活时限内。

每组 `IncMsg` 使用同一个本地 `first_update_id = final_update_id`，快照所有片均置 `is_snapshot`，片号从 0 起，末片置 `is_last`。有效的空 Combined DOM 快照也发布空 `IncMsg` 和补零的 depth25，用于清除旧档。Combined DOM 双边均存在时要求买一低于卖一。锁盘或交叉时撤销 DOM 有效位，恢复后发布全簿快照。快照恢复、控制变更与消息乱序检测由第 5 阶段的消费者落实。

成交 `TradeMsg.id` 是合约在进程 epoch 内的连续发布号。方向只使用 CQG 的 Hit、Take 或买卖 aggressor；方向、数量或源时间不全的成交形成覆盖缺口。`side` 后第一个 padding 字节为原生 `match_id` 存在标志（1 表示有非空 ID，0 表示无），字符串原值只保存在近期内存匹配状态。快照及 past 成交不进入实时成交流。更正按独立列表的时间继承和精确价量匹配，内存保留最近 4096 条成交事实供插入和唯一删除；无法唯一关联时保留候选。旧 `TradeMsg` 无冲正语义，插入或删除均通过控制面的成交覆盖缺口报告，执行历史回补留到 4b。结算价更正仅影响结算观察缓存，无法在已合并盘口中回溯的报价更正仅撤销报价基线，并保留同帧已确认成交。后续确需停订或丢弃行情时，成交缺口起点以最近成功发布的成交回退计入，缺少该时间时保留未知。

四类行情负载没有字段可表达合约级动作许可、代次及失效。新增 `dat_pbs/<venue>/cqg_market_state`，载荷为 [`CqgMarketDataMsg`](../crates/mkt_parsers/src/msg/cqg_market_data_msg.rs) 定长 `[u8; 232]`。同一合约的控制样本包含完整状态，所有整数小端。未知可选 `u32` 为 `u32::MAX`，未知时间为 `i64::MIN`。时间为 UTC 微秒。

| 字节偏移 | 类型 | 字段 |
| --- | --- | --- |
| 0–7 | `u16, u8, u8, u16, u8, u8` | 版本 3、原因、symbol 字节数、状态位、动作已知位、动作允许位 |
| 8–23 | `u32 × 4` | 实得级别、实际 DOM 类型、折叠级别、CQG exchange state |
| 24–87 | `u64 × 8` | 进程 epoch、feed generation、规则 generation、control/BBO/trade/incremental/depth25 序号 |
| 88–95 | `i64` | 最近已知行情源时间 |
| 96–103 | `i64` | `liveness_us`，最近一次确认行情会话存活的本地时间 |
| 104–127 | `i64 × 3` | BBO 较早侧接收时间（观察字段）、Combined DOM 接收、最早已知成交缺口时间 |
| 128–207 | `[u8; 80]` | 挂牌所服务内的原生合约 symbol，UTF-8，余位补零 |
| 208–223 | `[u8; 16]` | 当前 BBO 的准确 `AskBidSpreadMsg` 字节（无 IPC 零填充）SHA-256 前 16 字节，无样本时全零 |
| 224–231 | `u64` | 当前行情 CQG `correct_price_scale` double 的位表示，未知时为 0 |

状态位 0–8 依次为 BBO 有效、Combined DOM 有效、Implied DOM 有效、实时成交可投影、BBO 连续、Combined DOM 连续、成交覆盖有缺口、权限降级、延迟数据。动作位 0–3 依次为报单、撤单、改单、撮合；以已知位区分未知和明确禁止。原因 1–7 依次为排队、等快照、活动、订阅断开、拒绝或终止、折叠、无基线。8 保留。9–19 依次为 BBO 无效、规则变化、尺度未知或不匹配、延迟、消息无法投影、会话结束、本地丢失、非正价、DOM 数量未知、Combined DOM 锁盘或交叉、元数据订阅断开。

进程 epoch 每次启动独立生成。feed generation 随完整状态换代，单流连续性由状态位表达。控制快照在换代后的行情前可发一条撤销有效位的屏障。控制发布随后提交同批行情的各流序号。公共 BBO 和 depth25 仍是原有字节布局，其序号是控制面的水位；`TradeMsg.id` 与 `IncMsg.final_update_id` 则随对应行情传送序号。跨 iceoryx2 服务不保证到达顺序。阶段 5a 用控制快照的摘要确认当前 BBO，结合 epoch、代次、有效位及 `liveness_us` 读取当前报价。控制失效、缺失或摘要不匹配时，报价不可用于自动执行。撤单独立遵从可用的 CANCEL 位，状态缺失时由 trade_engine 和 CQG 活动链决定。报单比较行情尺度与 Manager 尺度，并核对报价和限价是否在规则格点上。序号只描述本发布器可观察的连续性。

### 历史接口与实时接续

- `cqg-history` 提供按规范月合约、时间范围和粒度读取的异步接口，返回区间、水位、实际权限与截断状态及有序批次。历史 tick 走 `ClientMsg.time_and_sales_requests`。`TimeAndSalesParameters.contract_id/level/from_utc_time/to_utc_time` 选 `LEVEL_TRADES=1` 或 `LEVEL_TRADES_BBA_VOLUMES=3`，按 `TimeAndSalesRequest.request_id/request_type` 关联。收齐 `TimeAndSalesReport.result_code/is_report_complete/truncated/quotes/corrections/up_to_utc_time`，默认深度 30 天，不能用它回填历史 L2。历史行情缺稳定 trade ID 时保持同一时刻组内顺序和重复次数，时间戳仅作覆盖边界。优先用 up-to-current 请求给的 `up_to_utc_time` 做接续切点，CQG 保证该时刻同组记录整体包含于报告，切点内用历史，切点后用缓冲实时；同时核对业务时间和有无晚到，歧义则重新取重叠窗并比较组多重集，持续歧义保留缺口。依据 `webapi_2.proto: ClientMsg.time_and_sales_requests, ServerMsg.time_and_sales_reports`，`historical_2.proto: TimeAndSalesParameters, TimeAndSalesRequest, TimeAndSalesReport`。
- K 线走 `TimeBarRequest.time_bar_parameters`。使用 `TimeBarParameters.bar_unit/unit_number/from_utc_time/to_utc_time/bar_count/bar_building_tick_types` 指定粒度和口径，`BAR_UNIT_MIN/HOUR/DAY` 分钟、小时、日线分别验证。日线/多日起止是 trade date，日内为时间且右界排除。按 `TimeBarReport.status_code/is_report_complete/truncated/reached_start_of_data/up_to_utc_time` 区分完整结果、不可补的范围和可能打开中的最后 bar。reports 从近到远，内部倒序，按 `TimeBar.bar_utc_time` 归并为升序。精确合约、时段、`TimeBar.scaled_*_price/volume/trade_date`、价格尺度规则相符才拼接。历史 T&S 和 bar 按该请求对应的 `ContractMetadata.correct_price_scale` 解码。收到 metadata 尺度变更后，跨变更的请求重查并验证是否需要按区间拆分。采用 `BAR_REPORT_STATUS_CODE_INVALIDATED` 标记脏区间并重查。订阅 bar 更新和实时 tick 未同步，CTA 交接点用已关分钟作见证，缓冲并排序其后的实时事件。依据 `historical_2.proto: TimeBarRequest, TimeBarParameters, TimeBar, TimeBarReport, BarReportStatusCode` 与 `metadata_2.proto: ContractMetadata.bar_building_tick_types/correct_price_scale`。
- 海外 CTA 可复用 [`cta_cn_futures/engine.rs`](../src/cta_cn_futures/engine.rs) 的预热/引擎接缝与 [`publication`](../src/cta_cn_futures/publication.rs) 的目标发布思路。受权的历史接口替换国内 [`history.rs`](../src/cta_cn_futures/history.rs) 的数据源，参考 [`live::Input`](../src/cta_cn_futures/live.rs) 建立 CQG 原生逐笔和 session 输入。时钟、换月与金额算法按 CME 交易所日历和价格/乘数验证。部署先校验已闭合分钟、精确合约标识和历史/实时共同窗口的一致性，然后顺序消费缓冲、按因子需求验证窗口长度和数据类型。只有 K 线时不能构造逐笔、BBO、深度或成交规模分桶。CQG 可用深度不足以覆盖长窗口时明确缺失所需档案。历史只用于预热，不改仓、不发送历史目标。参考 [cn_futures_pbs.md](cn_futures_pbs.md) 和 [AGENTS.md 的 CTA 接续约束](../AGENTS.md#cta-hourly-factor-warm-up)。

## 9. 持久化、日志、Viz 与导出

**现状。** [`PersistChannel`](../src/pre_trade/persist_channel.rs) 发送 `uniform_order_record` 和 `trade_update_record`。它用 [`native_codec`](../crates/persist_common/src/native_codec.rs) 写二进制基干。 [`UniformOrderPersistor`](../crates/persist_manager/src/uniform_order_persist.rs) 和 [`TradeUpdatePersistor`](../crates/persist_manager/src/trade_update.rs) 分别读取、按接收时间写各自的业务表。两者当前键都是 20 位十进制接收微秒。Uniform 写入前还有 BBO 富化。入库和可选同步沿用各自的现有写入路径。参考 [`persist_common::native_codec::serialize_trade_update`](../crates/persist_common/src/native_codec.rs)、[uniform_order_mapping.md](uniform_order_mapping.md)。

**扩展。** CQG 只向 crypto 的 `uniform_orders` 和 `trade_updates` 写业务事实。成交原始事实入 `trade_updates`，订单生命周期和成交按策略归因入 `uniform_orders`。外部、首次恢复和孤儿成交仍写既有事实路径，归因用 `__unallocated__` 及可选来源字段。现有其他场所的 unmatched 路由继续服务它们。单条可独立发布，key、BBO 富化、WAL 和同步机制沿用现有实现。发布不等待 ack。启动从交易、仓资快照与现有 Redis 账本、未决证据重建状态。IPC 历史重放属于共同待办。

扩展采用 [`record_extension.rs`](../crates/persist_common/src/record_extension.rs) 的可选魔数块 `0xFFFF_FFFE`，参考 CN 扩展。CQG 补 `account_id`、原始/当次 cl ID、精确 `order_id/chain_order_id/exec_order_id`、`Trade.trade_id/leg_execution_id/trade_match_id`、`trans_id/ref_trans_id`、原生状态码、修订、原生价格/Decimal 与手续费币种。 `TransactionStatus.fill_commission` 是成交事务费用，`OrderStatus.fill_commission` 是累计核对项。未知费用留空。由 `Trade.is_aggressive` 或可关联的 `TransactionStatus.is_aggressive` 推导流动性三态。 `trade_date` 和 `statement_date` 只作事实。净仓型合约省略 `Order.open_close_instruction`，扩展的 `position_effect` 缺省。检查 `ContractMetadata.position_tracking/open_close_type` 后才可自动交易。Iceoryx 消费端读取并验证扩展后去掉零填充，损坏样本拒绝入库并计数。Uniform 的 BBO 富化保留信号盘口、流动性和之后的扩展字节。依据 `order_2.proto: OrderStatus, TransactionStatus, Trade, Commission, Order.open_close_instruction` 和 `metadata_2.proto: ContractMetadata.position_tracking/open_close_type`。

证据经现有 [`persist_channel.rs`](../src/pre_trade/persist_channel.rs) 写出。`try_publish_uniform_order` 可报告错误，`publish_trade_update` 当前只告警或跳过。CQG 复用同一个 serializer 与 publisher，在调用处使用可返回错误的发布入口。首次错误锁定该执行环境的证据故障，退出 pre_trade，保留已发挂单事实由恢复路径对账。日志覆盖目标、动作前决定、撤改单状态、原生拒绝、延后、未确认定论与重启。沿用 crypto [exec_logging.md](exec_logging.md) 的进程日志和关联字段。persist_manager 的订单/成交日志从已有订阅解码打印，Exec 的决策和 WSS 控制消息在各自 trader 日志中按内部请求 ID 串联。凭据与 token 不出进程，操作日志没有额外 RocksDB 列族。

**观察与导出。** [`ExecStrategyStateResampleEntry / ExecAccountRiskResampleEntry`](../crates/viz_common/src/resample.rs)
保留既有基础记录，CQG 使用 `CQG\0` 魔数后的可选 bincode 扩展承载整数执行状态与同币种风险。
[`parquet.rs`](../crates/persist_manager/src/parquet.rs)、[`read_server.rs`](../crates/persist_manager/src/read_server.rs)
和 [`exporter.rs`](../crates/persist_manager/src/exporter.rs) 识别四个挂牌所，保留稳定合约、原生 ID 与修订。
导出和后续 Manager 归因均按账户和挂牌所隔离。

### 阶段 6b 的执行观察

`exec-pre-trade` 在 CQG 运行路径中每秒采集一次。状态、风险和诊断合成一个完整帧，
通过 `<IPC_NAMESPACE>/viz_pubs/exec_cqg_observation` 发布。Iceoryx2 使用长度由样本提供的
`[u8]`、单发布者、2 MiB 样本上限、历史 1 条、订阅缓冲 2 条和安全覆盖。帧是小端固定整数
bincode 元组 `(source, state_bytes, risk_bytes)`。每个记录的扩展只在 CQG 帧内出现，已有
crypto 状态、风险的记录布局与发布服务沿用原契约。IPC 服务和发布者在启动时由业务线程创建。
每秒的 `spawn_local` 定时任务在同一线程直接采集、编码、借用样本并发送。安全覆盖与
`DiscardSample` 使发送无需等待订阅者；失败只累计并告警。

快照包含当前账户已见持仓、订单、执行合约和本地 Batch 配置中的合约，最多 256 个合约。每合约最多附 24 条策略和
24 条订单，`__unallocated__` 单列。超限时用 `*_truncated` 标明。
采集、编码到发送使用 2 ms 软预算，约为 10 ms 执行轮询周期的五分之一。一次发布超过
预算时，下一次把上限降为本次合约数的一半（向上取整，最少 1），优先保留柜台仓位与
在途订单。耗时降至 0.5 ms 以内时逐步翻倍恢复，最多 256 个合约。每次只编码一次；
超预算帧完成后才调整上限。降采样时标记截断，覆盖不全时省略 USD 汇总。

离线 `cargo test --release -p viz_common cqg_exec_encode_timing -- --nocapture --test-threads=1`
在 AMD EPYC 7642 上对每种合成帧编码 40 次。64 个合约（每个 4 策略、2 订单，57,267 B）
中位数 61 µs、P95 72 µs。256 个合约（每个 24 策略、24 订单，1,730,355 B）
中位数 894 µs、P95 971 µs，单次最高 3,638 µs。计时包含记录校验与编码，
采集和 IPC 复制的开销由运行时软预算一并计入。
订单合并本地尚未终结的意图和账户流尚有预留风险的事实，保留内部及公开订单 ID；
本地无确认、需补成交事实和柜台终态仍待仓位覆盖都可以标为 `unconfirmed`。
净仓只来自 CQG 持仓观察，`verified` + `0` 包括完整快照明确允许按零解释的缺行。
`unknown` 与 `stale` 的数量均为空。订单代次在 Loading 时推进，持仓代次在完整持仓
快照提交时推进。重启由观察发布 epoch 区分。

`decision_code`、`decision_reason` 和 `decision_us` 取最近一条 5b Batch 决策日志。
代码与日志 `reason_code` 相同。动态退避截止时间仍在原日志文字里，页面显示下单与撤单
剩余毫秒。它们包括当前合约的本地退避、空成交等待和同类 CQG 限流，空成交等待仍受原计划
与盘口是否变化的约束。对账状态读取同一账本基线、在途事实和持仓核对标记。
市场动作取 CQG 控制 IPC 的已知位和允许位，链路年龄取最近 WebAPI 帧的本机接收时间。
盘口可用性检查有效 BBO、新鲜度、价格刻度、挂牌规则与允许动作，并使用执行路径的限价算法验证至少一个方向可出价。

资金按物理账户报告，使用原始 `AccountSummaryStatus` 字段号、原币种和原观察时间。
价值、清除、计算失败及从未收到分别呈现。可用资金进入 USD 视图要求币种明确为
`USD` 且字段 8 为有限 `value`。多空名义金额按该挂牌所的已验证净张数、同币种合约乘数和
经过校验的 BBO 中间价绝对值估算。需要完整仓位覆盖及每笔非零持仓在 USD 下可估值。
原生资金摘要没有当期权益，权益和杠杆均为空。 [字段与 Viz 配置](viz_ws_channels.md#6-cqg-exec-观察-exec_cqg_observation)

### 阶段 6a 的字节布局与导出

扩展从基础记录末尾开始。Uniform 的基础记录包含信号盘口和流动性，RocksDB 中额外的 BBO 文本插入两者之前。所有多字节数值使用小端序。CQG 发布者只设置外层 bit 6。编解码按位序支持与 CN 字段共存，CN 的 bit 0–5 和编码沿用原格式。未知外层 bit 7 继续报错。IPC 固定容量仍为 4,096 字节，超限记录返回发布失败。字符串的编解码没有截断。 [国内扩展格式](cn_order_persistence.md#国内扩展段)

| 位置 | 字段 | 类型与长度 |
| --- | --- | --- |
| 外层 | 魔数，flags | `u32 0xFFFF_FFFE`，`u8` |
| 外层 bit 6 | CQG body 长度，body，校验 | `u64` 字节数，指定长度的 body，`u32` CRC32/IEEE（覆盖 body） |
| CQG body 固定头 | presence，account_id，liquidity | `u64` 位图，`i32`，`u8`（0 Unknown、1 Maker、2 Taker） |
| body bit 0–7 | original_cl_order_id、cl_order_id、order_id、chain_order_id、exec_order_id、trade_id、leg_execution_id、trade_match_id | 各为 `u64` 字节数 + UTF-8，允许存在但为空 |
| body bit 8–9 | trans_id、ref_trans_id | 各为 `u64` |
| body bit 10–12 | order_status、transaction_status、reject_code | 各为 `u32` |
| body bit 13–15 | scaled_price、price_scale_significand、price_scale_exponent | `i64`、`i64`、`i32`，乘积尺度为 significand × 10^exponent |
| body bit 16–17 | qty_significand、qty_exponent | `i64`、`i32`，来自 CQG Decimal |
| body bit 18 | revision | `u8`（1 原始、2 冲正、3 替代），生命周期字段缺省 |
| body bit 19–20 | fee_amount、fee_currency | `f64`、UTF-8 字符串，存在且可逐笔归因时写入 |
| body bit 21–22 | fact_id、ref_fact_id | UTF-8 字符串，使用 5b 的成交事实键 |
| body bit 23–25 | trade_date、statement_date、position_effect | `i64`、`i64`、`u32` |
| body bit 26 | original_order_cl_id | UTF-8 字符串，订单链首次 cl ID。bit 0 对应事务所报的 `orig_cl_order_id` |
| body bit 27–28 | cumulative_fee_amount、cumulative_fee_currency | `f64`、UTF-8 字符串，订单累计手续费核对项 |
| body bit 29 | ref_trade_id | UTF-8 字符串，可确定单笔引用时写入 |
| body bit 30–31 | transaction_fee_amount、transaction_fee_currency | `f64`、UTF-8 字符串，同一事务可携带多笔成交 |
| body bit 32–63 | 未来字段 | 按位序追加；旧读者保留未知位及 body 剩余字节 |

冲正和替代都保留 `ref_trans_id`。能确定单笔原成交时附上 `ref_trade_id` 和 `ref_fact_id`，多成交事务中无法单笔匹配时使用事务引用。冲正的原生数量保留原成交的 Decimal，uniform 的 `amount_update` 表示归因后的有符号增量。事务费用和订单累计费用用于核对，一笔事务关联多行时按账户、订单链及事务去重，策略拆分的 uniform 行按 `fact_id` 关联到同一原生成交。未知流动性保留为 0。本地对敲和未发送终结行携带账户作用域，原生字段缺省。

Parquet 和 Persist Read 默认沿用原列名、顺序和类型。使用 `order_export --include-cqg` 时，uniform 的可空 `cqg_*` 列追加在末尾，并在标准窗口快照生成后单独导出 CQG `trade_updates.parquet`。此附加文件失败时记录告警，标准快照仍可用。定时 `order_export_server` 保持原文件集合。按列位置合并文件时，启用 CQG 的文件需要先按列名对齐。Persist Read 可用 `columns` 显式选择 CQG 列，`/v1/schema?include_cqg_columns=true` 可列出这些字段，`allowed_tables` 可显式加入 `trade_updates`。`cqg_extension_hex` 保留完整扩展及未知字段。持久化成交读端读取旧零填充行，遇到损坏的 CQG 扩展时告警并计数，基础字段仍可读，CQG 列为空。

CQG 原生成交同步默认关闭。先升级 center，并为对应 `[[sources]]` 设 `cqg_trade_updates = true`。确认 center 已打开该源的成交列族后，再在 source 设置 `PERSIST_SYNC_CQG_TRADE_UPDATES=1`，沿用原同步 source ID 和 outbox。单源 collector 使用 `--cqg-trade-updates` 打开该列族。原同步列族、窗口修复及 Parquet 回灌范围保持现状。 [同步配置说明](persist_sync_distribution.md#cqg-native-trades)

## 10. 实施里程碑与离线验收

以下阶段以静态检查、构造 proto 和本地 fake WSS 验收。每步都能单独评审。测试场景中的“受理”“成交”和“报告截断”由本地 fake WSS 产生。

| 阶段 | 代码落点 | 验收 |
| --- | --- | --- |
| 1. Proto、venue 与稳定键 | `crates/cqg` 的 `build.rs/session/metadata/decimal`，`symbol_utils`、`runtime_common` 与第 4 节路由表 | 2.303 codec 往返，含双包 fixtures、optional/required、未知状态、分数 tick、负价、溢出、整数张、跨会话 ID 变化。针对新增 enum 的静态构建检查覆盖所有显式分支。 |
| 2. trade_engine WSS、查询与订单回报 | `engine.rs`、`cqg_ws.rs`、`cqg_precheck.rs`、`cqg_query.rs`、现有 request/response 与账户事件入口 | fake WSS 验证首消息、订阅先于下单、同连接 ID、部分成交、改单拒绝/撤单拒绝及 18+32 状态。覆盖放行/延期、撤单优先、设定重复回报、断线后的只读对账和真实/伪造的完整双空。 |
| 3. account monitor 与资金 | `cqg_account_monitor`、`account_monitor_common`、`BasicAccountEventMsg` 4022 | 独立登录、账户绑定、分批快照、零仓与未知、持仓按明细净额、按币种合并资金，以及断线和发布失败。 |
| 4. 行情与历史 | `spread_pbs`、`mkt_pub`、`depth_pub`、`MktChannel`、`ExecVolumeChannel` 和 History | L1/L2 快照与增量、零量、订阅级别、断流、collapse、负价、恢复代次、历史截断和同时间 tick 接续。冲击 L2/历史时交易心跳和回报不受数据队列拖累。 |
| 5a. Exec 输入侧 | `MonitorChannel` 的两路 CQG 消费、`MktChannel`、`PriceTable`、`manager_market_rules.rs`、派单／查询／持久化路由 | 独立来源代次、确认零仓、成交去重、行情失效时独立撤单、按合约替换规则和延期、已证实的查询定论。 |
| 5b. Exec 执行 | `manager_market_rules.rs`、目标和 ledger loader、Batch/taker（首批唯一算法）、`MonitorChannel` 的两路 CQG 消费、净仓对账、风险与量化 | 固定张数、双向冲正、停市跨日保留目标、换月显式零、单合约延后及继续、查询定论后恢复。验证持久化发布失败与会话重建分别走故障和 supervisor 路径。 |
| 6. 证据、Viz、导出及 CTA | `persist_channel`、`persist_common`、`persist_manager`、Exec Viz/Manager 读端和 CTA 历史接缝 | 两条证据通道、可选字段往返、相同键规则、单进程重启对账、币种与仓位显示、策略 NAV 及无历史目标发送。回归 crypto 现有二进制布局和 IPC 消费。 |

### 阶段 2 的接口和配置

`trade_engine --exchange cqg` 绑定一个 `EXEC_VENUE` 和一个 `CQG_ACCOUNT_ID`。设置 `IPC_NAMESPACE`、`CQG_WSS_URL`、`CQG_EXCHANGE_ID` 与 `CQG_EXCHANGE_ABBREVIATION`，凭据使用第 3 节的环境变量。启动从 AccountsReport 和 ExchangeMetadataReport 核实配置，然后等同连接 ORDERS 完成。首批接受可成交限价 FAK、单链撤单、订单状态查询和历史订单查询。

交易引擎按具体月份解析一次合约，再按本次连接的 contract ID 订阅元数据。分段响应收齐后开放新单。订阅断开时暂停该合约新单，保留历史回报解码所需的规则，等待 CQG 确认订阅已恢复。

报单及撤单的 IPC 参数由 `trade_engine::cqg_ws::{NewOrderParams, CancelOrderParams}` 定义。新单调用方提供最新对手价生成的有效限价及 `valid_until_us`。429 表示动作未发送，专用响应尾字段 `TradeEngineResponse::cqg_retry_at_us` 返回最早重试的 UTC 微秒。查询使用 `StatusParams`、`UnconfirmedOrderParams` 或 `HistoryParams`，沿用原 `client_query_id`。pre_trade 可用 `UnconfirmedOrderParams::prepare_query` 构造现有查询封套。调用方提供原 `client_order_id`、提交证据和写入时刻上界。恢复撤单时还需原链 ID 和撤单请求创建微秒。输出事实通过 `account_pubs/cqg_orders_pm` 异步发布。该服务的 BasicAccountEvent body 在订单、成交与 recovery JSON 前统一使用 16 字节头。前 4 字节为 `CQGF`，接下来是小端 u16 版本 1、两字节保留零位、小端 u64 序号。旧布局或未知版本在更新序号前拒绝。序号从 1 起算，`Loading`、`Ready`、`Stale` 绑定交易会话身份。发布器离线或序号跳过时撤销订单源就绪，收到连续的 Loading 到 Ready 快照才恢复。晚接入且历史缓冲已不包含完整快照，仓资和订单源分别等待各自下一个完整快照。每条成交事实用事务及冲正引用派生幂等键，保留 CQG 原生 trade ID。持仓事件沿用 4022 body 和独立 epoch/sequence。

### 阶段 5a 的路由边界

`exec-pre-trade` 可从 `EXEC_VENUE` 或 `--venue` 配置四所中的一个。两个参数都提供时须一致。CQG 入口启用两个账户订阅、BBO/控制订阅、Manager 规则轮询、派单、查询和现有持久化发布，Batch/taker 目标、归因和执行参数见阶段 5b。

`order_reqs/cqg` 仅收 CQG 报单和撤单。按本地订单 ID 构造 `query_reqs/cqg` 恢复请求，查证使用原发送时间和已收到的证据；取消请求另保留活动链及取消创建时间。新单明确未发送时结束本地提交，撤单明确未生效时结束该次撤单尝试并保留原单。只有 429 且带有效尾字段才按合约和报单／撤单动作记录额度延期。查询退避绑定原订单。查询返回的 `not_received` 是 trade_engine 的覆盖结论，Exec 的孤儿单流程对 CQG 跳过通用多次 not-found 推断。动作应答和仓资增量均不生成成交。

- `CQG_PRE_TRADE_MARKET_MAX_AGE_MS` 默认 1000 毫秒，可设 1–60000。执行报价要求控制样本的 `liveness_us` 在时限内，并验证对应 BBO 的代次、摘要和有效位。存活时间缺失、来自未来或超时均使报价不可用。`bbo_receive_us` 仅用于观察。撤单继续检查独立动作权限。控制解码失败累计告警，能从当前格式识别合约时仅撤销该合约 BBO 有效性。
- 新单要求订单源 Ready。扩仓入口另要求该合约的已验证仓位。仓位未知或失效时，可以提交明确的 `reduce_only`，trade_engine 仅在已核验元数据支持时下发原生 `OPEN_CLOSE_INSTRUCTION_CLOSE`。对于不支持该指令的合约，该请求返回明确未发送。撤单不依赖两个来源的就绪条件。
- 孤儿单终态与事实成交不一致时，自动补查最多 6 次或 120 秒。到限后保留本地订单和风险预留、停止该单自动查询、按合约告警并暂停该合约扩仓。值守应从柜台订单状态和成交历史核对公用订单 ID、累计数量与仓位，通过完整 ORDERS 快照或柜台事实补齐后再恢复。迟到的真实成交可补平差额；生命周期累计值只作为核对证据。
- 成交实时去重保留当前及前 31 个 UTC 日期的交易事务，覆盖 CQG 默认 30 天历史查询窗口。按原生事务时间裁剪，低于单调时间水位的事务属于归档历史，重播时不会计入实时增量。更正采用更正事务自己的时间。最多保留 100 万个键，窗口耗尽时通过订单事实流失效处理。仓资 epoch 绑定当前注册的发布器，每个发布器固定一个 epoch。切换时拒绝已注销的旧发布器缓冲帧。


通过账户、合约与事务身份核验的成交立即发布到原始成交通道。持仓基线到达前仅暂存待归因记录，每合约上限为 1024 条。归因缓冲耗尽或原始成交发布失败时，执行进程报告证据故障并退出。

CQG 使用现有订单、成交及 uniform order 持久化 IPC。合约拼写、价格和有符号变动张数按原口径保留。阶段 5b 的外部及未分配成交以 `batch_exec:__unallocated__` 记入 uniform order，并与原始成交一同输出。成交去重覆盖同一 pre_trade 进程内的快照、增量和查询重播。已核对终态立即移出活动订单表。每合约保留最近 256 笔订单的最小身份和各单最近 256 笔归因供更正使用。原归因退出缓存后，冲正仍按成交事实入账，无法确认的归属记入 `__unallocated__`。已知终态的查询预算耗尽后转入合约仓位对账。跨进程重启的持久化身份和去重属于阶段 6。

未确认动作仅驻留内存。重启时从柜台 ORDERS 快照恢复事实，未定论动作由 pre_trade 按原 ID 发查询重建。配置 `CQG_NOT_RECEIVED_GRACE_SECS` 表示已验收该账户的快照权限、营业日覆盖及传播期限。双空定论要求新会话在写入上界加传播期之后发送 ORDERS 订阅，收到完整快照后再取得从发送 UTC 日期前四天到柜台当前营业日的完整历史。已知受理、权限不足、超出历史覆盖或报告不完整时保留合约级对账并返回重试时间。历史本地等待定时器保留在处理请求的关联和额度，107 按退避使用原 ID 重试。双空后收到迟到证据会发布 `LateEvidence`。

柜台拒绝和明确未发送分别结束该次动作。FAK 零成交自然过期算成功受理。未知撤单单独限制同链再次撤单，完整查询确认原单仍工作且无该撤单事务时可使用新请求身份再次撤单。

未来 Demo/Conformance 另行授权。清单包括 Logon、并发/Join、心跳、Logoff、合约目录和跨交易日，账户清算与资金，报改单撤及拒绝、取消与成交同时发生、双空定论、市场状态、L1/L2、时间与交易、K 线和实际配额。需要给报告标出 UTC 时刻和脱敏请求/回报。选用的功能通过后才进入生产验收。参考 [CQG Conformance Test and Test Plan](https://help.cqg.com/apihelp/Documents/webapiconformancetestandtestplan1.htm)。

## 11. 待核实、共同待办与需用户决定

### 向 CQG / FCM 核实

- 独立登录数量、订单/仓资/行情授权、History 与对账连接的额度和计费。核实同 IP Join、Logoff、心跳活动与 token 生命周期。生产登录模式及可能的监管字段由 FCM 确认。
- 账户 ID、chain ID、实际交易可见性、历史保留、营业日及入队至报表可见的上界。用 Demo 验证完整新会话快照加完整历史的缺失定论、历史过滤和跨结算范围。核实只读对账连接或同会话重订阅能否提供等价证据。
- 四个挂牌所与 `exchange_id/mic` 的实测映射。核实结算币种、净仓 mode、价带、最大单量、费用、bust、更正、TIF/批撤权限及改单优先级。
- Summary 的 USD 约定与 FCM 实际多币种来源。确认 margin、cash reserve、购买力口径、时效及折算方法。
- 逐笔成交身份、历史边界、行情折叠、L2 权限深度和 MBO 计划。确认公有行情的观测状态能否表达全天时段变化，并验证价量字段和时间覆盖。

### 共同待办

现有 CN/crypto 持久化对 IPC history 重放、进程重启和同事实重新发布可能出现重复流水。交由公共链路统一处理。

### 用户决定

1. 首批上线的合约和交割安全窗口。是先用每个 FCM 账户单挂牌所的现有部署方式，还是首批支持同账户多挂牌所。
2. 选用的 FCM、具体账户/清算与外部手工订单归属。指定缺失定论证据不足时提供 FCM 审计或人工定论的负责人。
3. 独立交易、仓资和实时行情登录的配置。历史与对账是否配独立额度，遇并发限制时允许哪种合并或 Join。
4. ~~首批算法~~ 已定：首批只开放 Batch/taker（2026-11-25）。仍待定：原生改单、post-only、批撤及每单预算。确认资金换算、持仓风险币种、默认最大单量与停止增仓窗口。
5. CTA 预热窗口和连续合约源，是否需要 implied、MBO 或另外采购历史深度。
6. Manager 市场规则和发布接入负责人，以及 Demo 和 CQG Conformance 的验收授权。
