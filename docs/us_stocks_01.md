# 美股分钟仓位信号

`us-stocks-01` 按合约直接拉取 Kafka 分区 0，使用包内的 CA 和
SCRAM-SHA-512。启动时用 `active_instruments` 选出有策略需求的合约，再由
合约标识中的小写股票代码派生精确的 L2 与 1 分钟 K 线主题。初始名单为
AAPL、MSFT、NVDA。以 AAPL 为例：

- `ib-md-l2-prod.aapl` 提供 Protobuf `MarketDepthEvent`。
- `ib-md-trades-1m-prod.aapl` 提供已封闭的 JSON 分钟 K 线。

`instruments` 保存各合约的目标股数上限。先在这里配置合约和股数上限，再把
需要运行的合约放入 `active_instruments`。省略名单时使用 `instruments`
的全部键，设为 `[]` 时跳过行情和仓位服务启动。重启前可用
`./scripts/us_stocks_01_process.sh check` 查看两类精确主题。
分钟仓位表也使用这个名单，变更名单时需和执行侧同步合约范围。
账本里仍有非零目标的合约须先完成处理才能移出一个继续运行的名单。

L2 启动和重连从当时的末尾 offset 开始，只用新收到的数据形成因子。
收到 reset、gap、捕获标识变化或序号断档时清空受影响的盘口和未封闭桶。
完整 book 更新两侧盘口，连续捕获的 heartbeat 可以刷新现有盘口的有效期。

Rust 工作线程直接解码 Kafka 的消息正文，每个合约只保留当前盘口和相邻
时间桶的累计值。因子按 PB `timestamp_received` 做时间加权。该字段是上游
收到 IB 行情的时间，IB 未提供交易所时间戳。因子周期沿用国内 CTA 的周期类型，
每分钟生成一张完整仓位表。

## 因子和仓位

- `spread_bps` 是相对中价的买卖价差。
- `depth_imbalance` 是前 N 个不同价格档的买卖深度差除以总深度。
  同价不同场所的挂单量先汇总。
- `microprice_bps` 是最优档数量加权微价格相对中价的偏移。
- 初始规则用买卖深度不平衡决定目标。超过入场阈值时设为对应方向的
  绝对股数，向中性方向回落至退出阈值时清零。模板每个合约的目标为
  `-1 / 0 / +1` 股，参数是种子规则。
- 信号在桶关闭后计算。覆盖不足、盘口过期、锁盘、买卖交叉或平均价差超过
  配置上限时保留最新已落盘目标和原决策时间。模板的平均价差上限为 30 bps。
  目标是策略信号，单位为股。

## 构建和安装

在本地的 `arbmm` 工作树构建并打包。在目标机解包后先核对
`SHA256SUMS`。包内包含 Rust 二进制、模板和环境本地运行脚本。

```sh
cargo build --release --locked --features us-stocks --bin cta-us-stocks
scripts/package_us_stocks_01.sh /tmp/us-stocks-01.tar.gz
```

首次安装的环境目录为 `~/us-stocks-01`。把源数据包的 `kcat.conf` 和
`ca.pem` 放到 `config/kafka-l2/` 并设置私有权限。Kafka 配置中的
`ssl.ca.location` 相对 `kcat.conf` 解析。覆盖安装时保留已有
`config/us_stocks_01.json`、`config/kafka-l2/`、`config/postgres.env`
和 `data/`。从合并 L2 主题升级时，把 `kafka_topic` 改为
`l2_topic_prefix`，再加入 `kline_topic_prefix`，值为 `ib-md-trades-1m-prod`。

在 `config/postgres.env` 设置 `US_STOCKS_PG_URL` 并限制文件权限。systemd 单元
会读取该文件，手工运行时把同一变量导出到进程环境。可使用本机 PostgreSQL Unix
套接字或受信网络连接。写入任务自动创建 `us_stocks_position_snapshots`，
也可由数据库管理员先执行部署包里的 `sql/position_schema.sql`。下单侧可用部署包里的
`proto/position_snapshot.proto` 生成 gRPC 客户端代码。

```sh
cd ~/us-stocks-01
sha256sum -c SHA256SUMS
./scripts/us_stocks_01_process.sh check
./scripts/us_stocks_01_process.sh preflight
./scripts/us_stocks_01_process.sh install-service --execute
./scripts/us_stocks_01_process.sh start --execute
```

`preflight` 在有行情时验证所需品种的实时双边盘口，并读取当前目标
账本检查其归属。它只读取市场数据和本地文件。使用同一个环境脚本的
`status` 和 `stop --execute` 查看和停止服务。`US_STOCKS_CORE` 或
二进制的 `--core` 可把计算线程绑定到指定 CPU。

### us_dev 实例

`us-stocks-01` 已在 `us_dev` 部署。服务账号为 `us_stocks_01`，环境目录为
`/var/lib/us-stocks/us-stocks-01`。当前用户服务已停用并关闭开机自启。
HTTP 与读取仓位的 gRPC 共用 `0.0.0.0:19431`。
仓位写入本机 PostgreSQL 的 `us_stocks_01` 库，通过 Unix 套接字使用同名数据库角色。

## 分钟仓位表和 RPC

`GET /` 是仓位页面，HTTP 默认监听 `127.0.0.1:19431`。时间字段用 UTC
Unix 微秒。每次封桶更新一张包含启动名单全部合约的内存仓位表。
网页的 `/pb` 提供逐字段中文注释和对接说明，`/position_snapshot.proto`
提供生成下单侧 gRPC 客户端用的同一份协议文件。

一分钟 K 线和仓位采用同一个 `bar_end_us` 对齐闭合区间
`[bar_end_us - 60 秒, bar_end_us)`。当前策略仍从 L2 计算信号。

观察表的 `target_shares` 是绝对带符号股数。字段缺失表示尚无目标，
显式 `0` 表示空仓。沿用旧目标的行保留原 `decision_us`，并标记
`ready=false`。整表的 `ready` 表示所有配置行均就绪。

- `GET /state` 返回目标、每个合约的 Kafka offset、最新行情时间、封桶因子和就绪状态。
- `GET /factors` 返回每个合约的最新因子桶，含时间覆盖率和因子就绪状态。
  最近一轮封桶结果同时写入 `data/factors.json`。
- `GET /targets` 的 `positions` 按完整合约标识索引，包含
  `target_shares` 和 `decision_us`。按 `position_ready` 判断各合约是否有
  当前可用的目标。尚未形成首个有效信号时该合约没有目标，已确认目标从
  `data/targets.json` 原子快照恢复。
- `GET /api/positions` 返回分钟观察表、PG 状态和最近 24 次已落库变更。

### 下单侧读取

执行侧调用 `us_stocks_position.PositionSnapshots/GetLatest`，发送空请求。
首张表生成前返回 `UNAVAILABLE`。HTTP `GET /api/positions` 的
`snapshot` 提供同一张表。执行侧可按 `(strategy_name, bar_end_us)` 去重，
只接纳新的、整表 `ready=true` 的目标。订单和成交由执行侧管理。

## PostgreSQL 变更历史

目标股数或已建立目标的合约名单发生变化时，后台任务把当分钟的完整表写入
PG。股数保持不变的有效分钟表继续更新页面和执行侧。
写表键为 `(strategy_name, bar_end_us)`，重复补写校验内容一致。

内存仓位表先供页面和下单侧读取。磁盘线程随后将变化写入本地
`data/position_outbox/`，PG 线程按序写入并清理确认的待写文件。PG 连接失败时
持续重试，由页面显示待写数量。重启时恢复目标和最近一次磁盘确认的变更基线。

## 逐股 K 线、B/S 和理论净值

- `/` 显示当前仓位和已入库的变更。选 `/kline` 查看单只股票的分钟 K 线及 B/S，
  `/nav` 查看组合理论净值。图表可选择最近 1、7 或 30 天。
- K 线任务首次从各主题最早保留的 offset 回填到同一 PostgreSQL 的
  `us_stocks_minute_klines`，之后接着读取实时数据。重启从数据库保留的 offset
  续读。按 `(instrument, bar_end_us)` 更新行情，K 线和消费进度在同一事务提交。
  OHLC 为未复权美元价格，`volume_ib` 保留 IB 原始成交量单位。
- B/S 由有效目标相对上次目标的股数差决定。反手按完整差额标记，股数不变的分钟
  无新点。图上点位对齐信号所属 K 线，信号表显示该分钟收盘价。若缺对应 K 线，
  信号仍在表中保留，价格留空。
- 理论净值借鉴 CTA Manager 的执行与估值分离口径，在本服务内部计算。窗口起点用
  此前最后一张已发布的仓位表与最后有效收盘价建立虚拟库存，窗口前持仓不计期开费用。
  窗内目标从发布时间向上对齐，按首个可用完整分钟的开盘价估算成交。同一开盘可
  执行的多条目标取最新。持仓按各分钟收盘价估值，并从现金扣除配置中的名义成交额
  费率。缺起始价格时等待行情，缺某分钟价格时曲线保留空点。
- 将 `nav_initial_equity_usd` 和 `nav_fee_bps` 设为所需理论起始资金与费率，
  模板为 100,000 美元和 0 bps。净值随查询窗口归一，标的币种均为美元。
