# mkt_us_sip：美股 L1 行情

从 Alpaca 收美股 SIP 全市场最优报价（NBBO）和成交，通过 IPC 和 ZMQ 发布 `UsStockSipMsg`。
部署在 jp-meta 的 `~/mkt_us_sip`，没有延迟要求，不绑核，运行在 CPU 0–5。

```bash
~/mkt_us_sip/scripts/start.sh
~/mkt_us_sip/scripts/stop.sh
python3 ~/mkt_us_sip/scripts/sub.py tcp://127.0.0.1:6321 trade/   # 查看实时数据
```

参数在 `env.sh`（模板 `scripts/mkt_us_sip/env.sh.example`），改后重启生效。

## 消息 `UsStockSipMsg`

固定 96 字节、小端、无填充，IPC 和 ZMQ 相同。定义在 `src/mkt_us_sip/msg.rs`，Python 格式 `<IBcHQ16s3q4dcc4scc`。

| 偏移 | 字段 | 类型 | 含义 |
|---|---|---|---|
| 0 | `msg_type` | u32 | 固定 1020（`MktMsgType::UsStockSip`） |
| 4 | `kind` | u8 | 1 报价，2 成交 |
| 5 | `tape` | 字符 | 上市地：A 为 NYSE，C 为 Nasdaq，B 为其他 |
| 6 | `flags` | u16 | 见下表 |
| 8 | `seq` | u64 | 全部消息共用的计数，重启归零；收全部时跳号就是丢了消息 |
| 16 | `symbol` | 16 字节 | 美股代码，如 `BRK.B`，不足补 0 |
| 32 | `sip_ns` | i64 | 行情自带时间，纳秒。文档没有说明是 SIP 时间还是交易所时间 |
| 40 | `recv_us` | i64 | 本地收到时间，微秒 |
| 48 | `trade_id` | i64 | 成交编号；报价为 0 |
| 56 | `bid` | f64 | 买一价；成交时为成交价 |
| 64 | `bid_size` | f64 | 买一量；成交时为成交量。单位是股 |
| 72 | `ask` | f64 | 卖一价；成交时为 0 |
| 80 | `ask_size` | f64 | 卖一量；成交时为 0 |
| 88 | `bid_exchange` | 字符 | 买一所在交易所；成交时为成交交易所（D 为场外） |
| 89 | `ask_exchange` | 字符 | 卖一所在交易所 |
| 90 | `conditions` | 4 个字符 | SIP 原始条件代码，不足补 0 |
| 94 | `inferred_side` | 字符 | 推断的成交方向：`B` 主动买，`S` 主动卖，`N` 不判；报价为 0 |
| 95 | `side_basis` | 字符 | 依据：`Q` 按报价，`T` 按上一个不同的成交价；不判和报价为 0 |

| `flags` | 含义 |
|---|---|
| 1 | 买一不低于卖一（锁定或交叉） |
| 2 | 报价条件不是常规 `R`；或该成交不更新最新价（迟报、均价、官方开收盘价等） |
| 4 | 不足一手的成交 |
| 8 | 场外成交（FINRA 上报） |

## 推断方向 `inferred_side`

SIP 不提供成交方向，这是本进程按 Lee-Ready 规则的估计（`src/mkt_us_sip/side.rs`），准确率没有验证过：

1. 场外成交（`flags` 8）和不更新最新价的成交（`flags` 2）为 `N`，也不参与后续比较。
2. 成交价高于当时买一卖一中间价为 `B`，低于为 `S`。
3. 等于中间价，或当时没有有效报价（一侧为空、买一高于卖一）时，与上一个不同的成交价比：高为 `B`，低为 `S`，没有可比的为 `N`。

先后按到达顺序。断线后清空状态，重新开始。

## 发布

- IPC：iceoryx2 服务 `mkt_us_sip`。
- ZMQ：PUB 绑定 `MKT_US_SIP_ZMQ_BIND_IP`:`MKT_US_SIP_ZMQ_PORT`，默认 `127.0.0.1:6321`；IP 留空则不开。没有鉴权，能连到该地址的人都能订阅。
- ZMQ 每条两帧：topic 和 96 字节消息。topic 为 `quote/AAPL/` 或 `trade/AAPL/`，订阅空串收全部，结尾的 `/` 避免 `A` 匹配到 `AAPL`。
- 每个 ZMQ 订阅者最多积压 20 万条，超过后只丢给它的消息。

## 加减标的

清单以 jp-meta 本机 Redis 的集合 `us_sip_symbols` 为准，每 5 秒读一次。有变化时在原连接上加订或退订，不重启、不断线，约 10–20 秒生效。

在 172.16.30.42 上执行，同时更新 Kafka 节点（见 `docs/us_stock_kafka.md`）：

```bash
scripts/us_stock_kafka/symbols.sh add XLF IBB
scripts/us_stock_kafka/symbols.sh remove XLF
scripts/us_stock_kafka/symbols.sh show
scripts/us_stock_kafka/symbols.sh candidates   # Binance 有合约但还没加的美股
scripts/us_stock_kafka/symbols.sh sync         # 直接改过 Redis 后，同步到 Kafka 节点
```

- `add` 要求该代码最近 10 天在 Alpaca 有成交，否则不改。
- `candidates` 用 `gen_symbols.py`，按最近 10 天逐小时收盘价与 Binance 合约核对：中位数偏差超过 2% 或共同小时不足 8 个的不列出。
- Redis 读不到、集合为空或含非法代码时，沿用当前清单。
- `config/us_symbols.json` 是上次清单的副本，只在启动时读不到 Redis 才用。
- 断线重连先订阅启动时的清单，约 10 秒后补齐之后的改动。

## 数据来源

- `wss://stream.data.alpaca.markets/v2/sip`。每个账户通常只允许一条连接，所以没有双路，断线期间会缺数据；同一账户也不能在别处再连 SIP，否则报 406。
- 时段（美东）：04:00–20:00，以及 2026-12-06 起的夜盘 21:00–04:00；20:00–21:00 停。
- 安静时段没有数据是正常的：每 10 秒重发一次订阅确认连接，75 秒没有任何回应才重连。
- 数量单位是股（Alpaca 2025-11-03 起由整手改为股，其流式文档仍写整手）。
- 一侧为空的报价不发布，计入 `invalid`；成交更正和撤销只计数（`revised`）。没有订阅停牌和涨跌停带。
- key 放在 `alpaca.env`（权限 600），不写入 pmdaemon 配置。

日志每 30 秒一行 `mkt_us_sip_stats`。`delay_us` 是行情自带时间到本地收到；`silent_tickers` 是启动后还没有任何消息的代码数。

联调：设 `ALPACA_STREAM_URL=wss://stream.data.alpaca.markets/v2/test`，代码表写 `{"AAPL":"FAKEPACA"}`，加 `--test` 发布到 IPC `mkt_us_sip_test`。
