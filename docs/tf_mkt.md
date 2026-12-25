# tf_mkt：TradFi 跨所行情

三个只收行情的进程，不接账户、不下单。部署在 jp-meta 的 `~/tf_mkt`。

| 进程 | 核 | 数据 | IPC |
|---|---|---|---|
| `tf_mkt_bn` | 42 | Binance USDT 合约（JSON）、现货（SBE），并计算基础因子 | `tf_mkt/bn` |
| `tf_mkt_cross` | 43 | Bitget、Gate（SBE）、Bybit（JSON）USDT 合约 | `tf_mkt/cross` |
| `mkt_us_sip` | 0–5，不绑核 | 美股 SIP 全市场最优报价和成交（Alpaca），见下文 | `mkt_us_sip`，另有 ZMQ |

- `tf_mkt_*` 每条流走两路连接，源 IP `172.31.46.92` / `.93`，按更新 id 去重，先到先发。
- 消息是定长的 `TfMsg`（`src/tf_mkt/msg.rs`），报价和成交共用；数量已换算为标的数量。
- 接收路径没有动态内存分配（`tests/tf_mkt_no_alloc.rs` 会检查），JSON 为手写字节扫描。
- 日志由另一个线程格式化和写出，跑在 CPU 0–5。队列满时丢日志，不阻塞行情。

## 操作

```bash
~/tf_mkt/scripts/start.sh [tf_mkt_bn|tf_mkt_cross|mkt_us_sip]   # 默认只启动前两个
~/tf_mkt/scripts/stop.sh  [tf_mkt_bn|tf_mkt_cross|mkt_us_sip]
```

三个都停止时，`start.sh` 会重新生成 `config/symbols.json`；生成失败则沿用旧表。
`asset` 编号是该表中的位置，所以所有进程必须用同一份表；更新清单要一起重启。
运行参数在 `env.sh`（模板 `scripts/tf_mkt/env.sh.example`）。Binance 现货 SBE 的 key 只由 `run.sh` 读取，不写入 pmdaemon 配置。

## 美股 `mkt_us_sip`

- 数据来自 Alpaca `wss://stream.data.alpaca.markets/v2/sip`，消息仍是 `TfMsg`，`asset` 编号与另外两个进程相同，`venue=5`，`symbol` 为美股代码。
- 只订阅 Binance 有合约的美股。代码表 `config/us_symbols.json` 由 `gen_us.py` 在每次启动时生成：最近 10 天逐小时收盘价与 Binance 合约对比，中位数偏差超过 2% 或共同小时不足 8 个的不收。
- 每个账户通常只允许一条连接，因此没有双路，断线期间会缺数据；同一个 key 也不能在别处再连 SIP，否则报 406。
- key 放在 `MKT_US_SIP_KEY_FILE`（权限 600），只由 `run.sh` 和 `start.sh` 读取。
- 覆盖时段（美东）：04:00–20:00，以及 2026-12-06 起的夜盘 21:00–04:00；20:00–21:00 停。
- 安静时段没有数据是正常的：每 30 秒重发一次订阅来确认连接，75 秒没有任何回应才重连。
- 数量单位是股（Alpaca 2025-11-03 起由整手改为股，其流式文档仍写整手）。
- `send_us` 为 Alpaca 的 `t`；文档没有说明是 SIP 时间还是交易所时间，所以 `match_us` 填 0。
- 报价没有序号，`update_id` 填纳秒时间，不保证递增；成交的 `update_id` 是成交编号。`side` 恒为 0。
- 一侧为空的报价不发布，计入 `invalid`。停牌（statuses）和涨跌停带（LULD）没有订阅。成交更正和撤销只计数（`revised`）。

| `flags` | 含义 |
|---|---|
| 8 | 买一不低于卖一（锁定或交叉） |
| 16 | 报价条件不是常规 `R`；或该成交不更新最新价（迟报、均价、官方开收盘价等） |
| 32 | 不足一手的成交 |
| 64 | 场外成交（FINRA 上报） |

### ZMQ

PUB 绑定 `tcp://$MKT_US_SIP_ZMQ_BIND_IP:$MKT_US_SIP_ZMQ_PORT`（默认 `127.0.0.1:6321`，IP 留空则不开）。没有鉴权，能连到该地址的人都能订阅。

每条消息两帧：

1. topic：`quote/AAPL/` 或 `trade/AAPL/`。订阅空串收全部，`trade/` 只收成交；结尾的 `/` 用来避免 `A` 匹配到 `AAPL`。
2. `TfMsg` 原始内存，208 字节小端，与 IPC 完全相同。Python 格式 `<HHHBBiIQ16s5q4d24f`，示例见 `scripts/tf_mkt/us_sip_sub.py`。

每个订阅者最多积压 20 万条，超过后丢给它的消息，不影响本进程。`seq` 是全部消息共用的计数：订阅全部时跳号就是丢了消息，进程重启后从 0 开始。

联调用：`ALPACA_STREAM_URL=wss://stream.data.alpaca.markets/v2/test`，代码表写 `{"AAPL":"FAKEPACA"}`，加 `--test` 发布到 `mkt_us_sip_test`。

## 统计

每 30 秒一行 `tf_mkt_stats`，在 `~/.pmdaemon/logs/<进程>-error.log`：

- `inner_us`：撮合到交易所推送，即交易所内部延迟。
- `push_us`：交易所推送到程序收到，含两边时钟误差。
- `match_us`：撮合到程序收到，等于前两项之和。

- `handle_ns`：处理一帧并发布的时间。`handler_busy_pct`：处理占用的时间比例，看负载用它。
- `wins`：两路各自先到的次数。

## 时间字段口径

| 行情 | 撮合时间 `match_us` | 推送时间 `send_us` | 撮合口径的依据 |
|---|---|---|---|
| Binance 合约报价 / 成交 | `T` / `T` | `E` | 实测：成交时间在报价时间中出现 97%–100%，错开 7ms 的对照为 32%–42% |
| Binance 现货报价 | **没有，填 0** | `eventTime` | 官方 schema 只有事件时间；实测与成交撮合时间无一相同 |
| Binance 现货成交 | `transactTime` | `eventTime` | 官方 schema |
| Bitget 报价 / 成交 | `ts` / `ts` | `sts` | 官方写明撮合引擎时间；实测 100% 相同 |
| Gate 报价 / 成交 | `t` / `t` | `time` | 官方 XML：报价为 engine timestamp，成交为 trade created |
| Bybit 报价 / 成交 | `cts` / `T` | `ts` | 官方写明撮合引擎时间；按 seq 排序，1267 笔成交均落在前后报价之间 |

Binance 合约和 Bybit 的时间只有毫秒精度，拆出的两段各有约 1ms 的取整误差。
Bybit `orderbook.1` 每 10ms 推一次：报价的 `inner_us` 包含最后一次变化到下一次推送的等待，两次推送之间被覆盖的变化则看不到。

## Gate 服务器选择

Gate 域名背后至少有 15 台服务器，建连时间分约 0.4 / 1.3 / 1.9ms 三档，推送延迟的下限随之变化。
DNS 每次只返回其中一部分，因此进程自己探测并选择（`src/tf_mkt/servers.rs`）：

- 独立线程在 CPU 0–5 上每 5 秒解析一次域名，并对所有已知服务器做一次 TCP 建连，取约 2 分钟内的中位数排序。
- 有服务器快 0.3ms 以上并连续 3 轮成立才切换；切换后 5 分钟内不再为提速切换。当前服务器断开时立即换。
- 先建新连接，两条并行 3 秒后再关旧连接。两路始终选不同的服务器。
- 切换记录在日志中，格式为 `server 旧 -> 新 moved=true`；主动切换不计入 `disconnects`。

目前只对 Gate 启用。Binance 合约的 8 个地址都在最近一档，没有可选空间。

## 轮询方式 `TF_MKT_POLL`

`spin` 从不睡眠，`block` 无数据时睡眠，`ab` 每 30 秒轮换以便在同一批连接上对比。
2026-12-24 06:41–06:55 UTC（美股闭市）对比，block 13 个窗口、spin 14 个窗口：
处理时间均值低 3%–20%，多数 p99 也更低；`push_us` 中位数基本不变，均值差异在误差内。
轮询时 CPU 8–11、16、34 上行情进程的占用没有明显变化，网卡丢包为 0。因此使用 `spin`。
