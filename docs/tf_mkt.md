# tf_mkt：TradFi 跨所行情

两个只收公开行情的进程，不接账户、不下单。部署在 jp-meta 的 `~/tf_mkt`。美股行情是另一个进程，见 `docs/mkt_us_sip.md`。

| 进程 | 核 | 数据 | IPC |
|---|---|---|---|
| `tf_mkt_bn` | 42 | Binance USDT 合约（JSON）、现货（SBE），并计算基础因子 | `tf_mkt/bn` |
| `tf_mkt_cross` | 43 | Bitget、Gate（SBE）、Bybit（JSON）USDT 合约 | `tf_mkt/cross` |
| 同进程 `tf_funding` 线程 | 0–5 | Bitget、Gate、Binance 合约资金费率和下次结算时间 | `tf_mkt/funding` |

- 盘口和成交各走两路连接，源 IP `172.31.46.92` / `.93`，按更新 id 去重，先到先发。
- 盘口和成交消息是定长的 `TfMsg`（`src/tf_mkt/msg.rs`），报价和成交共用；数量已换算为标的数量。
- 盘口和成交接收路径没有动态内存分配（`tests/tf_mkt_no_alloc.rs` 会检查），JSON 为手写字节扫描。
- 日志由另一个线程格式化和写出，跑在 CPU 0–5。队列满时丢日志，不阻塞行情。

## Funding 订阅

`tf_mkt_cross` 启动时按 `config/symbols.json` 中的原生合约代码订阅，包含 TradFi 和 Peer。Funding 与盘口共用标的表、进程和启停脚本。后台线程单独建连和解析，盘口线程无需解析 ticker、查询 HTTP 或等待费率。`--test` 发布到 `tf_mkt_test/funding`。

| 数据源 | 订阅与字段 |
|---|---|
| Bitget | 复用 `BitgetAdapter` 的 V2 JSON `ticker`，每条连接最多 50 个合约。读取 `fundingRate` 和 `nextFundingTime`。盘口使用 V3 SBE |
| Gate | 复用 `GateSbeAdapter` 的 `futures.tickers` 取费率。SBE 未提供结算时间，后台查询公开 USDT contracts 的 `funding_next_apply`。常规间隔 15 秒，结算前后 15 秒内间隔 2 秒。首次、换期或 15 秒内没有新 ticker 时可用同一响应的 `funding_rate` |
| Binance | 读取本机 `dat_pbs/binance-futures/derivatives` 的 `FundingRateMsg`，不重复连接 Binance |

[FundingMsg](../src/tf_mkt/funding.rs) 为 64 字节。`venue` 的 0、1、2 依次对应 Bitget、Gate、Binance，与 `TfMsg.venue` 的编号不同。`asset` 是公共表索引，必须同时校验原生合约名。`rate_bp` 是有符号 bp，`next_us`、`source_us` 为 UTC 微秒。Gate 的合约快照用本机收完响应的时刻，推送使用源消息时刻。相同来源、费率和结算时间在 1 秒内去重，变更立即发布。

每 30 秒输出 `funding [mapped,live,valid]`。三个数分别是映射数、启动以来收到过实时推送的合约数、已获得未过结算时间的费率数。`send_errors` 统计 IPC 发布失败。策略实际覆盖用 [Fair Cross 试跑摘要](../crates/fair_cross/TRIAL.md#funding-输入) 核对。

## 操作

```bash
~/tf_mkt/scripts/start.sh [tf_mkt_bn|tf_mkt_cross]   # 默认两个都启动
~/tf_mkt/scripts/stop.sh  [tf_mkt_bn|tf_mkt_cross]
```

两个都停止时，`start.sh` 会重新生成 `config/symbols.json`；生成失败则沿用旧表。
`asset` 编号是该表中的位置，所以两个进程必须用同一份表；更新清单要两个一起重启。
运行参数在 `env.sh`（模板 `scripts/tf_mkt/env.sh.example`）。Binance 现货 SBE 的 key 只由 `run.sh` 读取，不写入 pmdaemon 配置。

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
