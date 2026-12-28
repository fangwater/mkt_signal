# 美股 L1 的 Kafka 节点

10.61.10.32 上的独立单节点 Kafka，缓存最近 7 天的美股成交和报价，按 3 秒切片。目录 `/mnt/data/fanghaizhou/us-stock-kafka`。

| | |
|---|---|
| 地址 | `10.61.10.32:9092`，无鉴权；172.16.30.42 可以直连 |
| topic | `us-stock-sip`，1 个分区 |
| 保留 | 按切片时间 8 天（7 天加 1 天余量），最多 500 GB |
| PM2 进程 | `us-stock-kafka`（Kafka）、`us-stock-slice`（写入） |

## 消息

每 3 秒一条，内容是 `zlib(UsStockSlice)`，字段见 `scripts/us_stock_kafka/us_stock_slice.proto`。

- 周期编号和边界与 `crates/period_pbs` 相同，右端点属于本片。没有数据的时段也有切片，编号连续。
- Kafka 时间戳是切片结束时间，可以按时间定位；key 是周期编号。
- 一条消息含全部股票，Kafka 端不能按股票请求，要在读取后筛选。
- 前 5 个字段和成交字段与 `PeriodMessage` 一致，旧的读取代码能直接读成交。

```bash
python3 scripts/us_stock_kafka/read.py --from 2026-12-23T14:30:00+00:00 --symbol AAPL
```

## 报价压缩成挂单量和撤单量

每个价位一条 `QuoteFlow`：`add` 是新增量，`cancel` 是撤单量，单位是股。这是从最优报价推断的，不是真实委托：

- 同一价位按交易所分别比较：量的变化加上期间在该交易所该价位的成交，正数是新增，负数是撤单。
- 价格变好：新价位的量全部算新增。
- 价格变差：旧价位没成交的部分算撤单，新露出的价位不算新增。
- 某交易所在当前价位第一次出现时，不知道它之前有没有挂单，不计。
- 只看得到最优价，价位离开最优后的变化看不到。
- 有的成交比对应的报价晚到，会被算成撤单。抽查 1 分钟（NVDA）：1689 次价位消失中有 133 次（8%）如此。
- 场外成交和不更新最新价的成交不参与计算，但仍在 `trades` 里。
- 美东 20:00–21:00 停盘时清空，不跨交易日比较。

成交方向 `side` 的推断规则见 `docs/mkt_us_sip.md`。

## 写入进程

`us_stock_slice` 只用 Alpaca 历史接口：先回补，追上后每片结束 10 秒再请求，持续写入。它不占用 SIP 的唯一连接，也不依赖 jp-meta。

- 重启后从 topic 里最后一片接着写，中间缺的自动补上；先多读 10 分钟恢复当时的报价，不重复写入。
- 只有 topic 为空时才看 `US_SLICE_START`。
- 清单在 `config/us_symbols.json`，修改后自动生效。新加的股票从当前切片开始有数据，不补之前的。加减命令见 `docs/mkt_us_sip.md`。
- 事后被撤销的成交不写入；切片写入之后才撤销的不会改。
- key 在 `alpaca.env`（权限 600）。
- 日志：`~/.pm2/logs/us-stock-slice-error.log`，每分钟一行，`behind` 是落后的秒数。
