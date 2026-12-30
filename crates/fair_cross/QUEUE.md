# 卫星所 Maker 入队行情窗口

同一笔挂单从看到机会到进入订单簿，盘口可以变好，也可以变差。这个模块把订单与当时能看到的原始事件放在一起，供 FIFO 和后续独立研究读取。模块没有为竞争强度、失衡修复或机会好坏预设系数、标签和阈值。

```text
本地决策 place / amend  ── 保存该价位的发单快照，开始记录本所 BBO 与逐笔
                          │
交易所 New 事件时间 ──────┤ 用来定位入队前最后一张可用盘口
                          │
本地收到 New ─────────────┼─ 交付当时可见的原始窗口，初始化 FIFO
                          │  已经送达的入队后逐笔可补算，不能补发历史动作
首张后续 BBO 到达 ────────┴─ 缺后续盘口时补交增量，保留 New 当时的边界
```

## 需要区分的时钟

| 字段 | 来源和含义 |
|---|---|
| `sent_us` | 策略生成这次报单或改价的本地时间，等于该次 `key.time_us`。交易日志另存 `intent.at`，表示交给 IPC 发送前的打点 |
| `entry_us` | 新版本首次确认的 `OrderUpdate.event_time()`。Bitget 优先取 `updatedTime/uTime`，Gate 取 `update_time_ms/update_time`。两所原始字段通常为毫秒，统一转成微秒。它是入队时刻的代理，不能据此恢复撮合引擎内部的逐笔顺序 |
| `ack_us` | 本地处理该版本 New 的时间。由此确定可见前缀 `events[:at_ack]` |
| `as_of_us` | 本次窗口交付时的本地时间。追加记录不得回写前一次交付 |
| `source_us`、`visible_us` | 行情的交易所时间与策略观察时间。发单快照的可见时间取本次采样时刻 |

每个标的用既有的 Bitget、Gate 两个订单槽直接定位。每槽复用一个 64 条事件的固定环形缓冲，只有新单或改价在途及等待本版本首张后续盘口时写入。满时标记 `overflow`，不会覆盖正在估计的入队依据。行情中断、异价、时钟不可信分别保留 `gap`、`off_level`、`time`。缺少同一价位的 L1 时不能把队前量当作零。未收到 New、IOC、只查到状态或首报已经成交的版本不能用于这一类入队还原。

## 如何读一笔订单

用原始 `from_key` 关联报单理由，使用 `run / asset / venue / order / version` 区分生效版本。改价的命令键保留发出时版本，`evidence.version` 是确认后版本。重复 New 不会重置队位。原始行情按本地到达顺序排列。

| 位置 | 可取得的原始数据 |
|---|---|
| `events[0]` | `submit`，决策使用的双侧一档快照 |
| `events[window.before]` | 最后一张早于 New 所在毫秒的盘口。发单前已看到的快照具有确定先后关系，可作为初值 |
| `events[window.after]` | 首张严格晚于 New 所在毫秒的盘口，可能已包含自身数量。尚未收到或订单先结束时索引为空 |
| 窗口内所有 `bbo`、`trade` | 两侧价格与数量、逐笔方向价量和两套时钟。同毫秒事件也保留，供后续研究自行取舍 |

例如，发单看到买一 10 份，New 前最后一档是 14 份，确认时已看到 20 份。若买一价格始终相同，入队初值取 14 份，观察到的前量净增为 4 份。20 份中的补量可能排在自己身后。仅有 L1 无法把净增精确拆成挂入、取消和撮合，或辨认每张委托的队位。

## 读取与扩展

1. 策略内每处理完一条私报或本所 BBO，可用 `take_queue_window(venue)` 取得本次交付。按 `0..window.count` 调用 `queue_event(&record, i)` 读取该版本的事件。窗口是有界视图，过期索引返回空值。新增因子可以读同一个窗口，必须按各自的 `as_of_us` 生效。
2. 限时运行通过现有单写者通道交给冷线程记录 `queue_window`。每批最多 8 条，`offset` 表示本批首条在整个窗口中的位置。`supplement=false` 只包含 New 时的前缀。若需要后续数据，`supplement=true` 只追加从 `at_ack` 起的增量。行情和交易路径均不等待窗口补齐。记录通道余量不足时跳过可选采样，并累计 `queue_dropped`。若前缀被跳过，对应增量也会跳过。核对覆盖率时也应检查这个计数。
3. 离线使用 `python3 scripts/fair_cross/queue_windows.py trial.jsonl > windows.jsonl`。读取器核对原报单键、版本、分块顺序、时间和盘口位置。每次交付输出一个独立快照。同版本的补充记录不能重复计为另一笔订单。`origin` 取 `intent`、`preview`、`replay`，分别对应交易指令、本地模拟确认和文件回放。
4. `queue_fill` 是父单队前量接近、到达队首、越过队首等观察。它只用同价反向成交推进，保留首次和跟进的区别。`past_front` 是超过估计队前量的公开成交量。只有私报或确认查单可以写入仓位。深度、预挂数量、预挂价值仍由[执行与保护逻辑](DECISIONS.md)判断。

## 本地演练

从工程根目录运行。文件中的 `report` 事件用 `input.venue_event_us` 指定交易所时间，外层 `now_us` 表示本地收到的时间。旧文件省略前者时沿用本地时间，不能用于判断两个频道的相对延迟。演练只读取本地文件。

```bash
target/debug/pre_trade --fair-cross replay --plan scripts/fair_cross/sizing_plan.json \
  --tape scripts/fair_cross/sizing_tape.jsonl --run-id 42 > replay.jsonl
python3 scripts/fair_cross/queue_windows.py replay.jsonl > windows.jsonl
```

[双时钟测试](../../scripts/fair_cross/test_queue_windows.py)构造了发单量 3、入队前显示量 6、收到后续盘口时显示量 17 的例子。入队阶段的短窗口只记录至 New 当时或补到首张后续 BBO。研究更长时间的修复路径时，可按场所、标的和时间与连续行情关联。后续盘口缺失不能当成没有修复。

实现见 [EntryBuffer](src/queue/entry.rs)、[Fifo](src/order_value.rs)、[订单回报](../../src/strategy/fair_cross_strategy/reports.rs) 和 [离线读取器](../../scripts/fair_cross/queue_windows.py)。
