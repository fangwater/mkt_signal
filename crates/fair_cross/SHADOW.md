# Fair Cross 行情与订单联调

[配对、库存与收益](PAIR.md) · [交易策略](STRATEGY.md)

`fair_cross --pricing` 订阅已存在的公开行情。结束后，`pre_trade --fair-cross shadow` 在本地按原时钟读取逐帧行情、盘前规则、费率和有限期的账户核验，经过策略、风控和交易编码器。它没有交易或查询发布端。每个动作立即收到一条模拟账户回报，不模拟成交。

```mermaid
flowchart LR
    P["tf_mkt / bn + cross"] --> F["fair_cross 定价探针"]
    F --> T["逐帧行情与退出统计"]
    T --> C{"FairPrice 输入"}
    H["可选的 5 日先验"] --> F
    U["online 当日冷启动"] --> F
    C -->|当天模型可用| R["100 ms 定价 + 分所 Basis + 可选调整"]
    C -->|显式 intraday| D["当日在线校对 + 分所 Basis"]
    R --> S["StrategyManager / FairCrossStrategy"]
    D --> S
    A["三所 GET 空仓核验"] --> G["FairPortfolio"]
    B["合约规则、账户费率、限频"] --> G
    S <--> G
    S --> E["OrderManager + WS 编码自检"]
    E --> L["64 B from_key、因子、数量和原因"]
    E --> M["即时模拟 ACK，零成交"]
    M --> S
```

## 当日冷启动、可选先验与归档补算

- 默认读取探针产生的 100 ms 主预测、分所 FairPrice 和可用的买卖方向调整。探针显式设置 `"online": true` 后直接使用实时 Online Ridge，不需要五日先验。在线配置不能同时给出 `center` 或 `baseline`。没有启用在线模式且未给出先验时，状态为 `missing_prior`。16 ms 记录覆盖，用于单独评估短时变化。
- `--intraday` 仅接受未产生正式预测的流。沿用 Binance 12 个 Micro Trend 输入、2 个跨合约输入、Ridge 0.025、30 分钟半衰期。两个预测头独立从空矩阵开始，分别收满 256 条成熟标签后才输出。实时在线入口也采用相同的 256 条门槛和更新次序。该模式未加载 Spot 和美股 SIP 调整。
- 中心标签从每帧 Binance 合约 BBO 可见时刻向后 100 或 16 ms。同源毫秒按末帧替换未成熟起点。源时间严格越过终点才结算，最长等待 2 秒，终点价最长 500 ms。卫星所和 Spot 触发沿用中心的原始时间与预测。`--intraday` 根据 `bn_seq` 区分新的预测与复核。历史归档若只保留合并行，无法从这些行还原同毫秒的中间状态或两帧之间的卫星所动作。
- 分所 Slow Basis 使用最近 15 个已结束分钟。Online 默认至少 12 个有效配对，[限时测试](TRIAL.md)生成的配置默认只需 1 个，Fast Basis 连续预热 10 秒。直接使用采集端输出的 Basis。盘口超过 500 ms 时禁止按这一档新报。时钟检查在行情推动下按至少 10 ms 的间隔执行，受行情间隙影响。

## 数据与权限

1. 每次采集在新的私有目录保存原发布表 `symbols.json`、标准输出 `market.jsonl` 和错误输出 `market.log`。目标来自当日交易清单，保留完整资产表序号。输出丢失、目标或截面成分不符、序列断开、时间倒退、行数不符都会导致校验失败。跨所流中被行情层剔除的无效消息单独报告。
2. [shadow_account.py](../../scripts/fair_cross/shadow_account.py) 默认只打印 dry-run。显式 `--read-account` 只发固定 GET，依赖已绑定的交易环境及 `trade_engine.toml`。加 `--specs` 获取规则。脚本只引用原工具的签名函数。账户、规则文件按同机时间落盘并以 0600 保存，禁止写入仓库。费率由 [account_fees.py](../../scripts/fair_cross/account_fees.py) 按原生代码核对。
3. 核对 Bitget UTA 单向、Gate UA 单向和 Binance RX 组合的 NET 模式、仓位、普通订单和保证金，核对 Gate 和 RX 条件单以及 Bitget UTA 的 `unfilled-strategy-orders`。Bitget 的可用保证金估值取同帧有效权益扣初始保证金。缺任一字段为未知。首轮检查仅支持空仓。只读回放不证明转账状态和私有连接健康。
4. [shadow_plan.py](../../scripts/fair_cross/shadow_plan.py) 将读取完成时刻作为生效点，从最早请求或 Gate 快照时间中取更早者开始计 60 秒，超时后重新禁开。仅本地构造的 `flat_shadow` 假设 WS 健康、查询恢复、双向可开及无转账。观察面板 `reconciled=false` 不能作为输入。单一 REST 检查不能给生产授予权限。
5. 数量按总本金上限 6,000、杠杆 3 倍、单标的同方向 1% 预算、25% 切片进行演练。以 Gate 规格快照的 mark 换算参考单位，实际可用本金缩放后向下对齐交易所最小量和步长。L1 承接最多取一半，再受在途、库存、净敞口、分所杠杆和保证金约束。参考 IM 不低于三分之一，MM 取 5% 和 Gate 合约维护率中较高者。此处未使用当日 ERC 参数或三所真实分档强平表。Gate 的 COPPER、NATGAS 通过 XCU、NG 别名报撤、查单及接收私报，详见[执行路由与私报](EXECUTION.md)。

## 从归档运行

在仓库根目录使用已闭合的文件。示例中 `D` 指向受限归档目录，`DAY` 是采集机 UTC 日期，`RUN` 是独立演练编号。核验文件按时间升序排列，规格和费率须早于核验。带有实时 `online` 预测的归档直接读取，不能再追加 `--intraday`。仅对旧的无预测归档显式选择补算。

```bash
umask 077
python3 scripts/fair_cross/shadow_plan.py --day "$DAY" \
  --symbols "$D/symbols.json" --fees "$D/fees.json" --specs "$D/rules.json" \
  --accounts "$D"/snapshot-*.json --output "$D/plan.json"
target/release/pre_trade --fair-cross shadow --plan "$D/plan.json" \
  --prices "$D/market.jsonl" --market-log "$D/market.log" --fees "$D/fees.json" \
  --rate-limits scripts/fair_cross/rate_limits.json --run-id "$RUN" > "$D/actions.jsonl"
```

要复核 [45 U 限时试跑](TRIAL.md)，给建计划的 `shadow_plan.py` 加上 `--trial-budget`，给回放进程加上 `--trial-seconds 900 --trial-max-entry 45 --budget-residuals`。前者采用 75% 切片、分所毛仓 60 U、杠杆 1 倍及全额 IM/MM 压力。后者限制首腿、单组和时窗，并校验 5 U 尾量预算。用 `--require-exit-grid` 替换 `--budget-residuals` 可复现旧的逐格退出限制，两项互斥。回放只模拟 ACK，成交后的累计与退出需另外注入订单回报测试。只改首腿上限会被原来的 25% 切片继续限制。

原 15 U 对照保留参考计划，传 `--trial-seconds 900 --trial-max-entry 15`。两档都可在离线回放中省略两种附加筛选检查仅满足整单门槛的候选。实单入口始终使用尾量预算。实际覆盖时长最多为有效时窗与归档的交集。输出的 `complete` 代表归档闭合，另需用 `last_event_us` 核对是否覆盖整个 `trial_window_us`。

按相同参数再跑一次到 `repeat.jsonl`。两次都要成功退出，最后一行须有 `complete=true`。运行以下核验。

```bash
python3 scripts/fair_cross/shadow_report.py --actions "$D/actions.jsonl" \
  --repeat "$D/repeat.jsonl" --output "$D/review"
```

每个动作带有 64 字节 FCK 的十六进制表示、报单起源、修订号、触发原因、数量、盘口和来源时钟。定时撤单的 `from_book=false`，保留最后所见盘口的时间。实时在线模式写出 `online_terms_bp`，归档补算用同一套权重计算当时的 14 项贡献。核验先检查每个进程内部的订单号和生命周期，再按首次报单的决策号对齐，逐项比较两轮结果。`eligible` 是定价和账户窗口的交集，后面还有信号、数量及限频检查。

## 可选的下一交易日先验

[shadow_prior.py](../../scripts/fair_cross/shadow_prior.py) 依赖 NumPy。每个历史目录包含同一天的三个原始文件。时段必须由研究员按目标市场给定，使用 UTC，历史和目标使用相同时间段，不能跨日。采集需覆盖时段两端。例中五个目录是已选择的合格交易日，工具不推断节假日或夏令时。

```bash
python3 scripts/fair_cross/shadow_prior.py --day "$DAY" --session "$BEGIN" "$END" \
  --symbols "$D/symbols.json" --history "$D1" "$D2" "$D3" "$D4" "$D5" \
  --output "$D/prior"
```

逐标的取之前最近五个有共同双窗口样本、合约与截面成分匹配的不同日期。每标的日均匀取至多 15,000 个候选决策时点，按双窗口共同有效样本计算两个目标的交叉积及 Gram 矩阵。对数收益裁至正负 10 bp。时间从数据读取，拒绝重复日、当日和未来日。缺失原因写入 `eligibility.json`。无合格标的时不生成 `pricing.json`。合格时只生成 Binance 中心的 Shadow 配置，需另行核对时段、样本量、Spot 和 SIP 配置及适用范围。不能将归档改日期后当成当前模型。

## 订单回报和未验证范围

`pre_trade --fair-cross replay` 支持 `private.frame_hex` 的 BasicAccount 订单事件和 `query_result.payload_hex` 的 QueryEngine 响应。演练时收到的 ACK 先序列化到相同的账户协议再分发到策略。订单回报时间在原生包中为毫秒，策略使用微秒。查询仅推进已经发起、场所及订单归属匹配的未决状态。暂查不到和错误响应保留预占。完整重传的同一终态不会重复释放。

[限时实单](TRIAL.md)单独使用交易 IPC 与私有回报。验证每条真实路线需要相应的订单和累计成交记录。即时模拟 ACK 不能证明订单在交易所能及时撤回，零成交无法估计胜率、损耗或净收益。
