# cta-cn_futures-01 操作手册

本文说明国内期货 CTA 实例 `cta-cn_futures-01` 怎么操作：用面板或 HTTP 接口平仓、开关品种、改因子、调整品种合成、立即重算和新增品种。最后一部分是本次部署（含解除旧 v2 绑定）的步骤。

- 部署目录：`~/cta-cn_futures-01`
- PM2 进程：`cta-cn_futures-01`
- 接口地址：`http://127.0.0.1:19401`

## 1. 基本规则

- **一个品种一个仓位（v3，默认）**
  - 各因子仍按自己配置的频段计算，1h 因子用小时 bar，15min 因子用 15 分钟 bar。
  - 每根实时 1min bar 收盘时，以及任一频段决策或有人手动操作时，把该品种所有在交易频段的因子方向（-1/0/1）等权平均，再按品种合成阈值决定方向。
  - 持仓量 = 方向 × 品种手数。品种手数默认取各频段配置里的最大手数，所以 AP、LC 是 2 手，其他 1 手。
  - Manager 里每个品种只用一个成员 `<组>-summary`，例如 `cn-futures-01-rb-summary`。
  - 想恢复每个频段各自持仓，把该品种的 `aggregate.algorithm` 设为 `per_frequency`。
- **没有信号的仓位一律为 0**
  - 下线的品种、关闭或删除的频段，持仓按 0 平掉。
  - 被清零的 ledger 先归档到 `data/products/<品种>/archive/`，再写成空仓；重新上线从空仓开始。
- **手动操作立即推送**
  - 下线、改因子、重算、开关品种不等行情 live，立即推给 Manager。
  - 非交易时段提交的，Exec 在开盘后执行。
  - bar 收盘时的自动决策仍要求行情 live。
- **Manager 绑定自动完成**
  - 正在交易的频段（v3 下是 `<组>-summary`）自动在 Manager 里建 catalog 行并加入组。
  - 新组在本地没有 token 时自动生成 token，写到 `data/manager-tokens/`，权限 0600。
  - 已有 token 的组绝不重新生成，因为重新生成会让旧 token 失效。
  - 不再使用、并且 Exec 和 Manager 里都已归零的成员，会自动先停止再删除。组里始终保留至少一个正在使用的成员，下线品种的组不会被清空。
- **不会误平仓**
  - 某个成员在本地还有仓位、但 Manager 里还没绑定时，这个组的这一批不发送，等绑定完成后再发。
  - 否则 Manager 会把已绑定的成员清零、又丢掉新成员的仓位，等于把整个品种平掉。

## 2. 访问与鉴权

- **GET：** 可以直接调用，不需要 token。
- **POST：** 必须带 token：

```bash
T=$(cat ~/cta-cn_futures-01/data/config-access-token)
curl -H "Authorization: Bearer $T" -H 'Content-Type: application/json' ...
```

- **面板链接：** `http://127.0.0.1:19401/#access=<token>`，打开一次后 token 保存在浏览器里。品种页面是 `/products/<品种小写>/`。
- **接口清单：** `GET /api` 返回全部接口、用途和请求示例。

## 3. 接口一览

| 方法 | 路径 | 作用 |
|---|---|---|
| GET | `/api` | 接口清单和示例 |
| GET | `/api/config` | 读取整份配置，格式与 `POST /api/config` 的请求体相同 |
| POST | `/api/config` | 整份覆盖；请求里没有的品种下线，没有的频段删除；本实例没有的品种会被创建 |
| GET | `/api/products` | 品种列表：交易所、是否在线、页面路径 |
| GET | `/api/products/:symbol` | 单个品种：各频段配置、品种合成、实际品种手数、固定窗口 |
| POST | `/api/products/:symbol/factors` | 覆盖列出的频段（`null` 表示删除），也可以修改品种合成；本实例没有的品种会以下线状态创建 |
| POST | `/api/products/switch` | 上线（true）或下线（false）品种；下线即按 0 平仓 |
| POST | `/api/recompute` | 立即重算最后一根已收盘 bar；空请求体表示全部品种、全部频段 |
| GET | `/api/manager` | 自动绑定状态 |
| POST | `/api/manager/sync` | 立即对齐 Manager（无请求体） |
| GET | `/state`、`/targets` | 实例整体状态和推送目标 |
| GET | `/products/:p/state`、`/products/:p/targets` | 单个品种的状态和目标 |

写接口的公共字段：

- `recompute`：默认 `true`，写入后立即重算并推送；传 `false` 则只保存，等下一根 bar。
- `dry_run`：默认 `false`；传 `true` 只做校验，什么都不改。面板的"校验"按钮用的就是它。

### 3.1 频段配置格式

```json
{
  "enabled": true,
  "lots_per_rule": 1,
  "position_algorithm": "v2",
  "entry": {"factor_long_quantile":0.9,"factor_short_quantile":0.1,"nq_change_enabled":true,"nq_long_quantile":0.5,"nq_short_quantile":0.5},
  "exits": {"factor_exit_quantile_long":0.3,"factor_exit_quantile_short":0.7},
  "combination": {"open_long":0.5,"open_short":-0.5,"close_long":-0.2,"close_short":0.2},
  "rules": [
    {"factor":"baseline_075","sign":1,"NQ":"0.20/0.80"},
    {"factor":"baseline_075","sign":1,"NQ":"0.50/0.50","id":"baseline_075_breakout"}
  ]
}
```

- **可省略的字段：** `lots_per_rule`、`position_algorithm`、`entry`、`exits`、`combination` 都可以不填，不填就保持当前值。
- **规则：** `rules` 每次都整体覆盖。
- **`sign`：** 只能是 -1 或 1。
- **`NQ`：** 填 `"关"`、`"0.50"` 或 `"0.20/0.80"`。
- **`id`：** 同一个因子出现多次时必须给每条单独填 `id`。
- **v3 下：** 每个频段的 `lots_per_rule` 和 `combination` 不参与交易，只有各因子的方向参与平均。

### 3.2 品种合成格式（`aggregate`）

```json
{"algorithm":"v3","lots":2,"combination":{"open_long":0.5,"open_short":-0.5,"close_long":-0.2,"close_short":0.2}}
```

- `algorithm`：`v3`（默认）或 `per_frequency`。
- `lots`：不填就取各频段配置里的最大手数，取值范围 1 到 100。
- `combination`：作用于所有因子方向的平均值。高于 `open_long` 开多，低于 `open_short` 开空；持多时低于 `close_long` 平多，持空时高于 `close_short` 平空，先平再开。

## 4. 常用操作

面板和接口两种方式都可以，效果完全相同。

### 4.1 平仓 / 下线品种

- **面板：** 打开该品种页面，点"下线品种"，确认。
- **接口：**

```bash
curl -X POST -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  127.0.0.1:19401/api/products/switch -d '{"products":{"FU":false}}'
```

返回示例（`zeroed` 表示已按 0 清仓，旧 ledger 已归档）：

```json
{"products":{
  "FU":{"enabled":false,"strategy_group":"cn-futures-01-fu",
        "frequencies":{"1min":{"enabled":true,"trading":false,"result":"zeroed","target":{"SHFE:fu2701":0}}},
        "summary":{"algorithm":"v3","member":"cn-futures-01-fu-summary","lots":1,"direction":0,"target_lots":0,"contract":"fu2701"}},
  "SN":{"enabled":true,"frequencies":{"1h":{"result":"unchanged","target":{"SHFE:sn2701":0},"trading":true,"enabled":true}}}},
 "manager":{"state":"ok","synced_us":1796280821878,"added":{},"retired":{}}}
```

下线只平仓，因子配置保留。只想平掉某一个频段的话，把该频段设为关闭并保存（面板"策略开关 → 关闭"），或在接口里传 `"enabled": false`。

### 4.2 上线品种

- **面板：** "上线品种"。
- **接口：** `{"products":{"FU":true}}`。

上线后从空仓开始，并立即按当前信号重算一次，所以信号要求开仓的话会直接开。

### 4.3 修改因子

- **面板：** 进入品种页面，选择频段标签，修改因子 JSON 和参数后点"保存当前频段"。点"校验 JSON"只检查不保存。
- **接口：**

```bash
curl -X POST -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  127.0.0.1:19401/api/products/RB/factors -d '{
  "frequencies": {
    "1h":   {"enabled":true,"rules":[{"factor":"baseline_075","sign":1,"NQ":"0.20/0.80"}]},
    "5min": null
  }}'
```

请求里没列出的频段保持不变。返回中 `summary` 是品种仓位，也就是实际推送的目标；`frequencies` 下各频段的 `target` 是该频段单独计算的结果，只作参考。

### 4.4 修改品种合成（手数、阈值、v3 / 按频段）

- **面板：** 在"品种合成"区修改后点"保存品种合成"。手数留空表示自动。
- **接口：**

```bash
curl -X POST -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  127.0.0.1:19401/api/products/AP/factors -d '{"frequencies":{},"aggregate":{"algorithm":"v3","lots":2}}'
```

### 4.5 立即重算

- **面板：** "立即重算"。
- **接口：**

```bash
curl -X POST -H "Authorization: Bearer $T" 127.0.0.1:19401/api/recompute                 # 全部
curl -X POST -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  127.0.0.1:19401/api/recompute -d '{"products":["RB"],"frequencies":["1h"]}'
```

重算以最后一根已收盘 bar 为准，从该 bar 决策前的仓位重新算，所以重复调用结果不变。还在预热的频段返回 `warming`，未交易的频段返回 `disabled`。

### 4.6 新增品种

- **面板：** 点"添加品种"，输入品种代码（如 `SC`），页面会跳到新品种。
- **接口：** 对本实例还没有的品种调用 `/factors`（以下线状态创建）或整份 `POST /api/config`（按请求里的 `enabled` 决定）：

```bash
curl -X POST -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  127.0.0.1:19401/api/products/SC/factors -d '{"frequencies":{"1h":{"enabled":true,"rules":[{"factor":"baseline_075","sign":1,"NQ":"关"}]}}}'
```

系统会：

1. 确认品种代码有效，并确认主力合约服务能返回该品种；任何一项不通过都返回 400，什么都不改。
2. 以主配置为模板，写出 `config/cta_cn_futures_01_<品种>.json`。如果已有同名文件，旧文件改名为 `.replaced-<时间>` 保留。
3. 把新品种写入主配置的 `additional_products`。
4. 启动 worker。新品种先拉 120 天历史预热，在此之前目标为 0；预热完成后自动决策。

新品种配好因子后，再"上线品种"才会交易。上线后，自动绑定会在 Manager 里建组和成员、生成 token，并通知它推送。

注意：Manager 每个账户最多 32 个组、128 个成员。目前已用 28 个组，部署 v3 后是 59 个成员。

### 4.7 查看状态

```bash
curl -s 127.0.0.1:19401/products/rb/state | jq '{phase, summary, strategies, manager_publication}'
curl -s 127.0.0.1:19401/api/manager
```

## 5. 错误返回

所有接口都返回 JSON；出错时不改任何东西。

**请求体格式不对：** 返回 400，`detail` 写明具体字段或行列位置，`expected` 是该接口的正确示例：

```json
{"error":"malformed request body; nothing was changed",
 "detail":"unknown field `frequency`, expected one of `frequencies`, `aggregate`, `recompute`, `dry_run` at line 1 column 12",
 "endpoint":"POST /api/products/:symbol/factors",
 "expected":{"purpose":"...","body":{"frequencies":{"1h":{"enabled":true,"rules":[...]},"5min":null},"aggregate":{...},"recompute":true,"dry_run":false}}}
```

**内容不合法：** 返回 400，一次列出所有问题：

```json
{"error":"invalid request; nothing was changed",
 "violations":[{"product":"RB","frequency":"1h","reason":"rule baseline_075 has invalid NQ \"0.2/abc\": invalid float literal"},
               {"product":"ZZ","reason":"ZZ is not a known domestic futures product"}]}
```

**其他错误：**

| 状态码 | 原因 | 返回内容 |
|---|---|---|
| 401 | 缺少或错误的 token | `{"error":"缺少或错误的访问 token：...","hint":"send Authorization: Bearer <contents of data/config-access-token>"}` |
| 403 | 跨站请求 | `{"error":"cross-origin writes are forbidden"}` |
| 405 | 方法用错 | `{"error":"use POST /api/recompute","expected":{...}}` |
| 404 | 路径不存在 | `{"error":"no endpoint /api/...","endpoints":{...全部接口...}}` |

**部分执行失败：** 校验通过后，各品种独立执行。某个品种执行失败时，返回中它的位置是 `{"error": "..."}`，其他品种照常执行。

## 6. 本次部署（含解除旧 v2 绑定）

本次上线的内容：

- 控制接口（面板也改用它）
- 没有信号的仓位按 0 处理
- Manager 自动绑定和自动清理
- 手动操作立即推送
- 热加载新品种
- v3 品种合成
- 不会误平仓的推送保护

部署后只有 V 的仓位会变：现在 1min 和 5min 各多 1 手、共 2 手，v3 合成为 1 手，会卖出 1 手 v2701。其余 27 个品种仓位不变。旧成员的持仓会在 Exec 内部转给 `<组>-summary`，不会产生额外成交。

### 6.1 时间

`--preflight` 在收盘后、17:00 Market Replay 的历史数据任务跑完之前会失败（报 "HFQ archive is not current"）。所以要么在交易时段内部署，要么等 17:00 以后。

### 6.2 编译与备份

```bash
cd ~/mkt_signal && git log --oneline -1          # 应为本次要部署的提交
cargo build --release --bin cta-cn-futures
cd ~/cta-cn_futures-01
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
cp -a cta-cn-futures cta-cn-futures.bak_$STAMP
cp -a config config.bak_$STAMP
cp -a data data.bak_$STAMP
```

回滚时，二进制、配置和数据目录要一起恢复。原因是新版本写过的 ledger 会多出 `previous` 字段，旧二进制读到会拒绝启动。

如果 release 编译报 `viz_common::cqg_exec` 找不到，是构建目录里的旧源码快照导致缓存误判。执行下面这条，清掉本仓库所有本地 crate 的 release 缓存后再编译：

```bash
cargo clean --release $(cargo metadata --no-deps --format-version 1 | python3 -c "import json,sys;print(' '.join('-p '+p['name'] for p in json.load(sys.stdin)['packages']))")
```

### 6.3 修改配置

在 `config/cta_cn_futures.json` 的 `publication` 里加一行：

```json
"manager_login": "/home/fanghaizhou/.config/cn-futures-cta-manager/admin-login.env"
```

这个文件的权限必须是 0600，里面要有 `CN_FUTURES_ADMIN_USERNAME` 和 `CN_FUTURES_ADMIN_PASSWORD`。

不加这一行，自动绑定就是关闭的，新的 `<组>-summary` 成员不会在 Manager 里绑定。这时推送保护会让每个仍有持仓的组一直等待、不发送，这些组的目标都不会更新。所以要么加上这一行，要么启动前在 Manager 里手动加好全部 summary 成员。

### 6.4 停止、检查、启动

```bash
pm2 stop cta-cn_futures-01
cp ~/mkt_signal/target/release/cta-cn-futures ~/cta-cn_futures-01/cta-cn-futures
cd ~/cta-cn_futures-01 && source env.sh
./cta-cn-futures --config config/cta_cn_futures.json --check       # 28 个品种都没有 "off the roster"
./cta-cn-futures --config config/cta_cn_futures.json --preflight   # 全部品种预热通过
pm2 start cta-cn_futures-01
pm2 logs cta-cn_futures-01 --lines 100
```

### 6.5 启动后检查

1. `curl -s 127.0.0.1:19401/api/manager`：`state` 应为 `ok`，`added` 里列出 28 个 `<组>-summary`。
2. `curl -s 127.0.0.1:19401/state | jq '.products | map_values(.summary.target_lots)'`：与推演一致，AP 为 2，V 为 1。
3. Manager 页面：每个组都多了 `-summary` 成员并持有目标，旧的按频段成员目标为 0。
4. Exec 持仓归属（Manager `GET /api/native/sources/sh_dev_chuangyuan01_ctp/netting` 里的 `exec_ledger`）：旧成员的持仓已经转到 `-summary`；只有 V 有 1 手真实卖出。
5. 打开面板：确认品种列表、"品种合成"区，以及"立即重算"能正常使用。

### 6.6 解除旧 v2 成员绑定（本次手动）

前提：第 6.5 步的 1 到 4 项全部确认完成，也就是 summary 成员已经绑定、旧成员在 Exec 和 Manager 里都是 0。

不要在 summary 成员绑定之前删除旧成员。组被清空时，Manager 会把组连同它的 publish token 一起删除。

在 Manager 页面逐个处理下列旧成员：先"停止并清仓"，再"删除配置"。

```
cn-futures-01-1h            cn-futures-01-ag-15min      cn-futures-01-al-1h
cn-futures-01-ao-1h         cn-futures-01-ap-15min      cn-futures-01-ap-5min
cn-futures-01-bc-1h         cn-futures-01-bu-1min       cn-futures-01-cu-1h
cn-futures-01-fg-1h         cn-futures-01-fu-1min       cn-futures-01-hc-1h
cn-futures-01-j-1h          cn-futures-01-jd-5min       cn-futures-01-jm-1h
cn-futures-01-lc-1h         cn-futures-01-ni-1h         cn-futures-01-pb-1h
cn-futures-01-pd-15min      cn-futures-01-pk-5min       cn-futures-01-rb-1h
cn-futures-01-sa-1h         cn-futures-01-sf-1h         cn-futures-01-sm-1h
cn-futures-01-sp-5min       cn-futures-01-ss-1h         cn-futures-01-v-1min
cn-futures-01-v-5min        cn-futures-01-y-1h          cn-futures-01-zn-1h
cn-futures-01-zn-5min
```

这份清单来自 2026-12-03 Manager revision 8062，共 31 个。

自动清理也会处理这些成员：每 5 分钟检查一次，旧成员一归零就自动执行"停止并删除"。所以手动和自动谁先做都可以。手动删除时如果提示成员已停止或已删除，说明自动清理已经处理过了，跳过即可。之后再切换算法时，就不需要手动做这一步了。

### 6.7 回滚

```bash
pm2 stop cta-cn_futures-01
cd ~/cta-cn_futures-01
mv cta-cn-futures cta-cn-futures.failed_$STAMP && cp -a cta-cn-futures.bak_$STAMP cta-cn-futures
rm -rf config data && cp -a config.bak_$STAMP config && cp -a data.bak_$STAMP data
pm2 start cta-cn_futures-01
```

回滚后，如果旧成员已经被删除，需要在 Manager 里重新启用（"重新启用"按钮）。新增的 summary 成员也要停止并删除，否则它们会一直推 0。

## 7. 故障排查

| 现象 | 原因 / 处理 |
|---|---|
| `manager_publication.error` 为 `waiting for Manager to bind [...]` | 成员还没在 Manager 里绑定。检查 `GET /api/manager` 的错误，或调用 `POST /api/manager/sync` 立即对齐。 |
| `/api/manager` 报登录失败 | 检查 `manager_login` 文件的路径、权限（0600）和账户。 |
| 新增品种返回 `dominant contract unavailable` | 主力合约服务（18313）没有返回这个品种，先在主力服务里确认。 |
| 品种一直 `warming` | 历史数据预热中，或 Market Replay、gRPC 不可用，看 `/products/<p>/state` 里的 `error`。 |
| 重算返回 `warming` | 该频段还没有一根因子全部就绪的已收盘 bar。 |
| 下线后 Exec 仍持仓 | 非交易时段推送的 0 会在开盘后执行，看 Manager 的计划和 Exec 日志确认。 |
