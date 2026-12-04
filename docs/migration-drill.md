# 迁移演练核对记录

复现：`docker compose up --build`，浏览器打开 <http://localhost:8000>。
样例目标为同 Compose 网络内另一服务的 <http://localhost:8001/old/metrics> 与 `/new/metrics`
（本机直跑时也是两个真实 gunicorn/Flask 进程），页面每轮都由演练进程经 HTTP 实抓，
不是前端造假数据。演练服务另在 <http://localhost:8000/metrics> 暴露 Prometheus 可抓取的
本场已确认累计增量。

## 本次新增：业务处理量累计与 `/metrics`

任务要求“新旧样例各自累计业务处理量；给演练服务加 Prometheus 可抓取的 `/metrics`，
供出本场已确认的累计增量”。实现分三层：

1. **样例回包带上计数与启动标识**（`app/target.py`）：每个 `/old|new/metrics` 回包除
   `demo_seq` 外，新增 `demo_work_total{shard,target,start_id,seq}`（该样例本次启动以来的
   业务处理量，只由页面/控制接口的“加数”推进）与启动标识 `start_id`（形如
   `old-boot-003-4774e65d`，模拟重启即 boot 号 +1 并换随机后缀；另发
   `demo_start_time_seconds`）。两者在**同一份回包、同一时刻快照**，演练解析器
   `parse_sample` 从同一正文一并取出，不存在两次取值。
2. **慢回包先取值再等**：`_scrape` 在请求入口持锁消费一次性延迟、并对成功回包做
   `(seq, work_total, start_id, served_at)` 快照，**然后才 sleep**，响应体由快照生成。
   因此延迟期间发生的加数/重启不会改写在途慢回包——它仍携带早期读数（早读数晚到的根源）。
3. **演练侧台账与指标**（`app/engine.py` 的 `WorkLedger`）：只有引擎判定
   `admitted` 的读数入账；按 `(shard, target, start_id)` 分“启动期”，每期观测增长为
   `max(work)-min(work)`，再把所有启动期的增长求和，汇成同一条累计指标
   `drill_confirmed_work_increment_total`（带 `shard/target` 标签的分项 + 无标签总和）。

### 台账算法为什么满足四条不变量

同一 `start_id` 内源计数只增不减，所以一组已入账读数的“观测增长”就是观测跨度
`max-min`；该算法与到达顺序无关：

| 要求 | 落点 |
| --- | --- |
| 只用已入账读数 | `_settle_locked` 仅在 admission 分支调用 `ledger.record`；dropped/failed/timeout/invalid/epoch 过期回包都不进台账 |
| 单个读数只作基线 | 首期读数令 min=max=w，`growth=0`；页面台账表与 `drill_work_episode_*` 都能看到 baseline |
| 较早读数迟到可补齐增量 | 迟到的小值只把 min 往下拉，`growth` 恰好补上缺口；不按到达顺序做链式差分，因此不会把晚到早值重复加一遍 |
| 累计不回退、不重复计算 | 每期 `max-min` 随读数只增不减；重复读数不动极值；重启开新 `start_id` 新期，旧期冻结，跨期求和只追加。指标在演练进程生命周期内单调 |
| 前轮未结也可供数 | 读数在**入账当时**即进台账（不必等整轮所有尝试结案）；`/metrics` 同时给 `drill_round_unsettled`（0/1）、`drill_rounds_unsettled_rounds`、`drill_scrape_attempts_in_flight` |
| 标出是否还有未结轮 | `/metrics` 三个 gauge + `/api/state` 的 `unsettled` + 页面标题旁徽章 |

配置“应用配置（清空轮次）”会重置轮次表与接管状态（epoch 自增，在途旧回包丢弃），
但**不清台账**——否则 Prometheus 累计会因一次配置而回退；台账是演练进程“本场”生命周期态。

### 指标清单（`GET /metrics`，`text/plain; version=0.0.4`）

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `drill_confirmed_work_increment_total{shard,target}` | counter | 某分片某目标跨所有启动期的已确认增长之和（`old/fixed`、`old/migrated`、`new/migrated` 三个路由恒输出） |
| `drill_confirmed_work_increment_total`（无标签） | counter | **同一条累计指标的总和**，等于所有带标签序列之和 |
| `drill_work_episode_increment{shard,target,start_id}` | gauge | 每个“分片×目标×启动期”的观测增长 `max-min` |
| `drill_work_episode_readings{...}` | gauge | 该启动期已入账读数份数 |
| `drill_work_episode_observed_min/max{...}` | gauge | 该期基线（最小）与最大读数 |
| `drill_round_unsettled` | gauge | 存在在途请求的轮次时为 1，否则 0 |
| `drill_rounds_unsettled_rounds` | gauge | 未结轮数 |
| `drill_scrape_attempts_in_flight` | gauge | 在途抓取尝试数 |

另有 JSON 版 `GET /api/metrics`（台账结构 + `unsettled`），并已并入 `GET /api/state`
的 `work_ledger` / `unsettled` 字段供页面 300ms 轮询。

### 页面操作与接口（原页新增面板，操作保留轮次）

页面“样例业务量与已确认累计指标”面板对旧/新两个迁移样例各提供：

* “本次加数 N + 给旧/新样例加数” → `POST /api/sample/control`
  `{"shard":"old","action":"add_work","target":"migrated","amount":N}`；
* “延迟下一份回包（毫秒）+ 按钮” → 同接口 `{"action":"delay_next","ms":1500}`（一次性，
  下一份该 `(shard,target)` 回包生效；与配置里的持续 slow 模式可叠加）；
* “模拟旧/新样例进程重启” → `{"action":"restart"}`（重启整个分片模拟进程：该分片所有
  目标的 `work_total`/`seq` 清零、`start_id` 换新、未消费的一次性延迟清除；已有轮次不动）。

演练服务把控制请求服务端转发到样例目标的 `POST /<shard>/control`，并经
`GET /api/sample/state` 代理 `GET /<shard>/state` 在卡片上显示当前 `start_id`、
`demo_work_total`、`seq` 与待发延迟。这些操作**不调用 `/api/config`**，因此不清轮次、
不改调度。面板下方台账表逐启动期列出入账份数/基线/min/max/增长/轮次范围，顶部显示
统一累计与旧/新分项、未结轮徽章，并附 `/metrics` 新标签页链接。

可选 Prometheus 抓取配置见仓库根 `prometheus.yml`（本机 `127.0.0.1:8000`；
若 Prometheus 也在 Compose 网络内，把 target 改成 `drill:8000`）。

## 原有调度规则与实现落点

| 规则 | 实现 |
| --- | --- |
| 固定目标每轮留 1 个名额 | `engine._plan_locked`：每轮先在 `old_last_round` 内为固定目标预约 1 个名额，其余为共享名额 `cap-1` |
| 余量由新旧分片共享 | 共享名额每次由新旧分片各至多抓 1 次抢占：旧可发时先拿 1 个，剩下的够 1 个才给新；旧停止/接管后共享名额全归新。每分片每目标每轮只发 1 次，多出的名额空着 |
| 失败/超时也占额 | 配额在发请求前预约，`_settle_locked` 只改状态，不返还 |
| 每目标每轮只收首份有效样本 | `TargetRound.sample` 非空后其余有效回包记 `dropped`（“重复样本丢弃”） |
| 新分片首次入账即接管 | `_settle_locked`：首个入账的新分片迁移目标样本写入 `takeover_round` 并 `generation += 1` |
| 接管后旧分片停止抓该目标 | `_plan_locked` 中 `takeover_round is None` 才给旧分片发迁移目标请求 |
| 接管后旧回包迟到不入账 | `_settle_locked` 开头：迁移目标 + 旧分片 + 已接管 → `dropped`（台账同样不收） |
| 前一轮在途也能开下一轮 | `open_round` 锁内只做计划，每个请求独立线程；测试 `test_round_can_open_while_previous_in_flight` |
| 重新配置不污染新轮次 | `epoch` 在重置时自增，在途旧回包在 `_run_attempt` 里直接丢弃；台账不受配置重置影响 |
| 业务量只认已入账读数、重启分段 | `WorkLedger`（见上节）；样例侧快照时序见 `app/target.py` |

## 实测一：余量只够抓一次（cap=2，旧分片最后轮次=2）

`gunicorn` 双进程实跑，经 `/api/config` + `/api/round` 四轮：

```
第1轮 上限2 实发2 (旧2/新0, 空额0) 固定=old#2 迁移=old#1 用时9.1ms
第2轮 上限2 实发2 (旧2/新0, 空额0) 固定=old#3 迁移=old#2 用时7.2ms
第3轮 上限2 实发1 (旧0/新1, 空额1) 固定=缺样 迁移=new#1 用时6.0ms
第4轮 上限2 实发1 (旧0/新1, 空额1) 固定=缺样 迁移=new#2 用时6.0ms
接管事件：第3轮 new#1
```

核对到的现象：

* 第 1、2 轮各 2 次实发：固定目标 1 次 + 旧分片迁移目标 1 次。余量只剩 1 个共享名额，
  旧分片仍可发时全部被它占用，新分片一次都没发 —— “余额只够抓一次”。
* 第 2 轮后旧分片到达最后可发轮次，第 3 轮起不再发任何请求。
* 第 3 轮新分片首次拿到共享名额并立即入账、接管；第 3、4 轮迁移目标来源均为 `new#`。
* 固定目标只挂在旧分片上，旧停止后第 3 轮起缺样，且它预约的那个名额（`unused_slots=1`）
  不能被转给迁移目标 —— 页面“缺样”列与“名额未用”标注都体现了这点。
  这就是“旧分片何时能停”的真实代价：旧分片不能先停，必须先处置固定目标。

## 实测二：接管后旧回包迟到（cap=3，旧分片慢 900ms，新分片正常）

```
第1轮 上限3 实发3 (旧2/新1, 空额0) 固定=old#4 迁移=new#3 用时905.7ms
  迁移目标 old seq=3 dropped 接管后迟到的旧分片回包，不入账 905.6ms
  迁移目标 new seq=3 admitted 6.5ms
接管事件：第1轮 new#3
提示：接管后收到并丢弃了 1 份旧分片迟到回包，均未入账。
```

* 新分片 6.5ms 回包先入账并接管；旧分片 905.6ms 后抵达，被判为迟到回包，`dropped`，
  迁移目标样本仍为 `new#3`，没有被旧样本覆盖；台账也未收这份旧读数。
* 本轮实发 3 次全部计数：旧 2（固定 + 迁移，迁移那份最终被丢）+ 新 1。
* 用时列取本轮最后一个回包（迟到旧回包），因此能看到 905.7ms，而不是只显示首个样本时间。

对照用例（自动化）：`test_late_old_reply_after_takeover_dropped` 断言迟到旧包
`status=dropped` 且其 `duration_ms >= 800`。另 `test_real_http_scrape_admits_first_sample`
用 120ms 旧慢回包验证“旧包先发、新包先到”也能接管。

## 实测三：早读数晚到、重启、接管合并（最终代码，gunicorn 双进程 + 页面同款 API）

本环境无 Docker daemon（见“待补项 1”），按 README 的无 Docker 方式起了与 Compose
同拓扑的两个 gunicorn：样例目标 `127.0.0.1:8001`（1 worker / 8 threads，
`app.target_app:app`），演练服务 `127.0.0.1:8000`（1 worker / 16 threads，
`app.main:app`，`TARGET_HOST=127.0.0.1 TARGET_PORT=8001`）。
随后运行仓库内脚本 `python3 scripts/live_verify.py`（它只调用页面按钮所用的
`/api/config`、`/api/round`、`/api/sample/control`、`/api/state`、`/metrics`），
**26 项断言全部 PASS**，完整记录见运行输出
（本会话留存于 `/tmp/drill-logs/verify-transcript-final.txt`）。场景与关键结果：

* **A 早读数晚到**：给旧迁移样例设一次性延迟 1500ms → 开第 1 轮（旧慢包在入口快照
  `work_total=0 / start=boot-006-...` 后等待）→ 0.3s 后经页面同款接口给旧样例 +10
  → 开第 2 轮（旧快包快照 `work_total=10` 先结案入账）。在第 2 轮刚开时抓
  `/metrics`，`drill_round_unsettled=1`、`drill_scrape_attempts_in_flight=2`
  （未结轮标志实时可见）。两轮结案后：R1 样本 `old#1 work_total=0`（迟到的早期读数）、
  R2 样本 `old#2 work_total=10`，同一 `start_id`；台账该启动期
  `min=0 max=10 growth=10`，`drill_confirmed_work_increment_total` 旧迁移分项与无标签
  总和均为 **10**。
* **B 模拟重启**：`POST /api/sample/control {action:restart}` 后旧 `start_id` 从
  `old-boot-006-2c6c6f94` 换为 `old-boot-007-b56c2c26`、计数清零；开第 3 轮得新期基线
  （单读数，总和仍为 10，不回退）；再 +7 开第 4 轮得 `work_total=7`。最终旧分片两个
  启动期增长 `10 + 7 = 17`，`/metrics` 导出两条 `drill_work_episode_increment`
  （10 与 7），旧迁移分项 **17**、总和 **17**。
* **C 接管与新旧合并**：改配置 cap=3、旧慢 500ms、新快（轮次表清空，台账保留 17）。
  新一轮新分片 `new#1 work_total=0` 先入账并接管；旧慢包 506.9ms 后到达被判
  `dropped`（`duration_ms>=450` 断言通过），其 `work_total=7` 的读数**未进台账**
  （旧迁移期仍只有 A/B 两期各 2 份读数）。给新样例 +8 后再开一轮，新 `new#2
  work_total=8` 入账，新启动期增长 8。最终 `/metrics`：

```
drill_confirmed_work_increment_total{shard="old",target="fixed"} 0
drill_confirmed_work_increment_total{shard="old",target="migrated"} 17
drill_confirmed_work_increment_total{shard="new",target="migrated"} 8
drill_confirmed_work_increment_total 25
drill_work_episode_increment{shard="new",target="migrated",start_id="new-boot-004-9f651ae1"} 8
drill_work_episode_increment{shard="old",target="migrated",start_id="old-boot-006-2c6c6f94"} 10
drill_work_episode_increment{shard="old",target="migrated",start_id="old-boot-007-b56c2c26"} 7
drill_round_unsettled 0
drill_rounds_unsettled_rounds 0
drill_scrape_attempts_in_flight 0
```

脚本还校验了首页 HTML 含新面板与指标名、`app.js`/`style.css` 已更新且可访问、
`/api/sample/state` 代理返回两分片状态、控制接口非法参数返回 400。

另有针对“慢回包先取值再等”的直接 HTTP 测试
`test_slow_reply_snapshots_values_before_wait`：900ms 延迟在途时对旧样例 +5 并重启，
迟到响应体仍带重启前 `start_id` 与 `work_total=0`，而 `/old/state` 已是新启动标识、
计数 0。

## 实测四：真实 Prometheus 抓取与 `promtool`

下载独立 Prometheus 2.54.1（静态二进制，无需 root），用 `prometheus.yml` 等价的
1s 抓取间隔配置抓取 `http://127.0.0.1:8000/metrics`：

* `GET /api/v1/targets` 中 `drill-work-ledger` 目标 `health=up`；
* PromQL `drill_confirmed_work_increment_total` 查到四条序列
  （old/fixed=0、old/migrated=17、new/migrated=8、无标签总和=25），
  `drill_work_episode_increment`、`drill_rounds_unsettled_rounds` 均可查；
* 抓取期间经页面同款 API 给新样例 +5 并开一轮（新期读数由 8 增至 13），
  下一次抓取后 Prometheus 查询变为 new/migrated=**13**、无标签总和=**30**，
  证明指标随原页操作实时增长；
* `curl /metrics | promtool check metrics` 无任何告警/错误（初版 gauge 误用
  `_count` 后缀被 promtool 提示，已改名 `drill_rounds_unsettled_rounds` 后复检干净）；
  `promtool check config prometheus.yml` 通过。

## 自动化测试

`python -m pytest tests -q` → **23 passed**（原 12 个全部保持通过，新增
`tests/test_work_metrics.py` 11 个；连续两轮全绿、无明显抖动）。新增覆盖：

* `WorkLedger` 纯算法：单读数基线为 0；晚到早读数补齐 10/15 且重复读数不重复计；
  重启新开期后总和 10→17 单调；新旧分片汇入同一总和 23；Prometheus 文本与未结轮标志；
* `parse_sample` 同文取出 `demo_work_total` 与 `start_id`，标签不符仍拒绝；
* 样例控制接口校验（负金额/小数金额/非法 action/超大延迟/非法 target → 400）与加数生效；
* 慢回包快照时序（延迟中加数+重启，在途包保留旧标识旧值）；
* 真实 HTTP 端到端：早读数晚到补齐 +10；重启两期累计 17；cap=3 接管合并 18 且
  接管后丢弃的旧包不入账、配置重置不清台账；
* Flask test client 走 `/metrics`（Content-Type 含 `version=0.0.4`、Prometheus
  文本可解析）、`/api/metrics`、`/api/state.work_ledger`、`/api/sample/state`、
  `/api/sample/control` 全链路，以及在途时 `drill_round_unsettled=1`、结案后归 0。

## 页面字段

* 汇总卡：当前配置、接管轮次、累计实发、**已确认累计增量（旧/新分项）**、**未结轮**、
  缺样目标轮次、在途、旧分片最后实发轮次。
* 样例业务量面板：旧/新样例当前 `start_id`（第几次启动）、`demo_work_total`、seq、
  待发延迟；加数 / 延迟下一份 / 重启三个操作；未结轮徽章；逐启动期台账表；
  `/metrics` 链接。
* 轮次表：轮次、上限/实发（含空额）、旧/新实发次数、固定目标样本来源（含
  `work_total` 与短 `start_id`）、迁移目标样本来源、缺样、用时（未完成标注）、
  是否接管轮、在途。
* 明细表：每次请求的目标、分片、结果（入账/丢弃/失败/超时）、HTTP 状态、样本 seq、用时。
* 值班提示：旧分片停止后固定目标从第几轮起缺样、尚未接管、接管后丢弃的迟到回包数。

## 待补项

1. **Docker Compose 未在本环境实跑 `up --build`**：该环境没有 `docker`/`docker-compose`
   CLI 与 daemon（无 `/var/run/docker.sock`），且 `unshare -Ur` 被拒
   （Operation not permitted），无法用 rootless 方式起 dockerd。已做的等效核对：
   用 Docker Compose v2.32.4 对 `docker-compose.yml` 执行 `config` 校验通过（exit 0，
   渲染出的 build context、两条 gunicorn 命令、端口、healthcheck、`TARGET_HOST=target`
   均正确）；用与 Compose 相同的 gunicorn 命令/worker 拓扑在本机跑通 target:8001 与
   drill:8000 两个进程并完成实测三/四。在有 Docker 的机器上按 README 两条命令即可复现，
   新代码只动 `app/` 内文件、未新增第三方依赖（指标文本手工渲染），构建无需额外网络包。
2. **多 worker 下演练状态与台账不共享**：drill 容器 Compose 固定 1 worker（内存态
   轮次 + `WorkLedger`），样例目标也固定 1 worker 才能保证 seq/计数/控制态一致；
   横向扩容需改 Redis 或把台账外移到共享存储。
3. **Prometheus 未作为 Compose 服务一起启动**：已提供根 `prometheus.yml` 并在本机用真实
   Prometheus 2.54.1 完成抓取/查询/变动验证；若要一键起 Prometheus，可加一个
   `profiles: ["monitoring"]` 的服务并把抓取目标改为 `drill:8000`（本次未改 compose）。
4. **台账与接管状态都是 drill 进程内存态**：drill 进程重启后“本场”累计与接管轮次归零
   （样例目标侧的 `start_id` 分段机制不受影响，重新抓取后会建立新台账期）。若要求
   drill 重启后累计延续，需要持久化已入账读数或台账快照。
5. **页面未做真实浏览器自动化点击**：本环境无 chromium/firefox；已用 `node --check`
   校验 `app.js`、确认模板/静态资源 200，并用与前端完全相同的 JSON API 序列完成 26 项
   活体验证与 23 个 pytest。建议在有浏览器的环境按面板点一遍并截图归档。
6. **控制接口无鉴权、延迟上限 60s、加数上限 1e9**：这是本地用量额演练工具的刻意简化；
   暴露到非本机网络前需加鉴权与限流。
7. 超时只覆盖连接+读取总时长；未做重试、退避、限速，也未模拟分片“半开连接”；
   时段边界（每轮开始时刻是否固定）未实现，页面按钮点一次算一轮。

## 本地实跑命令（无 Docker 时，已在本环境执行）

```bash
python3 -m pip install -r requirements.txt pytest
TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8001 --workers 1 --threads 8 app.target_app:app &
TARGET_HOST=127.0.0.1 TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8000 --workers 1 --threads 16 app.main:app &
python3 scripts/live_verify.py          # 26 项端到端断言（早读数晚到/重启/接管合并）
python3 -m pytest tests -q             # 23 passed
# 可选：真实 Prometheus 抓取
prometheus --config.file=prometheus.yml --web.listen-address=127.0.0.1:9090
```
