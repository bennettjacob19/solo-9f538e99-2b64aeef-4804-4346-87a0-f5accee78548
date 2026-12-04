# Prometheus 抓取任务迁移演练

用量额受限的本地演练，看清“旧分片何时能停”和“哪些轮次会缺样”；并在演练服务上提供
Prometheus 可抓取的 `/metrics`，把**本场已确认的业务处理量累计增量**按
“分片 × 进程启动期”算清、汇成同一条单调累计指标。

* 两个真实 HTTP 目标：旧分片 `old` 与新分片 `new`，各暴露 `<host>:8001/old/metrics`、`/new/metrics`。
  每次抓取都带 `target`、可选 `latency_ms` / `fail=1`；回包携带 `demo_seq`（样本来源证明）、
  `demo_work_total`（该样例本次启动以来的业务处理量）与启动标识 `start_id`（重启即换新）。
* 两个目标：`fixed`（不迁，只挂在旧分片）与 `migrated`（从旧迁移到新）。
* 左上按钮“发起下一轮”逐轮抓取；上一轮在途不影响开下一轮。
* 页面中部“样例业务量与已确认累计指标”面板可分别对迁移目标的**旧/新样例**：
  加数（`demo_work_total`）、模拟进程重启（换新 `start_id`、计数清零）、
  延迟下一份回包（一次性，慢回包先快照取值再等待）。这些操作走独立控制接口，
  **不清空、不打断现有轮次**。
* 演练服务自身暴露 <http://localhost:8000/metrics>（Prometheus 文本格式）与
  JSON 版 <http://localhost:8000/api/metrics>；页面每 300ms 刷新指标台账与未结轮标志。
* 旧分片最后可发轮次、每轮请求上限、超时、两分片的慢回包/失败均可在页面配置。

```bash
docker compose up --build
# 打开 http://localhost:8000 操作原页
curl -s http://localhost:8000/metrics          # 看累计增量与未结轮标志
# 可选：用仓库自带 prometheus.yml 起一个真实 Prometheus 抓取
prometheus --config.file=prometheus.yml        # http://localhost:9090
```

规则、指标语义、自测记录与待补项见 [docs/migration-drill.md](docs/migration-drill.md)。

本地无 Docker 时（已在本环境实测，见文档“实测三/四”）：

```bash
python3 -m pip install -r requirements.txt pytest
TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8001 --workers 1 --threads 8 app.target_app:app &
TARGET_HOST=127.0.0.1 TARGET_PORT=8001 gunicorn --bind 127.0.0.1:8000 --workers 1 --threads 16 app.main:app &
curl -s http://127.0.0.1:8000/metrics
```

测试：`python -m pytest tests -q`（启动真实 HTTP 样例目标，跑真实抓取；23 passed）。
