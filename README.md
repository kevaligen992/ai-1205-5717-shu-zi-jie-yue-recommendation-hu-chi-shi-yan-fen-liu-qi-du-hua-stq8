> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# ebook_ab_breaker — 数字借阅推荐互斥实验分流与弃读滑坡熔断

面向公共数字图书馆书单推荐系统的纯 Python 3.11 标准库实验分流与实时护栏工程库（纯后端 CLI + `ThreadingHTTPServer` HTTP API，无外部依赖、无前端页面）。

## 核心能力与工程对象

- **核心对象**：公共数字图书馆书单推荐互斥流量槽位 `[slot_start, slot_end)`（总容量 `10000`）与借阅首章弃读率实时护栏。
- **交付结果**：零重叠互斥槽位生效快照、基于盐值 64-bit FNV-1a 的确定性分流决策，以及带 SHA-256 哈希链防篡改凭证的负向弃读止损熔断记录。

## 模块架构（7 个独立领域子包）

| 子包 | 职责 | 公开门面 |
|---|---|---|
| `shelf_mutex_slots` | 半开区间 `[slot_start, slot_end)` 零重叠校验、Hamilton 最大余额整数分槽、多规则确定性优先级裁决 | `ShelfMutexSlotsService` |
| `reader_fnv_assigner` | 盐值 64-bit FNV-1a 读者分桶、规则覆盖与熔断切回控制组、版本化决策缓存 | `ReaderFnvAssignerService` |
| `dropout_burn_monitor` | 单趟 Welford 在线方差/协方差、严格防穿越 Pre-Experiment CUPED 方差缩减、零借阅/全弃读空桶安全评估 | `DropoutBurnMonitorService` |
| `borrow_srm_detector` | LogSumExp 稳健对数几率归一化、不完全 Gamma 尾概率精确 Chi-Square 与 G-test 样本比例失衡 (SRM) 检测 | `BorrowSrmDetectorService` |
| `dropoff_trip_switch` | 首章弃读滑坡熔断状态机（连续违约/重度恶化/全弃读/SRM 立即止损、冷却滞回与凭证签发） | `DropoffTripSwitchService` |
| `ebook_exp_catalog` | SQLite WAL 实验目录与快照版本库、乐观锁并发校验、DAG 缓存失效拓扑校验 | `EbookExpCatalogService` |
| `ebook_ab_audit` | 生效槽位快照与熔断凭证防篡改哈希链账本、只读挂载自动回退临时目录与原子 JSON 导出 | `EbookAbAuditService` |
| `backfill_readback` | 熔断升版后迟到样本补报：借阅发生时版本归属、持久化幂等去重（重启有效）、慢读 pending 记账、冷却窗口信用、按实验组裁决恢复分流与并发结论一致性 | `BackfillReadbackService` |

## 快速运行

### 1. 运行全量单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

### 2. CLI 正常演示与退化/熔断演示

```bash
# 正常分流与基线评估（零重叠 10000 槽位、未触发熔断）
PYTHONPATH=src python3 -m ebook_ab_breaker.cli demo

# 退化与熔断场景（规则优先级冲突、未来时间特征过滤、零借阅空桶安全评估、SRM 偏斜与弃读滑坡熔断并传播缓存失效）
PYTHONPATH=src python3 -m ebook_ab_breaker.cli degraded
```

### 3. 启动 HTTP API 服务（容器或本机）

```bash
PYTHONPATH=src python3 -m ebook_ab_breaker.server --host 0.0.0.0 --port 8000
```

或使用 Docker Compose（默认宿主机端口 `18617` 映射到容器 `8000`）：

```bash
docker compose up --build
```

常用接口：
- `GET /healthz`：服务健康检查与当前目录头版本
- `GET /routes`：路由索引
- `GET /api/v1/ebook/catalog`：查看当前生效互斥槽位快照与历史版本
- `POST /api/v1/ebook/slots/allocate`：分配互斥槽位并写入目录快照
- `POST /api/v1/ebook/assign`：批量执行 FNV-1a 读者分流
- `POST /api/v1/ebook/dropout/evaluate`：执行 CUPED 首章弃读率护栏评估
- `POST /api/v1/ebook/srm/check`：执行样本比例失衡卡方检验
- `POST /api/v1/ebook/breaker/trip`：触发熔断并传播 `(catalog_version, config_hash)` 缓存失效
- `POST /api/v1/ebook/backfill/submit`：提交熔断升版后的迟到补报（按借阅时版本归账、SQLite 幂等去重、自动裁决回读放量）
- `POST /api/v1/ebook/readback/decide`：基于台账内全部唯一补报重新裁决恢复/保持
- `GET /api/v1/ebook/readback/state`：查询补报去重统计、慢读 pending、决策日志与路由结论头
- `POST /api/v1/ebook/readback/assign`：在补报/恢复临界区内按与弃读评估对应的熔断结论分流读者
- `POST /api/v1/ebook/pipeline/run`：运行端到端全链路编排（payload 可带 `backfill` 段一次跑通补报回读）
- `GET /api/v1/ebook/audit/records`：查询防篡改快照账本与止损熔断凭证

补报回读的完整契约与裁决表见 [docs/BACKFILL_READBACK.md](docs/BACKFILL_READBACK.md)；
一键演示：`PYTHONPATH=src python3 -m ebook_ab_breaker.cli demo --input sample_data/ebook_backfill_readback.json`。
