# 迟到补报与回读放量契约 (`backfill_readback`)

> 面向场景：书单推荐弃读护栏在熔断**升版之后**仍会收到借阅发生在旧版本上的迟到样本
> （慢读读者的首章弃读结果回报滞后）。系统必须接收这些样本、按**借阅发生时的版本**
> 归账、按实验组分评，并结合已经过完的冷却窗口与未回报的慢读借阅，决定回读实验是否
> 恢复分流（放量）。同一笔借阅的重试上报不得重复计数，重启后亦然；补报与恢复放量
> 并发时，分流采用的熔断结论必须与弃读评估严格对应。

实现包：`src/ebook_ab_breaker/backfill_readback/`（纯标准库，SQLite WAL 持久化）。
顶层便捷导入：`from ebook_ab_breaker.readback import BackfillReadbackService`。

## 1. 端到端时序

```
v1 生效快照(实验 A/B 分流)
   │  实时弃读评估检出重度恶化/连续违约/SRM
   ▼
熔断跳闸 ──► 发布 v2 快照(实验 is_tripped_to_control=True) + 止损凭证
   │         分流全部切到 control；cooldown_remaining = 3（默认）
   │  ……时间流逝，3 个冷却窗口过完，部分慢读借阅仍未回报……
   ▼
迟到补报批次（每条报告携带 borrow_id 与 borrow_catalog_version=1）
   │  1. SQLite 主键幂等去重（重试只增 duplicate_count，不重复计数）
   │  2. 登记/核销 pending 慢读借阅
   │  3. 按 (experiment_id, borrow_catalog_version) 分队列做 CUPED 评估
   │     —— 使用借阅时版本键，绝不被当前 v2/v3 活跃键的 stale 校验拒绝
   │  4. 入账已过完的冷却窗口（credit_elapsed_cooldown，与状态机同构递减）
   │  5. 以风险主导队列驱动 dropoff_trip_switch 状态机
   │  6. ReadbackPolicy 裁决动作，并在同一把层锁内发布/绑定路由结论
   ▼
RESTORE_SPLIT  → 发布 v3 快照(该实验 is_tripped_to_control=False)
                 审计快照 + assigner/monitor 缓存失效 + 熔断状态绑定 v3 键
                 → FNV 分流重新命中 treatment 变体
```

风险分支：旧版补报队列仍检出违约（`breach_detected` / 全弃读 / 重度提升）时，
裁决为 `KEEP_TRIPPED_BACKFILL_RISK`：若当前快照已在控制组则保持原路由键（不做无谓
升版）；若冷却已把状态推回 CLOSED/WARNING，则以 `BACKFILL_LATE_BREACH` 原因强制
重新跳闸、发布新快照与凭证。

## 2. 数据契约（`contracts.py`）

| 对象 | 关键字段 | 说明 |
| --- | --- | --- |
| `BackfillReport` | `outcome: BorrowOutcomeRecord`、`report_key`、`borrow_id`、`borrow_catalog_version`、`borrow_config_hash`、`reported_at_ts` | 一条迟到借阅结果及其幂等/版本元数据 |
| `BackfillSubmission` | `layer_id`、`reports`、`batch_id`、`elapsed_cooldown_windows`、`source_catalog_version`、`pending_borrows`、`extra_pending_counts`、`decide` | 一次补报批次与冷却/未回报上下文 |
| `PendingBorrow` | `pending_key`、`experiment_id`、`variant_id`、`borrow_catalog_version`、`borrow_id` | 已知尚未回报的慢读借阅 |
| `ReadbackPolicy` | `cooldown_windows=3`、`max_pending_unreported=0`、`block_restore_on_backfill_breach=True` | 放量裁决阈值（可由 `configs/ebook_ab_config.json` 的 `readback` 段覆盖） |
| `ReadbackRampDecision` | `action`、`reason_code`、`breaker_state`、`cooldown_remaining`、`pending_remaining`、`cohort_versions`、`backfill_breach`、`risk_trip_reason`、`evaluation_digest`、`routing: RoutingConclusion`、`decision_id` | 单实验组裁决结果 |
| `RoutingConclusion` | `breaker_state`、`routed_to_control`、`catalog_version`、`config_hash`、`evaluation_digest`、`action`、`reason_code` | 分流必须采用的、与评估绑定的熔断结论 |
| `BackfillIngestResult` | `submitted_total/accepted_count/duplicate_count/report_keys/duplicate_keys/resolved_pending_keys` | 幂等入账与 pending 核销结果 |

### 幂等键推导（`BackfillReport.effective_report_key`）

1. 显式 `report_key` / `idempotency_key` → `report:<key>`；
2. 否则 `borrow_id`（报告或 `BorrowOutcomeRecord.borrow_id`）→ `borrow:<id>`；
3. 否则对借阅身份字段 `(experiment_id, reader_id, variant_id, exposure_ts, book_id, borrowed)`
   做规范化 SHA-256 指纹 → `fp:<32hex>`。指纹刻意不含弃读结果值与上报时间，保证同一笔
   借阅的重试即使传输元数据不同也折叠为一条。

SQLite 表 `backfill_reports.report_key PRIMARY KEY` + `INSERT OR IGNORE`，冲突时
`duplicate_count += 1` 且**不覆盖**首条载荷；完整报告 JSON 落库，重启后可重建评估队列。

## 3. 版本归属与分组评估

- 每条补报按 `borrow_catalog_version`（或批次级 `source_catalog_version`）归到**借阅发生时
  的目录版本**；评估以该版本的 `CacheInvalidationKey(version, config_hash)` 调用
  `DropoutBurnMonitorService.evaluate_versioned_cohort`，该路径使用队列自带 control 样本
  拟合 CUPED 基线，**不触碰**活跃版本基线缓存，也不会因当前键已升版而抛
  `ERR_STALE_MONITOR_CACHE`。
- 同一实验的多个版本队列分别评估（`cohort_versions` 留痕）；一次提交中的多个实验
  （`touched` 集合）**各自独立裁决**，但发布的快照是层级的：一次 `restore` 只翻转本实验
  区间标志，同层其他实验的跳闸状态保持不变，两个结论可绑定到同一快照版本。
- 裁决前用 `evaluation_digest`（各队列 lift/z/p/样本量/状态 + 全部幂等键的规范化哈希）
  把结论与具体评估证据绑定，并写入 `readback_decisions` 与 `readback_routing_head`。

## 4. 裁决表（`readback.decide_readback_plan`，安全优先）

| 顺序 | 条件 | 动作 | `reason_code` | 路由 |
| --- | --- | --- | --- | --- |
| 1 | 任一版本队列检出风险（全弃读/重度提升/标准 breach，受 `block_restore_on_backfill_breach` 控制） | `KEEP_TRIPPED_BACKFILL_RISK` | `BACKFILL_LATE_BREACH` | 强制 control |
| 2 | 熔断仍 `TRIPPED_CONTROL` 且 `cooldown_remaining > 0` | `HOLD_COOLDOWN` | `COOLDOWN_WINDOW_REMAINING` | 保持 control |
| 3 | 未回报慢读借阅数 `> max_pending_unreported`（默认 0） | `DEFER_PENDING_REPORTS` | `SLOW_READ_BORROWS_STILL_UNREPORTED` | 保持 control |
| 4 | 熔断 `CLOSED` 且快照本就未跳闸 | `ALREADY_ROUTING_SPLIT` | `EXPERIMENT_ALREADY_ROUTING_SPLIT` | 原分流 |
| 5 | 全部满足 | `RESTORE_SPLIT` | `READBACK_CLEAN_COOLDOWN_ELAPSED` | 恢复 A/B 分流 |

冷却窗口信用：`credit_elapsed_cooldown(state, n)` 对已在外部过完的 n 个窗口施加与状态机
干净窗口完全相同的递减（`remaining>1` 减一，否则归零并回到 `CLOSED`、清理由），因此
“已经过完的冷却窗口仍算数”，且不会因为补报迟到而把冷却重置；只有补报本身检出风险时
状态机才把冷却重置为完整 `cooldown_windows`。

## 5. 并发一致性

- `BackfillReadbackService` 为每个 `layer_id` 持有一把可重入 `threading.RLock`。
  `process_submission` / `evaluate_readback` 的整个“去重落库 → 分队列评估 → 冷却记账 →
  熔断推进 → 快照发布 → 审计 → assigner/monitor 缓存同步 → 绑定路由键 → 写 routing head”
  临界区在同一把锁内完成。
- `route_readers` 取同一把锁，读取**已提交**的目录快照并以其
  `(catalog_version, config_hash)` 作为 `require_active_key` 调用 FNV 分流；返回的
  `routing_heads` 与决策同源。并发的补报/恢复只能在临界区之间串行，路由不可能读到
  “评估用的是旧结论、分流用的是新键”的混合状态。
- HTTP 层 `EbookApiApplication` 另有进程级 `RLock` 串行化全部 handler，因此
  `/backfill/submit` 与既有 `/assign`、`/readback/assign` 在服务进程内也互斥。
- 跨进程/重启的去重由 SQLite 主键与 `BEGIN IMMEDIATE` 事务保证；目录快照使用既有乐观
  版本校验，审计快照/凭证继续进入 SHA-256 哈希链。

## 6. 入口

### Python

```python
from ebook_ab_breaker.pipeline import EbookAbPipeline

pipe = EbookAbPipeline(state_dir="/var/lib/ebook")
# 先跑过触发熔断的场景（或 /slots/allocate + /breaker/trip）
result = pipe.submit_backfill({
    "layer_id": "shelf_home_rec_v1",
    "batch_id": "bf-001",
    "elapsed_cooldown_windows": 3,
    "reports": [
        {"reader_id": "r1", "experiment_id": "exp_x", "variant_id": "control_base",
         "is_control": True, "exposure_ts": 1000, "borrowed": True, "chapter1_dropout": False,
         "borrow_id": "B-1", "borrow_catalog_version": 1,
         "history_events": [{"event_ts": 900, "chapter_completion_rate": 0.7}]},
        # ...treatment 队列...
    ],
    "pending_borrows": [{"pending_key": "slow-1", "experiment_id": "exp_x", "borrow_id": "B-9"}],
})
print(result["decisions"][0]["action"])   # RESTORE_SPLIT / KEEP_TRIPPED_BACKFILL_RISK / ...
pipe.close()
```

也可直接使用 `BackfillReadbackService`（注入已有的 monitor/breaker/slots/catalog/
assigner/audit 协作者），或使用类型化 `BackfillSubmission` / `BackfillReport`。

### HTTP

- `POST /api/v1/ebook/backfill/submit`：提交补报并完成裁决与放量发布。
- `POST /api/v1/ebook/readback/decide`：基于台账中全部唯一补报重新裁决
  （`{experiment_id, layer_id, elapsed_cooldown_windows, extra_pending_count}`）。
- `GET  /api/v1/ebook/readback/state?layer_id=...`：去重统计、pending、决策日志、
  routing head、熔断状态。
- `POST /api/v1/ebook/readback/assign`：在一致性临界区内按当前结论快照分流读者。

### CLI

```bash
PYTHONPATH=src python3 -m ebook_ab_breaker.cli --state-dir <dir> backfill --input backfill.json
# 一键演示完整链路（初始重度恶化跳闸 → v2；干净 v1 补报 + 3 冷却窗口 → v3 恢复分流）：
PYTHONPATH=src python3 -m ebook_ab_breaker.cli demo \
  --input sample_data/ebook_backfill_readback.json --state-dir <dir>
```

## 7. 验证

- `tests/test_backfill_readback.py` 覆盖：旧版本键迟到样本不被拒且按 v1 评估；干净补报 +
  冷却耗尽恢复 v3 且 FNV 重新命中 treatment；旧版风险补报即使冷却过完仍保持控制组；
  冷却窗口分步记账；pending 慢读 defer 后核销并恢复；同批重试进程内/重启后去重与指纹
  去重；两实验组一恢复一保持且共享快照版本；8 线程并发补报/重试/路由的结论一致性；
  HTTP 路由全链路；JSON 解析兼容。
- 全量：`.venv/bin/python -m pytest -q`（61 passed）。
