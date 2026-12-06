# 系统设计文档 · 数字借阅推荐互斥实验分流与弃读滑坡熔断（`ebook_ab_breaker`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：实现公共数字图书馆书单推荐的半开区间互斥分槽、Hamilton 整数守恒、盐值 64-bit FNV-1a 分桶、防时间穿越 Pre-Experiment CUPED 首章弃读监测、LogSumExp 稳健 SRM 卡方检验，以及跨模块 `(catalog_version, config_hash)` 缓存失效熔断传播。
- 使用者与场景：推荐算法与实验平台工程师在全离线 CPU 环境下验证互斥实验分流准确性、统计护栏数值稳定性与负向弃读止损熔断行为。
- **业务对象与输出**：对象：公共数字图书馆书单推荐互斥流量槽位与首章弃读率实时护栏；结果：零重叠互斥槽位生效快照与负向弃读止损熔断凭证
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 互斥流量槽位分配 | 执行半开区间互斥分槽、Hamilton 整数守恒分配与多规则优先级冲突裁决 | `POST /api/v1/ebook/slots/allocate` | `src/ebook_ab_breaker/shelf_mutex_slots/mutex_allocator.py` `src/ebook_ab_breaker/shelf_mutex_slots/contracts.py` `src/ebook_ab_breaker/shelf_mutex_slots/service.py` | `tests/test_shelf_mutex_slots.py` |
| 读者 FNV-1a 分桶 | 按盐值 64-bit FNV-1a 将读者稳定映射至槽位并响应熔断切回控制组 | `POST /api/v1/ebook/assign` | `src/ebook_ab_breaker/reader_fnv_assigner/fnv_bucketer.py` `src/ebook_ab_breaker/reader_fnv_assigner/contracts.py` `src/ebook_ab_breaker/reader_fnv_assigner/service.py` | `tests/test_reader_fnv_assigner.py` |
| 首章弃读 CUPED 监控 | 使用 Welford 单趟方差与 Pre-Experiment 历史特征计算无穿越 CUPED 弃读提升 | `POST /api/v1/ebook/dropout/evaluate` | `src/ebook_ab_breaker/dropout_burn_monitor/dropout_cuped.py` `src/ebook_ab_breaker/dropout_burn_monitor/contracts.py` `src/ebook_ab_breaker/dropout_burn_monitor/service.py` | `tests/test_dropout_burn_monitor.py` |
| 借阅 SRM 卡方检测 | 通过 LogSumExp 稳健归一化与不完全 Gamma 尾概率检测流量分配偏斜 | `POST /api/v1/ebook/srm/check` | `src/ebook_ab_breaker/borrow_srm_detector/srm_chi_square.py` `src/ebook_ab_breaker/borrow_srm_detector/contracts.py` `src/ebook_ab_breaker/borrow_srm_detector/service.py` | `tests/test_borrow_srm_detector.py` |
| 弃读滑坡熔断开关 | 根据连续违约、重度恶化、全弃读与 SRM 信号推进熔断状态机并签发止损凭证 | `POST /api/v1/ebook/breaker/trip` | `src/ebook_ab_breaker/dropoff_trip_switch/trip_breaker.py` `src/ebook_ab_breaker/dropoff_trip_switch/contracts.py` `src/ebook_ab_breaker/dropoff_trip_switch/service.py` | `tests/test_dropoff_trip_switch.py` |
| 实验目录 WAL 版本库 | 以 SQLite WAL + 乐观锁提交版本化快照并校验失效传播 DAG 无环性 | `GET /api/v1/ebook/catalog` | `src/ebook_ab_breaker/ebook_exp_catalog/catalog_wal.py` `src/ebook_ab_breaker/ebook_exp_catalog/contracts.py` `src/ebook_ab_breaker/ebook_exp_catalog/service.py` | `tests/test_ebook_exp_catalog.py` |
| 实验审计防篡改账本 | 记录零重叠槽位快照与熔断凭证并维护 SHA-256 哈希链及原子 JSON 导出 | `GET /api/v1/ebook/audit/records` | `src/ebook_ab_breaker/ebook_ab_audit/ab_audit_store.py` `src/ebook_ab_breaker/ebook_ab_audit/contracts.py` `src/ebook_ab_breaker/ebook_ab_audit/service.py` | `tests/test_ebook_ab_audit.py` |
| 迟到补报与回读放量 | 接收熔断升版后迟到样本、按借阅时版本分队列 CUPED 评估、SQLite 幂等去重（重启有效）、慢读 pending 与冷却窗口记账、按实验组裁决恢复分流并保证并发结论一致 | `POST /api/v1/ebook/backfill/submit` `POST /api/v1/ebook/readback/decide` `POST /api/v1/ebook/readback/assign` | `src/ebook_ab_breaker/backfill_readback/contracts.py` `.../ledger.py` `.../readback.py` `.../service.py` | `tests/test_backfill_readback.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 规则优先级冲突仲裁 | 多条分群定向/白名单规则同时命中同一读者分群；直觉处理易导致：按列表书写顺序覆盖，打乱输入规则顺序后胜出实验改变 | 按 `(-priority_score, -rule_type_weight, rule_id)` 固定全序裁决并生成冲突审计记录 | `src/ebook_ab_breaker/shelf_mutex_slots/mutex_allocator.py:117` | `tests/test_shelf_mutex_slots.py::TestShelfMutexSlots::test_rule_priority_arbitration_order_invariant` |
| 半开时间与数值区间边界 | 相邻互斥槽位端点归属与边界重叠校验；直觉处理易导致：使用闭区间 `[start, end]` 或漏检端点相等导致槽位被两个实验重复计入 | 严格采用半开区间 `[slot_start, slot_end)` 并校验排序后 `prev_end <= curr_start` 与变体切片守恒 | `src/ebook_ab_breaker/shelf_mutex_slots/mutex_allocator.py:78` | `tests/test_shelf_mutex_slots.py::TestShelfMutexSlots::test_overlapping_intervals_rejected` |
| 离散配额舍入守恒分配 (`1/3` 等非整除流量占比转为 10000 个离散槽位) | 各实验独立 `round()` 产生舍入尾差，总槽位变为 9999 或 10001 | 使用 Hamilton 最大余额法并确定性打破同余数平局，保证分配总和精确等于目标槽位数 | `src/ebook_ab_breaker/shelf_mutex_slots/mutex_allocator.py:34` | `tests/test_shelf_mutex_slots.py::TestShelfMutexSlots::test_hamilton_slot_conservation_exact` |
| 极端得分数值溢出稳定性 | 极端对数几率 `±500` 与极大卡方统计量尾概率计算；直觉处理易导致：直接调用 `math.exp(500)` 触发 `OverflowError` 或下溢为 `0/0` NaN | 采用最大值平移 `stable_log_sum_exp` 与级数/连分数分域的不完全 Gamma 尾概率计算 | `src/ebook_ab_breaker/borrow_srm_detector/srm_chi_square.py:21` | `tests/test_borrow_srm_detector.py::TestBorrowSrmDetector::test_log_sum_exp_extreme_logits_no_overflow_or_underflow` |
| 单趟方差归约与零方差保护 | 大常数偏置指标方差灾难性抵消与恒定协变量除零；直觉处理易导致：朴素公式 `E[X^2]-E[X]^2` 算出负方差或常数特征 `Var(X)=0` 时 `ZeroDivisionError` | 单趟中心化 `WelfordAccumulator` / `WelfordPairAccumulator` 归约并对零方差回退 `theta=0.0` | `src/ebook_ab_breaker/dropout_burn_monitor/dropout_cuped.py:26` | `tests/test_dropout_burn_monitor.py::TestDropoutBurnMonitor::test_welford_catastrophic_cancellation_avoidance` |
| 时序防穿越与折外隔离 | 借阅后或未来时间窗阅读事件渗入 CUPED 协变量；直觉处理易导致：混用曝光后完读率拟合协变量均值和斜率 `theta`，造成未来信息泄露 | 严格按 `event_ts < exposure_ts` 过滤前置历史事件并冻结对照组基线参数 | `src/ebook_ab_breaker/dropout_burn_monitor/dropout_cuped.py:92` | `tests/test_dropout_burn_monitor.py::TestDropoutBurnMonitor::test_pre_experiment_covariate_rejects_post_borrow_leakage` |
| 空集与零正样本安全评测 | 冷启动零借阅分桶 (`0/0`) 与 100% 全弃读失衡分桶评估；直觉处理易导致：直接计算 `dropout/borrow` 抛出 `ZeroDivisionError` 或因方差为 0 产生 `NaN` | 显式区分 `BUCKET_ZERO_BORROW` / `BUCKET_ALL_DROPOUT` 状态码并以 Wilson 区间兜底标准误 | `src/ebook_ab_breaker/dropout_burn_monitor/dropout_cuped.py:208` | `tests/test_dropout_burn_monitor.py::TestDropoutBurnMonitor::test_zero_borrow_and_empty_exposure_safe` |
| 版本与参数变更缓存自动失效 | 熔断切回控制组或目录更新后下游缓存复用陈旧快照；直觉处理易导致：仅按 `layer_id` 缓存槽位、FNV 路由与 CUPED 基线，熔断后仍返回旧实验组 | 绑定 `(catalog_version, config_hash)` 失效键与无环传播 DAG，版本跃迁时强制驱逐三方缓存 | `src/ebook_ab_breaker/core/ebook_wal.py:46` | `tests/test_ebook_ab_pipeline.py::TestEbookAbPipeline::test_degraded_sample_pipeline_trips_and_propagates_cache_invalidation` |
| 熔断升版后迟到样本的版本归属 | 慢读借阅的弃读结果在熔断升版后才补报；直觉处理易导致：按当前活跃版本评估旧样本、被 stale 键拒绝，或把旧版风险错误归因到新配置 | 补报携带 `borrow_catalog_version`，以借阅时版本键走独立队列 CUPED 评估（不污染活跃基线缓存），按实验/版本分队列裁决 | `src/ebook_ab_breaker/backfill_readback/service.py` `src/ebook_ab_breaker/dropout_burn_monitor/service.py` | `tests/test_backfill_readback.py::TestBackfillReadbackFlow::test_clean_old_version_backfill_with_elapsed_cooldown_restores_split` |
| 重试上报重复计数与重启丢失去重 | 同一笔借阅的补报重试（含进程重启后）被当成新样本，弃读率分母虚高、裁决被污染 | 稳定幂等键（显式 key→borrow_id→身份指纹）+ SQLite `PRIMARY KEY`/`INSERT OR IGNORE` 去重，冲突累加 `duplicate_count`，载荷持久化后可重建队列 | `src/ebook_ab_breaker/backfill_readback/ledger.py` | `tests/test_backfill_readback.py::TestBackfillReadbackFlow::test_retry_report_dedup_in_process_and_after_restart` |
| 冷却窗口已过但补报/慢读未齐的放量裁决 | 旧版补报可能揭出继续停跑的风险；已过完的冷却窗口不能作废；部分慢读借阅仍未回报；并发补报与恢复可能让分流结论与评估错位 | 冷却窗口同构信用入账；裁决按风险＞冷却＞pending＞恢复的安全优先级；层锁内完成评估-发布-键绑定-routing head，路由与结论同键 | `src/ebook_ab_breaker/backfill_readback/readback.py` `src/ebook_ab_breaker/dropoff_trip_switch/trip_breaker.py` | `tests/test_backfill_readback.py::TestBackfillReadbackFlow::test_pending_slow_reads_defer_and_final_reports_restore` `tests/test_backfill_readback.py::TestConcurrentBackfillRestoreConsistency` |

## 4. 核心不变式与一致性约束

- **槽位总量守恒与零重叠不变量**：任意 `SlotAllocationSnapshot` 满足 `sum(iv.slot_count) == conserved_slot_sum` 且任意两区间满足 `prev.slot_end <= curr.slot_start`。
- **多阶段缓存一致性**：熔断后新快照的 `(catalog_version, config_hash)` 同步传播至 `shelf_mutex_slots`、`reader_fnv_assigner` 与 `dropout_burn_monitor`，使用旧版本键访问直接返回显式 stale 错误码。
- **统计参照精度不变量**：$df=1, 2$ 下 `chi_square_upper_tail_p` 相对封闭解析解误差 `< 1e-11`；`WelfordAccumulator` 在 `1e5` 偏置下样本方差误差 `< 1e-12`。
- **账本哈希链防篡改不变量**：`ebook_ab_audit` 对每条快照与熔断凭证计算递推 SHA-256 摘要，篡改任意持久化字段必被 `verify_integrity()` 检出。
- **补报幂等与结论对应不变量**：同一幂等键的补报在进程内与重启后只计一次（`backfill_reports` 主键 + 持久化载荷）；任一时刻 `readback_routing_head(layer, experiment)` 的 `(catalog_version, config_hash, routed_to_control)` 必须等于当前生效槽位快照中该实验区间的键与 `is_tripped_to_control` 标志，且该结论由 `evaluation_digest` 绑定到具体版本队列评估。

## 5. 运行边界与非目标范围

- 当前版本聚焦纯标准库 CPU 单机实验分流与护栏验证，不包含分布式跨进程 Redis/Kafka 实时流订阅与多节点分布式锁。
