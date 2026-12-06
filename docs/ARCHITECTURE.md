# 架构与核心设计 · ebook_ab_breaker — 数字借阅推荐互斥实验分流与弃读滑坡熔断

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：实现公共数字图书馆书单推荐的半开区间互斥分槽、Hamilton 整数守恒、盐值 64-bit FNV-1a 分桶、防时间穿越 Pre-Experiment CUPED 首章弃读监测、LogSumExp 稳健 SRM 卡方检验，以及跨模块 `(catalog_version, config_hash)` 缓存失效熔断传播。
- **业务场景**：推荐算法与实验平台工程师在全离线 CPU 环境下验证互斥实验分流准确性、统计护栏数值稳定性与负向弃读止损熔断行为。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `互斥流量槽位分配` | 执行半开区间互斥分槽、Hamilton 整数守恒分配与多规则优先级冲突裁决 | `src/ebook_ab_breaker/shelf_mutex_slots/mutex_allocator.py` `src/ebook_ab_breaker/shelf_mutex_slots/contracts.py` `src/ebook_ab_breaker/shelf_mutex_slots/service.py` | `tests/test_shelf_mutex_slots.py` |
| `读者 FNV-1a 分桶` | 按盐值 64-bit FNV-1a 将读者稳定映射至槽位并响应熔断切回控制组 | `src/ebook_ab_breaker/reader_fnv_assigner/fnv_bucketer.py` `src/ebook_ab_breaker/reader_fnv_assigner/contracts.py` `src/ebook_ab_breaker/reader_fnv_assigner/service.py` | `tests/test_reader_fnv_assigner.py` |
| `首章弃读 CUPED 监控` | 使用 Welford 单趟方差与 Pre-Experiment 历史特征计算无穿越 CUPED 弃读提升 | `src/ebook_ab_breaker/dropout_burn_monitor/dropout_cuped.py` `src/ebook_ab_breaker/dropout_burn_monitor/contracts.py` `src/ebook_ab_breaker/dropout_burn_monitor/service.py` | `tests/test_dropout_burn_monitor.py` |
| `借阅 SRM 卡方检测` | 通过 LogSumExp 稳健归一化与不完全 Gamma 尾概率检测流量分配偏斜 | `src/ebook_ab_breaker/borrow_srm_detector/srm_chi_square.py` `src/ebook_ab_breaker/borrow_srm_detector/contracts.py` `src/ebook_ab_breaker/borrow_srm_detector/service.py` | `tests/test_borrow_srm_detector.py` |
| `弃读滑坡熔断开关` | 根据连续违约、重度恶化、全弃读与 SRM 信号推进熔断状态机并签发止损凭证 | `src/ebook_ab_breaker/dropoff_trip_switch/trip_breaker.py` `src/ebook_ab_breaker/dropoff_trip_switch/contracts.py` `src/ebook_ab_breaker/dropoff_trip_switch/service.py` | `tests/test_dropoff_trip_switch.py` |
| `实验目录 WAL 版本库` | 以 SQLite WAL + 乐观锁提交版本化快照并校验失效传播 DAG 无环性 | `src/ebook_ab_breaker/ebook_exp_catalog/catalog_wal.py` `src/ebook_ab_breaker/ebook_exp_catalog/contracts.py` `src/ebook_ab_breaker/ebook_exp_catalog/service.py` | `tests/test_ebook_exp_catalog.py` |
| `实验审计防篡改账本` | 记录零重叠槽位快照与熔断凭证并维护 SHA-256 哈希链及原子 JSON 导出 | `src/ebook_ab_breaker/ebook_ab_audit/ab_audit_store.py` `src/ebook_ab_breaker/ebook_ab_audit/contracts.py` `src/ebook_ab_breaker/ebook_ab_audit/service.py` | `tests/test_ebook_ab_audit.py` |
| `迟到补报与回读放量` | 熔断升版后迟到样本接收、借阅时版本归属、持久化幂等去重、慢读 pending 与冷却信用、按实验组裁决恢复分流、并发结论一致性 | `src/ebook_ab_breaker/backfill_readback/contracts.py` `ledger.py` `readback.py` `service.py`（便捷入口 `src/ebook_ab_breaker/readback.py`） | `tests/test_backfill_readback.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 多条分群定向/白名单规则同时命中同一读者分群：按 `(-priority_score, -rule_type_weight, rule_id)` 固定全序裁决并生成冲突审计记录 | `src/ebook_ab_breaker/shelf_mutex_slots/mutex_allocator.py:117` | `tests/test_shelf_mutex_slots.py::TestShelfMutexSlots::test_rule_priority_arbitration_order_invariant` |
| INV-02 | 相邻互斥槽位端点归属与边界重叠校验：严格采用半开区间 `[slot_start, slot_end)` 并校验排序后 `prev_end <= curr_start` 与变体切片守恒 | `src/ebook_ab_breaker/shelf_mutex_slots/mutex_allocator.py:78` | `tests/test_shelf_mutex_slots.py::TestShelfMutexSlots::test_overlapping_intervals_rejected` |
| INV-03 | `1/3` 等非整除流量占比转为 10000 个离散槽位：使用 Hamilton 最大余额法并确定性打破同余数平局，保证分配总和精确等于目标槽位数 | `src/ebook_ab_breaker/shelf_mutex_slots/mutex_allocator.py:34` | `tests/test_shelf_mutex_slots.py::TestShelfMutexSlots::test_hamilton_slot_conservation_exact` |
| INV-04 | 极端对数几率 `±500` 与极大卡方统计量尾概率计算：采用最大值平移 `stable_log_sum_exp` 与级数/连分数分域的不完全 Gamma 尾概率计算 | `src/ebook_ab_breaker/borrow_srm_detector/srm_chi_square.py:21` | `tests/test_borrow_srm_detector.py::TestBorrowSrmDetector::test_log_sum_exp_extreme_logits_no_overflow_or_underflow` |
| INV-05 | 大常数偏置指标方差灾难性抵消与恒定协变量除零：单趟中心化 `WelfordAccumulator` / `WelfordPairAccumulator` 归约并对零方差回退 `theta=0.0` | `src/ebook_ab_breaker/dropout_burn_monitor/dropout_cuped.py:26` | `tests/test_dropout_burn_monitor.py::TestDropoutBurnMonitor::test_welford_catastrophic_cancellation_avoidance` |
| INV-06 | 借阅后或未来时间窗阅读事件渗入 CUPED 协变量：严格按 `event_ts < exposure_ts` 过滤前置历史事件并冻结对照组基线参数 | `src/ebook_ab_breaker/dropout_burn_monitor/dropout_cuped.py:92` | `tests/test_dropout_burn_monitor.py::TestDropoutBurnMonitor::test_pre_experiment_covariate_rejects_post_borrow_leakage` |
| INV-07 | 冷启动零借阅分桶 (`0/0`) 与 100% 全弃读失衡分桶评估：显式区分 `BUCKET_ZERO_BORROW` / `BUCKET_ALL_DROPOUT` 状态码并以 Wilson 区间兜底标准误 | `src/ebook_ab_breaker/dropout_burn_monitor/dropout_cuped.py:208` | `tests/test_dropout_burn_monitor.py::TestDropoutBurnMonitor::test_zero_borrow_and_empty_exposure_safe` |
| INV-08 | 熔断切回控制组或目录更新后下游缓存复用陈旧快照：绑定 `(catalog_version, config_hash)` 失效键与无环传播 DAG，版本跃迁时强制驱逐三方缓存 | `src/ebook_ab_breaker/core/ebook_wal.py:46` | `tests/test_ebook_ab_pipeline.py::TestEbookAbPipeline::test_degraded_sample_pipeline_trips_and_propagates_cache_invalidation` |
| INV-09 | 熔断升版后迟到补报的版本归属、重试去重与并发结论对应：补报按借阅时版本分队列评估；幂等键 + SQLite 主键保证重试/重启不重复计数；层锁内完成评估-裁决-发布-路由头绑定，routing head 键与生效快照及区间跳闸标志一致 | `src/ebook_ab_breaker/backfill_readback/service.py` `src/ebook_ab_breaker/backfill_readback/ledger.py` | `tests/test_backfill_readback.py`（含 `TestConcurrentBackfillRestoreConsistency` 与重启去重用例） |
