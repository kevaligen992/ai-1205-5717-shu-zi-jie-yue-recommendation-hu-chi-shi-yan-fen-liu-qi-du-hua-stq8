# 技术规格契约 (`docs/SPEC.md`)

## 1. 数据结构与接口契约

### 1.1 `shelf_mutex_slots` 槽位与规则契约
- **流量总槽位**：默认 `TOTAL_LAYER_SLOTS = 10000`，有效索引集合为半开区间 `[0, 10000)`。
- **半开区间定义**：`SlotInterval(slot_start, slot_end)` 满足 `0 <= slot_start < slot_end <= total_slots`，相邻实验区间满足 `prev.slot_end <= next.slot_start`，同一时刻任何槽位至多归属于 1 个实验与 1 个变体。
- **整数分摊守恒**：对于任意实验权重集 $\{(e_i, w_i)\}$ 与目标槽位总数 $T$，Hamilton 最大余额法先取整 $q_i = \lfloor w_i T / \sum_k w_k \rfloor$，再按余数降序（同余数按 `experiment_id` 字典序升序）逐一补足 $T - \sum_i q_i$，保证 $\sum_i \text{slots}_i \equiv T$。
- **规则冲突裁决**：多条 `TargetingRule` 命中同一 `(layer_id, audience_segment)` 时，按固定序 `(-priority_score, -RULE_TYPE_WEIGHTS[rule_type], rule_id)` 选举唯一胜出者并生成 `RuleConflictRecord`，与输入列表排列顺序完全无关。

### 1.2 `reader_fnv_assigner` 分桶契约
- **哈希算法**：64-bit FNV-1a，初始偏置 `14695981039346656037`，素数 `1099511628211`，掩码 `0xFFFFFFFFFFFFFFFF`，输入键格式为 UTF-8 编码的 `f"{hash_salt}:{layer_id}:{reader_id}"`，槽位索引 `slot_index = digest % total_slots`。
- **熔断兜底优先级**：当目标 `SlotInterval.is_tripped_to_control == True` 时，无论命中 FNV 槽位还是 `force_variant` 定向规则，一律强制分流至 `control_variant_id` 并标记 `routing_reason = "BREAKER_TRIPPED_TO_CONTROL"`。

### 1.3 `dropout_burn_monitor` 数值与防穿越契约
- **Welford 单趟在线统计**：以增量均值 $\mu_n = \mu_{n-1} + (x_n - \mu_{n-1}) / n$ 与中心化二阶矩 $M_{2,n} = M_{2,n-1} + (x_n - \mu_{n-1})(x_n - \mu_n)$ 计算样本方差与协方差，彻底消除大偏置常数下的灾难性抵消，并对浮点下溢负噪声截断至 `0.0`。
- **Pre-Experiment 协变量隔离**：对每个读者记录，仅聚合严格满足 `event_ts < exposure_ts` 的历史章完读率作为协变量 $X_i$；所有 `event_ts >= exposure_ts` 的未来/借阅后事件会被拦截并计入 `filtered_post_events_count`。
- **CUPED 调整量**：仅在对照组历史借阅样本上拟合回归斜率 $\theta = \text{Cov}(Y, X) / (\text{Var}(X) + \varepsilon)$；若样本不足或 $\text{Var}(X) \le \varepsilon$，安全回退至 $\theta = 0.0$ 并标出 `CUPED_ZERO_PRE_VARIANCE` 诊断码。调节后弃读率为 $Y_i^{\text{cuped}} = Y_i - \theta (X_i - \bar{X}_{\text{ctrl}})$。
- **退化空桶与全弃读状态码**：显式区分 `BUCKET_EMPTY_EXPOSURE`、`BUCKET_ZERO_BORROW`、`BUCKET_ALL_DROPOUT`、`BUCKET_ALL_RETAINED` 与 `BUCKET_OK`，并用连续性修正 Wilson 区间兜底零方差场景的误差估计。

### 1.4 `borrow_srm_detector` 数值稳定契约
- **LogSumExp 稳健归一化**：$\text{LSE}(x) = m + \log \sum_i \exp(x_i - m)$，其中 $m = \max_i x_i$，支持 $\pm 500$ 极端对数几率输入不发生上溢或下溢。
- **卡方尾概率精度**：通过正规化上不完全 Gamma 函数 $Q(k/2, \chi^2/2)$（$x < a + 1$ 采用幂级数展开，$x \ge a + 1$ 采用改进 Lentz 连分数）计算精确单侧 $p$ 值，相对解析参考值（$df=1,2$）绝对误差 `< 1e-11`。

### 1.5 `dropoff_trip_switch` / `ebook_exp_catalog` / `ebook_ab_audit` 传播与持久化契约
- **复合缓存失效键**：`CacheInvalidationKey(catalog_version, config_hash)`，其中 `config_hash` 为规范化 JSON 的 SHA-256 摘要。任何熔断触发或目录更新均递增 `catalog_version`、重算 `config_hash`，并沿校验过无环性的失效 DAG 广播至 `shelf_mutex_slots`、`reader_fnv_assigner` 与 `dropout_burn_monitor`。
- **WAL 持久化与只读回退**：SQLite 启用 `PRAGMA journal_mode=WAL; synchronous=NORMAL; busy_timeout=5000`；当目标路径不可写（如只读挂载 `/work`）时，自动探测并回退至系统临时目录，JSON 报告采用临时文件 `fsync` + `os.replace` 原子落盘。
- **防篡改哈希链**：`ebook_ab_audit` 中每条生效快照与熔断凭证均按 `entry_digest = sha256(previous_digest + canonical_payload)` 串联成链，支持全表逐行校验。

### 1.6 `backfill_readback` 迟到补报与回读放量契约
- **迟到样本接收与版本归属**：熔断升版（`catalog_version` 递增、`config_hash` 变更）后到达的借阅结果必须被接收；每条补报以 `borrow_catalog_version`（缺失时回退批次 `source_catalog_version`）标记**借阅发生时**的目录版本，评估使用该版本的 `CacheInvalidationKey` 与队列自带 control 基线（`DropoutBurnMonitorService.evaluate_versioned_cohort`），不得触发活跃键 stale 拒绝，也不得驱逐活跃 CUPED 基线缓存。
- **分组独立评估**：按 `(experiment_id, borrow_catalog_version)` 分队列评估 CUPED 弃读提升；一次提交涉及的各实验独立产出 `ReadbackRampDecision`；同层快照发布只翻转被裁决实验的 `is_tripped_to_control`，不影响其他实验。
- **幂等去重与重启有效**：幂等键优先级为显式 `report_key` → `borrow_id` → 借阅身份字段（`experiment_id/reader_id/variant_id/exposure_ts/book_id/borrowed`）的规范化 SHA-256 指纹；SQLite 表 `backfill_reports.report_key` 为主键，冲突仅累加 `duplicate_count` 且不覆盖首条载荷，完整载荷落盘，进程重启后同一笔借阅重试仍只计一次。
- **冷却窗口信用**：`credit_elapsed_cooldown(state, n)` 对已过完的 n 个冷却窗口按状态机干净窗口同构递减（归零回 `CLOSED` 并清理由）；迟到补报本身检出风险时冷却重置为 `cooldown_windows`。
- **放量裁决优先级**：`KEEP_TRIPPED_BACKFILL_RISK`（任一队列风险）＞ `HOLD_COOLDOWN`（冷却剩余）＞ `DEFER_PENDING_REPORTS`（未回报慢读数 > `ReadbackPolicy.max_pending_unreported`，默认 0）＞ `ALREADY_ROUTING_SPLIT` ＞ `RESTORE_SPLIT`；恢复动作发布 `is_tripped_to_control=False` 的新快照、记录审计、同步 assigner/monitor，并把熔断状态绑定到发布的 `(catalog_version, config_hash)`。
- **并发对应不变量**：同一 `layer_id` 的“去重→评估→裁决→发布→绑定→routing head”与 `route_readers` 共用一把可重入锁；`readback_routing_head` 记录的结论键必须等于当前生效快照键，且 `routed_to_control` 与快照区间标志一致；路由决策的 `routing_reason` 必须与该结论对应（跳闸键下实验读者一律 `BREAKER_TRIPPED_TO_CONTROL` 到 control 变体）。
