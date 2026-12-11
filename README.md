# rseq CPU Restart Window Validator

零第三方依赖的 Python 参考运行时与验收器，用于复现并验证多租户请求在
**全局准入队列 → 每 CPU 工作队列 → 迁移备用队列**之间搬运时的 CPU 缩容、
worker 崩溃、快照恢复、槽位复用、迟到完成/取消和故障租户洪泛问题。

它不是只有文档的设计稿：仓库提供确定性状态机、故意不安全的负对照模型、
17 个 `unittest`、34 项严格验收、混沌战役、极小内存上限压力测试和 SLO 门禁。
本次容器内 `./run_checks.sh` 结果为 `17 tests OK`、`34/34 checks passed`。

## 快速运行

要求 Python 3.8+（当前容器为 Python 3.14.4），不需要安装依赖。

```bash
./run_checks.sh

# 只跑测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 运行题面事故的确定性安全剧本
python3 -m rseq_cpu_restart_window_validator demo

# 完整验收并写 JSON 报告
python3 -m rseq_cpu_restart_window_validator acceptance \
  --strict --profile standard \
  --output artifacts/rseq-cpu-restart-window-report.json

# 混沌、容量和 SLO
python3 -m rseq_cpu_restart_window_validator chaos --seeds 8 --events 120 \
  --output artifacts/chaos-report.json
python3 -m rseq_cpu_restart_window_validator capacity --json \
  --output artifacts/capacity-report.json
python3 -m rseq_cpu_restart_window_validator benchmark \
  --rounds 5 --iterations 4000 --output artifacts/slo-report.json

# 根目录等价入口
python3 validate.py demo
```

已生成报告：

- `artifacts/rseq-cpu-restart-window-report.json`：34 项验收、canonical 全轨迹、内存统计和 SLO。
- `artifacts/chaos-report.json`：8 种子 × 120 步混沌。
- `artifacts/capacity-report.json`：`ResourceLimits.tiny()` 上限压力。
- `artifacts/slo-report.json`：配对成本模型与真实热循环观测。

## 题面事故与实现对应

| 题面风险 / 硬性要求 | 根因防护 | 证据 |
| --- | --- | --- |
| 任务已写外部状态，完成记录仍在旧 CPU 队列；恢复后从旧快照重跑产生第二个外部效果 | 稳定 `request_id` + 每请求稳定 `effect_key`；外部效果账本按 key 去重；恢复先对账效果账本，重放也只能命中同一效果 | `test_same_effect_key_dedups_across_migration_attempts`、canonical `confirmed-effect-not-duplicated-or-lost`、负对照 `NAIVE_DUPLICATE_EXTERNAL_EFFECT` |
| 迟到完成释放新任务复用的槽位 | 槽位每次分配递增 `slot_generation`，租约绑定 `lease_id/request_id/attempt_id/cpu_epoch/worker_generation`；完成事件必须全字段匹配当前 `SlotLease` 才能释放 | `test_late_completion_cannot_release_reused_slot`、canonical `late-old-completion-fenced-from-reused-slot`；负对照 `NAIVE_LATE_COMPLETION_RELEASES_REUSED_SLOT` |
| CPU 下线、槽位复用、worker 替换把旧任务交给新租户 | CPU epoch、worker generation、slot generation 和租户字段组成栅栏；队列项、迁移记录、完成和取消均带租户；槽位回收后新租约使用新代次 | `oracle.check_slot_generations`、`check_queue_bindings`、`test_threaded_runtime`；canonical 中 `slot-1` 从 tenant-a 旧租约复用到 tenant-b 同名任务 |
| 旧 CPU 取消信号终止同名新任务 | 取消以 `target_request_id` 为稳定目标；带旧栅栏的信号与当前租约不匹配即拒绝；名称只作为展示字段，不作为路由身份 | `test_stale_cancellation_fence_is_rejected`、canonical `stale-cancellation-fence-rejected`；负对照 `NAIVE_CANCEL_BY_NAME_KILLS_SAME_NAME_NEW_TASK` |
| 任务在持续迁移中反复重启，既不成功也不失败 | 每次迁移递增 `migration_seq/restart_count`；达到 `max_migration_restarts=3` 后停止盲迁移，进入效果对账和一次幂等收敛执行 | canonical `continuous-migration-guard-converges-flap`；负对照 `NAIVE_MIGRATION_RESTART_NO_TERMINAL` |
| 无法确定是否执行的操作被伪装成成功或普通失败 | `UNKNOWN` / `COMMITTED_RESPONSE_LOST` 先打 `EXECUTION_OUTCOME_MARKED_IN_DOUBT`；能从效果账本确认则转 `SUCCEEDED`，查询不可用则最终 `IN_DOUBT` + 明确原因 | `test_unresolvable_outcome_is_explicit_in_doubt`、`test_committed_but_lost_response_reconciles_to_success`；负对照 `NAIVE_UNKNOWN_OUTCOME_TREATED_AS_SUCCESS` |
| 故障租户重试占满迁移队列，未受影响租户长期得不到调度 | 迁移队列为每租户 FIFO + 全局/每租户条目和字节上限；选择按 `served/weight` 做确定性加权最少服务；重试项支持 `available_at` 退避；超限返回 `MIGRATION_TENANT_QUOTA_EXCEEDED` | canonical 100 次洪泛仅 24 次进入默认小配额，76 次被拒；前 3 个调度选择为 `bad-flood-000, fair-c-order, fair-a-order`；`test_fair_queue_enforces_tenant_quota_and_backoff` |
| 恢复 2 秒内收敛、关联任务 5 秒内终态 | 逻辑时间戳和 `time.perf_counter()` 双度量；oracle 检查恢复墙钟/逻辑截止和每个请求终态延迟 | canonical 最大任务终态延迟 `1140ms`，恢复逻辑窗口 `100ms`、墙钟约 `0.046ms`；标准混沌最大终态延迟 `4440ms`，0 违规 |
| 正常租户吞吐 ≥ 基线 80%，P99 增幅 ≤ 15% | 固定种子配对阶段成本模型比较基线流水线与带身份/栅栏/幂等/公平/记账的安全路径；另跑真实 coordinator 热循环作为观测 | 本次标准报告吞吐比中位数 `0.9251`，P99 比中位数 `1.0927`；4000 次基准仍为 `0.9251/1.0924` |
| 五类内存都有真实上限 | 每 CPU 队列、迁移记录、完成事件、取消请求、恢复快照均同时限制条目数和估算字节；日志环形淘汰并计数，队列满走背压 | `test_fairness_bounds`、`run_capacity_stress` 8 项检查；`ResourceLimits.tiny()` 主动打满所有表面 |
| 未受影响租户公平性不下降 | 所有队列记录强制 `tenant_id`；公平队列不允许一个租户的队头阻塞其他租户；混沌覆盖多租户交错和并发准入 | canonical `unaffected-tenants` 与公平顺序检查；50 种子 ×150 步扩展混沌 0 不变量违规 |

## 核心协议

### 1. 身份分层

- `request_id`：受理请求的稳定身份，跨全局队列、CPU 队列、迁移记录、尝试、完成和取消不变。
- `task_name`：仅用于日志和人类可读展示；同名任务属于不同租户或不同请求时是不同实体。
- `effect_key`：默认 `effect:{request_id}:{operation}`，是外部状态操作的幂等键；
  `ExternalEffect` 按该键唯一保存已确认效果。
- `attempt_id/attempt_seq`：一次执行尝试；迁移或恢复创建新尝试，但不改变请求和效果键。

### 2. 代次栅栏

每个执行租约包含：

```text
lease_id + slot_id + slot_generation
request_id + tenant_id + attempt_id + attempt_seq
cpu_id + cpu_epoch + worker_id + worker_generation
```

CPU 下线时 `cpu_epoch` 递增并把相关槽位置为 `FENCED`；worker 崩溃/替换递增
worker generation；槽位重新分配时 `slot_generation` 单调递增。完成和取消只有在
栅栏元组与当前租约完全一致时才能释放槽位或作用于当前执行。陈旧事件只进入安全事件流和
幂等审计，不修改当前请求、槽位或其他代次。

### 3. 队列与调度

- 全局准入使用 `FairQueue`，每个租户有独立 FIFO，选择器按加权服务比排序。
- 每个 online CPU 有独立 `BoundedQueue`，同时限制条目数和字节数。
- CPU 缩容/worker 崩溃时，CPU 队列项和活动租约被转成 `MigrationRecord`，
  并进入迁移备用 `FairQueue`；旧 CPU epoch 立即失效。
- 迁移队列有全局上限、每租户上限和字节预算；故障租户的超额重试被显式拒绝，
  不会把队列变成无界 FIFO。
- 终态请求的所有队列项在终态转换时清除；调度器和 CPU 分发器遇到残留终态项直接丢弃，
  防止旧队列项把已终态请求重新激活。

### 4. 效果与终态

安全路径把“外部效果是否已提交”作为权威事实：

1. 执行提交时调用 `ExternalEffectStore.apply(effect_key, ...)`；同键返回同一效果并累计
   `application_count`，不同身份/载荷使用同键会产生 `EFFECT_KEY_IDENTITY_CONFLICT`。
2. 正常完成仅在当前尝试和当前槽位栅栏匹配，或效果账本已确认时，才把请求线性化为
   `SUCCEEDED`，且只执行一次终态转换。
3. 已确认效果之后到达的失败/未知完成不能覆盖成功；协调器按效果账本对账为成功。
4. 外部响应丢失但效果已提交时，先标记 `IN_DOUBT` 不确定性；恢复查询效果账本后成功。
5. 若在截止时间内无法确定执行结果，请求进入明确的 `IN_DOUBT` 终态，携带
   `IN_DOUBT_UNRESOLVED_EXPLICIT`，既不是 `SUCCEEDED` 也不是普通 `FAILED`。
6. 取消只能作用于稳定 `request_id` 和有效当前栅栏；若效果已提交，取消不能撤销外部效果，
   请求按已确认效果收敛为成功。

每个请求最终只可能有一个 `SUCCEEDED`、`FAILED`、`IN_DOUBT` 或 `CANCELLED` 终态；
`oracle.check_invariants()` 独立检查终态完整性、延迟、效果账本、槽位代次、队列租户绑定、
迟到结果释放路径和恢复截止时间。

### 5. 有界内存

默认 `ResourceLimits` 的关键上限如下，均可构造覆盖：

| 状态面 | 条目上限 | 字节上限 | 超限行为 |
| --- | ---: | ---: | --- |
| 全局准入队列 | 512 | 512 KiB | 拒绝准入/调度背压 |
| 每 CPU 工作队列 | 256/CPU | 256 KiB/CPU | 该 CPU 不入队，尝试其他 CPU 或背压 |
| 迁移备用队列 | 1024；每租户 128 | 4 MiB | 全局/租户配额拒绝并计数 |
| 迁移记录 | 4096 | 4 MiB | 硬上限并记录容量违规 |
| 完成事件环 | 8192 | 8 MiB | 环形淘汰最旧并计数 |
| 取消请求队列 | 4096 | 2 MiB | 硬队列背压 |
| 恢复快照环 | 1024 | 4 MiB | 环形淘汰最旧并计数 |
| 请求/尝试/槽位/效果/审计 | 8192/16384/256/16384/12000 | 各自预算 | `BoundedMap`/日志强制 |

容量测试使用 `ResourceLimits.tiny()`，把上述表面压到 4–12 条级别，确认容器长度和字节数
永不越界，且拒绝/淘汰路径确实发生。

## 代码结构

```text
rseq_cpu_restart_window_validator/
  limits.py       # ResourceLimits、2s/5s 与 SLO 门禁
  bounded.py      # BoundedQueue/BoundedLog/BoundedMap/FairQueue
  models.py       # Request/Attempt/SlotLease/Migration/Completion/Cancel/Snapshot
  coordinator.py  # 代次栅栏、队列搬运、幂等效果、取消、恢复、settle
  oracle.py       # 独立不变量与 deadline/内存检查
  legacy.py       # 裸名称、无代次、无幂等、无界队列负对照
  scenarios.py    # canonical 事故剧本与 tiny 容量压力
  chaos.py        # 固定种子随机混沌战役
  performance.py  # 配对 SLO 成本模型与真实热循环
  acceptance.py   # 34 项验收聚合和 JSON 报告
  cli.py          # demo/chaos/acceptance/benchmark/capacity
tests/            # 17 个 unittest，含线程并发准入
validate.py       # python validate.py 入口
run_checks.sh     # compileall + unittest + strict acceptance
```

## 编程式使用

```python
from rseq_cpu_restart_window_validator import RuntimeCoordinator, run_canonical_scenario

report = run_canonical_scenario()
assert report.passed

coord = RuntimeCoordinator()
coord.register_tenant("tenant-a")
coord.add_cpu("cpu-0", slot_ids=["slot-0"], worker_id="worker-0")
coord.admit("req-1", "tenant-a", "report-job", at_ms=1)
coord.schedule_admissions(at_ms=1)
coord.dispatch_cpu("cpu-0", at_ms=2)
attempt_id = coord.requests["req-1"].current_attempt_id
coord.execute_attempt(attempt_id, at_ms=3, outcome="COMMITTED")
event = coord.create_completion(attempt_id, "SUCCEEDED", at_ms=4)
decision = coord.deliver_completion(event, at_ms=4)
print(decision.code, coord.requests["req-1"].terminal_outcome)
```

## 接入真实运行时的映射

- 将稳定 `request_id` 和 `effect_key` 写入 WAL/外部系统幂等表，不能只依赖内存队列或任务名。
- CPU/worker/slot 使用独立单调 incarnation；所有完成、取消和迁移 ACK 携带完整栅栏。
- 槽位回收必须经过“旧租约 fence → 恢复对账 → 代次递增 → 新租约”的顺序；
  迟到消息按栅栏拒绝释放，而不是按 `slot_id` 无条件操作。
- 迁移队列必须是租户感知的有界队列；故障租户使用 per-tenant quota、退避和熔断，
  调度器保持加权公平或 deficit round-robin。
- 恢复时先重放 WAL/效果账本和快照校验和，再决定成功、幂等重试或 `IN_DOUBT`；
  `IN_DOUBT` 必须有可解释原因和后续对账入口，不能向用户报告伪成功或普通失败。
- 内存上限应同时作用于队列条目、事件负载和索引；事件环淘汰不能删除尚未完成对账的权威状态。
