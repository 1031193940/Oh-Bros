# Oh-Bros ICDD v2.1 独立反例驱动开发最终实施规范

> 自包含交接 · [v0.17.3](../../pyproject.toml) · 主干基线 `a44d12afbd15a63fbdad41ec26e2dabedb288bd0`
>
> **当前停在 A0 六项失败清理后。** `main` 的 `v0.17.3` 基线已含六项核心修复，包含本文的 A0 工作树在此基础上修复了六项回归失败。下一步核对运行树、验绿并做 A0 单臂体检。重型 ICDD v2.1（U1–U6）和三臂试验均冻结。本文不授权落盘、重装、解冻或发布。

## 0. Quick-Start（后续实施快速读取与核验入口）

以 `main` 的 `v0.17.3` 为锚点，在包含 A0 修复和本文的工作树或对应提交上核验。运行基线见 §2，解冻门见 §3.3，未来对比红线见 §4.8.5。

从仓库根目录用 PowerShell 核对。祖先检查允许后继提交，不能证明后继仍保留相同语义。若 HEAD 已移动，先审计从锚点到当前树的差异，尤其是 §1 的约束和 §2 的守卫。

```powershell
$base = 'a44d12afbd15a63fbdad41ec26e2dabedb288bd0'
git rev-parse HEAD
git merge-base --is-ancestor 67f9d4250e4edd8093d007aab7e4bc06653365c7 $base
if ($LASTEXITCODE -ne 0) { throw '主干锚点缺少核心修复' }
git merge-base --is-ancestor $base HEAD
if ($LASTEXITCODE -ne 0) { throw '缺少主干锚点或当前分支不含该提交' }
git status --short
$a0 = @(
    'src/oh_bros/storage/sqlite_ledger.py'
    'src/oh_bros/task_ops.py'
    'tests/test_v017_fix4_atomic_supersede_spec.py'
    'tests/test_v08_f14_f15_telemetry_spans_spec.py'
    'tests/test_v08_p0_p1_arch_guards_spec.py'
    'docs/dev/icdd-v2.1-final-plan.md'
)
foreach ($file in $a0) {
    if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { throw "缺少 A0 文件：$file" }
}
git diff --stat $base
git diff $base -- @a0
if ($LASTEXITCODE -ne 0) { throw '无法核对 §2.2 的运行树差异' }
uv run --frozen --all-extras python -c "from typing import get_args; from oh_bros.contracts import CheckMode,TaskState,VerificationBinding,VERIFICATION_VERSION; from oh_bros.storage.sqlite_ledger import SCHEMA_VERSION; assert (SCHEMA_VERSION,VERIFICATION_VERSION,len(get_args(CheckMode)),len(VerificationBinding.model_fields),len(TaskState))==(7,2,4,13,11); print(get_args(CheckMode),list(VerificationBinding.model_fields),[s.value for s in TaskState])"
if ($LASTEXITCODE -ne 0) { throw '基线契约漂移，按 §1 核查' }
$specs = @(git ls-files 'tests/test_v017_fix*_spec.py')
if ($specs.Count -ne 8) { throw '核对 §2 回归清单后再运行' }
uv run --frozen --all-extras pytest -q @specs
if ($LASTEXITCODE -ne 0) { throw '底座回归失败' }
```

| 接手角色 | 读取顺序 | 停止条件与交付物 |
|---|---|---|
| 即时执行者 | §1 → §2 → §3，计量定义见 §4.8 | 交付清理差异核验、绿基线、安装指向、A0 逐组证据与人工结论。止于解冻门。 |
| 未来实现者 | 先查 §3.3 的书面 Go，再读 §4 的八项闭环与 §5 | 缺 Go 保持归档。获批后逐片交付测试、负例、兼容证明和盲审记录。 |
| 评审与量化负责人 | §1、§3.3、§4.5–§4.8、§5 | 复核身份隔离、逐例判定、分母、功效与成本。不得用校准数据宣布收益。 |

本文用 `[已落地 main a44d12a]` 表示主干锚点事实，`[A0 已修复]` 表示当前 A0 清理树相对锚点的增量，
`[下一阶段执行]` 表示待操作事项，`[estimate]` 表示待预注册的假设或算例，`[已冻结 · 解冻后实施]` 表示当前无实施授权。
源码相对名以 `src/oh_bros/` 为根，测试相对名以 `tests/` 为根。尖括号路径为运行期位置。计量沿用[全生命周期计划](v0.17-perf-cost-50pct-plan.md)的口径，历史九个 Run 不充当本轮样本。

## 1. 决策总览与硬不变量（Locked Decisions & Hard Invariants）

### 1.1 锁定决策

| 决策 | 选择 | 工程后果 |
|---|---|---|
| Fork 1=A | evidence-only，不可变、Run 内寻址的反例包 | 仅宿主在验证副本加载。禁止自动加入目标仓库、补丁、集成树或交付物。 |
| Fork 2=B | simultaneous 3-arm pilot，A0 + A1 + B | 同一注册单元、同一基树、同期随机顺序。A0 为修复后常规流程，A1 为等预算自写测试，B 为独立反例。禁止分期借历史对照。 |
| V21-Fork-A | 12–24 组非决策性校准优先 | 先在真实 A0 上校准计量与任务分层。三臂可运行后才做独立的 triplet 试跑，无样本结转。 |
| Phased Stop-Loss | 底座先行，重型 ICDD v2.1 归档冻结 | 六项修复只满足前置条件。A0 体检和人工解冻缺一不可，禁止自动启动引擎、试验台或正式招募。 |

### 1.2 [已落地 main a44d12a] 兼容边界

| 边界 | 锚点事实与后续约束 |
|---|---|
| [账本](../../src/oh_bros/storage/sqlite_ledger.py) | `SCHEMA_VERSION == 7`。保留 v7 的幂等增列和旧库读写，本文不批准迁移。 |
| [契约](../../src/oh_bros/contracts.py) | `CheckMode` 仅 `must_pass`、`red_to_green`、`expect_red`、`no_regression`。阶段、证据强度均不得编码成第五种模式。 |
| 证明 | `VerificationBinding` 仍为 13 字段，冻结、严格、拒绝额外字段。`VERIFICATION_VERSION = 2`，只有 H3 严格证明语义正式激活时才升版并隔离旧证明。 |
| 状态 | `TaskState` 恰为 `prepared`、`queued`、`running`、`succeeded`、`failed`、`interrupted`、`cancelled`、`accepted`、`needs_decision`、`findings_logged`、`superseded`。阶段进度不得扩充枚举。 |
| 进程与依赖 | 沿用[零守护进程模式](../../README.md)，新增 daemon / scheduler 均为 0。向上依赖边 0，非平凡 SCC 0，拓扑排序覆盖所有物理模块，禁止通过扩白名单过关。 |
| 历史数据 | 旧 `TaskBrief`、旧账本、旧审查及回放输入可反序列化。未启用新语义时 JSON 字节、摘要和旧测试行为保持一致，禁止批量回填或改写旧证据。 |

13 个字段按声明顺序为 `run_id`、`state_id`、`intent_revision`、`spec_digest`、`effective_spec_digest`、
`contract_sha256`、`review_policy_digest`、`diff_sha256`、`tree_fingerprint`、`frozen_dir_digest`、
`environment_digest`、`verification_version`、`verify_gen`。`binding_sha256` 是派生属性。

[架构守卫](../../tests/test_v08_p0_p1_arch_guards_spec.py)的 `REMAINING_UPWARD` 和 `REMAINING_COMPONENTS` 均空。
`a44d12a` 的分层表漏登 `host_usage`。§2.2 已在 T 层登记该模块，未放宽守卫。运行树仍须通过 §3.1 的向上边、SCC、拓扑排序与冷启动检查。

## 2. 当前落地台账（Phase 2 六项底座修复与 A0 六项失败清理）

### 2.1 [已落地 main a44d12a] 六项修复与八份新增回归

`main` 的 `v0.17.3` 基线（`a44d12afbd15a63fbdad41ec26e2dabedb288bd0`）已包含 `67f9d4250e4edd8093d007aab7e4bc06653365c7` 的全部六项核心修复。下表只统计原修复范围，§2.2 单列后续清理。

核对范围 `27fca71795a30b031eb9d02b28b4b1ee7585c1db..67f9d4250e4edd8093d007aab7e4bc06653365c7`，40 个文件，+2864 / −591。下表列出验收入口，最后一列为本范围内新增的测试文件。

| 修复 | 生产模块、入口与边界 | 新增回归 |
|---|---|---|
| Fix 1 显式模式 | [workspace/context_pack.py](../../src/oh_bros/workspace/context_pack.py) 的 `_PACK_FORMAT_VERSION="v4"` 使旧包缓存失效，存储和呈现有效模式。[task_ops.py](../../src/oh_bros/task_ops.py) 的 `prepare_task_operation` 对 bugfix/refactor 写任务中有命令无模式的 brief AC 返回 `missing_check_mode`，含 `spec*`。 | [test_v017_fix1_check_mode_context_pack_spec.py](../../tests/test_v017_fix1_check_mode_context_pack_spec.py) |
| Fix 2 验证绑定 | [quality/binding.py](../../src/oh_bros/quality/binding.py) 的 `build_integration_verification_binding` 统一 [workspace/integrator.py](../../src/oh_bros/workspace/integrator.py) 的 `_verify_integration` 与 `collect_integration_observations`。`hydration_extra_env` 对齐水合环境，未知键拒绝猜测，`contract_sha256 == "unreadable"` 失败关闭。 | [test_v017_fix2_binding_alignment_spec.py](../../tests/test_v017_fix2_binding_alignment_spec.py) |
| Fix 3 独立性 | C 层 [check_rules.py](../../src/oh_bros/check_rules.py) 统一作者、独立性和改派判定，[quality/independence.py](../../src/oh_bros/quality/independence.py) 重导出。`plan_reroute_exclusions` 分开硬排除与临时 `soft_avoid`，显式 `reroute_agent` 也复核。 | [test_v017_fix3a_independence_core_spec.py](../../tests/test_v017_fix3a_independence_core_spec.py) · [test_v017_fix3b_independence_consumers_spec.py](../../tests/test_v017_fix3b_independence_consumers_spec.py) |
| Fix 4 原子替代 | `storage/sqlite_ledger.py` 的 `Ledger.record_decision`、`_check_supersede` 统一事务和替代链校验，`task_ops.py` 的 `decide_task_operation` 经 [mcp_server.py](../../src/oh_bros/mcp_server.py) 返回替代任务标识和修订号。 | [test_v017_fix4_atomic_supersede_spec.py](../../tests/test_v017_fix4_atomic_supersede_spec.py) |
| Fix 5 恢复与交付 | [runtime.py](../../src/oh_bros/runtime.py) 的 `AutonomousDagRuntime._advance` 配合 `run_leases` 保护检查点。[quality/bugfix.py](../../src/oh_bros/quality/bugfix.py) 的 `evaluate_request` 经账本 `bugfix_evaluation_snapshot`、`commit_bugfix_delivery_cas` 和 `_bugfix_p4_lock` 保证谱系与交付一致。 | [test_v017_fix5a_runtime_dag_leases_spec.py](../../tests/test_v017_fix5a_runtime_dag_leases_spec.py) · [test_v017_fix5b_bugfix_lineage_spec.py](../../tests/test_v017_fix5b_bugfix_lineage_spec.py) |
| Fix 6 沙箱自检 | [quality/selfcheck_portal.py](../../src/oh_bros/quality/selfcheck_portal.py) 的 `SelfCheckPortal` 在 `ws.work_dir` 内接收请求。[runner.py](../../src/oh_bros/runner.py) 在 Step 8 观察前清理，[workspace/isolation.py](../../src/oh_bros/workspace/isolation.py)、[workspace/scope_guard.py](../../src/oh_bros/workspace/scope_guard.py)、[workspace/snapshot_evidence.py](../../src/oh_bros/workspace/snapshot_evidence.py) 排除门户内容并检查链接。 | [test_v017_fix6_sandbox_selfcheck_portal_spec.py](../../tests/test_v017_fix6_sandbox_selfcheck_portal_spec.py) |

### 2.2 [A0 已修复] A0 全量回归审计与清理

`main` 的 `v0.17.3`（`a44d12a`）上，A0 全量审计共 **8,496 项，8,490 passed，6 failed**。当前 A0 工作树修复全部 6 项，涉及 2 个生产文件和 3 个测试文件（+87 / −9），加上本文共 6 个文件，清单见 §0。上述测试数字只描述修复前的结果，不能据此推算修复后的全量通过数或 §3.3 的真实交付率。

| 失败数 | 失败节点与原因 | 本轮修复与守恒条件 |
|---|---|---|
| 4 | `oh_bros.host_usage` 未进入[架构与 CLI 守卫](../../tests/test_v08_p0_p1_arch_guards_spec.py)。`test_upward_edges_only_shrink`、`test_p1_edges_are_clear`、[P6 联测](../../tests/test_v08_p6_f2_f5_integration_spec.py)的 `test_f5_zero_scc_upward_edges_and_ui_cold_start` 因分层缺项失败。`test_public_surface_baseline` 漏列 [cli.py](../../src/oh_bros/cli.py) 已注册的 `host-usage`。 | `LAYERS["T"]` 登记 `host_usage`，CLI 基线补 `host-usage`。`test_cold_start_isolation` 追加 `("host_usage", ("cli", "hooks_cmd", "mcp_server", "runtime", "ui.service"))`，属于新增覆盖。保留零向上边与零非平凡 SCC，[host_usage.py](../../src/oh_bros/host_usage.py) 和 P6 测试不改。 |
| 1 | 冻结用例 [tests/test_m1_win_sandbox_failfast_spec.py](../../tests/test_m1_win_sandbox_failfast_spec.py) 的 `test_decide_cancel_hang_records_liveness_strike` 观察不到显式取消挂起任务的回调。 | [task_ops.py](../../src/oh_bros/task_ops.py) 的 `decide_task_operation` 注入 `_record_decision_liveness_strike`，恢复 [CircuitBreakerManager.record_liveness_strike](../../src/oh_bros/discovery/circuit_breaker.py)。[storage/sqlite_ledger.py](../../src/oh_bros/storage/sqlite_ledger.py) 的 `Ledger.record_decision` 把同连接的 `_DecisionWrites` 传给 `liveness_strike_recorder`。未传回调仍走 `_next_liveness_record`。单个 `BEGIN IMMEDIATE` 内裁决与熔断记录同提交、同回滚，账本不向上导入路由层。 |
| 1 | [v0.8 遥测断言](../../tests/test_v08_f14_f15_telemetry_spans_spec.py) 的 `test_compute_audit_report_keys_are_preserved` 仍按旧键集比较。 | 对指定 `run_id` 的 `compute_audit_report` 增补 `lifecycle_token_kpis` 期望值，与 `compute_lifecycle_token_kpis` 对齐。保留 `critical_path`、`token_kpis` 与无 Run 限定的原断言，未更改生产审计语义。 |

[Fix 4 回归](../../tests/test_v017_fix4_atomic_supersede_spec.py) 的 `test_cancel_hang_strike_is_atomic_through_mcp` 分别检查提交与注入故障回滚，断言同一写事务且回调一次。冻结节点 `tests/test_m1_win_sandbox_failfast_spec.py::test_decide_cancel_hang_records_liveness_strike` 保持原样。

## 3. 下一阶段即时执行方案（核验运行树 → A0 基线体检与 12–24 组校准）

### 3.1 [下一阶段执行] 核验清理差异与绿基线

从拟采样的运行树执行 §0，确认 `HEAD` 包含 `main` 的 `v0.17.3` 锚点。按 §2.2 逐项核对 `git diff $base -- @a0` 中的实现与测试；若本文尚未跟踪，需直接读取文件核对，`git diff` 不显示未跟踪文件。仅有版本锚点、缺少修复或工作区存在未解释差异时停止采样。无需重复应用历史守卫补丁。

再运行下列定向检查及[仓库 CI](../../.github/workflows/ci.yml) 的 Python 全量门禁。每条都保留树、版本、返回码、跳过原因和失败节点。只跑文档测试不能称为全绿。

```powershell
uv run --frozen --all-extras pytest -q tests/test_v08_p0_p1_arch_guards_spec.py tests/test_v08_p6_f2_f5_integration_spec.py tests/test_m1_win_sandbox_failfast_spec.py::test_decide_cancel_hang_records_liveness_strike tests/test_v017_fix4_atomic_supersede_spec.py tests/test_v08_f14_f15_telemetry_spans_spec.py::test_compute_audit_report_keys_are_preserved tests/test_docs_surface_drift_spec.py
if ($LASTEXITCODE -ne 0) { throw 'A0 定向回归失败' }
uv run --frozen --all-extras ruff check src tests scripts
if ($LASTEXITCODE -ne 0) { throw 'ruff 失败' }
uv run --frozen --all-extras mypy src/oh_bros
if ($LASTEXITCODE -ne 0) { throw 'mypy 失败' }
uv run --frozen --all-extras pytest -q
if ($LASTEXITCODE -ne 0) { throw '全量回归失败' }
```

### 3.2 [下一阶段执行] Windows 本机工具与运行树核对

本机工具已为 `0.17.3`。版本号不能区分发布树与本轮清理树。采样前在长期保留的本地主干目录核实安装来源、两个入口及宿主实际加载的代码，留存与 §3.1 同树的证据。

```powershell
git rev-parse HEAD
uv tool list
Get-Command oh-bros,oh-bros-mcp -All | Select-Object Name,Source
oh-bros --version
oh-bros host-usage sync --help
oh-bros status --help
```

核对同步帮助含 `--run-id` 和 `--conversation`。项目内 `uv run` 结果不能替代 PATH 工具验证。安装来源不明、仍加载旧进程或出现双版本均记 Hold。若需切换安装，另行授权并记录恢复点，重连后复核。禁止将长期安装指向临时 worker 工作树。

### 3.3 [下一阶段执行] A0 基线体检与解冻门（A0 Baseline Health Check & Unfreeze Gate）

**锁定采样协议。** 本轮尚无体检结果。看结果前选定 12–24 组真实独立交付单元，一组一个任务，锁定截止时间、随访窗、预算和任务清单。全生命周期 Host + Worker 计量，含失败、取消、重派和重试。按 bugfix/refactor × 普通/高风险分四层，高风险层含 CRITICAL 并保留原等级。优先每层至少 3 组，记录真实抽样比例。只纳入已有交付授权和可独立判定的任务，先锁定排除条件。冻结期间每组仅运行真实修复后 A0，不搭建 A1/B，也不把单臂观测称作配对数据。

每组登记单元 ID、基树、合约、任务与风险、模型家族/版本、机器、缓存冷热、适配器、预算、交付标签、独立验收和跟踪窗口。一个单元可跨多个 Run、修复轮和 attempt。保留逐次失败、取消、重开与耗时。输出下列逐组记录及分层汇总。

| 观测 | 分母与证据 |
|---|---|
| 真实交付率 TDR | 按 §4.8 的预定标签与独立留出验收逐个判定，成功单元数 / 全部入组单元数。另列首次通过率和最终通过率。无交付回执、超时或只有候选补丁均计 0。 |
| 逃逸缺陷与返工 | 记录审查拦截的唯一根因、从失败审查到重交的轮数和耗时。独立复验或交付后固定窗内发现的逃逸单列严重度、归因与分母（实际交付数）。同一根因跨轮去重，重做成本全部保留。 |
| 计量完整性 | 按生命周期对账宿主调用、worker attempt、失败与重试的 `usage_events`。分来源报应有数、完整数、隔离/冲突/缺失数。既要逐事件一致，也要汇总对齐外部计量。 |
| 墙钟和成本 | 报首个授权动作至最终判定的总墙钟、人工等待、活跃区间并集、Host/Worker 分项总量和净量，列中位数、P90、全体合计及每成功交付成本。并行时长不得相加，零成功则单价不可估。 |
| 运行健康 | 在受限沙箱核对请求、脱敏响应、越权链接拒绝、清理与 diff 排除。集成路径核对最新 FULL、状态/摘要/代次与审查覆盖，本地修复核对谱系和交付回执。按适用次数报成功率，未覆盖的路径另做受控探针，不混入 TDR。 |

**计量操作。** 确认 `usage_v2` 开启，首事件前统一 `lifecycle_id`。对 Antigravity 使用真实会话、Run、阶段和不重叠的闭区间步骤。下列变量来自逐组登记表。同一会话跨阶段时分段导入，禁止整段重复分摊。

```powershell
oh-bros host-usage sync --run-id $runId --conversation $conversationId --lifecycle-id $lifeId --phase-id $phaseId --min-step $firstStep --max-step $lastStep --json
```

核对 `sync_antigravity_transcript_usage` 的 `recorded_usage_events`、`skipped_duplicates`、`skipped_conflicts`、`skipped_incomplete` 与 `Ledger.list_usage_events`。
重复同步可新增 0 行，须逐事件核对既有行。按 `(source, adapter, session_key, counter_epoch, counter_stream, event_id)` 去重，累计计数按水位取差。该命令只导入 Antigravity 会话。其他宿主的原始计量可供排查，不能替代要求的同步对账。缺数标 `unverified` 并 Hold，禁止填零或移除整组。
归一化后 `T = input_tokens + output_tokens`，`N_net = T - cached_input_tokens`。缓存写入及推理按适配器语义只算一次。以全体合计对账，禁止只算成功尝试。

**防泄漏与 ITT（intention-to-treat）。** 固定输入后再分配 ID，留出验收、答案、未来提交和盲评结论由独立观察者保管。禁止跨组共享会话、解法、补丁或可读缓存。失败可修复但不得重置计时、预算或分母。未完成随访先标待定，到截止仍缺证据按失败计。外部中断保留原因并另报敏感性分析。校准样本、同源变体与调参反馈不得进入正式队列。

**逐组计数与归因。** 下列指标按整批汇总，分层另报。首组前固定价格表、成本单位、归因人和可复核规则。§4.8 沿用同一口径。

- `TDR` 为真实成功交付数 / 全部入组数。`EDR` 为实际交付后在独立复验或固定随访窗确认有逃逸缺陷的单元数 / 实际交付单元数。每个受影响单元只计一次，逃逸根因另列、跨轮去重。未交付仍计入 TDR 分母和成本。
- 平均盲审轮数为全部盲审轮次 / 全部入组数，含首审。同一版并行审查合为一轮。一次审查退回引发的修复与重交计一次返工，首审本身不计返工。`R2` 为审查返工 `>= 2` 轮的任务数 / 全部入组数，不能用平均盲审轮数代替。未到审查即失败须单列。
- 独立复核者仅据实现前可见的输入和约束，逐根因记录可提前构造的反例、预期行为和对应失败证据。环境故障、需求变更或事后才可知的答案不计。记可由实现前反例暴露的独立逃逸根因数为 `K`。
- 可预防审查返工成本占比 `C` 独立于 `K` 计算。分子覆盖审查已拦截、可由实现前反例暴露的问题。`C` = 这些问题引起的修复、重验、重审等去重成本 / 全部入组任务的全生命周期 Host + Worker 总成本。逐事件归属，混合原因不得重复计费。拒绝用返工次数或成功子集近似成本。

**Human Go / Hold / No-Go Unfreeze Gate。** 下列阈值已锁定。先验数据，再判直接 No-Go，最后才检查必要条件。按未舍入值比较，留存判定人、日期、树、分层表、原始分母、失败归因、成本上限和允许启动的切片。

| 顺序与判定 | 条件 | 动作 |
|---|---|---|
| 1 · Hold | 安装或 §3.1 未绿、样本或随访不足、`usage_events` 与 `oh-bros host-usage sync` 未达 100% 闭环对账、分母为零、成本或归因不清、沙箱/证明探针失败、泄漏或底座缺陷未隔离 | 暂停，保留完整 ITT 表。修正计量或底座后另开独立复测批次。 |
| 2 · 直接 No-Go（不需要执行 ICDD v2.1） | **同时**满足 `A0 TDR >= 90%`、`A0 EDR <= 5%`、平均盲审轮数 `<= 1.5`、`R2 <= 15%`，**或**可预防审查返工成本占比 `C < 15%` | 继续使用 A0，归档重型路线。成本分支独立成立，即使逃逸分支达到下行门槛也不解冻。 |
| 3 · 进入对比评估的必要条件 | 仅当 （`A0 EDR > 5%` 且 `K >= 2`）**或**（`R2 >= 25%` 且 `C >= 15%`） | 满足任一分支才可提交人工评估。两者均不满足则维持冻结，证据处于灰区记 Hold，已确认无可预防机制或代价超预算记 No-Go。 |
| 4 · 人工 Go | 无 Hold 或直接 No-Go、满足第 3 行必要条件，且人工确认机制可检验、独立家族容量和试验预算充足，书面列明范围 | 仅允许按 §5 前驱关系启动获批切片，另行预注册三臂校准。不得据此宣称 ICDD 有效或直接启动正式对比。 |

**无书面 Go，U1–U6 一律冻结。** 新证据须重新过门，校准数据不得用于正式推断。

**[estimate] 解冻后的 12–24 triplets。** 待 U6 可用，用另一批单元检查三臂隔离、预算可达性、各层不一致对比例、基准成功数、观察者一致率和计量缺口。每组同时含 A0、A1、B。只报告描述量与不确定性，不能提前检验、择优停机或并入正式试验。重估样本量后，另锁正式清单、分析程序和决策门。

## 4. 已冻结的 ICDD v2.1 完整工程规格（B1–B4 & H1–H4 逐项闭环蓝图）

**[已冻结 · 解冻后实施]** B1–B4 为阻塞项，H1–H4 为高优先级约束。以下增量的类型、字段、错误码和流程均为设计契约。先定义可验证的数据，再定义发布和消费，最后定义效果判定。

### 4.1 B1 · 旧绑定、序列化与证据身份

**[已在 a44d12a 落地部分]** Fix 2 的 `full_digest` 按有序参数和确定性 JSON 计算 SHA-256。writer 的 `brief.model_dump(mode="json")` 参与完整 spec。
`check_rules.compute_spec_digest` 则选择 AC、非目标和冻结路径。集成 `compute_effective_spec_digest` 另计有效检查、冻结路径和许可更新。
[quality/blind_review.py](../../src/oh_bros/quality/blind_review.py) 的 `_contract_spec_digest` 有条件地绑定意图。回放游标独立计算摘要。这些入口不能相互代替。

**[已冻结 · 解冻后实施增量]**

- `TaskBrief` 增加 `stage0_bundle_sha256: str | None = None` 与 `stage0_bundle_ref: str | None = None`。须同时缺省或同时存在，前者为小写 64 位十六进制，后者限定本 Run 内容地址，重新计算后必须匹配。标记由 H1 约束。
- 用 `model_serializer(mode="wrap")` 调用原 handler，仅当新增字段未设置或为 `None` 时删除相应键，涵盖 H1 标记、嵌套 dump、Python/JSON 和持久化。禁止全局 `exclude_none`，旧字段原本输出的 null 必须保留。
- 先按原算法生成各自旧输入。无包、无标记时走原字节路径，不加空数组、分隔符或版本盐。有值时按稳定任务 ID 排序绑定任务、标记及包身份，缺包的合法单阶段只绑定标记。采用规范 UTF-8 JSON、固定域和长度边界，禁止裸字符串拼接。
- 例示折叠规则为 `SHA256(canonical_json(["icdd-v2.1/binding", old_effective, entries]))`。完整结果进入原 13 字段中的 `effective_spec_digest`。下表各域各自计算，延续已有短摘要接口，权威比较另核完整包哈希。不得将短摘要当作文件完整性凭据。

| 消费位置 | 必须一致的变化 |
|---|---|
| `quality/binding.py` 与集成观察 | 写证明、收集观察、判命中用同一个排序和折叠函数，保持旧环境、合约和代次校验。 |
| `<run_dir>/integration/proof.json` | 在证明域折叠进有效摘要，带包时附完整包身份。写入、运行时复核、发布门和 apply 都重算，禁止仅凭旧账本行放行。 |
| 盲审 | `blind_review._contract_spec_digest` 在原意图绑定后按审查域纳入相同身份。出包与核验同步，旧 verdict 不跨包。 |
| [quality/review_replay.py](../../src/oh_bros/quality/review_replay.py) | 在游标域扩展原输入，沿用 `review_replay_cursors` 的 `(task_id, attempt)` 主键与 `binding_sha256`。不符返回 stale，清空可复用资格，不能续用已完成项。 |

**验收**　以锚点生成黄金样本，旧 JSON、完整摘要、短摘要及游标逐字节相同。只换一个包、标记或贡献者身份，验证所有新绑定同时失效。半对字段、跨 Run 引用、不可读内容均拒绝。

### 4.2 B2 · Fork 1=A 的不可变证据与四条反馈通道

**[已在 a44d12a 落地部分]** Fix 6 的 `SelfCheckPortal.request_pending`、`poll_and_run` 支持工作区内 `.oh-bros-portal/` 和旧 `attempt_dir`。
`_project` 输出只读脱敏结果和 `selfcheck_latest.json` 指针。投影不构成宿主证明。符号链接、重解析点及 Windows 目录符号链接须检出并安全清理。

**[已冻结 · 解冻后实施增量]**

1. 宿主持有 `EvidenceBundleV1`。严格对象包含版本、Run/意图、来源任务/attempt/revision、基树与合约摘要、前驱摘要、规范路径及逐文件长度和 SHA-256、反例引用列表、逻辑 AC/模式、预期行为、脱敏失败证据与贡献者来源。拒绝未知字段、重复路径、大小写碰撞和未声明字节。
2. `CounterexampleRef` 只引用包内相对路径、内容摘要、AC 和用例身份。清单与反馈均无 `cmd` 字段、无审批令牌、无密钥或外部可执行指令。执行命令只取宿主已批准的检查目录，证据内容按不可信数据处理。隐藏评分用例独立保管。
3. 在 `<run_dir>/evidence/bundles/` 内按规范清单及所含文件摘要寻址。自身摘要放在外层引用，避免自引用。宿主临时写入、校验、刷盘、无覆盖原子发布，文件 `0o444`，目录与平台权限隔离写入者。既有同地址只可复核复用。每次打开防链接并复算哈希，越界、冲突、缺失或不可读即停。
4. `_VirtualBundleOverlay` 与现有 `_FrozenOverlay` 分开管理虚拟证据与仓库冻结内容，在一次性验证副本按受控映射载入同一测试包，前后核验基树、文件与恢复结果。拒绝覆盖未声明文件、链接与路径穿越。沿用沙箱和网络限制，清理失败使证明无效。禁止向 worker 暴露宿主目录，禁止污染版本库、快照、diff、提交或发布树。

| 通道 | 宿主投影与重验点 |
|---|---|
| confined selfcheck | 从绑定包执行，只经 `.oh-bros-portal/` 返回有界、只读的 AC、模式、失败类别、脱敏预期/实际和包摘要。拒收伪造回执。 |
| inner-heal | 同 attempt 内按序号重发相同身份和最新差异诊断，复核树与预算。禁止把修订测试当作修复。 |
| outer `continue` | 取账本当前 revision 与包重新投影，作废旧自检凭据。会话恢复不能沿用过期上下文。 |
| outer `reroute` | 新 worker 重新取证、重跑独立性和模式校验。`clean_base` 与 `carry_diff` 均保持包身份，作者按实际携带的代码归因。 |

**验收**　同一失败走完四路，失败定位可用、秘密及命令不外泄。篡改指针、换包、伪造通过、链接逃逸、半写及中断恢复全部失败关闭，最终树中反例文件数为零。

### 4.3 B3 · 两阶段 Stage-0 → Bundle → Stage-1

**[已在 a44d12a 落地部分]** [workspace/feature_partitioner.py](../../src/oh_bros/workspace/feature_partitioner.py) 的 `ContractStageSpec` 和 `validate_and_partition_feature` 校验非空路径、阶段依赖及并行切片重叠。
`prepare_dag_operation` 当前合并 `stage0_contract` 与 `stage1_slices` 后按顺序准备，尚无证据发布屏障。

**[已冻结 · 解冻后实施增量]**

| 顺序 | 持久化与失败语义 |
|---|---|
| 分区 | 规范化 `contract_paths`，对所有 Stage-1 写域检查路径、目录、glob 及大小写交集，含串行依赖。重叠或不能证明互斥时报 `stage0_contract_scope_overlap`。把合同路径并入全部 Stage-1 `frozen_paths`，拒绝冲突的 `allow_frozen_path_updates`。 |
| Phase-1 | `prepare_dag_operation` 先验证整图并固化计划、意图、基树与映射，只物化 Stage-0。Stage-1 仅保存描述，不创建可领取任务、派发授权或执行租约。无标记的旧 DAG 走原路径。 |
| 验证 | 仅允许同一修订上完整 FULL 成功、通过所需独立审查且已接受的 Stage-0 发布。抽样、延迟、陈旧、缺证明或仅自检报 `stage0_requires_full_verification`。原分区错误 `empty_contract_paths` 保留，发布时路径为空或实际无可验证文件报 `stage0_empty_contract_paths`。 |
| 原子发布 | `publish_stage0_evidence_bundle` 区分授权的项目合同变更与仅作证据的反例。先落不可变内容，再在持租约及 revision/intent/verify_gen CAS 下发布唯一可见引用。若有项目合同变更，Stage-1 基树须包含获准且已验证的合同。失败最多留下不可见孤包。 |
| Phase-2 | 复核引用，以 Run、意图、计划摘要、包摘要与 slice ID 作幂等键。按拓扑顺序物化 Stage-1，绑定实际父任务、冻结路径、标记和包。重复恢复只补缺，键同内容异即中断。完整映射持久化前禁止派发。 |
| 消费 | `Ledger.claim_task_attempt`、验证、接受、集成及交付逐次核当前前驱、批准状态、代次、基树、包和路径。缺失、串 Run 或过期均失败关闭，不回退普通 DAG。账本层只验低层契约及宿主传入的可信证据，禁止向上导入执行层。 |

**验收**　在临时写入、文件发布、CAS 和部分物化后分别中断重启。双执行者只能发布一次。失租者不能发布。验证未完成时 Stage-1 可领取数始终为 0。换代走 H4。

### 4.4 H1 · 显式检查模式与宿主标记

**[已在 a44d12a 落地部分]** Fix 1 使 v4 上下文与 prepare 门一致。`resolve_check_mode` 保留显式优先、隐式 `spec*` 为 `must_pass`、其余为 `no_regression` 的默认值。
纯文本 AC 及项目继承检查与有命令的 brief AC 分开处理。账本仍存在旧的隐式 `spec*` 行为回归分支。

**[已冻结 · 解冻后实施增量]**

- 宿主在首次准备时签定 `verification_contract: Literal["icdd-v2.1"] | None`，按 B1 缺省省略。覆盖所有 ICDD writer，含单阶段、无包和后继任务。不能用包是否存在推断启用，不能由 worker 改写或删除。
- 对标记写任务的每个可执行 AC，在 prepare、合并后、continue、reroute 和 accept 重验显式模式，绑定原检查 ID、来源和有效模式。缺失报 `missing_check_mode`，冲突或标记降级拒绝，禁止由前缀、路由豁免或模型文本补齐。
- 对已标记 bugfix 禁用 `explicit is None` 加 `check_id.startswith("spec")` 的回归捷径。反例必须用显式行为 `red_to_green` 及 H3 同例证明。`expect_red` 只证实预期失败，`must_pass` 与 `no_regression` 均不能代替真实红转绿。
- **验收**　旧包、旧 brief 和旧测试保持默认解释。标记但无包、重派丢模式、静态或空跑冒充行为检查、仅改 ID 的样例均不能误过。

### 4.5 H2 · 统一独立性与 oracle 贡献者排除

**[已在 a44d12a 落地部分]** Fix 3 以 `collect_target_author_families`、`extract_task_author_families`、`evaluate_reviewer_independence` 和 `normalize_family` 为共用规则。
11+ 消费点覆盖 `task_ops.py`、`runner.py`、[queue/dispatcher.py](../../src/oh_bros/queue/dispatcher.py)、[routing/router.py](../../src/oh_bros/routing/router.py)、[routing/ratchet.py](../../src/oh_bros/routing/ratchet.py)、`storage/sqlite_ledger.py`、`workspace/integrator.py`、`quality/blind_review.py`、[quality/review_orchestrator.py](../../src/oh_bros/quality/review_orchestrator.py)、`quality/bugfix.py` 和 [quality/bugfix_review.py](../../src/oh_bros/quality/bugfix_review.py)。

`mcp_server._review_pending` 直接指向 `integrator._has_pending_native_review`。`clean_base` 不继承旧 attempt 的过期 `result_json` 作者，dispatcher 复核缺省家族归属。writer 多样性由非持久化 `soft_avoid` 提供，缺候选可退让。reviewer 的作者排除为硬约束，显式改派也检查。普通 `override_reason` 不能静默豁免，非 CRITICAL 的 `safety_override_reason` 也不能把降级审查算成独立通过。

**[已冻结 · 解冻后实施增量]**

1. 独立记录实现作者集合与实质 oracle 贡献者集合。后者包括设计或修改触发输入、期望、判定断言及采纳的反例修订者。逐条保存主体、归一化家族、角色、来源 attempt、贡献摘要与包版本。转发或机械执行单独记录，不凭自我声明洗掉贡献。
2. B 的 oracle 与 writer 独立。盲审排除两集合的并集及已有硬排除，按实际所见证据跨移交和替代链传递。准备、派发、显式改派、报告、重放、自动关闭、最终 release 全程复核。未知贡献、来源断链或实测家族不符即拒绝。
3. CRITICAL 在开工前预留两个互异的独立旗舰审查家族。若 writer 和 oracle 已占两家，至少需要第四家。替代方案仅限可证明由宿主或用户独立提供的中立 oracle，无被排除模型参与。不可用则阻断或请求人工决定，禁止降级风险或复用贡献者。
4. **验收**　覆盖三家不足、四家可行、中立来源成立/伪造、混合贡献、通道失败、指定 reviewer 和中途换家族。所有消费者对同一输入给出一致排除结论。

### 4.6 H3 · 调用阶段 clean-RED 与可持久复核的重构用例

**[已在 a44d12a 落地部分]** [quality/_pytest_cases.py](../../src/oh_bros/quality/_pytest_cases.py) 用 `pytest_runtest_logreport` 记录结果，增强会话可记录阶段。
[quality/baseline.py](../../src/oh_bros/quality/baseline.py) 安装观察器并读取报告。[quality/check_plan.py](../../src/oh_bros/quality/check_plan.py) 有 `is_clean_red_exit`、`required_case_ids` 与结果分发，[quality/verifier.py](../../src/oh_bros/quality/verifier.py) 的 `_require_passing_cases` 校验目标。
`evaluate_refactor_behavioral_pin` 已要求绿色行为检查且 A5 测试弱化独立否决。现有命令、退出码、日志和用例记录尚不等于下述严格证明。

**[已冻结 · 解冻后实施增量]**

**用例身份。** 宿主生成专用、持久的 `K_case`，与基线缓存密钥分离。仅宿主可读，持久化 key ID 与版本，不把密钥传给 pytest、worker、日志或包。观察器通过受保护的短寿命输入交给宿主，**脱敏前**计算

```text
case_token = "pc1:" + hex(HMAC-SHA256(K_case,
    canonical_json(["icdd-v2.1/pytest-case", project_scope, test_bundle_sha256, raw_nodeid])))
```

保留参数化 ID 的原始区分度，消除临时根目录差异。红绿两次必须使用相同项目域、不可变测试包、key ID 和 nodeid，不能把会变化的 SUT 树或 attempt 放进 token。证明另绑两棵树。原始参数和栈只在受控采集时可见，持久层仅留不透明 token、分类和摘要。密钥丢失、轮换不匹配或输入不完整时重建基线，禁止降级到脱敏字符串匹配。

**判红。** 新增 `pytest_runtest_makereport` 钩子，从原始异常和完整 traceback 提取结构化来源。每条保存会话、AC、token、setup/call/teardown、阶段结果、异常类别、SUT 帧归属、采集完整性及包/环境绑定。

- 仅允许预注册行为断言或目标异常在 call 阶段真实失败。要求收集完整、setup/teardown 成功、失败集合非空、运行器正常报告测试失败，排除非目标失败、重复/缺阶段、跳过、xfail、空跑、崩溃、超时和依赖/环境故障。
- `OSError` 及 `FileNotFoundError`、`PermissionError` 等歧义子类须从完整栈核到与目标失败相关的项目 SUT 帧和预期触发条件。不能凭异常名、最后一帧或输出正则推断。只有测试、fixture、插件、运行器或基础设施帧，以及来源不确定的混合错误，均拒绝。
- 候选侧同一测试包执行，所有指定 RED token 均有完整 call PASS 且无相反记录，满足原模式、差分和恢复要求。失败消失、改名、删例或只绿其他用例均不成立。

**持久证明。** 宿主在 `<data_dir>/verification_evidence/v1/` 保存独立于缓存的只读 sidecar。以版本、完整绑定、逻辑检查、执行和内容摘要寻址。记录基树/候选树、测试包摘要、观察器版本、key ID、阶段证据、必需集合、实测集合与恢复结果。原子写入并复读校验后才允许发布证明。缓存淘汰或进程重启后可复核。未过保留期且仍被活跃证明引用的对象不得回收。丢失、损坏、跨代或不可读时拒绝接受并重验。

**重构的 `pinned_case_ids`。** 从干净基树上完整通过的同一不可变测试包生成非空 token 集合，按逻辑检查冻结。无 Stage-0 的单阶段也须有宿主固定的测试包。所有必需 token 必须在候选与最终树上重新执行并全部通过。附加测试不能补偿删除、弱化或跳过。A5 仍有独立否决权。

| 消费者 | 严格模式验收 |
|---|---|
| `quality/verifier.py`、`quality/baseline.py` | 固定包和环境，逐例取证，校验恢复。禁止把自检 receipt 或缓存 PASS 当作 pinned 执行。 |
| `quality/check_plan.py` | 逻辑检查保留原 AC 和独立 pin 集。禁止 pinned 项观察复用、子集裁剪及丢失逐例身份的合并。逐项核对非空包含关系。 |
| `workspace/integrator.py` | FULL 在最终树按相同包重跑，`collect_integration_observations` 不向 pinned 项提供命中。证明绑定 sidecar。 |
| `quality/review_replay.py` | 重新执行 pinned 检查并核齐 token，旧游标不能跳过。缺失或冲突令回放失败。 |
| `storage/sqlite_ledger.py` | `_assert_accept_evidence` 重验宿主证据、版本、完整集合与 A5。仅有退出码、摘要文字或一个绿色行为检查不足。 |

**验收与版本门**　加入脱敏碰撞、重启、淘汰、掉密钥、测试被替换、异常包装、阶段缺失和部分通过的负例。只有整条链同时就绪并获准启用 H3，才提升 `VERIFICATION_VERSION` 并失效旧观察。保留 v2 历史读取，不把旧记录解释为新证明。

### 4.7 H4 · 原子状态转换、谱系与证据换代

**[已在 a44d12a 落地部分]**

- Fix 4 的 `Ledger.record_decision` 在单个 `BEGIN IMMEDIATE` 内校验 revision，原子写裁决、`risk_ratchet_events`、`liveness_strike` 与决策副作用。任一步失败整体回滚。
- `SUPERSEDE` 禁止替代 `integrated=1` 或正在被活跃 `integration_jobs` 处理的任务。校验同 Run、角色、访问类型、替代者占用、双向链与传递依赖环。无替代者且仍有活动依赖需显式覆盖理由，不能静默断链。
- v7 `_COLUMN_MIGRATIONS` 增列 `tasks.superseded_by`、`tasks.supersedes_task_id`、`decisions.superseded_by`。替代者 revision 增长，匹配且未消费、未失效的 `native_dispatch_grants.expected_revision` 同步。指定替代成功时回传 `superseded_by` 和 `replacement_revision`。
- Fix 5 的 `run_leases` 保护运行、续租、检查点发布和恢复。`SUPERSEDED` 仅重绑合法后继，不能当依赖成功。`FINDINGS_LOGGED` 仅可完成只读切片。无有效映射时保留 Run 级 `interrupted_one_way_door`，失租者不得覆盖后继。
- `quality/bugfix.py` 单读事务取得风险、证据与 writer 谱系。历史评审累计轮数但不能替代当前 verdict。补丁单次 nofollow 读取，合约不可读拒绝。交付以 writer/intent 修订 CAS 保护，Git 暂存失败清理，P4 在 `apply_locks` 下复核和交接。

**[已冻结 · 解冻后实施增量]**

1. 包修订一律 **Supersede-and-Reprepare**。冻结旧派发，记录旧包 → 新包、原因、操作者和代次，计算全部传递后继。禁止原位改 brief、覆盖文件或在旧任务上继续执行新包。
2. 在租约和 revision 栅栏下检查活动集成。仍在途先停，待安全收敛后重读。任何过期工作已经集成时必须以合法干净基线另开 fresh Run，禁止把已集成任务改为未集成或复用污染树。
3. 未集成时按依赖重建完整新映射，沿用 Fix 4 的替代守卫。映射未闭合前不得领取。把前驱摘要和当前包摘要纳入计划、快照键、`baseline_cache_key`、证明、回放和复用判定。即使内容回到更早版本也须防止旧代重新命中。
4. **验收**　并发改派、旧 checkpoint 晚到、发布中崩溃、替代链循环、已集成后换包均不能令旧任务或旧 verdict 获得新代资格。

### 4.8 B4 · 同期三臂试验、ICDD B vs A0 决策红线与分级兜底

**[已在 a44d12a 落地部分]** [bench.py](../../src/oh_bros/bench.py) 的 `evaluate_delivery_unit_success` 已核实集成证明、apply 和目标状态。
[audit.py](../../src/oh_bros/audit.py) 的 `_lifecycle_arm` 对原有场景要求 9 个 Run。`quality/bugfix.py` 有独立的本地交付语义。主干没有下述 `run_triplet_experiment`。

**[已冻结 · 解冻后实施增量]** §4.8.3 的检验规则和 §4.8.5 的决策红线已锁定。标注 **[estimate]** 的预算匹配参数和功效算例为规划假设，非实测。正式首个单元分配前冻结清单、顺序、例数、预算、裁决脚本和分析版本。

#### 4.8.1 输入、隔离与主动对照

- 严格 manifest 版本 `icdd-pilot-v2.1`。顶层登记协议摘要、队列、随机种子、分层、样本量、截止、预算、预期阶段图、停止和分析规则。每组登记唯一单元 ID、来源簇、风险、任务类型、基树和输入摘要、交付标签、独立留出验收承诺、三臂排列、模型及工具条件。每臂登记唯一 lifecycle、Run 映射、预算、角色家族与证据指针。
- 冻结输入的最小字段集见下表。预注册只填计划和承诺，实际动态 Run 与证据写入结果流。每个子对象也须锁定字段和类型。

| 对象 | 必填字段与校验 |
|---|---|
| 协议 | `schema` 固定为 `icdd-pilot-v2.1`，`protocol_sha256`、`cohort`、`seed`、`strata`、`n`、`deadline`、`follow_up`、`budget_policy`、`phase_graph`、`stop_rules`、`analysis_sha256`、`triplets`。正整数 `n` 等于组数，校准与正式队列互斥。 |
| 单元 | `unit_id`、`source_cluster`、`risk`、`profile`、`stratum`、`tree_id`、`input_sha256`、`delivery_kind`、`holdout_sha256`、`arm_order`、`conditions`、`arms`。独立单元一簇一组，臂序为三臂的排列。 |
| 臂 | `arms` 仅含 `A0`、`A1`、`B` 三键。每值含 `lifecycle_id`、`caps`、`families`、`phase_plan`。预算按相同单位记录上限。 |
| 结果事件 | `manifest_sha256`、`unit_id`、`arm`、`lifecycle_id`、`phase_id`、`sequence`、`run_ids`、`evidence_refs`、`outcome`。按臂单调追加，证据引用带完整摘要。 |

- 拒绝未知版本/字段、缺键、重复 ID、类型强转、非有限数、重复来源、缺臂、标签漂移或相互矛盾的预算。输入冻结后结果以独立追加记录绑定 manifest 摘要，禁止事后改分层、阈值或删组。
- 宿主从已审计的同一输入树分别创建无历史快照，每臂只含一个无父 synthetic root commit。校验三臂树相同，剥离历史、refs、远端、reflog、共享对象库和未来答案。独立工作区、会话、缓存与数据目录。隐藏 oracle、预期补丁与评分人不可进入任一臂。
- 同一时间窗内按层平衡随机化六种臂序，控制机器、模型、工具、预算和缓存，不跨臂传递反馈。A0 走原流程。A1 的 writer 主动自拟、执行、修订测试，享有与 B 等价的测试和反馈机会。B 仅改变反例来源与独立性。三臂使用相同外部验收。禁止空转补量、弱化 A1 或为 B 追加资源。
- **[estimate]** A1/B 每 triplet 的预分配预算上限逐项相对差 `abs(cap_A1/cap_B - 1) <= 0.01`，实际用量不能越各自上限。队列按合计之比核 A1/B 的总 tokens 及净 tokens 各在 `[0.95, 1.05]`，Host 和 Worker 分侧各在 `[0.90, 1.10]`，两种 token 口径均报。预算为零、缺账或失配则保留 ITT、暂停归因，禁止删组凑比。

#### 4.8.2 双标签真实交付和全生命周期

每个单元预先锁死一个互斥标签，三臂相同。成功 `Y=1` 要求标签分支通过、限期内独立留出验收通过且随访无确认逃逸。每臂最多计一次。审查者和验收者看不到臂名。超时、取消、伪证、违规覆盖、未完成或缺结局均为 0。

| 标签 | 必备观察 |
|---|---|
| `integrated` | 沿用 `evaluate_delivery_unit_success`。同一 Run、state、spec 与最新 FULL，独立审查及发布门合格，实际 apply 成功且独立观察目标已应用。preview、branch、patch、重复 apply 或手工跳过均不算。 |
| `bugfix_local` | 经授权的 `evaluate_request(..., deliver=True)` 确认修前复现、`root_fix`、`action="deliver"`、`verification="Verified"`、`resolved=True`。核对补丁、谱系、CAS 及实际 Git 工作树/分支或 P4 成功回执。不能要求 Git 已提交，也不能用预览或单纯生成补丁替代。 |

**预期阶段自动机。** 每臂以 `registered → prepared → executed → verified → reviewed → delivered → followed_up` 作为分析事件，非新增任务状态。依据臂、交付标签、风险及审查策略展开必需阶段。A1/B 加入测试产出和验证，B 跟踪独立来源。集成路径增加集成 FULL 与 apply，本地路径增加诊断、复现与本地交接。

失败可进入修复 → 重验 → 重审循环，重派、重开、重试和废弃 Run 都追加映射，或记录失败终止及未到达原因。每次迁移核对预期调用、实际 Run/attempt、事件水位、回执与成本。无模型调用的阶段须有可核零调用依据。终态对账应有与实有集合，缺失、孤儿、重复归属或未知来源阻止成本认证。禁止硬编码 9 个 Run，保留旧审计路径的原行为。

#### 4.8.3 预注册推断与停止线

令 `N` 为全部分配的独立 triplet 数。对 `j ∈ {0,1}`，`W_j` 为 B 成功、A_j 失败，`L_j` 反之，`D_j=W_j+L_j`。
`Delta_j=P(B成功)-P(A_j成功)`，估计量 `(W_j-L_j)/N`。平局保留在 ITT 分母。不一致对上的精确单侧 McNemar 为 `P{Bin(D_j, 0.5) >= W_j}`，无不一致对取 1，不用 mid-p 或正态近似。

按如下顺序检验，每步单侧 α=0.05，前一步未通过则后续只描述。固定序列控制强 FWER ≤ 0.05，不得见结果再换顺序。

1. 主检验 `H0: Delta_0 <= 0`。单侧精确 p ≤ 0.05 才进入下一步。
2. 相对 A1 的非劣性（NI）。以 `W_1/N` 的 Clopper–Pearson 单侧 97.5% 下界减 `L_1/N` 的单侧 97.5% 上界，得保守联合下界 `LB_95`。要求严格 `LB_95 > -0.02`。
3. 因果对照 `H1: Delta_1 <= 0`。精确单侧 p ≤ 0.05 并满足预算、独立性、完整性与安全门后，才可主张相对主动对照的增益。

对二项计数 `x/n`，记 `Q(q,a,b)` 为 Beta(a,b) 的 q 分位数。`l_α=Q(α,x,n-x+1)`，`u_α=Q(1-α,x+1,n-x)`。`x=0` 下界取 0，`x=n` 上界取 1，`n=0` 不可认证。两个对照均按 `LB_95(j) = l_0.025(W_j,N) - u_0.025(L_j,N)` 计算配对差的保守 95% 下界。`j=0` 用于 §4.8.5 的 A0 硬门，`j=1` 用于上述 NI，不可互相替代。

**另设两道安全门，不以总体显著抵销。**

- 分层伤害否决。四个预定义层 × 两个对照共 8 次。每格用层内全体 `n`，同时满足 `(L-W)/n >= 0.15` **且** `P{Bin(W+L,0.5) >= L} <= 0.05/8 = 0.00625` 才触发统计否决。空层无结论，须报告覆盖不足。严重安全事件另按停机规则处理。
- 退化率上限。`N_{TDR,A_j} = sum_i Y_{i,A_j}` 仅为各对照成功数，分子 `L_j`。取 Clopper–Pearson 双侧 95% 区间的上端点，两项均要求 `u_0.025(L_j,N_{TDR,A_j}) <= 0.05`。零退化时上界为 `1-0.025^(1/n)`，71 次为 5.063%，72 次为 4.994%，故每个对照至少 72 次成功。一次退化至少 110 次，两次至少 142 次。不能拿总 N、attempt 或不一致对数替代。

#### 4.8.4 [estimate] 可复算的精确功效与样本量

给出一套能同时生成两组对比的联合规划模型。按 `(A0,A1,B)` 顺序，`111、011、001、110、000` 的概率依次为 `0.795、0.070、0.035、0.005、0.095`，其余为 0。边际 TDR 为 0.80、0.87、0.90。两组 `(w,l)` 分别为 `(0.105,0.005)` 和 `(0.035,0.005)`。假设独立同分布，校准后如更换模型须整体重算。

对每个 N 和比较，枚举 `d=0..N`，权重 `BinPMF(d;N,w+l)`。在 d 内按 `Bin(d,w/(w+l))` 累加满足精确单侧拒绝域的胜数概率，再对 d 加权。NI 以相同权重对每一 `(W,L)=(k,d-k)` 判断上述 CP 下界。下表为各门**边际**功效，未乘独立性假设，也不代表联合放行概率。

| N（组） | B 对 A0 优效 | B 对 A1 非劣 | B 对 A1 优效 | 解释 |
|---:|---:|---:|---:|---|
| 48 | 50.04% | 0.11% | 2.09% | 最多 48 个对照成功，无法认证上限 |
| 60 | 67.34% | 0.38% | 4.53% | 即使零退化，上界仍为 5.963% |
| 72 | 79.41% | 2.89% | 7.96% | 零退化上限的最小有效分母 |
| 73 | 80.21% | 3.05% | 8.28% | N=73 仅主检验达到约 80% |
| 120 | 97.27% | 24.80% | 27.20% | 主检验充分并不保证 NI |
| 180 | 99.84% | 65.43% | 50.55% | 主动对照仍限制结论 |
| 240 | 99.99% | 85.67% | 67.78% | N=240 为 Pilot Go 规划参考，仍须过全部红线 |
| 300 | >99.99% | 95.66% | 79.85% | 因果对照尚低于 80% |
| 301 | >99.99% | 95.85% | 80.01% | N=301 因果对照边际功效达到 80% |

#### 4.8.5 ICDD B vs A0 Decision Red Lines & Tiered Fallback（硬量化红线与分级兜底）

**全部同时满足，任一超限一票否决。** 以同期随机配对的 B 与 A0 为准，`pp` 表示百分点。`ΔTDR = TDR_B - TDR_A0 = (W_0-L_0)/N`。对耗时、用量和单价，增幅为同口径 `B / A0 - 1`，先算各臂统计量再取比，不能平均单组增幅。所有边界按未舍入值判定。

| 维度 | B 相对 A0 的全局硬门 |
|---|---|
| 质量 · 真实交付 | 保守 95% 配对下界 `LB_95 > -2 pp` **且**点估计 `ΔTDR >= +5 pp` **且**精确单侧 McNemar `p <= 0.05`。使用 §4.8.3 的 `LB_95(0)`，仅有统计显著不足以通过。 |
| 质量 · 条件退化 | 在 A0 成功的单元中，B 失败的条件退化率 `L_0 / N_{TDR,A_0}` 的 95% Clopper–Pearson 上界 `<= 5%`。同时遵守 A1 安全门。 |
| 质量 · 分层伤害 | §4.8.3 的八格均不得触发 `(L-W)/n >= 15%` **且**伤害方向精确单侧 `p <= 0.00625`。此处 `W` 是层内胜数，耗时行的 `W` 表示活跃墙钟。 |
| 质量 · 逃逸缺陷 | 整体 `EDR_B <= EDR_A0`。高风险场景另须点估计相对降低 `>= 50%`（`1 - EDR_B / EDR_A0`）**或**绝对下降 `>= 5 pp`（`EDR_A0 - EDR_B`）。高风险 A0 逃逸率为零时不得用零除宣称相对改善，仍核绝对差。 |
| 执行时间 | 端到端去重活跃墙钟 `W` 的合计和中位数增幅各 `<= +15%`，P90 尾部增幅 `<= +25%`。每单元取全生命周期活跃区间并集，扣除有记录的纯人工等待，并行 Host/Worker 重叠只计一次。 |
| Tokens | 全生命周期净新增 tokens `N_net` 合计增幅 `<= +15%`，总 tokens `T` 合计增幅 `<= +20%`。沿用 §3.3 归一化和去重口径，两项独立验收。 |
| 每成功交付成本 | `Cost / TDR` 增幅 `<= +10%`。`Cost` 为按预注册统一费率计算的全体 ITT 单元平均成本，故单价等于该臂总成本 / 真实成功数。所有失败和重试成本留在分子。 |
| 计量完整性 | `usage_events` + `oh-bros host-usage sync` 100% 闭环对账，按 §3.3 与 §4.8.2 核对外部计量、阶段、事件和汇总。完整 ITT 保留所有失败、取消、超时、重开与重试。缺账即 Hold，禁止插补为零或删组放行。 |

**决策边界。** N=48–60 只验证可行性。§4.8.4 的主检验功效只对应 McNemar 拒绝域，未计入最小效果、下界或成本等联合约束。预注册时按全部硬门复核样本量。禁止在 240 组看结果再追加至 301 组。

1. **Hold**　缺账、完整性未通过、必需层无覆盖、随访不足或必需统计量无法估计均暂缓。保留原始 ITT 和已知超限记录，不得推断达标。
2. **全局否决**　任一质量、时间、tokens 或单价红线未过，禁止全局推广。严重安全事件按预注册规则停机。记录失败门和未检验项，其他指标的改善不能抵销。
3. **分级兜底**　若全局时间或 token 红线未过，但完整计量和安全核验下，只有预先界定的 `high` / `critical` 或复杂 `bugfix` 子层显示明确净收益，可建议“**不全局推广重型 ICDD，按需评估局部策略**”。列出各层样本、质量、时间、成本与不确定性。不得用事后子组改判全局通过，局部策略须另行预注册、独立验证和授权。
4. **Pilot Go**　仅在上述红线、主检验、对 A1 的 NI、两道安全门、预算与独立性全部通过时成立。§4.8.3 第三步因果检验未通过时只能报告相对 A0 的改善及对 A1 的非劣。主张因果增益还须预先选择相应正式规模并通过该检验。Pilot Go 本身不授权发布。

## 5. 解冻实施蓝图、切片边界与非目标约束（Conditional Unfreeze DAG & Non-Goals）

**[已冻结 · 解冻后实施]** 入口是 §3.3 书面 Go、已核实的绿基线和获批写域。缺任一项即停在 §3。架构接口与校准参数的变更须单独记录，不能借切片扩张权限。

### 5.1 建议 DAG 与写域

建议主链 `U1 → U2 → U3 → U4 → U5 → U6`。每行是一个可独立回退的交付边界。先交付关闭状态下的能力，U5 严格证明全链验收前禁止用不完整引擎生产试验结果。
表内为相对 `src/oh_bros/` 的精确文件。每片先独立提交红测供冻结，再由实现者只写生产域。并行仅限同一行内互斥的文件组，测试与实现串行。共享入口由上一片完成集成并释放写域后再移交，禁止同时领取。

| 切片 / 前驱 | 生产写域（分组互斥） | 交付与阻断条件 |
|---|---|---|
| U1 / 人工 Go | `contracts.py`、`check_rules.py`、`quality/binding.py` ｜ `task_ops.py`、`workspace/context_pack.py`、`storage/sqlite_ledger.py` ｜ `workspace/integrator.py`、`quality/blind_review.py`、`quality/review_replay.py`、`runtime.py` | B1/H1。先锁序列化与域分隔，再接入口和消费者。黄金摘要漂移、无包 writer 漏标、隐式回归过关均阻断。 |
| U2 / U1 | `contracts.py` ｜ `quality/selfcheck_portal.py`、`quality/verifier.py` ｜ `runner.py`、`task_ops.py`、`workspace/context_pack.py` | B2。宿主证据读写和临时覆盖先行，四路反馈随后。拒收外部命令和可写证据，受限沙箱复验。 |
| U3 / U2 | `workspace/feature_partitioner.py`、`task_ops.py`、`runtime.py` ｜ `storage/sqlite_ledger.py`、`workspace/integrator.py` ｜ `workspace/snapshot_evidence.py`、`quality/baseline.py` | B3/H4。两阶段、FULL 发布、claim、换代和集成栅栏。通过并发、中断、幂等、失租及 fresh Run 负例。 |
| U4 / U3 | `check_rules.py`、`quality/independence.py` ｜ `task_ops.py`、`runner.py`、`queue/dispatcher.py`、`routing/router.py`、`routing/ratchet.py` ｜ `quality/blind_review.py`、`quality/review_orchestrator.py`、`quality/bugfix.py`、`quality/bugfix_review.py`、`storage/sqlite_ledger.py`、`workspace/integrator.py` | H2。先交付统一判定，再走全部消费路径。验证 CRITICAL 开工前容量、观察家族与 oracle 来源。 |
| U5 / U4 | `quality/_pytest_cases.py`、`quality/baseline.py`、`quality/verifier.py` ｜ `contracts.py`、`check_rules.py`、`quality/check_plan.py` ｜ `workspace/integrator.py`、`quality/review_replay.py`、`storage/sqlite_ledger.py`、`quality/selfcheck_portal.py` | H3。先采集与持久化，再接严格 pin 与 A5，最后统一激活版本。任一端仍可复用旧观察则不启用。 |
| U6 / U5 | `bench.py` ｜ `audit.py` | B4。独立入口 `run_triplet_experiment`，严格清单、无历史快照、双标签交付、阶段自动机与精确推断。先合成负例，再获批校准。不得改变旧 benchmark 判定。 |

**[规划新增 · 暂缓]** 每片专属回归依次为 `tests/test_icdd_u1_spec.py`、`tests/test_icdd_u2_spec.py`、`tests/test_icdd_u3_spec.py`、`tests/test_icdd_u4_spec.py`、`tests/test_icdd_u5_spec.py`、`tests/test_icdd_u6_spec.py`。仅作为未来写域，当前不创建。U2 的 `EvidenceBundleV1` 和 `CounterexampleRef` 建议置于低层契约模块 `contracts.py`，在 U1 释放该文件后由 U2 独占，`_VirtualBundleOverlay` 归 `quality/verifier.py`。若需独立模块，在开工前显式重划写域和分层。

### 5.2 Frozen Paths 与 Acceptance Checklist

- [ ] **授权**　记录 §3 的安装树、机器、原始分母、完整性表、独立复验、人工选择与范围。只为已批准的切片建任务。
- [ ] **先测后冻**　将 §2 八份回归、两份架构守卫、§2.2 的挂起取消与遥测回归、[文档表面](../../tests/test_docs_surface_drift_spec.py)、[行为验证](../../tests/test_p0_behavioral_verification_spec.py)、[审查回放](../../tests/test_p0_review_replay_spec.py) 及各片已批准的红测纳入 `frozen_paths`。留存原始内容摘要、命令、模式及基线结果。实现任务 `allow_frozen_path_updates` 为空。
- [ ] **隔离**　按实际展开路径检查 `write_scope` 与冻结清单、并行任务无交集。测试更新必须独立授权、重新冻结并重验下游。保护隐藏评分、宿主密钥、合同和运行证据。证据包永不随代码落盘到目标树。
- [ ] **B1/H1**　旧序列化、短/长摘要及重放兼容。换包全链失效，缺模式、单阶段降级均被拒。
- [ ] **B2/B3/H4**　四路反馈脱敏一致。未发布时零领取，篡改、并发、断电、旧代、已集成换代按 §4 失败关闭。
- [ ] **H2/H3**　指定 reviewer 无绕过，CRITICAL 家族容量充足。逐例红绿、持久 pin、缓存淘汰、A5 和证明版本全部覆盖。
- [ ] **B4**　合成数据复现 §4.8 数表及 71/72 分母边界。逐项覆盖 §3.3 与 §4.8.5 的等号、单项否决、缺账 Hold 和仅局部评估。预算越界、同源泄漏、错标签、缺账、异常中止和多 Run 重试均有断言，零不一致对不能显著。
- [ ] **交付**　每片重跑 §3.1 守卫和全量检查。最终冻结树最新 FULL，独立旗舰全量盲审覆盖全部变更，普通至少一家、CRITICAL 至少两家，遵守更严格的项目要求。全部通过且无未解决 blocker/high，交付前重新预览并核对授权。

### 5.3 非目标

- 本轮仅交接规范。禁止借文档任务应用守卫、重装工具、改依赖清单或锁文件、改公共接口、改数据库、运行真实试验或发布。
- 解冻仍不新增常驻进程、调度器、任务状态或检查模式，不放宽沙箱、写域、审查独立性、交付授权或原有项目门禁。
- 不把反例自动提交为项目测试，不以生成补丁、模型自报、旧证明或成功子集替代真实交付。不得把历史结果、校准统计或规划功效写成已观测的产品收益。
