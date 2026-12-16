# 上下文预算与晋级门禁

默认保持 `shadow`，只记录本应切换 epoch 的决策。即使校准样本充足，也要等真实配对实验通过成功率非劣效检验和全部安全、性能门禁后，才建议手动启用 `enforce`。

## 用户配置

`load_context_budget_config` 从 `paths.config_dir / "preferences.yaml"` 读取 `context_budget`。Linux 通常在 `~/.config/oh-bros/preferences.yaml`，Windows 默认在 `~/.oh-bros/config/preferences.yaml`，可用 `OH_BROS_CONFIG_DIR` 指定配置目录。将预算放在用户偏好中可避免修改项目的 `.oh-bros.yaml`、改变 `contract_sha256` 并使在途盲审包失效。

以下是 `ContextBudgetConfig` 的完整默认值。

```yaml
context_budget:
  mode: shadow
  shadow_cut_rate_warn: 0.30
  pressure_ratio:
    recovery: 0.50
    soft: 0.60
    high: 0.75
    critical: 0.85
  proxy_history_bytes:
    soft: 262144
    high: 524288
  worker:
    prompt_bytes_by_role:
      explore: 32768
      design: 49152
      implement: 65536
      verify_review: 131072
      verify_ui: 49152
    pack_stream_hard_bytes: 2097152
    p0_p1_omitted_prompt_cap: 50
    epoch_card_max_chars: 4000
    max_epochs_per_task: 3
    allow_write_fresh_reuse: false
  host:
    transcript_polling: true
    compact_ceiling_tokens: 500000
    soft_ratio: 0.60
    high_ratio: 0.75
    artifact_default_view: index
```

**即时回滚**　将 `preferences.yaml` 中的模式改回 `mode: shadow`，或用 `mode: "off"` 关闭治理。YAML 1.1 会把未加引号的 `off` 解析成布尔值，加载器也兼容 `False` → `"off"`。无需迁移，`SCHEMA_VERSION` 保持 `6`。

## 证据隔离与校准

| confidence | 可用测量 | 允许的阈值 |
| --- | --- | --- |
| `reported_window` | 直接报告的窗口占用 | recovery、soft、high、critical |
| `per_step_total` | 单步输入峰值与窗口大小 | 同上，单独统计 |
| `proxy_bytes` | `visible_history_bytes` | 仅 soft、high |
| `none` | 无可靠测量 | 只计数 |

前两类只接受 `claude_assistant`、`dsh_step`、`acp_context_used`、`omp_message`、`host_transcript` 的非负有限 `peak_ratio`，缺失或非有限时可由非负峰值除以正窗口大小计算。`codex` / `cursor-agent` 的累计计费值（`codex_turn` / `cursor_result`）以及 `history_bytes` 不能当作窗口峰值，不能据此 abort 或触发 `critical`。

`calibrate_context_budget_thresholds(db_path)` 只读查询账本的 `observed.context`。按 `adapters[agent_id][confidence]` 查看样本数、模拟切换率和测量的 p50、p90、最大值。模拟切换率 **> 30%** 时告警。每桶至少 20 个有效样本才建议阈值。窗口用 p50/p60/p75/p85，限制在 [0.05, 0.98]，代理用 p60/p75，最低 1024 字节。校准只建议 `shadow`，不会改写偏好。

## A/B/C/D/E 配对实验

用同一批任务将各候选组与 A 配对，逐组叠加能力。

| 组 | 新增能力 |
| --- | --- |
| A | 基线，仅工具预算 |
| B | Host focus cursor、artifact index/section、Arena blind pack |
| C | Prompt Composer、FileDelivery、Epoch Card |
| D | 只读任务的高置信度 `fresh_epoch` 和 inner-heal 门禁 |
| E | 写任务新会话接管 `reuse_verified` 和 `carry_diff` 单次绑定 |

`evaluate_context_governance_promotion(report, arm="E")` 可以直接接收 `summarize_paired_experiment` 或 `run_paired_experiment` 的报告。也可以用 `extract_context_governance_report(report, arm="E")` 查看转换后的逐对结果和门禁指标。代码任务按 `unique_successes`、报告任务按 `accepted_reports` 判断成功。两组的 `strict_end_to_end_complete` 均须严格为 `True`，至少有 20 对，每对都有布尔型基线和候选结果。

在每对的 `baseline` 和 `candidate` 中分别记录 `host_status_bytes`、`peak_input_tokens`、`wall_clock_s`、`security_gate_regressions` 和 `blocker_critical_leaks`。输入峰值按组取 p90，其余指标按组求和。字节、峰值与耗时以基线为分母，后两项计数取候选减基线。缺测不能用零补齐，缺少治理指标的离线对照保持 `shadow`。以下条件必须全部满足。

- Host 状态字节减少 ≥ 70%，输入 token 峰值的 p90 减少 ≥ 25%，墙钟耗时增幅 ≤ 3%。
- 安全门禁回归数为 0，blocker/critical 漏检增量 ≤ 0。
- 按整对有放回抽样（默认 seed 42、2000 次）。候选成功率减基线成功率的单侧 95% 置信下界（p5）≥ −0.02，即最多下降 2 个百分点。

缺项、无效测量或任一门禁失败均回退到 `shadow`，原因见 `blocking_reasons`。`summarize_context_governance_ablation(arm_reports)` 只在 A 存在且目标组（默认 E）通过时建议 `enforce`。

## E 组启用前检查

`worker.allow_write_fresh_reuse: false` 默认禁止因压力或意图变化主动切换写任务会话并接管旧工作区。CLI 写任务 `continue` 若因适配器不支持恢复或缺少会话 ID 而进入 `resume_unavailable`，只要新会话要复用旧工作区，也必须通过 `_verify_write_fresh_reuse_takeover`、池租约归属和水合后的工作区检查。检查失败时中断并要求人工决策。

- 同一工作区已有关键主机元数据篡改记录时，优先隔离并原样保留失败详情，返回 `FAILED` 和 `PERMISSION_BLOCKED`。仅有测试篡改记录时，阻止接管并要求人工决策。
- 上次观测的 `cwd` 非空时，解析后的路径必须与本次工作区一致。还要排除 SelfCheckPortal 遗留异常、symlink/reparse 路径替换，并核对基线与预期 upstream tip。只读任务也必须绑定获准的只读工作区。
- 池化工作区必须持有归属当前任务的有效池锁，校验租约类型和 generation。独立工作区（`max_worktree_pool: 0` 或池满溢出）必须严格位于 `worktree_root` 下，从根目录到工作区的每一级都不得是符号链接或 reparse point，同一运行内不得有其他任务登记同一路径。
- `worker.max_epochs_per_task` 限制每次 `fresh_epoch` 或写工作区接管产生的递增，包括压力触发、意图变更和无法恢复会话。首次从 0 增至 1，达到上限后在消费补丁前返回 `NEEDS_DECISION`，保留原 epoch 和写工作区。
- 切换 epoch 时清空旧会话 ID。Epoch Card 记录已验证的进度和保留的改动，明确禁止 `git reset`、`git checkout`、`git stash`。接管时必须把 `workspace_binding` 写入 `context_summary.json`。Git 绑定按原始字节计算 HEAD、状态和二进制差异的摘要，并按路径排序纳入未跟踪文件的内容，链接只记录标记。必需的摘要写入失败时返回 `INTERRUPTED` 和 `requires_context_decision=true`，不启动 worker。

## 补丁交接

CLI 和 `native:self` 在新建 Git 工作区时共用 `consume_carry_patch_bytes`。对现存的 `carry_diff` 补丁，旁车 `.meta.json` 缺失或损坏、补丁或受检祖先含符号链接或 reparse point、SHA-256 或 `task_id` 不匹配、已有 `.consumed.json`，均拒绝应用。运行目录内检查到 `runs_dir` 本身，外部路径检查文件及上两级目录。验证绑定后以 `O_EXCL` 独占创建消费标记，重新读取并核对哈希，经 stdin 将同一份字节交给 Git。即使应用失败也保留标记，历史作者族参与后续盲审隔离。

领取时 `.consumed.json` 记录 `applied: false`。只有 Git 应用成功后，CLI 和 `native:self` 才原子更新为 `applied: true` 并写入 `worktree_path`。CLI 复用 Git 工作区时，必须确认标记版本为 1、`applied: true`、`task_id` 匹配且解析后的工作区路径一致。跳过重复应用前，还须验证 `.meta.json` 可安全读取、版本为整数 1、任务一致且作者族为字符串列表。消费标记含 `patch_sha256` 时，两者的哈希必须一致。校验失败返回 `FAILED` 和 `PERMISSION_BLOCKED`，需用 `clean_base` 或新的 `carry_diff` 重新路由。

为兼容旧任务，CLI 仅在补丁与消费标记都不存在时跳过检查，悬空链接仍会被拒绝。`native_verify.py` 对缺失补丁也拒绝并清理新工作区。`native:self` 的写任务 `continue` 能否复用既有工作区由 `task_ops.py` 单独判断，复用时不会再次应用补丁。

## P2-4 运行时串行盲审与重试预算

串行盲审的接入约定是将全量验证结果 `verification_passed` 与盲审结果 `review_passed` 分开记录。启用盲审时，只有全量验证通过后才串行调用 `serial_review_hook`，不挂入 `parallel_review_hook`。返工后重新全量验证，再进入下一轮盲审，由 `max_review_rounds` 限制轮数。

同一运行内的重试共用单调递增的 `runs.retry_count`，`rework_reason`、`spec_changed` 和 `reroute` 均不重置计数。`max_run_retries` 为 `0` 时不限次数。达到正数上限后，再次重试会触发 `run_retry_budget_exhausted`，需提供 `override_reason` 或取消。

## P2-5 运行级所有权租约与会话接力

`run_leases` 按运行记录所有权。用 `get_run_lease` 查询，`acquire_run_lease` 领取，`renew_run_lease` 续期，`release_run_lease` 释放。显式主会话的 `PreInvocation` 只读检查绑定运行，发现其他持有者的有效租约时注入 `[Run Lease Conflict]` 系统提示（`systemMessage`）。Hook 会话按 `(run_id, owner_id, acquired_at)` 保留最近 32 条提示记录，续期不重复提醒，重新领取或接管会再次提醒。重叠写入前应等待租约到期或释放，也可用 `force=True` 和非空 `takeover_reason` 显式接管。

`render_session_relay_template` 只返回文本，不创建会话或写文件。若首行警告仍有在途 `native:*` 任务，先等任务结束或取消，再将从 `/bros-*` 命令开始的内容粘贴为新会话首条消息。按模板调用 `oh_bros_status(run_id=..., view='recovery')`，核对意图版本和租约后再派发写任务。

`oh_bros_prepare_dag(plan_file=...)` 接受不超过 8 MiB 的 UTF-8 JSON 或 YAML 普通文件（`json.loads` / `yaml.safe_load`）。相对路径以 `project_root` 为基准，文件须位于 `project_root`、`paths.runs_dir / run_id` 或 `paths.data_dir / "plans"` 下，拒绝 UNC、`..`、符号链接和 reparse point。文件内必须提供 `slices` 列表，可选填 `contract_stage` 和 `objective`，调用时不可再内联传入 `slices` 或 `contract_stage`。

`SCHEMA_VERSION` 保持 `6`，`conv-*.json` 文件名和字段集不变。
