# 上下文预算与晋级门禁

默认保持 `shadow`，只记录本应切换 epoch 的决策。即使校准样本充足，也要等真实配对实验通过成功率非劣效检验和全部安全、性能门禁后，才建议手动启用 `enforce`。

## 用户配置

`load_context_budget_config` 从 `paths.config_dir / "preferences.yaml"` 读取 `context_budget`。Linux 通常在 `~/.config/oh-bros/preferences.yaml`，Windows 默认在 `~/.oh-bros/config/preferences.yaml`，可用 `OH_BROS_CONFIG_DIR` 指定配置目录。将预算放在用户偏好中可避免修改项目的 `.oh-bros.yaml`、改变 `contract_sha256` 并使在途盲审包失效。

以下是 `ContextBudgetConfig` 的完整默认值。

```yaml
context_budget:
  mode: shadow
  adapters: {}
  agents: {}
  rollout: null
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

按全局、`adapters.<adapter_kind>`、适配器的 `models.<model>`、`agents.<agent_id>`、代理的 `models.<model>` 依次覆盖阈值。模型可设 `context_window_tokens` 和 `by_channel: {渠道名: 窗口大小}`。同一模型下渠道优先，运行时报告的正窗口值优先级最高。没有静态猜测表，未知窗口保留为未知。YAML 1.1 将未加引号的 `off` 解析为布尔值，加载器在顶层和嵌套 `mode` 都会归一化。配置无效时回退默认值，runner 和 native 记录警告，校准命令在 stderr 或 JSON 的 `config_warning` 中给出诊断。

`rollout: null` 不额外筛选。启用白名单后，`enforce` 和 `write_fresh_reuse` 分别按 `agent_id`、`access`（默认 `read_only`）及可选的 `model`、`provider_channel` 确定性匹配。写接管还需要命中写访问的两份名单并打开 worker 开关。顶层 `shadow` 或 `"off"` 优先于嵌套启用。

### 双开关即时回滚

在现有 `preferences.yaml` 中合并以下设置，保留其他偏好。要完全关闭治理，将 `shadow` 换成 `"off"`。

```yaml
context_budget:
  mode: shadow
  worker:
    allow_write_fresh_reuse: false
  rollout: {enforce: [], write_fresh_reuse: []}
```

MCP 和 Hook 按次读取，下一次调用生效。新决策停止主动切换和写接管，保留 `resume_unavailable` 的工作区验证。在途写进程按原安全检查收尾，不强杀。无需迁移。

## 证据隔离与校准

| confidence | 可用测量 | 允许的阈值 |
| --- | --- | --- |
| `reported_window` | 直接报告的窗口占用 | recovery、soft、high、critical |
| `per_step_total` | 单步输入峰值与窗口大小 | 同上，单独统计 |
| `proxy_bytes` | `visible_history_bytes` | 仅 soft、high |
| `none` | 无可靠测量 | 只计数 |

前两类只接受 `claude_assistant`、`dsh_step`、`acp_context_used`、`omp_message`、`host_transcript`、`antigravity_step` 的非负有限 `peak_ratio`，缺失或非有限时可由非负峰值除以正窗口大小计算。`codex` / `cursor-agent` 的累计计费值（`codex_turn` / `cursor_result`）以及 `history_bytes` 不能当作窗口峰值，不能据此 abort 或触发 `critical`。

`oh-bros calibrate --context [--include-attempts] [--replay-windows] [--json]` 默认读取任务结果。单库的 `telemetry.context_json` 留存多个 attempt，`--include-attempts` 合并历史并按任务与 attempt 去重，`--replay-windows` 用当前配置补算缺窗样本，均不回写账本。

Antigravity 从已完成的 `step_update` 提取单步峰值。`--resume` 计费优先使用本轮步骤，否则从会话累计值扣除上次快照，无法可靠求差时保留缺测，避免双计。`native:self` 缺少可信测量时记录 `none`。Host Hook 尝试自动领取或续租本会话的运行，按事件时间匹配唯一租约，必要时回退到唯一可归属运行。归属不明、冲突或用量缺失均阻止 `promotion_evidence_complete`。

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

```sh
oh-bros bench --suite paired --governance-manifest experiment.yaml --live --output evidence.json
oh-bros bench --suite paired --governance-evidence evidence.json --target-arm E --json
```

两个参数互斥。普通 `paired` 和默认 `all` 保持离线。只有显式提供清单和 `--live` 才运行治理实验。清单为 ≤8 MiB 的 UTF-8 JSON/YAML 普通文件，拒绝链接、reparse point、未知字段和命令。以下只示范一对，正式实验需登记不同的任务。

```yaml
version: 1
source_commit: "<当前 HEAD 的完整提交号>"
config_sha256: "<登记的基线配置摘要>"
baseline_arm: A
candidate_arms: [B, C, D, E]
tasks:
  - {pair_id: p01, delivery_unit_id: u01, kind: report, stratum: cold, fixture_id: review01, agent_id: worker, model: example}
```

`source_commit` 登记格式为 7–40 位十六进制，live 要求与完整 HEAD 严格相等。预热和实测都从隔离克隆的 `src/oh_bros` 导入代码，检查包路径、HEAD 和干净工作区。CLI 从该提交读取 `fixtures/governance/<fixture_id>.json`（单个受信任的 `ModuleSlice`），按 `code` / `report` 匹配写入 / 只读。

用 `oh_bros.bench.compute_config_baseline_sha256(config_dir)` 生成 64 位小写十六进制 `config_sha256`。按相对 POSIX 路径排序，依次哈希 UTF-8 路径、NUL、8 字节大端文件长度和原始内容。空目录取空字节串的 SHA-256，拒绝链接和 reparse point。live 在启动前核对基线配置目录，摘要不符返回退出码 2。

每个候选单独配对 A，私有配置只覆盖实验因素。`warm` 在计时前为双方分别初始化隔离 SQLite 账本，在 `OH_BROS_CACHE_DIR/context_packs` 构建任务的 ContextPack，并在缓存根目录写入 `warm_stratum_receipt.json`（含 pair_id、source_commit、cache_dir、pack_id 和 warmed）。`cold` 跳过预热。实际执行的基线检查结果等输入若改变缓存键，仍会重建包。

A 用 `mode: "off"`、legacy/raw 和 `OH_BROS_OBSERVE_HOST_PROJECTION=1` 独立计量 UTF-8 字节，`host_status_bytes` 只取 status。A/B 用 `OH_BROS_CTX_ARM_DISABLE_COMPOSER=1`，C 起启用 Composer。生产环境关闭治理时默认不启用观测开关。

`run_context_governance_ablation` 保存登记、逐对原始观测和严格结论。离线复核通过 `summarize_strict_context_governance_ablation` 逐组调用 `validate_governance_evidence`，忽略缓存结论。空 A 登记、缺少任一侧的 `promotion_evidence_complete` 或 `strict_end_to_end_complete`、外部 `totals` 与实测不符均阻断晋级。按原始 attempts 重算代码交付和只读报告接受情况，默认至少 20 对，双方绝对成功率均须 ≥ 80%，全双败不可晋级。

双方汇总和逐对观测均须显式证明 `host_attribution_complete=true`、`host_usage_status=available`、用量行数为正，且未归因、归因冲突、缺失 Host 调用和缺失用量轮数均为整数零。有 attempts 时逐条核对，禁止从 token 数推断归因完整。

在每对的 `baseline` 和 `candidate` 中分别记录 `host_status_bytes`、`peak_input_tokens`、`wall_clock_s`、`security_gate_regressions` 和 `blocker_critical_leaks`。输入峰值按组取 p90，其余指标按组求和。字节、峰值与耗时以基线为分母，后两项计数取候选减基线。缺测不能用零补齐，缺少治理指标的离线对照保持 `shadow`。以下条件必须全部满足。

- Host 状态字节减少 ≥ 70%，输入 token 峰值的 p90 减少 ≥ 25%，墙钟耗时增幅 ≤ 3%。
- 安全门禁回归数为 0，blocker/critical 漏检增量 ≤ 0。
- 按整对有放回抽样（默认 seed 42、2000 次）。候选成功率减基线成功率的单侧 95% 置信下界（p5）≥ −0.02，即最多下降 2 个百分点。

查看目标组（默认 E）的 `overall_recommended_mode` 和 `blocking_reasons`。复核正常完成时 `ok=true`，门禁未达标仍建议 `shadow`。损坏或不完整的证据返回 `ok=false`、`shadow` 和非零退出码。内置驱动不代替独立安全复核，缺少安全计数或 Host 用量归因时不能晋级。任何结论都不自动修改偏好。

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
