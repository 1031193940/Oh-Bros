# bros-bugfix 技术设计与实施计划

[需求和优先级](requirements.md) · [阶段契约与验收用例](spec.md) · **Design**

**设计结论**　由宿主主控统一调度现有五个 Skill，在 `bros-bugfix` 内增加根因裁决、两次最小化和复审归属规则。复用调查、路由、隔离、验证与盲审机制。主控负责语义判断，运行时核对账本、证据版本和交付位置。

**核对基线**　初始设计基于 Oh-Bros 0.9.0 的 `86d9da0`。首个发布版本 [0.10.0](../../../pyproject.toml#L7) 在 `v0.9.3` 上集成。行为以 [Spec](spec.md) 为准，测试对应关系见[验收记录](acceptance.md)。

**实现入口**　[Skill 指令](../../../plugins/oh-bros/skills/bros-bugfix/SKILL.md)负责调度。主控使用安装环境的 Python 执行 `python -m oh_bros.quality.bugfix --example` 获取输入样例，按当前阶段替换字段，以 JSON 标准输入调用[本地检查模块](../../../src/oh_bros/quality/bugfix.py)。该模块不派发模型，不新增 MCP 工具。

| 阶段 | 输入与责任边界 | 输出与下一步 |
|---|---|---|
| S0–S4 | [诊断检查](../../../src/oh_bros/quality/bugfix_diagnosis.py)接收主控复核后的独立证据、反证、历史约束、候选与质询。主控核实材料真实性及授权 | 默认 `report`。证据不足时按 `investigate`、`history`、`arena`、`interrogate` 补证。明确修复且修前对照有效才返回 `implement` |
| S5–S7 | 单个累计写任务保留在成功且未集成状态。[复审检查](../../../src/oh_bros/quality/bugfix_review.py)结合真实账本、独立盲审、逐项归属、变更理由和实测。盲审摘要按引擎规范计算，交付另核对原始补丁摘要和工作区内容 | 依据 `rework`、`rechallenge`、`review` 或 `stop` 返工、回退或停止。主控核实每个修改块的必要性，运行时检查理由是否覆盖变更文件。审查与实测两项结论独立输出 |
| S8 | 默认预检返回 `deliver` 仍未交付。使用同一输入加 `--deliver` 重新检查，再调用 [Git](../../../src/oh_bros/workspace/bugfix_git.py) 或 [P4](../../../src/oh_bros/workspace/bugfix_perforce.py) 交付 | 主控核对回执、保留证据，用 `cancel` 收尾已交付的临时写任务。未交付时保留现场。只有根因修复、实测通过、审查通过且真实交付成功才返回 `resolved=true` |

## 1. 控制流与所有权

主控持有本次任务的授权、证据、修改范围和最终裁决权。显式调用一次后，主控按阶段使用子 Skill 的工作规则。Worker 只处理分配的任务，不递归调用其他 Agent 或外部模型 CLI。无需引入通用流程引擎。

```mermaid
flowchart TD
    Intake["S0 受理与基线"] --> Investigate["S1 独立调查与证伪"]
    Investigate -->|证据不足| Gap["补证或报告未决"]
    Gap -->|取得新证据| Investigate
    Investigate -->|根因成立| History["S2 历史约束"]
    History --> Arena["S3 只读方案竞争"]
    Arena --> Challenge["S4 质询与方案最小化"]
    Challenge -->|根因推翻| Investigate
    Challenge -->|方案需重选| Arena
    Challenge -->|仅诊断| Report["诊断报告"]
    Challenge -->|方案通过且明确授权| Implement["S5 隔离修复"]
    Implement --> Check["S6 验证与累计 Diff 最小化"]
    Check -->|实现缺陷或需删减| Implement
    Check -->|必需检查通过| Review["S7 独立复审及归属裁决"]
    Review -->|范围内实现缺陷| Implement
    Review -->|方案失效或范围膨胀| Challenge
    Review -->|根因推翻| Investigate
    Review -->|审查达标| Delivery["S8 本地交付与双项报告"]
```

图中每条回退路径都服从现有收敛保护。被阻塞、缺少权限或依赖时保留可复核的证据，按实际进度报告未完成。S8 仍须核对实测状态与交付内容，审查达标本身不足以宣称根治。

### 主控与现有能力的分工

| 阶段 | 复用点 | 主控新增职责 |
|---|---|---|
| S0–S1 | [调查任务](../../../src/oh_bros/quality/report_parser.py#L33)、[任务准备接口](../../../src/oh_bros/mcp_server.py#L1225) | 调用 `oh_bros_discover`，派发独立只读 `explore`，使用 `task_profile="investigation"`。收齐首轮再选择区分性实验，亲自核对关键证据 |
| S2 | [bros-why](../../../plugins/oh-bros/skills/bros-why/SKILL.md) | 主控先采集可查的提交、PR、CL 和设计记录。把仍有效的行为转成约束，记录无法证实的历史信息。补上 P4 历史调查指引 |
| S3 | [bros-arena](../../../plugins/oh-bros/skills/bros-arena/SKILL.md) | 用相同任务说明和 `competing_group` 派发至少两个不同家族的只读 `design`。候选匿名，独立交叉评判，评分细则只给评判者。即使已获修复授权也不在此阶段写代码 |
| S4 | [bros-interrogate](../../../plugins/oh-bros/skills/bros-interrogate/SKILL.md) | 用独立只读 `verify_review`，不设置 `review_target`。验证所有实质反例，主控修订方案。方案评估不产生代码审查凭证 |
| S5–S6 | [bros-orchestrate](../../../plugins/oh-bros/skills/bros-orchestrate/SKILL.md)、[验证器](../../../src/oh_bros/quality/verifier.py#L1626) | 以 `task_profile="bugfix"` 派发受限写任务。分离实现、验证和删减，按原始基线检查整体改动 |
| S7–S8 | [bros-review](../../../plugins/oh-bros/skills/bros-review/SKILL.md)、[审查证据](../../../src/oh_bros/quality/review_orchestrator.py#L636) | 复用编排已有的首轮盲审，增加范围内 Medium 清零与实际验证报告，完成最终版本校验 |

遵循现有 `oh_bros_prepare` 或 `oh_bros_prepare_dag` 的派发与恢复协议。CLI 任务由宿主按回执执行，原生任务使用 `oh_bros_native_ack` 和 `oh_bros_report_submit`。用 `oh_bros_status`、`oh_bros_artifact` 读取实际结果，用 `oh_bros_decide` 处理任务。不同 Worker 的 shell 能力可能不同，需要主控收集的原始数据不得交给无相应能力的 Worker 猜测。

## 2. 上下文与证据流

`BugContext` 是主控的工作记录，可由当前会话、已有任务和 Artifact 引用组合。下列分组仅说明信息归属，不增加 MCP 参数、数据库表或新的状态枚举。

| 记录 | 保存的最少信息 | 复用与失效条件 |
|---|---|---|
| 授权与目标 | 用户原始要求、可写范围、非目标、提交和应用权限 | 切换 BUG 不继承授权，用户撤回时停止后续写入 |
| 故障基线 | Git 版本或 P4 client 与相关文件版本、本地差异、设备与资产、复现输入 | 版本、环境或输入变化后，重验受影响结论 |
| 调查与历史 | 事实和来源、竞争假设、反证、证据缺口、有效历史约束 | 反证推翻根因时，废弃从失效结论导出的方案和验收假设 |
| 方案与验收 | 修复类别、候选取舍、质询结论、必要修改、验收和保护路径 | 方案变更时重查影响与范围，不随返工自动扩大授权 |
| 执行与交付 | 任务与尝试、基线到候选的内容差异、检查结果、审查问题及裁决、交付位置 | 实质改动使旧版通过结论失效。按新版本重验并复审 |

**按阶段投递。** [ContextPack](../../../src/oh_bros/workspace/context_pack.py#L65) 提供文件、符号、调用者与基线摘要。[TaskBrief](../../../src/oh_bros/contracts.py#L317) 承载任务目标、限制和验收。首轮只给原始材料，不把他人结论塞进调查背景。只读方案候选互不可见。主控保留评分和讨论记录。

**盲审只见中立事实。** 运行目标从一开始就描述可观察行为。将历史约束写入 `acceptance_criteria` 和 `non_goals`，不只写在 `background` 中。[盲审规格生成](../../../src/oh_bros/quality/blind_review.py#L2927) 汇集目标、验收与非目标。审查者还需看到真实差异和观测证据，不应获知作者身份、候选排名或实现者自我评价。

**示例**　历史记录表明旧逻辑用于避免切换 LOD 后仍读取上一帧资源。主控将其转成“切换后使用与当前实例一致的资源，连续切换不访问已释放资源”。Arena 比较实现成本，Interrogate 尝试构造重复切换反例，Review 用同一条行为约束核对实际 Diff。该示例不预设具体 BUG 的根因。

## 3. 从调查到可验证的修复

### 3.1 证伪与方案最小化

首轮先收集独立证据，再建立小型对照表。若假设 A 与 B 对同一实验预测相同结果，该实验无法在二者间裁决。优先选预期不同且能控制其他变量的实验。保留支持和排除证据，未定项不得通过投票转成事实。

以生命周期问题为例，若某回调在对象销毁后仍触发，先记录注册、解除和最后一次调用的次序。若对象销毁前已解除且回调来自另一对象，应推翻“漏解绑”的初判。仅观察到增加判空后错误消失，仍不足以证明漏解绑。

S4 将每项计划改动对应到必须恢复的行为、必须保留的约束或必要回归检查。先尝试复用已存在的状态、接口和资源所有者。若存在影响更小且等价的方案，交回 S3 重新比较，更新方案后再质询。

### 3.2 修前、修后与累计差异

1. **保全输入。** 区分用户发生故障时的工程内容与版本库基准。记录已暂存、未暂存、未跟踪或 P4 已打开文件。若原始输入不等于干净版本，先证明在隔离环境里可以重现同一故障。无法安全分离时保留现场并报告。
2. **锁定验证。** 用 `expect_red` 证明特定故障，修复验收用 `red_to_green` 核对同一失败到通过的转变。不要把要求继续失败的检查原样用作修后通过条件。用 `must_pass` 检查必要构建和项目门禁，`no_regression` 对比其他已有失败。保护验收条件和既有测试，不能改弱断言。
3. **验证实际行为。** Git 可利用[回归测试基线重放](../../../src/oh_bros/quality/verifier.py#L2097)核实新增用例确实能击中旧缺陷。无 Git 基线的快照应先采集可信失败结果。GPU 或时序问题记录设备、驱动、场景、负载和各组复现数。必要时只在隔离副本中撤除修复做对照。
4. **检查累计差异。** 对比初始故障基线和最终候选，检查文件集合、具体改动块、新增或删除、接口和资产。每块关联一条根因修复、兼容性保护或验证理由。移除本次引入的多余代码并重跑受影响检查。测试和实现均纳入检查，用户已有改动不得作为可删项。

### 3.3 独立审查与返工

按最终有效风险选择审查者，排除实现者家族及接手补丁的历史作者。低、中、高风险至少一次合格的跨家族旗舰审查，关键风险按现有规则由两个不同的合格家族以 xhigh 独立审查。独立性不足时保留 Unverified，不降级凑数。

| 审查对象 | 适用范围 | 不能替代的证据 |
|---|---|---|
| `review_target=<task_id>` | 已通过必要检查的单个候选补丁 | 多任务集成后整体行为和集成发布审查 |
| `review_target="integration"` | 已集成的实际最终差异，Git 或非 Git 快照 | 实际设备、性能和人工场景验证 |
| `review_target="workspace_diff"` | 直接工作区差异，含 P4 支持 | 未覆盖的历史分支差异及集成发布审查 |

当前[发布证据检查](../../../src/oh_bros/workspace/integrator.py#L5856)要求未分片的集成审查，且状态、规格、策略与作者独立性匹配。首次审查用完整目标。后续可用 `review_mode="auto"`，由[增量复审条件](../../../src/oh_bros/quality/review_orchestrator.py#L1112)决定能否复用已有覆盖。规格、更改范围或风险变化时，重新检查累计差异。

主控在引擎结果之上按以下顺序裁决。下列伪代码描述控制规则，名称不表示已有接口。

```text
若关键行为失败或有回归 → 回退到根因、方案或实现阶段
若必需检查未完成或有越界 → 阻止交付，通过现有机制处理
对审查发现逐条核实证据、因果归属与严重程度
    若属于无关旧问题 → 保存基线证据，单列报告
    若属于范围内已验证的 Medium、High、Blocker → 加入返工项
若触及收敛保护且仍需返工 → 保留现场，报告未完成
若范围或复杂度异常增长 → 回到方案质询
若还有返工项 → 按根因、方案、实现三类回退并重新验证
若合格审查缺失、未通过或关键风险未决 → 不得判为 Pass
否则 → 记录审查 Pass，独立判断实际验证状态并核对交付
```

原始 `pass` 可能仍有 Medium。检查全部已返回的发现及覆盖缺口，不能仅依赖 `review_ok`。必要时使用已有[问题裁决记录](../../../src/oh_bros/storage/sqlite_ledger.py#L61)保存排除依据。不得用 `accepted_risk` 或 `deferred` 替代范围内有效问题的修复。实现反馈中只传相关失败证据、允许修改位置和期望行为。

沿用[审查收敛保护](../../../src/oh_bros/quality/review_orchestrator.py#L876)和[同因失败保护](../../../src/oh_bros/mcp_server.py#L2498)。当前默认对低/中风险与高/关键风险的完整集成审查分别设五轮和八轮上限（原基线为两轮和三轮）。对高/关键风险，若同一非测试文件在达到 8 轮上限前（如第 3 或第 7 轮）触发文件增长振荡，将通过 `file_growth_oscillation` 中止并阻止同一状态的 `same_open_round` 补齐；到第 8 轮时 `round_cap_high_critical` 优先，仍填充 `oscillating_files`，并允许完成 `same_open_round`。文件增长判定还考虑首轮新增量、是否为测试文件和最近两轮高严重度发现，不能将 2.5 倍简单套用到总 Diff。对于不经过集成路径的候选复审，主控也必须防止无界重试。

## 4. 版本控制与交付设计

### D1 · 首版采用全程零提交路径

**已知限制。** [接受任务](../../../src/oh_bros/task_ops.py#L3324)后可能立即集成，[Git 集成](../../../src/oh_bros/workspace/integrator.py#L2746)会执行 `commit-tree` 和 `update-ref`。`defer_integration_verify` 只延后验证。只禁止 `oh-bros apply` 无法保证全程零提交。

| 授权边界 | 可行设计 | 验证重点 |
|---|---|---|
| 首版全程禁止 Git 提交 | 在接受写任务前保留已验证候选，复用[临时索引补丁导出](../../../src/oh_bros/workspace/snapshot_evidence.py#L1150)。从正确基线建立独立本地分支和工作区，仅放置本次未提交补丁 | 验证最终完整内容、独立盲审、任务收尾和交付保留机制。首版限定一个累计写任务，复审覆盖整个候选 |
| 用户明确允许内部临时提交 | 使用现有隔离集成和完整集成盲审，再将已验证差异交付到独立分支的未提交工作区 | 核对交付内容与审查版本一致，报告内部提交位置。不自动提交交付分支或更新主工作区 |

两条路径都要核对初始与最终文件集合、内容、删除和必要的文件模式，报告分支与工作区绝对路径。临时 Worker 工作区可能被回收，不能直接作为长期交付位置。候选审查只证明所覆盖的补丁，不得伪造 `review_ok` 或绕过后续应用确认。若计划使用 `oh-bros apply`，仍需独立的显式确认。

### P4 · 独立 pending CL

现有 [P4 工作区查询](../../../src/oh_bros/workspace/perforce.py#L267)可读取 opened 文件和 CL 归属，[盲审构造](../../../src/oh_bros/quality/blind_review.py#L2728)支持非 Git 集成快照及 P4 工作区差异。[快照应用](../../../src/oh_bros/workspace/integrator.py#L6152)不能直接提供隔离 CL。交付模块按以下步骤处理。

1. 确认目标 client、路径映射、文件版本、已有 opened 和未打开的本地修改。查询失败不能按空工作区处理。
2. 在隔离副本执行与验证。交付前再次检查原版本和文件归属。若目标文件已有用户修改、已属其他 CL 或无法安全区分，保护原文件并报告冲突。
3. 使用独立编号的 pending CL，仅处理已验证集合中的新增、编辑、删除和移动。创建或更新 CL 时不得收走默认 CL 的文件。若需应用到原工作区，遵循现有应用授权规则。
4. 复读 CL、文件动作、内容和差异，核对实际交付与审查版本一致。部分失败时报告已完成和待处理文件，恢复前先重查状态，不全量回滚或移动用户原文件。默认不 submit。

## 5. 实施顺序与验收

以下是拟议的独立补丁批次。先实现可单独验收的只读路径，修复路径在本地交付和审查约束满足后开放。文档中的阶段名、条件和测试编号沿用 [Spec](spec.md)。

| 批次 | 工作与产物 | 验收场景 |
|---|---|---|
| A 入口与权限 | 先补正反例，注册命令并验证安装、显式触发、默认诊断。仅在显式调用本流程时覆盖小改动快速路径 | T01–T03 |
| B 只读诊断 | 独立调查、证伪、历史约束、只读竞赛、方案质询、报告与基线恢复。以合成调查记录验证主控裁决 | T04–T11、T22 |
| C 隔离与交付 | 按 D1 边界验证 Git 无提交交付，补 P4 CL 归属、冲突与部分失败恢复。先用一次性工作区和模拟 P4 回执验证，再做受控集成检查 | T20–T21 |
| D 执行与验证 | 接入受限写入、修前修后对照、累计 Diff 最小化、实测证据与返工 | T03、T12–T13、T18–T19 |
| E 独立复审与联调 | 测试 Medium 与 pass 并存、归属裁决、审查独立性、收敛限制、最终内容绑定，完成一次端到端本地交付 | T14–T19、T25 |
| F 按需增强 | 扩展上下文复用、概率性与反事实对照、可选的同类风险报告 | T04、T22–T24 |

### 接入点核对清单

- 在 [插件源码](../../../plugins/oh-bros/skills/) 与 [包内资源](../../../src/oh_bros/assets/plugin/skills/) 各新增 `bros-bugfix/SKILL.md`，字节一致。安装包只复制清单中的资源，运行所需指令应自包含，不能依赖本目录文档。
- 同步 [安装清单](../../../src/oh_bros/setup_cmd.py#L34) 和 [发布校验清单](../../../scripts/verify_release_bundle.py#L22)。更新 [插件描述](../../../src/oh_bros/assets/plugin/plugin.json) 与 [README](../../../README.md) 的数量、命令及快速路径说明。
- 扩展 [Hook 命令白名单](../../../src/oh_bros/hooks_cmd.py#L47)，保留中文、路径、引用和代码块边界。Hook 负责识别显式使用，主控负责判断写入授权。同步调整 [主控规则](../../../plugins/oh-bros/rules/AGENTS.md) 与 Orchestrate 的窄范围例外及镜像，保留其他任务的快速路径和通用 Review 规则。
- 更新[公共接口基线](../../../tests/test_v08_p0_p1_arch_guards_spec.py#L199)中的固定技能集合。保持[插件文档约束](../../../tests/test_docs_surface_drift_spec.py)要求的 frontmatter、工具名与现有字节预算，遵循[仪表盘摘要约定](../../../tests/test_dashboard_summary_contract_spec.py#L210)。

### 测试策略

先为新增行为写失败用例，再修改对应接入点。可自动化的权限、文件归属、检查状态与严重程度判断应断言真实结果。独立诊断、方案取舍等语义行为要保留输入、各方输出与主控裁决做场景回放，不能只测文档关键字。

在仓库根目录运行以下已有测试作为回归起点，配合[专项测试](acceptance.md)覆盖 T01–T25。

```sh
uv run --frozen --extra dev python -m pytest -q tests/test_docs_surface_drift_spec.py tests/test_dashboard_summary_contract_spec.py tests/test_explicit_optin_hooks_spec.py tests/test_mcp_and_setup.py tests/test_v08_p0_p1_arch_guards_spec.py::test_public_surface_baseline
uv run --frozen --extra dev python -m pytest -q tests/test_task_profile_and_finding_patterns_spec.py tests/test_p0_behavioral_verification_spec.py tests/test_perforce_workspace_diff_spec.py
uv run --frozen --extra dev python -m pytest -q tests/test_m3_review_orchestrator_spec.py tests/test_m3_mcp_convergence_delta_spec.py tests/test_p0_review_coverage_spec.py
```

根据实际变更执行[项目检查](../../../.oh-bros.yaml)与发布包校验。安装验证使用隔离目录，确认新增 Skill 随包分发且原有六项行为保持兼容。最终用同一故障夹具分别走只读、直接修复、复审返工、受阻恢复四条路径，核对授权、版本、证据与实际交付。
