# Mission Queue v2.1 — 单向自动发牌队列规格说明书

**SPEC v2.1 · 待实施**　[技术设计、Schema v7 与实施门禁](design.md)

Mission Queue 只接管用户主动入队的需求。每张牌创建一个独立的 Antigravity 对话，只占用首轮的并发名额。首轮真正停下后，队列把结果标在对话标题上，永久移交给用户，随即尝试发下一张牌。这就是 **Fire-and-Handoff**。

## 1. 使用边界

- **按需启用**。普通聊天、直接编辑、主动使用 Oh-Bros 都不隐式建卡。白天没有排队、预扫描或额外确认框，单文件 50 行快速路径及其现有例外保持不变。
- **两种资源分别释放**。首轮停止就归还对话槽位。尚未交付的改动仍可占用代码范围，防止下一张牌在旧基线上重做同一块逻辑。空出的槽位可以交给其他不冲突的牌。
- **用户掌握交付**。夜间只在隔离空间开发、验证。早上从 IDE 左侧原对话继续聊天，随时可以回复，满槽和暂停均不拦截。无需另一个审批收件箱，不自动改主目录、推送或提交 P4。
- **按需运行**。巡检器有工作或定时器才存活。不接管第二轮，不让已移交的卡片重新参与调度，不常驻后台。队列状态与底层任务状态相互独立。

例如设置两个名额，A 改登录校验，B 也改同一函数，C 改同文件中独立的日志格式。A、C 可立即各开一个对话，B 显示等待 A。A 停下后用户能继续在原对话修改，B 仍等待 A 的改动进入主基线或被明确放行。

## 2. 卡片生命周期

图和表都以 **同一个 item_id** 为单位。大写表示产品状态，账本存对应小写。创建副本总是分配新 ID。

```mermaid
stateDiagram-v2
    [*] --> QUEUED : 显式入队或新副本
    QUEUED --> DEFERRED : Hold 或前置条件不满足
    DEFERRED --> QUEUED : 解除阻塞并复检
    QUEUED --> RUNNING : 原子领牌
    QUEUED --> DELETED : 删除
    DEFERRED --> DELETED : 删除
    RUNNING --> HANDED_OFF : 根首轮结束或宿主确认对话丢失
    RUNNING --> DELETED : 确认销毁或确认从未创建
    HANDED_OFF --> [*]
    DELETED --> [*]
```

| 状态 | 占名额 | 允许的操作与去向 |
| --- | --- | --- |
| QUEUED | 否 | 编辑、排序、置顶、删除、Hold。满足全部条件才领牌，编辑锁和暂停只挡发牌。 |
| DEFERRED | 否 | 显示原因和阻塞卡。可编辑、调序、删除或解除相应阻塞，复检合格才恢复候选资格。 |
| RUNNING | 是 | 包括创建中和已绑定。可打开已绑定的对话原生停止，或请求销毁重排。禁止原地改需求、重发和普通删除。 |
| HANDED_OFF | 否 | 永久移交。可在原对话继续、查看隔离成果、合入或释放范围。对话已删除时只保留历史结果和可恢复证据。 |
| DELETED | 否 | 终态记录，保留代次和替代关系以识别迟到事件。不得再次派发。 |

**创建失败与用户重排的区别**。确认从未创建对话时，系统关闭失败记录并在同一事务用新 ID 把原需求放回 `queued`，保留顺序。用户销毁重排还必须先确认旧对话已销毁，并锁住新卡供编辑。两者均不复活旧卡。HTTP 超时本身不足以证明未创建。

## 3. 功能要求

### R-01　录入与工作区归属（IQ-08）

只需自然语言需求和目标工作区。用户可从 Dashboard 的 Queue 页签、`oh-bros queue` 或显式调用 `oh_bros_queue` 入队。根目录解析真实路径后上溯至 Git 顶层或 P4 client_root，子目录只作提示。父子目录、别名不得形成两个冲突域。

按规范根分别维护 IDE 窗口绑定。宿主按窗口拉起的轻量 SessionStart、PreInvocation、Stop Hook 用注入的窗口环境刷新 `ag_bridge.json`。多标签共享的无状态 stdio MCP 仅在检测到有效宿主桥接环境变量时辅助刷新，不能假定每次调用都带有窗口凭据或标签身份。项目从未打开、对应窗口关闭或身份失效时，仅该项目卡片显示 `missing_project_binding`，提示打开对应项目。其他窗口照常派发。界面、日志和制品均不得暴露桥接凭据。

真实项目用于窗口绑定、同项目 `writer_cap` 和看板聚合。首轮建单传 `project_root = isolation_path`，账本按在途卡的规范化隔离路径绑定本卡本代，无需 MCP 会话头。`runs.project_root` 和 `runs.norm_project_root` 保留隔离执行根，`logical_workspace_root` 指向真实项目规范根。worker 工作树、测试、集成和盲审都基于隔离内容。

### R-02　管理候选牌与在途重排（IQ-05、IQ-07）

列表展示顺序、工作区、状态、阻塞来源、编辑锁、隔离成果与可用操作。拖拽和置顶只改变候选顺序。开始编辑即取得有期限的 `edit_lock_until`，保存时校验版本并重扫，取消或锁过期后方可重新选中。Hold 进入 `manual_hold`，不会因基线改变自动撤销。其他缓发原因只有 `waiting_conflict`、`waiting_dirty_workspace`、`missing_project_binding`，无缓发原因记空串。

首轮在途时，用户有两种选择。

1. **保留对话**。在 Antigravity 点击原生停止，根回合收到 `Stop(USER_CANCELED)` 后移交为 `HANDED_OFF`，标为 `[已中断]`。直接在原对话中调整需求。
2. **销毁在途对话并重入队（Delete & Re-queue）**。面板说明会销毁对话及旧隔离成果。确认后取消并核实本卡本代全部队列 Run 的子任务已停止，调用 `ConversationService/DeleteConversation`，再由 `GetConversation` 确认销毁。成功才递增旧卡 `dispatch_gen`、关闭为 `DELETED`，同时创建带编辑锁的 `QUEUED` 副本，回收旧工作树。失败或无法确认时保持 `RUNNING`、名额和写保护，显示可重试原因，不创建副本。创建中先查明对话身份，绝不盲删。

### R-03　延迟发牌与首个工具保护（IQ-01、IQ-02）

全局并发 K 默认 1，可设 1 或 2。仅当未暂停、未冷却、无编辑锁、项目已绑定、主工作区适合建立基线、无未忽略的冲突且占用小于 K 时领牌。跳过被阻塞的卡片继续查找。降低 K 不打断在途首轮。

在 `BEGIN IMMEDIATE` 事务中领牌即计入 `RUNNING`，铸造唯一 `dispatch_token`（`dt-<16hex>`）、递增 `dispatch_gen`，设置 `dispatch_phase='creating'`，`dispatch_deadline` 为当前时间加 45 秒，同步维护 `data_dir/runtime/queue_running.flag`。先预分配持久隔离空间，再用真实项目的 `projectId` 调用 `CreateConversation`。标签为 `["oh-bros-dispatch", "item:<item_id>", "dt:<dispatch_token>"]`，首轮 Prompt 头部信封同时携带令牌、代次与隔离路径，标题以 `[首轮运行中]` 开头。

若 HTTP 尚未返回，最先到达的 SessionStart、PreInvocation、PreToolUse 或 Stop 也能按令牌和代次原子绑定根对话，切到 `active`。第一个写工具也受保护。创建超时按标签调用 `ListConversations`，已创建就补绑，确定未创建才按第 2 节恢复需求。宿主异常显示冷却和重试时间，结果未知时继续对账，绝不重复创建。

### R-04　首轮结束与结果判定（IQ-03）

仅根对话第一轮结束可移交。子 Agent 停止、非根事件、`fullyIdle is False`、`continuationActive is True` 或 Hook 要求 `continue` / `block` 都不出队。根异常在原有早退之前处理，正常停止必须等 `handle_stop` 最终判定 `allow`。漏掉 Stop 时只轮询已绑定的 `active` 卡，连续两次观察 `RUN_STATE_IDLE` 才兜底。手动删除造成的权威 `NotFound` 立即移交并释放占用。用户主动销毁重排由 R-02 独占处理。

RUNNING 期间，根和子孙会话统一使用 R-07 的隔离执行根。绑定即显式跟踪，普通自然语言需求也记录隔离内的直接编辑。Stop 在查询 prepared 前即使用 `isolation_path`，Phase 2 只在该根发现脏核心文件和统计改动行数。前台并发修改主目录不阻塞队列，隔离内直接产生的大改动仍须过原门禁。

Wave 2 为 `hooks_cmd.py` 的 `_root_supports_dirty_scan`、`_discover_dirty_core_files_compat` 和 `_count_git_changed_lines` 增加 P4 队列快照后端。即使无 `.git` 和有效 P4 Client，也须对照 `base_manifest.json` 中的基线哈希和留存的原文副本，精确枚举新增、修改、删除的核心文件并统计增删总行数。清单或副本缺失、损坏时失败关闭，不得按空列表或 0 行放行。

Wave 2 同步扩展 `quality/blind_review.py`。当 `norm(project_root) = norm(isolation_path)` 且卡片满足 `state IN ('running','handed_off') AND scope_released=0`，`build_blind_review_pack(target="workspace_diff")` 与 `compute_live_workspace_diff_sha256` 共用初始基线。Git 以 `queue_items.base_fingerprint` 替换 `HEAD`，覆盖已提交、已暂存、未暂存和新增文件。P4 复用上述清单和原文副本生成真实 unified diff hunk，两入口算得相同、确定且非空的 `diff_sha256`，基线缺失或损坏即失败关闭。

**关联 Run 集合**。首轮 `handle_stop` 和巡检查全 `origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen` 的 **0..N 个队列 Run**。`queue_items.run_id` 仅供跳转。显式合入按 R-08 扩大集合。

**已物化变更归属**。Stop、出队和 R-08 合入共用基线连续性校验。仅当写 Run `R_k` 已物化（`applied_state='applied'`）、同 Run 的 `review_target="integration"` 盲审通过，且建单基线（Git `R_k.base_commit`、P4 `R_k/baseline_snapshot` 或据 `rollback_manifest.json` 还原的物化前基线）等于卡片初始基线 `O`（`base_fingerprint` / `base_manifest.json`）或前一有效 `FP_reviewed`，其物化结果才成为新 `FP_reviewed`。基线差值仅可按下述累计单文件 `<=50` 行且有正常 Stop 依据的快速路径豁免，额度不因物化重置。建单前超额未审直改（含本地提交）必须由覆盖 `O -> FP_final` 的 `review_target="workspace_diff"` 盲审补齐。

`handle_stop` Phase 2 统一以最新有效 `FP_reviewed` 为已审基线，逐路径从 `dirty_core_files` 和行数统计中抵扣存在状态和内容哈希一致的文件，同步 `seen_dirty_fingerprints`。首轮或跨轮 apply 后扫描成功且无偏离时，该根待审集合为空、`needs_review = False`，不受本轮 `turn_started_at` 影响。仅相对该基线的新增、修改、删除推进 `effective_last_edit_at`，须对新 `FP_final` 重新盲审或按下述快速路径重验。PostToolUse 不注册 `_SHELL_EXEC_TOOL_NAMES`，仅增补 `oh_bros_prepare`、`oh_bros_prepare_dag`、`oh_bros_native_ack`，普通聊天与日常 Shell 零新增触发。

**出队前物化**。`accept` 只集成到 Run。正常 Stop 最终 `allow` 或连续两次 `RUN_STATE_IDLE` 后，仅当本卡本代有集成写任务的 Run 中唯一未物化者是最新写 Run、其 `applied_state='unapplied'` 且前序有集成写任务的 Run 均为 `applied`，才考虑自动物化。该 Run 须无待决策项、任务均命中下述白名单、检查和同 Run 的 `review_target="integration"` 盲审通过且隔离根无未提交冲突改动，方按 R-07 同一无 override 门禁将 `integration_worktree` 物化到 `isolation_path`，成功记 `applied_state='applied'`，不重复写入。随后才读取隔离树指纹 `FP_final` 和相对 `base_fingerprint` 的实测 Diff 行区间，按下表分类。物化冲突或未确认时保留成果和占用，禁止以旧树待审核或合入。

1. **逐 Run 结清**。每个关联 Run 须 `pending_decision_count == 0`，且每个任务均命中白名单。`access='write'` 仅接受 `state IN ('accepted', 'cancelled', 'superseded')`。`access='read_only'` 仅接受 `state IN ('findings_logged', 'accepted', 'cancelled', 'superseded')`，或 `state='succeeded'` 且（`role != 'verify_review'` 或权威 `observed.review_verdict == 'pass'`）。自动物化后（含跳过时），凡有 `tasks.integrated=1` 的写任务，其 Run 须满足 `runs.applied_state='applied'`，仅豁免显式回滚废弃且不再作为交付依据的 `rolled_back`。`unapplied`、`branch_ready`、`patch_exported`、`applying` 或 `rolling_back` 均未结清。任一未结清均阻止 `[待审核]` 和合入。
2. **最终隔离树聚合证明**。检查取停在 `FP_final` 的最新已物化写 Run 的 `integration_verifications` 通过记录，或本卡 `last_verified_ok=1 AND last_verified_fp=FP_final`。独立跨家族盲审须满足其一。该写 Run 的 `review_target="integration"` 通过且按上述连续性校验得到 `FP_reviewed = FP_final`，或独立评审 Run 的 `review_target="workspace_diff"` 通过并覆盖 `O -> FP_final`。已结清的中间 Run 无需重验最终树。

首轮全程零 Run 或移交后第 2+ 轮微调，仅当自最近盲审通过版本（无则自隔离基线）起**累计全部未盲审改动**符合低风险单文件 `<=50` 行快速路径（保留 `/bros-bugfix` 等例外），且有正常 Stop 放行依据，才免增量盲审。拦截上限强制放行、离线降级、漏 Stop 巡检均不授予豁免。零 Run 须经 R-08 的 `queue verify` 验证，5 秒 Stop Hook 内不跑测试。

| 优先级 | 首个命中条件 | 移交结果 |
| --- | --- | --- |
| 1 | `ERROR`、`USER_CANCELED` 或对话 `NotFound` | `[已中断]`，保留可查证的原因 |
| 2 | 隔离目录有非空实测改动，且上述两层判定均通过 | `[待审核]` |
| 3 | 其他正常结束，包括先提问、纯分析、缺验证、零 Run 超限或缺豁免依据、`needs_decision` | `[待决策]`，设置 `starred: true` |

没有调用 `oh_bros_prepare` 也能完成移交。按 `item_id`、running 状态和 `dispatch_gen` 比较并交换（CAS），每代只释放一次名额，只由胜出的处理者刷新哨兵并对仍存在的对话调用一次 `UpdateConversation`。对话已消失时在卡片历史显示结果，标题更新失败不会重新发牌。

### R-05　回到原生对话（IQ-04、IQ-06）

移交后立即解除首轮写限制。原对话保留 `isolation_path` 和分支或快照上下文，第二轮要求“再改一点”默认仍在同一处工作。用户可自由指定其他位置。再次停止不改首轮结果、不占名额。未释放成果受 `oh-bros clean` 保护。继续修改会使旧验证失效，交付前按最新内容重新检查。

队列 Run 按 R-01 绑定，创建中暂空的 `owner_conversation_id` 由绑定根对话的事务一次补齐本代全部 Run。前台新建 Run（含移交后在 `isolation_path` 新建）写 `origin_kind='interactive'`，有可信宿主请求身份时直接记录根 ID。标准 stdio 先留空 owner，由 `oh_bros_prepare`、`oh_bros_prepare_dag` 的 PostToolUse 用宿主 `conversationId` 和响应 `run_id` 立即原子补绑。PreToolUse 放行 exec 前及 PostToolUse 处理 `oh_bros_native_ack` 时幂等补绑，已绑定的归属不可改写。新增 matcher 在普通聊天中零触发。

PreToolUse matcher 纳入 `oh_bros_prepare`、`oh_bros_prepare_dag` 和 `oh_bros_decide`，在 `cmd is None` 默认返回 `ask` 前单独处理。RUNNING 首轮按 R-07 校验建单根和卡代。前台及 HANDED_OFF 的 `:root` 即使无哨兵也须按下述归属和续用条件核对已有 Run。校验失败即 `deny`，通过一律显式返回 `{"decision": "allow"}`，含日常 `/bros-*` 新建 Run。

仅在 `state='handed_off' AND scope_released=0` 时，原对话 `:root` 可用 `oh_bros_prepare(run_id=R1, project_root=isolation_path, ...)` 续用既有队列 Run。追加前须核实 `origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen AND norm_project_root=norm(isolation_path) AND owner_conversation_id=:root`。可在 R1 内追加修复或 `review_target="integration"` 任务，保持队列来源、卡代和归属不变。同 Run 检查与集成盲审通过后可用 `oh-bros apply <R1> --mode apply` 无 override 物化到 `isolation_path`。

准备提醒（`_prepared_task_ids`）、PreInvocation 外部任务检查（`_external_task_ids`）、盲审（`_has_fresh_passing_external_review`）和非冲突用途的 `_bound_run_ids` 按调用方分流（[技术设计 §4.2](design.md)）。

- **在途首轮**只认 `origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen`，排除所有交互 Run，包括空 owner 的 CLI。
- **前台及移交后第 2 轮起**查合法工作区内 `origin_kind='interactive' AND owner_conversation_id=:root` 的 Run，原对话另并入满足上述续用条件的本卡本代既有队列 Run，排除他卡、旧代及其他会话。纯终端 CLI 和历史空 owner 的交互 Run 仅在无前台归属冲突时单独兼容。若宿主缺少 MCP PostToolUse 回填，同仓多个未绑定前台在 exec 前只能按会话激活时间窗尽力提醒，不互借盲审。经 IDE 执行 exec 即永久精确绑定。
- **租约冲突预警**仅对前台（interactive / HANDED_OFF）执行。`_check_run_lease_conflict_steps` 独立检查同一 `logical_workspace_root` 的全部活跃交互 Run，其他会话持有有效租约时预警。RUNNING 首轮跳过。

原对话 `:root` 关联 `state='handed_off' AND scope_released=0` 的卡时，即使 IDE 仍报告主目录，合法工作区集合也为 `{norm(<real_root>), norm(isolation_path)}`。`scope_released=1` 后仅余主目录。建单回填、激活、exec、原生子任务、自动续租、读凭证和非冲突查询均按集合匹配执行根。读路径相对命中 Run 的 `project_root` 解析，直接编辑按真实落点记入 `edit_workspaces`。

`handle_pre_invocation` 与由 exec 或 `invoke_subagent` 触发的 `_activate_explicit_session` 无论哪个首次激活本轮，均在编辑前对两根分别采集 `preexisting_dirty[root]`，同轮不重置。Stop Phase 2 对两个根分别发现脏文件、比对文件指纹并统计改动行数，P4 快照的采集与统计均走 R-04 清单后端。未释放隔离根沿用 R-04 的 `workspace_diff` 初始基线和已物化变更归属核对。除此之外，即使 Shell 多文件改写或单文件直改 `>50` 行未触发写工具 PostToolUse，也须推进该根的 `effective_last_edit_at`、使旧盲审失效并要求同根新盲审。两根不能互相作证。

### R-06　代码块防撞与两种解锁（IQ-07、IQ-08）

预扫描独立遍历含 `tests/` 在内的已跟踪文件，最多 5000 个。区分函数、模块导入与常量和类头、公共签名读写、整文件和整仓。允许同文件无耦合的异区并行，重叠写和公共签名写对依赖读取者互斥。扫描截断且涉及签名写，或探针后仍无法判定时，保守扩大范围。移交时按隔离目录实测 Diff 行区间替换估算，不能把无法读取当成空改动。

- **全局释放 A**。队列合入成功、确认主基线已包含 A、空改动中断、手动删除对话的 `NotFound` 特例，或用户明确对 A 选择“标记已合入/释放占用”，才将已移交的 A 置为 `scope_released=1`。手动释放不代表实际合入，须提示清理保护随之结束。
- **只放行 B**。对 B 点击 **Unlock（立即允许派发）**，仅把选中的 A 的 `item_id` 加到 B 的 `ignored_blockers_json`。不修改 A，不豁免其他冲突、手动暂停、脏基线、缺窗口或配额。若 C 与 A 的另一函数冲突，C 继续等。

### R-07　无人值守写边界与共享配额（IQ-02、IQ-04、IQ-08）

Git 工作树位于 `data_dir/queue_worktrees/<item_id>`，分支为 `oh-bros/queue/<item_id>`。P4 快照位于 `data_dir/queue_snapshots/<item_id>`，以 `base_manifest.json` 保存 depot 路径、`#have` 版本和基线哈希。两者均在主目录和 `.oh-bros-wt` 之外。

首轮按 `conversationId`、`parentConversationId`、`rootConversationId` 和缓存的子到根关系保护整条祖先链。写保护禁区固定为 `<real_root>`，所有 Hook 的 `effective_workspace_root` 统一为 `isolation_path`。首次绑定或首个 Hook 即以 `workspace_root = isolation_path`、`explicit_oh_bros = True` 和干净隔离基线的空 `preexisting_dirty` 初始化，不依赖 `/bros-*`。激活、续租、原生盲审读凭证、编辑跟踪、PreInvocation 和 Stop 均使用隔离根。

PreToolUse 允许只读探测、隔离内开发验证、本卡 `oh-bros queue verify <item_id>`，以及已核实属于本卡本代隔离根的独立 `oh-bros exec <task_id>` 和托管原生子 Agent。禁止脚本绕写、`git push`、主目录 merge/checkout 和主 P4 Client 的 edit、add、delete、integrate、submit、unshelve。

首轮两个 `prepare` 入口即使新建 Run 也须满足 `norm(args.project_root) == norm(isolation_path)`，缺参、主目录或其他路径均在落库前 `deny`。若 `run_id` 已存在或调用 `oh_bros_decide`，目标必须是本卡本代隔离根的队列 Run。三者均拒绝 `requeue_requested=1` 或未授权的 `override_reason`，通过即按 R-05 显式放行。

首轮仅允许独立执行 `oh-bros apply <run_id> --mode apply`。PreToolUse 须核实目标 Run 满足 `origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen AND norm_project_root=norm(isolation_path) AND norm(isolation_path)<>norm(<real_root>)`，拒绝主目录、他卡、旧代、归属不明或带 `--override-reason` 的 apply。仍须通过既有检查与集成盲审发布门禁，只把 `integration_worktree` 物化进本卡隔离根，`<real_root>` 零改动。

无哨兵或确认与在途首轮无关的非 Shell 写工具，在队列判断中直接返回 `{"decision": "allow"}`，不打开 SQLite，不弹 `ask`，目标 <1ms。前后台共享原有底层槽位；前台优先，排队老化防止后台饥饿，不抢占在跑任务。

### R-08　显式合入（IQ-06）

用户在面板或通过 `oh-bros queue merge <item_id>` 交付已移交的成果。Git 以原基线、当前 HEAD、隔离分支做三方预检和合并，基线前移必须重验。P4 以基线原文、隔离修改和主 Client 当前内容逐文件三方合并，可新建 Pending CL 或并入指定 Pending CL，不自动 submit。选配 `p4_staging_client` 只进入项目 `.oh-bros.yaml` 和工作区策略。

合入前取两组 Run 的**并集**。第一组为 R-04 本卡本代全部队列 Run。第二组为移交后新建且满足 `origin_kind='interactive' AND norm_project_root = norm(isolation_path)` 的全部 Run。即使首轮零 Run 也查第二组，不按当前会话 owner 缩小集合。对并集逐 Run 核实结清，凡有 `tasks.integrated=1` 的写任务均须 `runs.applied_state='applied'`（仅豁免 R-04 明确废弃的 `rolled_back`），再对最新隔离树按 R-04 聚合证明，不能只看主 Run 或首轮标签。

仅 `oh-bros queue verify <item_id>` 的可信执行器可写 `queue_items.last_verified_fp` 与 `last_verified_ok`。它复用 `quality/verifier.py` 在 `isolation_path` 跑项目检查，仅在通过且树未变时记录该指纹和成功值 1。合入缺匹配 `FP_final` 的通过记录时先执行同一验证。微调也须重验，R-04 豁免不覆盖前序应有盲审，超限或降级放行的改动缺最终盲审时禁止合入。

同文件异区的两张牌应能先后无损交付。任何冲突 hunk 在改主文件、索引或 CL 前中止，列出位置，保留隔离成果及占用供用户处理。成功才自动释放范围、清理隔离空间并重新评估缓发牌。

### R-09　暂停、唤醒和可见性（IQ-07、IQ-09）

全局或指定工作区 **Pause** 只关闭后续发牌。已经领牌的首轮照常运行、对账、移交。**Resume** 只打开对应阀门，重新读取最新基线，仍遵守另一层暂停、编辑锁与冲突规则。日常交互始终可用。

巡检器等待最近的冷却或编辑锁到期再选牌。无在途、无可发牌、无待到期定时器持续 30 秒才退出。SessionStart、Stop、队列 CLI、MCP 和队列分页轮询均做 <5ms 的指纹快检，发现缓发工作区 HEAD、P4 `#have` 或脏状态变化即按需唤醒。无常驻进程时，外部改动在下一次入口活动时发现。

总览只含 <200B 的 `queue_counts`，即使主快照退化到 `minimal` 仍可见。Queue 页签通过 `oh_bros_ui_queue_snapshot(cursor, limit, state_filter)` 独立分页，单卡摘要可截断，每页含元数据不超过 256 KiB。写操作统一走 `oh_bros_ui_queue_mutate`，陈旧操作须刷新后重试。

## 4. 验收场景

以下是实施时的验收要求，非当前实测结果。延迟口径和分波门禁见[技术设计](design.md)。

| 编号 | 操作与可观察结果 | 对应修订 |
| --- | --- | --- |
| AC-01 | 空队列、另一个项目正在跑、同项目另一会话在跑、移交后编辑四种情况下，普通写工具均无 SQLite 打开、无弹窗，保留 50 行快速路径。 | IQ-02 |
| AC-02 | K=1 时两个窗口同时抢牌只创建一个对话。让第一个写工具早于 HTTP 回包，主目录写入被拒，迟到回包不覆盖绑定。 | IQ-01 |
| AC-03 | 分别在领牌后、宿主创建后回写前杀掉发牌器。45 秒后查标签，确认未创建只恢复一个候选，已创建只补绑，网络未知只冷却复查。 | IQ-01 |
| AC-04 | 根、子、孙会话写主目录、脚本绕写、主库 Git/P4 写操作、主目录任务及越界、旧代或 override 的 apply 均被拒。本卡合规 exec、verify 和隔离 apply 可用。前台改两个核心文件不阻塞首轮，隔离内同样改动触发门禁。 | IQ-02 |
| AC-05 | 子会话 Stop、中间步骤、继续和阻断不退槽。根取消或错误优先标中断。并发正常 Stop 与巡检、重放旧代事件只允许一次生效。 | IQ-03 |
| AC-06 | 缺 Stop 时，空闲、忙、空闲不足以出队，再空闲一次才移交。手动删除后立即中断并释放范围，超时不当作删除。 | IQ-03 |
| AC-07 | 正常 Stop 下零 Run 合规单文件 50 行且 queue verify 同指纹通过才可免审待审核。未验、先提问、纯分析均标星待决策。51 行、多文件、强制放行、离线或漏 Stop 即使检查通过也须标星，缺盲审禁止合入。异常优先。Git/P4 显式或兜底物化一次后实测非空、主目录不变。explore → implement → workspace_diff 或 FP1 → FP2 须全结清且最终证明齐全。queued、failed、未接受的写 succeeded 或未通过的评审 succeeded 均挡待审核与合入。 | IQ-03 |
| AC-08 | 同仓两个前台、一张在途卡和空 owner CLI，建单回填后无租约仍提醒所属前台，另一前台持租只向前台告警。队列能看到本代 prepared 和盲审，移交后不再串用。禁用 MCP 回填时验证时间窗提醒与 exec 精确绑定。 | IQ-04 |
| AC-09 | 原生停止保留对话。销毁失败保留防护和原卡，确认销毁后只出现一张带锁新卡，重复请求和旧 Stop 不改变新卡。 | IQ-05 |
| AC-10 | 运行中及移交未释放时 clean 保留成果。满槽、暂停时可继续第二轮。IDE 报主目录，Shell 在隔离根改多文件，双根扫描检出，旧证明和主目录盲审无效。隔离交互 Run 结清并补齐 FP2 证明才可合入。首轮零 Run 时次轮 needs_decision 仍阻止合入。合规微调缺检查由 merge 补验，累计超限须新盲审。 | IQ-06 |
| AC-11 | 两张异区牌依次交付，Git HEAD 前移后重验，P4 同一或相继 Pending CL 保留两处修改。注入最后一个文件冲突，主目录和 CL 均不变。 | IQ-06 |
| AC-12 | B、C 分别撞 A 的两个函数，Unlock B 后 C 仍等待。确认 A 已合入或显式释放后再复检 C。 | IQ-07 |
| AC-13 | K=2 时暂停，已领两张正常移交，第三张保持候选。只恢复工作区不能越过全局暂停，两层恢复后按最新基线派发。 | IQ-07 |
| AC-14 | 无在途且锁或冷却超过 30 秒仍能到期自醒。纯缓发时退出，逐一验证五个入口能唤醒并复查外部变更。 | IQ-07 |
| AC-15 | 父子路径归同一策略，关一个项目窗口不影响另一个，制品读取桥接文件被拒。迁移两次不丢数据，前台优先且后台最终获槽。 | IQ-08 |
| AC-16 | 第 5001 个文件为调用方时，签名写不可漏放。模块头重叠缓发，独立函数放行，实测 Diff 收窄或扩大后立即重算。 | IQ-08 |
| AC-17 | 用长中文摘要压满主快照，最小模式保留计数。独立分页逐页可达，无重复漏卡，单页不超预算。每波均独立通过全量 pytest。 | IQ-09 |

## 5. 分波交付条件

三个波次各自以全量 pytest 通过为合入条件，具体文件、代码依据和测试门禁见[技术设计第 6 节](design.md)。

1. **Wave 1** 建立 Schema v7。全局配置、工作区策略、卡片、范围分属 `queue_global_config`、`queue_workspace_policies`、`queue_items`、`queue_item_scopes`。补齐 Run 归属和 `lease_queue.priority`，交付预扫描与冲突判定，同步 README、版本断言与分层映射。
2. **Wave 2** 交付宿主桥接、发牌、Hook 和隔离合入。按规范根保存的 `ag_bridge.json` 加入 `_SENSITIVE_NAMES`，`_collect_db_clean_state` 保护未释放成果。同步分层映射及 Hook 安装测试。
3. **Wave 3** 交付 CLI、MCP、Dashboard 分页和前端单文件，同步公开工具集合、数量和文档门禁，贯通全部验收场景。
