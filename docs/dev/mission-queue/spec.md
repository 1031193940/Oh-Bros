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

RUNNING 期间，命中本卡的根和子孙会话都禁止写 `<real_root>`。PreToolUse 用 `isolation_path` 校验 `oh-bros exec <task_id>`，主目录任务或无法证实属于本卡本代的任务直接拒绝。Stop Phase 2 只在该隔离根发现脏核心文件和统计改动行数。前台并发修改主目录不阻塞队列，隔离内直接产生的大改动仍须过原门禁。

同卡同代 `(item_id, dispatch_gen)` 允许 **0..N 个队列 Run**。`queue_items.run_id` 仅供跳转到最近关联的主 Run。Stop 门禁和下表分类均按 `runs.(queue_item_id, queue_dispatch_gen)` 查全本代队列 Run。任一 Run 有未完成任务或 `needs_decision` 都不得标为待审核。

| 优先级 | 首个命中条件 | 移交结果 |
| --- | --- | --- |
| 1 | `ERROR`、`USER_CANCELED` 或对话 `NotFound` | `[已中断]`，保留可查证的原因 |
| 2 | 隔离目录有非空且已验证的改动，无未完成任务或待决策项。涉及写改动或交付校验的关联 Run 的集成检查和盲审全部通过，覆盖最终 `isolation_path` 内容指纹。零 Run 时须有同指纹的隔离验证记录 | `[待审核]` |
| 3 | 其他正常结束，包括先提问、纯分析、缺验证、`needs_decision` | `[待决策]`，设置 `starred: true` |

没有调用 `oh_bros_prepare` 也能完成移交。按 `item_id`、running 状态和 `dispatch_gen` 比较并交换（CAS），每代只释放一次名额，只由胜出的处理者刷新哨兵并对仍存在的对话调用一次 `UpdateConversation`。对话已消失时在卡片历史显示结果，标题更新失败不会重新发牌。

### R-05　回到原生对话（IQ-04、IQ-06）

移交后立即解除首轮写限制。原对话保留 `isolation_path` 和分支或快照上下文，第二轮要求“再改一点”默认仍在同一处工作。用户可自由指定其他位置。再次停止不改首轮结果、不占名额。未释放成果受 `oh-bros clean` 保护。继续修改会使旧验证失效，交付前按最新内容重新检查。

队列 Run 按 R-01 绑定，创建中暂空的 `owner_conversation_id` 由绑定根对话的事务一次补齐本代全部 Run。前台建单写 `origin_kind='interactive'`，有可信宿主请求身份时直接记录根 ID。标准 stdio 先留空 owner，由 `oh_bros_prepare`、`oh_bros_prepare_dag` 的 PostToolUse 用宿主 `conversationId` 和响应 `run_id` 立即原子补绑。PreToolUse 放行 exec 前及 PostToolUse 处理 `oh_bros_native_ack` 时幂等补绑，已绑定的归属不可改写。新增 matcher 在普通聊天中零触发。

准备提醒（`_prepared_task_ids`）、PreInvocation 外部任务检查（`_external_task_ids`）、盲审（`_has_fresh_passing_external_review`）和非冲突用途的 `_bound_run_ids` 按调用方分流（[技术设计 §4.2](design.md)）。

- **在途首轮**只认 `origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen`，排除所有交互 Run，包括空 owner 的 CLI。
- **前台及移交后第 2 轮起**只认同工作区 `origin_kind='interactive' AND owner_conversation_id=:root`。纯终端 CLI 和历史空 owner 行仅在无前台归属冲突时单独兼容。若宿主缺少 MCP PostToolUse 回填，同仓多个未绑定前台在 exec 前只能按会话激活时间窗尽力提醒，不互借盲审。经 IDE 执行 exec 即永久精确绑定。
- **租约冲突预警**由 `_check_run_lease_conflict_steps` 独立检查同一 `logical_workspace_root` 的全部活跃交互 Run，其他会话持有的有效租约仍须预警。

### R-06　代码块防撞与两种解锁（IQ-07、IQ-08）

预扫描独立遍历含 `tests/` 在内的已跟踪文件，最多 5000 个。区分函数、模块导入与常量和类头、公共签名读写、整文件和整仓。允许同文件无耦合的异区并行，重叠写和公共签名写对依赖读取者互斥。扫描截断且涉及签名写，或探针后仍无法判定时，保守扩大范围。移交时按隔离目录实测 Diff 行区间替换估算，不能把无法读取当成空改动。

- **全局释放 A**。队列合入成功、确认主基线已包含 A、空改动中断、手动删除对话的 `NotFound` 特例，或用户明确对 A 选择“标记已合入/释放占用”，才将已移交的 A 置为 `scope_released=1`。手动释放不代表实际合入，须提示清理保护随之结束。
- **只放行 B**。对 B 点击 **Unlock（立即允许派发）**，仅把选中的 A 的 `item_id` 加到 B 的 `ignored_blockers_json`。不修改 A，不豁免其他冲突、手动暂停、脏基线、缺窗口或配额。若 C 与 A 的另一函数冲突，C 继续等。

### R-07　无人值守写边界与共享配额（IQ-02、IQ-04、IQ-08）

Git 工作树位于 `data_dir/queue_worktrees/<item_id>`，分支为 `oh-bros/queue/<item_id>`。P4 快照位于 `data_dir/queue_snapshots/<item_id>`，以 `base_manifest.json` 保存 depot 路径、`#have` 版本和基线哈希。两者均在主目录和 `.oh-bros-wt` 之外。

首轮按 `conversationId`、`parentConversationId`、`rootConversationId` 和缓存的子到根关系保护整条祖先链。直接写工具和 Shell 都不得改主目录。只允许本卡的独立 `oh-bros exec <task_id>`、只读探测和隔离内开发验证。禁止脚本绕写、`oh-bros apply`、`git push`、主目录 merge/checkout 和主 P4 Client 的 edit、add、delete、integrate、submit、unshelve。

无哨兵或确认与在途首轮无关的非 Shell 写工具，在队列判断中直接返回 `{"decision": "allow"}`，不打开 SQLite，不弹 `ask`，目标 <1ms。前后台共享原有底层槽位；前台优先，排队老化防止后台饥饿，不抢占在跑任务。

### R-08　显式合入（IQ-06）

用户在面板或通过 `oh-bros queue merge <item_id>` 交付已移交的成果。Git 以原基线、当前 HEAD、隔离分支做三方预检和合并，基线前移必须重验。P4 以基线原文、隔离修改和主 Client 当前内容逐文件三方合并，可新建 Pending CL 或并入指定 Pending CL，不自动 submit。选配 `p4_staging_client` 只进入项目 `.oh-bros.yaml` 和工作区策略。

合入前按 `(item_id, dispatch_gen)` 重查全部队列 Run。任一未完成任务或 `needs_decision` 均阻止合入。涉及写改动或交付校验的关联 Run 必须全部通过集成检查与盲审，证明覆盖最终隔离内容指纹。零 Run 仍按 R-04 核验，不能只看主 Run 或首轮标签。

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
| AC-04 | 根、子、孙会话尝试直接写主目录、脚本绕写、主库 Git/P4 操作或执行主目录任务，均被拒。隔离内开发和本卡合规 exec 可用。前台改两个核心文件不阻塞首轮，隔离内同样改动触发门禁。 | IQ-02 |
| AC-05 | 子会话 Stop、中间步骤、继续和阻断不退槽。根取消或错误优先标中断。并发正常 Stop 与巡检、重放旧代事件只允许一次生效。 | IQ-03 |
| AC-06 | 缺 Stop 时，空闲、忙、空闲不足以出队，再空闲一次才移交。手动删除后立即中断并释放范围，超时不当作删除。 | IQ-03 |
| AC-07 | 无 Run 已验证改动待审核，先提问或无改动分析待决策并标星，异常覆盖正常分类。多 Run 中仅末个通过，前序仍有未完成任务、需决策或缺应有盲审时，正常移交标星且拒绝合入。 | IQ-03 |
| AC-08 | 同仓两个前台、一张在途卡和空 owner CLI，建单回填后无租约仍提醒所属前台，另一前台持租仍告警。队列能看到本代 prepared 和盲审，移交后不再串用。禁用 MCP 回填时验证时间窗提醒与 exec 精确绑定。 | IQ-04 |
| AC-09 | 原生停止保留对话。销毁失败保留防护和原卡，确认销毁后只出现一张带锁新卡，重复请求和旧 Stop 不改变新卡。 | IQ-05 |
| AC-10 | 运行中及移交未释放时执行 clean 均保留成果。满槽、暂停时可继续第二轮，默认沿用原隔离目录，旧验证不可复用。 | IQ-06 |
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
