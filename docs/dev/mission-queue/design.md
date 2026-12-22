# Mission Queue v2.1 — 技术架构与详细设计

**Design v2.1 · 待实施**　[产品规格、状态图与验收场景](spec.md)

本文把 IQ-01 至 IQ-09 定义为实施契约。仓库链接指向本次设计依据的代码。ConversationService 的方法、标记和事件字段按本任务给定的宿主契约描述，需在 Wave 2 对实际宿主做能力验证。文中的时延是验收目标。

## 1. 总体架构

```mermaid
flowchart TD
    U["显式入队 · Dashboard / CLI / MCP"] --> Q["QUEUED"]
    Q --> P{"工作区、基线和范围可用？"}
    P -->|否| D["DEFERRED · 显示原因"]
    D -->|解除阻塞并复检| Q
    P -->|是且阀门开放、有槽、无锁| T["领牌事务 · RUNNING / creating"]
    T --> I["预分配隔离空间后创建真实项目对话"]
    I --> B["Hook、HTTP 或标签对账按令牌绑定"]
    B --> A["RUNNING / active · 祖先链写保护"]
    A -->|首轮终止 CAS| H["HANDED_OFF · 释放槽位并记录实测范围"]
    A -->|确认销毁| X["DELETED"]
    T -->|权威确认从未创建| X
    H --> C["原对话继续或显式合入"]
    C -->|基线包含成果或显式释放| R["释放范围并唤醒复检"]
    W["按需巡检器"] -.->|唤醒候选复检| P
    H -->|通知余量| W
    R --> W
```

图中 H 之后只有用户活动和范围变化。X 是旧身份的终点，替代需求由独立 INSERT 进入 Q。普通候选删除和 Hold 见[五态表](spec.md)。Pause 只关闭领牌入口。领取成功就是发牌的线性化点，创建中的名额也计入 K。

| 维度 | v1 的问题 | v2.1 的边界 |
| --- | --- | --- |
| 调度单位 | 整段聊天反复争用名额 | 每卡一个根对话，只调度首轮 |
| 后续交互 | 用户回复依赖调度 | 停下即永久移交，追问不进队 |
| 防冲突 | 单靠文件路径易过度串行 | 先比较区间与签名，再按实测 Diff 修正 |
| 成果保管 | 对话名额和待交付成果相互牵制 | 槽位由状态决定，范围和清理保护独立释放 |

## 2. SQLite、并发与恢复协议

### 2.1 Schema v7（IQ-01、IQ-04、IQ-07、IQ-08）

沿用[账本初始化事务](../../../src/oh_bros/storage/sqlite_ledger.py#L1282)。四张新表分别管理全局资源、工作区策略、卡片和范围。时间统一为固定精度 UTC ISO 8601 字符串，区间为从 1 开始的闭区间。全局表预置单行，业务层只 UPDATE。工作区首次绑定或入队时按规范根 upsert，不覆盖已有暂停策略。

```sql
CREATE TABLE IF NOT EXISTS queue_global_config (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    max_concurrent INTEGER NOT NULL DEFAULT 1 CHECK (max_concurrent IN (1,2)),
    paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0,1)),
    cooldown_until TEXT,
    cooldown_reason TEXT NOT NULL DEFAULT '',
    watcher_pid INTEGER,
    watcher_expires_at TEXT,
    updated_at TEXT NOT NULL
);
INSERT OR IGNORE INTO queue_global_config(singleton_id, updated_at)
VALUES (1, strftime('%Y-%m-%dT%H:%M:%fZ','now'));

CREATE TABLE IF NOT EXISTS queue_workspace_policies (
    norm_project_root TEXT PRIMARY KEY NOT NULL,
    project_root TEXT NOT NULL,
    paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0,1)),
    p4_staging_client TEXT,
    last_seen_head TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS queue_items (
    item_id TEXT PRIMARY KEY NOT NULL,
    norm_project_root TEXT NOT NULL REFERENCES queue_workspace_policies(norm_project_root),
    subdir_hint TEXT NOT NULL DEFAULT '',
    prompt TEXT NOT NULL,
    sort_key INTEGER NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'queued'
        CHECK (state IN ('queued','deferred','running','handed_off','deleted')),
    defer_reason TEXT NOT NULL DEFAULT '' CHECK (defer_reason IN
        ('','manual_hold','waiting_conflict','waiting_dirty_workspace','missing_project_binding')),
    edit_lock_until TEXT,
    edit_owner TEXT,
    ignored_blockers_json TEXT NOT NULL DEFAULT '[]',
    scope_released INTEGER NOT NULL DEFAULT 0 CHECK (scope_released IN (0,1)),
    dispatch_token TEXT UNIQUE,
    dispatch_gen INTEGER NOT NULL DEFAULT 0 CHECK (dispatch_gen >= 0),
    dispatch_phase TEXT NOT NULL DEFAULT '' CHECK (dispatch_phase IN ('','creating','active')),
    dispatch_deadline TEXT,
    conversation_id TEXT UNIQUE,
    run_id TEXT REFERENCES runs(run_id),
    isolation_path TEXT,
    isolation_ref TEXT,
    base_fingerprint TEXT,
    last_verified_fp TEXT,
    last_verified_ok INTEGER NOT NULL DEFAULT 0 CHECK (last_verified_ok IN (0,1)),
    outcome TEXT CHECK (outcome IN ('review','decision','interrupted')),
    replaced_item_id TEXT UNIQUE REFERENCES queue_items(item_id),
    requeue_requested INTEGER NOT NULL DEFAULT 0 CHECK (requeue_requested IN (0,1)),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK ((state = 'deferred') = (defer_reason <> '')),
    CHECK (requeue_requested = 0 OR state = 'running'),
    CHECK ((state = 'handed_off') = (outcome IS NOT NULL)),
    CHECK (state <> 'running' OR
           (dispatch_token IS NOT NULL AND dispatch_gen > 0 AND scope_released = 0)),
    CHECK ((state = 'running' AND dispatch_phase = 'creating'
            AND dispatch_deadline IS NOT NULL AND conversation_id IS NULL)
        OR (state = 'running' AND dispatch_phase = 'active'
            AND dispatch_deadline IS NULL AND conversation_id IS NOT NULL)
        OR (state <> 'running' AND dispatch_phase = '' AND dispatch_deadline IS NULL))
);
CREATE INDEX IF NOT EXISTS idx_queue_pick ON queue_items(state, sort_key, item_id);
CREATE INDEX IF NOT EXISTS idx_queue_occupancy
    ON queue_items(norm_project_root, state, scope_released);
CREATE INDEX IF NOT EXISTS idx_queue_deadline ON queue_items(dispatch_phase, dispatch_deadline);

CREATE TABLE IF NOT EXISTS queue_item_scopes (
    item_id TEXT NOT NULL REFERENCES queue_items(item_id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    scope_kind TEXT NOT NULL CHECK (scope_kind IN
        ('symbol_span','module_header_span','public_sig_write','public_sig_read','whole_file','whole_repo')),
    relpath TEXT NOT NULL DEFAULT '',
    symbol_key TEXT NOT NULL DEFAULT '',
    start_line INTEGER,
    end_line INTEGER,
    source TEXT NOT NULL CHECK (source IN ('estimated','measured')),
    PRIMARY KEY (item_id, ordinal),
    CHECK ((start_line IS NULL AND end_line IS NULL) OR
           (start_line IS NOT NULL AND end_line IS NOT NULL AND start_line >= 1 AND end_line >= start_line))
);
CREATE INDEX IF NOT EXISTS idx_queue_scope_path ON queue_item_scopes(relpath, scope_kind);
```

**v6 → v7 存量增量**。以下为缺列时的等价 DDL。生产迁移通过 `_COLUMN_MIGRATIONS` / `_ensure_column` 逐列检查，新库同构。依赖新列的索引等补列完成再建，最后写 `schema_meta.version='7'`，同步 `SCHEMA_VERSION = 7`。保持原有票号、任务和 Run，不从临时租约猜测历史归属。任何失败连同版本一起回滚，重复启动不重置已配置值。

```sql
ALTER TABLE runs ADD COLUMN owner_conversation_id TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN origin_kind TEXT NOT NULL DEFAULT 'interactive'
    CHECK (origin_kind IN ('interactive','queue'));
ALTER TABLE runs ADD COLUMN queue_item_id TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN queue_dispatch_gen INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN logical_workspace_root TEXT NOT NULL DEFAULT '';
ALTER TABLE lease_queue ADD COLUMN priority INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_lease_queue_priority
    ON lease_queue(bucket_key, priority DESC, ticket ASC);
```

`runs` 新增五列。每卡每代 `(item_id, dispatch_gen)` 可有 **0..N 个队列 Run**，例如先 explore，再 implement，最后另建 workspace_diff 评审。`queue_items.run_id` 仅为最近关联的主 Run 指针，供界面跳转。队列 Run 集合按 `origin_kind='queue'` 和 `runs.(queue_item_id, queue_dispatch_gen)` 精确查询，指针为空也要查全。合入时另查 §5.2 的交互 Run。§4.2 区分执行根与逻辑项目根，历史行空 `logical_workspace_root` 按原规范项目根兼容。

`queue_items` 的空阶段只用于非在途记录。令牌与根 ID 可保留在终态供审计，匹配在途会话时必须限定 `state='running'`。范围阻塞集合只含同规范根的 running 与 `handed_off AND scope_released=0`。deleted 天然不在集合内，不借用全局释放来实现删除。卡片状态枚举不扩展现有 TaskState。

### 2.2 领牌、编辑锁和哨兵（IQ-01、IQ-02）

1. 按 `sort_key, item_id` 选择候选。扫描、探测、VCS 调用都在写事务外。编辑开始时对候选状态、版本、锁持有者和有效期做 CAS，锁内才可保存或续租。保存递增 revision，清除过期预估与不再适用的忽略项，重算完成前不得领牌。调序、Hold、解除 Hold 同样检查 revision。过期编辑者不能覆盖新版本。
2. 在 `BEGIN IMMEDIATE` 内复检卡片版本与顺序、工作区绑定指纹、冲突集、两层 paused、全局 cooldown、编辑锁以及全库 running 数量小于 K。重读发现结果陈旧就放弃本轮。生成密码学随机的 `dt-<16hex>`，唯一约束冲突则重铸。计算本卡独占的隔离路径及引用，写入同一条记录。

```sql
UPDATE queue_items
SET state='running', dispatch_token=:token, dispatch_gen=dispatch_gen+1,
    dispatch_phase='creating', dispatch_deadline=:now_plus_45s,
    isolation_path=:path, isolation_ref=:ref, base_fingerprint=:base,
    edit_owner=NULL, edit_lock_until=NULL, revision=revision+1, updated_at=:now
WHERE item_id=:item AND revision=:seen AND state='queued'
  AND (edit_lock_until IS NULL OR edit_lock_until<=:now);
```

3. 仅 `rowcount==1` 可提交并继续。领牌与终止共用一个短跨进程发布锁，固定顺序为发布锁、SQLite 写事务。首张领牌在提交前以临时文件原子替换发布 `data_dir/runtime/queue_running.flag`，包含至多 K 条紧凑的在途索引（规范根标识、令牌、代次、已知根会话 ID）。失败回滚，不发 HTTP。绑定变更在同一锁内发布，最后一张出队提交后才删哨兵，其他情况只替换剩余集合。不得在锁内等待网络或运行测试。
4. 文件系统与 SQLite 无共同事务。稳态哨兵存在当且仅当有 running，崩溃只容许保守残留。发布期间读者遇到匹配或不完整索引先同步再确认，不能按未命中放行疑似首轮。回滚、重启、巡检接管均从已提交行重建，清除多余条目。首轮调用必须晚于哨兵发布和事务提交，避免“已创建但保护尚未生效”。无哨兵的普通写不读账本。

### 2.3 创建、零窗口绑定与崩溃对账（IQ-01）

领取者预分配第 5 节的持久空间，核对基线、窗口和本代所有权，再发唯一一次 `CreateConversation`。网络请求不持 SQLite 锁，不使用透明重试。projectId 指向真实项目，标题为 `[首轮运行中] <短标题>`。首轮输入采用以下形式，用户需求始终放在受控信封之后。

```text
tags = ["oh-bros-dispatch", "item:<item_id>", "dt:<dispatch_token>"]
prompt =
[oh-bros-dispatch item_id=<item_id> dispatch_token=<dispatch_token> dispatch_gen=<gen>]
project_root=<real_root> isolation_path=<path> isolation_ref=<branch_or_manifest>
开发和验证均在上述隔离空间，建单工具的 project_root 必须传 isolation_path。禁止改主目录。后续继续修改时默认沿用此处。
<用户需求>
```

三枚固定标签用于定位，代次由唯一令牌关联的账本行和首行信封交叉验证。首行必须可从宿主事件或可信根会话上下文恢复。不可从任意用户正文、历史引用或子 Agent 自报身份建立绑定。若宿主无法在首个可写工具前提供可靠身份或覆盖写工具，禁用该窗口派发，报告能力缺口。

```mermaid
sequenceDiagram
    participant D as 发牌器
    participant L as 账本与哨兵
    participant A as Antigravity
    participant H as 根或子会话 Hook
    D->>L: 领取 creating 并发布保护
    D->>D: 建立隔离空间
    D->>A: CreateConversation 带标签和信封
    A->>H: 最早事件可直接是 PreToolUse
    H->>L: 校验 token 和 gen，CAS 绑定根 ID
    L-->>H: active 与隔离边界
    H-->>A: 先执行写保护再返回决定
    A-->>D: HTTP 返回根 ID
    D->>L: 同一 CAS，已绑定同一根则幂等
```

SessionStart、PreInvocation、PreToolUse、Stop 四个入口在普通早退前都可绑定。HTTP 回包、Hook、巡检共用下式，`:root` 只取经宿主确认的根 ID。若首个事件来自子代，先解析根，不能把子 ID 存为主对话。

```sql
UPDATE queue_items
SET conversation_id=:root, dispatch_phase='active', dispatch_deadline=NULL,
    revision=revision+1, updated_at=:now
WHERE item_id=:item AND state='running' AND dispatch_gen=:gen
  AND dispatch_token=:token AND dispatch_phase='creating'
  AND conversation_id IS NULL AND norm_project_root=:project;
```

CAS 命中时在**同一写事务**回填 creating 期间已建的全部队列 Run，后建的 Run 直接读取已绑定根（§4.2）。首次绑定即按 §4.1 激活隔离会话跟踪，非 Hook 先绑定时最迟由首个 Hook 在处理事件前完成。

```sql
UPDATE runs SET owner_conversation_id=:root
WHERE origin_kind='queue' AND queue_item_id=:item AND queue_dispatch_gen=:gen
  AND owner_conversation_id='';
```

卡片 CAS 零行时重读。同代同根 active 是成功重放；终态或过时代次丢弃迟到回包；身份冲突不覆盖，阻止可疑写并触发对账。Stop 先到时可在绑定后立即走终止流程，迟到 HTTP 不得重新激活。

**45 秒到期仅触发核对**。接管者先确保旧发送者不能在检查后补发（同代发送互斥，发送前重读所有权，失去租约即退出）。按目标项目分页 `ListConversations`，要求匹配完整标签、令牌与本代。唯一命中即补绑。若预分配明确失败且未发送，或宿主已确认创建结束且完整查询证明未创建，事务性关闭失败代、恢复一个新 ID 的 queued 候选，原顺序不变，释放槽位并清理空目录。不得对已发出的请求仅凭一次空列表判失败。

宿主不可达、分页不全、重复命中、请求仍可能落地均属结果未知。保留 creating 和保护，设置 `cooldown_until`、`cooldown_reason`，延迟再查并暴露诊断，绝不重发。单项目失去窗口按第 3 节单独处理。巡检器过期接管后继续对账，宿主恢复且给出确定结果即可收敛。宿主持续不可用时无法同时保证限时回收和不重复执行，安全优先。

### 2.4 终止与销毁竞争（IQ-03、IQ-05）

[当前 handle_stop](../../../src/oh_bros/hooks_cmd.py#L5332) 将子会话、未空闲和异常合并早退，还可能在后续返回 continue。改为先绑定，再区分“本次 Hook 放行”和“根首轮真正停止”。所有正常返回路径汇合到同一个结束判定。

| 判定顺序 | 处理 |
| --- | --- |
| 身份不匹配、`_is_trusted_subagent` 为真或 `conversationId != 根 ID` | 不移交，子代继承本卡写保护、检查根和查询范围 |
| `fullyIdle is False` 或 `continuationActive is True` | 不移交，清空连续空闲计数 |
| 已登记销毁重排意图 | 由销毁流程处理，避免把预期删除当作手动删除 |
| `terminationReason in {"USER_CANCELED", "ERROR"}` | 在原异常早退之前按中断执行出队 CAS |
| 正常根 Stop | 以本卡 `isolation_path` 和本代全部队列 Run 运行原提醒、验证和盲审逻辑（§4.2）。最终 `continue` 或 `block` 保留槽位和保护，只有最终 `allow` 才出队 |

首轮 [handle_stop 的工作区选择](../../../src/oh_bros/hooks_cmd.py#L5402) 在普通聊天早退和查询 prepared 前复用 §4.1 已激活的 `effective_workspace_root`。Phase 2 的 [`_discover_dirty_core_files_compat`](../../../src/oh_bros/hooks_cmd.py#L5462) 和 [`_count_git_changed_lines`](../../../src/oh_bros/hooks_cmd.py#L5524) 均以 `isolation_path` 为根。已有脏文件基线、直接编辑记录、repo top、Diff 和评审工作区也只取该隔离空间。前台在 `<real_root>` 改动多个文件不触发队列门禁，隔离内直接编辑仍按原文件数和行数规则验证、盲审。

**漏事件兜底**。巡检器只为 `dispatch_phase == 'active'` 的在途行调用 `GetConversation` 做停止判断。按 (item_id, dispatch_gen, conversation_id) 跨两个独立轮询周期连续观察到 `RUN_STATE_IDLE` 才补做正常判定。忙、网络错误、代次变化、接管、继续执行均清零。存在未完成的 continue/block 或新活动时不得用瞬时空闲绕过门禁，须等后续回合确实结束。权威 `NotFound` 表示用户在 IDE 删除对话，立即按 `[已中断]`、`scope_released=1` 移交，不等待第二次。鉴权失败、窗口失效、超时不属于 NotFound。

**关联 Run 集合**。首轮 `handle_stop` 和巡检分类器取 §2.1 的全部队列 Run（`origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen`）。显式合入再并入移交后在本卡隔离根创建的全部交互 Run（§5.2）。均不得以主 Run 指针或最后一个成功的 Run 代替集合。

**先物化，再测量**。[accept](../../../src/oh_bros/task_ops.py#L3609) 只集成到 Run 的 `integration_worktree` / `integration_branch`，[初始状态](../../../src/oh_bros/storage/sqlite_ledger.py#L450)为 `applied_state='unapplied'`。独立 `workspace_diff` 前先按 §4.1 显式 apply。打包与实时指纹计算均比较卡片初始基线和当前隔离树，不能因 [Git 推进 HEAD](../../../src/oh_bros/workspace/integrator.py#L6110) 或 P4 评审 Run 缺少 `baseline_snapshot` 漏掉物化改动。

正常根 `handle_stop` 最终 `allow` 或巡检连续两次 `RUN_STATE_IDLE` 后，出队处理器在隔离根落盘锁内复核在途代次、无销毁意图和 §4.1 归属。仅当本卡本代有集成写任务的 Run 中唯一未物化者是最新写 Run、其 `applied_state='unapplied'` 且前序有集成写任务的 Run 均为 `applied`，才考虑自动物化。该 Run 须无待决策项、任务均命中下述白名单、检查及同 Run 的 `review_target="integration"` 盲审均通过且隔离根无未提交冲突改动，方按同一无 override 发布门禁将 `integration_worktree` 物化到 `isolation_path`。核实落盘后记 `applied_state='applied'`，重入跳过已物化项。冲突、门禁失败或物化未确认时保留成果与占用，禁止以旧树判待审核或合入。中断不自动物化。

**唯一分类器**。Hook 和巡检此时才从 `isolation_path` 读取最终内容指纹 `FP_final`、相对 `base_fingerprint` 的实测 Diff 行区间及对应证明，按下表取首项。P4 快照按 §4.1 的 `base_manifest.json` 基线测量，扫描失败不得认定为空改动或放行。事务内复核代次、Run 集合和结果版本，变化则重判。

| 条件 | outcome | 标题与处理 |
| --- | --- | --- |
| ERROR、USER_CANCELED、NotFound | interrupted | `[已中断]`。仅确知空改动或 NotFound 才随移交释放范围 |
| 非空实测改动、无待决策项且通过下述两层判定 | review | `[待审核]`，保留占用 |
| 其他正常停止，含未调用 oh_bros_prepare 就提问、分析、证明过期或需要拍板 | decision | `[待决策]`，`starred: true` |

**第一层，逐 Run 结清**。每个关联 Run 都须 `pending_decision_count == 0` 且每个任务命中下列 [TaskState 白名单](../../../src/oh_bros/contracts.py#L189)。任一不符即阻止 `[待审核]` 和 `oh-bros queue merge`，包括[排队等槽](../../../src/oh_bros/storage/sqlite_ledger.py#L2712)的 `queued`、`failed` 和未接受的写任务 `succeeded`。

自动物化后（含跳过时）逐一核对：凡有 `tasks.integrated=1` 的写任务，其 Run 必须满足 `runs.applied_state='applied'`，仅豁免显式回滚废弃且不再作为交付依据的 `rolled_back`。任一仍为 `unapplied`、`branch_ready`、`patch_exported`、`applying` 或 `rolling_back` 均未结清，阻止 `[待审核]` 和 `oh-bros queue merge`。

| 任务 | 允许的结清状态 |
| --- | --- |
| `access='write'` | `state IN ('accepted', 'cancelled', 'superseded')` |
| `access='read_only'` | `state IN ('findings_logged', 'accepted', 'cancelled', 'superseded')`，或 `state='succeeded'` 且（`role != 'verify_review'` 或[权威结果](../../../src/oh_bros/hooks_cmd.py#L5269) `observed.review_verdict == 'pass'`） |

**第二层，最终隔离树聚合证明**。非空改动的两项证明可分属不同 Run，均须覆盖同一 `FP_final`。已结清的中间 Run 无需重验最终树。

| 证明 | 可接受的通过记录 |
| --- | --- |
| 检查验证 | 停在 `FP_final` 的最新已物化写 Run 的 [`integration_verifications`](../../../src/oh_bros/storage/sqlite_ledger.py#L306) 通过，或本卡 `queue_items.last_verified_ok=1 AND last_verified_fp=FP_final`（§6.1） |
| 独立跨家族盲审 | 该写 Run 的 `review_target="integration"` 通过且按 §4.1 基线连续性校验得到 `FP_reviewed = FP_final`，或独立评审 Run 的 `review_target="workspace_diff"` 通过并覆盖 `O -> FP_final`。§5.2 合入按同一规则复核 |

**仅免增量盲审**。首轮全程零 Run 或移交后第 2+ 轮微调，须从最近通过盲审的隔离版本（无则从 `base_fingerprint` 对应基线）累计全部未盲审改动，符合[低风险单文件 `<=50` 行快速路径](../../../README.md#L46)（显式 `/bros-bugfix` 等例外除外）。换轮、重验不能重置基线。仍须逐 Run 结清、最终检查通过且前序应有盲审齐全。

在 [Hook 会话记录](../../../src/oh_bros/hooks_cmd.py#L454) 中按卡、代次、编辑轮次及树指纹保留 Stop 放行原因，合入时复核各未盲审轮次。[`_stop_cap_unblock_message`](../../../src/oh_bros/hooks_cmd.py#L5616) 强制放行、[`_is_confirmed_external_offline`](../../../src/oh_bros/hooks_cmd.py#L5538) 离线降级或漏 Stop 巡检均不授予豁免。零 Run 超限、缺正常放行依据或未通过 `queue verify`，正常移交一律标星待决策。读取失败不得视作零 Run、空改动或证明通过。

终止写事务用下列位置参数，最后两项为捕获的 item_id、dispatch_gen。

```sql
UPDATE queue_items
SET state='handed_off', dispatch_phase='', dispatch_deadline=NULL,
    outcome=?, scope_released=?, revision=revision+1, updated_at=?
WHERE item_id=? AND state='running' AND dispatch_gen=?
  AND dispatch_phase='active' AND requeue_requested=0;
```

只有 `rowcount==1` 的胜者在同事务替换范围，提交后更新 `queue_running.flag`、唤醒选牌，并对仍存在的对话单次调用 `UpdateConversation`，替换运行前缀。已删除时仅保留本地标签。标题 RPC 失败记录诊断，不回滚、不盲重试。本地恰好一次出队不等于跨系统恰好一次送达。其他竞争者不做副作用。

**Delete & Re-queue**。宿主没有可保留对话且只取消在途回合的 Cancel RPC。原生停止走上表。面板或 `oh-bros queue requeue <item_id>` 明示销毁范围后执行以下协议。

1. 若仍 creating，先对账绑定，确认无对话走创建失败恢复。对 active 按代次与 revision 登记 `requeue_requested=1`，禁止该代继续创建子任务。此位只用于串行化，仍属 RUNNING，防护保持。若自然移交先胜，拒绝销毁已移交对话。
2. 按旧 `(item_id, dispatch_gen)` 枚举全部队列 Run，逐一取消未完成子任务并复查全部已停止，再调用 `ConversationService/DeleteConversation`，随后用同项目 `GetConversation` 确认 NotFound。请求成功回包本身不解锁。不可达或失败保留 RUNNING，不删树、不建副本。巡检接管时恢复意图并先查结果，明确未删除且操作终止可撤销意图并重查正常停止。并发 Stop 不得绕过该意图。
3. 统一替代事务使用 `BEGIN IMMEDIATE`，按旧 ID、running、原代次及分支前提 CAS。销毁要求 active、该意图及销毁证明；创建失败恢复要求 creating、无绑定和未创建证明。唯一胜者把旧行置 deleted，`dispatch_gen=dispatch_gen+1`，清空阶段、期限和意图。同事务 INSERT 新 ID，`replaced_item_id` 唯一指向旧行。只复制需求、项目、子目录提示和顺序，重建预估，清空令牌、代次、Run、会话、隔离与忽略项。用户重排设置 `edit_owner` 和 `edit_lock_until`，自动恢复无需编辑锁，宿主故障按冷却策略重试。任一步失败整笔回滚。
4. 提交后同步哨兵、回收经所有权校验的旧工作树或快照并唤醒。重复请求返回已建副本，迟到 Stop 或 HTTP 不能跨代。清理失败只重试清理，不重建新卡。

## 3. 工作区、范围与调度

### 3.1 真实项目与多窗口桥接（IQ-08）

入队、Hook、预扫描、合入和桥接使用同一个规范化函数。解析绝对真实路径、符号链接和平台大小写规则，Git 用 `git rev-parse --show-toplevel`，Perforce 用当前映射的 `client_root`，对顶层再规范化得到 `norm_project_root`。原始子目录只保存相对 `subdir_hint`。已登记的隔离路径通过本卡映射回真实根，不能形成新的调度域。不能证实归属时拒绝猜测。快路径复用已核实的根映射，禁止每次工具调用启动 VCS 子进程。

宿主按窗口拉起的轻量 `SessionStart`、`PreInvocation`、`Stop` Hook 凭宿主注入的窗口环境调用 `queue/ag_bridge.py` 刷新 `data_dir/runtime/ag_bridge.json`。多标签共享的无状态 stdio MCP 仅在显式检测到有效宿主桥接环境变量并核验窗口归属时辅助刷新。不得假定每次工具调用都带有独立的窗口凭据或会话身份。文件结构如下。

```json
{
  "<norm_project_root>": {
    "project_id": "<project>",
    "ls_address": "<local endpoint>",
    "csrf_token": "<redacted>",
    "pid": 1234,
    "updated_at": "<UTC>"
  }
}
```

对文件加短锁，读改写本根条目并原子替换，保留其他根。只允许当前用户读取，不从需求正文接受地址或凭据。按根核验窗口进程存活、项目身份、更新时间与端点归属。同根多窗使用该根最近验证过的活动绑定，旧窗口退出不得误删新绑定。缺失、关闭或过期只令该根候选进入 `DEFERRED (missing_project_binding)`，提示用户打开对应项目，重新注册即唤醒。不能借用另一窗口，不设置全局冷却，不让在途身份失效。将 `"ag_bridge.json"` 加入 [storage/artifacts.py 的 _SENSITIVE_NAMES](../../../src/oh_bros/storage/artifacts.py#L65)，禁止制品读取、快照投影和日志打印凭据。

### 3.2 预扫描、实测和冲突判定（IQ-08）

`queue/prescan.py` 只服务显式入队和重评。用独立的已跟踪文件枚举器，Git 读索引，P4 读映射内已同步清单，包含 `tests/`，不沿用会跳过测试目录的发现逻辑。稳定排序，最多解析 5000 个，额外探测是否还有下一项，显式输出 `walk_truncated: bool`、基线指纹、范围及无法解析原因。刚好 5000 个且已穷尽不算截断。探针只读，不能用模型的猜测证明无依赖。

| scope_kind | 比较规则 |
| --- | --- |
| symbol_span | 同一文件的函数、方法或局部代码块，写区间相交则冲突 |
| module_header_span | 顶层导入、常量、类头各自单独记区间，与对应文件任一重叠写冲突 |
| public_sig_write / public_sig_read | 以限定符号键跨文件比较，写写和写读冲突，读读可并行 |
| whole_file | 与该文件任意潜在写冲突，未知访问视为潜在写 |
| whole_repo | 与同根其他工作范围冲突 |

若 `walk_truncated=True` 且命中 `public_sig_write`，调用方可能在扫描之外，升级 `whole_repo`。探针后仍 `unknown`，能证明只影响某一文件就用 `whole_file`，否则用 `whole_repo`。枚举失败、无法解析的跨文件变更同样保守处理。对 `public_sig_read` 不能仅因文件不同忽略其签名依赖。

`queue/conflict.py` 先按规范根分组，将候选与在途和已移交未释放的范围逐一比较。对同一基线的两个独立函数，如 20–39 行与 80–93 行，无签名耦合即可并行。插入按锚点计，删除按旧区间计。跨基线先映射到共同坐标，不可映射时扩大范围。重命名覆盖新旧路径，二进制按整文件处理。

转 HANDED_OFF 时读取从记录的基线到 `isolation_path` 当前内容的真实 Diff，含已提交、暂存、未暂存、增加和删除。以实测 hunk 行区间替换估计行，重算头部与签名影响，保留必要的跨文件依赖。无法测量时保持保守覆盖，真实空 Diff 不伪造代码行。结果和状态同事务发布。范围变化立即重评候选，已发出的首轮仍隔离运行，交付时重查。移交后再编辑的未释放成果在下一次选牌与合入前刷新 Diff 和证明，不能沿用过时判断。

### 3.3 两种解锁与运行条件（IQ-07）

设 A 阻塞 B 和 C。自动复查先验证 A 的当前成果与交付证据同指纹。Git 可用 `git merge-base --is-ancestor <tip> HEAD`，或 `git cherry` / patch-id 证明全部有效补丁等价，不能仅凭原基线是祖先或其中一个提交相同就释放。P4 要求所涉文件内容、增加和删除均匹配。未提交的隔离修改也必须覆盖。证据不足继续等待。

| 事件 | 唯一允许的影响 |
| --- | --- |
| queue merge 完成、主基线已包含 A、A 空改动中断、用户对 A 选择“标记已合入/释放占用” | 设置 `A.scope_released=1`，重新计算所有相关候选 |
| 手动删除对话返回权威 NotFound | 按 IQ-03 特例在中断移交时释放，不宣称已合入 |
| 用户对 B 选择 Unlock A | CAS 更新 `B.ignored_blockers_json`，去重加入 `A.item_id`，只重评 B。A 不变，C 仍等 |

忽略集合仅作用于冲突边，不能跳过编辑锁、暂停、绑定、脏基线或实际合入冲突。多个阻塞逐个处理。Hold 显式解除才可重新检查，其他原因按缺绑定、脏工作区、冲突顺序显示，原因消失后复检，不能直接领牌。脏工作区指未能建立可靠且隔离的基线，不能清理用户修改来换取可发状态。

### 3.4 按需巡检与暂停（IQ-07）

用全局行的 `watcher_pid`、`watcher_expires_at` 在短事务内竞争单实例 `_watch`。接管校验进程存活与租约，续租和释放均比对持有者与原到期值。失主不得继续发 HTTP。启动时修复哨兵、对账 creating 和销毁意图。循环先处理在途，再重评变化的工作区，最后按剩余容量选牌。Paused 只挡新领取，Resume 重取当前基线，不修改任何在途行。全局或工作区任一个暂停均生效。

- running > 0 时按轮询周期检查 active，并考虑创建期限。存在未来 `cooldown_until` 或 `edit_lock_until` 时，即使没有在途也要存活，按最近到期时间精确唤醒。等待可被编辑、恢复、入队或移交打断。续租必须覆盖睡眠，必要时分段续租，不作忙轮询。
- **仅当** running == 0、无可发 queued 且无待到期定时器持续 30 秒才退出。退出事务再查条件，避免与新入队丢失唤醒。全局冷却只用于共享宿主故障，窗口缺失只影响本根。
- SessionStart、Stop、`oh-bros queue *`、`oh_bros_queue`、`oh_bros_ui_queue_snapshot` 轮询入口均做 <5ms 指纹快检。只看有缓发牌的根，复用缓存的 HEAD/ref、索引、工作区变更标志、P4 `#have` 摘要及新鲜度。发现变化、缓存过期或证据不充分时异步拉起巡检器复核；不在快检中跑全量 status、遍历目录或访问 P4 网络。新指纹验证完成才更新 `last_seen_head`。未设文件监听时未暂存修改和外部 P4 变化可能需下次入口触发过期复查。此机制不承诺无入口时实时感知。

## 4. 宿主 Hook 与前后台共存

### 4.1 首轮写保护（IQ-01、IQ-02）

[setup_cmd.py](../../../src/oh_bros/setup_cmd.py#L865) 当前仅给 run_command 和 invoke_subagent 注册 PreToolUse。[handle_pre_tool](../../../src/oh_bros/hooks_cmd.py#L3312) 中非 Shell 的 `cmd is None` 默认返回 `{"decision": "ask"}`。只扩大 matcher 会让普通编辑也弹窗。必须同波修改注册和处理顺序。

1. PreToolUse matcher 取 `WRITE_TOOL_NAMES`、`_SHELL_EXEC_TOOL_NAMES`、`invoke_subagent`、`oh_bros_prepare`、`oh_bros_prepare_dag`、`oh_bros_decide` 并集。后三项在普通聊天中零触发，`handle_pre_tool` 按真实工具名在 [`cmd is None` 默认 ask](../../../src/oh_bros/hooks_cmd.py#L3327) 前专设分支，不按参数中的 command 改判 Shell。PostToolUse 保留读写跟踪并增补 §4.2 的归属回填。
   - 调用方命中 RUNNING 的 `(item_id, dispatch_gen)` 时，两个 `prepare` 入口即使 `run_id` 全新也强制 `norm(args.project_root) == norm(isolation_path)`，缺参、`<real_root>` 或他处一律在落库前 `deny`。若 `run_id` 已存在或调用 `oh_bros_decide`，目标必须是本卡本代隔离根的队列 Run。三者均须 `requeue_requested=0`，拒绝未授权的 `override_reason`。
   - 前台及 HANDED_OFF 的 `:root` 即使无哨兵也按 §4.2 核对已有 Run 的归属及移交续用条件，已绑定其他宿主根或不符合条件即 `deny`。上述三工具校验通过一律显式返回 `{"decision": "allow"}`，含普通 `/bros-*` 新建 Run。
2. 对非 Shell 的 `WRITE_TOOL_NAMES` 在默认分支之前查哨兵。若无哨兵，立即返回 `{"decision": "allow"}`。若有哨兵，比较 `(conversationId, parentConversationId, rootConversationId)`、可信首轮信封和会话缓存。确认未命中任何 running 同样立即 allow。两条普通路径均零 SQLite 打开、无模型发现、无 VCS 进程，目标 <1ms。无关 Shell 仍走既有策略，不把所有非 Shell 或所有命令一概放行。
3. 从可信宿主派生事件建立跨 Hook 的 `child -> root` 缓存（含项目和代次），首次见到子会话也沿 parent 链回溯，去环并校验 root。原生 `invoke_subagent` 及孙代继承同一围栏，原有任务凭证和授权检查继续生效。创建中先按 §2.3 绑定再裁决首个工具。已知队列身份却无法解析祖先、索引损坏或边界不清时拒绝可疑写并触发修复。移交后旧缓存不能单独触发限制。
4. [\_is_worker_hook](../../../src/oh_bros/hooks_cmd.py#L2462) 会检查深度、进程 cwd 和 payload 路径。真实项目绑定和队列专用目录避开 `<project_root>/.oh-bros-wt/`。已识别的队列根及原生子代在 worker 早退之前执行队列边界，不能靠传入某个 cwd 绕过。普通受管 worker 沿用原递归保护。

| 首轮入口 | 允许条件 | 必须拒绝 |
| --- | --- | --- |
| write_file、edit_file、write_to_file、replace_file_content、multi_replace_file_content | 所有写目标均在本卡 isolation_path 内 | 主目录、其他卡、未解析路径、链接跳出、批量参数混入越界项 |
| run_command、bash、shell、exec_command | 只读探测、隔离内开发验证、本卡授权的独立 `oh-bros exec <task_id>` 或 `oh-bros queue verify <item_id>` | 脚本、重定向或拼接命令越界写入，`git push`、主目录 `git merge` / `git checkout` |
| Shell 独立执行 [`oh-bros apply <run_id> --mode apply`](../../../src/oh_bros/cli.py#L847) | PreToolUse 查目标 Run，须 `origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen AND norm_project_root=norm(isolation_path) AND norm(isolation_path)<>norm(<real_root>)`，经[检查与盲审发布门禁](../../../src/oh_bros/workspace/integrator.py#L6698)仅写本卡隔离根 | 指向 `<real_root>`、他卡、旧代、归属不明、拼接或附加参数（含 `--override-reason`、`--mark-applied`） |
| P4 命令 | 只读探测或获准的独立隔离操作 | 主 P4 Client 的 `p4 edit`、`add`、`delete`、`integrate`、`submit`、`unshelve` |

**首轮统一 Hook 上下文解析器**。`hooks_cmd.py` 各入口在上述身份识别后、普通会话早退前复用同一解析结果。根或子孙会话命中 RUNNING 的 `(item_id, dispatch_gen)` 时，写保护禁区固定为真实 `projectId` 对应的 `<real_root>`，任务与变更的 `effective_workspace_root = isolation_path`。不得再以宿主 `workspaceRoot` 或 `_workspace_root(payload)` 覆盖执行根。

**绑定即显式激活**。§2.3 首次绑定或首个 Hook 在处理任何编辑前，以 `workspace_root = isolation_path`、`explicit_oh_bros = True` 和干净隔离基线的 `preexisting_dirty = {}` 初始化会话，标记基线已采集。子孙继承同一上下文。该代首轮内保持激活，重放或迟到的 SessionStart 不得重置跟踪或重新采集已编辑的树。信封无需匹配 [`_EXPLICIT_COMMAND_RE`](../../../src/oh_bros/hooks_cmd.py#L55)，移交后恢复前台规则。

| 入口 | 统一执行根的用法 |
| --- | --- |
| PreToolUse 的 [`_live_ledger_task_workspace`](../../../src/oh_bros/hooks_cmd.py#L3367) 和 [`_handle_invoke_subagent`](../../../src/oh_bros/hooks_cmd.py#L3097) | 对 exec 及托管原生子 Agent 逐任务核实存活、隔离根和 §4.2 本卡本代队列归属。主目录、他卡、旧代或无法核实的任务直接拒绝，不为其激活或取租约，不透传 allow |
| [`_activate_explicit_session`](../../../src/oh_bros/hooks_cmd.py#L1881) 和 [`_auto_lease_run`](../../../src/oh_bros/hooks_cmd.py#L3294) | 初校与重检均以规范化隔离根比对会话、任务和 Run，允许本卡合法激活、取租和续租 |
| [`_active_native_review_tasks`](../../../src/oh_bros/hooks_cmd.py#L3553) 和 [`_record_native_review_read`](../../../src/oh_bros/hooks_cmd.py#L3597) | 在本卡本代按隔离根匹配评审任务，以该根解析相对读路径并写入 `host_read_files.jsonl`，保留任务凭证校验 |
| [`_edit_context`](../../../src/oh_bros/hooks_cmd.py#L2331) 和 [`handle_post_tool`](../../../src/oh_bros/hooks_cmd.py#L3674) | 隔离内直接编辑按真实路径跟踪，工作区和文件指纹均归隔离根，绝不记入 `preexisting_dirty` 豁免 |
| [`handle_pre_invocation`](../../../src/oh_bros/hooks_cmd.py#L4255) 和 [`handle_stop`](../../../src/oh_bros/hooks_cmd.py#L5348) | 用同一隔离根加载会话、查询任务与盲审，按 §2.4 运行 Stop 门禁 |

**Wave 2 P4 快照扫描**。在 `hooks_cmd.py` 扩展 [`_root_supports_dirty_scan`](../../../src/oh_bros/hooks_cmd.py#L4844)、[`_discover_dirty_core_files_compat`](../../../src/oh_bros/hooks_cmd.py#L5138) 和 [`_count_git_changed_lines`](../../../src/oh_bros/hooks_cmd.py#L4626)，按卡片登记的快照根选择 `base_manifest.json` 后端，无需 `.git` 或 P4 Client。对照清单路径、基线哈希和原文副本，精确枚举新增、修改、删除的核心文件并累加新增与删除行数。清单或基线副本缺失、损坏即失败关闭，禁止以空列表或 0 行放行。

**Wave 2 隔离根盲审**。`quality/blind_review.py` 的 [`build_blind_review_pack(target="workspace_diff")`](../../../src/oh_bros/quality/blind_review.py#L3763) 与 [`compute_live_workspace_diff_sha256`](../../../src/oh_bros/quality/blind_review.py#L1524) 在常规仓库探测前共查 `norm(project_root) = norm(isolation_path) AND state IN ('running','handed_off') AND scope_released=0`。命中时按同一初始基线和评审范围生成 Diff，计算一致、确定且非空的 `diff_sha256`。

- Git 调用 `_workspace_diff_git` 时以 `queue_items.base_fingerprint` 替换 `"HEAD"` 作为唯一的 `base_ref`，覆盖已提交、已暂存、未暂存及未跟踪新增文件。[单基线 `len(refs) == 1`](../../../src/oh_bros/quality/blind_review.py#L1604) 也须校验 `git diff` 返回码，非零即失败关闭，禁止将损坏的基线视为空 Diff。
- P4 复用上述 `base_manifest.json` 和留存原文副本生成真实 unified diff hunk。清单或副本缺失、损坏即失败关闭，不回退到[全目录清单](../../../src/oh_bros/quality/blind_review.py#L2203)。

**已物化 Run 指纹归属**。从卡片初始基线 `O`（Git `base_fingerprint`、P4 `base_manifest.json`）逐个核对关联写 Run。仅当 `R_k` 已物化（`applied_state='applied'`）、同 Run 的 [`review_target="integration"` 盲审通过](../../../src/oh_bros/quality/blind_review.py#L3740)，且建单基线（Git `R_k.base_commit`、P4 `R_k/baseline_snapshot` 或据 [`rollback_manifest.json` 的 ops](../../../src/oh_bros/workspace/integrator.py#L6393) 还原的物化前基线）等于 `O` 或前一有效 `FP_reviewed`，才将经核实的物化结果树指纹晋升为新 `FP_reviewed`。唯一例外是基线差值已计入 §2.4 累计单文件 `<=50` 行快速路径且有正常 Stop 放行依据，晋升不重置未审额度。须核对全树变更路径、增删改状态和内容哈希，建单前超额未审直改（含本地提交）或连续性无法核实时，必须以覆盖 `O -> FP_final` 的 `review_target="workspace_diff"` 盲审补齐。

[`handle_stop` Phase 2 推进编辑时间前](../../../src/oh_bros/hooks_cmd.py#L5489) 按 §4.2 关联集合复核上述连续性。Git 与 P4 均以最新有效 `FP_reviewed` 为已审基线，逐路径抵扣存在状态和内容哈希一致的文件，同步 `seen_dirty_fingerprints`，从 `dirty_core_files` 及[合并后的待审集合](../../../src/oh_bros/hooks_cmd.py#L5499)排除，仅统计相对该基线的增删改及行数。首轮或跨轮 apply 后若扫描成功且无偏离，该根 `dirty_core_files` 为空、`needs_review = False`，无需由 [`_has_fresh_passing_external_review`](../../../src/oh_bros/hooks_cmd.py#L5252) 将旧盲审时间与本轮 `turn_started_at` 比较。仅新偏离推进 `effective_last_edit_at`，须对新 `FP_final` 盲审或按 §2.4 快速路径重验。

检查实际工作目录、路径实参、环境覆盖、Git 目标仓库和 P4 Client。相对路径按执行目录解析，对尚不存在的目标校验最近存在父目录真实路径，按路径组件判断包含关系。禁止仅以字符串前缀或命令子串判安全。任意脚本即使从隔离目录启动也可能写外部，只能在可强制限制写入范围的执行环境内放行。不可证明安全就拒绝，不能转为无人应答的 ask。首轮也不得通过队列写接口自行合入或解除保护。

### 4.2 Run 归属与租约（IQ-04）

[服务端使用 stdio](../../../src/oh_bros/mcp_server.py#L4211)。同一窗口多标签共享该无状态入口，[oh_bros_prepare](../../../src/oh_bros/mcp_server.py#L1264) 和 [oh_bros_prepare_dag](../../../src/oh_bros/mcp_server.py#L1772) 的普通 `@mcp.tool()` 调用默认没有可信的逐标签 `conversationId`。模型参数、进程环境和可易主的 run_leases 都不能证明会话归属。

**执行根与逻辑根分开传递**。首轮两个建单工具及 [workspace_diff 提前建 Run](../../../src/oh_bros/mcp_server.py#L1540) 均传 `project_root = isolation_path`。S 层 `storage/sqlite_ledger.py` 的 [`prepare_task`](../../../src/oh_bros/storage/sqlite_ledger.py#L2033) 和 [`ensure_run`](../../../src/oh_bros/storage/sqlite_ledger.py#L1657) 均新增可选参数 `logical_workspace_root: str | None = None`。上层在事务外按 §3.1 规范化后注入（§6.2）。S 层不导入 W 层（包括函数内延迟导入），不启动 VCS 子进程。

两入口在各自建单写事务内先按 `normalize_project_root(project_root)` 匹配同库 `queue_items.isolation_path`，路径按相同规则规范化存取，匹配前不得折回真实项目根。按以下优先级写入 `runs.logical_workspace_root`。

1. 命中 `state='running'`（含 creating）或 `state='handed_off' AND scope_released=0` 的隔离路径，直接取该卡 `queue_item.norm_project_root`。两者都保留隔离执行根，共享真实项目的 writer_cap 和看板归集。
2. 未命中时优先使用上层传入的已规范化 `logical_workspace_root`，未传时（如纯存储层单测）回退 `normalize_project_root(project_root)`。

**仅命中 RUNNING** 时原子写入以下队列映射，无需 MCP 传输头。

| runs 字段 | 本卡值与用途 |
| --- | --- |
| `project_root`、`norm_project_root` | 保持为 `isolation_path` 及其规范值，worker worktree、测试、集成和盲审都针对隔离目录 |
| `origin_kind`、`queue_item_id`、`queue_dispatch_gen` | 分别为 `'queue'`、`item_id`、`dispatch_gen`。同事务刷新主 Run 跳转指针，不覆盖此前的 Run 关联 |
| `logical_workspace_root` | `queue_item.norm_project_root`，供同项目 [writer_cap](../../../src/oh_bros/storage/sqlite_ledger.py#L2422) 和看板聚合，避免各隔离目录独占一份配额 |
| `owner_conversation_id` | `COALESCE(queue_item.conversation_id, '')`，creating 时由 §2.3 根绑定 CAS 同事务补齐本代所有 Run |

§4.1 的 PreToolUse 专用分支先按调用方校验首轮建单根（含新 Run），已有 Run 和 `oh_bros_decide` 按下文“按调用方分流”表核对执行根、来源、卡片代次和已知归属，符合才显式 `allow`。重试不得抢占或改写历史。销毁意图生效后禁止本代新建 Run 或任务。

**移交后续用**。仅在 `state='handed_off' AND scope_released=0` 时，原对话 `:root` 可用 `oh_bros_prepare(run_id=R1, project_root=isolation_path, ...)` 续用既有队列 Run。追加前核实宿主根身份（标准 stdio 由宿主 PreToolUse 核实），并核对 R1 的 `origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen AND norm_project_root=norm(isolation_path) AND owner_conversation_id=:root`。可向未物化的 R1 追加修复或 `review_target="integration"` 任务，保持来源、卡代和 owner 不变。通过[同 Run 检查与盲审](../../../src/oh_bros/workspace/integrator.py#L5979)后，用 `oh-bros apply <R1> --mode apply` 无 override 物化到 `isolation_path`。

**前台两阶段绑定**。未命中在途卡时仅对新建 Run 写 `origin_kind='interactive'`，包括移交后在原隔离根新建的 Run。沿用上述逻辑根优先级，不继承队列 Run 身份。若宿主请求元数据提供可信会话身份，建单直接写根 ID。标准 stdio 先写 `owner_conversation_id=''`，再由以下事件绑定。

1. [setup_cmd.py 的 PostToolUse matcher](../../../src/oh_bros/setup_cmd.py#L877) 增量注册 `oh_bros_prepare`、`oh_bros_prepare_dag` 和 `oh_bros_native_ack`。普通聊天对新增项零触发。建单返回时，[handle_post_tool](../../../src/oh_bros/hooks_cmd.py#L3641) 从宿主权威 `conversationId` 解析 `:root`，用成功工具响应中的 `run_id` 核对账本与工作区，立即执行下述原子 CAS。
2. PreToolUse 放行 `oh-bros exec <task_id>` 前，从已核实任务反查 Run。PostToolUse 处理成功的 [oh_bros_native_ack](../../../src/oh_bros/mcp_server.py#L3984) 时核对任务和 Run。两处均幂等补绑，已属同根视为成功，绝不覆盖其他根或更新队列 Run。

```sql
UPDATE runs SET owner_conversation_id=:root
WHERE run_id=:run_id AND origin_kind='interactive' AND owner_conversation_id='';
```

纯终端 CLI 无 IDE Hook，owner 保持空。宿主不支持 MCP PostToolUse 回填时，同仓两个前台在 exec 前都可能留空，只能按各自会话激活时间窗尽力提醒，不能据此认领或互借评审。经 IDE Hook 执行 exec 即永久精确绑定，队列不受此降级影响。

**移交后的双工作区**。当 `conversation_id=:root` 关联 `state='handed_off' AND scope_released=0` 的卡，原对话的合法工作区集合为 `{norm(<real_root>), norm(isolation_path)}`，即使 IDE 的 `workspaceRoot` 仍为主目录。`scope_released=1` 后集合收敛到 `{norm(<real_root>)}`，旧缓存不得保留隔离根。普通写工具复用已核实的会话映射，维持 §4.1 的零 SQLite 快路径，在归属和任务查询时核对账本。

- PostToolUse 建单和 ack 回填、`_activate_explicit_session`、`_live_ledger_task_workspace`、`_handle_invoke_subagent`、`_auto_lease_run`、`_active_native_review_tasks` 和下表各查询都允许 `runs.norm_project_root` 命中集合任一根。回填仍须核实任务或响应和空 owner，已绑定时仍校验归属。`_record_native_review_read` 以命中 Run 自身的 `project_root` 解析相对读路径，不能把一根的读凭证记给另一根。
- [`handle_pre_invocation`](../../../src/oh_bros/hooks_cmd.py#L4318) 与由 exec 或 `invoke_subagent` 触发的 [`_activate_explicit_session`](../../../src/oh_bros/hooks_cmd.py#L1974) 无论哪个首次激活本轮，均在编辑前对两根分别采集 `preexisting_dirty[root]`，同轮不重置。`_edit_context` / `handle_post_tool` 按真实落点记入 `edit_workspaces`。
- [`handle_stop` Phase 2](../../../src/oh_bros/hooks_cmd.py#L5462) 遍历**两个根**，逐根执行 `_discover_dirty_core_files_compat`、对比基线和上次文件指纹、调用 `_count_git_changed_lines`，P4 快照的基线采集与 Stop 均走 §4.1 清单后端。隔离根先按 §4.1 抵扣已审文件，只对实际新编辑推进该根的 `effective_last_edit_at`。额外多文件改写使旧盲审失效，触发门禁的每一根都须有 `runs.norm_project_root` 匹配的新盲审，不能互借。

**按调用方分流**。[`_prepared_task_ids`](../../../src/oh_bros/hooks_cmd.py#L4533)、[`_has_fresh_passing_external_review`](../../../src/oh_bros/hooks_cmd.py#L5214)、非冲突用途的 [`_bound_run_ids`](../../../src/oh_bros/hooks_cmd.py#L3733) 和 [PreInvocation 经 `_has_external_task`](../../../src/oh_bros/hooks_cmd.py#L4477) 调用的 [`_external_task_ids`](../../../src/oh_bros/hooks_cmd.py#L2378) 共用下表。保留原任务类型、时效、跨家族和通过状态等条件。

| 当前调用方 | 允许的 Run 集合 |
| --- | --- |
| 根或祖先链命中 RUNNING 卡 | 只查 `origin_kind='queue' AND queue_item_id=:item_id AND queue_dispatch_gen=:gen`，以 `isolation_path` 校验执行根。覆盖本代全部 Run，不按 owner 放宽，不混入空 owner 的 CLI、interactive 或其他卡代 |
| 前台根 `:root`，含 HANDED_OFF 后第 2 轮起 | 合法工作区内的 `origin_kind='interactive' AND owner_conversation_id=:root`，仅在原对话关联 `state='handed_off' AND scope_released=0` 时并入满足上述续用条件的本卡本代既有队列 Run，排除他卡、旧代及其他会话 |
| 前台兼容分支 | 纯 CLI 或历史空 owner 的 interactive 行单独匹配，仅限同工作区且无其他前台会话或租约归属冲突。归属有歧义时只适用上述时间窗提醒，不作为盲审证明 |

在途首轮按 §4.1 解析角色和执行根，Stop 对本代全部 Run 汇总 prepared 和最终树的盲审证据。提醒去重不改变 §2.4 两层判定。移交后 exec、原生子任务和 Stop 沿用上表，显式合入另按 §5.2 查并集。

[PreInvocation](../../../src/oh_bros/hooks_cmd.py#L4509) **仅对前台调用方**（interactive / HANDED_OFF）执行 [`_check_run_lease_conflict_steps`](../../../src/oh_bros/hooks_cmd.py#L4094)。独立取同一 `logical_workspace_root` 下全部活跃 `origin_kind='interactive'` Run，对其他会话持有的有效租约（`run_leases.owner_id != :current_conv`）预警。RUNNING 首轮隔离执行，跳过此告警。

### 4.3 底层槽位优先级（IQ-08）

K 仅限制首轮对话数量。任务继续共享 bucket、账号槽和工作区 writer cap。前台插队只改变尚未获槽的顺序。更新[通道领槽](../../../src/oh_bros/storage/sqlite_ledger.py#L2633)与[排队任务认领](../../../src/oh_bros/storage/sqlite_ledger.py#L2799)及所有入队路径，统一 `ORDER BY q.priority DESC, q.ticket ASC`，保留原有资格过滤和已围栏 writer 避免死锁的规则。

可取交互初值 1、队列初值 0。选择前按原 `enqueued_at` 将等待满一个老化周期的后台票提升到 1，同级以旧票优先。续心跳不重置入队时间或票号。老化周期作为内部调度参数用可控时钟测试。持续有新前台请求时，符合资格的老票也能排到，不抢占已运行任务。

## 5. 隔离成果与交付（IQ-06）

### 5.1 先分配，后创建

| VCS | isolation_path | isolation_ref 与可复现基线 |
| --- | --- | --- |
| Git | `data_dir/queue_worktrees/<item_id>` | 从当前已确认的 base_commit 建分支 `oh-bros/queue/<item_id>` 和持久 worktree，记基线 OID |
| Perforce | `data_dir/queue_snapshots/<item_id>` | 指向本卡 `base_manifest.json`，记录源 Client、每个基线文件相对路径、depot 路径、`#have` 修订号和内容哈希，保存可校验的基线原文副本供 §4.1 扫描 |

真实项目、其他卡片和 worker 池不得与隔离目录重叠。预分配失败不发送创建请求。P4 新增文件标明基线不存在，删除保留原文，清单及基线副本不计入用户 Diff。可选 `p4_staging_client` 由项目 `.oh-bros.yaml` 提供并存入 `queue_workspace_policies`，不得放进受 [\_MACHINE_KEYS](../../../src/oh_bros/ui/service.py#L72) 限制的 `machine.yaml`。

首次 Prompt 固定上下文，第二轮继续沿用原路径和引用，已移交的用户仍有自由修改权。扩展 [setup_cmd.py 的 _collect_db_clean_state](../../../src/oh_bros/setup_cmd.py#L1178)，表存在时把以下路径规范化加入 protected，所有 clean 入口和实际删除前均复核，父目录清理不得间接删掉受保护子树。

```sql
SELECT isolation_path FROM queue_items
WHERE isolation_path IS NOT NULL
  AND (state='running' OR (state='handed_off' AND scope_released=0));
```

### 5.2 共用交付边界

由 `src/oh_bros/queue/delivery.py` 承接用户显式 `oh-bros queue merge <item_id>`。复用规范根落盘互斥，核对 HANDED_OFF、成果归属、完整 Diff 和目标基线。合入的**关联 Run 集合**取以下并集，不按 §4.2 的当前会话 owner 或租约过滤。

1. §2.4 本卡保留的 `(item_id, dispatch_gen)` 对应的全部队列 Run。
2. 移交后新建且 `origin_kind='interactive' AND norm_project_root = norm(isolation_path)` 的全部 Run。按该卡独占的隔离执行根匹配，排除同逻辑项目的主目录及其他卡。首轮零 Run 也必须查此项。

对并集按 §2.4 逐 Run 核实结清，凡有 `tasks.integrated=1` 的写任务均须 `runs.applied_state='applied'`（仅豁免已显式废弃且不参与交付的 `rolled_back`），确认待交付的集成成果已从 `integration_worktree` 物化到 `isolation_path`。Git 和无分支的 P4 快照均从隔离根重取 `FP_final` 与完整 Diff。缺匹配的通过检查时先调用 §6.1 同一可信验证器，再核验最终盲审或 §2.4 的有限豁免。检查通过不能替代应有的盲审，任一门禁不满足均拒绝合入并保留隔离成果。

修改或基线变化使旧证明失效。先对全部候选在临时空间预检，落盘前复核上述并集、任务与证明、隔离内容和目标指纹，变化则重验。任何冲突 hunk 在主工作区零副作用中止。

落盘后核验实际内容，记录可复查的提交或 CL 及内容指纹，再 CAS 设置 `scope_released=1`，唤醒缓发复检，最后回收本卡隔离空间。崩溃在落盘与记账之间时先查实际包含关系，禁止重复应用。清理失败保留路径和诊断，不撤销已验证交付。显式释放只解除占用和清理保护，不伪造提交或自动销毁未合入成果。

### 5.3 Git 三方交付

[integrator._apply_git](../../../src/oh_bros/workspace/integrator.py#L6276) 会在基线前移时返回 `base_moved`，[bugfix_git](../../../src/oh_bros/workspace/bugfix_git.py#L54) 也要求原基线匹配。保留这些既有入口，队列使用以下独立流程。

1. 在隔离侧将待交付的全部改动固定为已检查的分支 tip，不能漏掉用户后续未提交修改。记录原基线 O、主分支当前 H 和隔离 T，验证分支归属、共同祖先、主索引和工作区干净。发现无关本地修改不得覆盖。
2. 以 O 为共同基线，在临时空间用 `git merge-tree` 对 H、T 预检，检查退出状态和冲突文件。基线关系不确定或冲突即停止。不得以整文件复制、强制切换或清空主索引解决。
3. 构造三方合并候选，H 与 O 不同必须对新结果重跑验证和适用的评审。确认主分支仍在 H、隔离仍在 T、验证树未变，再把同一已验证合并结果落到主分支。若期间再次前移则重算，禁止套用上次通过证明。核验树后释放并清理 worktree，不自动 push。

### 5.4 Perforce 三方文件合并

[bugfix_perforce](../../../src/oh_bros/workspace/bugfix_perforce.py#L95) 会拒绝已打开路径，其[文件复制](../../../src/oh_bros/workspace/bugfix_perforce.py#L39)不能融合两张牌。队列落点为新建 Pending CL 或用户明确指定、当前 Client 可写的既有 Pending CL。

1. 从清单取共同基线 O 并核验哈希，读取主 Client **当前本地**内容 H（含已打开的前序成果），以及隔离结果 T。记录当前映射、文件类型、权限、哈希、opened 动作与 CL 所有权。不能用最新 depot 内容替代用户工作文件。
2. 每个文本文件在临时目录执行 `git merge-file -p H O T` 或等价 diff3，保存输出，核对返回码。H 等于 O 可取 T，T 等于 O 保留 H。两侧同改、增删、二进制或编码差异仅在能证明唯一结果时接受，否则报告冲突。任一 hunk 冲突或工具出错即丢弃临时结果，**不创建 CL、不 open、不改主文件**。
3. 验证全部合并结果，临写前复核内容和 CL 未漂移。未打开文件按动作加入目标 CL，同一目标已打开文件直接保留归属。若文件已在另一 Pending CL，单 Client 同一路径不能同时属于两个 CL。可选择原 CL 融合，或经用户明确授权将该文件连同前序改动 reopen 到后续 CL；也可等前序提交后再建下一 CL。严禁暗中迁走用户文件。
4. 执行前保存原文和打开状态，逐项记录本次动作。执行阶段 I/O 失败按记录恢复本次修改，若出现并发外部改动则停下报告，不覆盖新内容。核实预期文件、动作、CL 和两侧改动完整后才释放。不执行 submit，不以整 Client 回滚代替局部恢复。

## 6. 接口和交付路线

### 6.1 Dashboard、CLI 与 MCP（IQ-09）

三个入口共用同一组操作、版本检查和拒绝原因。Dashboard Queue 页签按工作区展示并发、暂停层级、冷却、排序、阻塞来源、编辑锁和对话链接。候选允许增删改查、调序、置顶、Hold 与 Unlock，移交后只提供打开对话、显式合入和释放等适用操作。破坏性的销毁重排与原生停止分开展示。所有写操作在服务端重验状态，不依赖按钮禁用。

| 入口 | 契约 |
| --- | --- |
| `oh-bros queue` | 管理候选、配置 K、全局或工作区 pause/resume、检查状态，含 `verify <item_id>`、`merge <item_id>` 与 `requeue <item_id>` |
| `oh_bros_queue` | 单一模型可见工具，显式操作，权限和幂等性与 CLI 一致 |
| `oh_bros_ui_queue_snapshot(cursor, limit, state_filter)` | app-only 只读分页，返回卡片摘要、截断标记、下一游标和适用的版本信息 |
| `oh_bros_ui_queue_mutate` | app-only 写入口，检查目标、操作、预期版本和必要的用户确认。陈旧版本拒绝并提示刷新 |

**隔离验证**。`oh-bros queue verify <item_id>` 与 merge 复用唯一可信执行器，在账本指定的 `isolation_path` 用 [quality/verifier.py](../../../src/oh_bros/quality/verifier.py#L1840) 跑项目检查。仅该执行器可写 `queue_items` 的验证字段，开始时将 `last_verified_ok` 置 0，检查通过且前后树指纹、卡片代次和路径一致才原子写入 `last_verified_fp` 与 `last_verified_ok=1`。不接受调用方自报结果，不为零 Run 伪造 `integration_verifications.run_id`。[5 秒 Stop Hook](../../../src/oh_bros/setup_cmd.py#L896) 只核对已有检查证据，绝不跑测试。

[ui/service.py](../../../src/oh_bros/ui/service.py#L1339) 中 `_fit_snapshot` 会在超限时重建 [minimal 白名单](../../../src/oh_bros/ui/service.py#L1475)。`build_snapshot` 仅增加固定键的 `queue_counts`，例如 `{"queued":3,"deferred":1,"running":1,"handed_off":7,"deleted":0}`。限制为五个非负计数，按 UTF-8 序列化含字段名 <200B。把它加入 minimal 并在所有降级路径保留。总览绝不携带卡片列表、需求或桥接信息。

分页使用独立 **256 KiB = 262144 字节** 预算。按稳定的 (sort_key, item_id) 做键集分页，游标绑定过滤条件与列表版本，排序或集合改变时提示从首页刷新。校验 limit 范围与状态枚举。单卡标题、需求预览、阻塞摘要按 UTF-8 安全截断并标明，保留 ID、状态和 revision。为响应外壳与下一游标预留空间，逐卡按最终序列化字节计量，到限在最后已返回卡之后继续。超长首卡也必须缩到可返回，禁止空页死循环。

### 6.2 三波次，每波可独立合入

遵循 [物理分层与导入图](../../../tests/test_v08_p0_p1_arch_guards_spec.py#L17) 的 `RANK = "EBGTXVIKQDRWASC"`。[`_layer` 按最长模块名匹配，`_imports` 也记录相对导入的包根](../../../tests/test_v08_p0_p1_arch_guards_spec.py#L38)。沿用 workspace 在 W、workspace.feature_partitioner 在 G 的两层布局。

- **Wave 1** 在 `LAYERS["W"]` 追加 `"queue"`，覆盖 `queue/__init__.py`、`queue/prescan.py`、`queue/conflict.py`。包根只含文档字符串和纯常量，绝不重导出 dispatcher 或 delivery。
- **Wave 1 当波注入逻辑根**。T 层 [task_ops.py](../../../src/oh_bros/task_ops.py#L1878) 和 E 层 [mcp_server.py](../../../src/oh_bros/mcp_server.py#L1540)、[cli.py](../../../src/oh_bros/cli.py#L545) 在建单前调用 W 层 VCS 根规范化函数，向 §4.2 两个账本入口传入 `logical_workspace_root`。当波验证同项目子目录和多路径共享 writer_cap。S(13) 只查同库映射或接收参数，不启动 VCS，不得向 W(11) 导入 workspace 或 queue，包括延迟导入，保持 [`SW` 零边](../../../tests/test_v08_p0_p1_arch_guards_spec.py#L122)。
- **Wave 2** 的 `queue/ag_bridge.py` 继承包根 W，与预扫描共用 W 层 workspace 的 Git/P4 根规范化。仅在 `LAYERS["G"]` 追加 `"queue.dispatcher queue.delivery"`，分别负责调度和落盘协调。
- **Wave 2** 同步扩展 `src/oh_bros/quality/blind_review.py` 的两个 `workspace_diff` 入口，按 §4.1 从 Q(8) 向下读取 W(11) 的基线和 S(13) 的卡片映射。验证 Git 推进 HEAD、P4 无 Run 基线时打包与实时指纹一致，基线损坏拒绝放行。

队列依赖方向为 `E(0) → G(2)/W(11)`、`G(2) → I(6)/Q(8)/W(11)/S(13)/C(14)`、`W(11) → W(11，同层无环)/S(13)/C(14)`。交付所需高层验证由调用方传入，storage 不反向导入 queue，UI 不导入 mcp_server。每波全图零向上边、零循环，不增豁免。

| 波次 | 当波实现和锁步改动 | 当波独立验收 |
| --- | --- | --- |
| Wave 1 | `storage/sqlite_ledger.py` Schema v7 四表、runs 五列、lease_queue.priority、建单归属和两条领槽排序。同步 README.md 和全部 Schema 版本断言。新增 `src/oh_bros/queue/{__init__,prescan,conflict}.py`，**当波**在 `tests/test_v08_p0_p1_arch_guards_spec.py` 注册上述 W 层包根 | 新库、v6 升级、重复启动和失败回滚，双路径绑定、老化与同项目 writer cap，共根、异区、模块头、截断和签名依赖。保持原公开入口 |
| Wave 2 | 新增 `src/oh_bros/queue/{ag_bridge,dispatcher,delivery}.py` 并**当波**补齐 LAYERS。更新 setup_cmd.py 的 matcher 和 _collect_db_clean_state、hooks_cmd.py 的哨兵、祖先链、精确 Stop 与 Run 隔离，贯通 prepare 调用，storage/artifacts.py 的 _SENSITIVE_NAMES。同步 `tests/test_wave3_hooks_setup_spec.py` | 用内部入口与宿主替身验证抢牌、首工具先到、崩溃接管、销毁竞争、空闲兜底、冷却、写边界、并行前台和 clean。验证 Git 与 P4 三方合入，做真实窗口能力冒烟，未具备能力的窗口禁发 |
| Wave 3 | `mcp_server.py` 注册 oh_bros_queue，`cli.py` 注册 oh-bros queue 含 verify / merge / requeue，`ui/app_tools.py` 和 `ui/service.py` 接入 queue_counts、两项 app-only 工具及唤醒。完成 frontend/ 单文件构建、README 和公开面断言 | 锁步更新 `tests/test_docs_surface_drift_spec.py`、`tests/test_ui_mcp_app.py` 及下列固定集合测试。验证 UI、CLI、MCP 同语义，超限分页和全流程 AC-01 至 AC-17 |

**全绿规则**。每一波均在仅含本波及前序波的干净检出上运行 `uv run --frozen --extra dev pytest -q`。必须全量通过方可合入，不能依赖下一波补断言、跳过现有测试或放宽 DAG。以下为容易遗漏的同步点。

- Wave 1 同时检查 `SCHEMA_VERSION`、`schema_meta` 的字符串/元组断言和升级测试名。覆盖 tests 下的 context_policy_and_ledger、governance_v3、m2/m3/m4、p1b、p2b、token_opt_wave1、v05、v08_f01、v08_f14_f15、wave2a、wave3_audit 等账本用例。保留真实 v6 迁移输入，只更新目标版本。README 的 [Schema 锚点](../../../tests/test_docs_surface_drift_spec.py#L79) 同波改。
- Wave 2 修改 [test_wave3_hooks_setup_spec.py 的精确 matcher 断言](../../../tests/test_wave3_hooks_setup_spec.py#L137)，PreToolUse 覆盖原有 Shell、invoke_subagent、新增写工具及 `oh_bros_prepare`、`oh_bros_prepare_dag`、`oh_bros_decide`，验证首轮新 Run 错根拒绝、合规调用显式放行、无哨兵时原根可续用、跨根调用被拒。PostToolUse 保留读写跟踪，不注册 `_SHELL_EXEC_TOOL_NAMES`，仅增量注册 `oh_bros_prepare`、`oh_bros_prepare_dag`、`oh_bros_native_ack`，普通聊天与日常 Shell 零新增触发。增测建单归属和 ack 回填，保留冷启动限制。验证 Stop Phase 2 抵扣 P4 跨轮物化的已审文件、追加编辑重新判定、建单前超额未审直改不能借后续 Run 过关。验证窗口 Hook 刷新桥接、共享 stdio 缺凭据时不刷新、缺 MCP 回调时 exec 补绑。真实会话录制需去除凭据。模拟宿主只能证明本地协议，不能替代实际事件次序和工具覆盖验证。
- Wave 3 同步[公开集合](../../../tests/test_v08_p0_p1_arch_guards_spec.py#L173)中的 CLI、模型工具和 UI 名称，[独立冷启动断言](../../../tests/test_v08_p6_f2_f5_integration_spec.py#L152)的 app-only 数从 8 到 10，[MCP 线协议](../../../tests/test_ui_mcp_app.py#L121)的 CORE_TOOLS 和工具样例。README 中按 [服务端工具统计口径](../../../tests/test_docs_surface_drift_spec.py#L35) 将 8 个普通工具更新为 9 个，Dashboard 入口单列。运行 `npm --prefix frontend test` 和 `npm --prefix frontend run build`，核查 [Vite 单文件与 CSP](../../../frontend/vite.config.ts#L6) 产物 `src/oh_bros/assets/ui/dashboard.html`。

### 6.3 验证方法与取舍

- **并发正确性**。在事务提交前后、HTTP 返回前后、销毁验证后、交付记账前注入进程退出。并发两个领取者、重复 Stop、过时代次和巡检。断言每个旧 ID 最多一个替代者、有效绑定至多一个、出队副作用至多一次、哨兵最终与账本相符。用可控时钟覆盖 45 秒创建期限、两个独立空闲周期、超过 30 秒的锁和冷却。
- **性能口径**。在目标平台分别测无哨兵、其他根、同根无关会话和移交后四条普通写路径，记录 SQLite 打开次数与弹窗次数，均须为零。用单调时钟测队列新增处理，分别报告样本量、p50、p95、最大值和超限次数，普通写 <1ms、五入口快检 <5ms。单列宿主拉起进程、冷启动和异步全量复核时间，不能据此宣称整个宿主往返低于 1ms。
- **交付正确性**。分别在同文件异区、重叠 hunk、第二轮改动、目标再次前移和 P4 已打开文件上核对交付树、验证指纹、文件原文和 CL 归属。让最后一个文件发生冲突，比较前后主目录、Git 索引及 P4 opened 清单。没有真实 P4 环境时单列未验证项。
- **取舍**。预分配持久目录有磁盘成本，换取跨轮连续性。SQLite 保存权威状态，哨兵服务普通写快路径。对账优先避免重复执行，单卡解锁只改变一条依赖。分页让可增长的卡片列表拥有独立预算，主快照即使裁剪也能显示待办规模。
