import { useEffect, useRef, useState } from "react";
import { Dialog, Select, useConsole } from "./shared";
import type { Data, QueueCard, QueuePage, QueuePolicy, QueueState } from "./types";

const states: Record<QueueState, string> = {
  queued: "排队中", deferred: "缓发", running: "运行中", handed_off: "已移交", deleted: "已删除",
};
const reasons: Record<string, string> = {
  manual_hold: "手动挂起", waiting_conflict: "等待冲突解除",
  waiting_dirty_workspace: "请先处理主工作区的未提交改动",
  missing_project_binding: "请打开对应项目窗口",
};
const outcomes = { review: "[待审核]", decision: "[待决策]", interrupted: "[已中断]" };
const candidate = (card: QueueCard) => card.state === "queued" || card.state === "deferred";
const version = (card: QueueCard) => ({ item_id: card.item_id, expected_revision: card.revision });

function failure(reason: unknown) {
  const payload = (reason as Data)?.payload;
  const code = payload?.error ?? (reason as Error)?.message;
  if (code === "stale_revision" || code === "cursor_stale")
    return { refresh: true, message: "队列顺序或版本已变化，正在刷新首页，请核对后重试。" };
  if (code === "requeue_pending")
    return { refresh: true, message: "尚未确认销毁。原卡仍受保护，请刷新后重试。" };
  return { refresh: payload?.refresh, message: payload?.message || code || "队列请求失败，请重试。" };
}

function Cooldown({ config }: { config: QueuePage["global_config"] }) {
  const until = Date.parse(config.cooldown_until || "");
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    if (!(until > Date.now())) return;
    const timer = setInterval(() => {
      setNow(Date.now());
      if (Date.now() >= until) clearInterval(timer);
    }, 1000);
    return () => clearInterval(timer);
  }, [until]);
  return until > now ? <p className="warn">全局冷却剩余 {Math.ceil((until - now) / 1000)} 秒 · {config.cooldown_reason}</p> : null;
}

type Write = (action: string, args: Data) => void;

function Controls({ page, write }: { page: QueuePage; write: Write }) {
  const config = page.global_config;
  function valve(policy: QueuePolicy, root?: string) {
    const action = policy.paused ? "恢复" : "暂停";
    return <button aria-label={root ? action + "此工作区 " + root : action + "全局派发"}
      onClick={() => write(policy.paused ? "resume" : "pause", {
        expected_revision: policy.revision, ...(root && { project_root: root }),
      })}>{action}{root ? "此工作区" : "全局派发"}</button>;
  }
  return <section>
    <header>
      <h2>首轮派发 <span className="badge">{config.paused ? "全局已暂停" : "全局已启用"}</span></h2>
      <div className="row-actions">
        <Select label="全局并发上限 K" options={["1", "2"]} value={String(config.max_concurrent)}
          change={v => write("config", { max_concurrent: Number(v), expected_revision: config.revision })} />
        {valve(config)}
      </div>
    </header>
    <small>暂停只停止后续派发，在途首轮继续执行。全局和工作区均恢复后才会领新牌。</small>
    {config.cooldown_until && <Cooldown key={config.cooldown_until} config={config} />}
    {page.workspaces.map(w => <div className="queue-workspace" key={w.norm_project_root}>
      <code>{w.norm_project_root}</code>
      <span className={w.binding_ready ? "badge" : "warn"}>
        {w.binding_ready ? "窗口已绑定" : "missing_project_binding · 请打开对应项目窗口"}
      </span>
      {w.paused && <b className="warn">已暂停</b>}
      {valve(w, w.norm_project_root)}
    </div>)}
    {page.workspaces_truncated && <p className="warn">工作区列表已截断，可输入路径单独筛选。</p>}
  </section>;
}

function Delivery({ card, write, confirm }: { card: QueueCard; write: Write; confirm: () => void }) {
  const { jump } = useConsole();
  const [cl, setCl] = useState("");
  const running = card.state === "running";
  const can = (name: string) => card.actions.includes(name);
  return <>
    <div className="meta-inline">
      {running && <span>阶段 {card.dispatch_phase}</span>}
      <span>原对话 <code>{card.conversation_id || "等待绑定"}</code></span>
      {card.run_id && <button className="link-btn" onClick={() => jump(card.run_id!)}>Run {card.run_id} ↗</button>}
    </div>
    <p>隔离目录 <code>{card.isolation_path || (running ? "分配中" : "无记录")}</code> {card.isolation_ref}</p>
    <p>上次隔离验证{card.last_verified_ok ? "通过" : "未通过或尚未验证"}
      {!running && (card.scope_released ? " · 范围已释放" : " · 范围占用中")}</p>
    {running && <p className="queue-note">{card.requeue_requested
      ? "正在核实销毁，确认前将保留名额和写保护。"
      : "保留对话：请前往左侧原对话点击原生停止，随后可在原对话继续微调。"}</p>}
    <footer>
      {can("verify") && <button onClick={() => write("verify", version(card))}>验证隔离成果</button>}
      {can("merge") && <>
        <input inputMode="numeric" aria-label="P4 Pending CL" placeholder="P4 Pending CL（可选）"
          value={cl} onChange={e => setCl(e.target.value)} />
        <button className="primary" disabled={!!cl && !/^[1-9]\d*$/.test(cl)}
          onClick={() => write("merge", { ...version(card), ...(cl && { changelist: cl }) })}>显式合入</button>
      </>}
      {can("release") && <button className="btn-warn" onClick={confirm}>标记已合入/释放占用</button>}
      {can("requeue") && <button className="btn-danger" onClick={confirm}>销毁对话并重入队（Delete &amp; Re-queue）</button>}
    </footer>
  </>;
}

function Candidate({ card, cards, write }: { card: QueueCard; cards: QueueCard[]; write: Write }) {
  const i = cards.indexOf(card);
  const next = cards[i + 1];
  const can = (name: string) => card.actions.includes(name);
  const target = version(card);
  return <>
    {card.defer_reason && <p className="warn">{reasons[card.defer_reason]} · {card.defer_reason}</p>}
    {card.blockers.map(id => <div key={id} className="row-actions">
      阻塞来源 <code>{id}</code>
      {can("unlock") && <button onClick={() => write("unlock", { ...target, blocker: id })}>
        Unlock（立即允许派发）· 仅忽略 {id}
      </button>}
    </div>)}
    {card.blockers_truncated && <small>阻塞列表已截断</small>}
    {!!card.ignored_blockers.length && <p>已忽略 {card.ignored_blockers.join("、")}</p>}
    <footer className="worker-foot">
      <small>{can("renew") ? "编辑锁有效至 " + card.edit_lock_until : "未锁定"}</small>
      <div className="row-actions">
        {can("acquire") && <button onClick={() => write("acquire", target)}>编辑</button>}
        {can("top") && <button onClick={() => write("top", target)}>置顶</button>}
        {can("reorder") && <>
          <button disabled={!i} onClick={() => write("reorder", { ...target, before_id: cards[i - 1].item_id })}>上移</button>
          <button disabled={!next?.actions.includes("reorder")}
            onClick={() => write("reorder", { ...version(next), before_id: card.item_id })}>下移</button>
        </>}
        {can("hold") && <button onClick={() => write("hold", target)}>挂起 Hold</button>}
        {can("unhold") && <button onClick={() => write("unhold", target)}>解除挂起 Unhold</button>}
        {can("delete") && <button className="danger" onClick={() => write("delete", target)}>删除</button>}
      </div>
    </footer>
  </>;
}

type Editor = { card: QueueCard; text: string; lost?: boolean };
type Confirmation = { card: QueueCard; action: "release" | "requeue" };

export function Queue({ refresh }: { refresh: number }) {
  const { transport, interval, perform, busy, error } = useConsole();
  const [root, setRoot] = useState("");
  const [prompt, setPrompt] = useState("");
  const [filter, setFilter] = useState("");
  const [workspace, setWorkspace] = useState("");
  const [cursor, setCursor] = useState<string | null>(null);
  const [page, setPage] = useState<QueuePage>();
  const [notice, setNotice] = useState("");
  const [readError, setReadError] = useState("");
  const [editor, setEditor] = useState<Editor>();
  const [confirmation, setConfirmation] = useState<Confirmation>();
  const drag = useRef<QueueCard | null>(null);
  const [reload, setReload] = useState(0);

  function navigate(next: string | null = null) {
    setCursor(next);
    setPage(undefined);
    setReadError("");
    setReload(n => n + 1);
  }

  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    async function poll() {
      try {
        const value = await transport.call("queue_snapshot", {
          limit: 25, ...(cursor && { cursor }), ...(filter && { state_filter: filter }),
          ...(workspace && { project_root: workspace }),
        });
        if (!active) return;
        setPage(value);
        setReadError("");
      } catch (reason) {
        if (!active) return;
        const issue = failure(reason);
        if (issue.refresh && cursor) {
          setNotice(issue.message);
          navigate();
          return;
        }
        setReadError(issue.message);
      }
      if (interval) timer = setTimeout(poll, interval);
    }
    void poll();
    return () => { active = false; clearTimeout(timer); };
  }, [transport, interval, refresh, reload, cursor, filter, workspace]);

  function write(action: string, args: Data) {
    perform(async () => {
      setNotice("");
      try {
        const { item, prompt: full, receipt } = await transport.call("queue_mutate", { action, ...args });
        setConfirmation(undefined);
        if (item && item.edit_owner && typeof full === "string") setEditor({ card: item, text: full });
        if (action === "renew" && item) setEditor(current => current && { ...current, card: item });
        if (action === "cancel" || action === "save") setEditor(undefined);
        if (action === "enqueue") {
          setPrompt("");
          setNotice("已入队 · " + item?.item_id);
        }
        if (action === "verify") setNotice("隔离验证已通过");
        if (action === "release") setNotice("范围已释放，清理保护已结束。未执行合入。");
        if (action === "merge") setNotice("合入成功 · " + (receipt?.commit || receipt?.change || item?.item_id));
        if (action === "requeue") {
          setFilter("");
          setWorkspace("");
          navigate();
          setNotice("已重入队 · " + item?.item_id);
        }
      } catch (reason) {
        const issue = failure(reason);
        setConfirmation(undefined);
        if (issue.refresh) {
          navigate();
          if (editor) setEditor({ ...editor, lost: true });
        }
        error(issue.message);
      }
    });
  }
  function edit(action: string) {
    if (!editor || busy) return;
    if (editor.lost) { setEditor(undefined); return; }
    write(action, { ...version(editor.card), owner: editor.card.edit_owner,
      ...(action === "save" && { prompt: editor.text }) });
  }

  const candidates = page?.items.filter(candidate) ?? [];
  const destroy = confirmation?.action === "requeue";
  return <>
    <fieldset className="plain-fieldset queue" disabled={busy}>
      {page && <Controls page={page} write={write} />}
      <section>
        <form className="queue-add" onSubmit={e => {
          e.preventDefault();
          write("enqueue", { project_root: root.trim(), prompt });
        }}>
          <label>目标工作区路径<input required value={root} list="queue-roots" placeholder="项目根目录或子目录"
            onChange={e => setRoot(e.target.value)} /></label>
          <label>自然语言需求<textarea required rows={2} placeholder="描述希望完成的任务" value={prompt}
            onChange={e => setPrompt(e.target.value)} /></label>
          <button className="primary" disabled={!root.trim() || !prompt.trim()}>入队</button>
        </form>
      </section>
      <datalist id="queue-roots">{page?.workspaces.map(w =>
        <option key={w.norm_project_root} value={w.norm_project_root} />)}</datalist>
      <form className="queue-filters" key={workspace} onSubmit={e => {
        e.preventDefault();
        setWorkspace(String(new FormData(e.currentTarget).get("workspace")).trim());
        navigate();
      }}>
        <Select label="状态筛选" value={filter} options={["", ...Object.keys(states)]} labels={{ "": "全部", ...states }}
          change={value => { setFilter(value); navigate(); }} />
        <label>工作区筛选<input name="workspace" defaultValue={workspace} list="queue-roots" placeholder="全部工作区" /></label>
        <button>筛选</button>
        {workspace && <button type="button" onClick={() => { setWorkspace(""); navigate(); }}>清除工作区</button>}
        <button type="button" disabled={!cursor} onClick={() => navigate()}>回到首页</button>
      </form>
      {notice && <p role="status">{notice}</p>}
      {readError && <p role="alert">{readError} <button onClick={() => navigate()}>刷新首页</button></p>}
      {!page && !readError && <p role="status">正在读取队列…</p>}
      {page && !page.items.length && <p className="empty">暂无匹配的任务</p>}
      {candidates.length > 1 && <small>可拖拽到目标卡前，或使用上移、下移调整本页候选顺序。</small>}
      <div className="worker-list">
        {page?.items.map((card, index) => <article key={card.item_id} data-state={card.state}
          draggable={!busy && card.actions.includes("reorder")}
          onDragStart={e => { drag.current = card; e.dataTransfer.setData("text/plain", card.item_id); }}
          onDragEnd={() => { drag.current = null; }}
          onDragOver={e => { if (candidate(card) && drag.current) e.preventDefault(); }}
          onDrop={e => {
            e.preventDefault();
            const from = drag.current;
            drag.current = null;
            if (!busy && from?.actions.includes("reorder") && from.item_id !== card.item_id && candidate(card))
              write("reorder", { ...version(from), before_id: card.item_id });
          }}>
          <header>
            <div className="row-head">
              <span className="badge">{states[card.state]}</span>
              {card.outcome && <b>{outcomes[card.outcome]}</b>}
              <b>{card.title || card.item_id}</b>
              {card.truncated && <small>摘要已截断</small>}
            </div>
            <small title={"排序值 " + card.sort_key}>本页第 {index + 1} 张 · {card.item_id}</small>
          </header>
          <p><code>{card.norm_project_root}</code>{card.subdir_hint && " · 子目录 " + card.subdir_hint}</p>
          {card.prompt_preview !== card.title && <details><summary>需求预览</summary><pre>{card.prompt_preview}</pre></details>}
          {candidate(card) && <Candidate card={card} cards={candidates} write={write} />}
          {(card.state === "running" || card.state === "handed_off") &&
            <Delivery card={card} write={write} confirm={() => setConfirmation({
              card, action: card.state === "running" ? "requeue" : "release",
            })} />}
        </article>)}
      </div>
      {page && <footer><small>本页 {page.items.length} 张</small>
        <button disabled={!page.next_cursor} onClick={() => navigate(page.next_cursor)}>加载下一页</button>
      </footer>}
    </fieldset>
    {editor && <Dialog title="编辑需求" close={() => edit("cancel")}>
      <p>{editor.card.item_id} · 编辑锁有效至 {editor.card.edit_lock_until}</p>
      <label>完整需求<textarea rows={9} value={editor.text} readOnly={busy || editor.lost}
        onChange={e => {
          const text = e.target.value;
          setEditor(current => current && { ...current, text });
        }} /></label>
      {editor.lost ? <p className="warn">编辑版本已失效，请复制草稿后关闭并重新编辑。</p> :
        <footer>
          <button className="primary" disabled={busy || !editor.text.trim()} onClick={() => edit("save")}>保存</button>
          <button disabled={busy} onClick={() => edit("renew")}>续期编辑锁</button>
          <button disabled={busy} onClick={() => edit("cancel")}>取消</button>
        </footer>}
    </Dialog>}
    {confirmation && <Dialog title={destroy ? "确认销毁对话并重入队" : "确认释放占用"}
      close={() => { if (!busy) setConfirmation(undefined); }}>
      <p>{confirmation.card.item_id} · {confirmation.card.conversation_id}</p>
      <p className="danger">{destroy
        ? "此操作将永久销毁在途对话及旧隔离成果，无法撤销。确认销毁后将创建带编辑锁的新卡。"
        : "此操作不会合入代码。释放后清理保护将结束，隔离成果可能被清理。"}</p>
      <footer>
        <button disabled={busy} onClick={() => setConfirmation(undefined)}>取消</button>
        <button className="btn-danger" disabled={busy} onClick={() => write(confirmation.action, {
          ...version(confirmation.card), ...(destroy ? { confirm_destroy: true } : { confirm_release: true }),
        })}>{destroy ? "确认永久销毁并重入队" : "确认释放"}</button>
      </footer>
    </Dialog>}
  </>;
}
