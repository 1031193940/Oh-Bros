import { useEffect, useState } from "react";
import {
  Dialog,
  PRESET_CATALOG,
  Select,
  Tags,
  detectPresetMatch,
  isNativeAgent,
  presetShortLabel,
  roleLabel,
  tierLabel,
  useConsole,
  useRead,
} from "./shared";
import type { Data } from "./types";

const TIERS = ["fast", "workhorse", "flagship"];
const EFFORTS = ["", "low", "medium", "high", "xhigh", "max"];
const ROLES = ["explore", "design", "implement", "verify_review", "verify_ui"];
const PRESET_ORDER = ["default", "no_fast", "flagship"];

const FIELD_CHOICES: Record<string, { label: string; options: string[]; labels?: Record<string, string> }> = {
  min_tier: {
    label: "最低模型档位 (min_tier)",
    options: TIERS,
    labels: { fast: "快速 (fast)", workhorse: "主力 (workhorse)", flagship: "旗舰 (flagship)" },
  },
  min_effort: {
    label: "最低推理深度 (min_effort)",
    options: EFFORTS,
    labels: { "": "不限制", low: "低 (low)", medium: "中 (medium)", high: "高 (high)", xhigh: "超高 (xhigh)", max: "最高 (max)" },
  },
  on_tier_floor_unmet: {
    label: "档位不足时策略",
    options: ["fail", "fallback"],
    labels: { fail: "严格阻断 (fail)", fallback: "降级回退 (fallback)" },
  },
  on_effort_floor_unmet: {
    label: "推理深度不足时策略",
    options: ["clamp_max", "strict"],
    labels: { clamp_max: "取可用最高档 (clamp_max)", strict: "严格阻断 (strict)" },
  },
  native_policy: {
    label: "原生智能体策略",
    options: ["exempt_specialized", "exempt_all", "enforce"],
    labels: {
      exempt_specialized: "豁免调研与浏览器助手 (默认)",
      exempt_all: "豁免全部原生助手",
      enforce: "同样执行档位要求",
    },
  },
};

export function Config() {
  const { transport } = useConsole();
  const [version, reload] = useState(0);
  const [notice, setNotice] = useState("");
  const config = useRead(() => transport.call("config_get"), String(version));
  return config.value ? (
    <Editor
      key={version}
      config={config.value}
      notice={notice}
      setNotice={setNotice}
      reload={() => reload((value) => value + 1)}
    />
  ) : config.error ? (
    <p role="alert">{config.error}</p>
  ) : (
    <p role="status">正在读取策略配置…</p>
  );
}

function MapField({ label, value, update }: { label: string; value: Data; update: (data: Data) => void }) {
  const [name, type] = useState("");
  const [entry, edit] = useState("");
  return (
    <fieldset>
      <legend>{label}</legend>
      <div className="row-actions">
        {Object.entries(value).map(([key, text]) => (
          <button
            key={key}
            onClick={() => {
              const next = { ...value };
              delete next[key];
              update(next);
            }}
          >
            {key} · {String(text)} ×
          </button>
        ))}
      </div>
      <div className="toolbar">
        <input aria-label={label + " key"} placeholder="名称" value={name} onChange={(e) => type(e.target.value)} />
        <input aria-label={label + " value"} placeholder="值" value={entry} onChange={(e) => edit(e.target.value)} />
        <button
          disabled={!name.trim() || !entry.trim() || (label.includes("per_channel") && !/^[1-9]\d*$/.test(entry))}
          onClick={() => {
            update({ ...value, [name.trim()]: label.includes("per_channel") ? Number(entry) : entry.trim() });
            type("");
            edit("");
          }}
        >
          添加
        </button>
      </div>
    </fieldset>
  );
}

function Editor({
  config,
  notice,
  setNotice,
  reload,
}: {
  config: Data;
  notice: string;
  setNotice: (text: string) => void;
  reload: () => void;
}) {
  const { transport, perform, busy, snapshot } = useConsole();
  const [prefs, setPrefs] = useState<Data>(config.preferences);
  const [machine, setMachine] = useState<Data>(config.machine);
  const prefsInvalid = Boolean(prefs.error) || !prefs.parsed;
  const [data, set] = useState<Data>(prefs.parsed || {});
  const [raw, setRaw] = useState((prefs.raw_yaml as string) || "");
  const [yaml, toggle] = useState(prefsInvalid);
  const [advancedOpen, setAdvancedOpen] = useState(prefsInvalid);
  const [switchingPreset, setSwitchingPreset] = useState("");
  const [diskConflict, setDiskConflict] = useState<{ sha256?: string; message: string } | null>(null);

  const sandboxAgents = snapshot.agents.filter((agent) => !isNativeAgent(agent)).map((agent) => agent.agent_id);
  const [denied, deny] = useState("");
  const [machineAgent, setAgent] = useState(sandboxAgents[0] || "");
  const [mode, setMode] = useState<string>(machine.parsed?.sandbox?.per_agent?.[machineAgent] || "native");
  const [confirm, setConfirm] = useState(false);

  const sandboxAgentsKey = sandboxAgents.join("\0");
  useEffect(() => {
    if (sandboxAgents.length > 0 && !sandboxAgents.includes(machineAgent)) {
      const nextAgent = sandboxAgents[0];
      setAgent(nextAgent);
      setMode(machine.parsed?.sandbox?.per_agent?.[nextAgent] || "native");
    }
  }, [sandboxAgentsKey, machineAgent, machine]);

  const routing = { ...prefs.routing_policy, ...data.routing };
  const concurrency = data.concurrency || {};
  const overrides = data.routing?.per_role || {};
  const sandbox = machine.parsed?.sandbox || {};
  const args = yaml ? { raw_preferences_yaml: raw } : { preferences_data: data };
  const signature = JSON.stringify(args);
  const [preview, setPreview] = useState<{ key: string; result?: Data; error?: string }>();
  const result = preview?.key === signature ? preview : undefined;

  useEffect(() => {
    let active = true;
    const timer = setTimeout(async () => {
      try {
        const res = await transport.call("config_preview", args);
        if (active) setPreview({ key: signature, result: res });
      } catch (reason) {
        if (active) setPreview({ key: signature, error: String(reason) });
      }
    }, 200);
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, [transport, signature]);

  const patch = (key: string, value: unknown) => {
    const diskRouting = (prefs.parsed?.routing || {}) as Data;
    const nextRouting: Data = { ...(data.routing || {}), [key]: value };
    const effectiveDefault = prefs.routing_policy?.[key] ?? null;
    if (!Object.hasOwn(diskRouting, key) && JSON.stringify(value ?? null) === JSON.stringify(effectiveDefault)) {
      delete nextRouting[key];
    }
    if (prefs.parsed?.routing == null && Object.keys(nextRouting).length === 0) {
      const nextData: Data = { ...data };
      delete nextData.routing;
      set(nextData);
      return;
    }
    set({ ...data, routing: nextRouting });
  };
  const concurrencyError =
    !yaml &&
    ["max_global", "max_per_account"].some(
      (key) => concurrency[key] != null && (!Number.isInteger(concurrency[key]) || concurrency[key] < 1),
    )
      ? "并发上限必须为正整数"
      : "";

  const locked = Boolean(machine.has_active_unconfined_workers);
  const agentMode = sandbox.per_agent?.[machineAgent] || "native";
  const diskRaw = (prefs.raw_yaml as string) || "";
  const formModified = JSON.stringify(data) !== JSON.stringify(prefs.parsed || {});
  const rawDivergedFromForm = yaml && raw !== diskRaw && raw !== JSON.stringify(data, null, 2);
  const hasPrefsDraft = formModified || (yaml && raw !== diskRaw);
  const machineError = machine.error || (!machine.parsed && "无法读取 machine.yaml");
  const sandboxLocked = locked || Boolean(machineError) || !sandboxAgents.length;
  const hasMachineDraft = !sandboxLocked && sandboxAgents.includes(machineAgent) && mode !== agentMode;
  const hasAdvancedDraft = hasPrefsDraft || hasMachineDraft;
  const canSaveMachine = hasMachineDraft && !busy;

  const presetMatch = detectPresetMatch(routing, config.presets);
  const presetKeys = PRESET_ORDER.filter((k) => config.presets && Object.hasOwn(config.presets, k));
  const extraPresetKeys = Object.keys(config.presets || {}).filter((k) => !presetKeys.includes(k));
  const allPresetKeys = [...presetKeys, ...extraPresetKeys];

  function applyPresetOneClick(name: string) {
    if (prefsInvalid || hasAdvancedDraft || busy || switchingPreset) return;
    perform(async () => {
      setNotice("");
      setSwitchingPreset(name);
      try {
        // Preview against persisted disk config (matching what `config_save(preset=...)` mutates)
        const baseDoc: Data = prefs.parsed && typeof prefs.parsed === "object" ? prefs.parsed : {};
        const nextRouting: Data = { ...(baseDoc.routing || {}), preset: name };
        delete nextRouting.min_tier;
        delete nextRouting.min_effort;
        const candidate: Data = { ...baseDoc, routing: nextRouting };
        const check = await transport.call("config_preview", { preferences_data: candidate });
        if (!check?.valid) {
          throw Error(check?.error || "当前配置无法切换到该档位，请展开高级设置检查。");
        }
        const saveArgs: Data = {
          target: "preferences",
          preset: name,
          ...(prefs.raw_sha256 ? { expected_sha256: prefs.raw_sha256 } : {}),
        };
        const saved = await transport.call("config_save", saveArgs);
        if (saved?.conflict) {
          reload();
          throw Error(saved.error || "配置文件已被其他操作更新，已重新加载最新配置，请重试。");
        }
        setNotice(`已切换为「${PRESET_CATALOG[name]?.name ?? presetShortLabel(name)}」并立即生效。`);
        reload();
      } catch (reason) {
        const structuredConflict = Boolean((reason as Data)?.conflict);
        if (structuredConflict || String(reason).includes("刷新后重试")) reload();
        throw reason;
      } finally {
        setSwitchingPreset("");
      }
    });
  }

  return (
    <>
      <header>
        <h2>
          模型档位策略
          <span className="badge" data-severity={prefsInvalid ? "error" : presetMatch.isCustom ? "warning" : "ok"}>
            {prefsInvalid
              ? "配置错误"
              : presetMatch.matchedPreset
                ? presetShortLabel(presetMatch.matchedPreset)
                : "自定义策略"}
          </span>
        </h2>
        {presetMatch.overrideCount > 0 && !prefsInvalid && (
          <span className="badge" data-severity="info">
            已保留 {presetMatch.overrideCount} 项高级覆盖
          </span>
        )}
      </header>

      <p>
        <small>选择适合当前任务的模型档位，点击卡片即可一键切换并自动保存生效：</small>
      </p>

      {prefsInvalid && (
        <p role="alert">
          {prefs.error} 请在下方“高级设置 / Raw YAML”中修复并保存 preferences.yaml。
        </p>
      )}

      {!prefsInvalid && hasAdvancedDraft && (
        <p className="warn" role="status">
          您有未保存的高级配置或沙箱草稿，请先在下方“高级设置”中保存或放弃更改后再一键切换档位。
        </p>
      )}

      {notice && (
        <div className="toast-ok" role="status">
          <span>{notice}</span>
          <button aria-label="关闭提示" onClick={() => setNotice("")}>
            ×
          </button>
        </div>
      )}

      <div className="preset-grid" role="group" aria-label="一键策略档位">
        {allPresetKeys.map((name) => {
          const info = PRESET_CATALOG[name] ?? {
            key: name,
            name,
            tag: tierLabel(config.presets[name]?.min_tier) || name,
            desc: `最低模型档位：${config.presets[name]?.min_tier || "默认"}`,
          };
          const pressed = !prefsInvalid && presetMatch.matchedPreset === name;
          return (
            <button
              type="button"
              className="preset-card"
              key={name}
              aria-pressed={pressed}
              disabled={prefsInvalid || hasAdvancedDraft || busy || Boolean(switchingPreset)}
              onClick={() => applyPresetOneClick(name)}
            >
              <span className="preset-card-title">
                {pressed ? "✓ " : ""}
                {info.name}
                {switchingPreset === name && <small>切换中…</small>}
              </span>
              <span className="preset-card-tag">{info.tag}</span>
              <p className="preset-card-desc">{info.desc}</p>
            </button>
          );
        })}
      </div>

      {!prefsInvalid && presetMatch.isCustom && (
        <p>
          <small>
            当前为自定义档位组合（最低档位：{tierLabel(routing.min_tier) || routing.min_tier}
            {routing.min_effort ? ` · 推理深度：${routing.min_effort}` : ""}），点击上方任一预设卡可恢复标准档位。
          </small>
        </p>
      )}

      <section aria-label="当前策略生效预览">
        <header>
          <h3>当前策略下各环节分配预览</h3>
          {!result && <small>实时模拟中…</small>}
        </header>
        {(concurrencyError || result?.error || result?.result?.error) && (
          <p role="alert">{concurrencyError || result?.error || result?.result?.error}</p>
        )}
        <div className="route-list">
          {(result?.result?.routes || []).map((route: Data) => (
            <div className="route-item" key={route.role} data-ok={route.ok !== false}>
              <span className="route-role">{roleLabel(route.role)}</span>
              <span className="route-target">{route.agent_id || "暂无可用智能体"}</span>
              {route.model && (
                <span className="route-model">
                  {route.model}
                  {route.tier ? `（${tierLabel(route.tier)}）` : ""}
                </span>
              )}
              {route.degraded && <small className="warn">{route.degraded}</small>}
            </div>
          ))}
        </div>
        <Tags items={result?.result?.warnings || []} />
      </section>

      <details
        className="advanced-config"
        open={advancedOpen}
        onToggle={(event) => setAdvancedOpen((event.currentTarget as HTMLDetailsElement).open)}
      >
        <summary>高级设置 / 编辑配置文件（细粒度参数、并发上限、沙箱安全、Raw YAML）</summary>

        <header>
          <h3>路由与并发高级配置</h3>
          <button
            disabled={busy || prefsInvalid || rawDivergedFromForm}
            onClick={() => {
              if (!yaml) {
                setRaw(formModified ? JSON.stringify(data, null, 2) : diskRaw);
              }
              toggle(!yaml);
            }}
          >
            {yaml ? "切换表单模式" : "Raw YAML"}
          </button>
        </header>
        <small>配置文件：{config.preferences_path}</small>
        {rawDivergedFromForm && <small> · 保存或放弃 YAML 草稿后可切换回表单模式。</small>}

        <fieldset className="plain-fieldset" disabled={busy}>
        {yaml ? (
          <label>
            preferences.yaml
            <textarea rows={14} value={raw} onChange={(e) => setRaw(e.target.value)} />
          </label>
        ) : (
          <>
            <div className="fields">
              {Object.entries(FIELD_CHOICES).map(([key, spec]) => (
                <Select
                  key={key}
                  label={spec.label}
                  value={routing[key] ?? spec.options[0]}
                  options={spec.options}
                  labels={spec.labels}
                  change={(value) => patch(key, value || null)}
                />
              ))}
            </div>

            <details>
              <summary>按职责覆盖 (per_role)</summary>
              {ROLES.map((role) => (
                <div className="role" key={role}>
                  <b>{roleLabel(role)}</b>
                  {Object.entries(FIELD_CHOICES)
                    .filter(([key]) => key !== "native_policy")
                    .map(([key, spec]) => (
                      <Select
                        key={key}
                        label={spec.label}
                        value={overrides[role]?.[key] || ""}
                        options={["", ...spec.options.filter(Boolean)]}
                        labels={{ "": "继承全局", ...spec.labels }}
                        change={(value) =>
                          patch("per_role", {
                            ...overrides,
                            [role]: { ...overrides[role], [key]: value || null },
                          })
                        }
                      />
                    ))}
                </div>
              ))}
            </details>

            <fieldset>
              <legend>禁用模型名单 (denied_models)</legend>
              <div className="row-actions">
                {(routing.denied_models || []).map((model: string) => (
                  <button
                    key={model}
                    onClick={() =>
                      patch(
                        "denied_models",
                        routing.denied_models.filter((item: string) => item !== model),
                      )
                    }
                  >
                    {model} ×
                  </button>
                ))}
              </div>
              <div className="toolbar">
                <input aria-label="禁用模型" placeholder="输入模型名或通配符" value={denied} onChange={(e) => deny(e.target.value)} />
                <button
                  disabled={!denied.trim()}
                  onClick={() => {
                    patch("denied_models", [...new Set([...(routing.denied_models || []), denied.trim()])]);
                    deny("");
                  }}
                >
                  添加模型
                </button>
              </div>
            </fieldset>

            <MapField
              label="自定义模型档位映射 (model_tiers)"
              value={data.model_tiers || {}}
              update={(model_tiers) => set({ ...data, model_tiers })}
            />

            <h4>并发上限</h4>
            <div className="fields">
              {[
                ["max_global", "全局最大并发 (max_global)"],
                ["max_per_account", "单账号最大并发 (max_per_account)"],
              ].map(([key, label]) => (
                <label key={key}>
                  {label}
                  <input
                    type="number"
                    min="1"
                    value={concurrency[key] ?? snapshot.concurrency?.[key] ?? ""}
                    onChange={(e) => set({ ...data, concurrency: { ...concurrency, [key]: Number(e.target.value) } })}
                  />
                </label>
              ))}
            </div>

            <MapField
              label="按渠道并发限制 (per_channel)"
              value={concurrency.per_channel || {}}
              update={(per_channel) => set({ ...data, concurrency: { ...concurrency, per_channel } })}
            />
          </>
        )}
        </fieldset>

        {diskConflict && (
          <p role="alert">
            {diskConflict.message}
          </p>
        )}

        <footer>
          <button
            className="primary"
            disabled={busy || Boolean(concurrencyError) || !result?.result?.valid}
            onClick={() =>
              perform(async () => {
                const expectedSha = diskConflict?.sha256 ?? prefs.raw_sha256;
                const handleConflict = async (fallbackMsg?: string) => {
                  let latestSha: string | undefined;
                  try {
                    const fresh = await transport.call("config_get");
                    latestSha = fresh?.preferences?.raw_sha256;
                  } catch {
                    latestSha = undefined;
                  }
                  setDiskConflict({
                    sha256: latestSha,
                    message:
                      fallbackMsg ||
                      "磁盘上的 preferences.yaml 已被其他操作修改。可点击「以当前草稿覆盖保存」继续提交，或点击「放弃更改」重新加载最新配置。",
                  });
                };
                try {
                  const saved = await transport.call("config_save", {
                    target: "preferences",
                    ...(yaml ? { raw_yaml: raw } : { data }),
                    ...(expectedSha ? { expected_sha256: expectedSha } : {}),
                  });
                  if (saved?.conflict) {
                    await handleConflict(saved.error);
                    return;
                  }
                  setDiskConflict(null);
                  setNotice("高级配置已保存并生效。");
                  if (hasMachineDraft) {
                    const fresh = await transport.call("config_get");
                    if (fresh?.preferences) {
                      const nextInvalid = Boolean(fresh.preferences.error) || !fresh.preferences.parsed;
                      setPrefs(fresh.preferences);
                      set(fresh.preferences.parsed || {});
                      setRaw((fresh.preferences.raw_yaml as string) || "");
                      if (nextInvalid) {
                        toggle(true);
                        setAdvancedOpen(true);
                      } else if (prefsInvalid) {
                        toggle(false);
                      }
                    }
                  } else {
                    reload();
                  }
                } catch (reason) {
                  if (Boolean((reason as Data)?.conflict) || String(reason).includes("刷新后重试")) {
                    await handleConflict();
                    return;
                  }
                  throw reason;
                }
              })
            }
          >
            {diskConflict ? "以当前草稿覆盖保存" : "保存高级配置"}
          </button>
          <button
            disabled={busy}
            onClick={() => {
              if (hasMachineDraft) {
                set(prefs.parsed || {});
                setRaw(diskRaw);
                toggle(prefsInvalid);
                setDiskConflict(null);
              } else {
                reload();
              }
            }}
          >
            放弃更改
          </button>
        </footer>

        <section className="sandbox">
          <h3>机器沙箱安全设置</h3>
          <small>{config.machine_path}</small>
          <p>只读任务始终运行在原生沙箱内，仅写入任务受下方模式控制。</p>
          {locked && (
            <aside>
              活动中的非受限 Worker 已锁定配置
              <Tags items={machine.active_unconfined_task_ids} />
              <button
                disabled={busy}
                onClick={() =>
                  perform(async () => setMachine((await transport.call("config_get")).machine))
                }
              >
                重新检查
              </button>
            </aside>
          )}
          {machineError && <p role="alert">{machineError}</p>}
          <fieldset disabled={sandboxLocked}>
            <Select
              label="智能体"
              value={machineAgent}
              options={sandboxAgents}
              change={(value) => {
                setAgent(value);
                setMode(sandbox.per_agent?.[value] || "native");
              }}
            />
            <p>
              当前写入模式 · {agentMode === "worktree_unconfined" ? "工作树非受限 (worktree_unconfined)" : "原生沙箱 (native)"}
            </p>
            <Select
              label="写入沙箱"
              value={mode}
              options={["native", "worktree_unconfined"]}
              labels={{
                native: "native（原生 OS 沙箱 · 推荐）",
                worktree_unconfined: "worktree_unconfined（仅工作树隔离）",
              }}
              change={setMode}
            />
            <button disabled={!canSaveMachine} onClick={() => setConfirm(true)}>
              保存 machine.yaml
            </button>
          </fieldset>
        </section>
      </details>

      {confirm && (
        <Dialog title="确认安全边界变更" close={() => setConfirm(false)}>
          <p>
            {machineAgent} · {agentMode} → {mode}
          </p>
          <p>worktree_unconfined 允许写入任务在供应商 OS 沙箱之外执行。</p>
          <footer>
            <button onClick={() => setConfirm(false)}>取消</button>
            <button
              className="primary"
              disabled={!canSaveMachine}
              onClick={() =>
                perform(async () => {
                  const { machine: current } = await transport.call("config_get");
                  if (current.error || !current.parsed) {
                    setMachine(current);
                    setConfirm(false);
                    return;
                  }
                  if (current.has_active_unconfined_workers) {
                    setMachine(current);
                    setConfirm(false);
                    throw Error("活动 Worker 已锁定机器配置");
                  }
                  const parsed = current.parsed;
                  const next = {
                    ...parsed,
                    sandbox: { ...parsed.sandbox, per_agent: { ...parsed.sandbox?.per_agent, [machineAgent]: mode } },
                  };
                  await transport.call("config_save", {
                    target: "machine",
                    data: next,
                    confirm_unconfined: true,
                  });
                  setMachine({ ...current, parsed: next });
                  setConfirm(false);
                })
              }
            >
              确认修改沙箱
            </button>
          </footer>
        </Dialog>
      )}
    </>
  );
}
