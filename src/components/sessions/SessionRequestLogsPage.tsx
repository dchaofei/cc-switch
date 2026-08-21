import { useEffect, useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import { useQuery } from "@tanstack/react-query";
import {
  ArrowLeft,
  Check,
  ChevronDown,
  ChevronRight,
  ChevronsDown,
  ChevronsUp,
  Copy,
  FileSearch,
  Info,
  Loader2,
  RefreshCw,
  XCircle,
} from "lucide-react";
import {
  requestLogsApi,
  type RequestLogEntry,
  type RequestLogDetail,
  type ResponseBlock,
  parseResponseBlocks,
} from "@/lib/api/requestLogs";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { ScrollArea } from "@/components/ui/scroll-area";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";
import { formatBytes } from "@/lib/api/requestLogs";

/** 把元数据里 "输入/输出/缓存 token" 等字段转成 diff 参与比较的键。 */
function metaValue(entry: RequestLogEntry): Record<string, unknown> {
  const meta: Record<string, unknown> = {
    model: entry.model,
    statusCode: entry.statusCode,
    isStreaming: entry.isStreaming,
    inputTokens: entry.inputTokens,
    outputTokens: entry.outputTokens,
    cacheReadTokens: entry.cacheReadTokens,
    cacheCreationTokens: entry.cacheCreationTokens,
    latencyMs: entry.latencyMs,
  };
  // 可选字段为 null（无错误/无首 token）时省略，避免显示 null 或被 diff 误标
  if (entry.firstTokenMs != null) meta.firstTokenMs = entry.firstTokenMs;
  if (entry.errorMessage != null) meta.errorMessage = entry.errorMessage;
  return meta;
}

/** 把一条记录（含 body）解析成可 diff 的 JSON 值。 */
function parseBody(bodyText: string | null | undefined): unknown {
  if (!bodyText) return undefined;
  try {
    return JSON.parse(bodyText);
  } catch {
    // 非 JSON（理论不会，body 是上游请求体）→ 当纯文本字符串
    return bodyText;
  }
}

function shortPreview(value: unknown): string {
  if (value === undefined) return "—";
  try {
    const s = typeof value === "string" ? value : JSON.stringify(value);
    return s.length > 120 ? `${s.slice(0, 120)}…` : s;
  } catch {
    return String(value);
  }
}

/**
 * 数组下标行摘要：messages[0] / content 块 这种不展开也能看出是什么。
 * - 消息对象带 role → 显示 role（user/assistant/system/tool）
 * - content 是数组 → 显示各元素的 type（text/tool_use/thinking...）
 * - 元素 type 是 tool_use → 再显示工具名 name
 * - 块对象（带 type 字段，如 content 数组元素）→ 显示 type（tool_use 带 name）
 */
function arrayItemSummary(v: unknown): string {
  if (v === null || typeof v !== "object" || Array.isArray(v)) return "";
  const obj = v as Record<string, unknown>;
  const parts: string[] = [];
  const role = obj.role;
  if (typeof role === "string" && role) parts.push(role);
  const content = obj.content;
  if (Array.isArray(content)) {
    const types = content.map((c) => {
      if (c === null || typeof c !== "object") return "";
      const co = c as Record<string, unknown>;
      const t = co.type;
      if (typeof t === "string" && t === "tool_use") {
        const name = co.name;
        return typeof name === "string" && name
          ? `tool_use:${name}`
          : "tool_use";
      }
      return typeof t === "string" ? t : "";
    });
    const filtered = types.filter(Boolean);
    if (filtered.length > 0) {
      // 多个不同 type 用 · 连接；连续相同只留一个，避免 text text text 刷屏
      const dedup: string[] = [];
      for (const s of filtered) {
        if (dedup[dedup.length - 1] !== s) dedup.push(s);
      }
      parts.push(dedup.join(" · "));
    }
  }
  // 块对象（无 role，但有 type）：直接显示 type（tool_use 带 name）
  if (parts.length === 0) {
    const t = obj.type;
    if (typeof t === "string" && t === "tool_use") {
      const name = obj.name;
      return typeof name === "string" && name ? `tool_use:${name}` : "tool_use";
    }
    if (typeof t === "string" && t) return t;
  }
  return parts.join(" · ");
}

/**
 * 缓存命中率：cache_read / input。
 * 当前上游把 input_tokens 上报为**总输入**（含命中缓存的部分），
 * 所以命中率 = 命中读取 / 总输入。分母为 0（无输入）时返回 null，展示 "-"。
 */
function cacheHitRate(entry: {
  inputTokens: number;
  cacheReadTokens: number;
  cacheCreationTokens: number;
}): number | null {
  if (entry.inputTokens <= 0) return null;
  return (entry.cacheReadTokens / entry.inputTokens) * 100;
}

/** 命中率渲染：百分比 + 颜色（≥50 绿，≥20 黄，<20 红；null 显示 -） */
function CacheHitBadge({
  entry,
  className,
}: {
  entry: {
    inputTokens: number;
    cacheReadTokens: number;
    cacheCreationTokens: number;
  };
  className?: string;
}) {
  const rate = cacheHitRate(entry);
  if (rate === null) {
    return <span className={cn("text-muted-foreground/60", className)}>—</span>;
  }
  const color =
    rate >= 50
      ? "text-emerald-600 dark:text-emerald-400"
      : rate >= 20
        ? "text-amber-600 dark:text-amber-400"
        : "text-red-600 dark:text-red-400";
  return (
    <span className={cn("font-medium tabular-nums", color, className)}>
      {rate.toFixed(1)}%
    </span>
  );
}

/** 顶层 key 的状态：纯新增/纯删除/变更/相同/无比较（第一条） */
type KeyStatus = "added" | "removed" | "changed" | "same" | "noCompare";

/**
 * 深度相等比较，仅忽略 `cache_control` 字段的**删除**：
 * 上一条（prev）有 cache_control 而当前（curr）没有 → 视为无差异（缓存策略调整，
 * 非提示词内容变更）。其余情况（cache_control 新增、值变化、以及其他字段任何
 * 变化）都照常视为差异。
 */
function deepEqualIgnoringCacheControlRemoval(
  curr: unknown,
  prev: unknown,
): boolean {
  if (curr === prev) return true;
  if (
    curr === null ||
    prev === null ||
    typeof curr !== "object" ||
    typeof prev !== "object"
  )
    return curr === prev;
  if (Array.isArray(curr) !== Array.isArray(prev)) return false;
  if (Array.isArray(curr) && Array.isArray(prev)) {
    if (curr.length !== prev.length) return false;
    for (let i = 0; i < curr.length; i++) {
      if (!deepEqualIgnoringCacheControlRemoval(curr[i], prev[i])) return false;
    }
    return true;
  }
  const cObj = curr as Record<string, unknown>;
  const pObj = prev as Record<string, unknown>;
  const keys = new Set([...Object.keys(cObj), ...Object.keys(pObj)]);
  for (const k of keys) {
    // 仅当 cache_control 被删除（prev 有、curr 无）时忽略；其余情况照常比较
    if (k === "cache_control" && k in pObj && !(k in cObj)) continue;
    if (!(k in cObj) || !(k in pObj)) return false;
    if (!deepEqualIgnoringCacheControlRemoval(cObj[k], pObj[k])) return false;
  }
  return true;
}

/**
 * 容器（对象/数组）相对 prev 的状态：
 * - "same"：无差异
 * - "added"：只增不减、无修改（数组仅末尾追加 / 对象仅新增 key）
 * - "changed"：有删除或有修改
 * 忽略 cache_control 的删除。
 */
function containerStatus(
  curr: unknown,
  prev: unknown,
): "same" | "added" | "changed" {
  if (Array.isArray(curr) && Array.isArray(prev)) {
    if (curr.length < prev.length) return "changed";
    for (let i = 0; i < prev.length; i++) {
      if (!deepEqualIgnoringCacheControlRemoval(curr[i], prev[i]))
        return "changed";
    }
    if (curr.length > prev.length) return "added";
    return "same";
  }
  if (
    curr !== null &&
    prev !== null &&
    typeof curr === "object" &&
    typeof prev === "object" &&
    !Array.isArray(curr) &&
    !Array.isArray(prev)
  ) {
    const c = curr as Record<string, unknown>;
    const p = prev as Record<string, unknown>;
    const keys = new Set([...Object.keys(c), ...Object.keys(p)]);
    let removedOrModified = false;
    for (const k of keys) {
      if (k === "cache_control" && k in p && !(k in c)) continue;
      if (k in c && !(k in p)) continue; // 新增 key
      if (!(k in c) && k in p) {
        removedOrModified = true;
        break;
      }
      if (!deepEqualIgnoringCacheControlRemoval(c[k], p[k])) {
        removedOrModified = true;
        break;
      }
    }
    if (removedOrModified) return "changed";
    return [...keys].some((k) => k in c && !(k in p)) ? "added" : "same";
  }
  return deepEqualIgnoringCacheControlRemoval(curr, prev) ? "same" : "changed";
}

const statusClasses: Record<KeyStatus, string> = {
  added: "bg-emerald-500/10 text-emerald-600 dark:text-emerald-400",
  removed: "bg-red-500/10 text-red-600 dark:text-red-400",
  changed: "bg-amber-500/10 text-amber-600 dark:text-amber-400",
  same: "text-muted-foreground",
  noCompare: "text-muted-foreground",
};

const statusBadge: Record<KeyStatus, string> = {
  added: "bg-emerald-500/20 text-emerald-600 dark:text-emerald-400",
  removed: "bg-red-500/20 text-red-600 dark:text-red-400",
  changed: "bg-amber-500/20 text-amber-600 dark:text-amber-400",
  same: "bg-muted",
  noCompare: "bg-muted",
};

/**
 * 递归渲染一个 JSON 值：
 * - 对象 → 每个字段一行（key + 状态徽标），展开后递归
 * - 数组 → 每个元素一行（index + 状态徽标），展开后递归
 * - 标量 → 一行显示值
 * 每条都能点击展开看内容；没有 prevValue（无上一条）时所有行 status = noCompare。
 */
/** 全局单调递增的信号计数器（保证每次点击 key 都更大，跨节点比较可靠） */
let globalSignalKey = 0;

/** 父级"全展开/全折叠"下发的指令。key 每次变化触发一次强制展开/折叠。 */
interface ExpandSignal {
  mode: "expand" | "collapse";
  key: number;
}

function JsonTree({
  value,
  prevValue,
  label,
  depth,
  showSame,
  expandSignal,
  showAllChildren,
  path,
  persistedState,
  onToggle,
  parentHasCompare,
  defaultExpandAll,
  isArrayElement,
}: {
  value: unknown;
  prevValue: unknown;
  label: string;
  depth: number;
  showSame: boolean;
  /** 父级下发的子树展开/折叠指令（每个容器节点可覆盖） */
  expandSignal?: ExpandSignal;
  /** 父级是变更节点 → 子节点即使 same 也显示完整内容（用户点开变更节点期望看到全部） */
  showAllChildren?: boolean;
  /** 本节点的完整路径（如 ["messages","0","content"]），用于按记录持久化展开状态 */
  path: string[];
  /** 父级持久化的展开状态（path.join("/") → 是否展开；无记录 = undefined 走默认） */
  persistedState: Map<string, boolean>;
  /** 用户手动展开/折叠时回调父级持久化 */
  onToggle?: (path: string[], open: boolean) => void;
  /** 父级是否在比较（非第一条）。true 且 prevValue 缺失 → 该节点是"新增"而非"无比较" */
  parentHasCompare?: boolean;
  /** 强制整棵子树默认展开（tool_use 的 input 用；用户仍可手动折叠） */
  defaultExpandAll?: boolean;
  /** 本节点是数组的下标元素（父级是数组）。用于下标行显示 role/content 摘要 */
  isArrayElement?: boolean;
}) {
  const pathKey = path.join("/");
  const persistedOpen = persistedState.get(pathKey);
  const { t } = useTranslation();
  // 长文本叶子节点：是否展开完整内容（所有节点统一声明，保证 hooks 顺序稳定）
  const [expanded, setExpanded] = useState(false);
  // 复制反馈
  const [copied, setCopied] = useState(false);

  const copyText = async (text: string) => {
    try {
      await navigator.clipboard.writeText(text);
    } catch {
      const ta = document.createElement("textarea");
      ta.value = text;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      document.body.removeChild(ta);
    }
    setCopied(true);
    setTimeout(() => setCopied(false), 1200);
  };

  const isObject =
    value !== null && typeof value === "object" && !Array.isArray(value);
  const isArray = Array.isArray(value);
  const isContainer = isObject || isArray;
  const hasCompare = prevValue !== undefined;

  // 计算本节点状态
  let status: KeyStatus = "noCompare";
  if (value === undefined) {
    // 当前记录没有这个 key（上一条有）→ 已删除
    status = "removed";
  } else if (prevValue === undefined && parentHasCompare) {
    // 父级在比较（非第一条）且本路径上一条无值 → 新增
    status = "added";
  } else if (hasCompare) {
    if (isContainer) {
      // 容器：区分"纯新增"（只增不减、无修改 → added）与"变更"（有删除/修改 → changed）
      status = containerStatus(value, prevValue);
    } else {
      status =
        JSON.stringify(value) === JSON.stringify(prevValue)
          ? "same"
          : "changed";
    }
  }

  // 默认展开策略：
  // - 顶层（depth 0）始终展开
  // - 有变更的容器（changed/added/removed）展开，方便直接看到 diff
  // - 未变更的深层容器折叠，避免大数组（如 messages 785 项）撑爆 DOM
  // - 用户手动展开过的路径（persistedOpen）优先于默认策略
  // - defaultExpandAll（如 tool_use 的 input）强制所有子节点展开
  const [open, setOpen] = useState(() => {
    if (persistedOpen !== undefined) return persistedOpen;
    if (defaultExpandAll) return true;
    return (
      depth <= 0 || (isContainer && status !== "same" && status !== "noCompare")
    );
  });
  // 用户手动点击折叠/展开时，回调父级持久化该路径状态
  const toggle = () => {
    const next = !open;
    setOpen(next);
    onToggle?.(path, next);
  };
  // 本节点"全展开/全折叠"指令（点节点行旁的图标触发；key 全局递增保证每次点击都生效）
  const [localSignal, setLocalSignal] = useState<ExpandSignal | undefined>(
    undefined,
  );
  const dispatchLocal = (mode: "expand" | "collapse") => {
    globalSignalKey += 1;
    setLocalSignal({ mode, key: globalSignalKey });
    // 全展开/全折叠也应持久化本路径
    onToggle?.(path, mode === "expand");
  };
  // 子树是否"全部展开"（决定单个切换按钮的方向；初始=未全展开）
  const [childrenAllOpen, setChildrenAllOpen] = useState(false);
  const toggleAll = () => {
    const next = !childrenAllOpen;
    setChildrenAllOpen(next);
    dispatchLocal(next ? "expand" : "collapse");
  };
  // 父级指令 + 本节点指令合并：以 key 最新的为准（全局单调递增）
  const effectiveSignal =
    !localSignal || (expandSignal && expandSignal.key > localSignal.key)
      ? expandSignal
      : localSignal;
  // 收到指令时强制设置本容器 open（key 变化才执行）
  useEffect(() => {
    if (effectiveSignal) {
      setOpen(effectiveSignal.mode === "expand");
    }
  }, [effectiveSignal?.key]);

  // 标量：一行显示值；长字符串支持点击展开完整内容；均可 hover 复制
  if (!isContainer) {
    // 隐藏未变更的标量：仅当未开启"显示未变项"且父级也不是变更节点时
    if (status === "same" && !showSame && !showAllChildren) return null;
    // 已删除的 key：显示旧值；变更的 key：显示 旧值 → 新值
    const displayVal =
      status === "removed" && prevValue !== undefined ? prevValue : value;
    const isLongText =
      typeof displayVal === "string" && displayVal.length > 120;
    const badge = status !== "same" && status !== "noCompare" && (
      <span
        className={cn(
          "text-[9px] px-1 rounded uppercase mt-0.5",
          statusBadge[status],
        )}
      >
        {t(`sessionLogs.diff.${status}`, { defaultValue: status })}
      </span>
    );
    // 变更时的旧值 → 新值对比
    const changeCompare =
      status === "changed" && prevValue !== undefined ? (
        <span className="block text-[10px] text-muted-foreground/80">
          <span className="line-through opacity-70">
            {shortPreview(prevValue)}
          </span>
          <span className="mx-1">→</span>
          <span>{shortPreview(value)}</span>
        </span>
      ) : null;
    const copyBtn = (
      <button
        type="button"
        title={t("sessionLogs.copyText", { defaultValue: "复制此文本" })}
        onClick={() => void copyText(String(displayVal))}
        className={cn(
          "shrink-0 opacity-0 group-hover:opacity-100 transition-opacity",
          "text-muted-foreground hover:text-foreground",
        )}
      >
        {copied ? <Check className="size-3" /> : <Copy className="size-3" />}
      </button>
    );
    // 长文本：收起时显示短预览，展开时是纯文本（可鼠标选中复制其中一部分）。
    // 展开后全文自然显示，跟随页面滚动阅读；双击文本任意位置即可收起（无需滚回顶部找按钮）。
    if (isLongText) {
      return (
        <div className="group py-0.5 px-1">
          <div className="flex items-start gap-1.5">
            <span className={cn("font-mono text-xs", statusClasses[status])}>
              <span className="text-muted-foreground/70">{label}: </span>
              {expanded ? (
                <span
                  className="whitespace-pre-wrap break-all text-foreground select-text"
                  onDoubleClick={() => setExpanded(false)}
                >
                  {displayVal}
                </span>
              ) : (
                <span className="text-foreground">
                  {shortPreview(displayVal)}
                </span>
              )}
            </span>
            <span className="mt-0.5 flex items-center gap-1 shrink-0">
              <button
                type="button"
                className="text-muted-foreground hover:text-foreground text-[10px] underline"
                onClick={() => setExpanded((v) => !v)}
              >
                {expanded
                  ? t("sessionLogs.collapse", { defaultValue: "收起" })
                  : t("sessionLogs.expandFull", { defaultValue: "展开全部" })}
              </button>
              {copyBtn}
            </span>
            {badge}
          </div>
          {changeCompare}
        </div>
      );
    }
    return (
      <div className="group py-0.5 px-1 rounded">
        <div className="flex items-start gap-1.5">
          <span className={cn("font-mono text-xs", statusClasses[status])}>
            <span className="text-muted-foreground/70">{label}: </span>
            {status === "removed" ? (
              <span className="line-through opacity-80">
                {shortPreview(displayVal)}
              </span>
            ) : (
              <span>{shortPreview(displayVal)}</span>
            )}
          </span>
          <span className="mt-0.5">{copyBtn}</span>
          {badge}
        </div>
        {changeCompare}
      </div>
    );
  }

  // 容器：可折叠。遍历的 key 要包含上一条有、当前无的（用于展示被删除的子节点）
  const containerKeys = (() => {
    if (isArray) {
      const vArr = value as unknown[];
      const pArr = (Array.isArray(prevValue) ? prevValue : []) as unknown[];
      const maxLen = Math.max(vArr.length, pArr.length);
      return Array.from({ length: maxLen }, (_, i) => String(i));
    }
    const vObj = (value ?? {}) as Record<string, unknown>;
    const pObj =
      prevValue && typeof prevValue === "object" && !Array.isArray(prevValue)
        ? (prevValue as Record<string, unknown>)
        : {};
    return [
      ...new Set([...Object.keys(vObj), ...Object.keys(pObj)]),
      // 仅过滤"被删除"的 cache_control（prev 有、curr 无）：缓存策略调整非内容变更，
      // 不展示其移除节点；新增/值变化仍正常展示。
    ].filter((k) => !(k === "cache_control" && k in pObj && !(k in vObj)));
  })();

  return (
    <div>
      <div className="group flex items-center">
        <button
          type="button"
          onClick={toggle}
          className={cn(
            "w-full flex items-center gap-2 px-1 py-0.5 rounded font-mono text-xs text-left hover:bg-muted/40",
            statusClasses[status],
          )}
        >
          {open ? (
            <ChevronDown className="size-3 shrink-0" />
          ) : (
            <ChevronRight className="size-3 shrink-0" />
          )}
          <span className="font-medium">
            {label}
            {isArray ? ` [${(value as unknown[]).length}]` : ""}
          </span>
          {/* 数组下标行摘要：messages[i] 不展开也能看到 role / content type / tool 名 */}
          {isArrayElement &&
            (() => {
              const summary = arrayItemSummary(value);
              return summary ? (
                <span className="ml-1 font-sans text-[10px] text-muted-foreground/80 truncate">
                  {summary}
                </span>
              ) : null;
            })()}
          {status !== "same" && status !== "noCompare" && (
            <span
              className={cn(
                "text-[9px] px-1 rounded uppercase",
                statusBadge[status],
              )}
            >
              {t(`sessionLogs.diff.${status}`, { defaultValue: status })}
            </span>
          )}
          {/* 子树全展开/全折叠：单个按钮，悬浮在 key 右侧显示；点击后方向切换 */}
          <span
            className={cn(
              "shrink-0 ml-1 text-muted-foreground/60",
              "opacity-0 group-hover:opacity-100 transition-opacity",
            )}
          >
            <button
              type="button"
              title={
                childrenAllOpen
                  ? t("sessionLogs.collapseAll", {
                      defaultValue: "折叠所有子节点",
                    })
                  : t("sessionLogs.expandAll", {
                      defaultValue: "展开所有子节点",
                    })
              }
              onClick={(e) => {
                e.stopPropagation();
                toggleAll();
              }}
              className="text-muted-foreground hover:text-foreground"
            >
              {childrenAllOpen ? (
                <ChevronsUp className="size-3.5" />
              ) : (
                <ChevronsDown className="size-3.5" />
              )}
            </button>
          </span>
        </button>
      </div>
      {open && (
        <div className="ml-4 border-l pl-2 space-y-0.5">
          {containerKeys.length === 0 && (
            <div className="text-xs text-muted-foreground pl-1">∅</div>
          )}
          {containerKeys.map((k, idx) => {
            const v = isArray
              ? (value as unknown[])[idx]
              : (value as Record<string, unknown>)[k];
            const p = (() => {
              if (!hasCompare) return undefined;
              if (isArray && Array.isArray(prevValue)) return prevValue[idx];
              if (
                !isArray &&
                typeof prevValue === "object" &&
                prevValue !== null
              ) {
                return (prevValue as Record<string, unknown>)[k];
              }
              return undefined;
            })();
            return (
              <JsonTree
                key={`${k}-${idx}`}
                label={isArray ? `${idx}` : k}
                value={v}
                prevValue={p}
                depth={depth + 1}
                showSame={showSame}
                expandSignal={effectiveSignal}
                showAllChildren={
                  showAllChildren ||
                  open ||
                  status === "added" ||
                  status === "removed" ||
                  status === "changed"
                }
                path={[...path, isArray ? `${idx}` : k]}
                persistedState={persistedState}
                onToggle={onToggle}
                parentHasCompare={hasCompare}
                defaultExpandAll={defaultExpandAll}
                isArrayElement={isArray}
              />
            );
          })}
        </div>
      )}
    </div>
  );
}

// ============================================================================
// 响应区：按 index 顺序渲染响应块（type 无关），支持分块展示 / 原始文本
// ============================================================================

/** 取块的 content_block 内容（兼容新旧字段名：contentBlock / content_block）。 */
function blockContentOf(block: ResponseBlock): Record<string, unknown> {
  return (
    (block.contentBlock as Record<string, unknown>) ??
    ((block as unknown as Record<string, unknown>).content_block as
      | Record<string, unknown>
      | undefined) ??
    {}
  );
}

/** 把块内容按 type 拼接成展示文本。type 无关的累积结果在这里按类型取字段。 */
function assembleBlockText(block: ResponseBlock): string {
  const type = block.type;
  const contentBlock = blockContentOf(block);
  // 从 content_block_start 里取已就位的字段（text/thinking 块有时 start 即带全文）
  const staticText =
    (type === "text" && typeof contentBlock.text === "string"
      ? contentBlock.text
      : "") ||
    (type === "thinking" && typeof contentBlock.thinking === "string"
      ? contentBlock.thinking
      : "") ||
    "";
  // 从 deltas 里拼接增量
  const parts: string[] = [];
  for (const d of block.deltas ?? []) {
    const dt = (d as Record<string, unknown>).type as string | undefined;
    if (
      dt === "text_delta" &&
      typeof (d as Record<string, unknown>).text === "string"
    ) {
      parts.push((d as Record<string, unknown>).text as string);
    } else if (
      dt === "thinking_delta" &&
      typeof (d as Record<string, unknown>).thinking === "string"
    ) {
      parts.push((d as Record<string, unknown>).thinking as string);
    } else if (
      dt === "input_json_delta" &&
      typeof (d as Record<string, unknown>).partial_json === "string"
    ) {
      parts.push((d as Record<string, unknown>).partial_json as string);
    }
  }
  return staticText + parts.join("");
}

/** 拼接 tool_use 的 input JSON：静态 input + 所有 input_json_delta 的 partial_json。 */
function assembleToolInput(block: ResponseBlock): unknown {
  const contentBlock = blockContentOf(block);
  if (
    contentBlock.input &&
    Object.keys(contentBlock.input as object).length > 0
  ) {
    return contentBlock.input;
  }
  let raw = "";
  for (const d of block.deltas ?? []) {
    const dd = d as Record<string, unknown>;
    if (dd.type === "input_json_delta" && typeof dd.partial_json === "string") {
      raw += dd.partial_json as string;
    }
  }
  if (!raw) return contentBlock.input ?? {};
  try {
    return JSON.parse(raw);
  } catch {
    return raw; // 无法解析（中断的 JSON 碎片）→ 展示原始文本
  }
}

/** 块原始 JSON 的两种视图：JsonTree 树 / 原始文本（可一键复制）。 */
function BlockRawJson({
  block,
  t,
}: {
  block: ResponseBlock;
  t: (k: string, o?: Record<string, unknown>) => string;
}) {
  const [view, setView] = useState<"tree" | "text">("tree");
  const [copied, setCopied] = useState(false);

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(JSON.stringify(block, null, 2));
    } catch {
      const ta = document.createElement("textarea");
      ta.value = JSON.stringify(block, null, 2);
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      document.body.removeChild(ta);
    }
    setCopied(true);
    setTimeout(() => setCopied(false), 1500);
  };

  return (
    <div>
      <div className="flex items-center gap-2">
        <div className="flex items-center gap-0.5 rounded border p-0.5">
          <button
            type="button"
            onClick={() => setView("tree")}
            className={cn(
              "px-1.5 py-0.5 text-[10px] rounded transition-colors",
              view === "tree"
                ? "bg-primary/10 text-primary"
                : "text-muted-foreground hover:text-foreground",
            )}
          >
            {t("sessionLogs.response.rawTree", { defaultValue: "树" })}
          </button>
          <button
            type="button"
            onClick={() => setView("text")}
            className={cn(
              "px-1.5 py-0.5 text-[10px] rounded transition-colors",
              view === "text"
                ? "bg-primary/10 text-primary"
                : "text-muted-foreground hover:text-foreground",
            )}
          >
            {t("sessionLogs.response.rawText", { defaultValue: "文本" })}
          </button>
        </div>
        <button
          type="button"
          onClick={() => void copy()}
          className="text-[10px] text-muted-foreground hover:text-foreground underline underline-offset-2"
        >
          {copied ? (
            <Check className="size-3 inline-block mr-0.5" />
          ) : (
            <Copy className="size-3 inline-block mr-0.5" />
          )}
          {copied
            ? t("sessionLogs.copied", { defaultValue: "已复制" })
            : t("sessionLogs.response.copyBlockJson", {
                defaultValue: "复制 JSON",
              })}
        </button>
      </div>
      {view === "tree" ? (
        <div className="mt-1 rounded bg-background/60 p-2 overflow-x-auto">
          <JsonTree
            value={block as unknown as Record<string, unknown>}
            prevValue={undefined}
            label={`block[${block.index}]`}
            depth={1}
            showSame
            path={[`block-${block.index}`]}
            persistedState={new Map()}
            parentHasCompare={false}
          />
        </div>
      ) : (
        <pre className="mt-1 rounded bg-background/60 p-2 max-h-[320px] overflow-auto text-[11px] leading-relaxed select-text whitespace-pre-wrap break-words text-muted-foreground">
          {JSON.stringify(block, null, 2)}
        </pre>
      )}
    </div>
  );
}

/** 单块渲染。interrupted = 只有 start 没有 stop（异常中断/截断）。 */
function ResponseBlockItem({
  block,
  t,
}: {
  block: ResponseBlock;
  t: (k: string, o?: Record<string, unknown>) => string;
}) {
  const [open, setOpen] = useState(block.type === "tool_use"); // tool_use 默认展开，其余折叠
  const [showRaw, setShowRaw] = useState(false);
  const type = block.type;
  const interrupted = !block.complete;
  const contentBlock = blockContentOf(block);

  if (type === "tool_use") {
    const toolName =
      (contentBlock.name as string) ||
      (contentBlock.id as string) ||
      t("sessionLogs.response.unknownTool", { defaultValue: "工具" });
    const input = assembleToolInput(block);
    return (
      <div className="rounded-md border bg-muted/20">
        <button
          type="button"
          onClick={() => setOpen((v) => !v)}
          className="w-full flex items-center gap-2 px-3 py-1.5 text-left"
        >
          <span className="text-[10px] font-mono text-muted-foreground shrink-0">
            #{block.index}
          </span>
          <ChevronRight
            className={cn(
              "size-3.5 shrink-0 text-muted-foreground transition-transform",
              open && "rotate-90",
            )}
          />
          <span className="text-xs font-medium shrink-0">tool_use</span>
          <span className="text-xs text-muted-foreground truncate">
            {toolName}
          </span>
          {interrupted && (
            <Badge variant="destructive" className="text-[10px] shrink-0">
              {t("sessionLogs.response.interrupted", {
                defaultValue: "未完整接收",
              })}
            </Badge>
          )}
        </button>
        {open && (
          <div className="px-3 pb-2 space-y-1">
            <div className="text-[11px] text-muted-foreground">
              {t("sessionLogs.response.toolInput", { defaultValue: "input" })}
            </div>
            <div className="rounded bg-background/60 p-2 overflow-x-auto">
              <JsonTree
                value={input}
                prevValue={undefined}
                label="input"
                depth={1}
                showSame
                path={["input"]}
                persistedState={new Map()}
                parentHasCompare={false}
                defaultExpandAll
              />
            </div>
          </div>
        )}
        <div className="border-t px-3 py-1">
          <button
            type="button"
            onClick={() => setShowRaw((v) => !v)}
            className="text-[10px] text-muted-foreground hover:text-foreground underline underline-offset-2"
          >
            {showRaw
              ? t("sessionLogs.response.hideRaw", {
                  defaultValue: "收起原始 JSON",
                })
              : t("sessionLogs.response.showRaw", {
                  defaultValue: "查看原始 JSON",
                })}
          </button>
          {showRaw && (
            <div className="mt-1">
              <BlockRawJson block={block} t={t} />
            </div>
          )}
        </div>
      </div>
    );
  }

  if (type === "thinking") {
    const text = assembleBlockText(block);
    return (
      <div className="rounded-md border bg-muted/10">
        <button
          type="button"
          onClick={() => setOpen((v) => !v)}
          className="w-full flex items-center gap-2 px-3 py-1.5 text-left"
        >
          <span className="text-[10px] font-mono text-muted-foreground shrink-0">
            #{block.index}
          </span>
          <ChevronRight
            className={cn(
              "size-3.5 shrink-0 text-muted-foreground transition-transform",
              open && "rotate-90",
            )}
          />
          <span className="text-xs font-medium italic text-muted-foreground shrink-0">
            thinking
          </span>
          {interrupted && (
            <Badge variant="destructive" className="text-[10px] shrink-0">
              {t("sessionLogs.response.interrupted", {
                defaultValue: "未完整接收",
              })}
            </Badge>
          )}
        </button>
        {open && text && (
          <div className="px-3 pb-2">
            <p className="text-[11px] leading-relaxed text-muted-foreground select-text whitespace-pre-wrap">
              {text}
            </p>
          </div>
        )}
        <div className="border-t px-3 py-1">
          <button
            type="button"
            onClick={() => setShowRaw((v) => !v)}
            className="text-[10px] text-muted-foreground hover:text-foreground underline underline-offset-2"
          >
            {showRaw
              ? t("sessionLogs.response.hideRaw", {
                  defaultValue: "收起原始 JSON",
                })
              : t("sessionLogs.response.showRaw", {
                  defaultValue: "查看原始 JSON",
                })}
          </button>
          {showRaw && (
            <div className="mt-1">
              <BlockRawJson block={block} t={t} />
            </div>
          )}
        </div>
      </div>
    );
  }

  // text 及其他类型（redacted_thinking 等）：直接展示文本，可选中/复制
  const text = assembleBlockText(block);
  return (
    <div className="rounded-md border bg-muted/20">
      <div className="flex items-center gap-2 px-3 py-1.5">
        <span className="text-[10px] font-mono text-muted-foreground shrink-0">
          #{block.index}
        </span>
        <span className="text-xs font-medium shrink-0">{type || "text"}</span>
        {interrupted && (
          <Badge variant="destructive" className="text-[10px] shrink-0">
            {t("sessionLogs.response.interrupted", {
              defaultValue: "未完整接收",
            })}
          </Badge>
        )}
      </div>
      {text && (
        <p className="px-3 pb-2 text-[13px] leading-relaxed select-text whitespace-pre-wrap break-words">
          {text}
        </p>
      )}
      <div className="border-t px-3 py-1">
        <button
          type="button"
          onClick={() => setShowRaw((v) => !v)}
          className="text-[10px] text-muted-foreground hover:text-foreground underline underline-offset-2"
        >
          {showRaw
            ? t("sessionLogs.response.hideRaw", {
                defaultValue: "收起原始 JSON",
              })
            : t("sessionLogs.response.showRaw", {
                defaultValue: "查看原始 JSON",
              })}
        </button>
        {showRaw && (
          <div className="mt-1">
            <BlockRawJson block={block} t={t} />
          </div>
        )}
      </div>
    </div>
  );
}

/** 响应区主体：分块展示 / 原始文本两个 tab。 */
function ResponseSection({
  detail,
  t,
}: {
  detail: RequestLogDetail;
  t: (k: string, o?: Record<string, unknown>) => string;
}) {
  const [tab, setTab] = useState<"blocks" | "raw">("blocks");
  const [copied, setCopied] = useState(false);
  const envelope = useMemo(
    () => parseResponseBlocks(detail.responseBlocks),
    [detail.responseBlocks],
  );
  const blocks = envelope?.blocks ?? [];
  const streamComplete = envelope?.complete ?? true;

  const copyRaw = async () => {
    if (!detail.responseBody) return;
    try {
      await navigator.clipboard.writeText(detail.responseBody);
    } catch {
      const ta = document.createElement("textarea");
      ta.value = detail.responseBody;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      document.body.removeChild(ta);
    }
    setCopied(true);
    setTimeout(() => setCopied(false), 1500);
  };

  // 无响应记录
  if (!detail.responseBody && !detail.responseBlocks) {
    return (
      <div className="flex items-center gap-2 text-xs text-muted-foreground">
        <Info className="size-3.5" />
        {t("sessionLogs.response.none", {
          defaultValue:
            "该请求未记录响应（非流式、未启用记录，或响应体超限）。",
        })}
      </div>
    );
  }

  return (
    <div className="space-y-2">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-1 rounded-md border p-0.5">
          <button
            type="button"
            onClick={() => setTab("blocks")}
            className={cn(
              "px-2 py-0.5 text-[11px] rounded transition-colors",
              tab === "blocks"
                ? "bg-primary/10 text-primary"
                : "text-muted-foreground hover:text-foreground",
            )}
          >
            {t("sessionLogs.response.blocksTab", { defaultValue: "分块展示" })}
          </button>
          <button
            type="button"
            onClick={() => setTab("raw")}
            className={cn(
              "px-2 py-0.5 text-[11px] rounded transition-colors",
              tab === "raw"
                ? "bg-primary/10 text-primary"
                : "text-muted-foreground hover:text-foreground",
            )}
          >
            {t("sessionLogs.response.rawTab", { defaultValue: "原始文本" })}
          </button>
        </div>
        <Button
          variant="outline"
          size="sm"
          onClick={() => void copyRaw()}
          className="gap-1.5"
        >
          {copied ? (
            <Check className="size-3.5" />
          ) : (
            <Copy className="size-3.5" />
          )}
          {copied
            ? t("sessionLogs.copied", { defaultValue: "已复制" })
            : t("sessionLogs.response.copyRaw", {
                defaultValue: "复制原始响应",
              })}
        </Button>
      </div>

      {/* 请求级中断横幅 */}
      {!streamComplete && blocks.length > 0 && (
        <div className="flex items-center gap-2 rounded-md border border-destructive/40 bg-destructive/5 px-3 py-2 text-xs text-destructive">
          <Info className="size-3.5 shrink-0" />
          {t("sessionLogs.response.streamInterrupted", {
            defaultValue: "响应未完整接收（流中断），已记录的部分如下。",
          })}
        </div>
      )}

      {tab === "raw" ? (
        <div className="rounded-md border bg-muted/30 p-2">
          <pre className="max-h-[480px] overflow-auto text-[11px] leading-relaxed select-text whitespace-pre-wrap break-words text-muted-foreground">
            {detail.responseBody ?? ""}
          </pre>
        </div>
      ) : blocks.length === 0 ? (
        <div className="flex items-center gap-2 text-xs text-muted-foreground">
          <Info className="size-3.5" />
          {t("sessionLogs.response.noBlocks", {
            defaultValue: "响应无内容块（可能为空响应）。",
          })}
        </div>
      ) : (
        <div className="space-y-1.5">
          {blocks.map((b) => (
            <ResponseBlockItem key={b.index} block={b} t={t} />
          ))}
        </div>
      )}
    </div>
  );
}

interface SessionRequestLogsPageProps {
  sessionId: string;
  /** 会话标题（从会话管理页传入，展示在顶部） */
  sessionTitle?: string;
  onBack: () => void;
}

export function SessionRequestLogsPage({
  sessionId,
  sessionTitle,
  onBack,
}: SessionRequestLogsPageProps) {
  const { t } = useTranslation();
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [showSame, setShowSame] = useState(false);
  // 详情面板大 tab：请求（默认） / 响应
  const [detailTab, setDetailTab] = useState<"request" | "response">("request");
  // 展开状态持久化：按记录（requestId）记录用户手动展开/折叠的路径。
  // 切走再切回同一记录时恢复，避免"展开的行折叠了"。
  const [expandedByRecord, setExpandedByRecord] = useState<
    Record<string, Map<string, boolean>>
  >({});

  const togglePath = (requestId: string, path: string[], open: boolean) => {
    const key = path.join("/");
    setExpandedByRecord((prev) => {
      const next = { ...prev };
      const record = new Map(next[requestId] ?? []);
      record.set(key, open);
      next[requestId] = record;
      return next;
    });
  };

  // 当前记录的展开状态（供 JsonTree 初始展开判断）
  const currentExpanded = selectedId
    ? (expandedByRecord[selectedId] ?? new Map())
    : new Map();

  const {
    data: entries = [],
    isLoading: loadingList,
    isFetching: fetchingList,
    error: listError,
    refetch: refetchList,
  } = useQuery({
    queryKey: ["requestLogs", "session", sessionId],
    queryFn: () => requestLogsApi.listBySession(sessionId),
    staleTime: 10_000,
  });

  const { data: detail } = useQuery({
    queryKey: ["requestLogs", "detail", selectedId],
    queryFn: () =>
      selectedId ? requestLogsApi.getDetail(selectedId) : Promise.resolve(null),
    enabled: Boolean(selectedId),
    staleTime: 30_000,
  });

  // 上一条 = 比当前记录更早的那条（列表按时间倒序，index+1 即更早）。
  // selectedIndex 为 0（最新）时也要取 entries[1]，只有真正没有更早记录
  // （index 已是最末尾）才视为"无上一条"。
  const selectedIndex = entries.findIndex((e) => e.requestId === selectedId);
  const prevEntry =
    selectedIndex >= 0 && selectedIndex + 1 < entries.length
      ? entries[selectedIndex + 1]
      : undefined;

  const { data: prevDetail } = useQuery({
    queryKey: ["requestLogs", "detail", prevEntry?.requestId],
    queryFn: () =>
      prevEntry
        ? requestLogsApi.getDetail(prevEntry.requestId)
        : Promise.resolve(null),
    enabled: Boolean(prevEntry),
    staleTime: 30_000,
  });

  // 默认选中列表第一条（最新），列表变化时保持有效选择
  useEffect(() => {
    if (entries.length === 0) {
      setSelectedId(null);
    } else if (
      !selectedId ||
      !entries.some((e) => e.requestId === selectedId)
    ) {
      setSelectedId(entries[0].requestId);
    }
  }, [entries, selectedId]);

  const currJson = useMemo(
    () => (detail ? parseBody(detail.body) : undefined),
    [detail],
  );
  const prevJson = useMemo(
    () => (prevDetail ? parseBody(prevDetail.body) : undefined),
    [prevDetail],
  );

  // 元数据对象（仅当前值，不做 diff，放请求体下方展示）
  const currMetaObj = useMemo(
    () => (detail ? metaValue(detail) : undefined),
    [detail],
  );

  // body 顶层 key：每个 key 一个 {key, curr, prev}，供 JsonTree 渲染。
  // 上一条有、当前无的 key 也保留（curr=undefined）→ 显示"已删除"。
  const topLevelDiffTrees = useMemo(() => {
    if (!currJson && !prevJson) return [];
    const currObj =
      currJson && typeof currJson === "object" && !Array.isArray(currJson)
        ? (currJson as Record<string, unknown>)
        : {};
    const prevObj =
      prevJson && typeof prevJson === "object" && !Array.isArray(prevJson)
        ? (prevJson as Record<string, unknown>)
        : {};
    const keys = new Set([...Object.keys(currObj), ...Object.keys(prevObj)]);
    // 优先排有变更的 key 在前
    const entries = [...keys].map((k) => ({
      key: k,
      curr: currObj[k],
      prev: prevObj[k],
    }));
    entries.sort((a, b) => {
      const aSame =
        a.prev === undefined
          ? a.curr === undefined
          : deepEqualIgnoringCacheControlRemoval(a.curr, a.prev);
      const bSame =
        b.prev === undefined
          ? b.curr === undefined
          : deepEqualIgnoringCacheControlRemoval(b.curr, b.prev);
      if (aSame !== bSame) return aSame ? 1 : -1;
      return a.key.localeCompare(b.key);
    });
    return entries;
  }, [currJson, prevJson]);

  const copyBody = async () => {
    if (!detail?.body) return;
    try {
      await navigator.clipboard.writeText(detail.body);
    } catch {
      // fallback（Tauri webview 环境通常支持 clipboard API）
      const ta = document.createElement("textarea");
      ta.value = detail.body;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      document.body.removeChild(ta);
    }
    setCopied(true);
    setTimeout(() => setCopied(false), 1500);
  };
  const [copied, setCopied] = useState(false);

  const hasBody = Boolean(detail?.body);
  // 变更数 = 顶层 body key 中"真正变更"（删除/修改）的个数；纯新增（added）不算变更
  const diffCount = topLevelDiffTrees.filter((t) => {
    if (t.curr === undefined && t.prev === undefined) return false;
    if (t.curr === undefined || t.prev === undefined) {
      // 一侧不存在：prev 有 curr 无 → 删除（算变更）；curr 有 prev 无 → 新增（不算）
      return t.prev !== undefined;
    }
    return containerStatus(t.curr, t.prev) === "changed";
  }).length;

  return (
    <div className="flex-1 min-h-0 overflow-hidden flex flex-col px-6 pt-4 pb-4 gap-4">
      {/* 顶部标题栏 */}
      <div className="flex items-center justify-between shrink-0">
        <div className="flex items-center gap-3 min-w-0">
          <Button
            variant="ghost"
            size="sm"
            onClick={onBack}
            className="gap-1.5 shrink-0"
          >
            <ArrowLeft className="size-4" />
            {t("sessionLogs.back", { defaultValue: "返回" })}
          </Button>
          <div className="flex items-center gap-2 min-w-0">
            <FileSearch className="size-4 text-muted-foreground shrink-0" />
            <div className="flex flex-col min-w-0">
              <h2 className="text-base font-bold leading-tight flex items-center gap-2">
                {sessionTitle ? (
                  <span className="truncate max-w-[360px]">{sessionTitle}</span>
                ) : (
                  t("sessionLogs.title", { defaultValue: "会话请求记录" })
                )}
              </h2>
              <span className="text-[11px] font-mono text-muted-foreground/70 leading-tight">
                {t("sessionLogs.sessionIdLabel", { defaultValue: "session" })}:{" "}
                {sessionId}
              </span>
            </div>
          </div>
        </div>
        <div className="flex items-center gap-2 shrink-0">
          <Button
            variant={showSame ? "secondary" : "outline"}
            size="sm"
            onClick={() => setShowSame((v) => !v)}
          >
            {t("sessionLogs.showSame", { defaultValue: "显示未变项" })}
          </Button>
        </div>
      </div>

      {loadingList ? (
        <div className="flex-1 flex items-center justify-center text-muted-foreground gap-2">
          <Loader2 className="size-4 animate-spin" />
          {t("sessionLogs.loading", { defaultValue: "加载中..." })}
        </div>
      ) : listError || entries.length === 0 ? (
        <div className="flex-1 flex flex-col items-center justify-center text-muted-foreground gap-2">
          <XCircle className="size-8" />
          <span>
            {listError
              ? t("sessionLogs.loadFailed", { defaultValue: "加载失败" })
              : t("sessionLogs.empty", {
                  defaultValue: "该会话暂无请求记录（未开启记录，或尚未请求）",
                })}
          </span>
        </div>
      ) : (
        <div className="flex-1 min-h-0 grid gap-4 md:grid-cols-[360px_1fr]">
          {/* 左：记录列表 */}
          <Card className="flex flex-col flex-1 min-h-0 overflow-hidden">
            <CardHeader className="py-3 px-4 border-b shrink-0 flex-row items-center justify-between space-y-0">
              <CardTitle className="text-sm">
                {t("sessionLogs.listTitle", {
                  defaultValue: `请求记录（${entries.length}）`,
                  count: entries.length,
                })}
              </CardTitle>
              <Button
                variant="ghost"
                size="icon"
                className="size-7 shrink-0"
                onClick={() => void refetchList()}
                disabled={fetchingList}
                title={t("sessionLogs.refresh", { defaultValue: "刷新记录" })}
              >
                {fetchingList ? (
                  <Loader2 className="size-3.5 animate-spin" />
                ) : (
                  <RefreshCw className="size-3.5" />
                )}
              </Button>
            </CardHeader>
            <ScrollArea className="flex-1 min-h-0">
              <div className="p-2 space-y-1">
                {entries.map((entry) => {
                  const selected = entry.requestId === selectedId;
                  return (
                    <button
                      key={entry.requestId}
                      type="button"
                      onClick={() => setSelectedId(entry.requestId)}
                      className={cn(
                        "w-full text-left px-3 py-2 rounded-md border transition-colors",
                        selected
                          ? "bg-primary/10 border-primary/30"
                          : "hover:bg-muted/70 border-transparent",
                      )}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="text-xs font-medium truncate">
                          {new Date(entry.createdAt * 1000).toLocaleString()}
                        </span>
                        <div className="flex items-center gap-2 shrink-0">
                          <CacheHitBadge entry={entry} />
                          <Badge
                            variant={
                              entry.statusCode >= 400
                                ? "destructive"
                                : "secondary"
                            }
                            className="text-[10px] shrink-0"
                          >
                            {entry.statusCode}
                          </Badge>
                        </div>
                      </div>
                      <div className="flex items-center gap-1.5 mt-1 text-[11px] text-muted-foreground truncate">
                        <span>{entry.model || "—"}</span>
                        <span className="opacity-50">·</span>
                        <span
                          title={`总输入 ${entry.inputTokens} - 命中 ${entry.cacheReadTokens}`}
                        >
                          ↓
                          {Math.max(
                            0,
                            entry.inputTokens - entry.cacheReadTokens,
                          )}
                        </span>
                        <span>↑{entry.outputTokens}</span>
                        <span>⟳{entry.cacheReadTokens}</span>
                        {entry.errorMessage && (
                          <span className="text-destructive truncate">
                            ⚠ {entry.errorMessage}
                          </span>
                        )}
                      </div>
                    </button>
                  );
                })}
              </div>
            </ScrollArea>
          </Card>

          {/* 右：详情 */}
          <Card className="flex flex-col flex-1 min-h-0 overflow-hidden">
            {!detail ? (
              <CardContent className="flex-1 flex items-center justify-center text-muted-foreground gap-2">
                <Loader2 className="size-4 animate-spin" />
                {t("sessionLogs.loadingDetail", {
                  defaultValue: "加载详情...",
                })}
              </CardContent>
            ) : (
              <>
                <CardHeader className="py-3 px-4 border-b shrink-0 flex-row items-center justify-between space-y-0">
                  <div className="flex items-center gap-2 min-w-0">
                    <CardTitle className="text-sm truncate">
                      {new Date(detail.createdAt * 1000).toLocaleString()}
                    </CardTitle>
                    {diffCount > 0 && (
                      <Badge variant="outline" className="text-[10px] shrink-0">
                        {t("sessionLogs.diffCount", {
                          defaultValue: `{{count}} 处变更`,
                          count: diffCount,
                        })}
                      </Badge>
                    )}
                  </div>
                  <div className="flex items-center gap-2 shrink-0">
                    {hasBody && (
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={() => void copyBody()}
                        className="gap-1.5"
                      >
                        {copied ? (
                          <Check className="size-3.5" />
                        ) : (
                          <Copy className="size-3.5" />
                        )}
                        {copied
                          ? t("sessionLogs.copied", { defaultValue: "已复制" })
                          : t("sessionLogs.copyBody", {
                              defaultValue: "复制 Body",
                            })}
                      </Button>
                    )}
                  </div>
                </CardHeader>

                {/* 元数据摘要 */}
                <div className="px-4 py-2 border-b flex flex-wrap gap-x-4 gap-y-1 text-[11px] text-muted-foreground">
                  <span className="flex items-center gap-1">
                    {t("sessionLogs.meta.hitRate", {
                      defaultValue: "缓存命中率",
                    })}
                    :
                    <CacheHitBadge entry={detail} />
                  </span>
                  <span>
                    {t("sessionLogs.meta.miss", { defaultValue: "未命中" })}:{" "}
                    {Math.max(0, detail.inputTokens - detail.cacheReadTokens)}
                  </span>
                  <span>
                    {t("sessionLogs.meta.input", { defaultValue: "总输入" })}:{" "}
                    {detail.inputTokens}
                  </span>
                  <span>
                    {t("sessionLogs.meta.output", { defaultValue: "输出" })}:{" "}
                    {detail.outputTokens}
                  </span>
                  <span>
                    {t("sessionLogs.meta.cacheRead", {
                      defaultValue: "缓存读取",
                    })}
                    : {detail.cacheReadTokens}
                  </span>
                  <span>
                    {t("sessionLogs.meta.cacheWrite", {
                      defaultValue: "缓存写入",
                    })}
                    : {detail.cacheCreationTokens}
                  </span>
                  <span>
                    {t("sessionLogs.meta.latency", { defaultValue: "延迟" })}:{" "}
                    {detail.latencyMs}ms
                  </span>
                  {detail.rawSize > 0 && (
                    <span>
                      {t("sessionLogs.meta.size", { defaultValue: "Body" })}:{" "}
                      {formatBytes(detail.rawSize)}
                    </span>
                  )}
                  {detail.errorMessage && (
                    <span className="text-destructive">
                      ⚠ {detail.errorMessage}
                    </span>
                  )}
                </div>

                {/* 大 tab：请求 / 响应 */}
                <div className="px-4 pt-2 flex items-center gap-1 border-b">
                  <button
                    type="button"
                    onClick={() => setDetailTab("request")}
                    className={cn(
                      "px-3 py-1.5 text-xs font-medium rounded-t-md border-b-2 transition-colors -mb-px",
                      detailTab === "request"
                        ? "border-primary text-foreground"
                        : "border-transparent text-muted-foreground hover:text-foreground",
                    )}
                  >
                    {t("sessionLogs.tab.request", { defaultValue: "请求" })}
                  </button>
                  <button
                    type="button"
                    onClick={() => setDetailTab("response")}
                    className={cn(
                      "px-3 py-1.5 text-xs font-medium rounded-t-md border-b-2 transition-colors -mb-px",
                      detailTab === "response"
                        ? "border-primary text-foreground"
                        : "border-transparent text-muted-foreground hover:text-foreground",
                    )}
                  >
                    {t("sessionLogs.tab.response", { defaultValue: "响应" })}
                  </button>
                  {detail.rawResponseSize > 0 && (
                    <span className="ml-auto text-[10px] text-muted-foreground">
                      {t("sessionLogs.response.size", { defaultValue: "响应" })}
                      : {formatBytes(detail.rawResponseSize)}
                    </span>
                  )}
                </div>

                <ScrollArea className="flex-1 min-h-0">
                  <div className="p-4 space-y-3">
                    {/* 响应 tab：分块展示 / 原始文本 */}
                    {detailTab === "response" && (
                      <div key={`resp-${selectedId}`} className="space-y-1">
                        <div className="text-[11px] font-medium text-muted-foreground uppercase tracking-wide">
                          {t("sessionLogs.responseSection", {
                            defaultValue: "响应",
                          })}
                        </div>
                        <ResponseSection detail={detail} t={t} />
                      </div>
                    )}
                    {/* 请求 tab：body diff + 元数据 */}
                    {detailTab === "request" && (
                      <>
                        {!hasBody && (
                          <div className="flex items-center gap-2 text-xs text-muted-foreground">
                            <Info className="size-3.5" />
                            {t("sessionLogs.noBody", {
                              defaultValue:
                                "该请求未记录 body（超限或未抓取），仅展示元数据。",
                            })}
                          </div>
                        )}
                        {/* 最早一条（无上一条）→ 不参与 diff，仅展示完整 body 内容 */}
                        {!prevEntry ? (
                          <div key={selectedId} className="space-y-3">
                            <div className="text-xs text-muted-foreground">
                              {t("sessionLogs.noPrev", {
                                defaultValue:
                                  "这是会话的第一条记录，无上一条可比对，以下为完整请求体。",
                              })}
                            </div>
                            {hasBody && (
                              <div className="rounded-md border bg-muted/30 p-2 space-y-0.5">
                                <JsonTree
                                  value={currJson}
                                  prevValue={undefined}
                                  label="body"
                                  depth={0}
                                  showSame
                                  path={["body"]}
                                  persistedState={currentExpanded}
                                  onToggle={(p, o) =>
                                    selectedId && togglePath(selectedId, p, o)
                                  }
                                  parentHasCompare={false}
                                />
                              </div>
                            )}
                          </div>
                        ) : (
                          // key=selectedId：切换记录时强制重建整棵树，
                          // JsonTree 用新记录的 persistedState 重新初始化展开态
                          <div key={selectedId} className="space-y-3">
                            {/* body diff：按顶层 key 分组，每个 key 一个可展开 JsonTree */}
                            {hasBody && (
                              <div className="space-y-1">
                                <div className="text-[11px] font-medium text-muted-foreground uppercase tracking-wide">
                                  {t("sessionLogs.bodySection", {
                                    defaultValue: "请求体",
                                  })}
                                </div>
                                <div className="rounded-md border bg-muted/30 p-2 space-y-0.5">
                                  {topLevelDiffTrees.map((tree) => (
                                    <JsonTree
                                      key={tree.key}
                                      value={tree.curr}
                                      prevValue={tree.prev}
                                      label={tree.key}
                                      depth={0}
                                      showSame={showSame}
                                      path={[tree.key]}
                                      persistedState={currentExpanded}
                                      onToggle={(p, o) =>
                                        selectedId &&
                                        togglePath(selectedId, p, o)
                                      }
                                      parentHasCompare={Boolean(prevJson)}
                                    />
                                  ))}
                                </div>
                              </div>
                            )}
                            {/* 元数据：不做 diff，仅展示当前值，放请求体下面 */}
                            <div className="space-y-1">
                              <div className="text-[11px] font-medium text-muted-foreground uppercase tracking-wide">
                                {t("sessionLogs.metaSection", {
                                  defaultValue: "元数据",
                                })}
                              </div>
                              <div className="rounded-md border bg-muted/30 p-2 space-y-0.5">
                                <JsonTree
                                  value={currMetaObj}
                                  prevValue={undefined}
                                  label="meta"
                                  depth={0}
                                  showSame
                                  path={["meta"]}
                                  persistedState={currentExpanded}
                                  onToggle={(p, o) =>
                                    selectedId && togglePath(selectedId, p, o)
                                  }
                                  parentHasCompare={false}
                                />
                              </div>
                            </div>
                          </div>
                        )}
                      </>
                    )}
                  </div>
                </ScrollArea>
              </>
            )}
          </Card>
        </div>
      )}
    </div>
  );
}
