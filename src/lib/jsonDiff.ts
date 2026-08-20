//! 轻量 JSON 结构化 diff：以"键路径"为单位比较两个 body，
//! 输出每个路径在前后两条记录中的变化状态（新增 / 删除 / 变更 / 相同）。
//!
//! 用途：会话请求日志详情页，把当前请求的 body 与上一条请求的 body 逐 key 对比，
//! 标记提示词哪些字段变了——用于排查缓存命中率下降（提示词变化导致缓存失效）。
//!
//! 设计约束：
//! - 不引入第三方依赖（项目无 diff 库），手写递归遍历。
//! - 值比较用 JSON.stringify 归一化（不比较 key 顺序）。
//! - 数组：按 index 对齐比较（逐元素同路径，index 作为路径段）。
//!   - 长度变化的数组会看到新增/删除的 index，元素本身有变更则标为 changed。
//!   - 数组整体"重排"无法检测（提示词场景里数组多为 messages/tools，顺序就是语义）。

export type DiffStatus = "added" | "removed" | "changed" | "same";

export interface DiffNode {
  /** 当前记录的路径，如 ["messages", "0", "content"] */
  path: string[];
  /** 上一记录的值（删除时为旧值，其余为新值视角） */
  prevValue: unknown;
  /** 当前记录的值（新增时为新值，删除时为 undefined） */
  currValue: unknown;
  status: DiffStatus;
  /** 仅 status === "changed" 时给出去掉的差异摘要（可选） */
  kind?: "value" | "type" | "added" | "removed";
}

/** 把任意值规范化为可比较字符串（JSON 归一化）。 */
function norm(v: unknown): string {
  try {
    return JSON.stringify(v);
  } catch {
    return String(v);
  }
}

/** 判断两个 JSON 值（含原始值/数组/对象）是否深度相等（忽略 key 顺序）。 */
export function jsonEqual(a: unknown, b: unknown): boolean {
  return norm(a) === norm(b);
}

/**
 * 计算 prev -> curr 的结构化 diff。
 * 返回按 path 排序的 DiffNode 列表（只含非 same 项 + 可选 includedSame）。
 */
export function diffJson(
  prev: unknown,
  curr: unknown,
  options: { includeSame?: boolean } = {},
): DiffNode[] {
  const out: DiffNode[] = [];
  const { includeSame = false } = options;

  const walk = (path: string[], a: unknown, b: unknown) => {
    // 类型不同 → changed（最粗粒度，不再深入子路径）
    const typeOf = (v: unknown) =>
      v === null ? "null" : Array.isArray(v) ? "array" : typeof v;
    if (typeOf(a) !== typeOf(b)) {
      out.push({ path, prevValue: a, currValue: b, status: "changed", kind: "type" });
      return;
    }
    // 值相等 → same
    if (jsonEqual(a, b)) {
      if (includeSame) out.push({ path, prevValue: a, currValue: b, status: "same" });
      return;
    }
    // 都是对象 → 递归 key
    if (a !== null && b !== null && typeof a === "object" && typeof b === "object" && !Array.isArray(a) && !Array.isArray(b)) {
      const aObj = a as Record<string, unknown>;
      const bObj = b as Record<string, unknown>;
      const keys = new Set([...Object.keys(aObj), ...Object.keys(bObj)]);
      for (const k of keys) {
        const av = aObj[k];
        const bv = bObj[k];
        if (k in aObj && !(k in bObj)) {
          out.push({ path: [...path, k], prevValue: av, currValue: undefined, status: "removed" });
        } else if (!(k in aObj) && k in bObj) {
          out.push({ path: [...path, k], prevValue: undefined, currValue: bv, status: "added" });
        } else {
          walk([...path, k], av, bv);
        }
      }
      return;
    }
    // 都是数组 → 按 index 对齐
    if (Array.isArray(a) && Array.isArray(b)) {
      const aArr = a as unknown[];
      const bArr = b as unknown[];
      const max = Math.max(aArr.length, bArr.length);
      for (let i = 0; i < max; i++) {
        if (i >= aArr.length) {
          out.push({ path: [...path, String(i)], prevValue: undefined, currValue: bArr[i], status: "added" });
        } else if (i >= bArr.length) {
          out.push({ path: [...path, String(i)], prevValue: aArr[i], currValue: undefined, status: "removed" });
        } else {
          walk([...path, String(i)], aArr[i], bArr[i]);
        }
      }
      return;
    }
    // 其余（原始值）不同 → changed
    out.push({ path, prevValue: a, currValue: b, status: "changed", kind: "value" });
  };

  walk([], prev, curr);
  return out;
}

/**
 * 按顶层 key 分组的结构化 diff。
 * 每条记录代表一个顶层 key 及其全部变更（或相同）。
 * 供"会话请求日志"详情页按 key 分组展示。
 */
export interface TopLevelDiff {
  /** 顶层 key 名（如 "messages" / "tools" / "model"） */
  key: string;
  /** 该 key 下是否有任何变更（新增/删除/变更）；纯新增的 key 也是变更 */
  hasChanges: boolean;
  /** 该 key 的整体状态：仅在当前/仅在上一条/值变了/相同 */
  status: "added" | "removed" | "changed" | "same";
  /** 该 key 下的所有路径级 diff（含 same，供"显示未变项"展开） */
  nodes: DiffNode[];
}

/**
 * 计算 prev -> curr 的"按顶层 key 分组"diff。
 * - 顶层 key 只在当前记录（prev 无此 key）→ status "added"（整体新增）
 * - 顶层 key 只在上一条记录（curr 无此 key）→ status "removed"（整体删除）
 * - 两边都有 → 递归到 key 内层，有任一变更则 status "changed"，否则 "same"
 * - nodes 始终包含该 key 的全部路径级 diff（含同项），由调用方决定是否折叠。
 */
export function diffJsonByTopLevel(prev: unknown, curr: unknown): TopLevelDiff[] {
  const all = diffJson(prev, curr, { includeSame: true });

  // 收集顶层 key 集合
  const topKeys = new Set<string>();
  const prevObj = prev && typeof prev === "object" && !Array.isArray(prev) ? (prev as Record<string, unknown>) : {};
  const currObj = curr && typeof curr === "object" && !Array.isArray(curr) ? (curr as Record<string, unknown>) : {};
  for (const k of Object.keys(prevObj)) topKeys.add(k);
  for (const k of Object.keys(currObj)) topKeys.add(k);

  const groups = new Map<string, TopLevelDiff>();
  for (const k of topKeys) {
    const inPrev = k in prevObj;
    const inCurr = k in currObj;
    let status: TopLevelDiff["status"];
    if (inPrev && !inCurr) status = "removed";
    else if (!inPrev && inCurr) status = "added";
    else status = "changed"; // 暂定，下面根据 nodes 修正
    const nodes = all.filter((n) => n.path[0] === k);
    const hasChanges = nodes.some((n) => n.status !== "same");
    if (status !== "added" && status !== "removed" && !hasChanges) status = "same";
    if (status !== "added" && status !== "removed" && hasChanges) status = "changed";
    groups.set(k, { key: k, hasChanges, status, nodes });
  }

  return [...groups.values()].sort((a, b) => (a.hasChanges === b.hasChanges ? a.key.localeCompare(b.key) : a.hasChanges ? -1 : 1));
}

/** 渲染用辅助：拼接 path 为可读 key（"a.b[0].c"）。 */
export function formatPath(path: string[]): string {
  let s = "";
  for (const seg of path) {
    if (/^\d+$/.test(seg)) {
      s += `[${seg}]`;
    } else {
      s += s ? `.${seg}` : seg;
    }
  }
  return s || "(root)";
}
