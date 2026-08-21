import { invoke } from "@tauri-apps/api/core";

export interface RequestLogStats {
  rowCount: number;
  rawSizeBytes: number;
  dbFileSizeBytes: number;
}

export interface RequestLogsRecordingConfig {
  enabled: boolean;
  errorsOnly: boolean;
  appFilter: string[];
  providerFilter: string[];
  modelFilter: string[];
  retainDays: number;
  retainMaxRows: number;
}

const emptyConfig = (): RequestLogsRecordingConfig => ({
  enabled: false,
  errorsOnly: false,
  appFilter: [],
  providerFilter: [],
  modelFilter: [],
  retainDays: 0,
  retainMaxRows: 0,
});

export interface RequestLogEntry {
  requestId: string;
  appType: string;
  providerId: string;
  model: string;
  statusCode: number;
  isStreaming: boolean;
  /** Unix 秒 */
  createdAt: number;
  firstTokenMs?: number | null;
  latencyMs: number;
  inputTokens: number;
  outputTokens: number;
  cacheReadTokens: number;
  cacheCreationTokens: number;
  inputCostUsd?: string | null;
  outputCostUsd?: string | null;
  totalCostUsd?: string | null;
  errorMessage?: string | null;
  rawSize: number;
  /** 响应原文未压缩字节数（列表展示占用；未记录响应时为 0）。 */
  rawResponseSize: number;
}

export interface RequestLogDetail extends RequestLogEntry {
  /** 原始 body 文本（JSON），未压缩。可能为 null（未落 body）。 */
  body?: string | null;
  /** 流式响应的原始 SSE 文本（模型真正返回的原文），未压缩。 */
  responseBody?: string | null;
  /** 流式响应按 index 拼接好的块数组 JSON 文本（外层包 {complete, blocks}）。 */
  responseBlocks?: string | null;
}

/** 响应块（type 无关的通用累积结果，来自 response_blocks JSON）。 */
export interface ResponseBlock {
  index: number;
  /** 块类型（text / tool_use / thinking / redacted_thinking）。 */
  type?: string;
  /** content_block_start 携带的完整块对象（含 id/name/input 等）。 */
  contentBlock?: Record<string, unknown>;
  /** 该块的 delta 序列（text_delta / thinking_delta / input_json_delta / ...）。 */
  deltas?: Array<Record<string, unknown>>;
  /** 是否收到 content_block_stop。false = 只有 start 没有 stop（中断/截断）。 */
  complete: boolean;
}

/** response_blocks JSON 的外层结构。 */
export interface ResponseBlocksEnvelope {
  /** 流是否完整结束（收到 message_stop 且无异常中断）。 */
  complete: boolean;
  blocks: ResponseBlock[];
}

/** 解析 response_blocks JSON 文本。解析失败或为空时返回 null。 */
export function parseResponseBlocks(
  raw: string | null | undefined,
): ResponseBlocksEnvelope | null {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as ResponseBlocksEnvelope;
    if (!Array.isArray(parsed.blocks)) return null;
    return parsed;
  } catch {
    return null;
  }
}

export const requestLogsApi = {
  async getConfig(): Promise<RequestLogsRecordingConfig> {
    try {
      return await invoke("request_logs_get_config");
    } catch {
      return emptyConfig();
    }
  },

  async setConfig(cfg: RequestLogsRecordingConfig): Promise<void> {
    await invoke("request_logs_set_config", { cfg });
  },

  async getStats(): Promise<RequestLogStats | null> {
    try {
      return await invoke("request_logs_get_stats");
    } catch {
      return null;
    }
  },

  /** 按会话查询请求记录列表（不含 body，时间倒序）。 */
  async listBySession(sessionId: string): Promise<RequestLogEntry[]> {
    try {
      return await invoke("request_logs_list_by_session", { sessionId });
    } catch {
      return [];
    }
  },

  /** 查询单条请求详情（含 body 原文）。 */
  async getDetail(requestId: string): Promise<RequestLogDetail | null> {
    try {
      return await invoke("request_logs_get_detail", { requestId });
    } catch {
      return null;
    }
  },
};

export function formatBytes(bytes: number): string {
  if (!bytes || bytes <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const i = Math.min(
    Math.floor(Math.log(bytes) / Math.log(1024)),
    units.length - 1,
  );
  const value = bytes / 1024 ** i;
  return `${value.toFixed(value >= 100 || i === 0 ? 0 : 1)} ${units[i]}`;
}
