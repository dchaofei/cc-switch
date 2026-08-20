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
}

export interface RequestLogDetail extends RequestLogEntry {
  /** 原始 body 文本（JSON），未压缩。可能为 null（未落 body）。 */
  body?: string | null;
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
