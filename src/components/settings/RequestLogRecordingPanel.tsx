import { useCallback, useEffect, useState } from "react";
import { useTranslation } from "react-i18next";
import { toast } from "sonner";
import { Database, Loader2 } from "lucide-react";
import { Switch } from "@/components/ui/switch";
import { Label } from "@/components/ui/label";
import { Input } from "@/components/ui/input";
import {
  formatBytes,
  requestLogsApi,
  type RequestLogsRecordingConfig,
  type RequestLogStats,
} from "@/lib/api/requestLogs";

export function RequestLogRecordingPanel() {
  const { t } = useTranslation();
  const [config, setConfig] = useState<RequestLogsRecordingConfig | null>(null);
  const [stats, setStats] = useState<RequestLogStats | null>(null);
  const [isLoading, setIsLoading] = useState(true);

  const load = useCallback(async () => {
    try {
      const [cfg, stat] = await Promise.all([
        requestLogsApi.getConfig(),
        requestLogsApi.getStats(),
      ]);
      setConfig(cfg);
      setStats(stat);
    } catch (e) {
      console.error("Failed to load request-log recording config:", e);
    } finally {
      setIsLoading(false);
    }
  }, []);

  useEffect(() => {
    load();
  }, [load]);

  const handleChange = async (updates: Partial<RequestLogsRecordingConfig>) => {
    if (!config) return;
    const next = { ...config, ...updates };
    setConfig(next);
    try {
      await requestLogsApi.setConfig(next);
    } catch (e) {
      console.error("Failed to save request-log recording config:", e);
      toast.error(String(e));
      setConfig(config);
    }
  };

  if (isLoading) {
    return (
      <div className="flex items-center justify-center py-6 text-muted-foreground">
        <Loader2 className="h-4 w-4 animate-spin mr-2" />
        <span className="text-sm">Loading…</span>
      </div>
    );
  }

  if (!config) return null;

  return (
    <div className="space-y-6">
      <div className="flex items-center justify-between">
        <div className="space-y-0.5">
          <Label>{t("settings.advanced.requestLogs.enabled")}</Label>
          <p className="text-xs text-muted-foreground">
            {t("settings.advanced.requestLogs.enabledDescription")}
          </p>
        </div>
        <Switch
          checked={config.enabled}
          onCheckedChange={(checked) => handleChange({ enabled: checked })}
        />
      </div>

      {config.enabled && (
        <>
          {/* 统计展示 */}
          <div className="rounded-lg border border-border/60 bg-muted/30 px-4 py-3 flex items-center gap-3">
            <Database className="h-4 w-4 text-primary" />
            <div className="flex-1 text-sm">
              <span className="font-medium">
                {stats?.rowCount ?? 0} {t("settings.advanced.requestLogs.rows")}
              </span>
              <span className="text-muted-foreground mx-2">·</span>
              <span className="text-muted-foreground">
                {t("settings.advanced.requestLogs.occupies")}{" "}
                {formatBytes(stats?.rawSizeBytes ?? 0)}
                {stats?.dbFileSizeBytes
                  ? ` (${formatBytes(stats.dbFileSizeBytes)} on disk)`
                  : ""}
              </span>
            </div>
          </div>

          {/* 仅错误 */}
          <div className="flex items-center justify-between">
            <div className="space-y-0.5">
              <Label>{t("settings.advanced.requestLogs.errorsOnly")}</Label>
              <p className="text-xs text-muted-foreground">
                {t("settings.advanced.requestLogs.errorsOnlyDescription")}
              </p>
            </div>
            <Switch
              checked={config.errorsOnly}
              onCheckedChange={(checked) => handleChange({ errorsOnly: checked })}
            />
          </div>

          {/* 保留天数 */}
          <div className="flex items-center justify-between gap-4">
            <div className="space-y-0.5">
              <Label>{t("settings.advanced.requestLogs.retainDays")}</Label>
              <p className="text-xs text-muted-foreground">
                {t("settings.advanced.requestLogs.retainDaysDescription")}
              </p>
            </div>
            <Input
              type="number"
              min={0}
              className="w-24"
              value={config.retainDays}
              onChange={(e) =>
                handleChange({ retainDays: Math.max(0, Number(e.target.value) || 0) })
              }
            />
          </div>

          {/* 保留条数 */}
          <div className="flex items-center justify-between gap-4">
            <div className="space-y-0.5">
              <Label>{t("settings.advanced.requestLogs.retainMaxRows")}</Label>
              <p className="text-xs text-muted-foreground">
                {t("settings.advanced.requestLogs.retainMaxRowsDescription")}
              </p>
            </div>
            <Input
              type="number"
              min={0}
              className="w-24"
              value={config.retainMaxRows}
              onChange={(e) =>
                handleChange({
                  retainMaxRows: Math.max(0, Number(e.target.value) || 0),
                })
              }
            />
          </div>
        </>
      )}
    </div>
  );
}
