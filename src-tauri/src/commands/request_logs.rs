//! 请求体记录（独立 request_logs.db）的 Tauri 命令。
//!
//! 供设置页读取/写入记录配置、查询统计信息（条数 + 占用空间）。
//! 配置持久化到主库 settings 表（key-value），重启后恢复。

use crate::request_logs::{
    current_config, get_detail, list_by_session, load_config_from_db, persist_config,
    RecordingConfig, RequestLogDetail, RequestLogEntry, RequestLogStats,
};
use crate::store::AppState;
use tauri::State;

/// 获取当前记录配置（内存缓存，启动时已从主库加载）。
#[tauri::command]
pub fn request_logs_get_config() -> RecordingConfig {
    current_config()
}

/// 写入记录配置：更新内存缓存 + 持久化到主库 settings 表。
#[tauri::command]
pub fn request_logs_set_config(
    state: State<'_, AppState>,
    cfg: RecordingConfig,
) -> Result<(), String> {
    crate::request_logs::set_recording_config(cfg.clone())
        .map_err(|e| e.to_string())?;
    persist_config(&state.db, &cfg).map_err(|e| e.to_string())
}

/// 获取记录统计（条数 + 占用空间）。
#[tauri::command]
pub fn request_logs_get_stats() -> Option<RequestLogStats> {
    crate::request_logs::stats()
}

/// 重新从主库加载记录配置（主库就绪后由 setup 调用）。
#[tauri::command]
pub fn request_logs_reload_config(state: State<'_, AppState>) {
    load_config_from_db(&state.db);
}

/// 按 session 查询请求记录列表（不含 body，供列表展示，时间倒序）。
#[tauri::command]
pub fn request_logs_list_by_session(session_id: String) -> Vec<RequestLogEntry> {
    list_by_session(&session_id).unwrap_or_default()
}

/// 查询单条请求详情（含 body 原文，供详情面板展示）。
#[tauri::command]
pub fn request_logs_get_detail(request_id: String) -> Option<RequestLogDetail> {
    get_detail(&request_id)
}
