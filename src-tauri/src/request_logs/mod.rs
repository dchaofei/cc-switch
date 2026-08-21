//! 独立的"请求体记录库"模块
//!
//! 与主库 `cc-switch.db` 完全分离：所有"上游请求 body + 每请求 usage"落盘到
//! 独立文件 `<app_config_dir>/request_logs.db`。主库的 schema / 迁移 / 备份 /
//! 同步 / 恢复 一行都不动；本库可随时归档、清理、删除而不影响 cc-switch 配置。
//!
//! 设计要点：
//! - 单文件 SQLite，连接经 `Mutex` 保护（与主库 `Database` 同一套路）。
//! - `journal_mode=DELETE`（默认回滚日志）+ `busy_timeout`：cc-switch 是唯一写者，
//!   外部程序偶尔读一次（如 Navicat）直接读主 db 文件即可看到最新数据，无需 WAL。
//! - body 以「不压缩的原始文本」存 BLOB，`raw_size` 记录字节数；
//!   外部工具（Navicat 等）双击 BLOB 即可直接读成 JSON。
//! - 表自包含（带 usage / 成本 / 会话字段），外部 UI 无需 join 主库。
//! - `v_session_summary` 视图按 session 聚合，供外部 UI 直接 GROUP BY 使用。

use std::sync::Mutex;

use crate::config::get_app_config_dir;
use crate::error::AppError;
use rusqlite::Connection;

/// 压缩算法标记：0=未压缩（原始字节），1=zstd。
pub const COMPRESSION_NONE: i64 = 0;
pub const COMPRESSION_ZSTD: i64 = 1;

/// body 原始字节数上限：超过则不落库（仅记 metadata），避免单条请求撑爆库。
/// 16MB 对常规对话足够，长上下文 + base64 媒体也能容纳。
const MAX_BODY_RAW_SIZE: usize = 16 * 1024 * 1024;

/// 一条待写入的请求记录。
///
/// `body` 为转发给上游的实际请求体（已过滤/规范化后那份，即模型收到的）。
/// `None` 表示该路径无法抓取 body（例如错误前未发送），此时只记 metadata。
pub struct RequestRow<'a> {
    pub request_id: String,
    pub app_type: String,
    pub provider_id: String,
    pub model: String,
    pub session_id: Option<String>,
    pub status_code: u16,
    pub is_streaming: bool,
    pub latency_ms: u64,
    pub first_token_ms: Option<u64>,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cache_read_tokens: u32,
    pub cache_creation_tokens: u32,
    pub input_cost_usd: Option<&'a str>,
    pub output_cost_usd: Option<&'a str>,
    pub total_cost_usd: Option<&'a str>,
    pub error_message: Option<&'a str>,
    pub body: Option<&'a [u8]>,
    /// 流式响应的原始 SSE 文本（模型真正返回的原文），未压缩。
    /// `None` = 未记录（非流式 / 未启用响应记录 / 错误路径）。
    pub response_body: Option<&'a [u8]>,
    /// 流式响应按 index 拼接好的块数组 JSON 文本（type 无关的通用累积结果）。
    /// 供 UI 直接渲染；可从 `response_body` 重新解析。
    pub response_blocks: Option<&'a str>,
}

/// 库统计信息（供设置页展示"已记录 N 条，占用 M"）。
/// 字段输出为 camelCase 以匹配前端类型（rowCount / rawSizeBytes / dbFileSizeBytes）。
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestLogStats {
    pub row_count: i64,
    /// 所有 body 未压缩字节数之和（人类可读的"占用空间"近似）。
    pub raw_size_bytes: i64,
    /// request_logs.db 文件在磁盘上的大小（含 WAL/索引开销）。
    pub db_file_size_bytes: i64,
}

/// 记录配置（从 settings key-value 读取）。
/// 字段输出为 camelCase 以匹配前端类型（enabled / errorsOnly / retainDays 等）。
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordingConfig {
    /// 总开关，默认 false。
    #[serde(default)]
    pub enabled: bool,
    /// 仅记录失败请求（status >= 400）。
    #[serde(default)]
    pub errors_only: bool,
    /// app 白名单：空 = 不过滤。
    #[serde(default)]
    pub app_filter: Vec<String>,
    /// provider 白名单：空 = 不过滤。
    #[serde(default)]
    pub provider_filter: Vec<String>,
    /// model 白名单：空 = 不过滤。
    #[serde(default)]
    pub model_filter: Vec<String>,
    /// 保留天数：超过则滚动清理。0 = 不按天数清理。
    #[serde(default)]
    pub retain_days: i64,
    /// 保留条数上限：超过则按最旧清理。0 = 不按条数清理。
    #[serde(default)]
    pub retain_max_rows: i64,
}

impl RecordingConfig {
    /// 判断该请求是否应被记录。
    pub fn should_record(
        &self,
        app_type: &str,
        provider_id: &str,
        model: &str,
        status_code: u16,
    ) -> bool {
        if !self.enabled {
            return false;
        }
        if self.errors_only && status_code < 400 {
            return false;
        }
        if !self.app_filter.is_empty() && !self.app_filter.iter().any(|a| a == app_type) {
            return false;
        }
        if !self.provider_filter.is_empty()
            && !self.provider_filter.iter().any(|p| p == provider_id)
        {
            return false;
        }
        if !self.model_filter.is_empty() && !self.model_filter.iter().any(|m| m == model) {
            return false;
        }
        true
    }
}

/// 独立请求体记录库。
pub struct RequestLogDb {
    conn: Mutex<Connection>,
    db_path: std::path::PathBuf,
}

impl RequestLogDb {
    /// 打开（或创建）request_logs.db 并设置 schema。
    ///
    /// 使用默认 `journal_mode=DELETE`：cc-switch 是唯一写者，外部程序（如 Navicat）
    /// 偶尔读一次时直接读主 db 文件即可看到最新数据，不需要 WAL 带来的 wal 文件
    /// 与"只读工具看不到最新行"的复杂度。
    pub fn open() -> Result<Self, AppError> {
        let db_path = get_app_config_dir().join("request_logs.db");
        Self::open_at(&db_path)
    }

    /// 在指定路径打开（测试用）。生产路径走 `open()`。
    pub(crate) fn open_at(db_path: &std::path::Path) -> Result<Self, AppError> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| AppError::io(db_path, e))?;
        }
        let conn = Connection::open(db_path)
            .map_err(|e| AppError::Database(e.to_string()))?;

        // 主库保持 DELETE 模式（SQLite 默认），不切 WAL：
        // - 唯一写者是 cc-switch，无并发写者，DELETE 足够且让主文件始终最新；
        // - 外部程序偶尔只读一次（Navicat）直接读主文件即可，无需管 wal 文件。
        // busy_timeout 保留：防止外部程序偶发持锁时写库直接报 database is locked。
        conn.pragma_update(None, "busy_timeout", 5000_i64)
            .map_err(|e| AppError::Database(e.to_string()))?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(|e| AppError::Database(e.to_string()))?;
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(|e| AppError::Database(e.to_string()))?;

        Self::create_schema(&conn)?;

        Ok(Self {
            conn: Mutex::new(conn),
            db_path: db_path.to_path_buf(),
        })
    }

    fn create_schema(conn: &Connection) -> Result<(), AppError> {
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS requests (
                request_id            TEXT PRIMARY KEY,
                app_type              TEXT NOT NULL,
                provider_id           TEXT NOT NULL,
                model                 TEXT NOT NULL,
                session_id            TEXT,
                status_code           INTEGER NOT NULL,
                is_streaming          INTEGER NOT NULL DEFAULT 0,
                created_at            INTEGER NOT NULL,
                first_token_ms        INTEGER,
                latency_ms            INTEGER NOT NULL DEFAULT 0,
                input_tokens          INTEGER NOT NULL DEFAULT 0,
                output_tokens         INTEGER NOT NULL DEFAULT 0,
                cache_read_tokens     INTEGER NOT NULL DEFAULT 0,
                cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
                input_cost_usd        TEXT,
                output_cost_usd       TEXT,
                total_cost_usd        TEXT,
                error_message         TEXT,
                body                  BLOB,
                compression           INTEGER NOT NULL DEFAULT 0,
                raw_size              INTEGER NOT NULL DEFAULT 0,
                response_body         BLOB,
                response_blocks       TEXT,
                raw_response_size     INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_requests_session ON requests(session_id, created_at);
            CREATE INDEX IF NOT EXISTS idx_requests_app ON requests(app_type, created_at);
            CREATE INDEX IF NOT EXISTS idx_requests_created ON requests(created_at);

            CREATE VIEW IF NOT EXISTS v_session_summary AS
            SELECT
                session_id,
                app_type,
                COUNT(*)                                 AS request_count,
                SUM(input_tokens)                         AS input_tokens,
                SUM(output_tokens)                        AS output_tokens,
                SUM(cache_read_tokens)                   AS cache_read_tokens,
                SUM(cache_creation_tokens)               AS cache_creation_tokens,
                SUM(CAST(total_cost_usd AS REAL))         AS total_cost_usd,
                MIN(created_at)                           AS first_at,
                MAX(created_at)                           AS last_at
            FROM requests
            WHERE session_id IS NOT NULL AND session_id <> ''
            GROUP BY session_id, app_type;
            "#,
        )
        .map_err(|e| AppError::Database(e.to_string()))?;
        Ok(())
    }

    /// 写入一条请求记录（INSERT OR REPLACE，按 request_id 幂等）。
    /// `row.body` 超过上限或为 None 时仍写入 metadata（body=NULL）。
    pub fn insert(&self, row: &RequestRow<'_>) -> Result<(), AppError> {
        let now = chrono::Utc::now().timestamp();
        // body 一律以「不压缩的原始文本」存 BLOB，方便外部工具（Navicat 等）
        // 直接双击以 Text 视图读出完整 JSON。代价是库体积更大，但换取可读性。
        let (body_blob, compression, raw_size): (Option<Vec<u8>>, i64, i64) =
            match row.body {
                None => (None, COMPRESSION_NONE, 0),
                Some(bytes) if bytes.len() > MAX_BODY_RAW_SIZE => {
                    log::debug!(
                        "[request_logs] body 超过上限 {} 字节，跳过 body 落库（仅 metadata）",
                        MAX_BODY_RAW_SIZE
                    );
                    (None, COMPRESSION_NONE, bytes.len() as i64)
                }
                Some(bytes) => (Some(bytes.to_vec()), COMPRESSION_NONE, bytes.len() as i64),
            };

        // 响应原文与请求体同一上限。超限时跳过正文（仅记大小），blocks 仍可落库。
        let (response_body_blob, raw_response_size): (Option<Vec<u8>>, i64) =
            match row.response_body {
                None => (None, 0),
                Some(bytes) if bytes.len() > MAX_BODY_RAW_SIZE => {
                    log::debug!(
                        "[request_logs] response_body 超过上限 {} 字节，跳过正文落库（仅 metadata）",
                        MAX_BODY_RAW_SIZE
                    );
                    (None, bytes.len() as i64)
                }
                Some(bytes) => (Some(bytes.to_vec()), bytes.len() as i64),
            };

        let conn = self.conn.lock().map_err(|e| {
            AppError::Database(format!("RequestLogDb mutex lock failed: {e}"))
        })?;
        conn.execute(
            r#"
            INSERT OR REPLACE INTO requests (
                request_id, app_type, provider_id, model, session_id,
                status_code, is_streaming, created_at, first_token_ms, latency_ms,
                input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens,
                input_cost_usd, output_cost_usd, total_cost_usd, error_message,
                body, compression, raw_size,
                response_body, response_blocks, raw_response_size
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#,
            rusqlite::params![
                row.request_id,
                row.app_type,
                row.provider_id,
                row.model,
                row.session_id,
                row.status_code as i64,
                row.is_streaming as i64,
                now,
                row.first_token_ms.map(|v| v as i64),
                row.latency_ms as i64,
                row.input_tokens as i64,
                row.output_tokens as i64,
                row.cache_read_tokens as i64,
                row.cache_creation_tokens as i64,
                row.input_cost_usd,
                row.output_cost_usd,
                row.total_cost_usd,
                row.error_message,
                body_blob,
                compression,
                raw_size,
                response_body_blob,
                row.response_blocks,
                raw_response_size,
            ],
        )
        .map_err(|e| AppError::Database(e.to_string()))?;
        Ok(())
    }

    /// 返回统计信息。
    pub fn stats(&self) -> Result<RequestLogStats, AppError> {
        let conn = self.conn.lock().map_err(|e| {
            AppError::Database(format!("RequestLogDb mutex lock failed: {e}"))
        })?;
        let row_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM requests", [], |r| r.get(0))
            .map_err(|e| AppError::Database(e.to_string()))?;
        let raw_size_bytes: i64 = conn
            .query_row(
                "SELECT COALESCE(SUM(raw_size), 0) + COALESCE(SUM(raw_response_size), 0) FROM requests",
                [],
                |r| r.get(0),
            )
            .map_err(|e| AppError::Database(e.to_string()))?;
        let db_file_size_bytes = std::fs::metadata(&self.db_path)
            .map(|m| m.len() as i64)
            .unwrap_or(0);
        Ok(RequestLogStats {
            row_count,
            raw_size_bytes,
            db_file_size_bytes,
        })
    }

    /// 清理 `retain_days` 天前的记录。返回删除条数。
    pub fn cleanup_older_than(&self, days: i64) -> Result<usize, AppError> {
        if days <= 0 {
            return Ok(0);
        }
        let cutoff = chrono::Utc::now().timestamp() - days * 86_400;
        let conn = self.conn.lock().map_err(|e| {
            AppError::Database(format!("RequestLogDb mutex lock failed: {e}"))
        })?;
        let removed = conn
            .execute(
                "DELETE FROM requests WHERE created_at < ?",
                rusqlite::params![cutoff],
            )
            .map_err(|e| AppError::Database(e.to_string()))?;
        Ok(removed)
    }

    /// 将记录总数裁剪到 `max_rows` 以下（按最旧删除）。返回删除条数。
    pub fn enforce_row_cap(&self, max_rows: i64) -> Result<usize, AppError> {
        if max_rows <= 0 {
            return Ok(0);
        }
        let conn = self.conn.lock().map_err(|e| {
            AppError::Database(format!("RequestLogDb mutex lock failed: {e}"))
        })?;
        let removed = conn.execute(
            r#"
            DELETE FROM requests
            WHERE request_id IN (
                SELECT request_id FROM requests
                ORDER BY created_at ASC
                LIMIT (SELECT MAX(COUNT(*) - ?, 0) FROM requests)
            )
            "#,
            rusqlite::params![max_rows],
        )
        .map_err(|e| AppError::Database(e.to_string()))?;
        Ok(removed)
    }

    /// 应用保留策略（天数 + 条数上限）。供写入路径每次调用。
    pub fn apply_retention(&self, cfg: &RecordingConfig) -> Result<(), AppError> {
        self.cleanup_older_than(cfg.retain_days)?;
        self.enforce_row_cap(cfg.retain_max_rows)?;
        Ok(())
    }
}

/// 一条请求记录的元数据（不含 body，供列表展示）。
/// 字段输出 camelCase 以匹配前端类型。
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestLogEntry {
    pub request_id: String,
    pub app_type: String,
    pub provider_id: String,
    pub model: String,
    pub status_code: u16,
    pub is_streaming: bool,
    /// Unix 秒。
    pub created_at: i64,
    pub first_token_ms: Option<u64>,
    pub latency_ms: u64,
    pub input_tokens: u32,
    pub output_tokens: u32,
    pub cache_read_tokens: u32,
    pub cache_creation_tokens: u32,
    pub input_cost_usd: Option<String>,
    pub output_cost_usd: Option<String>,
    pub total_cost_usd: Option<String>,
    pub error_message: Option<String>,
    /// body 未压缩字节数（列表展示占用；未落 body 时为 0）。
    pub raw_size: i64,
    /// 响应原文未压缩字节数（列表展示占用；未记录响应时为 0）。
    pub raw_response_size: i64,
}

/// 一条请求记录详情（元数据 + body 原文 + 响应原文/响应块）。
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestLogDetail {
    #[serde(flatten)]
    pub meta: RequestLogEntry,
    /// 原始 body 字节（未压缩文本，可直接 parse 成 JSON）。
    pub body: Option<String>,
    /// 流式响应的原始 SSE 文本（模型真正返回的原文），未压缩。
    pub response_body: Option<String>,
    /// 流式响应按 index 拼接好的块数组 JSON 文本（type 无关的通用累积结果）。
    pub response_blocks: Option<String>,
}

impl RequestLogDb {
    /// 按 session 查询请求记录列表（按时间倒序，不含 body）。
    /// `session_id` 为空字符串时返回空列表，避免误匹配 `session_id IS NULL` 行。
    pub fn list_by_session(&self, session_id: &str) -> Result<Vec<RequestLogEntry>, AppError> {
        if session_id.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.conn.lock().map_err(|e| {
            AppError::Database(format!("RequestLogDb mutex lock failed: {e}"))
        })?;
        let mut stmt = conn
            .prepare(
                r#"
                SELECT request_id, app_type, provider_id, model, status_code, is_streaming,
                       created_at, first_token_ms, latency_ms,
                       input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens,
                       input_cost_usd, output_cost_usd, total_cost_usd, error_message, raw_size,
                       raw_response_size
                FROM requests
                WHERE session_id = ?
                ORDER BY created_at DESC
                "#,
            )
            .map_err(|e| AppError::Database(e.to_string()))?;
        let rows = stmt
            .query_map(rusqlite::params![session_id], |r| {
                Ok(RequestLogEntry {
                    request_id: r.get(0)?,
                    app_type: r.get(1)?,
                    provider_id: r.get(2)?,
                    model: r.get(3)?,
                    status_code: r.get::<_, i64>(4)? as u16,
                    is_streaming: r.get::<_, i64>(5)? != 0,
                    created_at: r.get(6)?,
                    first_token_ms: r.get::<_, Option<i64>>(7)?.map(|v| v as u64),
                    latency_ms: r.get::<_, i64>(8)? as u64,
                    input_tokens: r.get::<_, i64>(9)? as u32,
                    output_tokens: r.get::<_, i64>(10)? as u32,
                    cache_read_tokens: r.get::<_, i64>(11)? as u32,
                    cache_creation_tokens: r.get::<_, i64>(12)? as u32,
                    input_cost_usd: r.get(13)?,
                    output_cost_usd: r.get(14)?,
                    total_cost_usd: r.get(15)?,
                    error_message: r.get(16)?,
                    raw_size: r.get(17)?,
                    raw_response_size: r.get::<_, i64>(18)?,
                })
            })
            .map_err(|e| AppError::Database(e.to_string()))?;
        let mut entries = Vec::new();
        for row in rows {
            entries.push(row.map_err(|e| AppError::Database(e.to_string()))?);
        }
        Ok(entries)
    }

    /// 查询单条请求详情（元数据 + body 原文）。按 compression 解压。
    pub fn get_detail(&self, request_id: &str) -> Result<Option<RequestLogDetail>, AppError> {
        let conn = self.conn.lock().map_err(|e| {
            AppError::Database(format!("RequestLogDb mutex lock failed: {e}"))
        })?;
        match conn.query_row(
            r#"
            SELECT request_id, app_type, provider_id, model, status_code, is_streaming,
                   created_at, first_token_ms, latency_ms,
                   input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens,
                   input_cost_usd, output_cost_usd, total_cost_usd, error_message, raw_size,
                   raw_response_size, body, compression,
                   response_body, response_blocks
            FROM requests
            WHERE request_id = ?
            "#,
            rusqlite::params![request_id],
            |r| {
                let meta = RequestLogEntry {
                    request_id: r.get(0)?,
                    app_type: r.get(1)?,
                    provider_id: r.get(2)?,
                    model: r.get(3)?,
                    status_code: r.get::<_, i64>(4)? as u16,
                    is_streaming: r.get::<_, i64>(5)? != 0,
                    created_at: r.get(6)?,
                    first_token_ms: r.get::<_, Option<i64>>(7)?.map(|v| v as u64),
                    latency_ms: r.get::<_, i64>(8)? as u64,
                    input_tokens: r.get::<_, i64>(9)? as u32,
                    output_tokens: r.get::<_, i64>(10)? as u32,
                    cache_read_tokens: r.get::<_, i64>(11)? as u32,
                    cache_creation_tokens: r.get::<_, i64>(12)? as u32,
                    input_cost_usd: r.get(13)?,
                    output_cost_usd: r.get(14)?,
                    total_cost_usd: r.get(15)?,
                    error_message: r.get(16)?,
                    raw_size: r.get(17)?,
                    raw_response_size: r.get::<_, i64>(18)?,
                };
                let body: Option<Vec<u8>> = r.get(19)?;
                let compression: i64 = r.get(20)?;
                let response_body: Option<Vec<u8>> = r.get(21)?;
                let response_blocks: Option<String> = r.get(22)?;
                Ok((meta, body, compression, response_body, response_blocks))
            },
        ) {
            Err(e) => match e {
                rusqlite::Error::QueryReturnedNoRows => Ok(None),
                _ => Err(AppError::Database(e.to_string())),
            },
            Ok((meta, body, compression, response_body, response_blocks)) => {
                let body = match body {
                    None => None,
                    Some(bytes) if compression == COMPRESSION_ZSTD => {
                        let decoded = zstd::decode_all(bytes.as_slice()).map_err(|e| {
                            AppError::Database(format!("zstd decode failed: {e}"))
                        })?;
                        Some(String::from_utf8_lossy(&decoded).into_owned())
                    }
                    Some(bytes) => Some(String::from_utf8_lossy(&bytes).into_owned()),
                };
                // 响应原文同样按 compression 列解压（当前写入恒为未压缩，保留 zstd 分支兼容）
                let response_body = match response_body {
                    None => None,
                    Some(bytes) if compression == COMPRESSION_ZSTD => {
                        let decoded = zstd::decode_all(bytes.as_slice()).map_err(|e| {
                            AppError::Database(format!("zstd decode failed: {e}"))
                        })?;
                        Some(String::from_utf8_lossy(&decoded).into_owned())
                    }
                    Some(bytes) => Some(String::from_utf8_lossy(&bytes).into_owned()),
                };
                Ok(Some(RequestLogDetail {
                    meta,
                    body,
                    response_body,
                    response_blocks,
                }))
            }
        }
    }
}

/// 读取一条记录的原始 body（按 compression 解压）。
/// 主要供测试使用（测试辅助）。
#[allow(dead_code)]
pub fn read_body(conn: &Connection, request_id: &str) -> Result<Option<Vec<u8>>, AppError> {    let row = conn
        .query_row(
            "SELECT body, compression FROM requests WHERE request_id = ?",
            rusqlite::params![request_id],
            |r| {
                let body: Option<Vec<u8>> = r.get(0)?;
                let compression: i64 = r.get(1)?;
                Ok((body, compression))
            },
        )
        .ok();
    match row {
        None => Ok(None),
        Some((None, _)) => Ok(None),
        Some((Some(bytes), c)) if c == COMPRESSION_ZSTD => {
            let decoded = zstd::decode_all(bytes.as_slice())
                .map_err(|e| AppError::Database(format!("zstd decode failed: {e}")))?;
            Ok(Some(decoded))
        }
        Some((Some(bytes), _)) => Ok(Some(bytes)),
    }
}

// ============================================================================
// 全局接入：RequestLogDb 单例 + 记录入口
// ============================================================================

use std::sync::{OnceLock, RwLock};

static REQUEST_LOG_DB: OnceLock<RequestLogDb> = OnceLock::new();
/// 记录配置缓存（写入路径高频调用，避免每次读主库 settings）。
/// 用 RwLock 包在 OnceLock 里以支持 const 初始化（`Default` 非常量）。
static RECORDING_CONFIG: OnceLock<RwLock<RecordingConfig>> = OnceLock::new();

fn recording_config_lock() -> &'static RwLock<RecordingConfig> {
    RECORDING_CONFIG.get_or_init(|| RwLock::new(RecordingConfig::default()))
}

/// 在应用 setup 阶段调用一次：打开独立库 + 读取记录配置。
///
/// 失败不致命：记录功能降级为不可用（record 静默跳过），不影响主流程。
pub fn init() {
    match RequestLogDb::open() {
        Ok(db) => {
            let _ = REQUEST_LOG_DB.set(db);
            if let Ok(mut cfg) = recording_config_lock().write() {
                *cfg = RecordingConfig::default();
            }
            log::info!("[request_logs] 独立请求体记录库已初始化");
        }
        Err(e) => log::warn!("[request_logs] 初始化失败，记录功能禁用: {e}"),
    }
}

/// 写入路径入口：由 UsageLogger 在落主库后调用。
/// 未启用 / 未初始化 / 过滤不匹配 时静默跳过；失败仅记 warn，绝不向调用方报错。
pub fn record(log: &crate::proxy::usage::logger::RequestLog) {
    let Some(db) = REQUEST_LOG_DB.get() else {
        return; // 未初始化
    };
    let cfg = match recording_config_lock().read() {
        Ok(c) => c.clone(),
        Err(_) => return,
    };
    if !cfg.should_record(&log.app_type, &log.provider_id, &log.model, log.status_code) {
        return;
    }

    let (input_cost, output_cost, total_cost) = match &log.cost {
        Some(c) => (
            Some(c.input_cost.to_string()),
            Some(c.output_cost.to_string()),
            Some(c.total_cost.to_string()),
        ),
        None => (None, None, None),
    };

    let row = RequestRow {
        request_id: log.request_id.clone(),
        app_type: log.app_type.clone(),
        provider_id: log.provider_id.clone(),
        model: log.model.clone(),
        session_id: log.session_id.clone(),
        status_code: log.status_code,
        is_streaming: log.is_streaming,
        latency_ms: log.latency_ms,
        first_token_ms: log.first_token_ms,
        input_tokens: log.usage.input_tokens,
        output_tokens: log.usage.output_tokens,
        cache_read_tokens: log.usage.cache_read_tokens,
        cache_creation_tokens: log.usage.cache_creation_tokens,
        input_cost_usd: input_cost.as_deref(),
        output_cost_usd: output_cost.as_deref(),
        total_cost_usd: total_cost.as_deref(),
        error_message: log.error_message.as_deref(),
        body: log.upstream_body.as_deref(),
        response_body: log.response_body.as_deref(),
        response_blocks: log.response_blocks.as_deref(),
    };

    if let Err(e) = db.insert(&row) {
        log::warn!("[request_logs] 写入失败: {e}");
        return;
    }
    // 保留策略：天数/条数裁剪。按需精简（插入路径上做全量 delete 成本高，仅当
    // 配置了上限时执行；低频开关下可接受）。
    if let Err(e) = db.apply_retention(&cfg) {
        log::warn!("[request_logs] 保留策略执行失败: {e}");
    }
}

/// 供 Tauri 命令读取统计信息。
pub fn stats() -> Option<RequestLogStats> {
    REQUEST_LOG_DB.get().and_then(|db| db.stats().ok())
}

/// 供 Tauri 命令按 session 查询请求记录列表。
pub fn list_by_session(session_id: &str) -> Option<Vec<RequestLogEntry>> {
    REQUEST_LOG_DB
        .get()
        .and_then(|db| db.list_by_session(session_id).ok())
}

/// 供 Tauri 命令查询单条请求详情（含 body 原文）。
pub fn get_detail(request_id: &str) -> Option<RequestLogDetail> {
    REQUEST_LOG_DB
        .get()
        .and_then(|db| db.get_detail(request_id).ok())
        .flatten()
}

/// 供 Tauri 命令写入配置并刷新缓存。
pub fn set_recording_config(cfg: RecordingConfig) -> Result<(), AppError> {
    if let Ok(mut guard) = recording_config_lock().write() {
        *guard = cfg.clone();
    }
    // 立即应用一次保留策略（打开开关或调整策略时清理存量）
    if let Some(db) = REQUEST_LOG_DB.get() {
        let _ = db.apply_retention(&cfg);
    }
    Ok(())
}

/// 记录配置在 settings 表中的存储键。
const RECORDING_CONFIG_SETTING_KEY: &str = "request_logs_recording_config";

/// 将配置持久化到主库 settings 表（key-value）。重启后据此恢复。
pub fn persist_config(db: &crate::database::Database, cfg: &RecordingConfig) -> Result<(), AppError> {
    let json = serde_json::to_string(cfg)
        .map_err(|e| AppError::Config(format!("序列化记录配置失败: {e}")))?;
    db.set_setting(RECORDING_CONFIG_SETTING_KEY, &json)
}

/// 从主库 settings 表读回配置并填充内存缓存。启动时调用。
/// 读取失败 / 无记录时使用默认（关闭）。
pub fn load_config_from_db(db: &crate::database::Database) {
    let cfg = match db.get_setting(RECORDING_CONFIG_SETTING_KEY) {
        Ok(Some(json)) => serde_json::from_str::<RecordingConfig>(&json)
            .unwrap_or_default(),
        _ => RecordingConfig::default(),
    };
    if let Ok(mut guard) = recording_config_lock().write() {
        *guard = cfg;
    }
}

/// 供 Tauri 命令读取当前配置。
pub fn current_config() -> RecordingConfig {
    recording_config_lock()
        .read()
        .map(|c| c.clone())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests;
