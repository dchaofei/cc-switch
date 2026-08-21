//! 单元测试：压缩往返、insert/stats、保留清理、过滤逻辑。

use super::*;

/// 用临时目录打开一个独立库，跑完自动清理。
struct TempDb {
    db: RequestLogDb,
    _tmp: tempfile::TempDir,
}

impl TempDb {
    fn new() -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("request_logs.db");
        let db = RequestLogDb::open_at(&path).expect("open");
        Self { db, _tmp: tmp }
    }
}

fn sample_row<'a>(id: &str, body: Option<&'a [u8]>) -> RequestRow<'a> {
    RequestRow {
        request_id: id.to_string(),
        app_type: "claude".into(),
        provider_id: "p1".into(),
        model: "claude-sonnet-5".into(),
        session_id: Some("sess-1".into()),
        status_code: 200,
        is_streaming: true,
        latency_ms: 1234,
        first_token_ms: Some(120),
        input_tokens: 100,
        output_tokens: 50,
        cache_read_tokens: 80,
        cache_creation_tokens: 20,
        input_cost_usd: Some("0.001"),
        output_cost_usd: Some("0.002"),
        total_cost_usd: Some("0.003"),
        error_message: None,
        body,
        response_body: None,
        response_blocks: None,
    }
}

#[test]
fn insert_and_stats_round_trip() {
    let t = TempDb::new();
    let body = br#"{"model":"claude-sonnet-5","messages":[{"role":"user","content":"hi"}]}"#;
    t.db.insert(&sample_row("req-A", Some(body))).expect("insert");

    let stats = t.db.stats().expect("stats");
    assert_eq!(stats.row_count, 1);
    assert_eq!(stats.raw_size_bytes, body.len() as i64);
}

#[test]
fn body_stored_as_raw_text_round_trip() {
    let t = TempDb::new();
    // 即使是重复内容（压缩收益大）也应按原始文本存，保证 Navicat 直接可读。
    let body = vec![b'x'; 4096];
    t.db.insert(&sample_row("req-B", Some(&body))).expect("insert");

    let conn = t.db.conn.lock().unwrap();
    let restored = read_body(&conn, "req-B").expect("read_body");
    assert_eq!(restored, Some(body.clone()));
    // 校验 compression 标记为"未压缩"，且存储字节与原始一致（无压缩变形）。
    let (blob, compression): (Option<Vec<u8>>, i64) = conn
        .query_row(
            "SELECT body, compression FROM requests WHERE request_id = 'req-B'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("query");
    assert_eq!(compression, COMPRESSION_NONE);
    assert_eq!(blob, Some(body));
}

#[test]
fn no_body_row_still_records_metadata() {
    let t = TempDb::new();
    t.db.insert(&sample_row("req-C", None)).expect("insert");
    let stats = t.db.stats().expect("stats");
    assert_eq!(stats.row_count, 1);
    assert_eq!(stats.raw_size_bytes, 0);
    let conn = t.db.conn.lock().unwrap();
    assert_eq!(read_body(&conn, "req-C").unwrap(), None);
}

#[test]
fn replace_on_duplicate_request_id() {
    let t = TempDb::new();
    t.db.insert(&sample_row("req-D", Some(b"old"))).unwrap();
    t.db.insert(&sample_row("req-D", Some(b"new-contents-xxx"))).unwrap();
    let stats = t.db.stats().expect("stats");
    assert_eq!(stats.row_count, 1, "OR REPLACE 应覆盖同一 request_id");
}

#[test]
fn response_fields_round_trip_via_detail() {
    let t = TempDb::new();
    let resp_body = b"event: message_start\ndata: {\"type\":\"message_start\"}\n\n";
    let blocks = r#"{"complete":true,"blocks":[{"index":0,"type":"text","content_block":{"type":"text"},"deltas":[{"type":"text_delta","text":"hi"}],"complete":true}]}"#;
    let mut row = sample_row("req-resp", Some(b"request-body"));
    row.response_body = Some(resp_body);
    row.response_blocks = Some(blocks);
    t.db.insert(&row).unwrap();

    let detail = t.db.get_detail("req-resp").unwrap().expect("detail");
    assert_eq!(detail.meta.raw_response_size, resp_body.len() as i64);
    assert_eq!(detail.response_body.as_deref(), Some("event: message_start\ndata: {\"type\":\"message_start\"}\n\n"));
    assert_eq!(detail.response_blocks.as_deref(), Some(blocks));

    // 列表（不含 body/response 正文）也应带 raw_response_size
    let list = t.db.list_by_session("sess-1").unwrap();
    let entry = list.iter().find(|e| e.request_id == "req-resp").unwrap();
    assert_eq!(entry.raw_response_size, resp_body.len() as i64);

    // stats 的占用统计应包含响应原文
    let stats = t.db.stats().unwrap();
    assert_eq!(
        stats.raw_size_bytes,
        b"request-body".len() as i64 + resp_body.len() as i64,
        "占用统计 = body + response"
    );
}

#[test]
fn enforce_row_cap_trims_oldest() {
    let t = TempDb::new();
    for i in 0..5u64 {
        let id = format!("cap-{i}");
        t.db.insert(&sample_row(&id, Some(b"x"))).unwrap();
        let conn = t.db.conn.lock().unwrap();
        conn.execute(
            "UPDATE requests SET created_at = ? WHERE request_id = ?",
            rusqlite::params![1_000_000i64 + i as i64, id],
        )
        .unwrap();
    }
    let removed = t.db.enforce_row_cap(2).expect("enforce");
    assert_eq!(removed, 3, "应裁剪掉最旧的 3 条");
    let stats = t.db.stats().expect("stats");
    assert_eq!(stats.row_count, 2);
    let conn = t.db.conn.lock().unwrap();
    let remaining: Vec<String> = conn
        .prepare("SELECT request_id FROM requests ORDER BY created_at")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(remaining, vec!["cap-3".to_string(), "cap-4".to_string()]);
}

#[test]
fn cleanup_older_than_deletes_by_days() {
    let t = TempDb::new();
    t.db.insert(&sample_row("old", Some(b"x"))).unwrap();
    {
        let conn = t.db.conn.lock().unwrap();
        conn.execute(
            "UPDATE requests SET created_at = 1 WHERE request_id = 'old'",
            [],
        )
        .unwrap();
    }
    t.db.insert(&sample_row("new", Some(b"y"))).unwrap();
    let removed = t.db.cleanup_older_than(1).expect("cleanup");
    assert!(removed >= 1, "至少删掉 old 一条");
    let stats = t.db.stats().expect("stats");
    assert_eq!(stats.row_count, 1);
}

#[test]
fn recording_config_filter_logic() {
    let mut cfg = RecordingConfig {
        enabled: true,
        ..Default::default()
    };
    assert!(cfg.should_record("claude", "p", "m", 200));

    cfg.errors_only = true;
    assert!(!cfg.should_record("claude", "p", "m", 200));
    assert!(cfg.should_record("claude", "p", "m", 500));
    cfg.errors_only = false;

    cfg.app_filter = vec!["codex".into()];
    assert!(!cfg.should_record("claude", "p", "m", 200));
    assert!(cfg.should_record("codex", "p", "m", 200));
    cfg.app_filter.clear();

    cfg.provider_filter = vec!["p2".into()];
    assert!(!cfg.should_record("claude", "p1", "m", 200));
    assert!(cfg.should_record("claude", "p2", "m", 200));
    cfg.provider_filter.clear();

    cfg.model_filter = vec!["gpt-5".into()];
    assert!(!cfg.should_record("claude", "p", "claude-x", 200));
    assert!(cfg.should_record("claude", "p", "gpt-5", 200));

    cfg.enabled = false;
    assert!(!cfg.should_record("claude", "p", "gpt-5", 200));
}

#[test]
fn list_by_session_filters_and_orders_desc() {
    let t = TempDb::new();
    let body = br#"{"model":"claude-sonnet-5"}"#;
    // 同 session 两条：手动设置不同 created_at，保证排序确定性（insert 用当前秒，
    // 同一秒内插入会并列，导致 ORDER BY created_at DESC 不稳定）
    t.db.insert(&sample_row("req-1", Some(body))).unwrap();
    t.db.insert(&sample_row("req-2", Some(body))).unwrap();
    {
        let conn = t.db.conn.lock().unwrap();
        conn.execute(
            "UPDATE requests SET created_at = 1000 WHERE request_id = 'req-1'",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE requests SET created_at = 2000 WHERE request_id = 'req-2'",
            [],
        )
        .unwrap();
    }
    // 另一个 session（应被过滤掉）
    let mut other = sample_row("req-3", Some(body));
    other.session_id = Some("other-sess".into());
    t.db.insert(&other).unwrap();

    let list = t.db.list_by_session("sess-1").expect("list");
    assert_eq!(list.len(), 2, "只返回目标 session 的记录");
    assert_eq!(list[0].request_id, "req-2", "created_at 倒序，最新在前");
    assert_eq!(list[1].request_id, "req-1");
    // 列表不带 body
    assert!(list.iter().all(|e| e.raw_size == body.len() as i64));

    let empty = t.db.list_by_session("").expect("empty");
    assert!(empty.is_empty(), "空 session 应返回空");
}

#[test]
fn get_detail_returns_body_raw_text() {
    let t = TempDb::new();
    let body = br#"{"model":"claude-sonnet-5","stream":true}"#;
    t.db.insert(&sample_row("req-D1", Some(body))).unwrap();

    let detail = t.db.get_detail("req-D1").expect("detail").expect("exists");
    assert_eq!(detail.meta.model, "claude-sonnet-5");
    assert_eq!(detail.meta.raw_size, body.len() as i64);
    // body 原文是未压缩 JSON 文本
    assert_eq!(detail.body.as_deref(), Some(r#"{"model":"claude-sonnet-5","stream":true}"#));

    // 不存在的 id → None
    assert!(t.db.get_detail("nope").expect("no err").is_none());
}
