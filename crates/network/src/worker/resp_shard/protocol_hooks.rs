// RESP shard 回包处理子模块：protocol_hooks.
use super::super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    group: u32,
    result: &BatchResult,
    worker_id: u32,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let codec = RespCodec::new();
    // ⭐ H2: HTTP KV 回包渲染 (seq 簿记, 与 SQL 钩子互斥)
    if let Some(ctx) = conn.http_ctx.remove(&seq) {
        use crate::protocol::http as h;
        use shard_manager::value_num as vn;
        let cors = crate::http_config::cors_origin();
        let bytes = match (ctx.op, result) {
            (HttpKvOp::Get, BatchResult::GetValue(Some(stored))) => {
                if is_vector_value(stored) {
                    crate::metrics::HTTP_ERRORS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    h::build_response(400, &h::error_body(VECTOR_GET_ERROR), cors, ctx.keep_alive)
                } else {
                    let (tag, payload) = crate::value_codec::decode_value(stored);
                    let val = match tag {
                        vn::TAG_I64 if payload.len() == 8 => {
                            serde_json::json!(i64::from_le_bytes(payload.try_into().unwrap()))
                        }
                        vn::TAG_F64 if payload.len() == 8 => {
                            serde_json::json!(f64::from_le_bytes(payload.try_into().unwrap()))
                        }
                        _ => match std::str::from_utf8(payload) {
                            Ok(s) => serde_json::json!(s),
                            Err(_) => serde_json::json!({
                                "b64": h::base64_encode(payload),
                                "encoding": "base64",
                            }),
                        },
                    };
                    let body = serde_json::to_vec(&serde_json::json!({ "value": val }))
                        .unwrap_or_default();
                    h::build_response(200, &body, cors, ctx.keep_alive)
                }
            }
            (HttpKvOp::Get, BatchResult::GetValue(None)) => {
                h::build_response(404, &h::error_body("not found"), cors, ctx.keep_alive)
            }
            (HttpKvOp::Put, BatchResult::PutOk) => {
                h::build_response(200, br#"{"ok":true}"#, cors, ctx.keep_alive)
            }
            (HttpKvOp::Delete, BatchResult::DeleteExisted(b)) => {
                let body =
                    serde_json::to_vec(&serde_json::json!({ "deleted": b })).unwrap_or_default();
                h::build_response(200, &body, cors, ctx.keep_alive)
            }
            (_, BatchResult::Error(e)) => {
                crate::metrics::HTTP_ERRORS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                h::build_response(500, &h::error_body(e), cors, ctx.keep_alive)
            }
            _ => h::build_response(
                500,
                &h::error_body("unexpected reply"),
                cors,
                ctx.keep_alive,
            ),
        };
        conn.resp_complete(seq, bytes);
        return true;
    }
    // ⭐ F65: 全局 UNIQUE 占坑状态机推进 (优先于其他聚合器)
    if sql_unique_drive(
        conn,
        conn_id,
        seq,
        worker_id,
        result,
        shard_inboxes,
        num_shards,
    ) {
        return true;
    }
    // Segment store 观测聚合 (全 shard 广播: 每 shard 一份 SegmentStoreStats).
    let mut seg_stats_done = false;
    if let Some(agg) = conn.sql_seg_stats.get_mut(&seq) {
        match result {
            BatchResult::SegmentStats(stats) => {
                let shard_s = group.to_string();
                for s in stats {
                    agg.rows.push(vec![
                        storage::row::ColValue::Bytes(shard_s.clone().into_bytes()),
                        storage::row::ColValue::Bytes(s.db.clone().into_bytes()),
                        storage::row::ColValue::Bytes(s.segments.to_string().into_bytes()),
                        storage::row::ColValue::Bytes(s.committed_bytes.to_string().into_bytes()),
                        storage::row::ColValue::Bytes(s.records.to_string().into_bytes()),
                        storage::row::ColValue::Bytes(s.alive_handles.to_string().into_bytes()),
                        storage::row::ColValue::Bytes(s.tombstone_handles.to_string().into_bytes()),
                        storage::row::ColValue::Bytes(s.free_handles.to_string().into_bytes()),
                        storage::row::ColValue::Bytes(
                            s.pending_tombstones.to_string().into_bytes(),
                        ),
                        storage::row::ColValue::Bytes(if s.clean {
                            b"true".to_vec()
                        } else {
                            b"false".to_vec()
                        }),
                    ]);
                }
            }
            BatchResult::Error(e) => agg.error = Some(e.clone()),
            _ => agg.error = Some("unexpected reply".into()),
        }
        agg.remaining = agg.remaining.saturating_sub(1);
        seg_stats_done = agg.remaining == 0;
    }
    if seg_stats_done {
        let agg = conn.sql_seg_stats.remove(&seq).expect("just checked");
        let bin = conn.mysql_binary.remove(&seq);
        let bytes = match agg.error {
            Some(e) => sql_err_bytes(conn.proto, &e),
            None => sysq_render_segment_stats(conn.proto, bin, &agg.spec, &agg.rows),
        };
        conn.resp_complete(seq, bytes);
        return true;
    }
    if conn.sql_seg_stats.contains_key(&seq) {
        return true;
    }
    // ⭐ F66: 系统表 CatalogDump 回调 → 合成虚拟表
    if let Some(spec) = conn.sql_sysq.remove(&seq) {
        let bin = conn.mysql_binary.remove(&seq);
        let bytes = match result {
            BatchResult::Catalog(entries) => {
                // decode schema 字节 (跳过坏的)
                let decoded: Vec<(String, TableSchema)> = entries
                    .iter()
                    .filter_map(|e| {
                        TableSchema::decode(&e.schema)
                            .ok()
                            .map(|s| (e.table.clone(), s))
                    })
                    .collect();
                let meta: std::collections::HashMap<String, (String, u16)> = entries
                    .iter()
                    .map(|e| {
                        (
                            e.table.clone(),
                            (e.format.as_str().to_string(), e.page_size),
                        )
                    })
                    .collect();
                sysq_render_catalog(
                    conn.proto,
                    bin,
                    &spec,
                    &conn.current_db.clone(),
                    &decoded,
                    &meta,
                )
            }
            BatchResult::Error(e) => sql_err_bytes(conn.proto, e),
            _ => sql_err_bytes(conn.proto, "unexpected catalog reply"),
        };
        conn.resp_complete(seq, bytes);
        return true;
    }
    // ⭐ F67 (JOIN): 两表 hash join 状态机推进 (schema 拉取 / 两轮 gather / 完成点)
    if sql_join_drive(
        conn,
        conn_id,
        seq,
        worker_id,
        group,
        result,
        shard_inboxes,
        num_shards,
    ) {
        return true;
    }
    // ⭐ portal: PG 扩展协议 Parse 挂起 (等 schema) 的续跑 — GetSchemaOp 回包到达后
    // 推断参数 OID, 插 pg_stmts, 回 ParseComplete+ParameterDescription+ReadyForQuery.
    if conn.pg_waiting_schema && conn.pg_waiting_schema_seq == seq {
        if let BatchResult::GetValue(Some(bytes)) = result
            && let Ok(s) = TableSchema::decode(bytes)
        {
            let schema = std::sync::Arc::new(s);
            conn.resume_pg_pending_parse(schema);
        } else {
            // schema 拉取失败 → 清挂起并回错
            conn.pg_pending_prepares.clear();
            conn.pg_waiting_schema = false;
            let mut out = std::mem::take(&mut conn.pg_batch).prefix;
            out.extend_from_slice(&crate::protocol::pg::build_error(
                "42P01",
                "relation does not exist",
            ));
            out.extend_from_slice(&crate::protocol::pg::build_ready());
            let s = conn.next_seq;
            conn.next_seq += 1;
            conn.resp_complete(s, out);
        }
        return true;
    }
    // ⭐ X3: SQL 钩子 — schema 拉取续跑 (挂起语句在 schema 到达后继续规划)
    if let Some(pending) = conn.sql_pending.remove(&seq) {
        match result {
            BatchResult::GetValue(Some(bytes)) => match TableSchema::decode(bytes) {
                Ok(s) => {
                    let schema = std::sync::Arc::new(s);
                    // ⭐ W1: 存量表 (GetSchemaOp 拉取) 只填 schema, 不建路由
                    // (启用路由需 CREATE 时刻零数据的完备性前提)
                    conn.sql_cache.borrow_mut().schemas.insert(
                        (pending.db.to_string(), pending.table.clone()),
                        schema.clone(),
                    );
                    // ⭐ 审计 P1-4: 存量表加载时补注 FK 反向索引 (register_fks
                    // 幂等去重) — 否则重启/多 worker 下 incoming_fks 为空,
                    // RESTRICT 预检与 CASCADE 都会静默失效.
                    if !schema.fks.is_empty() {
                        conn.sql_shared
                            .register_fks(&pending.db, &pending.table, &schema);
                    }
                    sql_run_dml(
                        conn,
                        conn_id,
                        seq,
                        worker_id,
                        &pending.db,
                        shard_inboxes,
                        num_shards,
                        schema,
                        pending.stmt,
                    );
                }
                Err(e) => {
                    conn.resp_complete(seq, sql_err_bytes(conn.proto, &format!("bad schema: {e}")));
                }
            },
            BatchResult::GetValue(None) => {
                if conn.resp_hquery.remove(&seq).is_some() {
                    conn.resp_complete(seq, codec.encode_error("HQUERY table has no SQL schema"));
                    return true;
                }
                conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        &format!("table '{}' has no schema (not a SQL table)", pending.table),
                    ),
                );
            }
            BatchResult::Error(e) if conn.resp_hquery.remove(&seq).is_some() => {
                conn.resp_complete(seq, codec.encode_error(e))
            }
            BatchResult::Error(e) => conn.resp_complete(seq, sql_err_bytes(conn.proto, e)),
            _ if conn.resp_hquery.remove(&seq).is_some() => {
                conn.resp_complete(seq, codec.encode_error("unexpected HQUERY schema reply"))
            }
            _ => conn.resp_complete(seq, sql_err_bytes(conn.proto, "unexpected schema reply")),
        }
        return true;
    }
    false
}
