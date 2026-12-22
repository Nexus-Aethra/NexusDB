// RESP shard 回包处理子模块：row_ctx.
use super::super::*;
use super::sql_reply::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn handle(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    result: &BatchResult,
    worker_id: u32,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
) -> bool {
    let codec = RespCodec::new();
    // ⭐ X3: SELECT pk 点查 — decode + 全条件过滤 → 0/1 行 (⭐ S2: COUNT → 计数)
    if let Some(ctx) = conn.sql_row_ctx.remove(&seq) {
        let bin = conn.mysql_binary.remove(&seq);
        // ⭐ v2 (F62): SERIALIZABLE 读集记录 — 首读指纹为准 (entry 不覆盖);
        // RYOW 命中 write_set 的读不经此路径 (读自己的写无需验证)
        if let Some(key) = ctx.read_key.clone()
            && let Some(txn) = conn.txn.as_mut()
        {
            let fp = match &result {
                BatchResult::GetValue(Some(row)) => Some(storage::wal::crc32(row)),
                _ => None,
            };
            txn.read_set.entry(key).or_insert(fp);
        }
        let bytes = match result {
            BatchResult::GetValue(Some(row)) => {
                match storage::row::decode_row(&ctx.schema, row) {
                    Ok(mut values) => {
                        // ⭐ RYOW (F63): 事务内 UPDATE 基于此盘行 → 叠加未提交 sets
                        // (表达式对叠加中的 values 求值 — 与 row_update 同语义)
                        for (ci, sv) in &ctx.ryow_overlay {
                            let nv = match sv {
                                storage::row::SetVal::Val(cv) => cv.clone(),
                                storage::row::SetVal::Expr(e) => {
                                    storage::row::eval_row_expr(e, &values)
                                }
                            };
                            if let Some(slot) = values.get_mut(*ci as usize) {
                                *slot = nv;
                            }
                        }
                        let hit = eval_pred(&ctx.schema, &values, &ctx.conds);
                        // ⭐ F71: 内层子查询 → 捕获 0/1 行 (投影/计数) 而非渲染
                        if conn.sql_subq.contains_key(&seq) {
                            let captured: Vec<Vec<ColValue>> = if !hit {
                                vec![]
                            } else if ctx.count {
                                vec![vec![ColValue::I64(1)]]
                            } else {
                                vec![
                                    ctx.proj
                                        .iter()
                                        .map(|&i| values[i as usize].clone())
                                        .collect(),
                                ]
                            };
                            sql_subq_advance(
                                conn,
                                conn_id,
                                seq,
                                worker_id,
                                default_db,
                                db_view,
                                shard_inboxes,
                                num_shards,
                                captured,
                            );
                            return true;
                        }
                        // ⭐ F72: 派生表内层 (pk 点查形态) → 物化后 worker 内存执行外层
                        if conn.sql_derived.contains_key(&seq) {
                            let (cols, captured) = derived_capture_rowctx(&ctx, hit, &values);
                            finish_derived(
                                conn,
                                conn_id,
                                seq,
                                worker_id,
                                bin,
                                shard_inboxes,
                                num_shards,
                                cols,
                                captured,
                            );
                            return true;
                        }
                        if conn.resp_hquery.remove(&seq).is_some() {
                            let rows = if hit {
                                vec![
                                    ctx.proj
                                        .iter()
                                        .map(|&i| values[i as usize].clone())
                                        .collect(),
                                ]
                            } else {
                                Vec::new()
                            };
                            let cols: Vec<(String, ColType)> = ctx
                                .proj
                                .iter()
                                .map(|&i| {
                                    let c = &ctx.schema.columns[i as usize];
                                    (c.name.clone(), c.ty)
                                })
                                .collect();
                            conn.resp_complete(seq, resp_hquery_rows(&codec, &cols, &rows));
                            return true;
                        }
                        if hit {
                            if ctx.count {
                                render_sql_count(conn.proto, bin, 1)
                            } else {
                                render_sql_rows(
                                    conn.proto,
                                    bin,
                                    &ctx.schema,
                                    &ctx.proj,
                                    &ctx.out_names,
                                    &[values],
                                )
                            }
                        } else if ctx.count {
                            render_sql_count(conn.proto, bin, 0)
                        } else {
                            render_sql_rows(
                                conn.proto,
                                bin,
                                &ctx.schema,
                                &ctx.proj,
                                &ctx.out_names,
                                &[],
                            )
                        }
                    }
                    Err(e) => sql_err_bytes(conn.proto, &e.to_string()),
                }
            }
            BatchResult::GetValue(None) if conn.sql_subq.contains_key(&seq) => {
                // ⭐ F71: 内层子查询空结果
                let captured: Vec<Vec<ColValue>> = if ctx.count {
                    vec![vec![ColValue::I64(0)]]
                } else {
                    vec![]
                };
                sql_subq_advance(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    captured,
                );
                return true;
            }
            BatchResult::GetValue(None) if conn.sql_derived.contains_key(&seq) => {
                // ⭐ F72: 派生表内层空结果
                let (cols, captured) = derived_capture_rowctx(&ctx, false, &[]);
                finish_derived(
                    conn,
                    conn_id,
                    seq,
                    worker_id,
                    bin,
                    shard_inboxes,
                    num_shards,
                    cols,
                    captured,
                );
                return true;
            }
            BatchResult::GetValue(None) if conn.resp_hquery.remove(&seq).is_some() => {
                b"*0\r\n".to_vec()
            }
            BatchResult::GetValue(None) if ctx.count => render_sql_count(conn.proto, bin, 0),
            BatchResult::GetValue(None) => {
                render_sql_rows(conn.proto, bin, &ctx.schema, &ctx.proj, &ctx.out_names, &[])
            }
            BatchResult::Error(e) => sql_err_bytes(conn.proto, e),
            _ => sql_err_bytes(conn.proto, "unexpected reply"),
        };
        conn.resp_complete(seq, bytes);
        return true;
    }
    false
}
