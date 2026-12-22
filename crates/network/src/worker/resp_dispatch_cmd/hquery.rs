// RESP 命令分发子模块：hquery 命令族。
use super::super::*;

pub(super) fn matches(cmd: &RespCommand) -> bool {
    matches!(cmd, RespCommand::HQuery { .. })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch(
    conn: &mut ConnState,
    conn_id: u64,
    worker_id: u32,
    seq: u64,
    codec: &RespCodec,
    db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    cmd: RespCommand,
) {
    match cmd {
        RespCommand::HQuery {
            table: query_table,
            terms,
            fields,
            limit,
        } => {
            let Ok(table_name) = std::str::from_utf8(&query_table) else {
                conn.resp_complete(seq, codec.encode_error("HQUERY table must be UTF-8"));
                return;
            };
            if fields.is_empty() || terms.len() > 8 || fields.len() > 32 {
                conn.resp_complete(seq, codec.encode_error("HQUERY exceeds v1 limits"));
                return;
            }
            let mut conds = Vec::with_capacity(terms.len());
            for (col, op, val) in terms {
                let (Ok(col), Ok(op)) = (std::str::from_utf8(&col), std::str::from_utf8(&op))
                else {
                    conn.resp_complete(
                        seq,
                        codec.encode_error("HQUERY identifiers/operators must be UTF-8"),
                    );
                    return;
                };
                let op = match op {
                    "=" => CmpOp::Eq,
                    ">" => CmpOp::Gt,
                    ">=" => CmpOp::Ge,
                    "<" => CmpOp::Lt,
                    "<=" => CmpOp::Le,
                    _ => unreachable!("RESP parser checked HQUERY operator"),
                };
                conds.push(Pred::Leaf(Cond {
                    col: col.to_string(),
                    op,
                    val: SqlValue::Str(val),
                    set: Vec::new(),
                    is_null_check: false,
                }));
            }
            let mut items = Vec::with_capacity(fields.len());
            for field in fields {
                let Ok(field) = std::str::from_utf8(&field) else {
                    conn.resp_complete(seq, codec.encode_error("HQUERY field must be UTF-8"));
                    return;
                };
                items.push(sql::SelectItem::Col {
                    name: field.to_string(),
                    alias: None,
                });
            }
            conn.resp_hquery.insert(seq, RespHQueryCtx);
            sql_dispatch_stmt(
                conn,
                conn_id,
                seq,
                worker_id,
                db,
                db,
                db_view,
                shard_inboxes,
                num_shards,
                SqlStmt::Select {
                    table: table_name.to_string(),
                    items,
                    conds: Pred::And(conds),
                    limit: Some(limit),
                    order: Vec::new(),
                    offset: None,
                    group_by: Vec::new(),
                    having: Pred::And(Vec::new()),
                    limit_param: None,
                    offset_param: None,
                },
            );
        }
        _ => unreachable!("command not handled by hquery dispatcher"),
    }
}
