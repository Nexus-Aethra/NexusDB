// ALTER TABLE 执行。
use super::super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    schema: std::sync::Arc<TableSchema>,
    table: String,
    add: Option<storage::schema::Column>,
    drop: Option<String>,
    if_not_exists: bool,
) {
    // ⭐ compat: DROP COLUMN
    if let Some(drop_col) = drop {
        let Some(col_idx) = schema.col_by_name(&drop_col) else {
            conn.resp_complete(
                seq,
                sql_err_bytes_e(
                    conn.proto,
                    &SqlError::new(
                        SqlErrorCode::UnknownColumn,
                        format!("unknown column '{drop_col}'"),
                    ),
                ),
            );
            return;
        };
        let new_schema = match schema.with_dropped_column(col_idx) {
            Ok(s) => s,
            Err(_) => {
                conn.resp_complete(seq, sql_err_bytes(conn.proto, "drop column failed"));
                return;
            }
        };
        let bytes = new_schema.encode();
        let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
        conn.sql_ddl_agg.insert(
            seq,
            SqlDdlAgg {
                remaining: num_shards,
                error: None,
                key: (db.to_string(), table),
                schema: std::sync::Arc::new(new_schema),
                alter: true,
            },
        );
        for sid in 0..num_shards {
            let op = BatchOp::SetSchemaOp {
                db: db.clone(),
                table: table_arc.clone(),
                bytes: bytes.clone(),
                page_size: None,
            };
            push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
        }
        return;
    }
    let add = match add {
        Some(a) => a,
        None => {
            conn.resp_complete(seq, sql_err_bytes(conn.proto, "ALTER with no action"));
            return;
        }
    };
    // ⭐ compat: ADD COLUMN IF NOT EXISTS — 列已存在时静默跳过
    if if_not_exists && schema.col_by_name(&add.name).is_some() {
        conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
        return;
    }
    if schema.col_by_name(&add.name).is_some() {
        conn.resp_complete(
            seq,
            sql_err_bytes(conn.proto, &format!("duplicate column name '{}'", add.name)),
        );
        return;
    }
    let new_schema = match schema.with_added_column(add) {
        Ok(s) => s,
        Err(_) => {
            conn.resp_complete(
                seq,
                sql_err_bytes(conn.proto, "too many ALTER TABLE versions (v1 limit)"),
            );
            return;
        }
    };
    let bytes = new_schema.encode();
    let table_arc: std::sync::Arc<str> = std::sync::Arc::from(table.as_str());
    conn.sql_ddl_agg.insert(
        seq,
        SqlDdlAgg {
            remaining: num_shards,
            error: None,
            key: (db.to_string(), table),
            schema: std::sync::Arc::new(new_schema),
            alter: true,
        },
    );
    for sid in 0..num_shards {
        let op = BatchOp::SetSchemaOp {
            db: db.clone(),
            table: table_arc.clone(),
            bytes: bytes.clone(),
            page_size: None,
        };
        push_task_grouped(conn_id, seq, worker_id, sid as u32, sid, op, shard_inboxes);
    }
}
