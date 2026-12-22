// DDL / 适配器 / DESCRIBE 杂项语句执行。
use super::super::*;

pub(super) fn run_ddl_stub(conn: &mut ConnState, seq: u64) {
    conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_set_resp_row_adapter(
    conn: &mut ConnState,
    conn_id: u64,
    seq: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    schema: std::sync::Arc<TableSchema>,
    table: String,
    enabled: bool,
) {
    let new_schema = schema.with_resp_row_adapter(enabled);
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

pub(super) fn run_describe(conn: &mut ConnState, seq: u64, schema: std::sync::Arc<TableSchema>) {
    let mut rows: Vec<Vec<ColValue>> = Vec::new();
    for (i, col) in schema.columns.iter().enumerate() {
        if schema.dropped.contains(&(i as u16)) {
            continue;
        }
        let ty = coltype_sql_name(col.ty);
        let key = if i as u16 == schema.pk_col {
            "PRI"
        } else if let Some(idx) = schema.indexes.iter().find(|x| x.col == i as u16) {
            if idx.unique { "UNI" } else { "MUL" }
        } else {
            ""
        };
        rows.push(vec![
            ColValue::Bytes(col.name.as_bytes().to_vec()),
            ColValue::Bytes(ty.as_bytes().to_vec()),
            ColValue::Bytes(if col.nullable {
                b"YES".to_vec()
            } else {
                b"NO".to_vec()
            }),
            ColValue::Bytes(key.as_bytes().to_vec()),
        ]);
    }
    let cols: [(&str, ColType); 4] = [
        ("Field", ColType::Str),
        ("Type", ColType::Str),
        ("Null", ColType::Str),
        ("Key", ColType::Str),
    ];
    let bin = conn.mysql_binary.remove(&seq);
    conn.resp_complete(seq, sql_rows_bytes(conn.proto, bin, &cols, &rows));
}
