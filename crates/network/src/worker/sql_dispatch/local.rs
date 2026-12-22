//! Worker-local SQL statements (stubs, session commands, local rendering).

use super::super::*;

pub(super) fn dispatch_local(
    conn: &mut ConnState,
    seq: u64,
    db: &std::sync::Arc<str>,
    default_db: &std::sync::Arc<str>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    stmt: SqlStmt,
) {
    match stmt {
        // ⭐ 2026-10-17 (审计 P2): 独立 CREATE INDEX 显式报错.
        // 旧实现吞掉返回 OK — 客户端以为索引已建, 实际查询计划毫无变化
        // (静默降级). 表内联索引 (CREATE TABLE ... INDEX(col)) 本就支持,
        // 这里明确指引, 绝不静默.
        SqlStmt::CreateIndex { .. } => {
            conn.resp_complete(
                seq,
                sql_err_bytes(
                    conn.proto,
                    "standalone CREATE INDEX is not supported;                      declare indexes inline: CREATE TABLE t (..., INDEX(col))",
                ),
            );
        }
        // ⭐ compat: PG 专有 DDL 吞掉 (EXTENSION/FUNCTION/TRIGGER/SEQUENCE/DROP TRIGGER/INDEX)
        SqlStmt::DdlStub => {
            conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
        }
        // ⭐ S3: 工具命令 (worker 本地, 零任务)
        SqlStmt::SetStub => {
            conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
        }
        SqlStmt::VersionStub => {
            let ver: &[u8] = if conn.proto == ProtocolKind::Pg {
                b"PostgreSQL 16.0 (NexusDB)"
            } else {
                b"8.0.35-NexusDB"
            };
            let bin = conn.mysql_binary.remove(&seq);
            conn.resp_complete(
                seq,
                sql_rows_bytes(
                    conn.proto,
                    bin,
                    &[("version()", ColType::Str)],
                    &[vec![ColValue::Bytes(ver.to_vec())]],
                ),
            );
        }
        // ⭐ S5: SELECT DATABASE() — 当前库名单行
        SqlStmt::DatabaseStub => {
            let bin = conn.mysql_binary.remove(&seq);
            conn.resp_complete(
                seq,
                sql_rows_bytes(
                    conn.proto,
                    bin,
                    &[("DATABASE()", ColType::Str)],
                    &[vec![ColValue::Bytes(db.as_bytes().to_vec())]],
                ),
            );
        }
        // ⭐ compat: SELECT NOW() — 无 FROM 标量函数投影 (常量单行)
        SqlStmt::ScalarSelect { items } => {
            let bin = conn.mysql_binary.remove(&seq);
            match scalar_fn_const_row(&items) {
                Ok((cref, row)) => {
                    let cols: Vec<(&str, ColType)> =
                        cref.iter().map(|(n, t)| (n.as_str(), *t)).collect();
                    conn.resp_complete(seq, sql_rows_bytes(conn.proto, bin, &cols, &[row]))
                }
                Err(e) => conn.resp_complete(seq, sql_err_bytes(conn.proto, &e)),
            }
        }
        // ⭐ F66: `SELECT @@var` 系统变量 — 回合理值单行 (SQLAlchemy 初始化)
        SqlStmt::SystemVarStub { vars } => {
            let bin = conn.mysql_binary.remove(&seq);
            let vals: Vec<(String, String)> = vars
                .iter()
                .map(|v| {
                    let key = v.rsplit('.').next().unwrap_or(v).to_ascii_lowercase();
                    let val = match key.as_str() {
                        // ⭐ 审计 P3 (2026-10-17): 按本连接**实际**隔离级别回答.
                        // 旧实现恒返 "READ-COMMITTED" — 客户端 (ORM/驱动) 在
                        // SERIALIZABLE 事务里读到错误等级, 可能据此做错误的重试/
                        // 缓存决策. 无事务时按会话默认 (RC).
                        "transaction_isolation" | "tx_isolation" => match conn.txn.as_ref() {
                            // 四级 SQL 隔离级别在本实现归并为两档 (见 ast::TxnIso):
                            // RU/RR 分别归并到 RC/Serializable, 故这里按实际档位回答.
                            Some(t) => match t.iso {
                                sql::TxnIso::Serializable => "SERIALIZABLE",
                                sql::TxnIso::ReadCommitted => "READ-COMMITTED",
                            },
                            None => "READ-COMMITTED",
                        },
                        "version" => "8.0.0-nexusdb",
                        "version_comment" => "NexusDB",
                        "sql_mode" => "",
                        "lower_case_table_names" => "0",
                        "autocommit" => "1",
                        "max_allowed_packet" => "16777216",
                        "character_set_client"
                        | "character_set_connection"
                        | "character_set_results" => "utf8mb4",
                        _ => "",
                    };
                    (format!("@@{v}"), val.to_string())
                })
                .collect();
            let cols: Vec<(&str, ColType)> = vals
                .iter()
                .map(|(n, _)| (n.as_str(), ColType::Str))
                .collect();
            let row: Vec<ColValue> = vals
                .iter()
                .map(|(_, val)| ColValue::Bytes(val.as_bytes().to_vec()))
                .collect();
            conn.resp_complete(seq, sql_rows_bytes(conn.proto, bin, &cols, &[row]));
        }
        SqlStmt::Use { db: name } => {
            // 校验存在 (default 库隐式不入 resolver, 特判)
            if name.as_str() == default_db.as_ref() || db_view.id_of(&name).is_some() {
                conn.current_db = std::sync::Arc::from(name.as_str());
                conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0));
            } else {
                conn.resp_complete(
                    seq,
                    sql_err_bytes(conn.proto, &format!("Unknown database '{name}'")),
                );
            }
        }
        // ⭐ PG 兼容: CREATE DATABASE — 集群控制面 2PC 建库 (同步低频)
        SqlStmt::CreateDb { name, page_size } => match conn.sql_shared.cluster_ctl() {
            Some(mgr) => match match page_size {
                Some(page_size) => mgr.create_db_with_page_size(&name, page_size),
                None => mgr.create_db(&name),
            } {
                Ok(()) => conn.resp_complete(seq, sql_ok_bytes(conn.proto, 0)),
                Err(e) => conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        &format!("database \"{name}\" create failed: {e}"),
                    ),
                ),
            },
            None => {
                conn.resp_complete(
                    seq,
                    sql_err_bytes(
                        conn.proto,
                        "cluster control plane not available (CREATE DATABASE)",
                    ),
                );
            }
        },
        _ => unreachable!("non-local statement routed to local dispatcher"),
    }
}
