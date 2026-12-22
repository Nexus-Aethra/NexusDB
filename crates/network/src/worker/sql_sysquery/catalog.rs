//! CatalogDump 快照虚拟表合成 (tables/columns/pg_*).

use super::super::*;
use super::render::{sysq_exists, sysq_finish};
use super::spec::{SysQuerySpec, coltype_sql_name, sbytes};

/// ⭐ F66: 需 catalog 快照的虚拟表合成 (tables/columns/key_column_usage/pg_*).
/// `entries` = CatalogDump 回的 (table_name, TableSchema).
pub(crate) fn sysq_render_catalog(
    proto: ProtocolKind,
    binary: bool,
    spec: &SysQuerySpec,
    db: &str,
    entries: &[(String, TableSchema)],
    meta: &std::collections::HashMap<String, (String, u16)>,
) -> Vec<u8> {
    let key = (spec.catalog.as_str(), spec.table.as_str());
    // ⭐ F66: SHOW TABLES 动态列名 (函数级存活, 避免每次查询泄漏)
    let tables_in = format!("Tables_in_{db}");
    let (all_cols, rows): (Vec<&str>, Vec<Vec<ColValue>>) = match key {
        // ⭐ F66: SHOW [FULL] TABLES — 列名 Tables_in_<db> [+ Table_type]
        ("__show__", "tables") | ("__show__", "full_tables") => {
            let full = spec.table == "full_tables";
            let mut rows = Vec::new();
            for (t, _) in entries {
                if full {
                    rows.push(vec![sbytes(t), sbytes("BASE TABLE")]);
                } else {
                    rows.push(vec![sbytes(t)]);
                }
            }
            if full {
                (vec![tables_in.as_str(), "Table_type"], rows)
            } else {
                (vec![tables_in.as_str()], rows)
            }
        }
        // ⭐ F66: SHOW [FULL] COLUMNS FROM t — Field/Type/Null/Key/Default/Extra
        ("__show__", "columns") | ("__show__", "full_columns") => {
            let full = spec.table == "full_columns";
            // 从 __table__ cond 取目标表名
            let target = spec
                .conds
                .leaves()
                .into_iter()
                .find(|c| c.col == "__table__")
                .and_then(|c| match &c.val {
                    crate::protocol::sql::SqlValue::Str(b) => {
                        Some(String::from_utf8_lossy(b).to_string())
                    }
                    _ => None,
                });
            let mut rows = Vec::new();
            for (t, sc) in entries {
                if let Some(tt) = &target
                    && !t.eq_ignore_ascii_case(tt)
                {
                    continue;
                }
                for (i, c) in sc.columns.iter().enumerate() {
                    let key = if i as u16 == sc.pk_col {
                        "PRI"
                    } else if let Some(idx) = sc.indexes.iter().find(|x| x.col == i as u16) {
                        if idx.unique { "UNI" } else { "MUL" }
                    } else {
                        ""
                    };
                    let mut row = vec![
                        sbytes(&c.name),
                        sbytes(coltype_sql_name(c.ty)),
                        sbytes(if c.nullable { "YES" } else { "NO" }),
                        sbytes(key),
                        ColValue::Null, // Default
                        sbytes(""),     // Extra
                    ];
                    if full {
                        row.push(ColValue::Null); // Collation
                        row.push(sbytes("select,insert,update,references")); // Privileges
                        row.push(sbytes("")); // Comment
                    }
                    rows.push(row);
                }
            }
            if full {
                (
                    vec![
                        "Field",
                        "Type",
                        "Null",
                        "Key",
                        "Default",
                        "Extra",
                        "Collation",
                        "Privileges",
                        "Comment",
                    ],
                    rows,
                )
            } else {
                (
                    vec!["Field", "Type", "Null", "Key", "Default", "Extra"],
                    rows,
                )
            }
        }
        // ⭐ F66: SHOW CREATE TABLE t — 重建 MySQL DDL (SQLAlchemy 从此解析列)
        ("__show__", "create_table") => {
            let target = spec
                .conds
                .leaves()
                .into_iter()
                .find(|c| c.col == "__table__")
                .and_then(|c| match &c.val {
                    crate::protocol::sql::SqlValue::Str(b) => {
                        Some(String::from_utf8_lossy(b).to_string())
                    }
                    _ => None,
                })
                .unwrap_or_default();
            let mut rows = Vec::new();
            if let Some((t, sc)) = entries
                .iter()
                .find(|(t, _)| t.eq_ignore_ascii_case(&target))
            {
                let mut lines: Vec<String> = Vec::new();
                for (i, c) in sc.columns.iter().enumerate() {
                    let ty: std::borrow::Cow<str> = match c.ty {
                        ColType::I64 => "int".into(),
                        ColType::F64 => "double".into(),
                        ColType::Str => "text".into(),
                        ColType::Bytes => "blob".into(),
                        ColType::Bool => "tinyint(1)".into(),
                        ColType::Date => "date".into(),
                        ColType::Time => "time".into(),
                        ColType::Timestamp => "timestamp".into(),
                        ColType::Json => "json".into(),
                        ColType::Uuid => "char(36)".into(),
                        ColType::Decimal { precision, scale } => {
                            format!("decimal({precision},{scale})").into()
                        }
                    };
                    let nullness = if i as u16 == sc.pk_col || !c.nullable {
                        " NOT NULL".to_string()
                    } else {
                        " DEFAULT NULL".to_string()
                    };
                    lines.push(format!("  `{}` {}{}", c.name, ty, nullness));
                }
                let pkc = &sc.columns[sc.pk_col as usize].name;
                lines.push(format!("  PRIMARY KEY (`{pkc}`)"));
                for idx in &sc.indexes {
                    let cn = &sc.columns[idx.col as usize].name;
                    if idx.unique {
                        lines.push(format!("  UNIQUE KEY `{cn}` (`{cn}`)"));
                    } else {
                        lines.push(format!("  KEY `{cn}` (`{cn}`)"));
                    }
                }
                let page_size = meta
                    .get(t)
                    .map(|(_, page_size)| *page_size)
                    .unwrap_or(storage::TABLE_DEFAULT_PAGE_SIZE);
                let ddl = format!(
                    "CREATE TABLE `{}` (\n{}\n) DEFAULT CHARSET=utf8mb4 PAGE_SIZE={}",
                    t,
                    lines.join(",\n"),
                    page_size
                );
                rows.push(vec![sbytes(t), sbytes(&ddl)]);
            }
            (vec!["Table", "Create Table"], rows)
        }
        ("information_schema", "tables") => (
            vec![
                "table_catalog",
                "table_schema",
                "table_name",
                "table_type",
                "engine",
                "page_size",
            ],
            entries
                .iter()
                .map(|(t, _)| {
                    let page_size = meta
                        .get(t)
                        .map(|(_, page_size)| *page_size)
                        .unwrap_or(storage::TABLE_DEFAULT_PAGE_SIZE);
                    // ⭐ PG 兼容: table_schema 固定 'public' (migrator 以 'public' 探表)
                    vec![
                        sbytes("def"),
                        sbytes("public"),
                        sbytes(t),
                        sbytes("BASE TABLE"),
                        sbytes("segment_v2"),
                        sbytes(&page_size.to_string()),
                    ]
                })
                .collect(),
        ),
        ("information_schema", "columns") => {
            let cols = vec![
                "table_catalog",
                "table_schema",
                "table_name",
                "column_name",
                "ordinal_position",
                "is_nullable",
                "data_type",
                "column_default",
            ];
            let mut rows = Vec::new();
            for (t, sc) in entries {
                for (i, c) in sc.columns.iter().enumerate() {
                    rows.push(vec![
                        sbytes("def"),
                        sbytes(db),
                        sbytes(t),
                        sbytes(&c.name),
                        sbytes(&(i + 1).to_string()),
                        sbytes(if c.nullable { "YES" } else { "NO" }),
                        sbytes(coltype_sql_name(c.ty)),
                        ColValue::Null,
                    ]);
                }
            }
            (cols, rows)
        }
        ("information_schema", "key_column_usage") => {
            let cols = vec![
                "table_schema",
                "table_name",
                "column_name",
                "constraint_name",
                "ordinal_position",
            ];
            let mut rows = Vec::new();
            for (t, sc) in entries {
                // pk
                let pkc = &sc.columns[sc.pk_col as usize].name;
                rows.push(vec![
                    sbytes(db),
                    sbytes(t),
                    sbytes(pkc),
                    sbytes("PRIMARY"),
                    sbytes("1"),
                ]);
                // unique 索引
                for idx in sc.indexes.iter().filter(|i| i.unique) {
                    let cn = &sc.columns[idx.col as usize].name;
                    rows.push(vec![
                        sbytes(db),
                        sbytes(t),
                        sbytes(cn),
                        sbytes(&format!("uniq_{cn}")),
                        sbytes("1"),
                    ]);
                }
            }
            (cols, rows)
        }
        ("pg_catalog", "pg_class") => (
            vec!["relname", "relkind", "oid"],
            entries
                .iter()
                .enumerate()
                .map(|(i, (t, _))| {
                    vec![sbytes(t), sbytes("r"), sbytes(&(i as u32 + 1).to_string())]
                })
                .collect(),
        ),
        ("pg_catalog", "pg_attribute") => {
            let cols = vec!["attrelid", "attname", "attnum", "attnotnull"];
            let mut rows = Vec::new();
            for (ri, (_, sc)) in entries.iter().enumerate() {
                for (i, c) in sc.columns.iter().enumerate() {
                    rows.push(vec![
                        sbytes(&(ri as u32 + 1).to_string()),
                        sbytes(&c.name),
                        sbytes(&(i + 1).to_string()),
                        sbytes(if c.nullable { "f" } else { "t" }),
                    ]);
                }
            }
            (cols, rows)
        }
        // 未知系统表 → 空结果 (工具探测容错)
        _ => (vec!["unknown"], vec![]),
    };
    if spec.exists {
        return sysq_exists(proto, binary, spec, &all_cols, rows);
    }
    sysq_finish(proto, binary, spec, &all_cols, rows)
}
