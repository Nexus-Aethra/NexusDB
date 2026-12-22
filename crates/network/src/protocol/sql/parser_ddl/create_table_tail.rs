// CREATE TABLE 收尾: 主键/约束列号解析与 schema 构建.
use super::super::ast::*;
use super::helpers::FkDefRaw;
use storage::schema::{ColType, Column, TableSchema};

#[allow(clippy::too_many_arguments)]
pub(super) fn finish_create_table(
    table: String,
    mut columns: Vec<Column>,
    mut pk: Option<u16>,
    pk_name: Option<String>,
    index_names: Vec<String>,
    mut unique_names: Vec<String>,
    global_unique_names: Vec<String>,
    composite_unique_names: Vec<Vec<String>>,
    fks: Vec<FkDefRaw>,
    if_not_exists: bool,
    page_size: Option<u16>,
) -> Result<SqlStmt, String> {
    // ⭐ F76: 表级 PRIMARY KEY (col) → 解析列位 (内联 pk 优先); 并置该列 NOT NULL
    if pk.is_none()
        && let Some(n) = &pk_name
    {
        let i = columns
            .iter()
            .position(|c| c.name == *n)
            .ok_or_else(|| format!("PRIMARY KEY on unknown column {n}"))?;
        columns[i].nullable = false;
        pk = Some(i as u16);
    }
    // ⭐ compat (自动主键): 无 PRIMARY KEY 时降级 —
    // L1: 恰一个单列 UNIQUE → 提升为 PK (零膨胀; 该列不重复建唯一索引);
    // L2: 否则注入隐藏自增列 __rowid BIGINT NOT NULL 为 PK (8B, worker 进程级
    // Atomic 递增, seed=启动时间戳 → 免恢复; SELECT * 对外隐藏该列).
    let pk = match pk {
        Some(p) => p,
        None => {
            if unique_names.len() == 1 && global_unique_names.is_empty() {
                let u = unique_names.pop().unwrap();
                columns
                    .iter()
                    .position(|c| c.name == u)
                    .map(|i| i as u16)
                    .ok_or_else(|| format!("UNIQUE on unknown column {u}"))?
            } else {
                if columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case("__rowid"))
                {
                    return Err("column name '__rowid' is reserved for auto rowid".into());
                }
                columns.push(Column {
                    name: "__rowid".to_string(),
                    ty: ColType::I64,
                    nullable: false,
                    default: None,
                });
                (columns.len() - 1) as u16
            }
        }
    };
    let col_pos = |n: &str, what: &str| -> Result<u16, String> {
        columns
            .iter()
            .position(|c| c.name == n)
            .map(|i| i as u16)
            .ok_or_else(|| format!("{what} on unknown column {n}"))
    };
    let mut index_cols: Vec<u16> = Vec::with_capacity(index_names.len());
    for n in &index_names {
        index_cols.push(col_pos(n, "INDEX")?);
    }
    let mut unique_cols: Vec<u16> = Vec::with_capacity(unique_names.len());
    for n in &unique_names {
        unique_cols.push(col_pos(n, "UNIQUE")?);
    }
    let mut global_unique_cols: Vec<u16> = Vec::with_capacity(global_unique_names.len());
    for n in &global_unique_names {
        global_unique_cols.push(col_pos(n, "GLOBAL UNIQUE")?);
    }
    let mut composite_unique_cols: Vec<Vec<u16>> = Vec::with_capacity(composite_unique_names.len());
    for g in &composite_unique_names {
        let mut cols = Vec::with_capacity(g.len());
        for n in g {
            cols.push(col_pos(n, "UNIQUE")?);
        }
        composite_unique_cols.push(cols);
    }
    let mut fk_defs: Vec<storage::schema::FkDef> = Vec::with_capacity(fks.len());
    for fk in &fks {
        let col = col_pos(&fk.col, "FOREIGN KEY")?;
        fk_defs.push(storage::schema::FkDef {
            col,
            ref_table: fk.ref_table.clone(),
            ref_col: fk.ref_col.clone(),
            on_delete: fk.action,
        });
    }
    let schema = TableSchema::new(
        columns,
        pk,
        &index_cols,
        &unique_cols,
        &global_unique_cols,
        &composite_unique_cols,
        &fk_defs,
    )
    .map_err(|e| e.to_string())?;
    Ok(SqlStmt::CreateTable {
        table,
        schema,
        if_not_exists,
        page_size,
    })
}
