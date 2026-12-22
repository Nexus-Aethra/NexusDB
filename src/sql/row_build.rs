use super::*;

pub(super) fn validate_schema(schema: &TableSchema, table: &str) -> Result<(), SqlError> {
    if schema.columns.is_empty() || schema.pk_col as usize >= schema.columns.len() {
        return Err(SqlError::Storage(format!(
            "invalid schema for table {table}: no valid primary key"
        )));
    }
    Ok(())
}

pub(super) fn visible_columns(schema: &TableSchema) -> Vec<usize> {
    schema
        .columns
        .iter()
        .enumerate()
        .filter(|(index, column)| {
            column.name != "__rowid" && !schema.dropped.contains(&(*index as u16))
        })
        .map(|(index, _)| index)
        .collect()
}

pub(super) fn find_column(schema: &TableSchema, table: &str, name: &str) -> Result<u16, SqlError> {
    let local = if let Some((qualifier, column)) = name.split_once('.') {
        if qualifier.eq_ignore_ascii_case(table) {
            column
        } else {
            return Err(SqlError::ColumnNotFound(name.into()));
        }
    } else {
        name
    };
    schema
        .columns
        .iter()
        .enumerate()
        .find(|(index, column)| {
            column.name.eq_ignore_ascii_case(local) && !schema.dropped.contains(&(*index as u16))
        })
        .map(|(index, _)| index as u16)
        .ok_or_else(|| SqlError::ColumnNotFound(name.into()))
}

pub(super) fn column_meta(column: &storage::schema::Column) -> ColumnMeta {
    ColumnMeta {
        name: column.name.clone(),
        ty: column.ty.into(),
        nullable: column.nullable,
    }
}

pub(super) fn sql_type_name(ty: ColType) -> &'static str {
    match ty {
        ColType::I64 => "bigint",
        ColType::F64 => "double",
        ColType::Str => "text",
        ColType::Bytes => "blob",
        ColType::Bool => "boolean",
        ColType::Date => "date",
        ColType::Time => "time",
        ColType::Timestamp => "timestamp",
        ColType::Json => "json",
        ColType::Uuid => "uuid",
        ColType::Decimal { .. } => "decimal",
    }
}

pub(super) fn render_default(default: &ColDefault) -> String {
    match default {
        ColDefault::Lit(value) => format!("{value:?}"),
        ColDefault::Now => "NOW()".into(),
        ColDefault::UuidGenV4 => "uuid_generate_v4()".into(),
        ColDefault::Serial => "auto_increment".into(),
    }
}

pub(super) fn primary_key_bytes(
    schema: &TableSchema,
    values: &[ColValue],
) -> Result<Vec<u8>, SqlError> {
    let column = schema
        .columns
        .get(schema.pk_col as usize)
        .ok_or_else(|| SqlError::Storage("schema has no primary key column".into()))?;
    let value = values
        .get(schema.pk_col as usize)
        .unwrap_or(&ColValue::Null);
    primary_key_bytes_for_value(column.ty, value)
}

pub(super) fn primary_key_bytes_for_value(
    ty: ColType,
    value: &ColValue,
) -> Result<Vec<u8>, SqlError> {
    match (ty, value) {
        (
            ColType::I64 | ColType::Bool | ColType::Date | ColType::Time | ColType::Timestamp,
            ColValue::I64(value),
        ) => Ok(storage::keyspace::encode_idx(*value).to_vec()),
        (ColType::F64, ColValue::F64(value)) if value.is_finite() => {
            Ok(storage::keyspace::encode_f64_ordered(*value).to_vec())
        }
        (ColType::F64, ColValue::F64(_)) => {
            Err(SqlError::Constraint("PRIMARY KEY must be finite".into()))
        }
        (ColType::Decimal { .. }, ColValue::Decimal(value, _)) => {
            Ok(storage::keyspace::encode_i128_ordered(*value).to_vec())
        }
        (ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid, ColValue::Bytes(value))
            if !value.is_empty() =>
        {
            Ok(value.clone())
        }
        (ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid, ColValue::Bytes(_)) => Err(
            SqlError::Constraint("PRIMARY KEY must not be an empty string".into()),
        ),
        (_, ColValue::Null) => Err(SqlError::Constraint("PRIMARY KEY must not be NULL".into())),
        _ => Err(SqlError::TypeConversion("invalid PRIMARY KEY value".into())),
    }
}

pub(super) fn build_insert_row(
    schema: &TableSchema,
    cols: &[String],
    vals: &[parser::SqlValue],
) -> Result<Vec<ColValue>, SqlError> {
    let mut values = vec![ColValue::Null; schema.columns.len()];
    let mut provided = vec![false; schema.columns.len()];
    let auto_pk = schema
        .columns
        .get(schema.pk_col as usize)
        .filter(|column| column.name == "__rowid")
        .map(|_| schema.pk_col as usize);
    let hidden = |index: usize| auto_pk == Some(index) || schema.dropped.contains(&(index as u16));
    if cols.is_empty() {
        let visible = visible_columns(schema);
        if vals.len() != visible.len() {
            return Err(SqlError::Bind(format!(
                "expected {} values, got {}",
                visible.len(),
                vals.len()
            )));
        }
        for (index, value) in visible.into_iter().zip(vals) {
            values[index] = sql_to_col(schema.columns[index].ty, value)?;
            provided[index] = true;
        }
    } else {
        if cols.len() != vals.len() {
            return Err(SqlError::Bind(
                "column list and VALUES arity mismatch".into(),
            ));
        }
        for (name, value) in cols.iter().zip(vals) {
            if name.eq_ignore_ascii_case("__rowid") {
                return Err(SqlError::Constraint(
                    "__rowid is reserved for an auto-generated primary key".into(),
                ));
            }
            let index = find_column(schema, "", name)? as usize;
            if provided[index] {
                return Err(SqlError::Constraint(format!(
                    "duplicate column in INSERT: {name}"
                )));
            }
            values[index] = sql_to_col(schema.columns[index].ty, value)?;
            provided[index] = true;
        }
    }
    for (index, column) in schema.columns.iter().enumerate() {
        if !provided[index]
            && !hidden(index)
            && let Some(default) = &column.default
        {
            values[index] = eval_default(column.ty, default)?;
        }
    }
    if let Some(index) = auto_pk {
        values[index] = ColValue::I64(next_auto_rowid());
    }
    Ok(values)
}
pub(super) fn eval_default(ty: ColType, default: &ColDefault) -> Result<ColValue, SqlError> {
    Ok(match default {
        ColDefault::Lit(value) => value.clone(),
        ColDefault::Now => ColValue::I64(now_micros()),
        ColDefault::UuidGenV4 if ty == ColType::Uuid => ColValue::Bytes(uuid_v4_bytes()),
        ColDefault::UuidGenV4 => {
            return Err(SqlError::TypeConversion(
                "uuid_generate_v4() default requires a UUID column".into(),
            ));
        }
        ColDefault::Serial => ColValue::I64(next_auto_rowid()),
    })
}

pub(super) fn next_auto_rowid() -> i64 {
    static NEXT: AtomicI64 = AtomicI64::new(0);
    let now = now_micros();
    match NEXT.try_update(AtomicOrdering::AcqRel, AtomicOrdering::Acquire, |current| {
        if current == 0 {
            Some(now)
        } else {
            current.checked_add(1)
        }
    }) {
        Ok(0) => now,
        Ok(previous) => previous.saturating_add(1),
        Err(_) => now,
    }
}

pub(super) fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_micros() as i64)
        .unwrap_or(0)
}

pub(super) fn uuid_v4_bytes() -> Vec<u8> {
    static COUNTER: AtomicI64 = AtomicI64::new(0);
    let time = now_micros() as u64;
    let counter = COUNTER.fetch_add(1, AtomicOrdering::Relaxed) as u64;
    let mix = counter.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let mut bytes = [0u8; 16];
    bytes[0..4].copy_from_slice(&(time as u32).to_le_bytes());
    bytes[4..8].copy_from_slice(&((time >> 32) as u32).to_le_bytes());
    bytes[8..12].copy_from_slice(&(mix as u32).to_le_bytes());
    bytes[12..16].copy_from_slice(&counter.to_le_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes.to_vec()
}

pub(super) fn build_update_sets(
    schema: &TableSchema,
    table: &str,
    sets: Vec<(String, parser::SqlValue)>,
) -> Result<Vec<(u16, SetVal)>, SqlError> {
    let mut output = Vec::with_capacity(sets.len());
    for (name, value) in sets {
        let index = find_column(schema, table, &name)?;
        if output.iter().any(|(existing, _)| *existing == index) {
            return Err(SqlError::Constraint(format!(
                "duplicate column in UPDATE: {name}"
            )));
        }
        if index == schema.pk_col {
            if let parser::SqlValue::ColRef(reference) = &value
                && reference.eq_ignore_ascii_case(&name)
            {
                continue;
            }
            return Err(SqlError::Constraint(
                "cannot UPDATE PRIMARY KEY column".into(),
            ));
        }
        let set = match value {
            parser::SqlValue::ColRef(reference) => {
                SetVal::Expr(RowExpr::Col(find_column(schema, table, &reference)?))
            }
            parser::SqlValue::Expr(expression) => {
                SetVal::Expr(scalar_to_row_expr(schema, table, &expression)?)
            }
            other => {
                let value = sql_to_col(schema.columns[index as usize].ty, &other)?;
                if value == ColValue::Null && !schema.columns[index as usize].nullable {
                    return Err(SqlError::Constraint(format!("column '{name}' is NOT NULL")));
                }
                SetVal::Val(value)
            }
        };
        output.push((index, set));
    }
    Ok(output)
}

pub(super) fn scalar_to_row_expr(
    schema: &TableSchema,
    table: &str,
    expression: &ScalarExpr,
) -> Result<RowExpr, SqlError> {
    Ok(match expression {
        ScalarExpr::Col(name) => RowExpr::Col(find_column(schema, table, name)?),
        ScalarExpr::Lit(value) => RowExpr::Lit(match value {
            parser::SqlValue::Null => ColValue::Null,
            parser::SqlValue::Int(value) => ColValue::I64(*value),
            parser::SqlValue::Float(value) => ColValue::F64(*value),
            parser::SqlValue::Str(value) => ColValue::Bytes(value.clone()),
            other => {
                return Err(SqlError::Unsupported(format!(
                    "unsupported UPDATE expression literal: {other:?}"
                )));
            }
        }),
        ScalarExpr::Not(inner) => RowExpr::Not(Box::new(scalar_to_row_expr(schema, table, inner)?)),
        ScalarExpr::Bin { op, l, r } => RowExpr::Bin {
            op: match op {
                parser::ArithOp::Add => RowArith::Add,
                parser::ArithOp::Sub => RowArith::Sub,
                parser::ArithOp::Mul => RowArith::Mul,
                parser::ArithOp::Div => RowArith::Div,
            },
            l: Box::new(scalar_to_row_expr(schema, table, l)?),
            r: Box::new(scalar_to_row_expr(schema, table, r)?),
        },
        ScalarExpr::JsonGet { .. } => {
            return Err(SqlError::Unsupported(
                "JSON field expressions in UPDATE are not supported".into(),
            ));
        }
    })
}

pub(super) fn reject_global_unique_writes(
    schema: &TableSchema,
    operation: &str,
) -> Result<(), SqlError> {
    if schema
        .indexes
        .iter()
        .any(|index| index.unique && index.global)
    {
        Err(SqlError::Unsupported(format!(
            "{operation} into a GLOBAL UNIQUE table is not supported by the embedded executor"
        )))
    } else {
        Ok(())
    }
}
