use super::*;

pub(super) fn validate_pred(
    schema: &TableSchema,
    table: &str,
    pred: &Pred<Cond>,
) -> Result<(), SqlError> {
    match pred {
        Pred::Leaf(cond) => {
            let index = find_column(schema, table, &cond.col)? as usize;
            if cond.op == CmpOp::JsonExists {
                return Err(SqlError::Unsupported(
                    "JSON EXISTS predicates are not supported".into(),
                ));
            }
            if matches!(
                cond.val,
                parser::SqlValue::Subquery(_)
                    | parser::SqlValue::ColRef(_)
                    | parser::SqlValue::Expr(_)
                    | parser::SqlValue::Param(_)
            ) {
                return Err(SqlError::Unsupported(
                    "subqueries and column-to-column predicates are not supported".into(),
                ));
            }
            if !matches!(cond.val, parser::SqlValue::Null) {
                sql_to_col(schema.columns[index].ty, &cond.val)?;
            }
            for value in &cond.set {
                sql_to_col(schema.columns[index].ty, value)?;
            }
            Ok(())
        }
        Pred::And(children) | Pred::Or(children) => {
            for child in children {
                validate_pred(schema, table, child)?;
            }
            Ok(())
        }
        Pred::Not(inner) => validate_pred(schema, table, inner),
    }
}

pub(super) fn eval_pred(
    schema: &TableSchema,
    table: &str,
    values: &[ColValue],
    pred: &Pred<Cond>,
) -> bool {
    eval_pred_nullable(schema, table, values, pred) == Some(true)
}

pub(super) fn eval_pred_nullable(
    schema: &TableSchema,
    table: &str,
    values: &[ColValue],
    pred: &Pred<Cond>,
) -> Option<bool> {
    match pred {
        Pred::Leaf(cond) => eval_cond(schema, table, values, cond),
        Pred::And(children) => {
            let mut unknown = false;
            for child in children {
                match eval_pred_nullable(schema, table, values, child) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown { None } else { Some(true) }
        }
        Pred::Or(children) => {
            let mut unknown = false;
            for child in children {
                match eval_pred_nullable(schema, table, values, child) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown { None } else { Some(false) }
        }
        Pred::Not(inner) => eval_pred_nullable(schema, table, values, inner).map(|value| !value),
    }
}

pub(super) fn eval_cond(
    schema: &TableSchema,
    table: &str,
    values: &[ColValue],
    cond: &Cond,
) -> Option<bool> {
    let index = find_column(schema, table, &cond.col).ok()? as usize;
    let value = values.get(index)?;
    if cond.is_null_check {
        return Some(match cond.op {
            CmpOp::Eq => *value == ColValue::Null,
            CmpOp::Ne => *value != ColValue::Null,
            _ => false,
        });
    }
    if cond.op == CmpOp::In {
        if *value == ColValue::Null {
            return None;
        }
        let mut matched = false;
        let mut has_null = false;
        for literal in &cond.set {
            if matches!(literal, parser::SqlValue::Null) {
                has_null = true;
                continue;
            }
            let literal = sql_to_col(schema.columns[index].ty, literal).ok()?;
            if compare_col(value, &literal) == Some(Ordering::Equal) {
                matched = true;
                break;
            }
        }
        return Some(matched).filter(|matched| *matched || !has_null);
    }
    if matches!(cond.val, parser::SqlValue::Null) || *value == ColValue::Null {
        return None;
    }
    let literal = sql_to_col(schema.columns[index].ty, &cond.val).ok()?;
    let ordering = compare_col(value, &literal)?;
    Some(match cond.op {
        CmpOp::Eq => ordering == Ordering::Equal,
        CmpOp::Ne => ordering != Ordering::Equal,
        CmpOp::Gt => ordering == Ordering::Greater,
        CmpOp::Ge => ordering != Ordering::Less,
        CmpOp::Lt => ordering == Ordering::Less,
        CmpOp::Le => ordering != Ordering::Greater,
        CmpOp::In => false,
        CmpOp::JsonExists => return None,
    })
}

pub(super) fn extract_pk_equality(
    schema: &TableSchema,
    table: &str,
    pred: &Pred<Cond>,
) -> Result<Option<Vec<u8>>, SqlError> {
    match pred {
        Pred::Leaf(cond) => {
            if cond.op != CmpOp::Eq || find_column(schema, table, &cond.col)? != schema.pk_col {
                return Ok(None);
            }
            if matches!(cond.val, parser::SqlValue::Null) {
                return Ok(None);
            }
            let column = &schema.columns[schema.pk_col as usize];
            let value = sql_to_col(column.ty, &cond.val)?;
            primary_key_bytes_for_value(column.ty, &value).map(Some)
        }
        Pred::And(children) => {
            let mut found: Option<Vec<u8>> = None;
            for child in children {
                if let Some(pk) = extract_pk_equality(schema, table, child)? {
                    if let Some(existing) = &found
                        && existing != &pk
                    {
                        return Ok(None);
                    }
                    found = Some(pk);
                }
            }
            Ok(found)
        }
        Pred::Or(_) | Pred::Not(_) => Ok(None),
    }
}
pub(super) fn distinct_col_key(value: &ColValue) -> String {
    match value {
        ColValue::F64(value) if *value == 0.0 => "f64:0".into(),
        ColValue::F64(value) if value.is_nan() => "f64:NaN".into(),
        _ => format!("{value:?}"),
    }
}

pub(super) fn compare_col(left: &ColValue, right: &ColValue) -> Option<Ordering> {
    match (left, right) {
        (ColValue::Null, ColValue::Null) => Some(Ordering::Equal),
        (ColValue::Null, _) => Some(Ordering::Less),
        (_, ColValue::Null) => Some(Ordering::Greater),
        (ColValue::I64(left), ColValue::I64(right)) => Some(left.cmp(right)),
        (ColValue::I64(left), ColValue::F64(right)) => (*left as f64).partial_cmp(right),
        (ColValue::F64(left), ColValue::I64(right)) => left.partial_cmp(&(*right as f64)),
        (ColValue::F64(left), ColValue::F64(right)) => left.partial_cmp(right),
        (ColValue::Bytes(left), ColValue::Bytes(right)) => Some(left.cmp(right)),
        (ColValue::Decimal(left, left_scale), ColValue::Decimal(right, right_scale)) => {
            let scale = (*left_scale).max(*right_scale);
            let left = left.checked_mul(pow10_i128(scale.checked_sub(*left_scale)?)?)?;
            let right = right.checked_mul(pow10_i128(scale.checked_sub(*right_scale)?)?)?;
            Some(left.cmp(&right))
        }
        (ColValue::Decimal(value, scale), ColValue::I64(other)) => {
            let other = (*other as i128).checked_mul(pow10_i128(*scale)?)?;
            Some(value.cmp(&other))
        }
        (ColValue::I64(other), ColValue::Decimal(value, scale)) => {
            let other = (*other as i128).checked_mul(pow10_i128(*scale)?)?;
            Some(other.cmp(value))
        }
        (ColValue::Decimal(value, scale), ColValue::F64(other)) => {
            (*value as f64 / 10f64.powi(i32::from(*scale))).partial_cmp(other)
        }
        (ColValue::F64(other), ColValue::Decimal(value, scale)) => {
            other.partial_cmp(&(*value as f64 / 10f64.powi(i32::from(*scale))))
        }
        _ => None,
    }
}

pub(super) fn compare_public(left: &SqlValue, right: &SqlValue) -> Ordering {
    match (left, right) {
        (SqlValue::Null, SqlValue::Null) => Ordering::Equal,
        (SqlValue::Null, _) => Ordering::Less,
        (_, SqlValue::Null) => Ordering::Greater,
        (SqlValue::Bool(left), SqlValue::Bool(right)) => left.cmp(right),
        (SqlValue::Int(left), SqlValue::Int(right)) => left.cmp(right),
        (SqlValue::Int(left), SqlValue::Float(right)) => (*left as f64).total_cmp(right),
        (SqlValue::Float(left), SqlValue::Int(right)) => left.total_cmp(&(*right as f64)),
        (SqlValue::Float(left), SqlValue::Float(right)) => left.total_cmp(right),
        (
            SqlValue::Decimal {
                value: left,
                scale: left_scale,
            },
            SqlValue::Decimal {
                value: right,
                scale: right_scale,
            },
        ) => {
            let scale = (*left_scale).max(*right_scale);
            let left_factor = pow10_i128(scale.saturating_sub(*left_scale)).unwrap_or(1);
            let right_factor = pow10_i128(scale.saturating_sub(*right_scale)).unwrap_or(1);
            let left = left.checked_mul(left_factor).unwrap_or(*left);
            let right = right.checked_mul(right_factor).unwrap_or(*right);
            left.cmp(&right)
        }
        (SqlValue::Str(left), SqlValue::Str(right)) => left.cmp(right),
        (SqlValue::Bytes(left), SqlValue::Bytes(right))
        | (SqlValue::Json(left), SqlValue::Json(right)) => left.cmp(right),
        (SqlValue::Date(left), SqlValue::Date(right)) => left.cmp(right),
        (SqlValue::Time(left), SqlValue::Time(right))
        | (SqlValue::Timestamp(left), SqlValue::Timestamp(right)) => left.cmp(right),
        (SqlValue::Uuid(left), SqlValue::Uuid(right)) => left.cmp(right),
        _ => Ordering::Equal,
    }
}

pub(super) fn col_to_public(ty: ColType, value: &ColValue) -> Result<SqlValue, SqlError> {
    Ok(match (ty, value) {
        (_, ColValue::Null) => SqlValue::Null,
        (ColType::Bool, ColValue::I64(value)) => SqlValue::Bool(*value != 0),
        (ColType::I64, ColValue::I64(value)) => SqlValue::Int(*value),
        (ColType::F64, ColValue::F64(value)) => SqlValue::Float(*value),
        (ColType::Decimal { .. }, ColValue::Decimal(value, scale)) => SqlValue::Decimal {
            value: *value,
            scale: *scale,
        },
        (ColType::Str, ColValue::Bytes(value)) => SqlValue::Str(
            String::from_utf8(value.clone())
                .map_err(|_| SqlError::TypeConversion("stored text is not valid UTF-8".into()))?,
        ),
        (ColType::Bytes | ColType::Json, ColValue::Bytes(value)) => {
            if ty == ColType::Json {
                SqlValue::Json(value.clone())
            } else {
                SqlValue::Bytes(value.clone())
            }
        }
        (ColType::Date, ColValue::I64(value)) => {
            let days = value
                .checked_div(86_400_000_000)
                .and_then(|days| i32::try_from(days).ok())
                .ok_or_else(|| SqlError::TypeConversion("stored DATE is out of range".into()))?;
            SqlValue::Date(days)
        }
        (ColType::Time | ColType::Timestamp, ColValue::I64(value)) => {
            if ty == ColType::Time {
                SqlValue::Time(*value)
            } else {
                SqlValue::Timestamp(*value)
            }
        }
        (ColType::Uuid, ColValue::Bytes(value)) => {
            let bytes: [u8; 16] = value
                .as_slice()
                .try_into()
                .map_err(|_| SqlError::TypeConversion("stored UUID must be 16 bytes".into()))?;
            SqlValue::Uuid(bytes)
        }
        _ => {
            return Err(SqlError::TypeConversion(format!(
                "stored value {value:?} does not match {ty:?}"
            )));
        }
    })
}

pub(super) fn sql_to_col(ty: ColType, value: &parser::SqlValue) -> Result<ColValue, SqlError> {
    Ok(match (ty, value) {
        (_, parser::SqlValue::Null) => ColValue::Null,
        (_, parser::SqlValue::Now) => {
            let micros = now_micros();
            match ty {
                ColType::I64 | ColType::Date | ColType::Time | ColType::Timestamp => {
                    ColValue::I64(micros)
                }
                ColType::Str | ColType::Json => ColValue::Bytes(micros.to_string().into_bytes()),
                _ => {
                    return Err(SqlError::TypeConversion(format!(
                        "NOW() is not assignable to {ty:?}"
                    )));
                }
            }
        }
        (ColType::I64, parser::SqlValue::Int(value)) => ColValue::I64(*value),
        (ColType::I64, parser::SqlValue::Str(value)) => ColValue::I64(
            text(value)?
                .trim()
                .parse::<i64>()
                .map_err(|_| SqlError::TypeConversion("invalid integer text".into()))?,
        ),
        (ColType::F64, parser::SqlValue::Int(value)) => ColValue::F64(*value as f64),
        (ColType::F64, parser::SqlValue::Float(value)) => ColValue::F64(*value),
        (ColType::F64, parser::SqlValue::Str(value)) => ColValue::F64(
            text(value)?
                .trim()
                .parse::<f64>()
                .map_err(|_| SqlError::TypeConversion("invalid float text".into()))?,
        ),
        (ColType::Str | ColType::Bytes | ColType::Json, parser::SqlValue::Str(value)) => {
            ColValue::Bytes(value.clone())
        }
        (ColType::Bool, parser::SqlValue::Int(value)) => ColValue::I64(i64::from(*value != 0)),
        (ColType::Bool, parser::SqlValue::Str(value)) => {
            let value = text(value)?.trim().to_ascii_lowercase();
            let value = match value.as_str() {
                "1" | "true" | "t" | "yes" | "y" => 1,
                "0" | "false" | "f" | "no" | "n" | "" => 0,
                _ => return Err(SqlError::TypeConversion("invalid boolean text".into())),
            };
            ColValue::I64(value)
        }
        (ColType::Date, parser::SqlValue::Int(value)) => ColValue::I64(*value),
        (ColType::Date, parser::SqlValue::Str(value)) => ColValue::I64(
            parse_date(text(value)?)
                .ok_or_else(|| SqlError::TypeConversion("invalid DATE literal".into()))?,
        ),
        (ColType::Time, parser::SqlValue::Int(value)) => ColValue::I64(*value),
        (ColType::Time, parser::SqlValue::Str(value)) => ColValue::I64(
            parse_time(text(value)?)
                .ok_or_else(|| SqlError::TypeConversion("invalid TIME literal".into()))?,
        ),
        (ColType::Timestamp, parser::SqlValue::Int(value)) => ColValue::I64(*value),
        (ColType::Timestamp, parser::SqlValue::Str(value)) => ColValue::I64(
            parse_timestamp(text(value)?)
                .ok_or_else(|| SqlError::TypeConversion("invalid TIMESTAMP literal".into()))?,
        ),
        (ColType::Decimal { scale, .. }, parser::SqlValue::Int(value)) => {
            let value = (*value as i128)
                .checked_mul(
                    pow10_i128(scale)
                        .ok_or_else(|| SqlError::TypeConversion("DECIMAL scale overflow".into()))?,
                )
                .ok_or_else(|| SqlError::TypeConversion("DECIMAL overflow".into()))?;
            ColValue::Decimal(value, scale)
        }
        (ColType::Decimal { scale, .. }, parser::SqlValue::Float(value)) => ColValue::Decimal(
            parse_decimal(&value.to_string(), scale)
                .ok_or_else(|| SqlError::TypeConversion("invalid DECIMAL value".into()))?,
            scale,
        ),
        (ColType::Decimal { scale, .. }, parser::SqlValue::Str(value)) => ColValue::Decimal(
            parse_decimal(text(value)?, scale)
                .ok_or_else(|| SqlError::TypeConversion("invalid DECIMAL literal".into()))?,
            scale,
        ),
        (ColType::Uuid, parser::SqlValue::Str(value)) => ColValue::Bytes(
            parse_uuid(text(value)?)
                .ok_or_else(|| SqlError::TypeConversion("invalid UUID literal".into()))?,
        ),
        _ => {
            return Err(SqlError::TypeConversion(format!(
                "{value:?} is not assignable to {ty:?}"
            )));
        }
    })
}
