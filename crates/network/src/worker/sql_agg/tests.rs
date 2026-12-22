use super::agg::materialize_agg_groups;
use super::expr::eval_having_pred;
use super::*;

fn two_col_schema() -> std::sync::Arc<TableSchema> {
    std::sync::Arc::new(
        storage::schema::TableSchema::new(
            vec![
                storage::schema::Column {
                    name: "id".into(),
                    ty: storage::schema::ColType::I64,
                    nullable: false,
                    default: None,
                },
                storage::schema::Column {
                    name: "v".into(),
                    ty: storage::schema::ColType::I64,
                    nullable: true,
                    default: None,
                },
            ],
            0,
            &[],
            &[],
            &[],
            &[],
            &[],
        )
        .unwrap(),
    )
}

fn agg_with_plain_rows(schema: std::sync::Arc<TableSchema>, n: usize, count: bool) -> SqlSelectAgg {
    // down_proj 路径: plain_rows 直接给 (免构造 row 字节); 空 And = 恒真谓词
    let plain_rows: Vec<Vec<ColValue>> = (0..n)
        .map(|i| vec![ColValue::I64(i as i64), ColValue::I64(0)])
        .collect();
    SqlSelectAgg {
        remaining: 0,
        error: None,
        rows: Vec::new(),
        txn_read: None,
        schema,
        conds: Pred::And(Vec::new()),
        limit: None,
        proj: vec![0, 1],
        cover: None,
        unique_early: false,
        done: true,
        dml: None,
        dml_target: None,
        order: vec![(0, false)],
        sorted: false,
        offset: 0,
        count,
        agg_spec: None,
        out_names: Vec::new(),
        expr_proj: Vec::new(),
        down_proj: vec![0, 1],
        plain_rows,
    }
}

/// ⭐ 审计 P2 (2026-10-17): 无 LIMIT 的大结果集必须报错, 不得把 worker
/// 内存吃穿 (对齐 JOIN_MAX_ROWS).
#[test]
fn materialize_select_agg_caps_result_set() {
    let n = SELECT_MAX_ROWS + 8;
    let mut agg = agg_with_plain_rows(two_col_schema(), n, false);
    let err = materialize_select_agg(&mut agg).unwrap_err();
    assert!(err.contains("result set too large"), "超限应报错: {err}");
}

/// COUNT(*) 只计数不物化 → 不受护栏影响 (且不再白白堆内存).
#[test]
fn materialize_select_agg_count_does_not_materialize() {
    let n = SELECT_MAX_ROWS + 8;
    let mut agg = agg_with_plain_rows(two_col_schema(), n, true);
    let (cols, rows) = materialize_select_agg(&mut agg).expect("count 不受护栏限制");
    assert_eq!(cols[0].0, "COUNT(*)");
    assert_eq!(rows, vec![vec![ColValue::I64(n as i64)]]);
}

/// LIMIT 早停的查询即使表很大也不触发护栏 (行数被 limit 截断).
#[test]
fn materialize_select_agg_limit_under_cap_ok() {
    let mut agg = agg_with_plain_rows(two_col_schema(), SELECT_MAX_ROWS + 8, false);
    agg.limit = Some(10);
    let (_, rows) = materialize_select_agg(&mut agg).expect("limit 内应正常");
    assert_eq!(rows.len(), 10);
}

#[test]
fn having_null_comparison_stays_unknown_under_not() {
    let row = vec![ColValue::I64(1), ColValue::Null];
    let pred = Pred::Not(Box::new(Pred::Leaf((
        1,
        sql::CmpOp::Eq,
        sql::SqlValue::Null,
    ))));
    assert!(!eval_having_pred(&row, &pred));
}

#[test]
fn down_proj_permuted_columns_reconstructs_full_row() {
    let schema = two_col_schema();
    let mut agg = agg_with_plain_rows(schema.clone(), 3, false);
    // 下推列序与 schema 序不同: [v, id] → worker 重建为 [id, v]
    agg.down_proj = vec![1, 0];
    agg.plain_rows = (0..3)
        .map(|i| vec![ColValue::I64(100), ColValue::I64(i)])
        .collect();
    agg.conds = Pred::Leaf(Cond {
        col: "v".into(),
        op: sql::CmpOp::Eq,
        val: sql::SqlValue::Int(100),
        set: vec![],
        is_null_check: false,
    });
    agg.order = Vec::new();
    let (cols, rows) = materialize_select_agg(&mut agg).expect("materialize");
    assert_eq!(cols.len(), 2);
    assert_eq!(
        rows,
        vec![
            vec![ColValue::I64(0), ColValue::I64(100)],
            vec![ColValue::I64(1), ColValue::I64(100)],
            vec![ColValue::I64(2), ColValue::I64(100)],
        ]
    );
}

#[test]
fn materialize_select_agg_dedups_duplicate_index_entries() {
    let schema = two_col_schema();
    let rb = |id: i64| {
        storage::row::encode_row(&schema, &[ColValue::I64(id), ColValue::I64(id * 10)]).unwrap()
    };
    let mut agg = agg_with_plain_rows(schema.clone(), 0, false);
    agg.down_proj = Vec::new();
    agg.plain_rows = Vec::new();
    agg.rows = vec![
        (vec![10], vec![1], rb(1)),
        (vec![10], vec![1], rb(1)), // OR 分支重叠重复条目
        (vec![20], vec![2], rb(2)),
    ];
    agg.order = Vec::new();
    agg.limit = Some(2); // early_cut 必须发生在去重之后
    let (_, rows) = materialize_select_agg(&mut agg).expect("materialize");
    assert_eq!(
        rows,
        vec![
            vec![ColValue::I64(1), ColValue::I64(10)],
            vec![ColValue::I64(2), ColValue::I64(20)],
        ],
        "重复索引条目应在早停/分页前去重"
    );
}

/// 子集投影 (down_proj 长度 < schema 列数): 未下推列填 NULL,
/// 过滤列/投影列仍取到正确值, 不发生长度误判.
#[test]
fn down_proj_subset_projection_reconstructs_full_row() {
    let schema = two_col_schema();
    let mut agg = agg_with_plain_rows(schema, 2, false);
    agg.down_proj = vec![1]; // 只下推 v
    agg.plain_rows = vec![vec![ColValue::I64(100)], vec![ColValue::I64(7)]];
    agg.proj = vec![1];
    agg.order = Vec::new();
    agg.conds = Pred::Leaf(Cond {
        col: "v".into(),
        op: sql::CmpOp::Eq,
        val: sql::SqlValue::Int(100),
        set: vec![],
        is_null_check: false,
    });
    let (cols, rows) = materialize_select_agg(&mut agg).expect("materialize");
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].0, "v");
    assert_eq!(rows, vec![vec![ColValue::I64(100)]]);
}

/// 全列按 schema 序 (down_proj identity) 直通: 保留 NULL 值.
#[test]
fn down_proj_full_identity_preserves_plain_rows() {
    let schema = two_col_schema();
    let mut agg = agg_with_plain_rows(schema, 2, false);
    agg.down_proj = vec![0, 1];
    agg.plain_rows = vec![
        vec![ColValue::I64(1), ColValue::Null],
        vec![ColValue::I64(2), ColValue::I64(5)],
    ];
    agg.order = Vec::new();
    let (_, rows) = materialize_select_agg(&mut agg).expect("materialize");
    assert_eq!(
        rows,
        vec![
            vec![ColValue::I64(1), ColValue::Null],
            vec![ColValue::I64(2), ColValue::I64(5)],
        ]
    );
}

/// 组键缓冲复用 + 代表值按 items 位置存: 多列组键不串组、
/// 重复组只保留首行代表值并正确累计.
#[test]
fn materialize_agg_groups_reuses_key_buffer_and_rep_values() {
    let i64_ty = storage::schema::ColType::I64;
    let spec = AggSpec {
        items: vec![
            AggItem {
                label: "id".into(),
                kind: AggItemKind::Col(0),
                out_ty: i64_ty,
            },
            AggItem {
                label: "v".into(),
                kind: AggItemKind::Col(1),
                out_ty: i64_ty,
            },
            AggItem {
                label: "COUNT(*)".into(),
                kind: AggItemKind::Agg {
                    func: sql::AggFn::Count,
                    arg: None,
                    distinct: false,
                },
                out_ty: i64_ty,
            },
        ],
        group_idx: vec![0, 1],
        having: Pred::And(Vec::new()),
        order: Vec::new(),
    };
    let rows = vec![
        vec![ColValue::I64(1), ColValue::I64(10)],
        vec![ColValue::I64(1), ColValue::I64(20)],
        vec![ColValue::I64(1), ColValue::I64(10)],
        vec![ColValue::I64(2), ColValue::I64(10)],
    ];
    let (cols, out) = materialize_agg_groups(&spec, rows, 0, None).expect("agg groups");
    assert_eq!(cols.len(), 3);
    assert_eq!(cols[2].0, "COUNT(*)");
    assert_eq!(
        out,
        vec![
            vec![ColValue::I64(1), ColValue::I64(10), ColValue::I64(2)],
            vec![ColValue::I64(1), ColValue::I64(20), ColValue::I64(1)],
            vec![ColValue::I64(2), ColValue::I64(10), ColValue::I64(1)],
        ]
    );
}
