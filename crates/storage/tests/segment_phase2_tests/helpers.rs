use super::*;

pub(super) fn opts(root: &std::path::Path, wal_mode: WalMode) -> OpenOptions {
    OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode,
    }
}

pub(super) fn demo_schema(unique_name: bool) -> TableSchema {
    TableSchema::new(
        vec![
            Column {
                name: "id".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "name".into(),
                ty: ColType::Str,
                nullable: false,
                default: None,
            },
            Column {
                name: "score".into(),
                ty: ColType::F64,
                nullable: true,
                default: None,
            },
            Column {
                name: "note".into(),
                ty: ColType::Str,
                nullable: true,
                default: None,
            },
        ],
        0,
        if unique_name { &[2] } else { &[1, 2] },
        if unique_name { &[1] } else { &[] },
        &[],
        &[],
        &[],
    )
    .unwrap()
}

pub(super) fn vals(id: i64, name: &str, score: Option<f64>) -> Vec<ColValue> {
    vec![
        ColValue::I64(id),
        ColValue::Bytes(name.as_bytes().to_vec()),
        score.map(ColValue::F64).unwrap_or(ColValue::Null),
        ColValue::Null,
    ]
}

pub(super) fn pk(id: i64) -> Vec<u8> {
    storage::keyspace::encode_idx(id).to_vec()
}

pub(super) async fn setup_sql(e: &mut StorageEngine) -> Arc<TableSchema> {
    e.create_db("db1").await.unwrap();
    e.create_segment_table("db1", "t1", 16384).await.unwrap();
    e.set_schema("db1", "t1", &demo_schema(false))
        .await
        .unwrap();
    e.get_schema("db1", "t1").await.unwrap().unwrap()
}

pub(super) fn tagged(p: &[u8]) -> Vec<u8> {
    let mut v = vec![0x01u8];
    v.extend_from_slice(p);
    v
}

pub(super) async fn schema_of(e: &mut StorageEngine) -> Arc<TableSchema> {
    e.get_schema("db1", "t1").await.unwrap().unwrap()
}
