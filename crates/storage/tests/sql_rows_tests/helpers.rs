use super::*;

pub(super) fn opts_for(tmp: &tempfile::TempDir) -> OpenOptions {
    OpenOptions {
        block_root: tmp.path().to_path_buf(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: Default::default(),
    }
}

/// (id I64 pk, name Str idx0, score F64 idx1, note Str nullable)
pub(super) fn demo_schema() -> TableSchema {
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
        &[1, 2], // iid 0 = name, iid 1 = score
        &[],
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
    id.to_be_bytes().to_vec()
}

pub(super) async fn setup(e: &mut StorageEngine) -> Arc<TableSchema> {
    e.create_db("db1").await.unwrap();
    e.create_table("db1", "t1").await.unwrap();
    e.set_schema("db1", "t1", &demo_schema()).await.unwrap();
    e.get_schema("db1", "t1").await.unwrap().unwrap()
}
