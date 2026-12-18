//! Regression: SetSchemaOp must resolve page size from the owning db.

use shard_manager::{BatchOp, BatchResult, ShardManager, ShardManagerOptions};
use storage::{
    IoBackend, IoBackendConfig, TableFormat,
    schema::{ColType, Column, TableSchema},
};

fn schema_bytes() -> Vec<u8> {
    TableSchema::new(
        vec![Column {
            name: "id".into(),
            ty: ColType::I64,
            nullable: false,
            default: None,
        }],
        0,
        &[],
        &[],
        &[],
        &[],
        &[],
    )
    .unwrap()
    .encode()
}

#[test]
fn set_schema_op_inherits_or_validates_db_page_size() {
    let tmp = tempfile::tempdir().unwrap();
    let opts = ShardManagerOptions {
        num_shards: 1,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: None,
        wal_mode: Default::default(),
        table_format: TableFormat::Legacy,
        page_size: 16384,
    };
    let mgr = ShardManager::open(opts).unwrap();
    mgr.create_db_with_page_size("db", 4096).unwrap();

    let inherited = BatchOp::SetSchemaOp {
        db: "db".into(),
        table: "inherited".into(),
        bytes: schema_bytes(),
        format: Some(TableFormat::Legacy),
        page_size: None,
    };
    let results = mgr.batch_ops(&[inherited]);
    assert!(matches!(results[0], BatchResult::PutOk), "{results:?}");

    let mismatched = BatchOp::SetSchemaOp {
        db: "db".into(),
        table: "mismatched".into(),
        bytes: schema_bytes(),
        format: None,
        page_size: Some(8192),
    };
    let results = mgr.batch_ops(&[mismatched]);
    match &results[0] {
        BatchResult::Error(message) => assert!(message.contains("does not match db"), "{message}"),
        other => panic!("expected page-size mismatch, got {other:?}"),
    }
    mgr.close().unwrap();
}
