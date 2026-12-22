use super::*;

#[test]
fn embedded_runtime_page_size_roundtrip() {
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.page_size = 4096;
    let db = NexusDb::open(options.clone()).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("kv").unwrap();
    table.set(b"key", b"value").unwrap();
    assert_eq!(table.get(b"key").unwrap(), Some(b"value".to_vec()));
    drop(table);
    drop(app);
    db.close().unwrap();

    let reopened = NexusDb::open(options).unwrap();
    let app = reopened.database("app").unwrap();
    assert_eq!(
        app.table("kv").get(b"key").unwrap(),
        Some(b"value".to_vec())
    );
    drop(app);
    reopened.close().unwrap();
}

#[test]
fn embedded_per_database_page_size_roundtrip() {
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 2;
    options.page_size = 16 * 1024;
    let db = NexusDb::open(options.clone()).unwrap();

    let small = db.create_database_with_page_size("small", 4096).unwrap();
    let large = db
        .create_database_with_page_size("large", 32 * 1024)
        .unwrap();
    let small_table = small.create_table("kv").unwrap();
    let large_table = large.create_table("kv").unwrap();
    small_table.set(b"key", b"small-value").unwrap();
    large_table.set(b"key", b"large-value").unwrap();
    assert_eq!(
        small_table.get(b"key").unwrap(),
        Some(b"small-value".to_vec())
    );
    assert_eq!(
        large_table.get(b"key").unwrap(),
        Some(b"large-value".to_vec())
    );

    drop(small_table);
    drop(large_table);
    drop(small);
    drop(large);
    db.close().unwrap();

    let reopened = NexusDb::open(options).unwrap();
    let small = reopened.database("small").unwrap();
    let large = reopened.database("large").unwrap();
    assert_eq!(
        small.table("kv").get(b"key").unwrap(),
        Some(b"small-value".to_vec())
    );
    assert_eq!(
        large.table("kv").get(b"key").unwrap(),
        Some(b"large-value".to_vec())
    );

    for (database, page_size, mismatched_page_size) in
        [(&small, 4096, 32 * 1024), (&large, 32 * 1024, 4096)]
    {
        let err = database
            .create_table_with_options("page_size_probe", mismatched_page_size)
            .err()
            .expect("mismatched page size must be rejected");
        assert!(
            err.to_string().contains(&format!(
                "does not match db {} page_size {page_size}",
                database.name()
            )),
            "unexpected error: {err}"
        );
    }

    drop(small);
    drop(large);
    reopened.close().unwrap();
}

#[test]
fn embedded_options_unsupported_page_size_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.page_size = 12 * 1024;
    let db = NexusDb::open(options).unwrap();
    let res = db.create_database("app");
    assert!(
        res.is_err(),
        "unsupported page size must fail at create_database"
    );
    let err = res.err().unwrap();
    assert!(
        err.to_string().contains("unsupported page size"),
        "unexpected error: {err}"
    );
    db.close().unwrap();
}
