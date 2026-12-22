use super::*;

#[test]
fn io_backend_selection_maps_to_storage_backend() {
    assert_eq!(
        EmbeddedIoBackend::StdFs.to_storage(),
        storage::IoBackend::StdFs
    );
    assert_eq!(
        EmbeddedIoBackend::IoUring.to_storage(),
        storage::IoBackend::IoUring
    );
}

#[test]
fn sync_and_async_kv_roundtrip() {
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 2;
    let db = NexusDb::open(options).unwrap();
    let database = db.create_database("app").unwrap();
    let table = database.create_table("cache").unwrap();
    table.set(b"sync", b"value").unwrap();
    assert_eq!(table.get(b"sync").unwrap(), Some(b"value".to_vec()));
    assert!(table.del(b"sync").unwrap());
    pollster::block_on(table.set_async(b"async", b"value")).unwrap();
    assert_eq!(
        pollster::block_on(table.get_async(b"async")).unwrap(),
        Some(b"value".to_vec())
    );
    assert!(matches!(
        db.database("missing"),
        Err(EmbeddedError::DatabaseNotFound(_))
    ));
    let results = table.set_many(&[(b"one", b"1"), (b"two", b"2")]);
    assert!(results.into_iter().all(|result| result.is_ok()));
    let values = table.get_many(&[b"two", b"missing", b"one"]);
    assert_eq!(values[0].as_ref().unwrap(), &Some(b"2".to_vec()));
    assert_eq!(values[1].as_ref().unwrap(), &None);
    assert_eq!(values[2].as_ref().unwrap(), &Some(b"1".to_vec()));
    drop(table);
    drop(database);
    db.close().unwrap();
}

#[test]
fn segment_v2_embedded_roundtrip_and_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let mut options = EmbeddedOptions::new(temp.path());
    options.num_shards = 2;
    let db = NexusDb::open(options.clone()).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("cache").unwrap();
    table.set(b"k1", b"v1").unwrap();
    table.set(b"k2", b"v2").unwrap();
    table.set(b"k3", b"v3").unwrap();
    assert_eq!(table.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert!(table.del(b"k2").unwrap());
    assert_eq!(table.get(b"k2").unwrap(), None);
    assert_eq!(table.list().unwrap(), vec![b"k1".to_vec(), b"k3".to_vec()]);
    // Verify the top-level path really created a segment-format table.
    assert!(
        has_segment_store(temp.path()),
        "embedded create_table must create a segment_v2 store"
    );
    drop(table);
    drop(app);
    db.close().unwrap();

    // Reopen with same options: data persists from segment store.
    let reopened = NexusDb::open(options).unwrap();
    let app = reopened.database("app").unwrap();
    let table = app.table("cache");
    assert_eq!(table.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    assert_eq!(table.get(b"k2").unwrap(), None);
    assert_eq!(table.list().unwrap(), vec![b"k1".to_vec(), b"k3".to_vec()]);
    drop(table);
    drop(app);
    reopened.close().unwrap();
}

#[test]
fn close_then_reopen_recovers_raw_kv() {
    let temp = tempfile::tempdir().unwrap();
    let options = EmbeddedOptions::new(temp.path());
    let db = NexusDb::open(options.clone()).unwrap();
    let app = db.create_database("app").unwrap();
    let table = app.create_table("cache").unwrap();
    table.set(b"persisted", b"value").unwrap();
    db.flush().unwrap();
    drop(table);
    drop(app);
    db.close().unwrap();

    let reopened = NexusDb::open(options).unwrap();
    let app = reopened.database("app").unwrap();
    assert_eq!(
        app.table("cache").get(b"persisted").unwrap(),
        Some(b"value".to_vec())
    );
    drop(app);
    reopened.close().unwrap();
}
