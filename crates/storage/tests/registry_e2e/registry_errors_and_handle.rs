use super::helpers::setup;
use super::*;

#[test]
fn registry_create_duplicate_db_errors() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        e.create_db("app").await.expect("create app");
        let r = e.create_db("app");
        assert!(r.await.is_err(), "重复 create db 应返回 Err");
        e.close().await.expect("close ok");
    });
}

#[test]
fn registry_create_duplicate_table_errors() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        e.create_db("app").await.expect("create app");
        e.create_table("app", "users").await.expect("create users");
        let r = e.create_table("app", "users");
        assert!(r.await.is_err(), "重复 create table 应返回 Err");
        e.close().await.expect("close ok");
    });
}

#[test]
fn registry_open_nonexistent_db_errors() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let r = e.open_db("nonexistent");
        assert!(r.is_err(), "open 不存在的 db 应返回 Err");
        e.close().await.expect("close ok");
    });
}

#[test]
fn registry_db_handle_direct_api() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        e.create_db("app").await.expect("create app");

        // 用 DbHandle 直接操作: split borrow 用 pager_and_db
        {
            let (pager, db) = e.pager_and_db("app").expect("open app");
            let v1 = db.create_table(pager, "t1").await.expect("t1");
            let v2 = db.create_table(pager, "t2").await.expect("t2");
            assert_ne!(v1, v2);
            assert_eq!(db.table_count(), 2);
            assert_eq!(db.list_tables(), vec!["t1".to_string(), "t2".to_string()]);
            assert_eq!(db.open_table(pager, "t1").await.expect("open t1"), Some(v1));
        }

        e.close().await.expect("close ok");
    });
}
