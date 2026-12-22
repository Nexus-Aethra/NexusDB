use super::helpers::setup;
use super::*;

#[test]
fn registry_create_one_db_then_one_table_then_put_get() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        // 1. 创建一个 db
        e.create_db("analytics").await.expect("create db analytics");
        assert_eq!(e.db_count(), 1);
        assert_eq!(e.list_dbs(), vec!["analytics".to_string()]);

        // 2. 在 db 中创建一张表
        let events_vpid = e
            .create_table("analytics", "events")
            .await
            .expect("create table events");
        assert!(
            events_vpid >= 1,
            "vpid 应 > 0 (MetaPage 占用 0), got {}",
            events_vpid
        );

        // 3. put / get
        e.table_put("analytics", "events", b"page_view", b"view_count=42")
            .await
            .expect("put");
        let v = e
            .table_get("analytics", "events", b"page_view")
            .await
            .expect("get");
        assert_eq!(v, Some(b"view_count=42".to_vec()));

        // 4. 不存在的 key 返回 None
        let missing = e
            .table_get("analytics", "events", b"click")
            .await
            .expect("get missing");
        assert_eq!(missing, None);

        e.close().await.expect("close ok");
    });
}

#[test]
fn registry_put_get_multiple_dbs_isolated() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        e.create_db("db1").await.expect("create db1");
        e.create_db("db2").await.expect("create db2");
        assert_eq!(e.db_count(), 2);

        // db1.users 与 db2.users 是不同 table
        e.create_table("db1", "users")
            .await
            .expect("create db1.users");
        e.create_table("db2", "users")
            .await
            .expect("create db2.users");

        // db1.users
        e.table_put("db1", "users", b"alice", b"db1-alice")
            .await
            .expect("put db1");
        // db2.users
        e.table_put("db2", "users", b"alice", b"db2-alice")
            .await
            .expect("put db2");

        // 验证隔离
        let v1 = e
            .table_get("db1", "users", b"alice")
            .await
            .expect("get db1");
        let v2 = e
            .table_get("db2", "users", b"alice")
            .await
            .expect("get db2");
        assert_eq!(v1, Some(b"db1-alice".to_vec()));
        assert_eq!(v2, Some(b"db2-alice".to_vec()));

        e.close().await.expect("close ok");
    });
}

#[test]
fn registry_drop_table_removes_from_catalog() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        e.create_db("app").await.expect("create db app");
        e.create_table("app", "users").await.expect("create users");
        e.create_table("app", "orders")
            .await
            .expect("create orders");
        e.table_put("app", "users", b"u1", b"alice")
            .await
            .expect("put");
        e.table_put("app", "orders", b"o1", b"o_data")
            .await
            .expect("put");

        // 验证两个表都在
        let tables = e.list_tables("app").expect("list_tables");
        assert_eq!(tables.len(), 2);
        assert!(tables.contains(&"users".to_string()));
        assert!(tables.contains(&"orders".to_string()));

        // drop users
        let existed = e.drop_table("app", "users").await.expect("drop users");
        assert!(existed, "drop 应返回 true (users 存在)");

        // 验证 users 不在 catalog
        assert!(
            e.open_table("app", "users")
                .await
                .expect("open users")
                .is_none()
        );
        let tables_after = e.list_tables("app").expect("list_tables after");
        assert_eq!(tables_after, vec!["orders".to_string()]);

        // orders 数据不受影响
        assert_eq!(
            e.table_get("app", "orders", b"o1").await.expect("get o1"),
            Some(b"o_data".to_vec())
        );

        // 重复 drop 返回 false
        let existed2 = e
            .drop_table("app", "users")
            .await
            .expect("drop users again");
        assert!(!existed2, "重复 drop 应返回 false");

        e.close().await.expect("close ok");
    });
}

#[test]
fn registry_drop_db_removes_from_meta_page() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        e.create_db("app1").await.expect("create app1");
        e.create_db("app2").await.expect("create app2");
        assert_eq!(e.db_count(), 2);

        e.drop_db("app1").await.expect("drop app1");
        assert_eq!(e.db_count(), 1);
        assert_eq!(e.list_dbs(), vec!["app2".to_string()]);

        // 访问已 drop 的 db 应报错
        let r = e.open_db("app1");
        assert!(r.is_err(), "open 已 drop 的 db 应返回 Err");

        // app2 仍可访问
        let _db2 = e.open_db("app2").expect("app2 仍可访问");

        e.close().await.expect("close ok");
    });
}
