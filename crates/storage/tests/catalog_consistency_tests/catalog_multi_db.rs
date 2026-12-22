use super::helpers::setup;
use super::*;

#[test]
fn catalog_multi_db_isolation() {
    run_async(async move {
        // 不同 db 的同名 table 互相隔离: db_a.users 和 db_b.users 是不同的 table,
        // 各有自己的 root vpid 和数据.
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        e.create_db("a").await.expect("create a");
        e.create_db("b").await.expect("create b");
        let a_users = e.create_table("a", "users").await.expect("a.users");
        let b_users = e.create_table("b", "users").await.expect("b.users");
        assert_ne!(a_users, b_users, "不同 db 的同名 table 应有不同 root vpid");

        e.table_put("a", "users", b"alice", b"a_alice")
            .await
            .expect("a.put");
        e.table_put("b", "users", b"alice", b"b_alice")
            .await
            .expect("b.put");

        // 读应按 db 隔离
        assert_eq!(
            e.table_get("a", "users", b"alice").await.expect("a.get"),
            Some(b"a_alice".to_vec())
        );
        assert_eq!(
            e.table_get("b", "users", b"alice").await.expect("b.get"),
            Some(b"b_alice".to_vec())
        );

        // drop db a 不影响 db b
        e.drop_db("a").await.expect("drop a");
        // drop 后再 open db a 应返回 DbNotFound 错误
        let err = e
            .open_table("a", "users")
            .await
            .expect_err("a should be gone");
        assert!(
            matches!(err, storage::RegistryError::DbNotFound(_)),
            "expected DbNotFound, got {:?}",
            err
        );
        assert_eq!(
            e.table_get("b", "users", b"alice")
                .await
                .expect("b.get after drop a"),
            Some(b"b_alice".to_vec())
        );

        e.close().await.expect("close");
    });
}

#[test]
fn catalog_many_dbs_many_tables_persist() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let n_dbs = 5;
        let n_tables_per_db = 20;

        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            for i in 0..n_dbs {
                let db_name = format!("db_{:02}", i);
                e.create_db(&db_name).await.expect("create db");
                for j in 0..n_tables_per_db {
                    let tbl_name = format!("t_{:02}", j);
                    e.create_table(&db_name, &tbl_name)
                        .await
                        .expect("create table");
                }
            }
            // 给每个 table 写一对 k/v
            for i in 0..n_dbs {
                let db_name = format!("db_{:02}", i);
                for j in 0..n_tables_per_db {
                    let tbl_name = format!("t_{:02}", j);
                    let key = format!("k_{:02}_{:02}", i, j);
                    let val = format!("v_{:02}_{:02}", i, j);
                    e.table_put(&db_name, &tbl_name, key.as_bytes(), val.as_bytes())
                        .await
                        .expect("put");
                }
            }
            e.flush().await.expect("flush");
            e.close().await.expect("close");
        }

        // 重启验证
        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        let dbs: Vec<String> = e2.list_dbs();
        assert_eq!(dbs.len(), n_dbs, "所有 db 应在");
        for i in 0..n_dbs {
            let db_name = format!("db_{:02}", i);
            let tables = e2.list_tables(&db_name).expect("list tables");
            assert_eq!(
                tables.len(),
                n_tables_per_db,
                "db {} 应有 {} 个表",
                i,
                n_tables_per_db
            );
            for j in 0..n_tables_per_db {
                let tbl_name = format!("t_{:02}", j);
                let key = format!("k_{:02}_{:02}", i, j);
                let expected_val = format!("v_{:02}_{:02}", i, j);
                let actual = e2
                    .table_get(&db_name, &tbl_name, key.as_bytes())
                    .await
                    .expect("get");
                assert_eq!(
                    actual,
                    Some(expected_val.into_bytes()),
                    "db {}.{} key {} value mismatch",
                    i,
                    j,
                    key
                );
            }
        }
        e2.close().await.expect("close");
    });
}

#[test]
fn catalog_recreate_after_drop_uses_new_vpid() {
    run_async(async move {
        // drop table 后 recreate, 新的 root vpid 必须与原 vpid 不同 (vpid 永不重用)
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        e.create_db("app").await.expect("create db");
        let v1 = e.create_table("app", "users").await.expect("create v1");
        e.table_put("app", "users", b"k1", b"v1")
            .await
            .expect("put v1");
        e.drop_table("app", "users").await.expect("drop users");

        let v2 = e
            .create_table("app", "users")
            .await
            .expect("recreate users");
        assert_ne!(v1, v2, "vpid 永不重用, 新 vpid 必须不同");

        // 新 table 应该是空的
        assert_eq!(
            e.table_get("app", "users", b"k1").await.expect("get"),
            None,
            "recreate 后旧 key 不应在"
        );

        // 写新数据
        e.table_put("app", "users", b"k2", b"v2")
            .await
            .expect("put v2");
        assert_eq!(
            e.table_get("app", "users", b"k2").await.expect("get v2"),
            Some(b"v2".to_vec())
        );

        e.close().await.expect("close");
    });
}
