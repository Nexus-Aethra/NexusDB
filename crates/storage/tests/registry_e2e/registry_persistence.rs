use super::helpers::setup;
use super::*;

#[test]
fn registry_two_dbs_persist_across_restart() {
    run_async(async move {
        let (_tmp, opts) = setup();

        // 第一次: 写完整 catalog + 数据
        let (db1_users_vpid, db2_posts_vpid) = {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            e.create_db("shop").await.expect("create shop");
            e.create_db("blog").await.expect("create blog");
            e.create_table("shop", "users").await.expect("shop.users");
            let users_vpid = e
                .open_table("shop", "users")
                .await
                .expect("open shop.users")
                .expect("shop.users exists");
            e.create_table("blog", "posts").await.expect("blog.posts");
            let posts_vpid = e
                .open_table("blog", "posts")
                .await
                .expect("open blog.posts")
                .expect("blog.posts exists");
            e.table_put("shop", "users", b"u1", b"alice")
                .await
                .expect("put");
            e.table_put("blog", "posts", b"p1", b"hello")
                .await
                .expect("put");
            e.flush().await.expect("flush");
            e.close().await.expect("close 1");
            (users_vpid, posts_vpid)
        };

        // 第二次: 重启, 验证 catalog + 数据
        let mut e2 = StorageEngine::open(opts).await.expect("open 2");
        assert_eq!(e2.db_count(), 2);
        assert_eq!(e2.list_dbs(), vec!["blog".to_string(), "shop".to_string()]);

        // 验证 table vpid 一致
        let users_vpid2 = e2
            .open_table("shop", "users")
            .await
            .expect("open shop.users")
            .expect("shop.users exists");
        assert_eq!(users_vpid2, db1_users_vpid);
        let posts_vpid2 = e2
            .open_table("blog", "posts")
            .await
            .expect("open blog.posts")
            .expect("blog.posts exists");
        assert_eq!(posts_vpid2, db2_posts_vpid);

        // 验证数据
        assert_eq!(
            e2.table_get("shop", "users", b"u1").await.expect("get u1"),
            Some(b"alice".to_vec())
        );
        assert_eq!(
            e2.table_get("blog", "posts", b"p1").await.expect("get p1"),
            Some(b"hello".to_vec())
        );

        e2.close().await.expect("close 2");
    });
}

#[test]
fn registry_drop_table_persists_across_restart() {
    run_async(async move {
        let (_tmp, opts) = setup();

        // 第一次: drop 一张表后 close
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            e.create_db("test").await.expect("create test");
            e.create_table("test", "t1").await.expect("create t1");
            e.create_table("test", "t2").await.expect("create t2");
            e.drop_table("test", "t1").await.expect("drop t1");
            e.flush().await.expect("flush");
            e.close().await.expect("close 1");
        }

        // 第二次: 重启, 验证 t1 不在 catalog
        let mut e2 = StorageEngine::open(opts).await.expect("open 2");
        let tables = e2.list_tables("test").expect("list_tables");
        assert_eq!(tables, vec!["t2".to_string()]);
        assert!(
            e2.open_table("test", "t1")
                .await
                .expect("open t1")
                .is_none()
        );

        e2.close().await.expect("close 2");
    });
}

#[test]
fn registry_drop_db_persists_across_restart() {
    run_async(async move {
        let (_tmp, opts) = setup();

        // 第一次: drop 一个 db
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            e.create_db("keep").await.expect("create keep");
            e.create_db("drop_me").await.expect("create drop_me");
            e.drop_db("drop_me").await.expect("drop drop_me");
            e.flush().await.expect("flush");
            e.close().await.expect("close 1");
        }

        // 第二次: 重启, drop_me 应不在
        let mut e2 = StorageEngine::open(opts).await.expect("open 2");
        assert_eq!(e2.db_count(), 1);
        assert_eq!(e2.list_dbs(), vec!["keep".to_string()]);
        assert!(e2.open_db("drop_me").is_err());

        e2.close().await.expect("close 2");
    });
}

#[test]
fn registry_many_keys_in_table_persist_across_restart() {
    run_async(async move {
        let (_tmp, opts) = setup();

        let n = 50;
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            e.create_db("data").await.expect("create data");
            e.create_table("data", "kv").await.expect("create kv");
            for i in 0..n {
                let k = format!("key_{:04}", i);
                let v = format!("value_{:04}", i);
                e.table_put("data", "kv", k.as_bytes(), v.as_bytes())
                    .await
                    .expect("put");
            }
            e.flush().await.expect("flush");
            e.close().await.expect("close 1");
        }

        // 验证
        let mut e2 = StorageEngine::open(opts).await.expect("open 2");
        assert_eq!(e2.db_count(), 1);
        for i in 0..n {
            let k = format!("key_{:04}", i);
            let expected = format!("value_{:04}", i);
            let v = e2.table_get("data", "kv", k.as_bytes()).await.expect("get");
            assert_eq!(v, Some(expected.into_bytes()), "key {} mismatch", k);
        }
        e2.close().await.expect("close 2");
    });
}

#[test]
fn registry_table_delete_removes_key() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        e.create_db("app").await.expect("create app");
        e.create_table("app", "kv").await.expect("create kv");
        e.table_put("app", "kv", b"k1", b"v1")
            .await
            .expect("put k1");
        e.table_put("app", "kv", b"k2", b"v2")
            .await
            .expect("put k2");

        // 删 k1
        let existed = e.table_delete("app", "kv", b"k1").await.expect("delete k1");
        assert!(existed);

        // k1 不再存在
        assert_eq!(e.table_get("app", "kv", b"k1").await.expect("get k1"), None);
        // k2 仍存在
        assert_eq!(
            e.table_get("app", "kv", b"k2").await.expect("get k2"),
            Some(b"v2".to_vec())
        );

        // 删不存在的 key 返回 false
        let existed2 = e
            .table_delete("app", "kv", b"nonexistent")
            .await
            .expect("delete missing");
        assert!(!existed2);

        e.close().await.expect("close ok");
    });
}

#[test]
fn registry_close_flushes_catalog() {
    run_async(async move {
        let (_tmp, opts) = setup();

        // 第一次: 不显式 flush, close
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open");
            e.create_db("app").await.expect("create");
            e.create_table("app", "t").await.expect("create table");
            e.table_put("app", "t", b"k", b"v").await.expect("put");
            e.close().await.expect("close (隐式 flush)");
        }

        // 重启
        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        assert_eq!(e2.db_count(), 1);
        assert_eq!(e2.list_dbs(), vec!["app".to_string()]);
        assert_eq!(
            e2.table_get("app", "t", b"k").await.expect("get"),
            Some(b"v".to_vec())
        );
        e2.close().await.expect("close 2");
    });
}
