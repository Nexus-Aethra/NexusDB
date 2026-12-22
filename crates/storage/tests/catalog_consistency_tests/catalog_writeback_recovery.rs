use super::helpers::setup;
use super::*;

#[test]
fn catalog_multi_page_writeback_atomicity() {
    run_async(async move {
        // 验证: create_db 触发的 MetaPage 写 + TableDirectory 写 是 page 序列, 但
        // 顺序由 PageWriteBatch 强制, 不会出现"MetaPage 已写 / TableDirectory 还没"
        // 的中间态 (从 recover 视角看).
        //
        // 测试方法: 写完后立即 flush, 然后 reopen, 检查 db 仍在.
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");

        e.create_db("alpha").await.expect("create alpha");
        e.create_db("beta").await.expect("create beta");
        e.create_db("gamma").await.expect("create gamma");

        {
            let (pager, db_alpha) = e.pager_and_db("alpha").expect("open alpha");
            let _ = db_alpha.create_table(pager, "t1").await.expect("t1");
            let _ = db_alpha.create_table(pager, "t2").await.expect("t2");
        }
        {
            let (pager, db_beta) = e.pager_and_db("beta").expect("open beta");
            let _ = db_beta.create_table(pager, "users").await.expect("users");
        }

        e.flush().await.expect("flush");

        // 不调 close, 模拟 flush 后立即 reopen
        drop(e);

        // reopen 后所有 catalog 状态应一致
        let mut e2 = StorageEngine::open(opts).await.expect("reopen ok");
        let mut dbs: Vec<String> = e2.list_dbs();
        dbs.sort();
        assert_eq!(
            dbs,
            vec!["alpha".to_string(), "beta".to_string(), "gamma".to_string()],
            "MetaPage 写回后所有 db 都在"
        );

        // alpha 的 t1, t2
        let alpha_t1 = e2.open_table("alpha", "t1").await.expect("open alpha.t1");
        assert!(alpha_t1.is_some(), "alpha.t1 应在");

        // beta 的 users
        let beta_users = e2
            .open_table("beta", "users")
            .await
            .expect("open beta.users");
        assert!(beta_users.is_some(), "beta.users 应在");

        // gamma 没表
        let gamma_count = e2.list_tables("gamma").expect("list gamma");
        assert_eq!(gamma_count.len(), 0, "gamma 没有任何表");

        e2.close().await.expect("close");
    });
}

#[test]
fn catalog_crash_recovery_drops_db() {
    run_async(async move {
        // 模拟 "crash after dropping a db, no explicit flush" 场景:
        // 实际我们 drop_db 内部走 PageWriteBatch, 已经持久化.
        // 这里测: 写 db → drop db → 重新 open, db 不应再存在
        let (_tmp, opts) = setup();

        let meta_page_vpid = {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            e.create_db("temp").await.expect("create temp");
            e.create_db("keep").await.expect("create keep");
            e.flush().await.expect("flush");
            let v = e.open_table("temp", "any").await.expect("ok"); // 触发 lazy init
            e.close().await.expect("close");
            v
        };

        let _ = meta_page_vpid; // suppress unused

        // reopen, create more, drop one, close without flush
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("reopen 1");
            e.create_db("new_one").await.expect("create new_one");
            e.drop_db("temp").await.expect("drop temp");
            e.close().await.expect("close without explicit flush");
        }

        // 再 reopen, 验证状态
        let e2 = StorageEngine::open(opts).await.expect("reopen 2");
        let mut dbs: Vec<String> = e2.list_dbs();
        dbs.sort();
        assert_eq!(
            dbs,
            vec!["keep".to_string(), "new_one".to_string()],
            "temp 应被 drop, 留下 keep + new_one"
        );
        e2.close().await.expect("close");
    });
}

#[test]
fn catalog_recovery_preserves_table_data() {
    run_async(async move {
        // 验证: put/get table BTree 数据 在 close → reopen 后还在
        let (_tmp, opts) = setup();

        // 写数据
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            e.create_db("app").await.expect("create db");
            e.create_table("app", "users").await.expect("create table");
            e.table_put("app", "users", b"alice", b"v1")
                .await
                .expect("put alice");
            e.table_put("app", "users", b"bob", b"v2")
                .await
                .expect("put bob");
            e.table_put("app", "users", b"charlie", b"v3")
                .await
                .expect("put charlie");
            e.flush().await.expect("flush");
            e.close().await.expect("close");
        }

        // 重启验证
        let mut e2 = StorageEngine::open(opts.clone()).await.expect("reopen");
        assert_eq!(
            e2.table_get("app", "users", b"alice").await.expect("get"),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            e2.table_get("app", "users", b"bob").await.expect("get"),
            Some(b"v2".to_vec())
        );
        assert_eq!(
            e2.table_get("app", "users", b"charlie").await.expect("get"),
            Some(b"v3".to_vec())
        );

        // 删除一个
        let existed = e2
            .table_delete("app", "users", b"bob")
            .await
            .expect("delete");
        assert!(existed, "bob 应存在");
        assert_eq!(
            e2.table_get("app", "users", b"bob").await.expect("get"),
            None
        );
        e2.flush().await.expect("flush");

        // 再重启
        drop(e2);
        let mut e3 = StorageEngine::open(opts).await.expect("reopen 2");
        assert_eq!(
            e3.table_get("app", "users", b"alice")
                .await
                .expect("get alice"),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            e3.table_get("app", "users", b"bob").await.expect("get bob"),
            None
        );
        assert_eq!(
            e3.table_get("app", "users", b"charlie")
                .await
                .expect("get charlie"),
            Some(b"v3".to_vec())
        );
        e3.close().await.expect("close");
    });
}
