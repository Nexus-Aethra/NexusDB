use super::helpers::setup;
use super::*;

#[test]
fn table_directory_drop_table_removes_mapping() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let mut td = e.create_table_directory().await.expect("create td");
        let users_vpid = td
            .create_table(e.pager_mut(), "users")
            .await
            .expect("create users");
        td.create_table(e.pager_mut(), "posts")
            .await
            .expect("create posts");

        // drop users
        let dropped = td
            .drop_table(e.pager_mut(), "users")
            .await
            .expect("drop ok");
        assert!(dropped, "drop users 应返回 true");

        // 验证 users 不再存在
        assert_eq!(td.get_table(e.pager_mut(), "users").await.unwrap(), None);
        // posts 仍在
        assert!(
            td.get_table(e.pager_mut(), "posts")
                .await
                .unwrap()
                .is_some()
        );
        // list 只有一个
        let tables = td.list_tables(e.pager_mut()).await.unwrap();
        assert_eq!(tables, vec!["posts".to_string()]);

        // **注意**: users_vpid 的 page 还在 Pager 里 (孤儿), 这是预期行为.
        // 这里只验证 directory mapping 已删除.
        let _ = users_vpid;

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_drop_nonexistent_table_returns_false() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let mut td = e.create_table_directory().await.expect("create td");
        td.create_table(e.pager_mut(), "users")
            .await
            .expect("create users");

        let dropped = td
            .drop_table(e.pager_mut(), "nonexistent")
            .await
            .expect("drop ok");
        assert!(!dropped, "drop 不存在的 table 应返回 false");

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_drop_then_recreate_works() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let mut td = e.create_table_directory().await.expect("create td");
        let v1 = td
            .create_table(e.pager_mut(), "users")
            .await
            .expect("create v1");
        td.drop_table(e.pager_mut(), "users")
            .await
            .expect("drop users");

        // 重新创建 users
        let v2 = td
            .create_table(e.pager_mut(), "users")
            .await
            .expect("recreate users");
        assert_ne!(v1, v2, "vpid 不复用 (永不重用), 新 vpid 必须不同");

        assert_eq!(
            td.get_table(e.pager_mut(), "users").await.unwrap(),
            Some(v2)
        );
        assert_eq!(td.table_count(e.pager_mut()).await.unwrap(), 1);

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_flush_persists_via_storage_engine() {
    run_async(async move {
        let (_tmp, opts) = setup();

        // 第一次: 创建 td, 写两个 table, flush, close
        let (td_root, users_vpid, posts_vpid) = {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            let mut td = e.create_table_directory().await.expect("create td");
            let u = td
                .create_table(e.pager_mut(), "users")
                .await
                .expect("users");
            let p = td
                .create_table(e.pager_mut(), "posts")
                .await
                .expect("posts");
            e.flush().await.expect("flush");
            e.close().await.expect("close");
            (td.root_vpid, u, p)
        };

        // 重启: 用 engine.open_table_directory(td_root) 恢复
        let mut e2 = StorageEngine::open(opts).await.expect("open 2");
        let td2 = e2.open_table_directory(td_root).await.expect("open td ok");

        assert_eq!(td2.root_vpid, td_root);
        assert_eq!(
            td2.get_table(e2.pager_mut(), "users").await.unwrap(),
            Some(users_vpid)
        );
        assert_eq!(
            td2.get_table(e2.pager_mut(), "posts").await.unwrap(),
            Some(posts_vpid)
        );
        assert_eq!(td2.list_tables(e2.pager_mut()).await.unwrap().len(), 2);

        e2.close().await.expect("close 2");
    });
}

#[test]
fn table_directory_close_flushes_pending_writes() {
    run_async(async move {
        // 验证 close 隐式 flush (engine.close 调 pager.flush)
        let (_tmp, opts) = setup();

        let (td_root, users_vpid) = {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open");
            let mut td = e.create_table_directory().await.expect("create td");
            let u = td
                .create_table(e.pager_mut(), "users")
                .await
                .expect("users");
            // 不显式 flush, 调 close (应隐式 flush)
            e.close().await.expect("close");
            (td.root_vpid, u)
        };

        // 重启验证
        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        let td2 = e2.open_table_directory(td_root).await.expect("open td");
        assert_eq!(
            td2.get_table(e2.pager_mut(), "users").await.unwrap(),
            Some(users_vpid)
        );
        e2.close().await.expect("close 2");
    });
}
