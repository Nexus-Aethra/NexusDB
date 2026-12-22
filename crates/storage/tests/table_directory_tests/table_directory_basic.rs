use super::helpers::setup;
use super::*;

#[test]
fn table_directory_create_new_returns_distinct_vpid_and_empty_list() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let td = e
            .create_table_directory()
            .await
            .expect("create_table_directory ok");

        // root_vpid 必须非零 (vpid 0 是 MetaPage)
        assert!(
            td.root_vpid >= 1,
            "root_vpid should be >= 1, got {}",
            td.root_vpid
        );
        // 新建目录为空
        let tables = td.list_tables(e.pager_mut()).await.expect("list_tables ok");
        assert_eq!(tables.len(), 0, "新建 TableDirectory 应为空");
        assert_eq!(td.table_count(e.pager_mut()).await.unwrap(), 0);

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_create_new_twice_returns_distinct_root_vpids() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let td1 = e.create_table_directory().await.expect("td1 ok");
        let td2 = e.create_table_directory().await.expect("td2 ok");

        assert_ne!(td1.root_vpid, td2.root_vpid, "两个 root_vpid 必须不同");
        assert!(td2.root_vpid > td1.root_vpid, "vpid 单调递增");

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_create_table_returns_distinct_root_vpids() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let mut td = e.create_table_directory().await.expect("create td");

        let users_vpid = td
            .create_table(e.pager_mut(), "users")
            .await
            .expect("create users");
        let posts_vpid = td
            .create_table(e.pager_mut(), "posts")
            .await
            .expect("create posts");
        let orders_vpid = td
            .create_table(e.pager_mut(), "orders")
            .await
            .expect("create orders");

        // 三个 vpid 必须互不相同, 且都 >= td.root_vpid + 1
        assert_ne!(users_vpid, posts_vpid);
        assert_ne!(users_vpid, orders_vpid);
        assert_ne!(posts_vpid, orders_vpid);
        assert!(users_vpid > td.root_vpid);
        assert!(posts_vpid > users_vpid);
        assert!(orders_vpid > posts_vpid);

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_get_table_returns_allocated_vpid() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let mut td = e.create_table_directory().await.expect("create td");
        let users_vpid = td
            .create_table(e.pager_mut(), "users")
            .await
            .expect("create users");
        let posts_vpid = td
            .create_table(e.pager_mut(), "posts")
            .await
            .expect("create posts");

        assert_eq!(
            td.get_table(e.pager_mut(), "users").await.unwrap(),
            Some(users_vpid)
        );
        assert_eq!(
            td.get_table(e.pager_mut(), "posts").await.unwrap(),
            Some(posts_vpid)
        );
        assert_eq!(
            td.get_table(e.pager_mut(), "nonexistent").await.unwrap(),
            None
        );

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_list_tables_returns_sorted_names() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let mut td = e.create_table_directory().await.expect("create td");
        // 故意打乱顺序插入
        td.create_table(e.pager_mut(), "zebra")
            .await
            .expect("zebra");
        td.create_table(e.pager_mut(), "alpha")
            .await
            .expect("alpha");
        td.create_table(e.pager_mut(), "middle")
            .await
            .expect("middle");
        td.create_table(e.pager_mut(), "beta").await.expect("beta");

        let tables = td.list_tables(e.pager_mut()).await.expect("list ok");
        assert_eq!(
            tables,
            vec![
                "alpha".to_string(),
                "beta".to_string(),
                "middle".to_string(),
                "zebra".to_string()
            ],
            "list_tables 应按 name 升序"
        );
        assert_eq!(td.table_count(e.pager_mut()).await.unwrap(), 4);

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_create_duplicate_table_errors() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        let mut td = e.create_table_directory().await.expect("create td");
        td.create_table(e.pager_mut(), "users")
            .await
            .expect("first create users ok");

        // 重复 create 应报错
        let result = td.create_table(e.pager_mut(), "users").await;
        assert!(matches!(result, Err(TableDirError::AlreadyExists(_))));

        // get_table 应仍返回原 vpid
        let v1 = td.get_table(e.pager_mut(), "users").await.unwrap();
        assert!(v1.is_some(), "原 users vpid 仍存在");

        e.close().await.expect("close ok");
    });
}
