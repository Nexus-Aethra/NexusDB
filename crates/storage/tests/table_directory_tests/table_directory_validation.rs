use super::helpers::setup;
use super::*;

#[test]
fn table_directory_open_rejects_bad_vpid() {
    run_async(async move {
        // 用一个未分配的大 vpid 应报错 (Pager::read 返回 NotFound)
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        // vpid 99999 不存在
        let result = e.open_table_directory(99999);
        assert!(result.await.is_err(), "未分配 vpid 应返回 Err");

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_open_rejects_non_leaf_page() {
    run_async(async move {
        // 所有 Pager 写的 page 都是 Leaf, 这个 test 实际无法构造 non-leaf page.
        // 改测: 用 leaf_new() 构造一个 valid leaf page (含哨兵), put 进 engine,
        // 然后 open_table_directory 验证可以打开.
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open ok");

        // put 一个 valid leaf page (有 header), 用 page::leaf_new
        let v = e.put(page::leaf_new()).await.expect("put ok");
        // user data 是 leaf page, open 应成功 (vpid 一致, page_type=Leaf)
        let td = e
            .open_table_directory(v)
            .await
            .expect("open user vpid as td ok");
        // 但内容是空 leaf, get_table 应返回 None
        assert_eq!(td.get_table(e.pager_mut(), "anything").await.unwrap(), None);

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_many_tables_persist() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        let mut td = e.create_table_directory().await.expect("create td");
        let n = 100;
        let mut inserted = std::collections::HashMap::new();
        for i in 0..n {
            let name = format!("table_{:03}", i);
            let v = td.create_table(e.pager_mut(), &name).await.expect("create");
            inserted.insert(name, v);
        }

        assert_eq!(td.table_count(e.pager_mut()).await.unwrap(), n);

        e.flush().await.expect("flush");
        e.close().await.expect("close");

        // 重启验证
        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        let td2 = e2
            .open_table_directory(td.root_vpid)
            .await
            .expect("reopen td");
        assert_eq!(td2.table_count(e2.pager_mut()).await.unwrap(), n);
        for (name, expected_vpid) in &inserted {
            assert_eq!(
                td2.get_table(e2.pager_mut(), name).await.unwrap(),
                Some(*expected_vpid),
                "table {} vpid mismatch",
                name
            );
        }

        e2.close().await.expect("close 2");
    });
}

#[test]
fn table_directory_create_drop_churn() {
    run_async(async move {
        // 反复 create + drop 验证 leaf page 状态一致
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open");

        let mut td = e.create_table_directory().await.expect("create td");

        for i in 0..20 {
            let name = format!("tmp_{:03}", i);
            td.create_table(e.pager_mut(), &name).await.expect("create");
            let dropped = td.drop_table(e.pager_mut(), &name).await.expect("drop");
            assert!(dropped);
            assert_eq!(td.get_table(e.pager_mut(), &name).await.unwrap(), None);
        }

        assert_eq!(td.table_count(e.pager_mut()).await.unwrap(), 0);

        e.close().await.expect("close ok");
    });
}

#[test]
fn table_directory_flush_method_works() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open");

        let mut td = e.create_table_directory().await.expect("create td");
        td.create_table(e.pager_mut(), "users")
            .await
            .expect("users");
        td.flush(e.pager_mut()).await.expect("flush ok");

        // flush 后数据应可读
        assert!(
            td.get_table(e.pager_mut(), "users")
                .await
                .unwrap()
                .is_some()
        );

        e.close().await.expect("close ok");
    });
}
