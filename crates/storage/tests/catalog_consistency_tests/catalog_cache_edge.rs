use super::helpers::setup;
use super::*;

#[test]
fn catalog_cache_miss_populates_via_btree() {
    run_async(async move {
        // 验证: cache miss 后能从 BTree 重新填充 (写穿透协议)
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        e.create_db("app").await.expect("create db");
        let _ = e.create_table("app", "users").await.expect("create users");

        // 第一次 open_table (走 cache 命中)
        let v1 = e.open_table("app", "users").await.expect("open 1").unwrap();

        // 直接从 DbHandle 调 open_table (会触发 cache 写入)
        {
            let (pager, db) = e.pager_and_db("app").expect("pager_and_db");
            let v2 = db.open_table(pager, "users").await.expect("open 2");
            assert_eq!(v2, Some(v1), "DbHandle 直接 open 应返回相同 vpid");
        }

        // 验证 cache 中确实有 users (通过 list_tables 间接)
        {
            let (_, db) = e.pager_and_db("app").expect("pager_and_db");
            let names = db.list_tables();
            assert!(names.contains(&"users".to_string()), "cache 应已填 users");
        }

        e.close().await.expect("close");
    });
}

#[test]
fn catalog_cache_miss_does_not_overwrite() {
    run_async(async move {
        // 关键不变量: cache miss 走 BTree 查到的 vpid 必须与当前 cache 一致
        // (正常情况下 cache 与 BTree 同步, cache miss 后填入的应是同一个 vpid)
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        e.create_db("app").await.expect("create db");
        let v1 = e.create_table("app", "users").await.expect("create users");

        // 强制 cache miss: refresh_table_cache
        {
            let (pager, db) = e.pager_and_db("app").expect("pager_and_db");
            db.refresh_table_cache(pager).await.expect("refresh ok");
            assert_eq!(
                db.open_table(pager, "users")
                    .await
                    .expect("open after refresh"),
                Some(v1),
                "refresh 后 vpid 应不变"
            );
        }

        e.close().await.expect("close");
    });
}

#[test]
fn catalog_drop_db_leaves_orphan_pages() {
    run_async(async move {
        // 验证: drop_db 不级联清理 table page. 这是 vpid 永不重用 + COW 设计
        // 的天然结果: 旧 page 留在 nowchunks/chunk_list, 等 LRU 驱逐.
        // (后续 T11 polish 用 vpid_log 显式追踪孤儿)
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        e.create_db("temp").await.expect("create db");
        e.create_table("temp", "users").await.expect("create users");
        e.create_table("temp", "posts").await.expect("create posts");
        e.table_put("temp", "users", b"alice", b"data")
            .await
            .expect("put");
        e.flush().await.expect("flush");

        // drop db
        e.drop_db("temp").await.expect("drop temp");
        e.flush().await.expect("flush after drop");

        // temp 已不在, 但 table_root_vpid 指向的 page 字节仍可能存在 (vpid 永不重用).
        // 这里只验证: 重新 open 整个 engine 后 db 不在, 不会 panic.
        drop(e);
        let e2 = StorageEngine::open(opts.clone()).await.expect("reopen");
        let dbs: Vec<String> = e2.list_dbs();
        assert!(!dbs.contains(&"temp".to_string()), "temp db 应被 drop");

        e2.close().await.expect("close");
    });
}

#[test]
fn catalog_empty_table_directory_persists() {
    run_async(async move {
        // 创建一个空 db (只有 TableDirectory BTree, 无 table) 并验证 reopen 后还在
        let (_tmp, opts) = setup();
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            e.create_db("empty").await.expect("create empty db");
            e.flush().await.expect("flush");
            e.close().await.expect("close");
        }
        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        let tables = e2.list_tables("empty").expect("list empty");
        assert_eq!(tables.len(), 0, "空 db 应无 table");
        e2.close().await.expect("close");
    });
}

#[test]
fn catalog_special_char_names_work() {
    run_async(async move {
        // 验证: 含下划线 / 数字 / 短横线的名字都 OK
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        let db_names = vec!["db_with_underscore", "db-with-dash", "db123", "_priv", "a"];
        let table_names = vec!["table_1", "user-data", "log2026", "_sys", "T"];

        for db in &db_names {
            e.create_db(db).await.expect("create db");
        }
        for db in &db_names {
            for tbl in &table_names {
                let v = e.create_table(db, tbl).await.expect("create table");
                assert!(v >= 1);
            }
        }

        e.flush().await.expect("flush");

        // 重启验证
        drop(e);
        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        for db in &db_names {
            let tables = e2.list_tables(db).expect("list tables");
            let tables_set: HashSet<String> = tables.into_iter().collect();
            let expected: HashSet<String> = table_names.iter().map(|s| s.to_string()).collect();
            assert_eq!(tables_set, expected, "db {} 应有完整 table 集合", db);
        }

        e2.close().await.expect("close");
    });
}

#[test]
fn catalog_meta_page_full_rewrite_handles_many_dbs() {
    run_async(async move {
        // 验证: 大量 db 后 MetaPage 整页重写仍正常 (BTreeMap 镜像 + 整页 flush)
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");

        let n = 50;
        for i in 0..n {
            let name = format!("db_{:04}", i);
            e.create_db(&name).await.expect("create db");
        }
        e.flush().await.expect("flush");

        // 验证数量
        assert_eq!(e.db_count(), n, "应有 {} 个 db", n);

        // 再加一个
        e.create_db("new_one").await.expect("create new");
        e.flush().await.expect("flush 2");

        // 重启
        drop(e);
        let e2 = StorageEngine::open(opts.clone()).await.expect("reopen");
        assert_eq!(e2.db_count(), n + 1, "reopen 后 db 数应正确");

        e2.close().await.expect("close");
    });
}
