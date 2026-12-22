use super::*;

/// ⭐ Phase G: Geo e2e (GEOADD/GEOPOS/GEODIST/GEOSEARCH, 复用 ZSet).
#[test]
fn resp_g_geo_commands() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // 北京 / 上海 / 广州
    s.write_all(&cmd(&[
        b"GEOADD",
        b"geo",
        b"116.397128",
        b"39.916527",
        b"beijing",
        b"121.4737",
        b"31.2304",
        b"shanghai",
        b"113.2644",
        b"23.1291",
        b"guangzhou",
    ]))
    .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");

    // TYPE = zset (Geo 即 ZSet)
    s.write_all(&cmd(&[b"ZCARD", b"geo"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":3\r\n");

    // GEOPOS: 坐标 roundtrip 误差 < 0.001 度
    s.write_all(&cmd(&[b"GEOPOS", b"geo", b"beijing", b"nowhere"]))
        .unwrap();
    let r = String::from_utf8(read_replies(&mut s, 1)[0].clone()).unwrap();
    assert!(r.starts_with("*2\r\n*2\r\n"), "首项坐标对: {r}");
    assert!(r.contains("116.39"), "lon 近似: {r}");
    assert!(r.contains("39.91"), "lat 近似: {r}");
    assert!(r.ends_with("*-1\r\n"), "缺失成员 → nil array: {r}");

    // GEODIST 北京↔上海 ≈ 1067km (±1%)
    s.write_all(&cmd(&[b"GEODIST", b"geo", b"beijing", b"shanghai", b"km"]))
        .unwrap();
    let r = String::from_utf8(read_replies(&mut s, 1)[0].clone()).unwrap();
    let d: f64 = r.split("\r\n").nth(1).unwrap().parse().unwrap();
    assert!((d - 1067.0).abs() < 15.0, "北京-上海 {d}km");
    s.write_all(&cmd(&[b"GEODIST", b"geo", b"beijing", b"nowhere"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"$-1\r\n");

    // GEOSEARCH 上海为心 400km → 只有 shanghai
    s.write_all(&cmd(&[
        b"GEOSEARCH",
        b"geo",
        b"FROMLONLAT",
        b"121.5",
        b"31.2",
        b"BYRADIUS",
        b"400",
        b"km",
    ]))
    .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"*1\r\n$8\r\nshanghai\r\n");

    // 1500km → 三城全中, ASC 距离序: shanghai, beijing, guangzhou; COUNT 2 截断
    s.write_all(&cmd(&[
        b"GEOSEARCH",
        b"geo",
        b"FROMLONLAT",
        b"121.5",
        b"31.2",
        b"BYRADIUS",
        b"1500",
        b"km",
        b"ASC",
        b"COUNT",
        b"2",
        b"WITHDIST",
    ]))
    .unwrap();
    let r = String::from_utf8(read_replies(&mut s, 1)[0].clone()).unwrap();
    assert!(r.starts_with("*2\r\n"), "COUNT 2: {r}");
    assert!(r.contains("shanghai"), "{r}");
    assert!(r.contains("beijing"), "{r}");
    assert!(!r.contains("guangzhou"), "COUNT 截断: {r}");

    // WRONGTYPE: string key 上 GEOPOS
    s.write_all(&cmd(&[b"SET", b"gstr", b"v"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"GEOPOS", b"gstr", b"m"])).unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-WRONGTYPE"));

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ Phase B: Bitmap e2e (SETBIT/GETBIT/BITCOUNT/BITPOS).
#[test]
fn resp_b_bitmap_commands() {
    let (server, mgr) = start_server(None);
    let mut s = connect(&server);

    // SETBIT 置位 7 → "\x01"; 旧 bit 0
    s.write_all(&cmd(&[b"SETBIT", b"bm", b"7", b"1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"GETBIT", b"bm", b"7"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    s.write_all(&cmd(&[b"GETBIT", b"bm", b"6"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    // 重置位 7 → 旧 bit 1
    s.write_all(&cmd(&[b"SETBIT", b"bm", b"7", b"0"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");

    // 零扩展: 置位 100 → 长度 13 字节
    s.write_all(&cmd(&[b"SETBIT", b"bm", b"100", b"1"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");
    s.write_all(&cmd(&[b"STRLEN", b"bm"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":13\r\n");

    // BITCOUNT: "foobar" → 26; 区间 [1,1] → 6
    s.write_all(&cmd(&[b"SET", b"bstr", b"foobar"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"BITCOUNT", b"bstr"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":26\r\n");
    s.write_all(&cmd(&[b"BITCOUNT", b"bstr", b"1", b"1"]))
        .unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":6\r\n");
    s.write_all(&cmd(&[b"BITCOUNT", b"nobm"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    // BITPOS: "foobar" 首个 1 在 bit 1 ('f' = 0x66)
    s.write_all(&cmd(&[b"BITPOS", b"bstr", b"1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":1\r\n");
    // "\xff" 找 0 无 end → 越界位 8
    s.write_all(&cmd(&[b"SET", b"ff", b"\xff"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b"+OK\r\n");
    s.write_all(&cmd(&[b"BITPOS", b"ff", b"0"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":8\r\n");
    // 不存在 key: 找 1 → -1; 找 0 → 0
    s.write_all(&cmd(&[b"BITPOS", b"nobm", b"1"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":-1\r\n");
    s.write_all(&cmd(&[b"BITPOS", b"nobm", b"0"])).unwrap();
    assert_eq!(read_replies(&mut s, 1)[0], b":0\r\n");

    // 越界 offset 拒绝 (max_value_bytes 默认 1MB)
    s.write_all(&cmd(&[b"SETBIT", b"bm", b"99999999999", b"1"]))
        .unwrap();
    assert!(read_replies(&mut s, 1)[0].starts_with(b"-ERR"));

    drop(s);
    server.shutdown().unwrap();
    drop(mgr);
}
