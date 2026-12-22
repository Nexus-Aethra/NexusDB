// MySQL 认证纯函数（从 mysql.rs 拆出）。
use super::*;

// =====================================================================
// SHA-1 (RFC 3174; 零依赖手写, 仅 auth 用 — 非安全敏感新协议场景)
// =====================================================================

pub fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let ml = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&ml.to_be_bytes());

    let mut w = [0u32; 80];
    for chunk in msg.as_chunks::<64>().0 {
        for (i, word) in w.iter_mut().take(16).enumerate() {
            *word = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().expect("4B"));
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let tmp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = tmp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, x) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&x.to_be_bytes());
    }
    out
}

/// `mysql_native_password` 校验.
/// 空密码 ⇔ 空 auth_resp; 非空: resp == SHA1(pwd) XOR SHA1(salt ‖ SHA1(SHA1(pwd))).
pub fn native_password_ok(salt: &[u8; 20], auth_resp: &[u8], password: &str) -> bool {
    if password.is_empty() {
        return auth_resp.is_empty();
    }
    if auth_resp.len() != 20 {
        return false;
    }
    let stage1 = sha1(password.as_bytes());
    let stage2 = sha1(&stage1);
    let mut buf = Vec::with_capacity(40);
    buf.extend_from_slice(salt);
    buf.extend_from_slice(&stage2);
    let scramble = sha1(&buf);
    // resp XOR scramble == stage1
    let mut derived = [0u8; 20];
    for i in 0..20 {
        derived[i] = auth_resp[i] ^ scramble[i];
    }
    derived == stage1
}

/// 客户端侧 token 生成 (e2e 测试用).
pub fn native_password_token(salt: &[u8; 20], password: &str) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let stage1 = sha1(password.as_bytes());
    let stage2 = sha1(&stage1);
    let mut buf = Vec::with_capacity(40);
    buf.extend_from_slice(salt);
    buf.extend_from_slice(&stage2);
    let scramble = sha1(&buf);
    (0..20).map(|i| stage1[i] ^ scramble[i]).collect()
}

/// ⭐ F82: `caching_sha2_password` fast-auth 校验.
/// scramble = SHA256(pw) XOR SHA256(SHA256(SHA256(pw)) ‖ nonce); nonce = 20B salt.
/// 服务端知道明文口令即可直接验证 (免 RSA/TLS full-auth). 空口令 ⇔ 空响应.
pub fn caching_sha2_password_ok(salt: &[u8; 20], auth_resp: &[u8], password: &str) -> bool {
    use crate::protocol::crypto::sha256;
    if password.is_empty() {
        return auth_resp.is_empty();
    }
    if auth_resp.len() != 32 {
        return false;
    }
    let s1 = sha256(password.as_bytes());
    let s2 = sha256(&s1);
    let mut buf = Vec::with_capacity(52);
    buf.extend_from_slice(&s2);
    buf.extend_from_slice(salt);
    let inner = sha256(&buf);
    // auth_resp XOR inner == s1  ⇔  校验通过
    (0..32).all(|i| auth_resp[i] ^ inner[i] == s1[i])
}

/// ⭐ F82: caching_sha2 客户端侧 fast-auth token (e2e 测试用).
pub fn caching_sha2_token(salt: &[u8; 20], password: &str) -> Vec<u8> {
    use crate::protocol::crypto::sha256;
    if password.is_empty() {
        return Vec::new();
    }
    let s1 = sha256(password.as_bytes());
    let s2 = sha256(&s1);
    let mut buf = Vec::with_capacity(52);
    buf.extend_from_slice(&s2);
    buf.extend_from_slice(salt);
    let inner = sha256(&buf);
    (0..32).map(|i| s1[i] ^ inner[i]).collect()
}

/// ⭐ F82: caching_sha2 fast_auth_success 包 (0x01 0x03); 其后再发 OK.
pub fn build_fast_auth_success(seq: u8) -> Vec<u8> {
    write_packet(seq, &[0x01, 0x03])
}
