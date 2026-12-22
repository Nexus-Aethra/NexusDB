// PostgreSQL SCRAM-SHA-256 认证服务端实现.
use super::wire::frame;

/// AuthenticationCleartextPassword.
pub fn build_auth_cleartext() -> Vec<u8> {
    frame(b'R', &3u32.to_be_bytes())
}

// ===== ⭐ F82: SCRAM-SHA-256 (RFC 5802 / 7677) =====

/// AuthenticationSASL (code 10): 宣告支持的机制列表 (仅 SCRAM-SHA-256).
pub fn build_auth_sasl() -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(&10u32.to_be_bytes());
    p.extend_from_slice(b"SCRAM-SHA-256");
    p.push(0); // 机制名以 NUL 分隔
    p.push(0); // 列表终止空串
    frame(b'R', &p)
}

/// AuthenticationSASLContinue (code 11): server-first-message.
pub fn build_auth_sasl_continue(server_first: &[u8]) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(&11u32.to_be_bytes());
    p.extend_from_slice(server_first);
    frame(b'R', &p)
}

/// AuthenticationSASLFinal (code 12): "v=base64(ServerSignature)".
pub fn build_auth_sasl_final(server_final: &[u8]) -> Vec<u8> {
    let mut p = Vec::new();
    p.extend_from_slice(&12u32.to_be_bytes());
    p.extend_from_slice(server_final);
    frame(b'R', &p)
}

/// 解析 SASLInitialResponse payload (客户端 'p' 帧首条):
/// `[mechanism NUL][client-first len u32 BE][client-first-message]` → (mechanism, client_first).
pub fn parse_sasl_initial(payload: &[u8]) -> Option<(String, Vec<u8>)> {
    let nul = payload.iter().position(|&b| b == 0)?;
    let mech = String::from_utf8_lossy(&payload[..nul]).into_owned();
    let rest = &payload[nul + 1..];
    if rest.len() < 4 {
        return None;
    }
    let len = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
    let body = rest.get(4..4 + len)?;
    Some((mech, body.to_vec()))
}

/// SCRAM 服务端会话状态 (跨两条客户端消息).
#[derive(Debug, Clone)]
pub struct ScramState {
    pub client_first_bare: Vec<u8>, // "n=user,r=cnonce"
    pub server_first: Vec<u8>,      // "r=nonce,s=salt,i=iter"
    pub salt: Vec<u8>,
    pub iterations: u32,
    pub nonce: Vec<u8>, // 完整 r= (client+server)
}

/// SCRAM 步骤 1: 处理 client-first-message → (state, server-first-message).
/// client_first 形如 `n,,n=user,r=cnonce` (gs2 头 `n,,` = 无 channel binding).
pub fn scram_server_first(client_first: &[u8]) -> Option<(ScramState, Vec<u8>)> {
    let s = std::str::from_utf8(client_first).ok()?;
    // 剥 gs2 头: 支持 "n,,"/"y,," (无 CB); "p=" (要求 CB) v1 不支持
    let bare = s.strip_prefix("n,,").or_else(|| s.strip_prefix("y,,"))?;
    // 取 client nonce (r=...)
    let cnonce = bare.split(',').find_map(|kv| kv.strip_prefix("r="))?;
    let snonce = String::from_utf8(crate::protocol::crypto::rand_printable(18)).ok()?;
    let full_nonce = format!("{cnonce}{snonce}");
    let salt = crate::protocol::crypto::rand_bytes(16);
    let iterations = 4096u32;
    let server_first = format!(
        "r={full_nonce},s={},i={iterations}",
        crate::protocol::crypto::base64_encode(&salt)
    );
    let state = ScramState {
        client_first_bare: bare.as_bytes().to_vec(),
        server_first: server_first.clone().into_bytes(),
        salt,
        iterations,
        nonce: full_nonce.into_bytes(),
    };
    Some((state, server_first.into_bytes()))
}

/// SCRAM 步骤 2: 验证 client-final-message, 返回 server-final ("v=...") 或 None (认证失败).
/// client_final 形如 `c=biws,r=fullnonce,p=base64(proof)`.
pub fn scram_verify_final(
    state: &ScramState,
    client_final: &[u8],
    password: &str,
) -> Option<Vec<u8>> {
    use crate::protocol::crypto::{
        base64_decode, base64_encode, hmac_sha256, pbkdf2_sha256_32, sha256,
    };
    let s = std::str::from_utf8(client_final).ok()?;
    // 校验 nonce 一致
    let recv_nonce = s.split(',').find_map(|kv| kv.strip_prefix("r="))?;
    if recv_nonce.as_bytes() != state.nonce.as_slice() {
        return None;
    }
    let proof_b64 = s.split(',').find_map(|kv| kv.strip_prefix("p="))?;
    let proof = base64_decode(proof_b64.as_bytes())?;
    if proof.len() != 32 {
        return None;
    }
    // client-final-without-proof = "c=biws,r=nonce"
    let cfwp = {
        let end = s.rfind(",p=")?;
        &s[..end]
    };
    // AuthMessage = client-first-bare + "," + server-first + "," + client-final-without-proof
    let mut auth_msg = state.client_first_bare.clone();
    auth_msg.push(b',');
    auth_msg.extend_from_slice(&state.server_first);
    auth_msg.push(b',');
    auth_msg.extend_from_slice(cfwp.as_bytes());

    let salted = pbkdf2_sha256_32(password.as_bytes(), &state.salt, state.iterations);
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key = sha256(&client_key);
    let client_sig = hmac_sha256(&stored_key, &auth_msg);
    // 恢复 ClientKey = proof XOR ClientSignature, 校验 SHA256 == StoredKey
    let mut recovered = [0u8; 32];
    for i in 0..32 {
        recovered[i] = proof[i] ^ client_sig[i];
    }
    if sha256(&recovered) != stored_key {
        return None; // 密码错误
    }
    let server_key = hmac_sha256(&salted, b"Server Key");
    let server_sig = hmac_sha256(&server_key, &auth_msg);
    Some(format!("v={}", base64_encode(&server_sig)).into_bytes())
}
