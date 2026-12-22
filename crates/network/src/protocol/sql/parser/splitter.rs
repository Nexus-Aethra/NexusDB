//! SQL 多语句分割器 (从 parser.rs 拆出).
//! 职责: 字符串/注释/美元引号感知的 `;` 分割.
/// 入口: RESP 参数 join 后的完整语句 → AST.
/// 首关键字必须是 CREATE / INSERT / SELECT (caller 已粗判).
/// ⭐ compat: 按 `;` 分割多条 SQL 语句 (字符串/注释感知).
/// 处理: `'...'`(含 '' 转义) / `"..."`(含 "" 转义) / `$$...$$` dollar-quote /
/// `--` 行注释 / `/* */` 块注释。返回非空语句 (trim 后, 尾分号已去)。
pub fn split_sql_statements(input: &str) -> Vec<String> {
    let b = input.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < b.len() {
        let c = b[i];
        match c {
            b'\'' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'\'' {
                        if b.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                i += 1;
                while i < b.len() {
                    if b[i] == b'"' {
                        if b.get(i + 1) == Some(&b'"') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'$' => {
                // dollar-quote: $$...$$ 或 $tag$...$tag$
                let mut tag_end = i + 1;
                while tag_end < b.len() && b[tag_end].is_ascii_alphanumeric() {
                    tag_end += 1;
                }
                if tag_end < b.len() && b[tag_end] == b'$' {
                    let tag = &input[i..=tag_end];
                    // 查找闭合 tag
                    let rest = &input[tag_end + 1..];
                    if let Some(pos) = rest.find(tag) {
                        i = tag_end + 1 + pos + tag.len();
                        continue;
                    }
                }
                i += 1;
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                // 行注释
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                // 块注释
                i += 2;
                while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(b.len());
            }
            b';' => {
                let stmt = input[start..i].trim();
                if !stmt.is_empty() {
                    out.push(stmt.to_string());
                }
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }
    let tail = input[start..].trim();
    if !tail.is_empty() {
        out.push(tail.to_string());
    }
    out
}
