//! 手写 SQL tokenizer (从 parser.rs 拆出).
//! 职责: 字节流 → Tok 序列; 负责长度/ token 数上限与字面量转义.

/// 单条 SQL 文本最大字节数 (防止超长输入占用过多内存/解析时间).
pub(super) const MAX_SQL_LEN: usize = 1024 * 1024;
/// 单条 SQL 最大 token 数 (现有大 SQL 测试约 16k tokens; 需容纳
/// 50k 层括号回归用例的 100k 括号 token, 131Ki 留有余量).
const MAX_SQL_TOKENS: usize = 131_072;
// tokenizer
// =====================================================================

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Tok {
    /// 标识符/关键字 (原样保留, 关键字比较用 eq_ignore_ascii_case).
    Ident(String),
    /// 数字字面量 (原文, 含负号/小数点).
    Num(String),
    /// '字符串' (已解转义).
    Str(Vec<u8>),
    LParen,
    RParen,
    Comma,
    Star,
    Eq,
    Gt,
    Ge,
    Lt,
    Le,
    /// ⭐ S2: `!=` / `<>`
    Ne,
    /// ⭐ P1: `?` 占位符 (MySQL 风格, 按出现序编号).
    Question,
    /// ⭐ P1: `$n` 占位符 (PG 风格, 1-based 显式编号).
    Dollar(u16),
    /// ⭐ F78: 算术运算符 (聚合内表达式; * 复用 Star).
    Plus,
    Minus,
    Slash,
    /// ⭐ compat: 数组类型后缀 `[]` (TEXT[] → Str[] 标记).
    LBracket,
    RBracket,
    /// ⭐ compat: `::` 类型转换后缀 (`'{}'::jsonb`).
    Colon,
    /// ⭐ compat: JSONB 操作符 `->` (取字段) / `->>` (取文本).
    Arrow,
    ArrowText,
    /// 已消费占位 (P::next 用 mem::replace 移出 token, 避免 clone).
    Consumed,
}

pub(super) fn tokenize(input: &str) -> Result<Vec<Tok>, String> {
    if input.len() > MAX_SQL_LEN {
        return Err(format!("SQL statement too long (max {MAX_SQL_LEN} bytes)"));
    }
    let b = input.as_bytes();
    let mut toks = Vec::new();
    let mut i = 0usize;
    // ⭐ 输入规模上限: 限制单条语句 token 数, 避免大量单字符 token 造成
    // token 向量内存放大 (合法 2000 行多行 VALUES 约 16k tokens, 64Ki 余量充足).
    macro_rules! push_tok {
        ($tok:expr) => {{
            if toks.len() >= MAX_SQL_TOKENS {
                return Err(format!(
                    "SQL statement has too many tokens (max {MAX_SQL_TOKENS})"
                ));
            }
            toks.push($tok);
        }};
    }
    while i < b.len() {
        let c = b[i];
        match c {
            b' ' | b'\t' | b'\r' | b'\n' => i += 1,
            b'(' => {
                push_tok!(Tok::LParen);
                i += 1;
            }
            b')' => {
                push_tok!(Tok::RParen);
                i += 1;
            }
            b',' => {
                push_tok!(Tok::Comma);
                i += 1;
            }
            b'*' => {
                push_tok!(Tok::Star);
                i += 1;
            }
            b'=' => {
                push_tok!(Tok::Eq);
                i += 1;
            }
            b'>' => {
                if b.get(i + 1) == Some(&b'=') {
                    push_tok!(Tok::Ge);
                    i += 2;
                } else {
                    push_tok!(Tok::Gt);
                    i += 1;
                }
            }
            b'<' => {
                if b.get(i + 1) == Some(&b'=') {
                    push_tok!(Tok::Le);
                    i += 2;
                } else if b.get(i + 1) == Some(&b'>') {
                    // ⭐ S2: `<>` = 不等
                    push_tok!(Tok::Ne);
                    i += 2;
                } else {
                    push_tok!(Tok::Lt);
                    i += 1;
                }
            }
            b'!' => {
                // ⭐ S2: `!=`
                if b.get(i + 1) == Some(&b'=') {
                    push_tok!(Tok::Ne);
                    i += 2;
                } else {
                    return Err("unexpected '!'".into());
                }
            }
            b'"' => {
                // ⭐ compat: 双引号标识符 `"uuid-ossp"` / `"col name"` → Ident (去引号)
                let mut s = Vec::new();
                i += 1;
                loop {
                    match b.get(i) {
                        None => return Err("unterminated quoted identifier".into()),
                        Some(b'"') => {
                            if b.get(i + 1) == Some(&b'"') {
                                s.push(b'"');
                                i += 2;
                            } else {
                                i += 1;
                                break;
                            }
                        }
                        Some(&ch) => {
                            s.push(ch);
                            i += 1;
                        }
                    }
                }
                push_tok!(Tok::Ident(String::from_utf8_lossy(&s).into_owned()));
            }
            b'[' => {
                push_tok!(Tok::LBracket);
                i += 1;
            }
            b']' => {
                push_tok!(Tok::RBracket);
                i += 1;
            }
            b':' => {
                // ⭐ compat: `::` 类型转换 (`'{}'::jsonb`) — 双冒号合成单 token
                if b.get(i + 1) == Some(&b':') {
                    push_tok!(Tok::Colon);
                    i += 2;
                } else {
                    return Err("unexpected ':'".into());
                }
            }
            b'?' => {
                // ⭐ P1: 预处理占位符
                push_tok!(Tok::Question);
                i += 1;
            }
            b'$' => {
                // ⭐ compat: dollar-quote ($$...$$ / $tag$...$tag$) — CREATE FUNCTION
                // 体等 PG 专有 DDL. 与 $n 参数区分: dollar-quote 的 tag 后紧跟 `$`
                // ($$ 或 字母/数字/下划线+$), 而 $n 的数字后不跟 `$`.
                let mut k = i + 1;
                while k < b.len() && (b[k].is_ascii_alphanumeric() || b[k] == b'_') {
                    k += 1;
                }
                if k < b.len() && b[k] == b'$' {
                    let tag = &b[i..=k];
                    let mut scan = k + 1;
                    let mut end = None;
                    while scan < b.len() {
                        if b[scan..].starts_with(tag) {
                            end = Some(scan);
                            break;
                        }
                        scan += 1;
                    }
                    let Some(end) = end else {
                        return Err("unterminated dollar-quoted string".into());
                    };
                    push_tok!(Tok::Str(b[i..end + tag.len()].to_vec()));
                    i = end + tag.len();
                    continue;
                }
                // ⭐ P1: $n (1-based)
                let start = i + 1;
                let mut j = start;
                while j < b.len() && b[j].is_ascii_digit() {
                    j += 1;
                }
                if j == start {
                    return Err("expected digits after '$'".into());
                }
                let n: u16 = std::str::from_utf8(&b[start..j])
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .filter(|&n| n >= 1)
                    .ok_or("bad $n placeholder")?;
                push_tok!(Tok::Dollar(n));
                i = j;
            }
            b'\'' => {
                // '字符串', '' 转义为单引号
                let mut s = Vec::new();
                i += 1;
                loop {
                    match b.get(i) {
                        None => return Err("unterminated string literal".into()),
                        Some(b'\'') => {
                            if b.get(i + 1) == Some(&b'\'') {
                                s.push(b'\'');
                                i += 2;
                            } else {
                                i += 1;
                                break;
                            }
                        }
                        Some(&ch) => {
                            s.push(ch);
                            i += 1;
                        }
                    }
                }
                push_tok!(Tok::Str(s));
            }
            b'+' => {
                push_tok!(Tok::Plus);
                i += 1;
            }
            b'/' => {
                // ⭐ 规范性: 跳过 `/* ... */` 块注释 (字符串/引号标识符/反引号
                // 分支各自整段吞掉内容, 不会误入这里). 未闭合显式报错.
                if b.get(i + 1) == Some(&b'*') {
                    i += 2;
                    let mut closed = false;
                    while i + 1 < b.len() {
                        if b[i] == b'*' && b[i + 1] == b'/' {
                            i += 2;
                            closed = true;
                            break;
                        }
                        i += 1;
                    }
                    if !closed {
                        return Err("unterminated block comment".into());
                    }
                    continue;
                }
                push_tok!(Tok::Slash);
                i += 1;
            }
            b'-' => {
                // ⭐ PG 兼容 (multi-statement): 跳过 `--` 行注释 (拆分后语句
                // 可能以注释行开头, 或语句内嵌注释)
                if b.get(i + 1) == Some(&b'-') {
                    i += 2;
                    while i < b.len() && b[i] != b'\n' {
                        i += 1;
                    }
                    continue;
                }
                // ⭐ compat: JSONB 操作符 -> / ->> (优先于减号)
                if b.get(i + 1) == Some(&b'>') {
                    if b.get(i + 2) == Some(&b'>') {
                        push_tok!(Tok::ArrowText);
                        i += 3;
                    } else {
                        push_tok!(Tok::Arrow);
                        i += 2;
                    }
                    continue;
                }
                // ⭐ F78: 二元减号 vs 负数字面量 — 前一 token 是值结尾 (ident/num/str/`)`)
                // 则为二元减; 否则为负数前缀 (保留旧行为: WHERE x = -1).
                let prev_is_value = matches!(
                    toks.last(),
                    Some(Tok::Ident(_) | Tok::Num(_) | Tok::Str(_) | Tok::RParen)
                );
                if prev_is_value {
                    push_tok!(Tok::Minus);
                    i += 1;
                } else {
                    let start = i;
                    i += 1;
                    while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.') {
                        i += 1;
                    }
                    let t = &input[start..i];
                    if t == "-" {
                        return Err("bare '-' is not a number".into());
                    }
                    push_tok!(Tok::Num(t.to_string()));
                }
            }
            b'0'..=b'9' => {
                // 正数 (小数点; 科计数不含 e, v1 够用)
                let start = i;
                i += 1;
                while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.') {
                    i += 1;
                }
                push_tok!(Tok::Num(input[start..i].to_string()));
            }
            _ if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] == b'.')
                {
                    i += 1;
                }
                push_tok!(Tok::Ident(input[start..i].to_string()));
            }
            // ⭐ F66: 反引号标识符 `name` (MySQL 引用; SQLAlchemy SHOW ... FROM `db`)
            b'`' => {
                // ⭐ F76: 支持 `db`.`tbl` / `db`.tbl 点分限定 — 拼成单 Ident "db.tbl"
                let mut name = String::new();
                loop {
                    if b.get(i) == Some(&b'`') {
                        i += 1;
                        let start = i;
                        while i < b.len() && b[i] != b'`' {
                            i += 1;
                        }
                        if i >= b.len() {
                            return Err("unterminated `identifier`".into());
                        }
                        name.push_str(&input[start..i]);
                        i += 1; // 跳过右反引号
                    } else {
                        // 裸段 (点后未加反引号: `db`.tbl)
                        let start = i;
                        while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                            i += 1;
                        }
                        name.push_str(&input[start..i]);
                    }
                    // 点分隔 → 继续下一段; 否则结束
                    if b.get(i) == Some(&b'.') {
                        name.push('.');
                        i += 1;
                    } else {
                        break;
                    }
                }
                push_tok!(Tok::Ident(name));
            }
            _ => return Err(format!("unexpected character '{}'", c as char)),
        }
    }
    Ok(toks)
}
