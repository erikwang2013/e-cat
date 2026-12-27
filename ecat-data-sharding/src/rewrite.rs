// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 保守的、词法感知的 SQL 表名改写器：客户端模式下把逻辑表名替换为
//! `ShardEndpoint::physical_table`。
//!
//! **不是完整的 SQL 解析器。** 它按词法跳过字符串字面量与注释，扫描标识符
//! token（未加引号或 `` ` `` / `"` / `[]` 引用），把与逻辑表名相等的标识符
//! 替换为物理表名。因此与逻辑表同名的列、别名或函数名也会被一并改写；
//! 只有调用方保证 SQL 中该标识符只表示目标表时才等价于改写表引用。
//!
//! 规则：
//! - 匹配区分大小写（与目录中的表名逐字节相等）；
//! - 物理表名必须通过 [`is_valid_physical_table`]（目录校验时已保证），
//!   替换结果以未加引号的原始形式写回；
//! - 物理表名为 `schema.table` 时，若匹配的标识符前有 `qualifier.` 链
//!   （如 `db.orders`、`db.orders.id`），整条前置限定链被替换为物理表名
//!   （`orders.id` 保留 `.id`）；物理表名不带 schema 时保留原有 `schema.` 前缀；
//! - 跳过单引号字符串（`''` 与反斜杠转义）、`--` 行注释、可嵌套的 `/* */`
//!   块注释、PostgreSQL `$tag$...$tag$` 美元引用字符串；`#` 注释与 MySQL
//!   非 ANSI 模式下的双引号字符串不识别（`"` 一律按引用标识符处理）；
//! - 未闭合的引号/注释返回 [`RewriteError`]（fail closed），绝不猜测；
//! - 逻辑表名与物理表名相同（或未设置覆盖）时直接返回原文，不做词法检查。

#[cfg(test)]
mod tests;

/// 物理表名验证失败/词法错误；错误文案带字节偏移便于定位。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum RewriteError {
    #[error("unterminated string literal at byte {0}")]
    UnterminatedString(usize),
    #[error("unterminated quoted identifier at byte {0}")]
    UnterminatedIdentifier(usize),
    #[error("unterminated block comment at byte {0}")]
    UnterminatedComment(usize),
    #[error("unterminated dollar-quoted string at byte {0}")]
    UnterminatedDollarQuote(usize),
}

/// 物理表名必须是可安全嵌入 SQL 的未加引号标识符：`table` 或 `schema.table`，
/// 每段只允许 ASCII 字母/数字/下划线且首字符不能是数字。
pub(crate) fn is_valid_physical_table(name: &str) -> bool {
    let mut parts = name.split('.');
    let Some(first) = parts.next() else {
        return false;
    };
    let Some(second) = parts.next() else {
        return is_valid_identifier_part(first);
    };
    parts.next().is_none() && is_valid_identifier_part(first) && is_valid_identifier_part(second)
}

fn is_valid_identifier_part(part: &str) -> bool {
    let mut bytes = part.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// 把 `sql` 中等于 `logical` 的标识符 token 改写为 `physical`。
pub(crate) fn rewrite_table(
    sql: &str,
    logical: &str,
    physical: &str,
) -> Result<String, RewriteError> {
    if logical == physical {
        return Ok(sql.to_owned());
    }
    let tokens = tokenize(sql)?;
    let qualified_physical = physical.contains('.');
    let parts: Vec<&str> = logical.split('.').collect();
    let two_part = parts.len() == 2;

    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0;
    let mut i = 0;
    while i < tokens.len() {
        let (start_idx, end_idx) = if two_part {
            match match_two_part(&tokens, i, parts[0], parts[1]) {
                Some(end_idx) => {
                    let start_idx = if qualified_physical {
                        extend_qualifier(&tokens, i, cursor)
                    } else {
                        i
                    };
                    (start_idx, end_idx)
                }
                None => {
                    i += 1;
                    continue;
                }
            }
        } else {
            // 单段逻辑表名（或无法拆分的名字）：按完整逻辑名匹配单个 token。
            let matched = matches!(&tokens[i].kind, Kind::Ident(value) if value == logical);
            if !matched {
                i += 1;
                continue;
            }
            let start_idx = if qualified_physical {
                extend_qualifier(&tokens, i, cursor)
            } else {
                i
            };
            (start_idx, i)
        };

        out.push_str(&sql[cursor..tokens[start_idx].start]);
        out.push_str(physical);
        cursor = tokens[end_idx].end;
        i = end_idx + 1;
    }
    out.push_str(&sql[cursor..]);
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    Ident(String),
    Dot,
    Space,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Token {
    kind: Kind,
    start: usize,
    end: usize,
}

fn tokenize(sql: &str) -> Result<Vec<Token>, RewriteError> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let start = i;
        let byte = bytes[i];
        match byte {
            b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => {
                while i < bytes.len()
                    && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
                {
                    i += 1;
                }
                tokens.push(Token {
                    kind: Kind::Space,
                    start,
                    end: i,
                });
            }
            b'\'' => {
                i = scan_single_quoted(bytes, i)?;
                tokens.push(Token {
                    kind: Kind::Other,
                    start,
                    end: i,
                });
            }
            b'"' => {
                let (value, end) = scan_delimited_ident(bytes, i, b'"')?;
                tokens.push(Token {
                    kind: Kind::Ident(value),
                    start,
                    end,
                });
                i = end;
            }
            b'`' => {
                let (value, end) = scan_delimited_ident(bytes, i, b'`')?;
                tokens.push(Token {
                    kind: Kind::Ident(value),
                    start,
                    end,
                });
                i = end;
            }
            b'[' => {
                let (value, end) = scan_delimited_ident(bytes, i, b']')?;
                tokens.push(Token {
                    kind: Kind::Ident(value),
                    start,
                    end,
                });
                i = end;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                tokens.push(Token {
                    kind: Kind::Other,
                    start,
                    end: i,
                });
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = scan_block_comment(bytes, i)?;
                tokens.push(Token {
                    kind: Kind::Other,
                    start,
                    end: i,
                });
            }
            b'.' => {
                i += 1;
                tokens.push(Token {
                    kind: Kind::Dot,
                    start,
                    end: i,
                });
            }
            _ if is_word_byte(byte) => {
                if byte == b'$' {
                    if let Some(delim_len) = dollar_quote_delimiter(bytes, i) {
                        let delimiter = &bytes[start..start + delim_len];
                        let mut j = start + delim_len;
                        let mut end = None;
                        while j + delim_len <= bytes.len() {
                            if &bytes[j..j + delim_len] == delimiter {
                                end = Some(j + delim_len);
                                break;
                            }
                            j += 1;
                        }
                        let end = end.ok_or(RewriteError::UnterminatedDollarQuote(start))?;
                        tokens.push(Token {
                            kind: Kind::Other,
                            start,
                            end,
                        });
                        i = end;
                        continue;
                    }
                }
                while i < bytes.len() && is_word_byte(bytes[i]) {
                    i += 1;
                }
                let kind = if byte.is_ascii_digit() {
                    Kind::Other
                } else {
                    Kind::Ident(sql[start..i].to_owned())
                };
                tokens.push(Token {
                    kind,
                    start,
                    end: i,
                });
            }
            _ => {
                i += 1;
                tokens.push(Token {
                    kind: Kind::Other,
                    start,
                    end: i,
                });
            }
        }
    }
    Ok(tokens)
}

fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$' || byte >= 0x80
}

fn scan_single_quoted(bytes: &[u8], start: usize) -> Result<usize, RewriteError> {
    let mut i = start + 1;
    while i < bytes.len() {
        match bytes[i] {
            // MySQL 风格反斜杠转义；Postgres 标准字符串尾部反斜杠会被视为未闭合（fail closed）。
            b'\\' => i += 2,
            b'\'' if bytes.get(i + 1) == Some(&b'\'') => i += 2,
            b'\'' => return Ok(i + 1),
            _ => i += 1,
        }
    }
    Err(RewriteError::UnterminatedString(start))
}

fn scan_delimited_ident(
    bytes: &[u8],
    start: usize,
    close: u8,
) -> Result<(String, usize), RewriteError> {
    let mut i = start + 1;
    let mut content = Vec::new();
    while i < bytes.len() {
        if bytes[i] == close {
            if bytes.get(i + 1) == Some(&close) {
                content.push(close);
                i += 2;
            } else {
                let value = String::from_utf8_lossy(&content).into_owned();
                return Ok((value, i + 1));
            }
        } else {
            content.push(bytes[i]);
            i += 1;
        }
    }
    Err(RewriteError::UnterminatedIdentifier(start))
}

fn scan_block_comment(bytes: &[u8], start: usize) -> Result<usize, RewriteError> {
    let mut i = start + 2;
    let mut depth = 1usize;
    while i + 1 < bytes.len() {
        if bytes[i] == b'/' && bytes[i + 1] == b'*' {
            depth += 1;
            i += 2;
        } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
            depth -= 1;
            i += 2;
            if depth == 0 {
                return Ok(i);
            }
        } else {
            i += 1;
        }
    }
    Err(RewriteError::UnterminatedComment(start))
}

/// `$tag$` 或 `$$` 定界符的字节长度；`$1` 这类位置参数返回 `None`。
fn dollar_quote_delimiter(bytes: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    let first = *bytes.get(i)?;
    if first == b'$' {
        return Some(2);
    }
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return None;
    }
    i += 1;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    (*bytes.get(i)? == b'$').then_some(i - start + 1)
}

fn skip_space(tokens: &[Token], mut idx: usize) -> usize {
    while idx < tokens.len() && matches!(tokens[idx].kind, Kind::Space) {
        idx += 1;
    }
    idx
}

fn prev_non_space(tokens: &[Token], mut idx: usize) -> Option<usize> {
    while idx > 0 {
        idx -= 1;
        if !matches!(tokens[idx].kind, Kind::Space) {
            return Some(idx);
        }
    }
    None
}

fn next_non_space(tokens: &[Token], idx: usize) -> Option<usize> {
    let idx = skip_space(tokens, idx);
    (idx < tokens.len()).then_some(idx)
}

/// `ident . ident`（允许点两侧空白）中第二个标识符等于 `second` 时返回其下标。
fn match_two_part(tokens: &[Token], i: usize, first: &str, second: &str) -> Option<usize> {
    match &tokens.get(i)?.kind {
        Kind::Ident(value) if value == first => {}
        _ => return None,
    }
    let dot_idx = next_non_space(tokens, i + 1)?;
    if !matches!(tokens[dot_idx].kind, Kind::Dot) {
        return None;
    }
    let second_idx = next_non_space(tokens, dot_idx + 1)?;
    match &tokens[second_idx].kind {
        Kind::Ident(value) if value == second => Some(second_idx),
        _ => None,
    }
}

/// 物理表名带 schema 时，把 `matched` 前面已经输出边界之外的 `ident .` 限定链一并纳入替换。
fn extend_qualifier(tokens: &[Token], matched: usize, min_start: usize) -> usize {
    let mut start = matched;
    loop {
        let Some(dot_idx) = prev_non_space(tokens, start) else {
            break;
        };
        if !matches!(tokens[dot_idx].kind, Kind::Dot) {
            break;
        }
        let Some(ident_idx) = prev_non_space(tokens, dot_idx) else {
            break;
        };
        if !matches!(tokens[ident_idx].kind, Kind::Ident(_)) || tokens[ident_idx].start < min_start
        {
            break;
        }
        start = ident_idx;
    }
    start
}
