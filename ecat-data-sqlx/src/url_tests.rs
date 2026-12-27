// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! URL userinfo 注入与 RFC3986 百分号编码测试。
//! 拆出 `tests.rs` 是为了守住「每个源文件 < 500 行」的硬规则。

use super::*;

#[test]
fn percent_encode_special_chars() {
    assert_eq!(percent_encode("user:pass"), "user%3Apass");
    assert_eq!(percent_encode("a/b@c"), "a%2Fb%40c");
    assert_eq!(percent_encode("a#b?c&d=e"), "a%23b%3Fc%26d%3De");
    assert_eq!(percent_encode("100%"), "100%25");
    assert_eq!(percent_encode("a+b"), "a%2Bb");
    assert_eq!(percent_encode("hello world"), "hello%20world");
}

#[test]
fn percent_encode_no_special_chars() {
    assert_eq!(percent_encode("simple"), "simple");
    assert_eq!(percent_encode("user123"), "user123");
    assert_eq!(percent_encode("a-b.c_d~e"), "a-b.c_d~e");
    assert_eq!(percent_encode(""), "");
}

#[test]
fn percent_encode_escapes_reserved_and_utf8_bytes() {
    // 旧实现只转义 10 个字符，且按 char 截断非 ASCII。
    assert_eq!(percent_encode("a!*'()"), "a%21%2A%27%28%29");
    assert_eq!(percent_encode("é"), "%C3%A9");
    assert_eq!(percent_encode("密"), "%E5%AF%86");
}

#[test]
fn with_auth_in_url_only_checks_authority_for_existing_at_sign() {
    assert_eq!(
        with_auth_in_url("postgres://host:5432/db", "u", "p"),
        "postgres://u:p@host:5432/db"
    );
    // query 里的 '@' 不该阻止注入
    assert_eq!(
        with_auth_in_url("postgres://host/db?application_name=a@b", "u", "p"),
        "postgres://u:p@host/db?application_name=a@b"
    );
    // path 里的 '@' 同理
    assert_eq!(
        with_auth_in_url("postgres://host/db@x?sslmode=require", "u", "p"),
        "postgres://u:p@host/db@x?sslmode=require"
    );
    // authority 已有 userinfo 则原样保留
    assert_eq!(
        with_auth_in_url("postgres://old:secret@host/db?x=a@b", "u", "p"),
        "postgres://old:secret@host/db?x=a@b"
    );
    // 非 URL scheme（sqlite:path）不注入
    assert_eq!(
        with_auth_in_url("sqlite:test.db?x=a@b", "u", "p"),
        "sqlite:test.db?x=a@b"
    );
    assert_eq!(
        with_auth_in_url("postgres://host/db", "u:p@x", "a/b c"),
        "postgres://u%3Ap%40x:a%2Fb%20c@host/db"
    );
}
