// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 表名改写器测试：引号/注释/字符串跳过、限定名、别名、词边界、fail closed。
use super::{RewriteError, is_valid_physical_table, rewrite_table};

fn rewrite(sql: &str, physical: &str) -> String {
    rewrite_table(sql, "orders", physical).unwrap()
}

#[test]
fn equal_names_are_a_noop_without_lexing() {
    // 未设置覆盖时保留原样，哪怕 SQL 含未闭合引号也不报错。
    let sql = "SELECT 'unterminated FROM orders";
    assert_eq!(rewrite_table(sql, "orders", "orders").unwrap(), sql);
}

#[test]
fn unquoted_tokens_match_whole_words_only_and_case_sensitively() {
    assert_eq!(
        rewrite("SELECT * FROM orders WHERE id = 1", "orders_0"),
        "SELECT * FROM orders_0 WHERE id = 1"
    );
    // 词边界：orders_0 / my_orders / Orders 都不是 orders。
    let untouched = "SELECT orders_0, my_orders, Orders FROM orders_1";
    assert_eq!(rewrite(untouched, "orders_0"), untouched);
    // 同名的列/别名 token 也会被改写（文档化的非解析器限制）。
    assert_eq!(
        rewrite("SELECT orders FROM orders", "orders_0"),
        "SELECT orders_0 FROM orders_0"
    );
}

#[test]
fn quoted_identifiers_are_rewritten_to_raw_physical_name() {
    for sql in [
        "SELECT * FROM \"orders\"",
        "SELECT * FROM `orders`",
        "SELECT * FROM [orders]",
    ] {
        assert_eq!(rewrite(sql, "orders_0"), "SELECT * FROM orders_0", "{sql}");
    }
    // 转义引号：内容不等于 orders，不匹配。
    assert_eq!(
        rewrite("SELECT \"or\"\"ders\"", "orders_0"),
        "SELECT \"or\"\"ders\""
    );
    assert_eq!(
        rewrite("SELECT `or``ders`", "orders_0"),
        "SELECT `or``ders`"
    );
}

#[test]
fn string_literals_and_comments_are_skipped() {
    let sql = concat!(
        "SELECT 'orders', 'it''s orders', 'it\\'s orders' FROM orders ",
        "-- orders\n",
        "/* orders /* nested orders */ still orders */ WHERE note = \"orders\""
    );
    assert_eq!(
        rewrite(sql, "orders_0"),
        concat!(
            "SELECT 'orders', 'it''s orders', 'it\\'s orders' FROM orders_0 ",
            "-- orders\n",
            "/* orders /* nested orders */ still orders */ WHERE note = orders_0"
        )
    );
    assert_eq!(
        rewrite(
            "SELECT $$orders$$, $tag$orders$tag$ FROM orders",
            "orders_0"
        ),
        "SELECT $$orders$$, $tag$orders$tag$ FROM orders_0"
    );
}

#[test]
fn qualified_references_respect_physical_schema() {
    // 物理名不带 schema：保留原有 schema 限定。
    assert_eq!(
        rewrite(
            "SELECT * FROM db.orders JOIN `db`.`orders` ON 1=1",
            "orders_0"
        ),
        "SELECT * FROM db.orders_0 JOIN `db`.orders_0 ON 1=1"
    );
    // 物理名带 schema：替换整条限定链，保留其后的 .id / .*。
    assert_eq!(
        rewrite(
            "SELECT orders.id FROM db . orders WHERE orders.* IS NULL",
            "s2.orders_1"
        ),
        "SELECT s2.orders_1.id FROM s2.orders_1 WHERE s2.orders_1.* IS NULL"
    );
}

#[test]
fn aliases_are_preserved() {
    assert_eq!(
        rewrite("SELECT u.id FROM orders u WHERE u.id = ?", "orders_0"),
        "SELECT u.id FROM orders_0 u WHERE u.id = ?"
    );
}

#[test]
fn two_part_logical_name_matches_qualified_reference() {
    assert_eq!(
        rewrite_table("SELECT * FROM shop.orders", "shop.orders", "orders_0").unwrap(),
        "SELECT * FROM orders_0"
    );
    assert_eq!(
        rewrite_table("SELECT * FROM db.shop.orders", "shop.orders", "s2.orders_0").unwrap(),
        "SELECT * FROM s2.orders_0"
    );
    // 裸表名不匹配两段逻辑名。
    assert_eq!(
        rewrite_table("SELECT * FROM orders", "shop.orders", "orders_0").unwrap(),
        "SELECT * FROM orders"
    );
}

#[test]
fn malformed_sql_fails_closed() {
    for (sql, expected) in [
        ("SELECT 'unterminated", RewriteError::UnterminatedString(7)),
        (
            "SELECT \"unterminated",
            RewriteError::UnterminatedIdentifier(7),
        ),
        (
            "SELECT `unterminated",
            RewriteError::UnterminatedIdentifier(7),
        ),
        (
            "SELECT [unterminated",
            RewriteError::UnterminatedIdentifier(7),
        ),
        (
            "SELECT /* unterminated",
            RewriteError::UnterminatedComment(7),
        ),
        (
            "SELECT /* /* nested */ unterminated",
            RewriteError::UnterminatedComment(7),
        ),
        (
            "SELECT $tag$unterminated",
            RewriteError::UnterminatedDollarQuote(7),
        ),
    ] {
        assert_eq!(
            rewrite_table(sql, "orders", "orders_0"),
            Err(expected),
            "{sql}"
        );
    }
}

#[test]
fn physical_table_validation_accepts_only_safe_identifiers() {
    for valid in ["orders_0", "shop.orders_0", "_t1", "a1_b2"] {
        assert!(is_valid_physical_table(valid), "{valid}");
    }
    for invalid in [
        "",
        "1orders",
        "orders;drop",
        "orders x",
        "`orders`",
        "\"orders\"",
        "a.b.c",
        ".orders",
        "orders.",
        "a..b",
        "orders-0",
        "schéma.orders",
    ] {
        assert!(!is_valid_physical_table(invalid), "{invalid}");
    }
}
