//! The Postgres migrations (`postgres/migrations/*.sql`) read as text, so
//! tests can check the schema without a live database. Text-level, for the
//! DDL shapes the schema uses; not a SQL parser. A shape that would change
//! columns outside `CREATE TABLE` panics instead of being missed.

use std::collections::{BTreeMap, BTreeSet};

/// Each migration as `(file name, text)`, in apply order.
pub fn migrations() -> Vec<(String, String)> {
    let dir = intentd_test_support::source_lint::package_dir().join("postgres/migrations");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .expect("read postgres/migrations")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "sql"))
        .collect();
    files.sort();
    files
        .into_iter()
        .map(|p| {
            let name = p.file_name().unwrap().to_string_lossy().into_owned();
            (name, std::fs::read_to_string(&p).expect("read migration"))
        })
        .collect()
}

/// Strip `--` comments so prose never satisfies or trips a rule.
pub fn without_comments(sql: &str) -> String {
    sql.lines()
        .map(|l| l.split("--").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Text from `open` (an index of `(`) to its matching `)`, exclusive.
#[track_caller]
pub fn paren_body(s: &str, open: usize) -> &str {
    let mut depth = 0usize;
    for (i, c) in s[open..].char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return &s[open + 1..open + i];
                }
            }
            _ => {}
        }
    }
    panic!("unbalanced parentheses after byte {open}");
}

/// `s` split on the commas outside parentheses and string literals.
fn top_level_items(s: &str) -> Vec<&str> {
    let (mut items, mut depth, mut start, mut quoted) = (Vec::new(), 0usize, 0, false);
    for (i, c) in s.char_indices() {
        match c {
            '\'' => quoted = !quoted,
            _ if quoted => {}
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                items.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    items.push(&s[start..]);
    items
}

/// Table elements that are constraints, not columns.
const CONSTRAINT_WORDS: &[&str] = &[
    "CONSTRAINT",
    "PRIMARY",
    "UNIQUE",
    "CHECK",
    "FOREIGN",
    "EXCLUDE",
];

/// `ALTER TABLE` actions that leave the column set alone.
const COLUMN_NEUTRAL_ALTERS: &[&str] = &[
    "ADD CONSTRAINT ",
    "DROP CONSTRAINT ",
    "ENABLE ",
    "DISABLE ",
    "FORCE ",
    "NO FORCE ",
];

/// A stored generated column (`GENERATED ALWAYS AS (expr) STORED`), which
/// `information_schema` reports as generated. Identity columns are not.
fn is_generated(column: &str) -> bool {
    const MARK: &str = "GENERATED ALWAYS AS";
    let upper = column.to_uppercase();
    upper
        .find(MARK)
        .is_some_and(|i| upper[i + MARK.len()..].trim_start().starts_with('('))
}

/// Every table of the migrations with its stored (non-generated) columns,
/// as the migrated database's `information_schema.columns` lists them.
#[track_caller]
pub fn table_columns() -> BTreeMap<String, BTreeSet<String>> {
    let mut tables = BTreeMap::new();
    for (file, text) in migrations() {
        let sql = without_comments(&text);
        let upper = sql.to_uppercase();
        for (at, _) in upper.match_indices("ALTER TABLE ") {
            let stmt = &upper[at..at + upper[at..].find(';').unwrap_or(upper.len() - at)];
            let target = stmt["ALTER TABLE ".len()..].trim_start();
            let target = target
                .strip_prefix("IF EXISTS ")
                .unwrap_or(target)
                .trim_start();
            let target = target.strip_prefix("ONLY ").unwrap_or(target).trim_start();
            let actions = target
                .split_once(char::is_whitespace)
                .map_or("", |(_, a)| a);
            for action in top_level_items(actions) {
                let action = action.trim_start();
                assert!(
                    COLUMN_NEUTRAL_ALTERS.iter().any(|p| action.starts_with(p)),
                    "{file}: `{}` may change columns, which table_columns() does not \
                     model; write the column into its CREATE TABLE or teach \
                     tests/support/postgres_schema.rs the shape",
                    stmt.lines().next().unwrap_or("")
                );
            }
        }
        let mut from = 0;
        while let Some(pos) = upper[from..].find("CREATE TABLE ") {
            let start = from + pos;
            let open = start + sql[start..].find('(').expect("table body");
            let name = sql[start..open]
                .split_whitespace()
                .last()
                .and_then(|n| n.rsplit('.').next())
                .expect("table name")
                .trim_matches('"')
                .to_owned();
            let body = paren_body(&sql, open);
            let mut columns = BTreeSet::new();
            for item in top_level_items(body) {
                let Some(first) = item.split_whitespace().next() else {
                    continue;
                };
                if CONSTRAINT_WORDS.contains(&first.to_uppercase().as_str()) || is_generated(item) {
                    continue;
                }
                let column = first.trim_matches('"').to_owned();
                assert!(
                    columns.insert(column.clone()),
                    "{file}: table {name} lists column {column} twice"
                );
            }
            assert!(
                tables.insert(name.clone(), columns).is_none(),
                "{file}: table {name} is created twice"
            );
            from = open + body.len();
        }
    }
    tables
}
