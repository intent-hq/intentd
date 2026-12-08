//! Shared scaffolding for the source-scanning lints (`crates/*/tests/*_lint.rs`).
//!
//! Every source lint needs the same pre-processing before its own rule can
//! run over a Rust file: blank the comments and string literals so a quoted
//! example never counts, blank every `#[cfg(test)]` item so test fixtures are
//! skipped, cut the remaining text into statements, look up the opt-out
//! marker on the line above a hit, and walk the workspace's crates. Before
//! this module each lint carried its own copy of that scaffolding, and fixes
//! landed in one copy at a time. Two intent-hq/intentd#2073 review findings
//! are encoded here so no copy can lack them again:
//!
//! - **`102c347a` — operand-block line accounting.** [`split_statements`]
//!   chains a block used as an operand (its `}` followed by `.`, `?`, or
//!   `else`) with the text around it. The chained statement keeps one
//!   newline per source line the block body spanned, so the lines a lint
//!   reports for the text after the block — and the line it checks for the
//!   opt-out marker — stay aligned with the source.
//! - **`f2c685af` — `cfg(test)` bracket nesting.** [`cfg_test_item_ranges`]
//!   counts `(…)` and `[…]` as well as `{…}` when it looks for the end of a
//!   `;`-terminated item, so a `;` inside an array type (`[u8; 1]`) or a
//!   parameter list never ends the item early and leaves its body scanned as
//!   production code.
//!
//! Where a `#[cfg(test)]` item ends: one introduced by `const` / `static` /
//! `type` / `use` (any `const` other than `const fn`), a statement-level
//! `let` (including `let … else { … };`, but not the `let` of an `if let` /
//! `while let`), or a `mod name;` declaration ends at the first `;` at depth
//! 0, so an initializer with its own blocks is skipped whole; one introduced
//! by `fn` / `mod` / `impl` /
//! `struct` / `enum` / `union` / `trait` / `macro_rules` ends at the `}`
//! closing its body, or at a `;` at depth 0 seen first (`struct X;`, a trait
//! method signature). Anything else falls back to the first balanced `}` or
//! `;`. The attribute is matched as the token sequence `# [ cfg ( test ) ]`
//! with any whitespace between tokens, on already-blanked text — so
//! `#[cfg( test )]` and `#[cfg(/* c */ test)]` are recognized, while
//! `#[cfg(not(test))]` and `#[cfg(all(test, …))]` are ordinary code.
//!
//! The opt-out marker is `// <tag>: allow — <reason>`: it counts only as a
//! standalone `//` line comment (nothing but whitespace before it, not inside
//! a `/* … */` block comment or a string literal, not trailing code), the
//! token must be exactly `<tag>: allow` (a longer word such as `allowance` is
//! malformed), and it must be followed by whitespace, an em dash or hyphen,
//! and a nonempty reason. Each lint supplies its own tag to
//! [`markers_by_line`] and decides which line(s) it consults.
//!
//! Rules that look at tokens read them with [`tokenize`] (or
//! [`Statement::tokens`] for one statement with source lines): identifiers,
//! numbers, and punctuation with the [`MULTI_CHAR_PUNCT`] operators kept
//! whole, each with char offsets, line, and bracket depth. Before it, five
//! lints carried their own readers, and intent-hq/intentd#2822 needed nine
//! review fixes to one of them (`&&` / `||` splitting, closure `||`
//! detection, bracket matching) that the others never got.
//!
//! This module is test-only infrastructure: the crate is `publish = false`
//! and reachable only as a `[dev-dependencies]` entry, so nothing here ever
//! ships in the daemon.

// changed-tests: not a source reader: lint scaffolding; the source lints that
// call it run on every crates/ change (scripts/changed-tests.sh).

use std::fs;
use std::path::{Path, PathBuf};

const CFG_TEST_TOKENS: &[&str] = &["#", "[", "cfg", "(", "test", ")", "]"];

/// Items whose body is a brace block; they end at the `}` closing it (or at a
/// `;` at depth 0 seen first).
const BODY_ITEM_KEYWORDS: &[&str] = &[
    "fn",
    "mod",
    "impl",
    "struct",
    "enum",
    "union",
    "trait",
    "macro_rules",
];
/// Items that end at the first `;` at depth 0, whatever blocks their
/// initializer contains. A leading `let` does too; see [`item_shape`].
const SEMICOLON_ITEM_KEYWORDS: &[&str] = &["const", "static", "type", "use"];
/// Qualifiers that turn `const` into `const fn` / `const unsafe fn` / ….
const FN_QUALIFIERS: &[&str] = &["fn", "unsafe", "extern", "async"];

/// A string literal found by [`lex`], with its body as written (escape
/// sequences are not evaluated; raw strings are taken verbatim) and the
/// 1-based line it opens on. Call [`Literal::cooked`] for the value the
/// program sees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Literal {
    /// Char offset of the opening quote in the source.
    pub offset: usize,
    /// 1-based line the opening quote sits on.
    pub line: usize,
    /// The body between the delimiters, as written.
    pub text: String,
    /// A raw string (`r"…"`, `br#"…"#`, …): its body has no escapes to cook.
    pub raw: bool,
}

impl Literal {
    /// The literal's value with escape sequences evaluated (see [`cook`]); a
    /// raw string's body is returned as written.
    #[must_use]
    pub fn cooked(&self) -> String {
        if self.raw {
            self.text.clone()
        } else {
            cook(&self.text)
        }
    }
}

/// A real `//` line comment found by [`lex`] (never one nested inside a block
/// comment or a string literal).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineComment {
    /// 1-based line the comment sits on.
    pub line: usize,
    /// Only whitespace precedes the `//` on its line.
    pub standalone: bool,
    /// The comment text from `//` to the end of the line.
    pub text: String,
}

/// Source text with comments/literals blanked, plus what the lexer passed
/// over on the way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lexed {
    /// `src` with every comment, string literal, and char literal replaced
    /// by spaces; newlines and char offsets are preserved.
    pub blanked: String,
    /// Every string literal, in source order.
    pub literals: Vec<Literal>,
    /// Every `//` line comment, in source order.
    pub line_comments: Vec<LineComment>,
}

/// Opt-out marker state of one source line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Marker {
    /// No standalone line comment starting with the marker prefix.
    Absent,
    /// `// <tag>: allow — <reason>` with a nonempty reason.
    WithReason,
    /// Starts like the marker but is not well-formed: a longer token, no
    /// dash, or an empty reason.
    Malformed,
}

/// One statement of blanked source, as [`split_statements`] cuts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
    /// 1-based line of the statement's first non-whitespace character.
    pub line: usize,
    /// The statement text; newlines inside it map to source lines.
    pub text: String,
}

/// One `#[cfg(test)]` attribute together with the whole item that follows
/// it, as [`cfg_test_items`] finds them on blanked text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CfgTestItem {
    /// Char range `[start, end)` from the `#` to just past the item's end.
    pub start: usize,
    /// Char index just past the `}` or `;` ending the item.
    pub end: usize,
    /// `Some(name)` for a `mod name;` declaration: an out-of-line module
    /// whose file is test code too.
    pub out_of_line_mod: Option<String>,
}

/// Marker state of one line comment's text for the opt-out tag `tag` (the
/// bare tag, e.g. `running-turn`, whose marker is `// running-turn: allow`):
/// `Absent` unless it starts with the marker prefix; `WithReason` only when
/// the token is exactly the marker (not a longer word such as `allowance`)
/// followed by whitespace, a dash, and a nonempty reason; anything else that
/// starts like the marker is `Malformed`.
#[must_use]
pub fn classify_marker(comment: &str, tag: &str) -> Marker {
    let Some(rest) = comment
        .strip_prefix("// ")
        .and_then(|c| c.strip_prefix(tag))
        .and_then(|c| c.strip_prefix(": allow"))
    else {
        return Marker::Absent;
    };
    if rest
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Marker::Malformed;
    }
    let after_space = rest.trim_start();
    if after_space.len() == rest.len() && !rest.is_empty() {
        return Marker::Malformed;
    }
    let Some(reason) = after_space
        .strip_prefix('—')
        .or_else(|| after_space.strip_prefix('-'))
    else {
        return Marker::Malformed;
    };
    if reason.trim().is_empty() {
        Marker::Malformed
    } else {
        Marker::WithReason
    }
}

/// Opt-out marker state per line for the tag `tag`; index 0 is a placeholder
/// so the vector is addressed by 1-based line number. Only a standalone `//`
/// line comment can carry the marker.
#[must_use]
pub fn markers_by_line(src: &str, line_comments: &[LineComment], tag: &str) -> Vec<Marker> {
    let mut out = vec![Marker::Absent; src.lines().count() + 1];
    for comment in line_comments.iter().filter(|c| c.standalone) {
        if let Some(slot) = out.get_mut(comment.line) {
            *slot = classify_marker(&comment.text, tag);
        }
    }
    out
}

/// Pushes `c` onto `out` blanked: a newline stays a newline, anything else
/// becomes a space, so line and char offsets survive blanking.
pub fn push_blank(out: &mut String, c: char) {
    out.push(if c == '\n' { '\n' } else { ' ' });
}

/// Evaluates the escape sequences of a non-raw string literal's body so a
/// rule over literal text sees the value the program sees (`"task\u{3a}bogus"`
/// is `task:bogus` at runtime). Unknown or malformed escapes are kept as
/// written; rustc rejects those files anyway.
#[must_use]
pub fn cook(body: &str) -> String {
    let chars: Vec<char> = body.chars().collect();
    let mut out = String::with_capacity(body.len());
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        if c != '\\' {
            out.push(c);
            continue;
        }
        let Some(&e) = chars.get(i) else {
            out.push(c);
            break;
        };
        i += 1;
        match e {
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            '0' => out.push('\0'),
            '\\' | '"' | '\'' => out.push(e),
            '\n' => {
                while i < chars.len() && chars[i].is_whitespace() {
                    i += 1;
                }
            }
            'x' => {
                let hex: String = chars[i..chars.len().min(i + 2)].iter().collect();
                let byte = u8::from_str_radix(&hex, 16).ok().filter(|_| hex.len() == 2);
                if let Some(b) = byte {
                    out.push(b as char);
                    i += 2;
                } else {
                    out.push('\\');
                    out.push('x');
                }
            }
            'u' if chars.get(i) == Some(&'{') => {
                let close = chars[i..].iter().position(|&c| c == '}');
                let cooked = close.and_then(|len| {
                    let hex: String = chars[i + 1..i + len]
                        .iter()
                        .filter(|&&c| c != '_')
                        .collect();
                    u32::from_str_radix(&hex, 16)
                        .ok()
                        .and_then(char::from_u32)
                        .map(|ch| (ch, len))
                });
                if let Some((ch, len)) = cooked {
                    out.push(ch);
                    i += len + 1;
                } else {
                    out.push('\\');
                    out.push('u');
                }
            }
            _ => {
                out.push('\\');
                out.push(e);
            }
        }
    }
    out
}

/// `Some(hashes)` when a raw string literal (`r"`, `r#"`, `br"`, `cr#"`, …)
/// starts at `i`; `None` otherwise. Cooked `b"…"` / `c"…"` strings need no
/// special case: their prefix letter is left as an inert identifier and the
/// `"` branch of [`lex`] consumes the body.
#[must_use]
pub fn raw_string_hashes(chars: &[char], i: usize) -> Option<usize> {
    let preceded_by_ident = i > 0 && (chars[i - 1].is_ascii_alphanumeric() || chars[i - 1] == '_');
    if preceded_by_ident {
        return None;
    }
    let mut j = i;
    if matches!(chars.get(j), Some('b' | 'c')) {
        j += 1;
    }
    if chars.get(j) != Some(&'r') {
        return None;
    }
    j += 1;
    let mut hashes = 0;
    while chars.get(j) == Some(&'#') {
        hashes += 1;
        j += 1;
    }
    (chars.get(j) == Some(&'"')).then_some(hashes)
}

/// Lexes `src` once: every comment, string literal, and char literal is
/// blanked (newlines preserved) in `blanked` so neither their contents nor
/// their delimiters take part in statement splitting or token matching;
/// every string literal's body is collected with its line; and every `//`
/// line comment is reported (only those may carry the opt-out marker).
#[must_use]
pub fn lex(src: &str) -> Lexed {
    let chars: Vec<char> = src.chars().collect();
    let mut out = String::with_capacity(src.len());
    let mut literals = Vec::new();
    let mut line_comments = Vec::new();
    let mut line = 1usize;
    let mut line_start = 0usize;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        let next = chars.get(i + 1).copied();
        if c == '\n' {
            out.push('\n');
            line += 1;
            line_start = i + 1;
            i += 1;
        } else if c == '/' && next == Some('/') {
            let start = i;
            while i < chars.len() && chars[i] != '\n' {
                out.push(' ');
                i += 1;
            }
            line_comments.push(LineComment {
                line,
                standalone: chars[line_start..start].iter().all(|c| c.is_whitespace()),
                text: chars[start..i].iter().collect(),
            });
        } else if c == '/' && next == Some('*') {
            let mut depth = 0usize;
            while i < chars.len() {
                if chars[i] == '/' && chars.get(i + 1) == Some(&'*') {
                    depth += 1;
                    out.push_str("  ");
                    i += 2;
                } else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
                    depth -= 1;
                    out.push_str("  ");
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    if chars[i] == '\n' {
                        line += 1;
                        line_start = i + 1;
                    }
                    push_blank(&mut out, chars[i]);
                    i += 1;
                }
            }
        } else if let Some(hashes) = raw_string_hashes(&chars, i) {
            while chars[i] != '"' {
                out.push(' ');
                i += 1;
            }
            let offset = i;
            let open_line = line;
            out.push(' ');
            i += 1;
            let body_start = i;
            let mut body_end = i;
            while i < chars.len() {
                let closing =
                    chars[i] == '"' && (1..=hashes).all(|k| chars.get(i + k) == Some(&'#'));
                if chars[i] == '\n' {
                    line += 1;
                    line_start = i + 1;
                }
                push_blank(&mut out, chars[i]);
                i += 1;
                if closing {
                    body_end = i - 1;
                    out.push_str(&" ".repeat(hashes));
                    i += hashes;
                    break;
                }
            }
            literals.push(Literal {
                offset,
                line: open_line,
                text: chars[body_start..body_end].iter().collect(),
                raw: true,
            });
        } else if c == '"' {
            let offset = i;
            let open_line = line;
            out.push(' ');
            i += 1;
            let body_start = i;
            let mut body_end = i;
            while i < chars.len() {
                let d = chars[i];
                if d == '\n' {
                    line += 1;
                    line_start = i + 1;
                }
                push_blank(&mut out, d);
                i += 1;
                if d == '\\' {
                    if let Some(&escaped) = chars.get(i) {
                        if escaped == '\n' {
                            line += 1;
                            line_start = i + 1;
                        }
                        push_blank(&mut out, escaped);
                        i += 1;
                    }
                } else if d == '"' {
                    body_end = i - 1;
                    break;
                }
            }
            literals.push(Literal {
                offset,
                line: open_line,
                text: chars[body_start..body_end].iter().collect(),
                raw: false,
            });
        } else if c == '\'' {
            // `'\…'` and `'x'` are char literals; anything else is a lifetime
            // or loop label.
            if next == Some('\\') {
                let start = i;
                i += 2;
                if chars.get(i) == Some(&'u') {
                    while i < chars.len() && chars[i] != '}' {
                        i += 1;
                    }
                }
                i += 1;
                if chars.get(i) == Some(&'\'') {
                    i += 1;
                }
                i = i.min(chars.len());
                for &d in &chars[start..i] {
                    push_blank(&mut out, d);
                }
            } else if chars.get(i + 2) == Some(&'\'') {
                out.push_str("   ");
                i += 3;
            } else {
                out.push(' ');
                i += 1;
            }
        } else {
            out.push(c);
            i += 1;
        }
    }
    Lexed {
        blanked: out,
        literals,
        line_comments,
    }
}

/// Whether the `#[cfg(test)]` token sequence starts at `i`, ignoring any
/// whitespace between tokens (a blanked `/* comment */` inside the attribute
/// leaves spaces behind, and `# [cfg(test)]` is legal Rust).
#[must_use]
pub fn starts_with_cfg_test(chars: &[char], i: usize) -> bool {
    if chars.get(i) != Some(&'#') {
        return false;
    }
    let mut j = i;
    for token in CFG_TEST_TOKENS {
        while chars.get(j).is_some_and(|c| c.is_whitespace()) {
            j += 1;
        }
        for want in token.chars() {
            if chars.get(j) != Some(&want) {
                return false;
            }
            j += 1;
        }
    }
    true
}

/// Index of the first non-whitespace char at or after `j` (`chars.len()`
/// when there is none).
#[must_use]
pub fn skip_whitespace(chars: &[char], mut j: usize) -> usize {
    while chars.get(j).is_some_and(|c| c.is_whitespace()) {
        j += 1;
    }
    j
}

/// Index just past the delimiter group (`(…)`, `[…]`, or `{…}`) opening at
/// `j`, given its `open` / `close` characters; `chars.len()` when it never
/// closes.
#[must_use]
pub fn skip_group(chars: &[char], mut j: usize, open: char, close: char) -> usize {
    let mut depth = 0usize;
    while let Some(&c) = chars.get(j) {
        j += 1;
        if c == open {
            depth += 1;
        } else if c == close {
            depth -= 1;
            if depth == 0 {
                break;
            }
        }
    }
    j
}

/// `(word, index past it)` for the ASCII identifier (`[A-Za-z0-9_]+`)
/// starting at `j`, if any.
#[must_use]
pub fn word_at(chars: &[char], j: usize) -> Option<(String, usize)> {
    let mut k = j;
    while chars
        .get(k)
        .is_some_and(|c| c.is_ascii_alphanumeric() || *c == '_')
    {
        k += 1;
    }
    (k > j).then(|| (chars[j..k].iter().collect(), k))
}

/// How the item introduced after the attribute(s) starting at `j` ends.
struct ItemShape {
    /// Ends at a `;` at depth 0 rather than at the `}` closing a body.
    ends_at_semicolon: bool,
    /// `Some(name)` for a `mod name;` declaration.
    out_of_line_mod: Option<String>,
}

/// Looks past further attributes and qualifiers (`pub(crate)`, `unsafe`, …)
/// to the item keyword; an unrecognized item is treated as body-terminated.
/// A `let` statement takes no qualifiers, so `let` ends at a `;` only as the
/// first word after the attribute(s); preceded by another word (`if let`,
/// `while let`) it introduces a body-terminated construct.
fn item_shape(chars: &[char], mut j: usize) -> ItemShape {
    let body = ItemShape {
        ends_at_semicolon: false,
        out_of_line_mod: None,
    };
    let mut seen_word = false;
    loop {
        j = skip_whitespace(chars, j);
        match chars.get(j) {
            Some('#') => {
                j += 1;
                if chars.get(j) == Some(&'!') {
                    j += 1;
                }
                j = skip_group(chars, j, '[', ']');
            }
            Some('(') => j = skip_group(chars, j, '(', ')'),
            Some(c) if c.is_ascii_alphabetic() || *c == '_' => {
                let Some((word, next)) = word_at(chars, j) else {
                    return body;
                };
                j = next;
                let leading = !std::mem::replace(&mut seen_word, true);
                if word == "let" {
                    return ItemShape {
                        ends_at_semicolon: leading,
                        out_of_line_mod: None,
                    };
                }
                if word == "mod" {
                    let after = skip_whitespace(chars, j);
                    if let Some((name, end)) = word_at(chars, after) {
                        if chars.get(skip_whitespace(chars, end)) == Some(&';') {
                            return ItemShape {
                                ends_at_semicolon: true,
                                out_of_line_mod: Some(name),
                            };
                        }
                    }
                    return body;
                }
                if BODY_ITEM_KEYWORDS.contains(&word.as_str()) {
                    return body;
                }
                if word == "const" {
                    let after = skip_whitespace(chars, j);
                    let is_fn = word_at(chars, after)
                        .is_some_and(|(w, _)| FN_QUALIFIERS.contains(&w.as_str()));
                    return ItemShape {
                        ends_at_semicolon: !is_fn,
                        out_of_line_mod: None,
                    };
                }
                if SEMICOLON_ITEM_KEYWORDS.contains(&word.as_str()) {
                    return ItemShape {
                        ends_at_semicolon: true,
                        out_of_line_mod: None,
                    };
                }
            }
            _ => return body,
        }
    }
}

/// Whether the item introduced after the attribute(s) starting at `j` ends at
/// a `;` at depth 0 rather than at the `}` closing its body (see the module
/// doc for which items do). Looks past further attributes and qualifiers
/// (`pub(crate)`, `unsafe`, …) to the item keyword; an unrecognized item is
/// treated as body-terminated.
#[must_use]
pub fn cfg_test_item_ends_at_semicolon(chars: &[char], j: usize) -> bool {
    item_shape(chars, j).ends_at_semicolon
}

/// Every `#[cfg(test)]` attribute together with the whole item that follows
/// it, in source order. Depth counts `(…)` and `[…]` as well as `{…}`, so a
/// `;` inside an array type (`[&str; 1]`) or a parameter list never ends the
/// item (intent-hq/intentd#2073, `f2c685af`). Runs on already-blanked text,
/// so the attribute cannot hide inside a string or comment.
#[must_use]
pub fn cfg_test_items(chars: &[char]) -> Vec<CfgTestItem> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        if !starts_with_cfg_test(chars, i) {
            i += 1;
            continue;
        }
        let start = i;
        let shape = item_shape(chars, i);
        let mut depth = 0usize;
        while i < chars.len() {
            let c = chars[i];
            i += 1;
            match c {
                '{' | '(' | '[' => depth += 1,
                ')' | ']' => depth = depth.saturating_sub(1),
                '}' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 && !shape.ends_at_semicolon {
                        break;
                    }
                }
                ';' if depth == 0 => break,
                _ => {}
            }
        }
        out.push(CfgTestItem {
            start,
            end: i,
            out_of_line_mod: shape.out_of_line_mod,
        });
    }
    out
}

/// Char ranges `[start, end)` of every `#[cfg(test)]` item of
/// [`cfg_test_items`].
#[must_use]
pub fn cfg_test_item_ranges(chars: &[char]) -> Vec<(usize, usize)> {
    cfg_test_items(chars)
        .into_iter()
        .map(|item| (item.start, item.end))
        .collect()
}

/// Blanks every `#[cfg(test)]` item range of `text` (newlines preserved).
#[must_use]
pub fn blank_cfg_test_items(text: &str) -> String {
    let mut chars: Vec<char> = text.chars().collect();
    for (start, end) in cfg_test_item_ranges(&chars) {
        for c in &mut chars[start..end] {
            if *c != '\n' {
                *c = ' ';
            }
        }
    }
    chars.into_iter().collect()
}

/// 1-based line of the first non-whitespace character of the statement (text
/// back to the previous `;` / `{` / `}`) containing the char at `offset` of
/// the blanked source; `offset` itself when nothing precedes it there.
#[must_use]
pub fn statement_line(chars: &[char], offset: usize) -> usize {
    let boundary = chars[..offset]
        .iter()
        .rposition(|c| matches!(c, ';' | '{' | '}'))
        .map_or(0, |b| b + 1);
    let start = skip_whitespace(chars, boundary).min(offset);
    chars[..start].iter().filter(|c| **c == '\n').count() + 1
}

/// Whether the `}` just before `j` is followed by `.`, `?`, or `else`, i.e.
/// the block is an operand and the enclosing statement continues after it.
fn block_is_operand(chars: &[char], j: usize) -> bool {
    let j = skip_whitespace(chars, j);
    match chars.get(j) {
        Some('.' | '?') => true,
        Some(_) => word_at(chars, j).is_some_and(|(w, _)| w == "else"),
        None => false,
    }
}

/// Splits blanked source at `;` / `{` / `}`; each statement records the line
/// of its first non-whitespace character. The text before a `{` is held back
/// until the matching `}`: when that `}` is followed by `.`, `?`, or `else`
/// the held text resumes as the current statement (so an operand block chains
/// with what surrounds it), otherwise it is emitted as it stood. A chained
/// statement keeps one newline per source line the block body spanned, so a
/// lint's own tokenizer still reports source lines for the text after the
/// block (intent-hq/intentd#2073, `102c347a`). Statements come back in
/// source order.
#[must_use]
pub fn split_statements(text: &str) -> Vec<Statement> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let mut line = 1usize;
    let mut current = String::new();
    let mut start_line: Option<usize> = None;
    let mut held: Vec<(usize, Option<Statement>)> = Vec::new();
    let take = |current: &mut String, start_line: &mut Option<usize>| {
        let text = std::mem::take(current);
        start_line.take().map(|line| Statement { line, text })
    };
    for (i, &c) in chars.iter().enumerate() {
        match c {
            ';' => out.extend(take(&mut current, &mut start_line)),
            '{' => held.push((line, take(&mut current, &mut start_line))),
            '}' => {
                out.extend(take(&mut current, &mut start_line));
                if let Some((open_line, Some(prefix))) = held.pop() {
                    if block_is_operand(&chars, i + 1) {
                        current = prefix.text;
                        current.push(' ');
                        current.extend(std::iter::repeat_n('\n', line - open_line));
                        start_line = Some(prefix.line);
                    } else {
                        out.push(prefix);
                    }
                }
            }
            '\n' => {
                line += 1;
                current.push(c);
            }
            _ => {
                if !c.is_whitespace() && start_line.is_none() {
                    start_line = Some(line);
                }
                current.push(c);
            }
        }
    }
    out.extend(take(&mut current, &mut start_line));
    out.extend(held.into_iter().filter_map(|(_, s)| s));
    out.sort_by_key(|s| s.line);
    out
}

/// Multi-character operators [`tokenize`] keeps whole, longest first so the
/// longest match wins (`..=` before `..`, `<<=` before `<=`). The shifts
/// `<<` / `>>` are deliberately absent: they stay two `<` / `>` tokens so the
/// closers of nested generics (`Vec<Vec<u8>>`) count one by one, as a lint
/// tracking angle depth needs; `<<=` / `>>=` are kept whole so a lone `=`
/// token is always an assignment.
pub const MULTI_CHAR_PUNCT: &[&str] = &[
    "<<=", ">>=", "...", "..=", "::", "->", "=>", "==", "!=", "<=", ">=", "&&", "||", "+=", "-=",
    "*=", "/=", "%=", "^=", "&=", "|=", "..",
];

/// What kind of text a [`Token`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenKind {
    /// An ASCII identifier or keyword: `[A-Za-z_][A-Za-z0-9_]*` (so `_`,
    /// `self`, and `fn` are identifiers too).
    Ident,
    /// A numeric literal: a digit, then `[A-Za-z0-9_]*` (`1u8`, `0xff`,
    /// `1_000`), plus one fractional part when a `.` is directly followed by
    /// a digit (`1.5`, `2.0f64`) and the number does not follow a lone `.`
    /// (a tuple index; `..` is a range, so `0.0..1.5` keeps `1.5`). `0..10` is `0`, `..`, `10`; `x.0.y` keeps `0` alone, and
    /// `t.0.1` reads as `t`, `.`, `0`, `.`, `1`.
    Number,
    /// One of [`MULTI_CHAR_PUNCT`], or any other single non-whitespace
    /// character (non-ASCII ones included).
    Punct,
}

/// One token of blanked source, as [`tokenize`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub kind: TokenKind,
    pub text: String,
    /// Char index of the token's first character in the tokenized input.
    pub start: usize,
    /// Char index just past the token.
    pub end: usize,
    /// 1-based source line the token starts on.
    pub line: usize,
    /// How many `(` / `[` / `{` enclose the token. An opener and its closer
    /// carry the depth outside them; a closer with nothing open stays at 0.
    pub depth: usize,
}

impl Token {
    /// Whether the token's text is exactly `text`.
    #[must_use]
    pub fn is(&self, text: &str) -> bool {
        self.text == text
    }

    /// Whether the token is an identifier or keyword.
    #[must_use]
    pub fn is_ident(&self) -> bool {
        self.kind == TokenKind::Ident
    }

    /// Whether the token is an identifier or a number (what a plain
    /// `[A-Za-z0-9_]+` word scan would return).
    #[must_use]
    pub fn is_word(&self) -> bool {
        self.kind != TokenKind::Punct
    }
}

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// The one Rust token reader the source lints share. Reads blanked text (see
/// [`lex`]: comments and literals already spaces, so nothing quoted can
/// count) into identifiers, numbers, and punctuation, keeping every
/// [`MULTI_CHAR_PUNCT`] operator whole and recording each token's char
/// offsets, line, and bracket depth. `first_line` is the source line of
/// `chars[0]`. Whitespace separates tokens and is dropped.
///
/// Not handled, by design: raw identifiers (`r#type` reads as `r`, `#`,
/// `type`), exponent signs (`1e-5` reads as `1e`, `-`, `5`), and lifetimes —
/// [`lex`] blanks a lifetime's `'`, so `'a` reads as the identifier `a`
/// (check the raw source at `start - 1` when that matters).
#[must_use]
pub fn tokenize_from(chars: &[char], first_line: usize) -> Vec<Token> {
    let mut out = Vec::new();
    let mut line = first_line;
    let mut depth = 0usize;
    let mut i = 0;
    while let Some(&c) = chars.get(i) {
        if c.is_whitespace() {
            line += usize::from(c == '\n');
            i += 1;
            continue;
        }
        let start = i;
        let kind = if c.is_ascii_alphabetic() || c == '_' {
            while chars.get(i).copied().is_some_and(is_word_char) {
                i += 1;
            }
            TokenKind::Ident
        } else if c.is_ascii_digit() {
            while chars.get(i).copied().is_some_and(is_word_char) {
                i += 1;
            }
            let tuple_index =
                start > 0 && chars[start - 1] == '.' && (start < 2 || chars[start - 2] != '.');
            if !tuple_index
                && chars.get(i) == Some(&'.')
                && chars.get(i + 1).is_some_and(char::is_ascii_digit)
            {
                i += 1;
                while chars.get(i).copied().is_some_and(is_word_char) {
                    i += 1;
                }
            }
            TokenKind::Number
        } else {
            let rest = &chars[i..];
            let width = MULTI_CHAR_PUNCT
                .iter()
                .find(|p| rest.len() >= p.len() && p.chars().zip(rest).all(|(a, b)| a == *b))
                .map_or(1, |p| p.len());
            i += width;
            TokenKind::Punct
        };
        let text: String = chars[start..i].iter().collect();
        let token_depth = match text.as_str() {
            "(" | "[" | "{" => {
                depth += 1;
                depth - 1
            }
            ")" | "]" | "}" => {
                depth = depth.saturating_sub(1);
                depth
            }
            _ => depth,
        };
        out.push(Token {
            kind,
            text,
            start,
            end: i,
            line,
            depth: token_depth,
        });
    }
    out
}

/// [`tokenize_from`] with `chars[0]` on line 1.
#[must_use]
pub fn tokenize(chars: &[char]) -> Vec<Token> {
    tokenize_from(chars, 1)
}

/// [`tokenize`] over a `&str`; offsets are still char indices.
#[must_use]
pub fn tokenize_str(text: &str) -> Vec<Token> {
    let chars: Vec<char> = text.chars().collect();
    tokenize(&chars)
}

impl Statement {
    /// The statement's tokens with source lines: [`Token::line`] is the line
    /// in the file, and offsets are char indices into [`Statement::text`].
    #[must_use]
    pub fn tokens(&self) -> Vec<Token> {
        let chars: Vec<char> = self.text.chars().collect();
        let lead = chars
            .iter()
            .take_while(|c| c.is_whitespace())
            .filter(|c| **c == '\n')
            .count();
        tokenize_from(&chars, self.line.saturating_sub(lead).max(1))
    }
}

/// Index of the token closing the `(` / `[` / `{` token at `open`, counting
/// only brackets of that kind; `None` when `open` is not an opener or never
/// closes.
#[must_use]
pub fn matching_close(tokens: &[Token], open: usize) -> Option<usize> {
    let (opener, closer) = match tokens.get(open)?.text.as_str() {
        "(" => ("(", ")"),
        "[" => ("[", "]"),
        "{" => ("{", "}"),
        _ => return None,
    };
    let mut depth = 0usize;
    for (i, t) in tokens.iter().enumerate().skip(open) {
        if t.is(opener) {
            depth += 1;
        } else if t.is(closer) {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

/// The closing delimiter matching an opening one, on blanked text.
fn closing_of(open: char) -> Option<char> {
    match open {
        '(' => Some(')'),
        '[' => Some(']'),
        '{' => Some('}'),
        _ => None,
    }
}

/// Index of the delimiter closing the `(…)` / `[…]` / `{…}` group that opens
/// at `open`, on blanked text (so a delimiter inside a comment or literal
/// never counts): [`skip_group`] as an index into the text. Only the group's
/// own delimiter pair is counted. `None` when `chars[open]` is not an opening
/// delimiter or the group never closes.
#[must_use]
pub fn group_close(chars: &[char], open: usize) -> Option<usize> {
    let open_c = *chars.get(open)?;
    let close_c = closing_of(open_c)?;
    let past = skip_group(chars, open, open_c, close_c);
    let group = &chars[open..past];
    let opens = group.iter().filter(|&&c| c == open_c).count();
    let closes = group.iter().filter(|&&c| c == close_c).count();
    (opens == closes).then(|| past - 1)
}

/// Index of the delimiter opening the group whose closing `)` / `]` / `}`
/// sits at `close` — the reverse of [`group_close`].
#[must_use]
pub fn group_open(chars: &[char], close: usize) -> Option<usize> {
    let close_c = *chars.get(close)?;
    let open_c = ['(', '[', '{']
        .into_iter()
        .find(|&o| closing_of(o) == Some(close_c))?;
    let mut depth = 0usize;
    for k in (0..=close).rev() {
        if chars[k] == close_c {
            depth += 1;
        } else if chars[k] == open_c {
            depth -= 1;
            if depth == 0 {
                return Some(k);
            }
        }
    }
    None
}

/// Maps char offsets to 1-based line numbers in O(log n) per lookup, so a
/// lint reporting many offsets in a large file does not rescan it from the
/// start for each one.
#[derive(Debug, Clone)]
pub struct LineIndex {
    /// Char offset at which each line starts; `starts[0] == 0`.
    starts: Vec<usize>,
}

impl LineIndex {
    /// Indexes the line starts of `chars` (blanked or not: blanking keeps
    /// every newline).
    #[must_use]
    pub fn new(chars: &[char]) -> Self {
        let starts = std::iter::once(0)
            .chain(
                chars
                    .iter()
                    .enumerate()
                    .filter(|(_, &c)| c == '\n')
                    .map(|(k, _)| k + 1),
            )
            .collect();
        Self { starts }
    }

    /// 1-based line holding char offset `offset`.
    #[must_use]
    pub fn line(&self, offset: usize) -> usize {
        self.starts.partition_point(|&start| start <= offset)
    }
}

/// The cargo workspace root (the directory whose `Cargo.toml` has a
/// `[workspace]` table), found at run time from the running test's package:
/// the `CARGO_MANIFEST_DIR` that `cargo test` and nextest set in the test
/// process's environment, or the working directory (which both set to that
/// package) when it is unset.
///
/// Never resolve it from `env!("CARGO_MANIFEST_DIR")`: that bakes the
/// building checkout's path into this crate's rlib, and a build reused by
/// another checkout (a Cargo target dir shared between checkouts, or a
/// compiler cache) then scans a checkout that may be deleted
/// (`agent_hidden_field_egress_lint` on intent-hq/intentd#3648).
/// `compile_time_manifest_dir_lint` keeps such paths out of library code and
/// source lints.
///
/// # Panics
///
/// When neither start point is available or no ancestor of it holds a
/// workspace manifest.
#[must_use]
#[track_caller]
pub fn workspace_root() -> PathBuf {
    let start = package_dir();
    find_workspace_root(&start).unwrap_or_else(|| {
        panic!(
            "workspace_root: no Cargo.toml with a [workspace] table at or above {}",
            start.display()
        )
    })
}

/// The running test's package directory, at run time: the
/// `CARGO_MANIFEST_DIR` that `cargo test` and nextest set in the test
/// process's environment, or the working directory (which both set to the
/// package) when it is unset. A source lint reads its own crate's files from
/// here, never from `env!("CARGO_MANIFEST_DIR")`: a test binary reused by
/// another checkout (a shared target dir) would read the building checkout
/// (`compile_time_manifest_dir_lint`).
///
/// # Panics
///
/// When the variable is unset and the working directory is unavailable.
#[must_use]
#[track_caller]
pub fn package_dir() -> PathBuf {
    std::env::var_os("CARGO_MANIFEST_DIR")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| panic!("package_dir: no CARGO_MANIFEST_DIR and no current dir"))
}

/// The nearest directory at or above `start` whose `Cargo.toml` declares a
/// `workspace` table (a line starting `[workspace]` or `[workspace.`, as
/// `[workspace.dependencies]` alone defines it too), as cargo finds the
/// workspace of a member.
#[must_use]
pub fn find_workspace_root(start: &Path) -> Option<PathBuf> {
    start
        .ancestors()
        .find(|dir| {
            fs::read_to_string(dir.join("Cargo.toml")).is_ok_and(|manifest| {
                manifest.lines().any(|line| {
                    let line = line.trim_start();
                    line.starts_with("[workspace]") || line.starts_with("[workspace.")
                })
            })
        })
        .map(Path::to_path_buf)
}

/// The one traversal behind [`rust_files`] and [`crate_src_files`]: appends
/// every `*.rs` file under `dir` to `out`, descending into a subdirectory
/// only when `prune` returns `false` for it. A pruned directory is never
/// `read_dir`'d, so an excluded subtree may be unreadable without failing the
/// walk; every directory that is entered must be readable.
fn walk_rust_files(dir: &Path, prune: &dyn Fn(&Path) -> bool, out: &mut Vec<PathBuf>) {
    let entries = fs::read_dir(dir).unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()));
    for entry in entries {
        let entry = entry.unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()));
        let path = entry.path();
        if path.is_dir() {
            if !prune(&path) {
                walk_rust_files(&path, prune, out);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// Every `*.rs` file under `dir` (recursively, nothing pruned), sorted.
///
/// Fail-fast: a `read_dir` or entry error anywhere in the tree panics naming
/// the offending directory. A lint must never pass because it could not read
/// part of the tree — a silently empty subtree would still satisfy a
/// `!files.is_empty()` guard. Callers scanning an optional directory guard
/// with `is_dir()` first.
///
/// # Panics
///
/// When `dir` or any subdirectory cannot be read or listed.
#[must_use]
pub fn rust_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    walk_rust_files(dir, &|_| false, &mut out);
    out.sort();
    out
}

/// Every non-test source file `crates/*/src/**/*.rs` under `root`, sorted:
/// `tests/` directories and files named `tests.rs` are skipped (test code by
/// convention; `#[cfg(test)]` items inside the remaining files are the
/// caller's business via [`blank_cfg_test_items`]).
///
/// Fail-fast like [`rust_files`]: every directory under `crates/` is a crate
/// and must have a readable `src/`. Non-directory entries in `crates/`
/// (stray files) are not crates and are skipped. A `tests/` directory is
/// pruned before it is read, so an unreadable test fixture tree does not fail
/// a lint that never needed it.
///
/// # Panics
///
/// When `crates/` or any crate's `src/` tree, `tests/` directories excepted,
/// cannot be read or listed.
#[must_use]
pub fn crate_src_files(root: &Path) -> Vec<PathBuf> {
    let crates_dir = root.join("crates");
    let crates = fs::read_dir(&crates_dir)
        .unwrap_or_else(|e| panic!("read_dir {}: {e}", crates_dir.display()));
    let mut out = Vec::new();
    for entry in crates {
        let entry = entry.unwrap_or_else(|e| panic!("read_dir {}: {e}", crates_dir.display()));
        let krate = entry.path();
        if !krate.is_dir() {
            continue;
        }
        let mut files = Vec::new();
        walk_rust_files(&krate.join("src"), &is_tests_dir, &mut files);
        out.extend(
            files
                .into_iter()
                .filter(|path| path.file_name().is_some_and(|name| name != "tests.rs")),
        );
    }
    out.sort();
    out
}

fn is_tests_dir(dir: &Path) -> bool {
    dir.file_name().is_some_and(|name| name == "tests")
}

/// Parses a per-file ratchet baseline (`fixed_sleep_lint`,
/// `fixed_deadline_lint`, `elapsed_assert_lint`): `<path> <count>` per line,
/// blank lines and `#` comments ignored, paths strictly increasing, counts
/// positive. `what` names the counted hits in the zero-count error
/// (`"fixed deadlines"`).
///
/// # Errors
///
/// A line that is not `<path> <count>`, a count that is not a positive
/// number, or a path out of order or repeated.
pub fn parse_count_baseline(
    text: &str,
    what: &str,
) -> Result<std::collections::BTreeMap<String, usize>, String> {
    let mut out = std::collections::BTreeMap::new();
    let mut previous: Option<String> = None;
    for (i, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let n = i + 1;
        let (path, count) = line
            .rsplit_once([' ', '\t'])
            .ok_or_else(|| format!("line {n}: expected `<path> <count>`, got {raw:?}"))?;
        let path = path.trim_end();
        let count: usize = count
            .parse()
            .map_err(|_| format!("line {n}: count {count:?} is not a number"))?;
        if count == 0 {
            return Err(format!(
                "line {n}: a file with no {what} has no entry; remove {raw:?}"
            ));
        }
        if let Some(prev) = previous.as_deref().filter(|prev| *prev >= path) {
            return Err(format!(
                "line {n}: entries must be sorted by path and unique, but {path:?} follows {prev:?}"
            ));
        }
        previous = Some(path.to_string());
        out.insert(path.to_string(), count);
    }
    Ok(out)
}

// ---- per-crate ratchet baselines --------------------------------------------
//
// A ratchet lint keeps its grandfathered counts in one file per crate:
// `<dir>/<crate>.txt` holds the entries for paths under `crates/<crate>/`, so
// two PRs lowering different crates' entries never edit the same file and
// cannot conflict. With one shared list, sorted neighbours from different
// crates conflicted: four per-crate PRs (intentd#2945–#2948) were queued
// together and two were rejected as unmergeable, rebased and re-run twice.
// A union merge driver would not do: two adjacent deletions would restore
// both lines.

/// The crate owning workspace-relative `path`: `<crate>` of
/// `crates/<crate>/…`, if `path` is under one.
#[must_use]
pub fn baseline_crate(path: &str) -> Option<&str> {
    let (krate, rest) = path.strip_prefix("crates/")?.split_once('/')?;
    (!krate.is_empty() && !rest.is_empty()).then_some(krate)
}

/// The per-crate file of baseline directory `dir` that holds `path`'s
/// entry: `<dir>/<crate>.txt`. Every scanned path is under `crates/`; one
/// that is not names `<dir>/<crate>.txt` literally.
#[must_use]
pub fn count_baseline_file(dir: &str, path: &str) -> String {
    format!("{dir}/{}.txt", baseline_crate(path).unwrap_or("<crate>"))
}

/// Reads a per-crate ratchet baseline: every `<dir>/<crate>.txt` under
/// `root`, each parsed by [`parse_count_baseline`], merged into one map keyed
/// by workspace-relative path. A missing `dir` is an empty baseline (git
/// keeps no empty directory, so a lint with nothing grandfathered has none).
///
/// # Errors
///
/// An unreadable `dir` or file; a directory entry that is not a
/// `<crate>.txt` file; a parse error (prefixed with the file); an entry whose
/// path is not under `crates/<crate>/` for its file's `<crate>`; or a file
/// with no entries (delete it instead).
pub fn read_count_baselines(
    root: &Path,
    dir: &str,
    what: &str,
) -> Result<std::collections::BTreeMap<String, usize>, String> {
    let mut out = std::collections::BTreeMap::new();
    for (krate, file) in count_baseline_files(root, dir)? {
        let text = fs::read_to_string(root.join(&file)).map_err(|e| format!("read {file}: {e}"))?;
        let entries = parse_count_baseline(&text, what).map_err(|e| format!("{file}: {e}"))?;
        if entries.is_empty() {
            return Err(format!(
                "{file}: has no entries; delete the file once its last entry is gone"
            ));
        }
        if let Some(path) = entries
            .keys()
            .find(|path| baseline_crate(path) != Some(krate.as_str()))
        {
            return Err(format!(
                "{file}: {path:?} is not under crates/{krate}/; its entry belongs in {}",
                count_baseline_file(dir, path)
            ));
        }
        out.extend(entries);
    }
    Ok(out)
}

/// Rewrites the per-crate ratchet baseline `dir` under `root` to `counts`:
/// one `<crate>.txt` per crate with a positive count, starting with `header`
/// (`#` comment lines) and listing `<path> <count>` sorted by path; every
/// other `<crate>.txt` there is removed, so a crate whose last entry went
/// loses its file. Zero counts are dropped.
///
/// # Errors
///
/// A count for a path outside `crates/<crate>/`, or a failure to list
/// `dir` or to write or remove a file.
pub fn write_count_baselines(
    root: &Path,
    dir: &str,
    header: &str,
    counts: &std::collections::BTreeMap<String, usize>,
) -> Result<(), String> {
    let mut by_crate: std::collections::BTreeMap<&str, Vec<String>> =
        std::collections::BTreeMap::new();
    for (path, &count) in counts.iter().filter(|(_, &count)| count > 0) {
        let krate = baseline_crate(path).ok_or_else(|| {
            format!("{path:?} is not under crates/<crate>/; no baseline holds it")
        })?;
        by_crate
            .entry(krate)
            .or_default()
            .push(format!("{path} {count}"));
    }
    for (krate, file) in count_baseline_files(root, dir)? {
        if !by_crate.contains_key(krate.as_str()) {
            fs::remove_file(root.join(&file)).map_err(|e| format!("remove {file}: {e}"))?;
        }
    }
    if !by_crate.is_empty() {
        fs::create_dir_all(root.join(dir)).map_err(|e| format!("create {dir}: {e}"))?;
    }
    for (krate, entries) in by_crate {
        let file = format!("{dir}/{krate}.txt");
        let lines: Vec<&str> = header
            .lines()
            .chain(entries.iter().map(String::as_str))
            .collect();
        fs::write(root.join(&file), lines.join("\n") + "\n")
            .map_err(|e| format!("write {file}: {e}"))?;
    }
    Ok(())
}

/// The `(crate, workspace-relative file)` pairs of baseline directory `dir`,
/// sorted; none when `dir` does not exist.
fn count_baseline_files(root: &Path, dir: &str) -> Result<Vec<(String, String)>, String> {
    let entries = match fs::read_dir(root.join(dir)) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(format!("read_dir {dir}: {e}")),
    };
    let mut out = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("read_dir {dir}: {e}"))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let krate = name
            .strip_suffix(".txt")
            .filter(|krate| !krate.is_empty() && entry.path().is_file())
            .ok_or_else(|| {
                format!("{dir}/{name}: a baseline directory holds only `<crate>.txt` files")
            })?;
        out.push((krate.to_string(), format!("{dir}/{name}")));
    }
    out.sort();
    Ok(out)
}

// ---- test-code discovery ----------------------------------------------------
//
// Lints whose rule applies only to test code (`fixed_deadline_lint`,
// `elapsed_assert_lint`) share one answer to "which text is test code":
//
// - every file under `crates/*/tests/`;
// - inside `crates/*/src/`: files named `tests.rs` / `*_tests.rs`, anything
//   under a `tests/` directory, files reached through a `#[cfg(test)] mod
//   name;` declaration (and that module's directory, and any `mod` a test
//   file declares in turn);
// - every `#[cfg(test)]` or `#[cfg(all(…, test, …))]` item, plus
//   `cfg(any(test, feature = "test-hooks"))` ones (the `test-hooks` feature
//   never builds into production: scripts/check-test-hooks-feature.sh).
//   Other `cfg(any(test, …))` items also build outside tests and are not
//   test code.
//
// Limit: a `#[cfg(test)] mod x;` nested inside an inline `mod a { … }`
// resolves as if declared at file level.

/// Index past `token` at `j` (after whitespace), if it is there.
fn expect_token(chars: &[char], j: usize, token: &str) -> Option<usize> {
    let j = skip_whitespace(chars, j);
    let len = token.chars().count();
    (chars.len() >= j + len && chars[j..j + len].iter().copied().eq(token.chars()))
        .then_some(j + len)
}

/// Overwrites `chars[start..end]` (newlines kept) with a padded
/// `#[cfg(test)]`, so [`cfg_test_items`] finds the item.
fn rewrite_as_cfg_test(chars: &mut [char], start: usize, end: usize) {
    let mut replacement = "#[cfg(test)]".chars();
    for c in chars[start..end].iter_mut().filter(|c| **c != '\n') {
        *c = replacement.next().unwrap_or(' ');
    }
}

/// Rewrites every `#[cfg(all(…, test, …))]` attribute in blanked `chars` to a
/// padded `#[cfg(test)]` (length and newlines preserved). `any(…)` /
/// `not(…)` predicates are left alone: they also compile outside tests.
fn normalize_cfg_all_test(chars: &mut [char]) {
    let mut i = 0;
    while i < chars.len() {
        let head = (chars[i] == '#')
            .then(|| {
                ["#", "[", "cfg", "(", "all", "("]
                    .iter()
                    .try_fold(i, |j, token| expect_token(chars, j, token))
            })
            .flatten();
        let Some(args_start) = head else {
            i += 1;
            continue;
        };
        let args_end = skip_group(chars, args_start - 1, '(', ')');
        let args: String = chars[args_start..args_end.saturating_sub(1)]
            .iter()
            .collect();
        let mut depth = 0usize;
        let mut has_test = false;
        let mut current = String::new();
        for c in args.chars().chain(std::iter::once(',')) {
            match c {
                '(' => depth += 1,
                ')' => depth = depth.saturating_sub(1),
                ',' if depth == 0 => {
                    has_test |= current.trim() == "test";
                    current.clear();
                    continue;
                }
                _ => {}
            }
            current.push(c);
        }
        let Some(end) = [")", "]"]
            .iter()
            .try_fold(args_end, |j, token| expect_token(chars, j, token))
        else {
            i += 1;
            continue;
        };
        if has_test {
            rewrite_as_cfg_test(chars, i, end);
        }
        i = end;
    }
}

/// Rewrites every `#[cfg(any(test, feature = "test-hooks"))]` attribute in
/// blanked `chars` to a padded `#[cfg(test)]`. The feature name is blanked
/// with the literal, so it is read from `literals`.
fn normalize_cfg_test_hooks(chars: &mut [char], literals: &[Literal]) {
    let mut i = 0;
    while i < chars.len() {
        let head = (chars[i] == '#')
            .then(|| {
                [
                    "#", "[", "cfg", "(", "any", "(", "test", ",", "feature", "=",
                ]
                .iter()
                .try_fold(i, |j, token| expect_token(chars, j, token))
            })
            .flatten();
        let Some(after_eq) = head else {
            i += 1;
            continue;
        };
        // The blanked literal reads as whitespace, so find it by offset: the
        // first literal at or after `=` with only whitespace before it.
        let end = literals
            .iter()
            .find(|l| l.offset >= after_eq)
            .filter(|l| chars[after_eq..l.offset].iter().all(|c| c.is_whitespace()))
            .filter(|l| !l.raw && l.text == "test-hooks")
            .and_then(|l| {
                [")", ")", "]"]
                    .iter()
                    .try_fold(l.offset + l.text.chars().count() + 2, |k, token| {
                        expect_token(chars, k, token)
                    })
            });
        let Some(end) = end else {
            i += 1;
            continue;
        };
        rewrite_as_cfg_test(chars, i, end);
        i = end;
    }
}

/// Rewrites the test-only `cfg` forms [`cfg_test_items`] does not match —
/// `#[cfg(all(…, test, …))]` and `#[cfg(any(test, feature = "test-hooks"))]`
/// — in blanked `chars` to a padded `#[cfg(test)]` (length and newlines
/// preserved), so those items count as test code too.
pub fn normalize_test_cfgs(chars: &mut [char], literals: &[Literal]) {
    normalize_cfg_all_test(chars);
    normalize_cfg_test_hooks(chars, literals);
}

/// The identifier ending just before `j` (skipping whitespace back).
fn ident_before(chars: &[char], j: usize) -> String {
    let end = chars[..j]
        .iter()
        .rposition(|c| !c.is_whitespace())
        .map_or(0, |p| p + 1);
    let start = chars[..end]
        .iter()
        .rposition(|c| !is_word_char(*c))
        .map_or(0, |p| p + 1);
    chars[start..end].iter().collect()
}

/// Every plain `mod name;` declaration in blanked `chars`: the char range of
/// the item (from after the previous `;` / `{` / `}` through its `;`, so it
/// covers any `#[path = "…"]`) and the name.
fn out_of_line_mods(chars: &[char]) -> Vec<(usize, usize, String)> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let at_word = is_word_char(chars[i]) && (i == 0 || !is_word_char(chars[i - 1]));
        let Some((word, end)) = at_word.then(|| word_at(chars, i)).flatten() else {
            i += 1;
            continue;
        };
        if word == "mod" {
            let name_at = skip_whitespace(chars, end);
            if let Some((name, after)) = word_at(chars, name_at) {
                if let Some(semi) = expect_token(chars, after, ";") {
                    let start = chars[..i]
                        .iter()
                        .rposition(|c| matches!(c, ';' | '{' | '}'))
                        .map_or(0, |b| b + 1);
                    out.push((start, semi, name));
                }
            }
        }
        i = end;
    }
    out
}

/// The `#[path = "…"]` value inside `[start, end)` of blanked `chars`, if any.
fn path_attr(chars: &[char], literals: &[Literal], start: usize, end: usize) -> Option<String> {
    literals
        .iter()
        .filter(|lit| (start..end).contains(&lit.offset))
        .find(|lit| {
            let before = chars[..lit.offset]
                .iter()
                .rposition(|c| !c.is_whitespace())
                .filter(|p| chars[*p] == '=');
            before.is_some_and(|p| ident_before(chars, p) == "path")
        })
        .map(Literal::cooked)
}

/// Which `cfg` forms make an item test code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestCfgs {
    /// `cfg(test)`, `cfg(all(…, test, …))`, and
    /// `cfg(any(test, feature = "test-hooks"))`: code no production build
    /// contains. What [`TestCodeText::new`] and [`test_code_files`] use.
    WithTestHooks,
    /// `cfg(test)` and `cfg(all(…, test, …))` only: code that only a crate's
    /// own test build (`rustc --test`) compiles. A `test-hooks` item is
    /// library code here, since it builds into the rlib that other crates'
    /// tests link.
    TestBuildOnly,
}

/// A source file as a test-code lint scans it: comments and literals
/// blanked, test-only `cfg` forms normalized, and the `#[cfg(test)]` items
/// that make up its test code when the whole file is not.
#[derive(Debug, Clone)]
pub struct TestCodeText {
    /// What [`lex`] found; `lexed.blanked` is before cfg normalization.
    pub lexed: Lexed,
    /// The blanked text with [`normalize_test_cfgs`] applied (only the
    /// `cfg(all(…))` half under [`TestCfgs::TestBuildOnly`]).
    pub chars: Vec<char>,
    /// Every `#[cfg(test)]` item of `chars`, in source order.
    pub items: Vec<CfgTestItem>,
    /// The whole file is test code.
    pub whole: bool,
}

impl TestCodeText {
    /// Prepares `src`; `whole` marks a file that is test code throughout.
    #[must_use]
    pub fn new(src: &str, whole: bool) -> Self {
        Self::with_cfgs(src, whole, TestCfgs::WithTestHooks)
    }

    /// [`TestCodeText::new`] with `cfgs` choosing which `cfg` forms are test
    /// code.
    #[must_use]
    pub fn with_cfgs(src: &str, whole: bool, cfgs: TestCfgs) -> Self {
        let lexed = lex(src);
        let mut chars: Vec<char> = lexed.blanked.chars().collect();
        match cfgs {
            TestCfgs::WithTestHooks => normalize_test_cfgs(&mut chars, &lexed.literals),
            TestCfgs::TestBuildOnly => normalize_cfg_all_test(&mut chars),
        }
        let items = cfg_test_items(&chars);
        Self {
            lexed,
            chars,
            items,
            whole,
        }
    }

    /// Whether the char at `offset` is test code.
    #[must_use]
    pub fn in_test(&self, offset: usize) -> bool {
        self.whole
            || self
                .items
                .iter()
                .any(|item| (item.start..item.end).contains(&offset))
    }

    /// `(name, #[path] value)` per out-of-line module this file makes test
    /// code: every `#[cfg(test)] mod name;`, plus every `mod name;` of a whole
    /// test file.
    #[must_use]
    pub fn test_mods(&self) -> Vec<(String, Option<String>)> {
        let literals = &self.lexed.literals;
        let mut out: Vec<(String, Option<String>)> = self
            .items
            .iter()
            .filter_map(|item| {
                let name = item.out_of_line_mod.clone()?;
                Some((name, path_attr(&self.chars, literals, item.start, item.end)))
            })
            .collect();
        if self.whole {
            for (start, end, name) in out_of_line_mods(&self.chars) {
                let entry = (name, path_attr(&self.chars, literals, start, end));
                if !out.contains(&entry) {
                    out.push(entry);
                }
            }
        }
        out
    }
}

/// Test code by file-name convention under a crate's `src/` (`rel` is
/// relative to that `src/`): `tests.rs`, `*_tests.rs`, or anything under a
/// `tests/` directory.
#[must_use]
pub fn is_conventional_test_file(rel: &Path) -> bool {
    let name = rel.file_name().and_then(|n| n.to_str()).unwrap_or("");
    name == "tests.rs"
        || name.ends_with("_tests.rs")
        || rel
            .parent()
            .is_some_and(|dir| dir.components().any(|c| c.as_os_str() == "tests"))
}

/// The files and directories a `#[cfg(test)] mod name;` (with an optional
/// `#[path]` value) in `file` makes test code, resolved like rustc.
#[must_use]
pub fn test_mod_targets(file: &Path, name: &str, path: Option<&str>) -> Vec<PathBuf> {
    let dir = file.parent().unwrap_or(Path::new(""));
    if let Some(path) = path {
        let target = dir.join(path);
        return vec![target.with_extension(""), target];
    }
    let stem = file.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let base = if matches!(stem, "mod" | "lib" | "main") {
        dir.to_path_buf()
    } else {
        dir.join(stem)
    };
    vec![base.join(format!("{name}.rs")), base.join(name)]
}

/// One Rust file under `crates/*/src/` or `crates/*/tests/`, as
/// [`test_code_files`] (or [`test_code_files_with`]) classifies it.
#[derive(Debug, Clone)]
pub struct TestCodeFile {
    /// Workspace-relative path with `/` separators.
    pub rel: String,
    /// The file's source text.
    pub src: String,
    /// The whole file is test code; otherwise only its `#[cfg(test)]` items
    /// are (see [`TestCodeText::in_test`]).
    pub whole: bool,
}

impl TestCodeFile {
    /// The file prepared for a test-code rule.
    #[must_use]
    pub fn text(&self) -> TestCodeText {
        TestCodeText::new(&self.src, self.whole)
    }
}

/// Every `*.rs` file under every crate's `src/` and `tests/` below `root`,
/// sorted by [`TestCodeFile::rel`], each marked whole when it is test code throughout (see the
/// section comment above): `tests/` files and conventional `src/` test files
/// start whole, then — until nothing changes — every `src/` file an
/// out-of-line test module resolves to is promoted, including modules
/// declared by a promoted file. Fail-fast like [`rust_files`].
///
/// # Panics
///
/// When `crates/` or any scanned directory or file cannot be read.
#[must_use]
pub fn test_code_files(root: &Path) -> Vec<TestCodeFile> {
    test_code_files_with(root, TestCfgs::WithTestHooks)
}

/// [`test_code_files`] with `cfgs` choosing which `cfg` forms are test code,
/// so under [`TestCfgs::TestBuildOnly`] a `cfg(any(test, feature =
/// "test-hooks"))` module stays library code.
///
/// # Panics
///
/// When `crates/` or any scanned directory or file cannot be read.
#[must_use]
pub fn test_code_files_with(root: &Path, cfgs: TestCfgs) -> Vec<TestCodeFile> {
    let crates_dir = root.join("crates");
    let mut krates: Vec<PathBuf> = fs::read_dir(&crates_dir)
        .unwrap_or_else(|e| panic!("read_dir {}: {e}", crates_dir.display()))
        .map(|entry| {
            entry
                .unwrap_or_else(|e| panic!("read_dir {}: {e}", crates_dir.display()))
                .path()
        })
        .filter(|path| path.is_dir())
        .collect();
    krates.sort();
    let mut files: std::collections::BTreeMap<PathBuf, (String, bool)> =
        std::collections::BTreeMap::new();
    let read = |file: &Path| {
        fs::read_to_string(file).unwrap_or_else(|e| panic!("read {}: {e}", file.display()))
    };
    for krate in &krates {
        let tests = krate.join("tests");
        if tests.is_dir() {
            for file in rust_files(&tests) {
                let src = read(&file);
                files.insert(file, (src, true));
            }
        }
        let src_dir = krate.join("src");
        if src_dir.is_dir() {
            for file in rust_files(&src_dir) {
                let rel = file.strip_prefix(&src_dir).expect("under src");
                let whole = is_conventional_test_file(rel);
                let src = read(&file);
                files.insert(file, (src, whole));
            }
        }
    }
    let mut targets: Vec<PathBuf> = Vec::new();
    let mut expanded: std::collections::BTreeSet<PathBuf> = std::collections::BTreeSet::new();
    loop {
        let mut changed = false;
        for (file, (src, whole)) in &mut files {
            if !*whole && targets.iter().any(|target| file.starts_with(target)) {
                *whole = true;
                expanded.remove(file);
            }
            if !expanded.insert(file.clone()) {
                continue;
            }
            for (name, path) in TestCodeText::with_cfgs(src, *whole, cfgs).test_mods() {
                for target in test_mod_targets(file, &name, path.as_deref()) {
                    if !targets.contains(&target) {
                        targets.push(target);
                        changed = true;
                    }
                }
            }
        }
        if !changed {
            break;
        }
    }
    let mut out: Vec<TestCodeFile> = files
        .into_iter()
        .map(|(file, (src, whole))| TestCodeFile {
            rel: file
                .strip_prefix(root)
                .expect("under root")
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/"),
            src,
            whole,
        })
        .collect();
    out.sort_by(|a, b| a.rel.cmp(&b.rel));
    out
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::path::Component;

    use super::*;

    #[track_caller]
    fn line_of(src: &str, needle: &str) -> usize {
        let Some(index) = src.lines().position(|l| l.contains(needle)) else {
            panic!("fixture has no line containing {needle:?}")
        };
        index + 1
    }

    /// `src` as a lint scans it: comments, literals, and `#[cfg(test)]` items
    /// blanked.
    fn production_text(src: &str) -> String {
        blank_cfg_test_items(&lex(src).blanked)
    }

    #[test]
    fn lexer_edge_cases_and_cfg_qualifiers() {
        let src = r###"
/* outer /* nested */ AgentStatus::Pending | AgentStatus::Active | AgentStatus::Processing */
fn a(c: char) -> bool {
    let quote = '\'';
    let backslash = '\\';
    let raw = r##"AgentStatus::Pending | AgentStatus::Active | AgentStatus::Processing "# still"##;
    c == quote || c == backslash || raw.is_empty()
}

#[cfg(all(test, unix))]
fn qualified(s: AgentStatus) -> bool {
    matches!(s, AgentStatus::Pending | AgentStatus::Active | AgentStatus::Processing)
}

#[cfg(test)]
mod tests {
    const RUNNING: [AgentStatus; 3] = [AgentStatus::Pending, AgentStatus::Active, AgentStatus::Processing];
    fn helper(s: AgentStatus) -> bool {
        matches!(s, AgentStatus::Pending | AgentStatus::Active | AgentStatus::Processing)
    }
}

fn scanned(s: AgentStatus) -> bool {
    matches!(s, AgentStatus::Pending | AgentStatus::Active | AgentStatus::Processing)
}
"###;
        let text = production_text(src);
        assert_eq!(text.lines().count(), src.lines().count());
        assert!(
            !text.contains("outer") && !text.contains("nested"),
            "nested block comment is blanked whole"
        );
        assert!(
            !text.contains('"') && !text.contains('\'') && !text.contains("still"),
            "char literals and the raw string are blanked with their delimiters"
        );
        assert!(text.contains("let quote =") && text.contains("raw.is_empty()"));
        assert!(
            text.contains("fn qualified"),
            "`#[cfg(all(test, unix))]` is ordinary code"
        );
        assert!(
            !text.contains("mod tests") && !text.contains("RUNNING") && !text.contains("helper"),
            "`#[cfg(test)] mod tests {{ … }}` is blanked through its closing brace"
        );
        assert_eq!(line_of(&text, "fn scanned"), line_of(src, "fn scanned"));
        assert_eq!(
            text.matches("AgentStatus::Pending").count(),
            2,
            "only the `qualified` and `scanned` patterns survive"
        );
    }

    #[test]
    fn lexer_keeps_string_literal_bodies_with_their_lines() {
        let src = "let a = \"x'y\\\"z\";\nlet b = r#\"in ('a', 'b')\"#;\nlet c = 'q';\n// tail";
        let lexed = lex(src);
        assert_eq!(
            lexed.literals,
            vec![
                Literal {
                    offset: 8,
                    line: 1,
                    text: "x'y\\\"z".into(),
                    raw: false,
                },
                Literal {
                    offset: 28,
                    line: 2,
                    text: "in ('a', 'b')".into(),
                    raw: true,
                },
            ]
        );
        assert_eq!(lexed.line_comments.len(), 1);
        assert!(lexed.line_comments[0].standalone);
        assert_eq!(lexed.blanked.lines().count(), src.lines().count());
        assert!(!lexed.blanked.contains('"') && !lexed.blanked.contains("tail"));
    }

    #[test]
    fn cooked_literals_evaluate_escapes_but_raw_bodies_stay_as_written() {
        let src = r#"let a = "task\u{3a}bogus\x41\n"; let b = r"x\n"; let c = b"\
            joined";"#;
        let lexed = lex(src);
        assert_eq!(lexed.literals[0].cooked(), "task:bogusA\n");
        assert_eq!(lexed.literals[1].cooked(), "x\\n");
        assert_eq!(lexed.literals[2].cooked(), "joined");
        assert_eq!(lexed.literals[2].line, 1);
    }

    #[test]
    fn cfg_test_item_survives_semicolons_inside_brackets_and_parens() {
        let src = r"
#[cfg(test)]
fn probe(_: [u8; 1]) -> bool {
    true
}

fn after_fn() -> bool { false }

#[cfg(test)]
const TABLE: [fn() -> bool; 1] =
    [|| true];

fn after_const() -> bool { false }

#[cfg(test)]
static PAIRS: [(u8, bool); 1] = [(0, true)];

fn after_static() -> bool { false }

fn with_test_statement() -> bool {
    #[cfg(test)]
    let probe: [u8; 1] = [0];
    false
}
";
        let text = production_text(src);
        assert!(
            !text.contains("probe") && !text.contains("true"),
            "every `#[cfg(test)]` item is blanked to its real end:\n{text}"
        );
        assert!(!text.contains("TABLE") && !text.contains("PAIRS"));
        for name in [
            "fn after_fn",
            "fn after_const",
            "fn after_static",
            "fn with_test_statement",
        ] {
            assert_eq!(line_of(&text, name), line_of(src, name));
        }
        assert!(text.contains("    false\n}"));

        let chars: Vec<char> = lex(src).blanked.chars().collect();
        let ranges = cfg_test_item_ranges(&chars);
        let terminators: Vec<char> = ranges.iter().map(|&(_, end)| chars[end - 1]).collect();
        assert_eq!(terminators, vec!['}', ';', ';', ';']);
        assert_eq!(
            ranges,
            cfg_test_items(&chars)
                .iter()
                .map(|i| (i.start, i.end))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn cfg_test_let_with_block_initializer_is_blanked_through_its_semicolon() {
        let src = "\
fn with_test_let(a: bool) -> bool {
    #[cfg(test)]
    let v = if a { 1 } else { 2 };
    production_after_let(a)
}
";
        let text = production_text(src);
        assert!(
            !text.contains("let v") && !text.contains("else { 2 }"),
            "the whole `let` statement through its `;` is blanked:\n{text}"
        );
        assert_eq!(
            line_of(&text, "production_after_let(a)"),
            line_of(src, "production_after_let(a)")
        );

        let chars: Vec<char> = lex(src).blanked.chars().collect();
        let ranges = cfg_test_item_ranges(&chars);
        assert_eq!(ranges.len(), 1);
        assert_eq!(chars[ranges[0].1 - 1], ';');
    }

    #[test]
    fn cfg_test_let_else_is_blanked_through_its_semicolon() {
        let src = "\
fn with_let_else(y: Option<u8>) -> u8 {
    #[cfg(test)]
    let Some(x) = y else { return 0 };
    production_after_let_else(y)
}
";
        let text = production_text(src);
        assert!(
            !text.contains("Some(x)") && !text.contains("return 0"),
            "`let … else {{ … }};` is blanked through its `;`:\n{text}"
        );
        assert_eq!(
            line_of(&text, "production_after_let_else(y)"),
            line_of(src, "production_after_let_else(y)")
        );

        let chars: Vec<char> = lex(src).blanked.chars().collect();
        let ranges = cfg_test_item_ranges(&chars);
        assert_eq!(ranges.len(), 1);
        assert_eq!(chars[ranges[0].1 - 1], ';');
    }

    #[test]
    fn cfg_test_if_let_ends_at_its_body_and_keeps_the_production_line_after_it() {
        let src = "\
fn with_if_let(y: Option<u8>) {
    #[cfg(test)]
    if let Some(x) = y { consume(x); } else { fallback(); }
    production_after_if_let(y);
    more_production(y);
}
";
        let text = production_text(src);
        assert!(
            !text.contains("consume(x)"),
            "the `if let` body is blanked:\n{text}"
        );
        for needle in ["production_after_if_let(y);", "more_production(y);"] {
            assert_eq!(
                line_of(&text, needle),
                line_of(src, needle),
                "the production line after the `if let` survives:\n{text}"
            );
        }

        let chars: Vec<char> = lex(src).blanked.chars().collect();
        let ranges = cfg_test_item_ranges(&chars);
        assert_eq!(ranges.len(), 1);
        assert_eq!(chars[ranges[0].1 - 1], '}');
    }

    #[test]
    fn cfg_test_while_let_ends_at_its_body_and_keeps_the_production_line_after_it() {
        let src = "\
fn with_while_let(mut it: impl Iterator<Item = u8>) {
    #[cfg(test)]
    while let Some(x) = it.next() { consume(x); }
    production_after_while_let();
}
";
        let text = production_text(src);
        assert!(
            !text.contains("consume(x)"),
            "the `while let` body is blanked:\n{text}"
        );
        assert_eq!(
            line_of(&text, "production_after_while_let();"),
            line_of(src, "production_after_while_let();"),
            "the production line after the `while let` survives:\n{text}"
        );

        let chars: Vec<char> = lex(src).blanked.chars().collect();
        let ranges = cfg_test_item_ranges(&chars);
        assert_eq!(ranges.len(), 1);
        assert_eq!(chars[ranges[0].1 - 1], '}');
    }

    #[test]
    fn cfg_test_items_name_out_of_line_modules_and_end_at_the_item_keyword_says() {
        let src = "#[cfg(test)]\nmod tests;\n\
                   #[cfg(test)]\npub(crate) mod fixtures { fn f() {} }\n\
                   #[cfg(test)]\nuse self::{a, b};\n\
                   fn live() {}\n\
                   # [cfg( test )]\nconst fn probe() -> u8 { 1 }\n\
                   struct Marker;\n";
        let chars: Vec<char> = src.chars().collect();
        let items = cfg_test_items(&chars);
        assert_eq!(
            items
                .iter()
                .filter_map(|i| i.out_of_line_mod.clone())
                .collect::<Vec<_>>(),
            vec!["tests".to_string()]
        );
        assert_eq!(items.len(), 4);
        assert!(cfg_test_item_ends_at_semicolon(&chars, items[0].start));
        assert!(!cfg_test_item_ends_at_semicolon(&chars, items[1].start));
        assert!(cfg_test_item_ends_at_semicolon(&chars, items[2].start));
        assert!(!cfg_test_item_ends_at_semicolon(&chars, items[3].start));

        let text = blank_cfg_test_items(src);
        assert!(text.contains("fn live") && text.contains("struct Marker"));
        assert!(!text.contains("fixtures") && !text.contains("self") && !text.contains("probe"));
    }

    #[test]
    fn operand_block_keeps_the_lines_of_the_text_after_it() {
        let src = "\
fn f(s: S) -> bool {
    matches!(
        {
            s
        }.clone(),
        // demo-lint: allow — fixture
        Pattern::A | Pattern::B
    )
}
";
        let lexed = lex(src);
        let statements = split_statements(&lexed.blanked);
        let chained = statements
            .iter()
            .find(|s| s.text.contains("matches!") && s.text.contains("Pattern::A"))
            .expect("the block operand chains with the `matches!` call");
        assert_eq!(chained.line, line_of(src, "matches!("));
        let body = chained.text.trim_start();
        let before = &body[..body.find("Pattern::A").expect("pattern")];
        let pattern_line = chained.line + before.matches('\n').count();
        assert_eq!(pattern_line, line_of(src, "Pattern::A"));
        let markers = markers_by_line(src, &lexed.line_comments, "demo-lint");
        assert_eq!(markers[pattern_line - 1], Marker::WithReason);
        assert_eq!(markers[pattern_line], Marker::Absent);

        let src = "let s = if c {\n    a\n} else {\n    b\n}.status();\nlet t = x?;\n";
        let statements = split_statements(src);
        let chained = &statements[0];
        assert_eq!(chained.line, 1);
        let before = &chained.text[..chained.text.find(".status()").expect("call")];
        assert_eq!(
            chained.line + before.matches('\n').count(),
            line_of(src, ".status()")
        );
        assert_eq!(statements.last().map(|s| s.line), Some(6));
    }

    #[test]
    fn markers_are_classified_per_tag() {
        let src = "\
// alpha-lint: allow — reasoned
let a = 1;
// beta-lint: allow — other tag
let b = 2;
// alpha-lint: allow
let c = 3;
// alpha-lint: allowance — longer token
let d = 4;
let e = 5; // alpha-lint: allow — trailing
/* alpha-lint: allow — block */
let f = 6;
// alpha-lint: allow - hyphen is fine
let g = 7;
// alpha-lint: allow —
let h = 8;
";
        let lexed = lex(src);
        let alpha = markers_by_line(src, &lexed.line_comments, "alpha-lint");
        let beta = markers_by_line(src, &lexed.line_comments, "beta-lint");
        assert_eq!(alpha.len(), src.lines().count() + 1);
        assert_eq!(alpha[0], Marker::Absent, "index 0 is the placeholder");
        assert_eq!((alpha[1], beta[1]), (Marker::WithReason, Marker::Absent));
        assert_eq!((alpha[3], beta[3]), (Marker::Absent, Marker::WithReason));
        assert_eq!(alpha[5], Marker::Malformed, "no reason");
        assert_eq!(alpha[7], Marker::Malformed, "longer token");
        assert_eq!(
            alpha[9],
            Marker::Absent,
            "trailing comment is not standalone"
        );
        assert_eq!(alpha[10], Marker::Absent, "block comment never counts");
        assert_eq!(alpha[12], Marker::WithReason, "hyphen");
        assert_eq!(alpha[14], Marker::Malformed, "empty reason");
        assert!(beta.iter().skip(4).all(|m| *m == Marker::Absent));
    }

    #[test]
    fn statement_line_walks_back_to_the_previous_boundary() {
        let src = "fn f() {\n    let x =\n        g(\"lit\");\n}\n";
        let lexed = lex(src);
        let chars: Vec<char> = lexed.blanked.chars().collect();
        assert_eq!(statement_line(&chars, lexed.literals[0].offset), 2);
        assert_eq!(statement_line(&chars, 0), 1);
    }

    #[test]
    fn walkers_are_sorted_and_skip_test_code() {
        let root = workspace_root();
        assert!(root.join("Cargo.toml").is_file() && root.join("crates").is_dir());

        let files = crate_src_files(&root);
        assert!(!files.is_empty());
        assert!(
            files.windows(2).all(|w| w[0] < w[1]),
            "sorted, no duplicates"
        );
        for file in &files {
            let rel = file.strip_prefix(&root).expect("under root");
            let comps: Vec<_> = rel.components().map(Component::as_os_str).collect();
            assert_eq!(&comps[..1], ["crates"]);
            assert_eq!(comps[2], "src");
            assert!(
                !comps[3..].contains(&OsStr::new("tests")),
                "{}",
                rel.display()
            );
            assert_ne!(file.file_name(), Some(OsStr::new("tests.rs")));
            assert_eq!(file.extension(), Some(OsStr::new("rs")));
        }
        let own = root.join("crates/intentd-test-support/src/source_lint.rs");
        assert!(files.contains(&own));

        let dir = root.join("crates/intentd-test-support/src");
        let listed = rust_files(&dir);
        assert!(listed.contains(&own) && listed.contains(&dir.join("lib.rs")));
        assert!(listed.windows(2).all(|w| w[0] < w[1]));
    }

    fn panic_message(f: impl FnOnce() + std::panic::UnwindSafe) -> String {
        let err = std::panic::catch_unwind(f).expect_err("expected a panic");
        err.downcast_ref::<String>()
            .cloned()
            .or_else(|| err.downcast_ref::<&str>().map(ToString::to_string))
            .expect("panic payload is a string")
    }

    #[test]
    fn rust_files_panics_naming_an_unreadable_directory() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("not-a-dir");
        fs::write(&dir, "").expect("write");

        let msg = panic_message(|| {
            let _ = rust_files(&dir);
        });
        assert!(msg.starts_with("read_dir "), "{msg}");
        assert!(msg.contains(&dir.display().to_string()), "{msg}");

        let missing = tmp.path().join("missing");
        let msg = panic_message(|| {
            let _ = rust_files(&missing);
        });
        assert!(msg.contains(&missing.display().to_string()), "{msg}");
    }

    #[test]
    fn rust_files_walks_nested_directories_and_an_empty_directory_is_empty() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let src = tmp.path().join("src");
        fs::create_dir(&src).expect("mkdir");
        fs::write(src.join("lib.rs"), "").expect("write");
        fs::write(src.join("notes.md"), "").expect("write");
        let nested = src.join("nested");
        fs::create_dir(&nested).expect("mkdir");
        fs::write(nested.join("a.rs"), "").expect("write");

        assert_eq!(
            rust_files(&src),
            vec![src.join("lib.rs"), nested.join("a.rs")]
        );

        let empty = tmp.path().join("empty");
        fs::create_dir(&empty).expect("mkdir");
        assert!(rust_files(&empty).is_empty());
    }

    #[test]
    fn crate_src_files_panics_naming_an_unreadable_crate_src() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let good = root.join("crates/good/src");
        fs::create_dir_all(&good).expect("mkdir");
        fs::write(good.join("lib.rs"), "").expect("write");
        fs::write(good.join("tests.rs"), "").expect("write");
        fs::create_dir(good.join("tests")).expect("mkdir");
        fs::write(good.join("tests/t.rs"), "").expect("write");
        fs::write(root.join("crates/.stray-file"), "").expect("write");

        assert_eq!(crate_src_files(root), vec![good.join("lib.rs")]);

        let bad = root.join("crates/bad");
        fs::create_dir(&bad).expect("mkdir");
        fs::write(bad.join("src"), "").expect("write");
        let msg = panic_message(|| {
            let _ = crate_src_files(root);
        });
        assert!(msg.starts_with("read_dir "), "{msg}");
        assert!(
            msg.contains(&bad.join("src").display().to_string()),
            "{msg}"
        );

        let no_crates = tmp.path().join("no-crates");
        fs::create_dir(&no_crates).expect("mkdir");
        let msg = panic_message(|| {
            let _ = crate_src_files(&no_crates);
        });
        assert!(
            msg.contains(&no_crates.join("crates").display().to_string()),
            "{msg}"
        );
    }

    #[test]
    fn crate_src_files_prunes_tests_directories_before_reading_them() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let root = tmp.path();
        let src = root.join("crates/k/src");
        fs::create_dir_all(src.join("tests/nested")).expect("mkdir");
        fs::create_dir_all(src.join("inner/tests")).expect("mkdir");
        fs::write(src.join("lib.rs"), "").expect("write");
        fs::write(src.join("inner/a.rs"), "").expect("write");
        fs::write(src.join("tests/t.rs"), "").expect("write");
        fs::write(src.join("tests/nested/n.rs"), "").expect("write");
        fs::write(src.join("inner/tests/i.rs"), "").expect("write");

        // The shared traversal asks about a `tests` directory and never about
        // anything below it; the unpruned walk lists everything.
        let asked = std::cell::RefCell::new(Vec::new());
        let mut pruned = Vec::new();
        walk_rust_files(
            &src,
            &|dir| {
                asked.borrow_mut().push(dir.to_path_buf());
                is_tests_dir(dir)
            },
            &mut pruned,
        );
        pruned.sort();
        let mut asked = asked.into_inner();
        asked.sort();
        assert_eq!(pruned, vec![src.join("inner/a.rs"), src.join("lib.rs")]);
        assert_eq!(
            asked,
            vec![
                src.join("inner"),
                src.join("inner/tests"),
                src.join("tests")
            ]
        );
        assert_eq!(rust_files(&src).len(), 5);
        assert_eq!(
            crate_src_files(root),
            vec![src.join("inner/a.rs"), src.join("lib.rs")]
        );

        // With the fixture tree unreadable (a no-op as root, so only asserted
        // when it took effect) the production-only walk still succeeds while
        // the unpruned one fails fast naming the directory.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let tests = src.join("tests");
            let readable = fs::metadata(&tests).expect("metadata").permissions();
            fs::set_permissions(&tests, fs::Permissions::from_mode(0o000)).expect("chmod");
            let unreadable = fs::read_dir(&tests).is_err();
            let listed = std::panic::catch_unwind(|| crate_src_files(root));
            let unpruned = std::panic::catch_unwind(|| rust_files(&src));
            fs::set_permissions(&tests, readable).expect("chmod");

            assert_eq!(
                listed.expect("crate_src_files must not read a pruned tests/ directory"),
                vec![src.join("inner/a.rs"), src.join("lib.rs")]
            );
            if unreadable {
                let err = unpruned.expect_err("rust_files must fail fast on an unreadable dir");
                let msg = err
                    .downcast_ref::<String>()
                    .cloned()
                    .expect("panic payload is a string");
                assert!(msg.starts_with("read_dir "), "{msg}");
                assert!(msg.contains(&tests.display().to_string()), "{msg}");
            }
        }
    }

    fn kinds_and_texts(text: &str) -> Vec<(TokenKind, String)> {
        tokenize_str(text)
            .into_iter()
            .map(|t| (t.kind, t.text))
            .collect()
    }

    fn texts(text: &str) -> Vec<String> {
        tokenize_str(text).into_iter().map(|t| t.text).collect()
    }

    #[test]
    fn tokenize_separates_identifiers_numbers_and_punctuation() {
        use TokenKind::{Ident, Number, Punct};
        let got = kinds_and_texts("let _x1 = 1u8 + 0xff_u32 * 1.5 - 2.0f64;");
        let want = [
            (Ident, "let"),
            (Ident, "_x1"),
            (Punct, "="),
            (Number, "1u8"),
            (Punct, "+"),
            (Number, "0xff_u32"),
            (Punct, "*"),
            (Number, "1.5"),
            (Punct, "-"),
            (Number, "2.0f64"),
            (Punct, ";"),
        ];
        assert_eq!(got, want.map(|(k, t)| (k, t.to_string())).to_vec());
        assert_eq!(texts("0..10"), ["0", "..", "10"]);
        assert_eq!(texts("0..=9"), ["0", "..=", "9"]);
        assert_eq!(texts("x.0.y"), ["x", ".", "0", ".", "y"]);
        assert_eq!(texts("t.0.1.data"), ["t", ".", "0", ".", "1", ".", "data"]);
        assert_eq!(texts("x = 0.5"), ["x", "=", "0.5"]);
        assert_eq!(texts("0.0..1.5"), ["0.0", "..", "1.5"]);
        assert_eq!(texts("1.max(2)"), ["1", ".", "max", "(", "2", ")"]);
        assert_eq!(texts("1e-5"), ["1e", "-", "5"]);
        assert_eq!(texts("r#type"), ["r", "#", "type"]);
        assert_eq!(kinds_and_texts("_")[0], (Ident, "_".to_string()));
    }

    #[test]
    fn tokenize_keeps_every_multi_char_operator_whole() {
        for op in MULTI_CHAR_PUNCT {
            assert_eq!(texts(&format!("a {op} b")), ["a", op, "b"], "{op}");
            assert_eq!(texts(&format!("a{op}b")), ["a", op, "b"], "{op} unspaced");
        }
        assert_eq!(texts("a..=b"), ["a", "..=", "b"]);
        assert_eq!(texts("a<<=b"), ["a", "<<=", "b"]);
        assert_eq!(texts("a ... b"), ["a", "...", "b"]);
        assert_eq!(texts("A::B::C"), ["A", "::", "B", "::", "C"]);
        assert_eq!(texts("A :: B"), ["A", "::", "B"]);
        assert_eq!(texts("a & &b"), ["a", "&", "&", "b"]);
        assert_eq!(texts("a | |b"), ["a", "|", "|", "b"]);
    }

    #[test]
    fn tokenize_splits_shifts_so_generic_closers_count_one_by_one() {
        assert_eq!(
            texts("Vec<Vec<u8>>"),
            ["Vec", "<", "Vec", "<", "u8", ">", ">"]
        );
        assert_eq!(texts("a << b >> c"), ["a", "<", "<", "b", ">", ">", "c"]);
        // Longest match wins, as in rustc: a generic closer glued to `=` reads
        // as `>>=`.
        assert_eq!(
            texts("let v: Vec<Vec<u8>>= x"),
            ["let", "v", ":", "Vec", "<", "Vec", "<", "u8", ">>=", "x"]
        );
    }

    #[test]
    fn tokenize_reads_closure_bars_and_boolean_operators_alike() {
        assert_eq!(texts("a || b && c"), ["a", "||", "b", "&&", "c"]);
        assert_eq!(texts("let f = || x;"), ["let", "f", "=", "||", "x", ";"]);
        assert_eq!(texts("move |a| a"), ["move", "|", "a", "|", "a"]);
        assert_eq!(texts("&&x"), ["&&", "x"]);
        assert_eq!(texts("a |= b"), ["a", "|=", "b"]);
    }

    #[test]
    fn tokenize_tracks_bracket_depth() {
        let toks = tokenize_str("f(a, [b, {c}]) ) d");
        let depth: Vec<(&str, usize)> = toks.iter().map(|t| (t.text.as_str(), t.depth)).collect();
        assert_eq!(
            depth,
            [
                ("f", 0),
                ("(", 0),
                ("a", 1),
                (",", 1),
                ("[", 1),
                ("b", 2),
                (",", 2),
                ("{", 2),
                ("c", 3),
                ("}", 2),
                ("]", 1),
                (")", 0),
                (")", 0),
                ("d", 0),
            ]
        );
        assert!(tokenize_str(") ] } x").iter().all(|t| t.depth == 0));
    }

    #[test]
    fn tokenize_records_char_offsets_and_lines() {
        let text = "é a\n  ::b\n\n(c)";
        let chars: Vec<char> = text.chars().collect();
        let toks = tokenize(&chars);
        let got: Vec<(&str, usize, usize, usize)> = toks
            .iter()
            .map(|t| (t.text.as_str(), t.start, t.end, t.line))
            .collect();
        assert_eq!(
            got,
            [
                ("é", 0, 1, 1),
                ("a", 2, 3, 1),
                ("::", 6, 8, 2),
                ("b", 8, 9, 2),
                ("(", 11, 12, 4),
                ("c", 12, 13, 4),
                (")", 13, 14, 4),
            ]
        );
        for t in &toks {
            assert_eq!(chars[t.start..t.end].iter().collect::<String>(), t.text);
        }
        assert_eq!(tokenize_from(&chars, 10)[4].line, 13);
        assert_eq!(tokenize_str("é")[0].kind, TokenKind::Punct);
    }

    #[test]
    fn tokenize_reads_blanked_source() {
        let src = "fn f<'a>(x: &'a str) -> bool { x == \"a || b\" } // c && d\n";
        let blanked = lex(src).blanked;
        assert_eq!(
            texts(&blanked),
            [
                "fn", "f", "<", "a", ">", "(", "x", ":", "&", "a", "str", ")", "->", "bool", "{",
                "x", "==", "}",
            ]
        );
    }

    #[test]
    fn statement_tokens_carry_source_lines() {
        let src = "fn f() {\n    let a = b\n        && c;\n\n    g(\n      d)\n}\n";
        let statements = split_statements(&lex(src).blanked);
        let lines: Vec<Vec<(String, usize)>> = statements
            .iter()
            .map(|s| s.tokens().into_iter().map(|t| (t.text, t.line)).collect())
            .collect();
        let owned = |v: &[(&str, usize)]| {
            v.iter()
                .map(|(t, l)| ((*t).to_string(), *l))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            lines,
            [
                owned(&[("fn", 1), ("f", 1), ("(", 1), (")", 1)]),
                owned(&[
                    ("let", 2),
                    ("a", 2),
                    ("=", 2),
                    ("b", 2),
                    ("&&", 3),
                    ("c", 3)
                ]),
                owned(&[("g", 5), ("(", 5), ("d", 6), (")", 6)]),
            ]
        );
    }

    #[test]
    fn matching_close_counts_only_the_opener_kind() {
        let toks = tokenize_str("( a [ b ) ] ( c )");
        assert_eq!(matching_close(&toks, 0), Some(4));
        assert_eq!(matching_close(&toks, 2), Some(5));
        assert_eq!(matching_close(&toks, 6), Some(8));
        assert_eq!(matching_close(&toks, 1), None);
        assert_eq!(matching_close(&tokenize_str("{ ( }"), 1), None);
        assert_eq!(matching_close(&tokenize_str("{ { } }"), 0), Some(3));
    }

    #[test]
    fn skip_group_ends_past_the_matching_closer() {
        let chars: Vec<char> = "x(a(b)c)d".chars().collect();
        assert_eq!(skip_group(&chars, 1, '(', ')'), 8);
        let chars: Vec<char> = "{ a { } ".chars().collect();
        assert_eq!(skip_group(&chars, 0, '{', '}'), chars.len());
    }
}

#[cfg(test)]
mod group_and_line_tests {
    use super::*;

    #[test]
    fn group_close_and_open_match_their_own_pair_only() {
        let chars: Vec<char> = "f(a[1], {b(2)}) [x]".chars().collect();
        assert_eq!(group_close(&chars, 1), Some(14));
        assert_eq!(group_close(&chars, 3), Some(5));
        assert_eq!(group_close(&chars, 8), Some(13));
        assert_eq!(group_open(&chars, 14), Some(1));
        assert_eq!(group_open(&chars, 13), Some(8));
        assert_eq!(group_open(&chars, 18), Some(16));
        assert_eq!(group_close(&chars, 0), None, "`f` is not a delimiter");
        let unclosed: Vec<char> = "{ (".chars().collect();
        assert_eq!(group_close(&unclosed, 0), None);
        let ends_on_inner_close: Vec<char> = "{ { }".chars().collect();
        assert_eq!(group_close(&ends_on_inner_close, 0), None);
    }

    #[test]
    fn line_index_maps_offsets_to_one_based_lines() {
        let chars: Vec<char> = "ab\nc\n\nd".chars().collect();
        let index = LineIndex::new(&chars);
        let lines: Vec<usize> = (0..chars.len()).map(|k| index.line(k)).collect();
        assert_eq!(lines, vec![1, 1, 1, 2, 2, 3, 4]);
    }

    #[test]
    fn test_code_text_marks_cfg_test_items_and_out_of_line_test_mods() {
        let src = "\
fn production() {}

#[cfg(test)]
mod tests {
    fn t() {}
}

#[cfg(test)]
mod helpers;
#[cfg(test)]
#[path = \"thing/tests/extra.rs\"]
mod extra;
mod plain;
";
        let text = TestCodeText::new(src, false);
        let offset = |needle: &str| {
            let byte = src.find(needle).expect("needle");
            src[..byte].chars().count()
        };
        assert!(!text.in_test(offset("production")));
        assert!(text.in_test(offset("fn t()")));
        assert_eq!(
            text.test_mods(),
            vec![
                ("helpers".to_string(), None),
                (
                    "extra".to_string(),
                    Some("thing/tests/extra.rs".to_string())
                ),
            ]
        );
        assert!(TestCodeText::new(src, true).in_test(offset("production")));
    }

    #[test]
    fn test_only_cfg_forms_are_test_code_but_cfg_any_test_is_not() {
        let src = "\
#[cfg(all(test, unix))]
fn a() {}
#[cfg(all(
    unix,
    test
))]
fn b() {}
#[cfg(any(test, feature = \"test-hooks\"))]
fn c() {}
#[cfg(any(test, feature = \"fixtures\"))]
fn d() {}
#[cfg(not(test))]
fn e() {}
#[cfg(all(testing, unix))]
fn f() {}
#[cfg(any(test, feature = r\"test-hooks\"))]
fn g() {}
";
        let text = TestCodeText::new(src, false);
        let in_test: Vec<&str> = ["a", "b", "c", "d", "e", "f", "g"]
            .into_iter()
            .filter(|name| {
                let needle = format!("fn {name}()");
                let byte = src.find(&needle).expect("needle");
                text.in_test(src[..byte].chars().count())
            })
            .collect();
        assert_eq!(in_test, vec!["a", "b", "c"]);
    }

    #[test]
    fn a_whole_test_file_makes_its_out_of_line_modules_test_code() {
        let src = "\
mod helpers;
#[path = \"shared/fixtures.rs\"]
pub(crate) mod fixtures;
mod inline { }
use some::module;
";
        assert_eq!(
            TestCodeText::new(src, true).test_mods(),
            vec![
                ("helpers".to_string(), None),
                (
                    "fixtures".to_string(),
                    Some("shared/fixtures.rs".to_string())
                ),
            ]
        );
        assert_eq!(TestCodeText::new(src, false).test_mods(), vec![]);
    }

    #[test]
    fn test_module_files_resolve_like_rustc() {
        let lib = Path::new("crates/a/src/lib.rs");
        assert_eq!(
            test_mod_targets(lib, "helpers", None),
            vec![
                PathBuf::from("crates/a/src/helpers.rs"),
                PathBuf::from("crates/a/src/helpers"),
            ]
        );
        let file = Path::new("crates/a/src/store.rs");
        assert_eq!(
            test_mod_targets(file, "harness", None),
            vec![
                PathBuf::from("crates/a/src/store/harness.rs"),
                PathBuf::from("crates/a/src/store/harness"),
            ]
        );
        assert_eq!(
            test_mod_targets(file, "x", Some("store/t/x.rs")),
            vec![
                PathBuf::from("crates/a/src/store/t/x"),
                PathBuf::from("crates/a/src/store/t/x.rs"),
            ]
        );
        assert_eq!(
            test_mod_targets(Path::new("crates/a/src/bus_tests.rs"), "helpers", None),
            vec![
                PathBuf::from("crates/a/src/bus_tests/helpers.rs"),
                PathBuf::from("crates/a/src/bus_tests/helpers"),
            ]
        );
        for (rel, expected) in [
            ("tests.rs", true),
            ("a/tests.rs", true),
            ("a/bus_tests.rs", true),
            ("a/tests/mod.rs", true),
            ("a/tests/b/c.rs", true),
            ("a/latests.rs", false),
            ("a/test_support.rs", false),
            ("lib.rs", false),
        ] {
            assert_eq!(is_conventional_test_file(Path::new(rel)), expected, "{rel}");
        }
    }

    #[test]
    fn find_workspace_root_takes_the_nearest_workspace_manifest() {
        let root = tempfile::tempdir().expect("tempdir");
        let write = |rel: &str, body: &str| {
            let path = root.path().join(rel);
            fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
            fs::write(path, body).expect("write");
        };
        write("ws/Cargo.toml", "[workspace]\nmembers = [\"crates/*\"]\n");
        write("ws/crates/a/Cargo.toml", "[package]\nname = \"a\"\n");
        write("ws/crates/a/src/lib.rs", "");
        write("other/Cargo.toml", "[package]\n# [workspace]\n");
        write("commented/Cargo.toml", "[workspace] # the root\n");
        write("dotted/Cargo.toml", "[workspace.dependencies]\n");
        write("lookalike/Cargo.toml", "[workspaces]\n");
        let ws = root.path().join("ws");
        assert_eq!(find_workspace_root(&ws.join("crates/a")), Some(ws.clone()));
        assert_eq!(
            find_workspace_root(&ws.join("crates/a/src")),
            Some(ws.clone())
        );
        assert_eq!(find_workspace_root(&ws), Some(ws.clone()));
        assert_eq!(
            find_workspace_root(&root.path().join("other")),
            None,
            "a commented-out table is not a workspace"
        );
        let commented = root.path().join("commented");
        assert_eq!(find_workspace_root(&commented), Some(commented.clone()));
        let dotted = root.path().join("dotted");
        assert_eq!(find_workspace_root(&dotted), Some(dotted.clone()));
        assert_eq!(find_workspace_root(&root.path().join("lookalike")), None);
    }

    #[test]
    fn workspace_root_is_this_checkout() {
        let root = workspace_root();
        let manifest = PathBuf::from(
            std::env::var_os("CARGO_MANIFEST_DIR").expect("cargo sets CARGO_MANIFEST_DIR"),
        );
        assert_eq!(manifest.ancestors().nth(2), Some(root.as_path()));
        assert!(root
            .join("crates/intentd-test-support/src/source_lint.rs")
            .is_file());
    }

    /// Env var under which [`print_workspace_root_for_parent`] reports.
    const REPORT_ROOT_ENV: &str = "INTENTD_SOURCE_LINT_REPORT_ROOT";

    /// Child half of [`workspace_root_follows_the_running_checkout`]: prints
    /// what `workspace_root` resolves in this process; a no-op otherwise.
    #[test]
    fn print_workspace_root_for_parent() {
        if std::env::var_os(REPORT_ROOT_ENV).is_some() {
            println!("ROOT={}", workspace_root().display());
        }
    }

    /// The root comes from the running process, not from the path this rlib
    /// was compiled in: a build reused by another checkout (a shared Cargo
    /// target dir or compiler cache) must scan that checkout
    /// (`agent_hidden_field_egress_lint` read a deleted checkout on
    /// intent-hq/intentd#3648). Re-runs this test binary with
    /// `CARGO_MANIFEST_DIR` and the working directory pointing at another
    /// workspace.
    #[test]
    fn workspace_root_follows_the_running_checkout() {
        let other = tempfile::tempdir().expect("tempdir");
        let ws = other.path().join("checkout-b");
        fs::create_dir_all(ws.join("crates/intentd-test-support")).expect("mkdir");
        fs::write(ws.join("Cargo.toml"), "[workspace]\n").expect("write");
        let ws = dunce::canonicalize(&ws).expect("canonicalize");
        let member = ws.join("crates/intentd-test-support");
        let module = module_path!().split_once("::").map_or("", |(_, rest)| rest);
        let child = format!("{module}::print_workspace_root_for_parent");
        let run = |manifest_dir: Option<&Path>| {
            let mut command = std::process::Command::new(std::env::current_exe().expect("exe"));
            command
                .args(["--exact", &child, "--nocapture", "--test-threads=1"])
                .env(REPORT_ROOT_ENV, "1")
                .current_dir(&member);
            match manifest_dir {
                Some(dir) => command.env("CARGO_MANIFEST_DIR", dir),
                None => command.env_remove("CARGO_MANIFEST_DIR"),
            };
            let output = command.output().expect("run the test binary");
            let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
            assert!(
                output.status.success(),
                "child failed: {stdout}{}",
                String::from_utf8_lossy(&output.stderr)
            );
            stdout
                .lines()
                .find_map(|line| line.split_once("ROOT=").map(|(_, root)| root))
                .map_or_else(
                    || panic!("child printed no ROOT= line: {stdout}"),
                    PathBuf::from,
                )
        };
        assert_eq!(run(Some(&member)), ws, "from CARGO_MANIFEST_DIR");
        assert_eq!(run(None), ws, "from the working directory");
    }

    #[test]
    fn test_code_files_promote_test_modules_transitively() {
        let root = tempfile::tempdir().expect("tempdir");
        let write = |rel: &str, body: &str| {
            let path = root.path().join(rel);
            fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
            fs::write(path, body).expect("write");
        };
        write(
            "crates/a/src/lib.rs",
            "mod store;\n#[cfg(test)]\nmod harness;\n",
        );
        write("crates/a/src/store.rs", "fn prod() {}\n");
        write("crates/a/src/harness.rs", "mod nested;\n");
        write("crates/a/src/harness/nested.rs", "fn helper() {}\n");
        write("crates/a/src/bus_tests.rs", "mod fixtures;\n");
        write("crates/a/src/bus_tests/fixtures.rs", "fn f() {}\n");
        write("crates/a/tests/e2e.rs", "fn t() {}\n");
        write("crates/not-a-crate.txt", "");
        let files: Vec<(String, bool)> = test_code_files(root.path())
            .into_iter()
            .map(|file| (file.rel, file.whole))
            .collect();
        assert_eq!(
            files,
            vec![
                ("crates/a/src/bus_tests.rs".to_string(), true),
                ("crates/a/src/bus_tests/fixtures.rs".to_string(), true),
                ("crates/a/src/harness.rs".to_string(), true),
                ("crates/a/src/harness/nested.rs".to_string(), true),
                ("crates/a/src/lib.rs".to_string(), false),
                ("crates/a/src/store.rs".to_string(), false),
                ("crates/a/tests/e2e.rs".to_string(), true),
            ]
        );
    }
}

#[cfg(test)]
mod count_baseline_tests {
    use super::*;
    use std::collections::BTreeMap;

    const DIR: &str = "crates/lints/tests/baselines/demo";

    fn write(root: &Path, rel: &str, body: &str) {
        let path = root.join(rel);
        fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        fs::write(path, body).expect("write");
    }

    fn counts(entries: &[(&str, usize)]) -> BTreeMap<String, usize> {
        entries.iter().map(|&(p, n)| (p.to_string(), n)).collect()
    }

    #[test]
    fn baseline_crate_names_the_crate_directory() {
        assert_eq!(
            baseline_crate("crates/intentd/tests/e2e.rs"),
            Some("intentd")
        );
        assert_eq!(baseline_crate("crates/a/src/lib.rs"), Some("a"));
        assert_eq!(baseline_crate("crates/a"), None);
        assert_eq!(baseline_crate("crates/a/"), None);
        assert_eq!(baseline_crate("crates//x.rs"), None);
        assert_eq!(baseline_crate("scripts/x.rs"), None);
        assert_eq!(
            count_baseline_file(DIR, "crates/a/tests/x.rs"),
            format!("{DIR}/a.txt")
        );
    }

    #[test]
    fn reads_one_file_per_crate_into_one_map() {
        let root = tempfile::tempdir().expect("tempdir");
        assert_eq!(
            read_count_baselines(root.path(), DIR, "hits"),
            Ok(BTreeMap::new()),
            "a missing directory is an empty baseline"
        );
        write(
            root.path(),
            &format!("{DIR}/a.txt"),
            "# header\ncrates/a/src/x.rs 1\ncrates/a/tests/y.rs 2\n",
        );
        write(
            root.path(),
            &format!("{DIR}/b-c.txt"),
            "crates/b-c/tests/z.rs 3\n",
        );
        assert_eq!(
            read_count_baselines(root.path(), DIR, "hits"),
            Ok(counts(&[
                ("crates/a/src/x.rs", 1),
                ("crates/a/tests/y.rs", 2),
                ("crates/b-c/tests/z.rs", 3),
            ]))
        );
    }

    #[test]
    fn rejects_misplaced_empty_unsorted_and_foreign_files() {
        let cases: &[(&str, &str, &str)] = &[
            (
                "a.txt",
                "crates/b/tests/x.rs 1\n",
                "a.txt: \"crates/b/tests/x.rs\" is not under crates/a/; its entry belongs in \
                 crates/lints/tests/baselines/demo/b.txt",
            ),
            (
                "a.txt",
                "# only a header\n",
                "a.txt: has no entries; delete the file",
            ),
            (
                "a.txt",
                "crates/a/tests/y.rs 1\ncrates/a/tests/x.rs 1\n",
                "a.txt: line 2: entries must be sorted by path and unique",
            ),
            (
                "a.txt",
                "crates/a/tests/x.rs 0\n",
                "a.txt: line 1: a file with no hits has no entry",
            ),
            (
                "README.md",
                "notes\n",
                "README.md: a baseline directory holds only `<crate>.txt` files",
            ),
            (
                ".txt",
                "crates/a/tests/x.rs 1\n",
                "/.txt: a baseline directory holds only `<crate>.txt` files",
            ),
        ];
        for (name, body, expected) in cases {
            let root = tempfile::tempdir().expect("tempdir");
            write(root.path(), &format!("{DIR}/{name}"), body);
            let err = read_count_baselines(root.path(), DIR, "hits").expect_err(name);
            assert!(err.contains(expected), "{name}: {err:?} lacks {expected:?}");
        }
    }

    #[test]
    fn write_splits_by_crate_and_removes_emptied_files() {
        let root = tempfile::tempdir().expect("tempdir");
        let header = "# Demo baseline.\n# Entries only ratchet down.";
        write_count_baselines(
            root.path(),
            DIR,
            header,
            &counts(&[
                ("crates/a/tests/y.rs", 2),
                ("crates/a/src/x.rs", 1),
                ("crates/b/tests/z.rs", 3),
                ("crates/c/tests/clean.rs", 0),
            ]),
        )
        .expect("write");
        let read = |name: &str| fs::read_to_string(root.path().join(DIR).join(name)).ok();
        assert_eq!(
            read("a.txt").as_deref(),
            Some("# Demo baseline.\n# Entries only ratchet down.\ncrates/a/src/x.rs 1\ncrates/a/tests/y.rs 2\n")
        );
        assert_eq!(
            read("b.txt").as_deref(),
            Some("# Demo baseline.\n# Entries only ratchet down.\ncrates/b/tests/z.rs 3\n")
        );
        assert_eq!(read("c.txt"), None, "a zero count writes no file");
        assert_eq!(
            read_count_baselines(root.path(), DIR, "hits"),
            Ok(counts(&[
                ("crates/a/src/x.rs", 1),
                ("crates/a/tests/y.rs", 2),
                ("crates/b/tests/z.rs", 3),
            ]))
        );

        write_count_baselines(
            root.path(),
            DIR,
            header,
            &counts(&[("crates/a/src/x.rs", 1)]),
        )
        .expect("lower");
        assert_eq!(
            read("b.txt"),
            None,
            "a crate burnt down to zero loses its file"
        );
        assert_eq!(
            read("a.txt").as_deref(),
            Some("# Demo baseline.\n# Entries only ratchet down.\ncrates/a/src/x.rs 1\n")
        );
        let err = write_count_baselines(root.path(), DIR, header, &counts(&[("scripts/x.rs", 1)]))
            .expect_err("outside crates/");
        assert!(err.contains("not under crates/<crate>/"), "{err}");
    }
}
