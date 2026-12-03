//! Strip the Codex app's leading `::browser-complete{…}` control directive
//! from streamed assistant text (intent-hq/intent#10267).
//!
//! Codex-trained models sometimes open a reply with
//! `::browser-complete{title="…"}`, a directive the Codex app consumes to end
//! a browser turn. Intent has no use for it, and Markdown clients would show
//! it verbatim. Only a well-formed directive at the very start of a text block
//! is removed; the same text later in a block, inside code, or malformed
//! stays as written.

use std::borrow::Cow;

const DIRECTIVE: &str = "::browser-complete{";

/// Longest text held while a block start could still be the directive. Past
/// it the held text is released unchanged.
const MAX_HELD_BYTES: usize = 1024;

#[derive(Debug, PartialEq, Eq)]
enum Scan {
    /// The text is not the directive.
    Absent,
    /// The text could still become the directive.
    Undecided,
    /// A complete directive (plus any whitespace after it) ends at this
    /// byte offset, and non-whitespace text follows.
    Ends(usize),
    /// A complete directive followed only by whitespace so far.
    OnlyDirective,
}

fn scan(text: &str) -> Scan {
    let body = text.trim_start_matches(['\n', '\r']);
    let lead = text.len() - body.len();
    if body.len() < DIRECTIVE.len() {
        return if DIRECTIVE.starts_with(body) {
            Scan::Undecided
        } else {
            Scan::Absent
        };
    }
    if !body.starts_with(DIRECTIVE) {
        return Scan::Absent;
    }
    let mut in_quote = false;
    let mut escaped = false;
    let mut close = None;
    for (i, c) in body.char_indices().skip(DIRECTIVE.len()) {
        if c == '\n' || c == '\r' {
            return Scan::Absent;
        }
        if in_quote {
            match (escaped, c) {
                (true, _) => escaped = false,
                (false, '\\') => escaped = true,
                (false, '"') => in_quote = false,
                _ => {}
            }
            continue;
        }
        match c {
            '"' => in_quote = true,
            '{' => return Scan::Absent,
            '}' => {
                close = Some(i + 1);
                break;
            }
            _ => {}
        }
    }
    let Some(close) = close else {
        return Scan::Undecided;
    };
    let rest = &body[close..];
    let trimmed = rest.trim_start();
    if trimmed.is_empty() {
        Scan::OnlyDirective
    } else {
        Scan::Ends(lead + close + (rest.len() - trimmed.len()))
    }
}

/// Per-text-block filter. Feed each chunk of one text block to
/// [`push`](Self::push); call [`finish`](Self::finish) when the block ends
/// (or when held text must be released) and [`reset`](Self::reset) before
/// the next block.
#[derive(Debug, Default)]
pub struct LeadingDirectiveFilter {
    held: String,
    decided: bool,
}

impl LeadingDirectiveFilter {
    /// The part of `chunk` to store and stream now. `None` while the block
    /// start is held (it may still be the directive).
    pub fn push<'a>(&mut self, chunk: &'a str) -> Option<Cow<'a, str>> {
        if self.decided {
            return Some(Cow::Borrowed(chunk));
        }
        self.held.push_str(chunk);
        match scan(&self.held) {
            Scan::Undecided | Scan::OnlyDirective if self.held.len() <= MAX_HELD_BYTES => None,
            Scan::Ends(end) => {
                self.decided = true;
                let kept = self.held.split_off(end);
                self.held.clear();
                Some(Cow::Owned(kept))
            }
            _ => {
                self.decided = true;
                Some(Cow::Owned(std::mem::take(&mut self.held)))
            }
        }
    }

    /// Whether text is held back.
    #[must_use]
    pub fn is_holding(&self) -> bool {
        !self.held.is_empty()
    }

    /// The held text as it would be kept if the block ended now: `None`
    /// when nothing is held or it is already a complete directive.
    #[must_use]
    pub fn held_text(&self) -> Option<&str> {
        if self.held.is_empty() || scan(&self.held) == Scan::OnlyDirective {
            None
        } else {
            Some(&self.held)
        }
    }

    /// Release held text at a block boundary: an incomplete or malformed
    /// start is returned unchanged; a directive with nothing after it is
    /// dropped. Later chunks of the same block pass through.
    pub fn finish(&mut self) -> Option<String> {
        self.decided = true;
        let held = std::mem::take(&mut self.held);
        match scan(&held) {
            Scan::OnlyDirective => None,
            _ if held.is_empty() => None,
            _ => Some(held),
        }
    }

    /// Start a new block: its first text is checked again.
    pub fn reset(&mut self) {
        self.held.clear();
        self.decided = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(chunks: &[&str]) -> String {
        let mut filter = LeadingDirectiveFilter::default();
        let mut out = String::new();
        for chunk in chunks {
            if let Some(text) = filter.push(chunk) {
                out.push_str(&text);
            }
        }
        if let Some(text) = filter.finish() {
            out.push_str(&text);
        }
        out
    }

    #[test]
    fn strips_leading_directive() {
        assert_eq!(
            run(&["::browser-complete{title=\"Played the recording\"}Watch the demo"]),
            "Watch the demo"
        );
        assert_eq!(run(&["\n::browser-complete{}\n\nDone."]), "Done.");
    }

    #[test]
    fn strips_directive_split_across_chunks() {
        assert_eq!(
            run(&[
                "::brow",
                "ser-complete{ti",
                "tle=\"a } b\"",
                "}",
                "\n",
                "Watch"
            ]),
            "Watch"
        );
    }

    #[test]
    fn directive_only_message_is_empty() {
        assert_eq!(run(&["::browser-complete{title=\"x\"}"]), "");
        assert_eq!(run(&["::browser-complete{title=\"x\"}", "\n"]), "");
    }

    #[test]
    fn keeps_text_that_is_not_a_leading_directive() {
        for text in [
            "See ::browser-complete{title=\"x\"} for details",
            "`::browser-complete{title=\"x\"}` is a directive",
            "```\n::browser-complete{title=\"x\"}\n```",
            "  ::browser-complete{title=\"x\"}Indented",
            "::browser-completed{title=\"x\"}Other name",
            "::other-directive{title=\"x\"}User content",
            "::browser-complete{title=\"x\"\n}Line break inside",
            "::browser-complete{title=\"x\"",
            "::browser-complete{a{b}}Nested brace",
            "::brow",
            "",
            "Plain reply",
        ] {
            assert_eq!(run(&[text]), text, "{text:?}");
        }
    }

    #[test]
    fn only_the_block_start_is_checked() {
        let mut filter = LeadingDirectiveFilter::default();
        assert_eq!(filter.push("Hello ").as_deref(), Some("Hello "));
        assert_eq!(
            filter.push("::browser-complete{}x").as_deref(),
            Some("::browser-complete{}x")
        );
        filter.reset();
        assert_eq!(filter.push("::browser-complete{}x").as_deref(), Some("x"));
    }

    #[test]
    fn releases_an_unclosed_start_past_the_cap() {
        let long = format!("::browser-complete{{title=\"{}", "a".repeat(MAX_HELD_BYTES));
        let mut filter = LeadingDirectiveFilter::default();
        assert_eq!(filter.push(&long).as_deref(), Some(long.as_str()));
    }

    #[test]
    fn held_text_reports_what_finish_would_keep() {
        let mut filter = LeadingDirectiveFilter::default();
        assert_eq!(filter.held_text(), None);
        assert!(filter.push("::browser-comp").is_none());
        assert_eq!(filter.held_text(), Some("::browser-comp"));
        assert!(filter.push("lete{}").is_none());
        assert_eq!(filter.held_text(), None);
    }

    #[test]
    fn finish_mid_block_lets_later_chunks_through() {
        let mut filter = LeadingDirectiveFilter::default();
        assert!(filter.push("::browser-comp").is_none());
        assert!(filter.is_holding());
        assert_eq!(filter.finish().as_deref(), Some("::browser-comp"));
        assert_eq!(filter.push("lete{}x").as_deref(), Some("lete{}x"));
    }
}
