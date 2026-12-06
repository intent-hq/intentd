//! The bundled app guide the Assistant reads. Its turn context carries the
//! guide's opening rules and section list once per provider session, then a
//! one-line pointer; sections and word searches come from `ws.help("guide…")`
//! (intent-hq/intent#10785, intent-hq/intent#10788).

use std::fmt::Write as _;
use std::sync::LazyLock;

use sha2::{Digest, Sha256};

const SOURCE: &str = include_str!("../resources/assistant-app-guide.md");

/// Most text one word search returns, so a common word cannot return the
/// whole guide.
const SEARCH_LIMIT_CHARS: usize = 8_000;

/// The search results' name for the text before the first heading.
const RULES_TITLE: &str = "Rules for every answer";

struct Section {
    slug: String,
    title: String,
    /// The section's text, its `##` heading first.
    text: String,
}

struct Guide {
    header: String,
    /// The text before the first `##` heading, without the document title:
    /// the rules for every answer.
    preamble: String,
    sections: Vec<Section>,
}

static GUIDE: LazyLock<Guide> = LazyLock::new(|| Guide::parse(SOURCE.trim()));

impl Guide {
    fn parse(source: &str) -> Self {
        let revision = Sha256::digest(source.as_bytes()).iter().fold(
            String::with_capacity(64),
            |mut hex, byte| {
                let _ = write!(hex, "{byte:02x}");
                hex
            },
        );
        let header = format!(
            "Intent app guide (sha256:{revision}, daemon package {})",
            env!("CARGO_PKG_VERSION")
        );
        let mut preamble = String::new();
        let mut sections: Vec<Section> = Vec::new();
        for line in strip_comments(source).lines() {
            if let Some(title) = line.strip_prefix("## ") {
                sections.push(Section {
                    slug: slug(title),
                    title: title.trim().to_string(),
                    text: String::new(),
                });
            }
            let target = match sections.last_mut() {
                Some(section) => &mut section.text,
                None if line.starts_with("# ") => continue,
                None => &mut preamble,
            };
            target.push_str(line.trim_end());
            target.push('\n');
        }
        for section in &mut sections {
            section.text = tidy(&section.text);
        }
        Self {
            header,
            preamble: tidy(&preamble),
            sections,
        }
    }

    fn index(&self) -> String {
        let mut out = format!(
            "{}. It describes the app this daemon ships with. Only its rules for every answer \
             and its section list are here: before you answer how the app works or where \
             something is, read the section that covers it. ws.help(\"guide.<section>\") \
             returns one section, ws.help(\"guide <words>\") returns the paragraphs that \
             contain all the words, and ws.help(\"guide\") returns this text again.\n\n{}\n\n\
             Sections (ws.help(\"guide.<section>\")):\n",
            self.header, self.preamble
        );
        for section in &self.sections {
            let _ = writeln!(out, "- {}: {}", section.slug, section.title);
        }
        out.truncate(out.trim_end().len());
        out
    }

    fn pointer(&self) -> String {
        format!(
            "{}. Before you answer how the app works, read the section that covers it with \
             ws.help(\"guide.<section>\"). ws.help(\"guide <words>\") searches the guide, and \
             ws.help(\"guide\") returns the section list and the rules for every answer. Recommend \
             only supported features ready for users.",
            self.header
        )
    }

    fn section(&self, name: &str) -> Result<String, String> {
        let wanted = slug(name);
        self.sections
            .iter()
            .find(|section| section.slug == wanted)
            .map(|section| section.text.clone())
            .ok_or_else(|| {
                let slugs: Vec<&str> = self.sections.iter().map(|s| s.slug.as_str()).collect();
                format!(
                    "unknown guide section `{}` — sections: {}",
                    name.trim(),
                    slugs.join(", ")
                )
            })
    }

    fn search(&self, query: &str) -> String {
        let words: Vec<String> = query.split_whitespace().map(str::to_lowercase).collect();
        let mut out = String::new();
        let mut omitted = 0usize;
        let rules = std::iter::once((RULES_TITLE, "guide".to_string(), self.preamble.as_str()));
        let sections = self.sections.iter().map(|section| {
            (
                section.title.as_str(),
                format!("guide.{}", section.slug),
                section.text.as_str(),
            )
        });
        for (title, topic, text) in rules.chain(sections) {
            let mut heading_written = false;
            for paragraph in text.split("\n\n").filter(|p| !p.starts_with('#')) {
                let haystack = format!("{title} {paragraph}").to_lowercase();
                if !words.iter().all(|word| haystack.contains(word.as_str())) {
                    continue;
                }
                let heading = if heading_written {
                    String::new()
                } else {
                    format!("## {title} (ws.help(\"{topic}\"))\n\n")
                };
                if out.len() + heading.len() + paragraph.len() > SEARCH_LIMIT_CHARS {
                    omitted += 1;
                    continue;
                }
                if !heading_written && !out.is_empty() {
                    out.push('\n');
                }
                heading_written = true;
                out.push_str(&heading);
                out.push_str(paragraph);
                out.push_str("\n\n");
            }
        }
        if out.is_empty() && omitted == 0 {
            return format!(
                "No guide paragraph contains all of: {}. ws.help(\"guide\") lists the sections.",
                words.join(", ")
            );
        }
        out.truncate(out.trim_end().len());
        if omitted > 0 {
            let _ = write!(
                out,
                "\n\n({omitted} more matching paragraphs left out. Add words or read a section.)"
            );
        }
        out
    }
}

/// The text without its `<!-- … -->` comments (source notes for maintainers).
fn strip_comments(source: &str) -> String {
    let mut text = String::with_capacity(source.len());
    let mut rest = source;
    while let Some((before, comment)) = rest.split_once("<!--") {
        text.push_str(before);
        let Some((_, after)) = comment.split_once("-->") else {
            rest = "";
            break;
        };
        rest = after;
    }
    text.push_str(rest);
    text
}

/// Trimmed, with the blank-line runs a removed comment leaves cut to one.
fn tidy(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut blank = false;
    for line in text.trim().lines() {
        if line.trim().is_empty() {
            blank = true;
            continue;
        }
        if blank {
            out.push('\n');
            blank = false;
        }
        out.push_str(line);
        out.push('\n');
    }
    out.truncate(out.trim_end().len());
    out
}

/// A heading as a `ws.help("guide.<slug>")` name: lowercase words joined
/// with `-`.
fn slug(title: &str) -> String {
    title
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join("-")
}

/// The Assistant turn's `Context:` text. `with_index` is set on the first
/// turn of a provider session: it carries the guide's rules and section
/// list, and other turns carry a one-line pointer.
pub(crate) fn turn_context(user_context: Option<&str>, with_index: bool) -> String {
    let guide = if with_index {
        GUIDE.index()
    } else {
        GUIDE.pointer()
    };
    match user_context {
        Some(context) => format!(
            "{guide}\n\nUser-provided context (JSON-encoded reference data):\n{}",
            serde_json::json!(context)
        ),
        None => guide,
    }
}

/// `ws.help(topic)` for a guide topic: `"guide"` (rules and section list),
/// `"guide.<section>"` (a slug or a heading) or `"guide <words>"` (a
/// search). `None` when `topic` is not a guide topic.
pub(crate) fn help(topic: &str) -> Option<Result<String, String>> {
    let topic = topic.trim();
    let topic = topic.strip_prefix("ws.").unwrap_or(topic);
    let rest = topic
        .get(..5)
        .filter(|prefix| prefix.eq_ignore_ascii_case("guide"))
        .map(|_| &topic[5..])?;
    let name = rest.trim_end_matches('*');
    if name.trim_matches('.').trim().is_empty() {
        return Some(Ok(GUIDE.index()));
    }
    if let Some(section) = name.strip_prefix('.') {
        return Some(GUIDE.section(section));
    }
    if rest.starts_with(char::is_whitespace) {
        return Some(Ok(GUIDE.search(rest)));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guide() -> &'static Guide {
        &GUIDE
    }

    #[test]
    fn every_guide_line_is_in_the_preamble_or_one_section() {
        let guide = guide();
        let mut covered = guide.preamble.clone();
        for section in &guide.sections {
            covered.push('\n');
            covered.push_str(&section.text);
        }
        let covered: Vec<&str> = covered.lines().filter(|l| !l.trim().is_empty()).collect();
        let stripped = strip_comments(SOURCE.trim());
        let source: Vec<&str> = stripped
            .lines()
            .filter(|l| !l.trim().is_empty() && !l.starts_with("# "))
            .map(str::trim_end)
            .collect::<Vec<_>>();
        assert_eq!(covered, source);
        assert!(!covered.iter().any(|line| line.contains("<!--")));
    }

    #[test]
    fn every_section_is_reachable_by_a_unique_slug_and_its_heading() {
        let guide = guide();
        assert!(guide.sections.len() > 10);
        let mut slugs: Vec<&str> = guide.sections.iter().map(|s| s.slug.as_str()).collect();
        slugs.sort_unstable();
        slugs.dedup();
        assert_eq!(
            slugs.len(),
            guide.sections.len(),
            "duplicate guide headings"
        );
        for section in &guide.sections {
            assert!(section.text.starts_with(&format!("## {}\n", section.title)));
            let by_slug = help(&format!("guide.{}", section.slug)).unwrap().unwrap();
            assert_eq!(by_slug, section.text);
            let by_title = help(&format!("ws.guide.{}", section.title))
                .unwrap()
                .unwrap();
            assert_eq!(by_title, section.text);
        }
    }

    #[test]
    fn the_index_carries_the_rules_and_list_but_no_section_text() {
        let guide = guide();
        let index = help("guide").unwrap().unwrap();
        assert_eq!(help("guide.*").unwrap().unwrap(), index);
        assert!(index.starts_with(&guide.header));
        assert!(index.contains("unfinished, experimental, Labs-only"));
        assert!(index.contains(&guide.preamble));
        for section in &guide.sections {
            assert!(index.contains(&format!("\n- {}: {}", section.slug, section.title)));
            assert!(!index.contains(&format!("## {}", section.title)));
        }
        assert!(index.len() < 10_000, "index is {} chars", index.len());
        assert!(index.len() * 10 < SOURCE.len());
    }

    #[test]
    fn unknown_sections_list_the_sections_and_other_topics_pass_through() {
        let err = help("guide.no-such-section").unwrap().unwrap_err();
        assert!(
            err.contains("unknown guide section `no-such-section`"),
            "{err}"
        );
        assert!(err.contains("features-ready-for-users"), "{err}");
        assert!(help("guidelines").is_none());
        assert!(help("agent").is_none());
    }

    #[test]
    fn search_needs_every_word_and_stays_bounded() {
        let found = help("guide mobile pairing QR").unwrap().unwrap();
        assert!(found.starts_with("## "), "{found}");
        assert!(found.contains("## Find the mobile pairing QR code (ws.help(\"guide.find-the-mobile-pairing-qr-code\"))"));
        let none = help("guide mobile zzqx-not-in-the-guide").unwrap().unwrap();
        assert!(
            none.starts_with("No guide paragraph contains all of: mobile, zzqx-not-in-the-guide.")
        );
        let common = help("guide the").unwrap().unwrap();
        assert!(common.len() < SEARCH_LIMIT_CHARS + 200, "{}", common.len());
        assert!(common.contains("more matching paragraphs left out"));
    }

    #[test]
    fn turn_context_sends_the_index_only_when_asked() {
        let first = turn_context(None, true);
        assert_eq!(first, GUIDE.index());
        let later = turn_context(Some("Pasted </guide> text"), false);
        assert!(later.starts_with(&GUIDE.header));
        assert!(!later.contains("Sections ("));
        assert!(later.len() < 1_000);
        assert!(later.ends_with(
            "User-provided context (JSON-encoded reference data):\n\"Pasted </guide> text\""
        ));
    }

    #[test]
    fn review_fixes_search_rules_headings_and_case() {
        let rules = help("guide experimental Labs-only").unwrap().unwrap();
        assert!(
            rules.starts_with("## Rules for every answer (ws.help(\"guide\"))"),
            "{rules}"
        );
        let sub = help("guide search cmd").unwrap().unwrap();
        assert!(!sub.lines().any(|line| line.starts_with("###")), "{sub}");
        assert_eq!(
            help("Guide.Features ready for users").unwrap().unwrap(),
            help("guide.features-ready-for-users").unwrap().unwrap()
        );
        assert!(turn_context(None, false).contains("ready for users"));
    }

    #[test]
    fn slugs_join_lowercase_words() {
        assert_eq!(
            slug("Archive, auto-archive and disk cleanup"),
            "archive-auto-archive-and-disk-cleanup"
        );
        assert_eq!(slug(" Search with Cmd+K "), "search-with-cmd-k");
    }
}
