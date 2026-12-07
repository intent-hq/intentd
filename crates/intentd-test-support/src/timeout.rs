//! The one test time-limit stretch every intentd test budget goes through.
//!
//! Coverage CI runs the suites under llvm-cov on oversubscribed runners and
//! exports `INTENTD_TEST_TIMEOUT_MULTIPLIER=3` so hang guards stretch with
//! the slower machine. A test that hard-codes `timeout(Duration::from_secs(5),
//! …)` ignores that setting and flakes there — on 2026-10-19 a fixed 5s note
//! page wait elapsed at 6.0–6.6s three times and held intentd#2512 out of the
//! merge queue until intentd#2514 scaled it. `fixed_deadline_lint` now fails
//! on a fixed test deadline that bypasses this helper.
//!
//! Six test modules used to carry private copies of this function with slightly
//! different rules; they now delegate here.
//!
//! Stretching has a limit: nextest kills a test after `period ×
//! terminate-after` of `[profile.default]` in `.config/nextest.toml`
//! ([`NEXTEST_KILL`]), and that kill does not scale. A wait stretched past it
//! never fires, so a hung daemon is reported as a bare "timed out" instead of
//! the step that stalled (intentd#3972: a 60 s startup wait reached 180 s at
//! the 3x multiplier). [`test_timeout`] therefore caps every stretched wait
//! at [`STEP_CEILING`], and [`TestBudget`] bounds a whole multi-step test;
//! `ceilings_match_the_nextest_kill` reads the config.
//!
//! [`uncapped_test_timeout`] is the opt-out, for a duration that is not a
//! wait (a backoff instant, a production budget that must outlast the
//! test's waits, two far-future deadlines whose order matters), a manual
//! `#[ignore]` fixture, or a test whose nextest override raises the kill.
//! `shared_budget_lint` requires a `// uncapped-budget: allow — <reason>` line above
//! every use of it and of the raw multiplier.

use std::time::Duration;

/// The environment variable coverage CI sets to stretch test budgets.
pub const TIMEOUT_MULTIPLIER_ENV: &str = "INTENTD_TEST_TIMEOUT_MULTIPLIER";

/// Highest stretch applied, so a typo such as `1e9` cannot turn a hang guard
/// into an effectively unbounded wait.
pub const MAX_TIMEOUT_MULTIPLIER: f64 = 20.0;

/// Whole seconds of [`NEXTEST_KILL`].
const NEXTEST_KILL_SECS: u64 = 180;

/// nextest's kill for a `[profile.default]` test: `slow-timeout` period
/// (90 s) × `terminate-after` (2) in `.config/nextest.toml`. It does not
/// scale with the multiplier. `ceilings_match_the_nextest_kill` fails when
/// the config changes without this.
pub const NEXTEST_KILL: Duration = Duration::from_secs(NEXTEST_KILL_SECS);

/// Longest single wait [`test_timeout`] returns: two thirds of
/// [`NEXTEST_KILL`], so the steps before a stalled one have a third left.
pub const STEP_CEILING: Duration = Duration::from_secs(NEXTEST_KILL_SECS * 2 / 3);

/// Time [`TEST_BUDGET`] leaves before [`NEXTEST_KILL`] for the failing
/// wait's panic message and teardown.
pub const TEARDOWN_MARGIN: Duration = Duration::from_secs(30);

/// Whole-test deadline of a [`TestBudget`]: [`NEXTEST_KILL`] less
/// [`TEARDOWN_MARGIN`].
pub const TEST_BUDGET: Duration =
    Duration::from_secs(NEXTEST_KILL_SECS - TEARDOWN_MARGIN.as_secs());

const _: () = assert!(STEP_CEILING.as_secs() <= TEST_BUDGET.as_secs());
const _: () = assert!(TEARDOWN_MARGIN.as_secs() >= 20);

/// `base` stretched by `INTENTD_TEST_TIMEOUT_MULTIPLIER` (see
/// [`scale_test_timeout`] for the rules) and capped at [`STEP_CEILING`], so
/// the wait fails with its own message before nextest kills the test. Wrap
/// every hang-guard budget in a test —
/// `tokio::time::timeout(test_timeout(Duration::from_secs(5)), …)`,
/// `Instant::now() + test_timeout(…)` — so slow coverage runs get more time
/// while ordinary runs keep the base.
#[must_use]
pub fn test_timeout(base: Duration) -> Duration {
    let multiplier = std::env::var(TIMEOUT_MULTIPLIER_ENV).ok();
    cap_test_timeout(base, multiplier.as_deref())
}

/// [`test_timeout`] without the [`STEP_CEILING`] cap (see the module doc for
/// when). Every use needs a `// uncapped-budget: allow — <reason>` line above it
/// (`shared_budget_lint`).
#[must_use]
pub fn uncapped_test_timeout(base: Duration) -> Duration {
    let multiplier = std::env::var(TIMEOUT_MULTIPLIER_ENV).ok();
    scale_test_timeout(base, multiplier.as_deref())
}

/// [`scale_test_timeout`] capped at [`STEP_CEILING`].
#[must_use]
pub fn cap_test_timeout(base: Duration, multiplier: Option<&str>) -> Duration {
    scale_test_timeout(base, multiplier).min(STEP_CEILING)
}

/// A whole-test deadline, [`TEST_BUDGET`] after [`TestBudget::start`]. Start
/// it at the top of a long multi-step test, before the daemon boots, and
/// bound each wait with [`TestBudget::step`]: a stall then panics naming its
/// step before nextest's kill, however many steps came first.
#[derive(Debug, Clone, Copy)]
pub struct TestBudget {
    end: tokio::time::Instant,
}

impl TestBudget {
    #[must_use]
    pub fn start() -> Self {
        Self {
            end: tokio::time::Instant::now() + TEST_BUDGET,
        }
    }

    /// Deadline for one step: [`test_timeout`]`(base)` from now, or the
    /// whole-test deadline if that comes first.
    #[must_use]
    pub fn step(&self, base: Duration) -> tokio::time::Instant {
        (tokio::time::Instant::now() + test_timeout(base)).min(self.end)
    }

    /// The whole-test deadline.
    #[must_use]
    pub fn end(&self) -> tokio::time::Instant {
        self.end
    }
}

/// The stretch factor `INTENTD_TEST_TIMEOUT_MULTIPLIER` currently asks for,
/// under the rules of [`timeout_multiplier`]. Not capped: prefer
/// [`test_timeout`]; a use needs a `// uncapped-budget: allow — <reason>` line above
/// it (`shared_budget_lint`).
#[must_use]
pub fn test_timeout_multiplier() -> f64 {
    timeout_multiplier(std::env::var(TIMEOUT_MULTIPLIER_ENV).ok().as_deref())
}

/// The stretch factor for a multiplier setting: unset, unparsable, or
/// non-finite means 1; values below 1 are raised to 1 (a budget is never
/// shortened); values above [`MAX_TIMEOUT_MULTIPLIER`] are capped.
#[must_use]
pub fn timeout_multiplier(setting: Option<&str>) -> f64 {
    setting
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .unwrap_or(1.0)
        .clamp(1.0, MAX_TIMEOUT_MULTIPLIER)
}

/// `base` stretched by [`timeout_multiplier`]`(multiplier)`; a product the
/// clock cannot represent saturates to [`Duration::MAX`] instead of
/// panicking.
#[must_use]
pub fn scale_test_timeout(base: Duration, multiplier: Option<&str>) -> Duration {
    Duration::try_from_secs_f64(base.as_secs_f64() * timeout_multiplier(multiplier))
        .unwrap_or(Duration::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIVE: Duration = Duration::from_secs(5);

    #[test]
    fn default_and_malformed_settings_keep_the_base() {
        for multiplier in [None, Some(""), Some("bogus"), Some("NaN"), Some("inf")] {
            assert_eq!(scale_test_timeout(FIVE, multiplier), FIVE, "{multiplier:?}");
        }
    }

    #[test]
    fn coverage_multiplier_stretches_the_base() {
        assert_eq!(scale_test_timeout(FIVE, Some("3")), Duration::from_secs(15));
        assert_eq!(
            scale_test_timeout(FIVE, Some(" 3 ")),
            Duration::from_secs(15)
        );
        assert_eq!(
            scale_test_timeout(Duration::from_millis(500), Some("1.5")),
            Duration::from_millis(750)
        );
    }

    #[test]
    fn a_budget_is_never_shortened() {
        for multiplier in ["0", "0.1", "-1", "-inf"] {
            assert_eq!(
                scale_test_timeout(FIVE, Some(multiplier)),
                FIVE,
                "{multiplier}"
            );
        }
    }

    #[test]
    fn huge_multipliers_are_capped_and_huge_bases_saturate() {
        assert_eq!(
            scale_test_timeout(FIVE, Some("1e300")),
            Duration::from_secs(100)
        );
        assert_eq!(scale_test_timeout(Duration::MAX, Some("3")), Duration::MAX);
        assert_eq!(scale_test_timeout(Duration::MAX, None), Duration::MAX);
    }

    #[test]
    fn capped_budgets_stay_under_the_kill_at_any_multiplier() {
        let sixty = Duration::from_secs(60);
        assert_eq!(cap_test_timeout(sixty, None), sixty);
        // intentd#4002: 60 s × 3 = 180 s was the kill itself.
        assert_eq!(cap_test_timeout(sixty, Some("3")), STEP_CEILING);
        assert!(STEP_CEILING < NEXTEST_KILL);
        for multiplier in ["3", "20", "1e300"] {
            for base in [FIVE, sixty, Duration::MAX] {
                assert!(cap_test_timeout(base, Some(multiplier)) <= STEP_CEILING);
            }
        }
        assert_eq!(cap_test_timeout(FIVE, Some("3")), Duration::from_secs(15));
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_step_ends_at_the_whole_test_deadline() {
        let budget = TestBudget::start();
        let begun = tokio::time::Instant::now();
        assert_eq!(budget.end() - begun, TEST_BUDGET);
        assert!(budget.step(Duration::from_secs(3600)) - begun <= STEP_CEILING);
        tokio::time::advance(TEST_BUDGET.saturating_sub(Duration::from_secs(10))).await;
        assert_eq!(budget.step(Duration::from_secs(60)), budget.end());
        assert!(budget.end() - begun + TEARDOWN_MARGIN <= NEXTEST_KILL);
    }

    /// `[profile.default]` kill, or `None` when a `slow-timeout` never kills.
    #[track_caller]
    fn kill_of(slow: &toml::Value, path: &std::path::Path) -> Option<Duration> {
        let (period, terminate_after) = match slow {
            toml::Value::String(period) => (period.as_str(), None),
            toml::Value::Table(t) => (
                t.get("period")
                    .and_then(toml::Value::as_str)
                    .unwrap_or_else(|| {
                        panic!("{}: slow-timeout without a period: {t}", path.display())
                    }),
                t.get("terminate-after").and_then(toml::Value::as_integer),
            ),
            other => panic!(
                "{}: slow-timeout is neither a string nor a table: {other}",
                path.display()
            ),
        };
        let period = parse_period(period).unwrap_or_else(|| {
            panic!(
                "{}: slow-timeout period {period:?} is not <n>s or <n>m",
                path.display()
            )
        });
        let terminate_after = u32::try_from(terminate_after?).expect("terminate-after fits in u32");
        Some(period * terminate_after)
    }

    fn parse_period(text: &str) -> Option<Duration> {
        let (digits, unit) = text.split_at(text.find(|c: char| !c.is_ascii_digit())?);
        let n: u64 = digits.parse().ok()?;
        match unit {
            "s" => Some(Duration::from_secs(n)),
            "m" => Some(Duration::from_secs(n * 60)),
            _ => None,
        }
    }

    /// `filter` with each predicate call replaced by `#`, and the calls as
    /// `(name, argument)` in source order; `None` for an unclosed call.
    fn predicates(filter: &str) -> Option<(String, Vec<(&str, &str)>)> {
        let (mut skeleton, mut calls, mut rest) = (String::new(), Vec::new(), filter);
        while let Some(open) = rest.find('(') {
            let head = &rest[..open];
            let name_at = head
                .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .map_or(0, |i| i + 1);
            if name_at == open {
                skeleton.push_str(&rest[..=open]);
                rest = &rest[open + 1..];
                continue;
            }
            let close = open + rest[open..].find(')')?;
            skeleton.push_str(&head[..name_at]);
            skeleton.push('#');
            calls.push((&head[name_at..], &rest[open + 1..close]));
            rest = &rest[close + 1..];
        }
        skeleton.push_str(rest);
        Some((skeleton, calls))
    }

    /// Whether every term of `filter` is confined to one exact binary outside
    /// the intentd crate, whose e2e suites share the capped budgets. Fails
    /// closed: only `|` unions of `&`/`and` intersections parse, so a
    /// negation, difference, or `or`/`+` spelling never counts as spared.
    fn spares_intentd(filter: &str) -> bool {
        let Some((skeleton, calls)) = predicates(filter) else {
            return false;
        };
        let plain = skeleton
            .split(|c: char| "#&|()".contains(c) || c.is_whitespace())
            .all(|word| word.is_empty() || word == "and");
        if !plain {
            return false;
        }
        let mut chars = skeleton.chars().peekable();
        let mut calls = calls.into_iter();
        union_spares(&mut chars, &mut calls) && chars.next().is_none()
    }

    type Calls<'a> = std::vec::IntoIter<(&'a str, &'a str)>;

    /// A `|` union spares intentd when every arm does.
    fn union_spares(s: &mut std::iter::Peekable<std::str::Chars>, calls: &mut Calls) -> bool {
        let mut all = true;
        loop {
            all &= intersection_spares(s, calls);
            if s.next_if_eq(&'|').is_none() {
                return all;
            }
        }
    }

    /// An `&`/`and` intersection spares intentd when any operand does: an
    /// exact non-intentd `binary_id`, or a group whose union does.
    fn intersection_spares(
        s: &mut std::iter::Peekable<std::str::Chars>,
        calls: &mut Calls,
    ) -> bool {
        let mut any = false;
        while let Some(&c) = s.peek() {
            match c {
                '|' | ')' => break,
                '#' => {
                    s.next();
                    let (name, arg) = calls.next().expect("one call per #");
                    any |= name == "binary_id"
                        && arg.strip_prefix('=').is_some_and(|binary| {
                            !binary.is_empty() && binary.split("::").next() != Some("intentd")
                        });
                }
                '(' => {
                    s.next();
                    any |= union_spares(s, calls);
                    if s.next_if_eq(&')').is_none() {
                        return false;
                    }
                }
                _ => {
                    s.next();
                }
            }
        }
        any
    }

    #[test]
    fn override_scoping_reads_every_term() {
        assert!(spares_intentd("binary_id(=intent-store::postgres_backend)"));
        assert!(spares_intentd(
            "binary_id(=intentd-test-support::hanging_fixture) & (test(=a) | test(=b))"
        ));
        assert!(spares_intentd(
            "binary_id(=intent-store::a) | (binary_id(=intent-app::b) and test(=c))"
        ));
        assert!(spares_intentd(
            "(binary_id(=intent-store::a) | binary_id(=intent-app::b)) & test(/x/)"
        ));
        assert!(!spares_intentd(
            "(binary_id(=intent-store::postgres_backend) | binary_id(=intentd::suite_e2e))"
        ));
        assert!(!spares_intentd(
            "(binary_id(=intent-store::a) | test(=b)) & test(=c)"
        ));
        assert!(!spares_intentd("binary_id(=intentd::suite_e2e)"));
        assert!(!spares_intentd("binary_id(=intentd)"));
        assert!(!spares_intentd("test(/watcher::/)"));
        assert!(!spares_intentd("binary_id(=intent-app::x) | test(=y)"));
        assert!(!spares_intentd("!binary_id(=intent-store::x)"));
        assert!(!spares_intentd("not binary_id(=intent-store::x)"));
        assert!(!spares_intentd(
            "binary_id(=intent-store::x) or test(/e2e/)"
        ));
        assert!(!spares_intentd("binary_id(=intent-store::x) + test(/e2e/)"));
        assert!(!spares_intentd("all() - binary_id(=intent-store::x)"));
        assert!(!spares_intentd("binary_id(intent-store::*)"));
        assert!(!spares_intentd("binary_id(=intent-store::x"));
        assert!(!spares_intentd(""));
        assert_eq!(parse_period("90s"), Some(Duration::from_secs(90)));
        assert_eq!(parse_period("2m"), Some(Duration::from_secs(120)));
        assert_eq!(parse_period("1.5s"), None);
    }

    /// [`NEXTEST_KILL`] is the real `[profile.default]` kill, and no override
    /// kills an intentd test sooner. An override that raises the kill for
    /// named tests needs nothing: the caps only end waits earlier.
    #[test]
    fn ceilings_match_the_nextest_kill() {
        let path = crate::source_lint::workspace_root().join(".config/nextest.toml");
        let raw = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
        let doc: toml::Table = raw
            .parse()
            .unwrap_or_else(|e| panic!("cannot parse {}: {e}", path.display()));
        let profile = doc
            .get("profile")
            .and_then(|p| p.get("default"))
            .unwrap_or_else(|| panic!("{}: no [profile.default]", path.display()));
        let slow = profile
            .get("slow-timeout")
            .unwrap_or_else(|| panic!("{}: [profile.default] has no slow-timeout", path.display()));
        assert_eq!(
            kill_of(slow, &path),
            Some(NEXTEST_KILL),
            "{}: [profile.default] kill changed; set NEXTEST_KILL_SECS in \
             intentd-test-support/src/timeout.rs to period × terminate-after",
            path.display()
        );
        let overrides = profile
            .get("overrides")
            .and_then(toml::Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let sooner: Vec<&str> = overrides
            .iter()
            .filter_map(|o| {
                let kill = kill_of(o.get("slow-timeout")?, &path)?;
                let filter = o.get("filter").and_then(toml::Value::as_str).unwrap_or("");
                (kill < NEXTEST_KILL && !spares_intentd(filter)).then_some(filter)
            })
            .collect();
        assert!(
            sooner.is_empty(),
            "{}: these overrides kill sooner than NEXTEST_KILL and may cover intentd e2e \
             tests, whose shared waits are capped at STEP_CEILING {STEP_CEILING:?}; scope \
             each term to an exact non-intentd binary_id or lower the ceilings: {sooner:?}",
            path.display()
        );
    }
}
