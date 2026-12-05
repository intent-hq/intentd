//! Test-only job kinds for the two-process job tests
//! (`intentd-orchestrator/tests/jobs_two_process.rs`), compiled only with
//! the `test-hooks` feature. A process runs them when started with
//! [`TEST_BLOCK_ENV`] set ([`handlers_from_env`]):
//!
//! - `block`: [`KIND`], whose runs record themselves and then block until
//!   they are dropped (the process is killed, the lease is lost, or the
//!   runner stops);
//! - `finish`: [`KIND`] and [`PROBE_KIND`], whose runs record themselves
//!   and succeed, their next run an hour away. Only a `finish` process has
//!   a [`PROBE_KIND`] handler, so a test that seeds that job due can tell
//!   which process runs it.
//!
//! A run records itself by appending `{"kind", "pid", "attempt"}` to its
//! kind's setting ([`runs_setting`]), a JSON list, under the job lease's
//! write guard. Both jobs are periodic ([`PERIOD`], also the retry cap), so a
//! killed runner's job is due again within seconds; [`LEASE_TTL`] stays
//! well above the keeper's renewal at half of it, so a live run keeps its
//! lease on a loaded runner.

use std::sync::Arc;
use std::time::Duration;

use intent_core::Error;
use serde_json::{json, Value};

use super::{JobContext, JobFuture, JobHandler, JobNext, JobSpec};

/// The switch: `block` or `finish`. Unset (or any other value), the
/// process runs no test job.
pub const TEST_BLOCK_ENV: &str = "INTENTD_TEST_BLOCK_JOB";

/// The job a `block` or `finish` process runs (key `""`).
pub const KIND: &str = "test.block";

/// The job only a `finish` process runs (key `""`).
pub const PROBE_KIND: &str = "test.probe";

/// The setting each run of `kind` appends itself to: one per kind, so runs
/// of the two kinds, which may overlap, never write the same row.
#[must_use]
pub fn runs_setting(kind: &str) -> String {
    format!("{kind}.runs")
}

/// The job leases' TTL.
pub const LEASE_TTL: Duration = Duration::from_secs(10);

/// The jobs' period, so a retry delay is at most this (±10 %).
pub const PERIOD: Duration = Duration::from_secs(2);

/// What a run does after it recorded itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Block,
    Finish,
}

impl Mode {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "block" => Some(Self::Block),
            "finish" => Some(Self::Finish),
            _ => None,
        }
    }

    /// The kinds a process in this mode runs.
    fn kinds(self) -> &'static [&'static str] {
        match self {
            Self::Block => &[KIND],
            Self::Finish => &[KIND, PROBE_KIND],
        }
    }
}

/// The handler of one test kind.
pub struct TestBlockJob {
    kind: &'static str,
    mode: Mode,
}

impl TestBlockJob {
    #[must_use]
    pub fn new(kind: &'static str, mode: Mode) -> Self {
        Self { kind, mode }
    }
}

/// The test jobs' handlers when [`TEST_BLOCK_ENV`] names a mode; none
/// otherwise.
#[must_use]
pub fn handlers_from_env() -> Vec<Arc<dyn JobHandler>> {
    let Some(mode) = std::env::var(TEST_BLOCK_ENV)
        .ok()
        .and_then(|value| Mode::parse(&value))
    else {
        return Vec::new();
    };
    mode.kinds()
        .iter()
        .map(|kind| Arc::new(TestBlockJob::new(kind, mode)) as Arc<dyn JobHandler>)
        .collect()
}

impl JobHandler for TestBlockJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(self.kind, PERIOD).with_lease_ttl(LEASE_TTL)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let (kind, mode) = (self.kind, self.mode);
        Box::pin(async move {
            // A read-modify-write, safe only because the setting is this
            // kind's and its job lease runs one run of the kind at a time;
            // not a pattern for writes shared across jobs.
            let store = ctx.services().store();
            let setting = runs_setting(kind);
            let mut runs: Vec<Value> = match store.get_setting(&setting).await? {
                Some(value) => serde_json::from_str(&value)
                    .map_err(|e| Error::Internal(format!("{setting}: {e}")))?,
                None => Vec::new(),
            };
            let attempt = ctx.run().attempt;
            runs.push(json!({ "kind": kind, "pid": std::process::id(), "attempt": attempt }));
            store
                .set_setting(&setting, &Value::Array(runs).to_string())
                .await?;
            tracing::info!(kind, attempt, ?mode, "test job ran");
            match mode {
                Mode::Block => std::future::pending().await,
                Mode::Finish => Ok(JobNext::After(Duration::from_secs(3600))),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_switch_names_a_mode() {
        assert_eq!(Mode::parse("block"), Some(Mode::Block));
        assert_eq!(Mode::parse("finish"), Some(Mode::Finish));
        assert_eq!(Mode::parse(""), None);
        assert_eq!(Mode::parse("1"), None);
    }

    #[test]
    fn each_kind_records_its_runs_in_its_own_setting() {
        assert_eq!(runs_setting(KIND), "test.block.runs");
        assert_eq!(runs_setting(PROBE_KIND), "test.probe.runs");
    }

    #[test]
    fn only_a_finish_process_runs_the_probe() {
        assert_eq!(Mode::Block.kinds(), &[KIND]);
        assert_eq!(Mode::Finish.kinds(), &[KIND, PROBE_KIND]);
    }

    #[test]
    fn the_jobs_are_periodic_with_a_lease_well_above_renewal() {
        for kind in [KIND, PROBE_KIND] {
            let spec = TestBlockJob::new(kind, Mode::Finish).spec();
            assert_eq!(spec.kind, kind);
            assert_eq!(spec.key, "");
            assert_eq!(spec.period, Some(PERIOD));
            assert_eq!(spec.lease_ttl, LEASE_TTL);
            assert_eq!(spec.first_delay, Duration::ZERO);
        }
    }
}
