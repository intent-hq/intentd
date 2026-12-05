//! `test.block`: a job kind for the two-process job tests
//! (`intentd-orchestrator/tests/jobs_two_process.rs`), compiled only with
//! the `test-hooks` feature. A process runs it when started with
//! [`TEST_BLOCK_ENV`] set ([`handlers_from_env`]):
//!
//! - `block`: each run records itself, then blocks until it is dropped (the
//!   process is killed, the lease is lost, or the runner stops);
//! - `finish`: each run records itself and succeeds, its next run an hour
//!   away.
//!
//! A run records itself by appending `{"pid", "attempt"}` to the
//! [`RUNS_SETTING`] setting, a JSON list, under the job lease's write
//! guard. The job is periodic ([`PERIOD`], also its retry cap) with a short
//! lease ([`LEASE_TTL`]), so a killed runner's job is due and its lease
//! lapses within seconds.

use std::sync::Arc;
use std::time::Duration;

use intent_core::Error;
use serde_json::{json, Value};

use super::{JobContext, JobFuture, JobHandler, JobNext, JobSpec};

/// The switch: `block` or `finish`. Unset (or any other value), the
/// process runs no test job.
pub const TEST_BLOCK_ENV: &str = "INTENTD_TEST_BLOCK_JOB";

/// The job's kind (key `""`).
pub const KIND: &str = "test.block";

/// The setting each run appends itself to.
pub const RUNS_SETTING: &str = "test.block.runs";

/// The job lease's TTL.
pub const LEASE_TTL: Duration = Duration::from_secs(3);

/// The job's period, so its retry delay is at most this (±10 %).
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
}

/// The `test.block` handler.
pub struct TestBlockJob {
    mode: Mode,
}

impl TestBlockJob {
    #[must_use]
    pub fn new(mode: Mode) -> Self {
        Self { mode }
    }
}

/// The test job's handler when [`TEST_BLOCK_ENV`] names a mode; none
/// otherwise.
#[must_use]
pub fn handlers_from_env() -> Vec<Arc<dyn JobHandler>> {
    std::env::var(TEST_BLOCK_ENV)
        .ok()
        .and_then(|value| Mode::parse(&value))
        .map(|mode| vec![Arc::new(TestBlockJob::new(mode)) as Arc<dyn JobHandler>])
        .unwrap_or_default()
}

impl JobHandler for TestBlockJob {
    fn spec(&self) -> JobSpec {
        JobSpec::periodic(KIND, PERIOD).with_lease_ttl(LEASE_TTL)
    }

    fn run(&self, ctx: JobContext) -> JobFuture {
        let mode = self.mode;
        Box::pin(async move {
            let store = ctx.services().store();
            let mut runs: Vec<Value> = match store.get_setting(RUNS_SETTING).await? {
                Some(value) => serde_json::from_str(&value)
                    .map_err(|e| Error::Internal(format!("{RUNS_SETTING}: {e}")))?,
                None => Vec::new(),
            };
            runs.push(json!({ "pid": std::process::id(), "attempt": ctx.run().attempt }));
            store
                .set_setting(RUNS_SETTING, &Value::Array(runs).to_string())
                .await?;
            tracing::info!(
                kind = KIND,
                attempt = ctx.run().attempt,
                ?mode,
                "test job ran"
            );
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
    fn the_job_is_periodic_with_a_short_lease() {
        let spec = TestBlockJob::new(Mode::Block).spec();
        assert_eq!(spec.kind, KIND);
        assert_eq!(spec.key, "");
        assert_eq!(spec.period, Some(PERIOD));
        assert_eq!(spec.lease_ttl, LEASE_TTL);
        assert_eq!(spec.first_delay, Duration::ZERO);
    }
}
