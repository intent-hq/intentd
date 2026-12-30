//! The whole host's CPU and memory use (node-link.md "Resources"): what a
//! machine reports with its load, and what a backend shows as its own.
//!
//! One sampler serves the daemon. CPU use is a delta between two
//! refreshes, so the first sample has none; later ones are smoothed so a
//! one-tick spike does not swing the reading.

use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use intent_core::node_link::HostResources;

/// Weight of the newest CPU reading in the moving average.
const CPU_SMOOTHING: f32 = 0.5;

/// A CPU refresh older than this starts the average over: a delta over a
/// long idle gap says nothing about the last few seconds.
const CPU_STALE: std::time::Duration = std::time::Duration::from_secs(10);

/// Samples the host. Not shared: [`sample_host`] holds the daemon's one.
pub struct HostSampler {
    /// `None` where sysinfo does not support the platform.
    system: Option<sysinfo::System>,
    cpu_refreshed: Option<Instant>,
    cpu_average: Option<f32>,
}

impl Default for HostSampler {
    fn default() -> Self {
        Self::new()
    }
}

impl HostSampler {
    #[must_use]
    pub fn new() -> Self {
        Self {
            system: sysinfo::System::new().ok(),
            cpu_refreshed: None,
            cpu_average: None,
        }
    }

    /// The host now: memory always (when the platform reports it), CPU
    /// once two refreshes are far enough apart. A call sooner than the
    /// platform's minimum interval keeps the last CPU reading; one more
    /// than [`CPU_STALE`] after the last refresh starts over, with no CPU.
    pub fn sample(&mut self) -> Option<HostResources> {
        let system = self.system.as_mut()?;
        let now = Instant::now();
        // A refresh long ago would average over the whole idle gap: start over.
        if self
            .cpu_refreshed
            .is_some_and(|at| now.duration_since(at) > CPU_STALE)
        {
            self.cpu_refreshed = None;
            self.cpu_average = None;
        }
        let due = self
            .cpu_refreshed
            .is_none_or(|at| now.duration_since(at) >= sysinfo::MINIMUM_CPU_UPDATE_INTERVAL);
        if due {
            system.refresh_cpu_usage();
            if self.cpu_refreshed.is_some() {
                self.cpu_average = Some(smooth(self.cpu_average, system.global_cpu_usage()));
            }
            self.cpu_refreshed = Some(now);
        }
        system.refresh_memory();
        let total = system.total_memory();
        let cpus = system.cpus().len();
        (total > 0).then(|| HostResources {
            cpu_percent: self.cpu_average.map(percent),
            memory_used_bytes: system.used_memory().min(total),
            memory_total_bytes: total,
            load_average_percent: load_average_percent(cpus),
        })
    }
}

/// Samples whole-host CPU usage across all cores (`[0.0, 100.0]`) for
/// `system.status.hostCpuPercent`, independent of process-scoped refreshes.
pub struct HostCpuSampler {
    /// `None` where sysinfo does not support the platform.
    system: Option<sysinfo::System>,
    refreshed: Option<Instant>,
    last: Option<f32>,
}

impl Default for HostCpuSampler {
    fn default() -> Self {
        Self::new()
    }
}

impl HostCpuSampler {
    #[must_use]
    pub fn new() -> Self {
        Self {
            system: sysinfo::System::new().ok(),
            refreshed: None,
            last: None,
        }
    }

    /// Sample whole-host CPU usage across all cores (`[0.0, 100.0]`).
    /// The first call establishes the baseline and returns `None`; subsequent
    /// calls at least `sysinfo::MINIMUM_CPU_UPDATE_INTERVAL` later publish the
    /// latest delta. Calls inside that interval return the previous reading.
    pub fn sample(&mut self) -> Option<f32> {
        let system = self.system.as_mut()?;
        let now = Instant::now();
        let due = self
            .refreshed
            .is_none_or(|at| now.duration_since(at) >= sysinfo::MINIMUM_CPU_UPDATE_INTERVAL);
        if due {
            system.refresh_cpu_usage();
            if self.refreshed.is_some() {
                self.last = sanitize_host_cpu_percent(system.global_cpu_usage());
            }
            self.refreshed = Some(now);
        }
        self.last
    }
}

/// Validate and clamp a whole-host CPU percentage into `[0.0, 100.0]`.
/// Rejects non-finite and negative readings and normalizes `-0.0` to `0.0`.
#[must_use]
pub fn sanitize_host_cpu_percent(value: f32) -> Option<f32> {
    if !value.is_finite() || value < 0.0 {
        return None;
    }
    let clamped = value.min(100.0);
    Some(if clamped == 0.0 { 0.0 } else { clamped })
}

/// The host's 1-, 5-, and 15-minute load averages; `None` on Windows, which
/// has no load average, or when the OS returns invalid readings.
#[must_use]
pub fn sample_load_average() -> Option<(f64, f64, f64)> {
    if cfg!(windows) {
        return None;
    }
    let load = sysinfo::System::load_average().ok()?;
    validate_load_average(load.one, load.five, load.fifteen)
}

fn validate_load_average(one: f64, five: f64, fifteen: f64) -> Option<(f64, f64, f64)> {
    let valid = |v: f64| v.is_finite() && v >= 0.0;
    (valid(one) && valid(five) && valid(fifteen)).then_some((one, five, fifteen))
}

/// The 1-minute load average per logical CPU, × 100; `None` on Windows,
/// which has no load average.
fn load_average_percent(cpus: usize) -> Option<u16> {
    if cfg!(windows) {
        return None;
    }
    let one = sysinfo::System::load_average().ok()?.one;
    let cpus = if cpus == 0 {
        std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
    } else {
        cpus
    };
    per_cpu_percent(one, cpus)
}

/// `load` (runnable tasks) per CPU as a whole percentage, saturating.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    reason = "clamped to u16's range before the cast; a CPU count fits f64"
)]
fn per_cpu_percent(load: f64, cpus: usize) -> Option<u16> {
    if !load.is_finite() || load < 0.0 || cpus == 0 {
        return None;
    }
    Some(
        (load * 100.0 / cpus as f64)
            .round()
            .min(f64::from(u16::MAX)) as u16,
    )
}

/// The daemon's host sample, from its one shared sampler.
#[must_use]
pub fn sample_host() -> Option<HostResources> {
    static SAMPLER: OnceLock<Mutex<HostSampler>> = OnceLock::new();
    SAMPLER
        .get_or_init(|| Mutex::new(HostSampler::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .sample()
}

/// Free memory below this share of the total (capped at
/// [`LOW_MEMORY_CAP_BYTES`]) counts as low.
const LOW_MEMORY_DIVISOR: u64 = 10;
const LOW_MEMORY_CAP_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// This host's memory when it is low: a starved host can stall an agent
/// past its startup timeout, and the bare timeout reads as an Intent fault
/// (intent-hq/intent#9062).
#[derive(Debug, Clone, Copy)]
pub struct LowMemory {
    pub free_bytes: u64,
    pub total_bytes: u64,
}

impl LowMemory {
    /// The host's memory now, when it is low.
    #[must_use]
    pub fn sample() -> Option<Self> {
        let host = sample_host()?;
        Self::from_counts(
            host.memory_total_bytes
                .saturating_sub(host.memory_used_bytes),
            host.memory_total_bytes,
        )
    }

    fn from_counts(free_bytes: u64, total_bytes: u64) -> Option<Self> {
        let threshold = (total_bytes / LOW_MEMORY_DIVISOR).min(LOW_MEMORY_CAP_BYTES);
        (total_bytes > 0 && free_bytes < threshold).then_some(Self {
            free_bytes,
            total_bytes,
        })
    }

    /// "0.9 GB of 16.0 GB free".
    #[must_use]
    pub fn summary(&self) -> String {
        format!(
            "{} GB of {} GB free",
            gigabytes(self.free_bytes),
            gigabytes(self.total_bytes)
        )
    }
}

/// The platform's memory monitor, for advice text.
#[must_use]
pub fn memory_monitor_name() -> &'static str {
    if cfg!(target_os = "macos") {
        "Activity Monitor"
    } else if cfg!(windows) {
        "Task Manager"
    } else {
        "a system monitor such as top"
    }
}

/// Bytes as gigabytes with one decimal.
#[expect(clippy::cast_precision_loss, reason = "display only")]
fn gigabytes(bytes: u64) -> String {
    format!("{:.1}", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
}

/// The moving average after `reading` (a percentage).
fn smooth(average: Option<f32>, reading: f32) -> f32 {
    let reading = if reading.is_finite() {
        reading.clamp(0.0, 100.0)
    } else {
        0.0
    };
    average.map_or(reading, |average| {
        average + CPU_SMOOTHING * (reading - average)
    })
}

/// A whole percentage, 0-100.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "clamped to 0-100 first"
)]
fn percent(value: f32) -> u8 {
    value.round().clamp(0.0, 100.0) as u8
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_average_follows_readings_and_stays_in_range() {
        assert!((smooth(None, 40.0) - 40.0).abs() < f32::EPSILON);
        assert!((smooth(Some(40.0), 80.0) - 60.0).abs() < f32::EPSILON);
        assert!((smooth(Some(10.0), 250.0) - 55.0).abs() < f32::EPSILON);
        assert!((smooth(Some(10.0), f32::NAN) - 5.0).abs() < f32::EPSILON);
        assert_eq!(percent(99.6), 100);
        assert_eq!(percent(-3.0), 0);
        assert_eq!(percent(34.4), 34);
    }

    #[test]
    fn the_load_average_is_per_cpu_and_saturates() {
        assert_eq!(per_cpu_percent(3.0, 4), Some(75));
        assert_eq!(per_cpu_percent(12.5, 4), Some(313));
        assert_eq!(per_cpu_percent(1e9, 1), Some(u16::MAX));
        assert_eq!(per_cpu_percent(f64::NAN, 4), None);
        assert_eq!(per_cpu_percent(-1.0, 4), None);
        assert_eq!(per_cpu_percent(1.0, 0), None);
    }

    #[test]
    fn host_cpu_percent_sanitizes_and_clamps_readings() {
        assert_eq!(sanitize_host_cpu_percent(0.0), Some(0.0));
        let neg_zero = sanitize_host_cpu_percent(-0.0).unwrap();
        assert_eq!(neg_zero.to_bits(), 0.0_f32.to_bits());
        assert_eq!(sanitize_host_cpu_percent(42.5), Some(42.5));
        assert_eq!(sanitize_host_cpu_percent(100.0), Some(100.0));
        assert_eq!(sanitize_host_cpu_percent(104.2), Some(100.0));
        assert_eq!(sanitize_host_cpu_percent(-0.1), None);
        assert_eq!(sanitize_host_cpu_percent(f32::NAN), None);
        assert_eq!(sanitize_host_cpu_percent(f32::INFINITY), None);
        assert_eq!(sanitize_host_cpu_percent(f32::NEG_INFINITY), None);
    }

    #[test]
    fn host_cpu_sampler_reports_after_second_refresh() {
        let mut sampler = HostCpuSampler::new();
        if sampler.system.is_none() {
            eprintln!("skipping: sysinfo unavailable on this platform");
            return;
        }
        assert_eq!(sampler.sample(), None, "first refresh only sets baseline");
        assert_eq!(sampler.sample(), None, "too soon for a second CPU refresh");
        // timing-guard: CPU use is a delta over the platform's minimum interval
        std::thread::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL);
        let reading = sampler.sample();
        assert!(
            reading.is_some_and(|pct| (0.0..=100.0).contains(&pct)),
            "{reading:?}"
        );
    }

    #[test]
    fn load_average_triple_rejects_non_finite_and_negative_values() {
        assert_eq!(
            validate_load_average(1.42, 1.18, 0.95),
            Some((1.42, 1.18, 0.95))
        );
        assert_eq!(validate_load_average(0.0, 0.0, 0.0), Some((0.0, 0.0, 0.0)));
        assert_eq!(validate_load_average(-0.1, 1.0, 1.0), None);
        assert_eq!(validate_load_average(1.0, f64::NAN, 1.0), None);
        assert_eq!(validate_load_average(1.0, 1.0, f64::INFINITY), None);
    }

    /// A refresh long ago would average CPU over the whole idle gap, so the
    /// sampler starts over and reports no CPU until a fresh pair exists.
    #[test]
    fn a_stale_cpu_reading_is_dropped() {
        let mut sampler = HostSampler::new();
        if sampler.sample().is_none() {
            eprintln!("skipping: this platform reports no memory");
            return;
        }
        sampler.cpu_average = Some(50.0);
        sampler.cpu_refreshed = Instant::now().checked_sub(CPU_STALE * 2);
        let after_gap = sampler.sample().unwrap();
        assert_eq!(after_gap.cpu_percent, None, "{after_gap:?}");
        assert_eq!(sampler.cpu_average, None);
    }

    /// Memory comes with the first sample; CPU only from the second one
    /// taken after the platform's minimum interval.
    #[test]
    fn cpu_comes_from_the_second_sample() {
        let mut sampler = HostSampler::new();
        let Some(first) = sampler.sample() else {
            eprintln!("skipping: this platform reports no memory");
            return;
        };
        assert!(first.memory_total_bytes > 0);
        assert!(first.memory_used_bytes <= first.memory_total_bytes);
        assert_eq!(first.cpu_percent, None, "one refresh has no delta");
        let soon = sampler.sample().unwrap();
        assert_eq!(soon.cpu_percent, None, "too soon for a second CPU refresh");
        // timing-guard: CPU use is a delta over the platform's minimum interval
        std::thread::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL);
        let later = sampler.sample().unwrap();
        assert!(later.cpu_percent.is_some_and(|cpu| cpu <= 100), "{later:?}");
    }
}
