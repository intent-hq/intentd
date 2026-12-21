//! Lock-free Prometheus metrics for `intentd-repos`.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

/// Process-wide counters and gauges served on `GET /metrics`.
#[derive(Debug, Default)]
pub struct ReposMetrics {
    pub requests_ok: AtomicU64,
    pub requests_client_error: AtomicU64,
    pub requests_server_error: AtomicU64,
    pub active_git_ops: AtomicU64,
    pub busy_rejections: AtomicU64,
    pub quota_rejections: AtomicU64,
    pub fenced_rejections: AtomicU64,
    pub tls_handshakes_rejected: AtomicU64,
}

/// RAII guard that increments `active_git_ops` on creation and decrements on drop.
pub struct ActiveOpGuard<'a> {
    counter: &'a AtomicU64,
}

impl Drop for ActiveOpGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

impl ReposMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn track_active_op(&self) -> ActiveOpGuard<'_> {
        self.active_git_ops.fetch_add(1, Ordering::Relaxed);
        ActiveOpGuard {
            counter: &self.active_git_ops,
        }
    }

    pub fn record_status(&self, status: u16) {
        match status {
            200..=399 => self.requests_ok.fetch_add(1, Ordering::Relaxed),
            400..=499 => self.requests_client_error.fetch_add(1, Ordering::Relaxed),
            _ => self.requests_server_error.fetch_add(1, Ordering::Relaxed),
        };
    }

    pub fn record_busy(&self) {
        self.busy_rejections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_quota(&self) {
        self.quota_rejections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_fenced(&self) {
        self.fenced_rejections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_tls_rejected(&self) {
        self.tls_handshakes_rejected.fetch_add(1, Ordering::Relaxed);
    }

    /// Render metrics in Prometheus text exposition format (`0.0.4`).
    #[must_use]
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        let _ = writeln!(
            out,
            "# HELP intentd_repos_requests_total Total internal API requests by status class."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_requests_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_requests_total{{class=\"2xx\"}} {}",
            self.requests_ok.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_repos_requests_total{{class=\"4xx\"}} {}",
            self.requests_client_error.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_repos_requests_total{{class=\"5xx\"}} {}",
            self.requests_server_error.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_active_git_ops Currently active git operations."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_active_git_ops gauge");
        let _ = writeln!(
            out,
            "intentd_repos_active_git_ops {}",
            self.active_git_ops.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_busy_rejections_total Requests refused due to per-tenant concurrency cap."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_busy_rejections_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_busy_rejections_total {}",
            self.busy_rejections.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_quota_rejections_total Requests refused due to tenant quota or size limit."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_quota_rejections_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_quota_rejections_total {}",
            self.quota_rejections.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_fenced_rejections_total Ref writes refused due to stale tenant lease epoch."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_fenced_rejections_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_fenced_rejections_total {}",
            self.fenced_rejections.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_tls_handshakes_rejected_total Internal mTLS handshakes rejected."
        );
        let _ = writeln!(
            out,
            "# TYPE intentd_repos_tls_handshakes_rejected_total counter"
        );
        let _ = writeln!(
            out,
            "intentd_repos_tls_handshakes_rejected_total {}",
            self.tls_handshakes_rejected.load(Ordering::Relaxed)
        );
        out
    }
}
