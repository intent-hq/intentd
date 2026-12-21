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
    pub compactions: AtomicU64,
    pub full_repacks: AtomicU64,
    pub retired_packs_deleted: AtomicU64,
    pub orphan_objects_deleted: AtomicU64,
    pub repos_deleted: AtomicU64,
    pub quota_repairs: AtomicU64,
    pub maintenance_errors: AtomicU64,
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

    pub fn record_compaction(&self) {
        self.compactions.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_full_repack(&self) {
        self.full_repacks.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_retired_packs_deleted(&self, count: u64) {
        self.retired_packs_deleted
            .fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_orphan_objects_deleted(&self, count: u64) {
        self.orphan_objects_deleted
            .fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_repos_deleted(&self, count: u64) {
        self.repos_deleted.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_quota_repairs(&self, count: u64) {
        self.quota_repairs.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_maintenance_error(&self) {
        self.maintenance_errors.fetch_add(1, Ordering::Relaxed);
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
        let _ = writeln!(
            out,
            "# HELP intentd_repos_compactions_total Geometric pack compactions completed."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_compactions_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_compactions_total {}",
            self.compactions.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_full_repacks_total Weekly full repacks completed."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_full_repacks_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_full_repacks_total {}",
            self.full_repacks.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_retired_packs_deleted_total Retired packs deleted after retention."
        );
        let _ = writeln!(
            out,
            "# TYPE intentd_repos_retired_packs_deleted_total counter"
        );
        let _ = writeln!(
            out,
            "intentd_repos_retired_packs_deleted_total {}",
            self.retired_packs_deleted.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_orphan_objects_deleted_total Orphan pack objects swept from object storage."
        );
        let _ = writeln!(
            out,
            "# TYPE intentd_repos_orphan_objects_deleted_total counter"
        );
        let _ = writeln!(
            out,
            "intentd_repos_orphan_objects_deleted_total {}",
            self.orphan_objects_deleted.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_repos_deleted_total Unused or deleted-tenant repositories removed."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_repos_deleted_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_repos_deleted_total {}",
            self.repos_deleted.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_quota_repairs_total Repository quota counter rows repaired."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_quota_repairs_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_quota_repairs_total {}",
            self.quota_repairs.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP intentd_repos_maintenance_errors_total Background maintenance job errors."
        );
        let _ = writeln!(out, "# TYPE intentd_repos_maintenance_errors_total counter");
        let _ = writeln!(
            out,
            "intentd_repos_maintenance_errors_total {}",
            self.maintenance_errors.load(Ordering::Relaxed)
        );
        out
    }
}
