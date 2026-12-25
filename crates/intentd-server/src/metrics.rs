//! Lock-free Prometheus metrics for `intentd-server`.
//!
//! All labels are bounded, low-cardinality static values (never tenant IDs or
//! workspace IDs) so metric series count stays constant regardless of tenant
//! scale.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

/// Live point-in-time gauges sampled when `GET /metrics` is scraped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerMetricsSnapshot {
    pub tenants_owner: usize,
    pub tenants_replica: usize,
    pub clients_connected: usize,
    pub guest_connections: usize,
    pub tenants_migrating: usize,
    pub ready: bool,
    /// `"connected"`, `"disconnected"`, or `"not_used"`.
    pub nats_state: &'static str,
    /// `Some("ok")`, `Some("unhealthy")`, or `None` when object storage is not installed.
    pub object_storage_health: Option<&'static str>,
    pub tokio_alive_tasks: usize,
}

/// Process-wide lock-free counters served on `GET /metrics`.
#[derive(Debug, Default)]
pub struct ServerMetrics {
    pub connections_public: AtomicU64,
    pub connections_router_mtls: AtomicU64,
    pub connections_server_peer_mtls: AtomicU64,
    pub tls_handshakes_rejected: AtomicU64,
    pub upgrades_dispatched_public: AtomicU64,
    pub upgrades_dispatched_router_mtls: AtomicU64,
    pub rejections_bad_request: AtomicU64,
    pub rejections_forbidden: AtomicU64,
    pub rejections_not_found: AtomicU64,
    pub rejections_misdirected: AtomicU64,
    pub rejections_upgrade_required: AtomicU64,
    pub rejections_other: AtomicU64,
    pub internal_forward_rpc_streams: AtomicU64,
    pub internal_forward_tunnel_streams: AtomicU64,
    pub tenant_mounts: AtomicU64,
    pub tenant_unmounts: AtomicU64,
    pub health_requests_health: AtomicU64,
    pub health_requests_ready: AtomicU64,
    pub health_requests_metrics: AtomicU64,
    pub health_requests_other: AtomicU64,
}

impl ServerMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_public_connection(&self) {
        self.connections_public.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_router_mtls_connection(&self) {
        self.connections_router_mtls.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_server_peer_mtls_connection(&self) {
        self.connections_server_peer_mtls
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_tls_rejected(&self) {
        self.tls_handshakes_rejected.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_public_upgrade_dispatched(&self) {
        self.upgrades_dispatched_public
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_router_mtls_upgrade_dispatched(&self) {
        self.upgrades_dispatched_router_mtls
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_rejection(&self, status_code: u16) {
        match status_code {
            400 => self.rejections_bad_request.fetch_add(1, Ordering::Relaxed),
            403 => self.rejections_forbidden.fetch_add(1, Ordering::Relaxed),
            404 => self.rejections_not_found.fetch_add(1, Ordering::Relaxed),
            421 => self.rejections_misdirected.fetch_add(1, Ordering::Relaxed),
            426 => self
                .rejections_upgrade_required
                .fetch_add(1, Ordering::Relaxed),
            _ => self.rejections_other.fetch_add(1, Ordering::Relaxed),
        };
    }

    pub fn record_internal_forward_rpc(&self) {
        self.internal_forward_rpc_streams
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_internal_forward_tunnel(&self) {
        self.internal_forward_tunnel_streams
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_tenant_mount(&self) {
        self.tenant_mounts.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_tenant_unmount(&self) {
        self.tenant_unmounts.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_health_endpoint(&self) {
        self.health_requests_health.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_ready_endpoint(&self) {
        self.health_requests_ready.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_metrics_endpoint(&self) {
        self.health_requests_metrics.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_other_health_endpoint(&self) {
        self.health_requests_other.fetch_add(1, Ordering::Relaxed);
    }

    /// Render metrics in Prometheus text exposition format (`0.0.4`).
    #[must_use]
    pub fn render_prometheus(&self, snap: &ServerMetricsSnapshot) -> String {
        let mut out = String::with_capacity(2048);

        let _ = writeln!(
            out,
            "# HELP intentd_server_tenants_mounted Currently mounted tenants by role."
        );
        let _ = writeln!(out, "# TYPE intentd_server_tenants_mounted gauge");
        let _ = writeln!(
            out,
            "intentd_server_tenants_mounted{{role=\"owner\"}} {}",
            snap.tenants_owner
        );
        let _ = writeln!(
            out,
            "intentd_server_tenants_mounted{{role=\"replica\"}} {}",
            snap.tenants_replica
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_clients_connected Active client WebSocket connections across mounted tenants."
        );
        let _ = writeln!(out, "# TYPE intentd_server_clients_connected gauge");
        let _ = writeln!(
            out,
            "intentd_server_clients_connected {}",
            snap.clients_connected
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_guest_connections Active guest connections across mounted tenants."
        );
        let _ = writeln!(out, "# TYPE intentd_server_guest_connections gauge");
        let _ = writeln!(
            out,
            "intentd_server_guest_connections {}",
            snap.guest_connections
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_tenants_migrating Tenants currently running start-up storage migration."
        );
        let _ = writeln!(out, "# TYPE intentd_server_tenants_migrating gauge");
        let _ = writeln!(
            out,
            "intentd_server_tenants_migrating {}",
            snap.tenants_migrating
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_ready Whether this server process is currently ready to serve traffic (1 = ready, 0 = not ready)."
        );
        let _ = writeln!(out, "# TYPE intentd_server_ready gauge");
        let _ = writeln!(out, "intentd_server_ready {}", u8::from(snap.ready));

        if snap.nats_state != "not_used" {
            let _ = writeln!(
                out,
                "# HELP intentd_server_nats_connected Whether the NATS event link is connected (1 = connected, 0 = disconnected)."
            );
            let _ = writeln!(out, "# TYPE intentd_server_nats_connected gauge");
            let _ = writeln!(
                out,
                "intentd_server_nats_connected {}",
                u8::from(snap.nats_state == "connected")
            );
        }

        if let Some(health) = snap.object_storage_health {
            let _ = writeln!(
                out,
                "# HELP intentd_server_object_storage_ok Whether the configured object storage backend is healthy (1 = ok, 0 = unhealthy)."
            );
            let _ = writeln!(out, "# TYPE intentd_server_object_storage_ok gauge");
            let _ = writeln!(
                out,
                "intentd_server_object_storage_ok {}",
                u8::from(health == "ok")
            );
        }

        let _ = writeln!(
            out,
            "# HELP intentd_server_tokio_alive_tasks Currently alive Tokio runtime tasks."
        );
        let _ = writeln!(out, "# TYPE intentd_server_tokio_alive_tasks gauge");
        let _ = writeln!(
            out,
            "intentd_server_tokio_alive_tasks {}",
            snap.tokio_alive_tasks
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_connections_total Total accepted connections by listener hop class."
        );
        let _ = writeln!(out, "# TYPE intentd_server_connections_total counter");
        let _ = writeln!(
            out,
            "intentd_server_connections_total{{hop=\"public\"}} {}",
            self.connections_public.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_connections_total{{hop=\"router_mtls\"}} {}",
            self.connections_router_mtls.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_connections_total{{hop=\"server_peer_mtls\"}} {}",
            self.connections_server_peer_mtls.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_tls_handshakes_rejected_total TLS/mTLS handshakes rejected."
        );
        let _ = writeln!(
            out,
            "# TYPE intentd_server_tls_handshakes_rejected_total counter"
        );
        let _ = writeln!(
            out,
            "intentd_server_tls_handshakes_rejected_total {}",
            self.tls_handshakes_rejected.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_upgrades_dispatched_total Tenant WebSocket upgrades dispatched by hop class."
        );
        let _ = writeln!(
            out,
            "# TYPE intentd_server_upgrades_dispatched_total counter"
        );
        let _ = writeln!(
            out,
            "intentd_server_upgrades_dispatched_total{{hop=\"public\"}} {}",
            self.upgrades_dispatched_public.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_upgrades_dispatched_total{{hop=\"router_mtls\"}} {}",
            self.upgrades_dispatched_router_mtls.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_upgrades_rejected_total HTTP/upgrade requests rejected before tenant dispatch by reason."
        );
        let _ = writeln!(out, "# TYPE intentd_server_upgrades_rejected_total counter");
        let _ = writeln!(
            out,
            "intentd_server_upgrades_rejected_total{{reason=\"bad_request\"}} {}",
            self.rejections_bad_request.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_upgrades_rejected_total{{reason=\"forbidden\"}} {}",
            self.rejections_forbidden.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_upgrades_rejected_total{{reason=\"not_found\"}} {}",
            self.rejections_not_found.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_upgrades_rejected_total{{reason=\"misdirected\"}} {}",
            self.rejections_misdirected.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_upgrades_rejected_total{{reason=\"upgrade_required\"}} {}",
            self.rejections_upgrade_required.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_upgrades_rejected_total{{reason=\"other\"}} {}",
            self.rejections_other.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_internal_forward_streams_total Internal server-to-server forwarding streams accepted."
        );
        let _ = writeln!(
            out,
            "# TYPE intentd_server_internal_forward_streams_total counter"
        );
        let _ = writeln!(
            out,
            "intentd_server_internal_forward_streams_total{{kind=\"rpc\"}} {}",
            self.internal_forward_rpc_streams.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_internal_forward_streams_total{{kind=\"tunnel\"}} {}",
            self.internal_forward_tunnel_streams.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_tenant_mounts_total Total tenant mounts onto the shared listener."
        );
        let _ = writeln!(out, "# TYPE intentd_server_tenant_mounts_total counter");
        let _ = writeln!(
            out,
            "intentd_server_tenant_mounts_total {}",
            self.tenant_mounts.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_tenant_unmounts_total Total tenant unmounts from the shared listener."
        );
        let _ = writeln!(out, "# TYPE intentd_server_tenant_unmounts_total counter");
        let _ = writeln!(
            out,
            "intentd_server_tenant_unmounts_total {}",
            self.tenant_unmounts.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP intentd_server_health_requests_total Requests handled by the dedicated plain-HTTP probe and metrics listener."
        );
        let _ = writeln!(out, "# TYPE intentd_server_health_requests_total counter");
        let _ = writeln!(
            out,
            "intentd_server_health_requests_total{{endpoint=\"health\"}} {}",
            self.health_requests_health.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_health_requests_total{{endpoint=\"ready\"}} {}",
            self.health_requests_ready.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_health_requests_total{{endpoint=\"metrics\"}} {}",
            self.health_requests_metrics.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "intentd_server_health_requests_total{{endpoint=\"other\"}} {}",
            self.health_requests_other.load(Ordering::Relaxed)
        );

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_renders_counters_and_gauges_with_optional_nats_and_object_storage() {
        let m = ServerMetrics::new();
        m.record_public_connection();
        m.record_router_mtls_connection();
        m.record_server_peer_mtls_connection();
        m.record_tls_rejected();
        m.record_public_upgrade_dispatched();
        m.record_router_mtls_upgrade_dispatched();
        m.record_rejection(400);
        m.record_rejection(403);
        m.record_rejection(404);
        m.record_rejection(421);
        m.record_rejection(426);
        m.record_rejection(500);
        m.record_internal_forward_rpc();
        m.record_internal_forward_tunnel();
        m.record_tenant_mount();
        m.record_tenant_mount();
        m.record_tenant_unmount();
        m.record_health_endpoint();
        m.record_ready_endpoint();
        m.record_metrics_endpoint();
        m.record_other_health_endpoint();

        let snap = ServerMetricsSnapshot {
            tenants_owner: 2,
            tenants_replica: 1,
            clients_connected: 5,
            guest_connections: 3,
            tenants_migrating: 0,
            ready: true,
            nats_state: "connected",
            object_storage_health: Some("ok"),
            tokio_alive_tasks: 42,
        };
        let text = m.render_prometheus(&snap);
        assert!(text.ends_with('\n'));
        for expected in [
            "intentd_server_tenants_mounted{role=\"owner\"} 2\n",
            "intentd_server_tenants_mounted{role=\"replica\"} 1\n",
            "intentd_server_clients_connected 5\n",
            "intentd_server_guest_connections 3\n",
            "intentd_server_tenants_migrating 0\n",
            "intentd_server_ready 1\n",
            "intentd_server_nats_connected 1\n",
            "intentd_server_object_storage_ok 1\n",
            "intentd_server_tokio_alive_tasks 42\n",
            "intentd_server_connections_total{hop=\"public\"} 1\n",
            "intentd_server_connections_total{hop=\"router_mtls\"} 1\n",
            "intentd_server_connections_total{hop=\"server_peer_mtls\"} 1\n",
            "intentd_server_tls_handshakes_rejected_total 1\n",
            "intentd_server_upgrades_dispatched_total{hop=\"public\"} 1\n",
            "intentd_server_upgrades_dispatched_total{hop=\"router_mtls\"} 1\n",
            "intentd_server_upgrades_rejected_total{reason=\"bad_request\"} 1\n",
            "intentd_server_upgrades_rejected_total{reason=\"forbidden\"} 1\n",
            "intentd_server_upgrades_rejected_total{reason=\"not_found\"} 1\n",
            "intentd_server_upgrades_rejected_total{reason=\"misdirected\"} 1\n",
            "intentd_server_upgrades_rejected_total{reason=\"upgrade_required\"} 1\n",
            "intentd_server_upgrades_rejected_total{reason=\"other\"} 1\n",
            "intentd_server_internal_forward_streams_total{kind=\"rpc\"} 1\n",
            "intentd_server_internal_forward_streams_total{kind=\"tunnel\"} 1\n",
            "intentd_server_tenant_mounts_total 2\n",
            "intentd_server_tenant_unmounts_total 1\n",
            "intentd_server_health_requests_total{endpoint=\"health\"} 1\n",
            "intentd_server_health_requests_total{endpoint=\"ready\"} 1\n",
            "intentd_server_health_requests_total{endpoint=\"metrics\"} 1\n",
            "intentd_server_health_requests_total{endpoint=\"other\"} 1\n",
        ] {
            assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
        }

        // Unconfigured NATS and object storage omit their optional gauges.
        let minimal = ServerMetricsSnapshot {
            tenants_owner: 0,
            tenants_replica: 0,
            clients_connected: 0,
            guest_connections: 0,
            tenants_migrating: 1,
            ready: false,
            nats_state: "not_used",
            object_storage_health: None,
            tokio_alive_tasks: 1,
        };
        let minimal_text = m.render_prometheus(&minimal);
        assert!(minimal_text.contains("intentd_server_ready 0\n"));
        assert!(minimal_text.contains("intentd_server_tenants_migrating 1\n"));
        assert!(!minimal_text.contains("intentd_server_nats_connected"));
        assert!(!minimal_text.contains("intentd_server_object_storage_ok"));
    }
}
