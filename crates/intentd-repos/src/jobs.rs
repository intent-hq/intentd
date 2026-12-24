//! Lease-guarded background maintenance jobs for `intentd-repos` (A3d-R8).
//!
//! Re-exports the shared [`intent_repo_engine::jobs`] runner and wires
//! [`ReposMetrics`] into [`MaintenanceMetrics`].

pub use intent_repo_engine::jobs::{
    CompactionPassSummary, MaintenanceConfig, MaintenanceMetrics, MaintenanceRunner,
    NoopMaintenanceMetrics, SweepSummary, DEFAULT_COMPACTION_SCAN_INTERVAL, DEFAULT_LEASE_TTL,
    DEFAULT_ORPHAN_SWEEP_INTERVAL, DEFAULT_QUOTA_UPKEEP_INTERVAL, DEFAULT_RETENTION_INTERVAL,
    DEFAULT_UNUSED_REPO_INTERVAL, SCOPE_COMPACT, SCOPE_DELETE_UNUSED, SCOPE_ORPHAN_SWEEP,
    SCOPE_QUOTA_UPKEEP, SCOPE_RETENTION, SCOPE_TENANT_DELETE,
};

use crate::metrics::ReposMetrics;

impl MaintenanceMetrics for ReposMetrics {
    fn record_compaction(&self) {
        Self::record_compaction(self);
    }

    fn record_full_repack(&self) {
        Self::record_full_repack(self);
    }

    fn record_retired_packs_deleted(&self, count: u64) {
        Self::record_retired_packs_deleted(self, count);
    }

    fn record_orphan_objects_deleted(&self, count: u64) {
        Self::record_orphan_objects_deleted(self, count);
    }

    fn record_repos_deleted(&self, count: u64) {
        Self::record_repos_deleted(self, count);
    }

    fn record_quota_repairs(&self, count: u64) {
        Self::record_quota_repairs(self, count);
    }

    fn record_maintenance_error(&self) {
        Self::record_maintenance_error(self);
    }
}
