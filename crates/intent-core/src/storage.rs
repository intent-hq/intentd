//! Storage monitoring, consumption-rate prediction, and prioritized cleanup
//! domain types (PROTOCOL §5.61 `storage.*`).

use serde::{Deserialize, Serialize};

pub const DEFAULT_STORAGE_AUTO_CLEANUP_ENABLED: bool = false;
pub const DEFAULT_STORAGE_LOW_SPACE_THRESHOLD_GB: u32 = 10;
pub const DEFAULT_STORAGE_TARGET_FREE_SPACE_GB: u32 = 20;
pub const DEFAULT_STORAGE_PREDICT_HORIZON_HOURS: u32 = 4;
pub const DEFAULT_STORAGE_IDLE_ARTIFACT_AGE_HOURS: u32 = 24;
pub const DEFAULT_STORAGE_AUTO_CLEANUP_INCLUDE_ARCHIVED: bool = false;

pub const STORAGE_LOW_SPACE_THRESHOLD_GB_MIN: u32 = 1;
pub const STORAGE_LOW_SPACE_THRESHOLD_GB_MAX: u32 = 500;
pub const STORAGE_TARGET_FREE_SPACE_GB_MIN: u32 = 2;
pub const STORAGE_TARGET_FREE_SPACE_GB_MAX: u32 = 1000;
pub const STORAGE_PREDICT_HORIZON_HOURS_MIN: u32 = 1;
pub const STORAGE_PREDICT_HORIZON_HOURS_MAX: u32 = 168;
pub const STORAGE_IDLE_ARTIFACT_AGE_HOURS_MIN: u32 = 1;
pub const STORAGE_IDLE_ARTIFACT_AGE_HOURS_MAX: u32 = 720;

/// Snapshot of the mounted volume backing Intent workspaces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageVolumeSnapshot {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mount_point: Option<String>,
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub used_bytes: u64,
    pub sampled_at: String,
}

/// Summary of recent disk consumption rate and exhaustion prediction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageRateSummary {
    /// Positive when disk is being consumed, negative when space is being freed.
    pub consumption_bytes_per_sec: f64,
    pub window_hours: f64,
    pub sample_count: u64,
    pub predicted_time_to_full_secs: Option<u64>,
}

/// One time-series point for the Storage Settings dual-axis chart.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageDiskSample {
    pub sampled_at: String,
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub consumption_bytes_per_sec: Option<f64>,
}

/// Aggregated reclaimable bytes for one storage category.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageCategoryTotal {
    pub category: String,
    pub bytes: u64,
    pub count: u64,
}

/// One prioritized reclaimable directory or file discovered by the scanner.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageReclaimableItem {
    pub id: String,
    pub tier: u8,
    pub category: String,
    pub label: String,
    pub path: String,
    pub bytes: u64,
    pub file_count: u64,
    pub idle_days: f64,
    pub workspace_id: Option<String>,
    pub workspace_title: Option<String>,
    #[serde(default)]
    pub repository: Option<String>,
    pub artifact_type: Option<String>,
    pub auto_eligible: bool,
    pub reason: String,
}

/// Cached inventory of safe-to-delete Intent-managed directories.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageInventorySnapshot {
    pub scanned_at: Option<String>,
    pub scan_duration_ms: Option<u64>,
    pub scanning: bool,
    pub total_reclaimable_bytes: u64,
    pub active_workspaces_bytes: u64,
    pub protected_dirty_count: u64,
    pub protected_tracked_count: u64,
    pub by_category: Vec<StorageCategoryTotal>,
    pub items: Vec<StorageReclaimableItem>,
}

/// One audit record of a deleted storage item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageCleanupLogEntry {
    pub id: String,
    pub deleted_at: String,
    pub path: String,
    pub category: String,
    pub tier: u8,
    pub bytes_freed: u64,
    pub trigger: String,
}

/// Wire reply for `storage.status`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageStatusResponse {
    pub volume: Option<StorageVolumeSnapshot>,
    pub rate: StorageRateSummary,
    pub history: Vec<StorageDiskSample>,
    pub inventory: StorageInventorySnapshot,
    pub recent_cleanups: Vec<StorageCleanupLogEntry>,
}

/// Wire reply for `storage.scan`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageScanResponse {
    pub scanning: bool,
    pub started: bool,
}

/// One successfully deleted (or planned in dryRun) item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageCleanupItemResult {
    pub id: String,
    pub path: String,
    pub bytes_freed: u64,
}

/// One item that failed safety re-validation or removal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageCleanupFailure {
    pub id: String,
    pub path: String,
    pub error: String,
}

/// Wire reply for `storage.delete`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageDeleteResponse {
    pub deleted: Vec<StorageCleanupItemResult>,
    pub failed: Vec<StorageCleanupFailure>,
    pub total_bytes_freed: u64,
}

/// Wire reply for `storage.runCleanup`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageRunCleanupResponse {
    pub dry_run: bool,
    pub deleted: Vec<StorageCleanupItemResult>,
    pub total_bytes_freed: u64,
    pub remaining_available_bytes: Option<u64>,
}
