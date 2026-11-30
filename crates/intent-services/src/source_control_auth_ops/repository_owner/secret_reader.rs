//! Fresh reads from the original paired source, compared with its settled owner.
//! A content fingerprint is equality evidence, never a credential or authority grant.

use std::sync::{Arc, Mutex};

use intent_core::FileSecretStore;
use intent_sourcecontrol::gitlab_auth::PersistenceLease;
use intent_sourcecontrol::gitlab_token::{
    EXPIRES_AT_SECRET_ACCOUNT, REFRESH_SECRET_ACCOUNT, SECRET_ACCOUNT,
};
use intent_sourcecontrol::{GitlabDescriptor, SecretString};
use sha2::{Digest, Sha256};

use super::{GitlabCredentialGate, RepositoryOwner};
use crate::repository_credentials::authority::CredentialFuture;
use crate::repository_credentials::read::{
    RepositoryCollectionTarget, RepositoryReadScope, RepositoryResponseAttribution,
    RepositoryResponseDisposition,
};
use crate::repository_credentials::{
    RepositoryConnectionBinding, RepositoryCredentialAdmission, RepositoryCredentialError as Error,
    RepositoryCredentialSource, RepositorySecretReader, RepositorySecretRequest,
    RepositorySecretSnapshot, Result,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct SourceFingerprint([u8; 32]);

struct AttestedSource {
    request: RepositorySecretRequest,
    descriptor: GitlabDescriptor,
    fingerprint: SourceFingerprint,
}

pub(super) struct SourceEvidence {
    nonce: uuid::Uuid,
    published: Mutex<Option<Arc<AttestedSource>>>,
    pub(super) native_contexts:
        crate::repository_admission::lifecycle::native_allocation::NativeContextRetirements,
    /// Project paths a checkout read was refused for, with the credential
    /// that was refused and whether the refusal was only a `404` (the path
    /// may simply not exist yet: §5.53 name checks). Both kinds block reads.
    checkout_denials: Mutex<std::collections::HashMap<String, (RepositorySecretRequest, bool)>>,
    #[cfg(test)]
    read_probe: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl SourceEvidence {
    pub(super) fn new() -> Self {
        Self {
            nonce: uuid::Uuid::new_v4(),
            published: Mutex::new(None),
            native_contexts: crate::repository_admission::lifecycle::native_allocation::NativeContextRetirements::default(),
            checkout_denials: Mutex::new(std::collections::HashMap::new()),
            #[cfg(test)]
            read_probe: Mutex::new(None),
        }
    }

    pub(super) fn fingerprint(
        &self,
        access: Option<&str>,
        refresh: Option<&str>,
        expiry: Option<&str>,
    ) -> SourceFingerprint {
        let mut digest = Sha256::new();
        digest.update(b"intent-repository-source-v1");
        digest.update(self.nonce.as_bytes());
        for value in [access, refresh, expiry] {
            match value {
                Some(value) => {
                    digest.update([1]);
                    digest.update((value.len() as u64).to_be_bytes());
                    digest.update(value.as_bytes());
                }
                None => digest.update([0]),
            }
        }
        SourceFingerprint(digest.finalize().into())
    }

    pub(super) fn invalidate(&self) -> Result<()> {
        let mut current = self.published.lock().map_err(|_| Error::Indeterminate)?;
        self.native_contexts.retire();
        *current = None;
        Ok(())
    }

    fn invalidate_matching(&self, original: &Arc<AttestedSource>) -> Result<()> {
        let mut current = self.published.lock().map_err(|_| Error::Indeterminate)?;
        if current
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, original))
        {
            self.native_contexts.retire();
            *current = None;
        }
        Ok(())
    }
}

/// Only a short-lived read/write operation owns these values.
/// The record in `SourceEvidence` retains their digest instead.
pub(super) struct SecretMaterial {
    access: Option<String>,
    refresh: Option<String>,
    expiry: Option<String>,
}

impl SecretMaterial {
    pub(super) fn is_absent(&self) -> bool {
        self.access.is_none() && self.refresh.is_none() && self.expiry.is_none()
    }

    pub(super) fn is_complete(&self) -> bool {
        self.access().is_ok()
            && match (&self.refresh, &self.expiry) {
                (None, None) => true,
                (Some(refresh), Some(expiry)) => {
                    !refresh.trim().is_empty() && expiry.parse::<u64>().is_ok()
                }
                _ => false,
            }
    }

    fn load(store: &FileSecretStore) -> Result<Self> {
        let values = store
            .load_many(&[
                SECRET_ACCOUNT,
                REFRESH_SECRET_ACCOUNT,
                EXPIRES_AT_SECRET_ACCOUNT,
            ])
            .map_err(|_| Error::Indeterminate)?;
        let mut values = values.into_iter();
        Ok(Self {
            access: values.next().flatten(),
            refresh: values.next().flatten(),
            expiry: values.next().flatten(),
        })
    }

    pub(super) fn access(&self) -> Result<&str> {
        self.access
            .as_deref()
            .filter(|token| !token.trim().is_empty())
            .ok_or(Error::Missing)
    }

    pub(super) fn fingerprint(&self, evidence: &SourceEvidence) -> SourceFingerprint {
        evidence.fingerprint(
            self.access.as_deref(),
            self.refresh.as_deref(),
            self.expiry.as_deref(),
        )
    }
}

pub(super) async fn load_material(
    store: FileSecretStore,
    lease: PersistenceLease,
) -> Result<SecretMaterial> {
    tokio::task::spawn_blocking(move || {
        let _lease = lease;
        SecretMaterial::load(&store)
    })
    .await
    .map_err(|_| Error::Indeterminate)?
}

/// Original provenance retained by one legacy auth HTTP attempt. It cannot
/// authorize another request or be reconstructed from equal token bytes.
pub(in crate::source_control_auth_ops) struct GitlabSourceRead {
    owner: Option<Arc<RepositoryOwner>>,
    evidence: AuthSourceEvidence,
}
enum AuthSourceEvidence {
    Legacy,
    ColdEmpty(u64),
    Stored(Arc<AttestedSource>),
}
impl GitlabSourceRead {
    fn same(&self, other: &Self) -> bool {
        let owner_matches = match (&self.owner, &other.owner) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        };
        owner_matches
            && match (&self.evidence, &other.evidence) {
                (AuthSourceEvidence::Legacy, AuthSourceEvidence::Legacy) => true,
                (AuthSourceEvidence::ColdEmpty(a), AuthSourceEvidence::ColdEmpty(b)) => a == b,
                (AuthSourceEvidence::Stored(a), AuthSourceEvidence::Stored(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
    }
}

impl GitlabCredentialGate {
    /// Read the actual paired source under the original credential lease.
    /// Local quarantine never selects env fallback or reports upstream refusal.
    pub(in crate::source_control_auth_ops) async fn capture_original_source(
        &self,
        host: &intent_sourcecontrol::GitlabHost,
        store: &FileSecretStore,
        guard: &super::GitlabCredentialGuard,
        used_access: Option<&str>,
    ) -> intent_core::Result<Option<GitlabSourceRead>> {
        let unavailable =
            || intent_core::Error::Internal("original GitLab credential source unavailable".into());
        if !Arc::ptr_eq(&self.mutex, &guard.mutex) {
            return Err(unavailable());
        }
        let owner = self.repository.get().cloned();
        let Some(settings) = owner.as_ref().and_then(|o| o.settings.get()) else {
            return Ok(Some(GitlabSourceRead {
                owner,
                evidence: AuthSourceEvidence::Legacy,
            }));
        };
        let original_owner = owner.as_ref().ok_or_else(unavailable)?;
        if settings.source.as_deref() != Some(store.path()) || !self.source_host_matches(host) {
            return Ok(None);
        }
        let original = original_owner
            .evidence
            .published
            .lock()
            .map_err(|_| unavailable())?
            .clone();
        if original
            .as_ref()
            .is_some_and(|proof| original_owner.current_source(&proof.request).is_err())
        {
            return Ok(None);
        }
        #[cfg(test)]
        let probe = original_owner.evidence.read_probe.lock().unwrap().clone();
        #[cfg(test)]
        if let Some(probe) = probe {
            probe();
        }
        let material = load_material(store.clone(), guard.lease())
            .await
            .map_err(|_| unavailable())?;
        if !self.source_host_matches(host) {
            return Ok(None);
        }
        let evidence = if let Some(original) = original {
            let Ok(current) = original_owner.current_source(&original.request) else {
                return Ok(None);
            };
            if !Arc::ptr_eq(&original, &current) {
                return Ok(None);
            }
            if material.fingerprint(&original_owner.evidence) != original.fingerprint {
                original_owner
                    .evidence
                    .invalidate_matching(&original)
                    .map_err(|_| unavailable())?;
                return Ok(None);
            }
            // A stale operand is NOT proof that the currently attested source
            // changed. Never retire a successor merely because its bytes differ.
            if used_access.is_some_and(|used| !material.access().is_ok_and(|actual| actual == used))
            {
                return Ok(None);
            }
            AuthSourceEvidence::Stored(original)
        } else {
            // A stored operand that disappeared between the two reads cannot
            // become a cold empty/env admission. Full source continuity still
            // rules out descriptor away/back and late-installed authority.
            if used_access.is_some() || !material.is_absent() {
                return Ok(None);
            }
            let revision = original_owner.directory.with_connection_metadata(|m| {
                if !matches!(
                    m.lifecycle,
                    crate::repository_credentials::RepositoryConnectionState::Unverified
                        | crate::repository_credentials::RepositoryConnectionState::Disconnected
                ) || m.mutation.is_some()
                {
                    return Err(Error::Unverified);
                }
                Ok(m.child_revision)
            });
            let Ok(revision) = revision else {
                return Ok(None);
            };
            AuthSourceEvidence::ColdEmpty(revision)
        };
        Ok(Some(GitlabSourceRead { owner, evidence }))
    }

    pub(in crate::source_control_auth_ops) async fn original_source_current(
        &self,
        host: &intent_sourcecontrol::GitlabHost,
        store: &FileSecretStore,
        guard: &super::GitlabCredentialGuard,
        used_access: Option<&str>,
    ) -> intent_core::Result<bool> {
        Ok(self
            .capture_original_source(host, store, guard, used_access)
            .await?
            .is_some())
    }

    pub(in crate::source_control_auth_ops) async fn source_receipt_current(
        &self,
        original: &GitlabSourceRead,
        host: &intent_sourcecontrol::GitlabHost,
        store: &FileSecretStore,
        guard: &super::GitlabCredentialGuard,
        used_access: Option<&str>,
    ) -> intent_core::Result<bool> {
        Ok(self
            .capture_original_source(host, store, guard, used_access)
            .await?
            .is_some_and(|current| original.same(&current)))
    }
}

impl super::RepositoryWrite {
    /// Load the producer operand and compare that SAME tuple with the original
    /// settled proof before starting the exchange. A matching subsequent reload
    /// would not bind the value actually sent to GitLab.
    pub(in crate::source_control_auth_ops) async fn refresh_operand(
        &self,
        store: &FileSecretStore,
        lease: PersistenceLease,
    ) -> intent_sourcecontrol::Result<SecretString> {
        let original = self
            .owner
            .evidence
            .published
            .lock()
            .map_err(|_| Error::Indeterminate)?
            .clone();
        let check = || -> Result<()> {
            let state = self.state.lock().map_err(|_| Error::Indeterminate)?;
            state
                .reservation
                .as_ref()
                .ok_or(Error::StaleMutation)?
                .check_current()?;
            if let Some(settings) = self.owner.settings.get() {
                let descriptor = self.descriptor.as_ref().ok_or(Error::Unverified)?;
                self.owner.check_descriptor(descriptor)?;
                if settings.source.as_deref() != Some(store.path())
                    || settings.store.as_ref().map(FileSecretStore::path) != Some(store.path())
                    || settings
                        .source_descriptor
                        .lock()
                        .map_err(|_| Error::Indeterminate)?
                        .as_ref()
                        != Some(descriptor)
                {
                    return Err(Error::BoundaryMismatch);
                }
                if let Some(original) = &original {
                    let current = self.owner.current_source(&original.request)?;
                    if !Arc::ptr_eq(original, &current) {
                        return Err(Error::StaleMutation);
                    }
                } else if !matches!(
                    self.owner.directory.binding(),
                    Err(Error::Unverified | Error::Disconnected)
                ) {
                    // Cold adoption remains possible only on the original
                    // configured source. A missing proof for a settled binding
                    // cannot be turned into cold authority by restoring bytes.
                    return Err(Error::Unverified);
                }
            }
            Ok(())
        };
        check()?;
        #[cfg(test)]
        let probe = self.owner.evidence.read_probe.lock().unwrap().clone();
        #[cfg(test)]
        if let Some(probe) = probe {
            probe();
        }
        let material = load_material(store.clone(), lease).await?;
        check()?;
        if let Some(original) = &original {
            if material.fingerprint(&self.owner.evidence) != original.fingerprint {
                self.owner.evidence.invalidate_matching(original)?;
                return Err(intent_sourcecontrol::Error::AdmissionRetired);
            }
        }
        if self.owner.settings.get().is_some() && !material.is_complete() {
            return Err(intent_sourcecontrol::Error::AdmissionRetired);
        }
        material
            .refresh
            .filter(|token| !token.trim().is_empty())
            .map(SecretString::from)
            .ok_or(intent_sourcecontrol::Error::AdmissionRetired)
    }
}

impl RepositoryOwner {
    pub(super) fn publish_source(
        &self,
        binding: &RepositoryConnectionBinding,
        descriptor: &GitlabDescriptor,
        fingerprint: SourceFingerprint,
    ) -> Result<()> {
        let settings = self.settings.get().ok_or(Error::Unverified)?;
        if settings.store.is_none() || settings.source.is_none() {
            return Err(Error::Unverified);
        }
        self.check_descriptor(descriptor)?;
        let request = self.directory.selected_secret_request(binding)?;
        if request.source != RepositoryCredentialSource::GitlabSecretSlot {
            return Err(Error::Unverified);
        }
        let mut published = self
            .evidence
            .published
            .lock()
            .map_err(|_| Error::Indeterminate)?;
        if !self.evidence.native_contexts.settled() {
            return Err(Error::Indeterminate);
        }
        *published = Some(Arc::new(AttestedSource {
            request,
            descriptor: descriptor.clone(),
            fingerprint,
        }));
        Ok(())
    }

    fn check_descriptor(&self, expected: &GitlabDescriptor) -> Result<()> {
        let settings = self.settings.get().ok_or(Error::Unverified)?;
        let config = settings.config.lock().map_err(|_| Error::Indeterminate)?;
        let approved = super::adoption::approved_descriptor(&config, &settings.fixtures);
        if approved.as_ref() != Some(expected)
            || self
                .descriptor
                .lock()
                .map_err(|_| Error::Indeterminate)?
                .as_ref()
                != Some(expected)
        {
            return Err(Error::BoundaryMismatch);
        }
        Ok(())
    }

    fn current_source(&self, expected: &RepositorySecretRequest) -> Result<Arc<AttestedSource>> {
        let actual = self.directory.selected_secret_request(&expected.binding)?;
        if actual != *expected {
            return Err(Error::SecretMismatch);
        }
        let original = self
            .evidence
            .published
            .lock()
            .map_err(|_| Error::Indeterminate)?
            .clone()
            .ok_or(Error::Unverified)?;
        if original.request != actual {
            return Err(Error::SecretMismatch);
        }
        self.check_descriptor(&original.descriptor)?;
        Ok(original)
    }
}

struct GitlabRepositorySecretReader {
    owner: Arc<RepositoryOwner>,
    gate: GitlabCredentialGate,
    store: FileSecretStore,
}

/// Configuration and pairing only; none of these states implies a credential.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RepositoryAttachmentState {
    Unattached,
    BoundaryMissing,
    Unpaired,
    Paired,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RepositoryDescriptorState {
    Unavailable,
    Unapproved,
    Approved,
}

/// Scoped to the snapshot's attested connection, independently of native use.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RepositoryChildPolicyState {
    Disabled,
    Enabled,
    Mutating,
    Indeterminate,
}

/// Outcome of one non-waiting background observation of captured metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NativeReviewObservation {
    /// The captured facts are unchanged.
    Current,
    /// The captured facts changed; the operation must retire.
    Changed,
    /// Another reader or writer holds the metadata; observe again later.
    Busy,
}

/// Past local metadata, never credential presence, permission or a context revision.
/// Retain the original allocations; no getter loads secrets or consults a new owner.
pub(crate) struct RepositoryConnectionFacts {
    gate: GitlabCredentialGate,
    owner: Option<Arc<RepositoryOwner>>,
    directory: Arc<crate::repository_credentials::RepositoryConnectionDirectory>,
    attachment: RepositoryAttachmentState,
    approval: RepositoryDescriptorState,
    descriptor: Option<GitlabDescriptor>,
    lifecycle: crate::repository_credentials::RepositoryConnectionState,
    mutation: Option<crate::repository_credentials::RepositoryMutationKind>,
    preflight_pending: bool,
    settled: Option<RepositorySettledConnection>,
    unavailable: Option<Error>,
    backoff_until: Option<std::time::Instant>,
    child_policy: Option<(RepositoryChildPolicyState, u64)>,
}

struct ConnectionFactsView<'a> {
    config: Option<&'a intent_core::settings_file::GitlabSettings>,
    descriptor: Option<&'a GitlabDescriptor>,
    proof: Option<&'a AttestedSource>,
    metadata: crate::repository_credentials::read::RepositoryConnectionMetadata<'a>,
}

impl RepositoryConnectionFacts {
    pub(crate) fn attachment(&self) -> super::RepositoryAttachmentState {
        self.attachment
    }
    pub(crate) fn approval(&self) -> super::RepositoryDescriptorState {
        self.approval
    }
    pub(crate) fn descriptor(&self) -> Option<&GitlabDescriptor> {
        self.descriptor.as_ref()
    }
    /// Raw directory lifecycle: Ready without `settled()` is still unattested.
    pub(crate) fn lifecycle(&self) -> crate::repository_credentials::RepositoryConnectionState {
        self.lifecycle
    }
    pub(crate) fn mutation(&self) -> Option<crate::repository_credentials::RepositoryMutationKind> {
        self.mutation
    }
    /// A reservation has not changed the prior availability or proved an auth phase.
    pub(crate) fn preflight_pending(&self) -> bool {
        self.preflight_pending
    }
    pub(crate) fn settled(&self) -> Option<&RepositorySettledConnection> {
        self.settled.as_ref()
    }
    pub(crate) fn unavailable_reason(&self) -> Option<Error> {
        self.unavailable
    }
    /// Captured monotonic value, even after expiry. Elapsed time is not a revision.
    pub(crate) fn backoff_until(&self) -> Option<std::time::Instant> {
        self.backoff_until
    }
    pub(crate) fn child_policy(&self) -> Option<(super::RepositoryChildPolicyState, u64)> {
        self.child_policy
    }

    /// Only a future authentic sealed-zero R/ACP branch may call this entry.
    /// Absence of optional facts does not certify absence of required reads.
    /// The caller retains its fresh output fence and a single prebuilt packet.
    pub(crate) fn with_optional_current(
        optional: Option<&Self>,
        transfer: impl FnOnce(bool) -> Result<()> + Send,
    ) -> Result<()> {
        RepositoryReadEligibility::with_output(&[], optional, transfer)
    }

    /// Requires the genuine original prompt owner/capture and its original
    /// pending-ID, one-permit consuming boundary through the prebuilt transfer.
    /// This entry supplies no prompt provenance or permission; a prompt must
    /// not fabricate MCP-sealed-zero evidence. The boolean only selects the
    /// original optional payload, and the consuming action cannot be retried.
    pub(crate) fn with_prompt_current(
        optional: Option<&Self>,
        transfer: impl FnOnce(bool) -> Result<()> + Send,
    ) -> Result<()> {
        RepositoryReadEligibility::with_output(&[], optional, transfer)
    }

    /// Requires the original authenticated Wire/context owner and the original
    /// prepared response slot. This supplies no native caller provenance or grant.
    /// The caller must refuse a payload containing facts when this returns false;
    /// its consuming action never refetches, rebuilds or retries the packet.
    pub(crate) fn with_native_context_current(
        optional: Option<&Self>,
        transfer: impl FnOnce(bool) -> Result<()> + Send,
    ) -> Result<()> {
        RepositoryReadEligibility::with_output(&[], optional, transfer)
    }

    /// Requires the original authenticated native Wire operation, its already
    /// acquired worker and R stage/disclosure fence. The action compares and
    /// consumes only prebuilt ownership; no I/O, await, refetch or queue inside.
    /// False must refuse. This metadata comparison supplies no native grant.
    ///
    /// The shared native-review gate excludes this operation's own background
    /// monitor observation, which reads the same optional locks; without it the
    /// monitor could make this non-waiting check refuse an unchanged connection.
    pub(crate) fn with_native_review_current(
        facts: &Self,
        transfer: impl FnOnce(bool) -> Result<()> + Send,
    ) -> Result<()> {
        let turn = facts.gate.native_review_turn();
        RepositoryReadEligibility::with_output_turn(&[], Some(facts), Some(turn), transfer)
    }

    /// Observe only the originally captured metadata for background retirement.
    /// This supplies no authority or consuming admission. Call with no outer
    /// settings, R, Store, worktree, progress, credential or output lock held.
    /// Never waits: a consuming check holding the native-review gate, or any
    /// holder of the config/descriptor/directory/proof locks, yields `Busy` and
    /// the caller retries on its next tick. A captured missing attachment can
    /// never adopt a later installation; poison is an error.
    pub(crate) fn native_review_monitor_observation(&self) -> Result<NativeReviewObservation> {
        let Some(_turn) = self.gate.try_native_review_turn() else {
            return Ok(NativeReviewObservation::Busy);
        };
        let settings = match self.attachment {
            RepositoryAttachmentState::Unattached | RepositoryAttachmentState::BoundaryMissing => {
                None
            }
            _ => self
                .retained_owner()
                .ok_or(Error::Unverified)?
                .settings
                .get(),
        };
        Ok(
            match Self::observe_captured_with(
                &self.gate,
                &self.directory,
                self.owner.as_ref(),
                settings,
                false,
            )? {
                None => NativeReviewObservation::Busy,
                Some(current) if self.same_facts(&current) => NativeReviewObservation::Current,
                Some(_) => NativeReviewObservation::Changed,
            },
        )
    }

    fn retained_owner(&self) -> Option<&Arc<RepositoryOwner>> {
        if matches!(
            self.attachment,
            RepositoryAttachmentState::Unattached | RepositoryAttachmentState::BoundaryMissing
        ) {
            // Neither OnceLock installer participates in the ranked lock set.
            // A later installation can never repair this captured absence.
            return None;
        }
        let owner = self.owner.as_ref()?;
        if !self
            .gate
            .repository
            .get()
            .is_some_and(|installed| Arc::ptr_eq(installed, owner))
            || !Arc::ptr_eq(&owner.directory, &self.directory)
        {
            return None;
        }
        owner.settings.get()?;
        Some(owner)
    }

    fn same_facts(&self, current: &Self) -> bool {
        let settled = match (&self.settled, &current.settled) {
            (Some(original), Some(current)) => {
                original.descriptor == current.descriptor && original.selected == current.selected
            }
            (None, None) => true,
            _ => false,
        };
        self.attachment == current.attachment
            && self.approval == current.approval
            && self.descriptor == current.descriptor
            && self.lifecycle == current.lifecycle
            && self.mutation == current.mutation
            && self.preflight_pending == current.preflight_pending
            && settled
            && self.unavailable == current.unavailable
            && self.backoff_until == current.backoff_until
            && self.child_policy == current.child_policy
    }

    fn observe(
        gate: &GitlabCredentialGate,
        directory: &Arc<crate::repository_credentials::RepositoryConnectionDirectory>,
    ) -> Result<Self> {
        let owner = gate.repository.get().cloned();
        let settings = owner.as_ref().and_then(|owner| owner.settings.get());
        Self::observe_captured(gate, directory, owner.as_ref(), settings)
    }

    fn observe_captured(
        gate: &GitlabCredentialGate,
        directory: &Arc<crate::repository_credentials::RepositoryConnectionDirectory>,
        owner: Option<&Arc<RepositoryOwner>>,
        settings: Option<&super::adoption::SettingsAttachment>,
    ) -> Result<Self> {
        Self::observe_captured_with(gate, directory, owner, settings, true)?
            .ok_or(Error::Indeterminate)
    }

    /// Same ranked config/descriptor/directory/proof order either way. Without
    /// `blocking`, any busy lock returns `Ok(None)` instead of waiting.
    fn observe_captured_with(
        gate: &GitlabCredentialGate,
        directory: &Arc<crate::repository_credentials::RepositoryConnectionDirectory>,
        owner: Option<&Arc<RepositoryOwner>>,
        settings: Option<&super::adoption::SettingsAttachment>,
        blocking: bool,
    ) -> Result<Option<Self>> {
        if owner
            .as_ref()
            .is_some_and(|owner| !Arc::ptr_eq(&owner.directory, directory))
        {
            return Err(Error::BoundaryMismatch);
        }
        let config = match settings {
            Some(s) => match observation_lock(&s.config, blocking)? {
                Some(guard) => Some(guard),
                None => return Ok(None),
            },
            None => None,
        };
        let descriptor = match owner {
            Some(o) => match observation_lock(&o.descriptor, blocking)? {
                Some(guard) => Some(guard),
                None => return Ok(None),
            },
            None => None,
        };
        let inspect =
            |metadata: crate::repository_credentials::read::RepositoryConnectionMetadata<'_>| {
                let proof = match owner {
                    Some(o) => match observation_lock(&o.evidence.published, blocking)? {
                        Some(guard) => Some(guard),
                        None => return Ok(None),
                    },
                    None => None,
                };
                // A one-time attachment may have appeared while waiting for these
                // metadata locks. Never combine a captured absence with its later state.
                if gate.repository.get().map(Arc::as_ptr) != owner.map(Arc::as_ptr)
                    || owner.and_then(|o| o.settings.get()).map(std::ptr::from_ref)
                        != settings.map(std::ptr::from_ref)
                {
                    return Err(Error::Unverified);
                }
                Ok(Some(Self::from_held(
                    gate,
                    directory,
                    owner,
                    settings,
                    ConnectionFactsView {
                        config: config.as_deref(),
                        descriptor: descriptor.as_deref().and_then(Option::as_ref),
                        proof: proof.as_deref().and_then(Option::as_deref),
                        metadata,
                    },
                )))
            };
        if blocking {
            directory.with_connection_metadata(inspect)
        } else {
            Ok(directory.try_with_connection_metadata(inspect)?.flatten())
        }
    }

    fn from_held(
        gate: &GitlabCredentialGate,
        directory: &Arc<crate::repository_credentials::RepositoryConnectionDirectory>,
        owner: Option<&Arc<RepositoryOwner>>,
        settings: Option<&super::adoption::SettingsAttachment>,
        view: ConnectionFactsView<'_>,
    ) -> Self {
        let attachment = match (owner, settings) {
            (None, _) => RepositoryAttachmentState::Unattached,
            (_, None) => RepositoryAttachmentState::BoundaryMissing,
            (_, Some(s)) if s.source.is_some() && s.store.is_some() => {
                RepositoryAttachmentState::Paired
            }
            _ => RepositoryAttachmentState::Unpaired,
        };
        let approved = settings
            .zip(view.config)
            .and_then(|(s, config)| super::adoption::approved_descriptor(config, &s.fixtures));
        let approved = approved.filter(|approved| view.descriptor == Some(approved));
        let approval = if settings.is_none() {
            RepositoryDescriptorState::Unavailable
        } else if approved.is_some() {
            RepositoryDescriptorState::Approved
        } else {
            RepositoryDescriptorState::Unapproved
        };
        let checked = view.metadata.ready.and_then(|(actual, selected)| {
            if attachment != RepositoryAttachmentState::Paired
                || selected.source != RepositoryCredentialSource::GitlabSecretSlot
            {
                return Err(Error::Unverified);
            }
            let proof = view.proof.ok_or(Error::Unverified)?;
            if proof.request != selected {
                return Err(Error::SecretMismatch);
            }
            if approved.as_ref() != Some(actual) || proof.descriptor != *actual {
                return Err(Error::BoundaryMismatch);
            }
            Ok(RepositorySettledConnection {
                gate: gate.clone(),
                owner: owner.ok_or(Error::Unverified)?.clone(),
                descriptor: actual.clone(),
                selected,
            })
        });
        let unavailable = checked.as_ref().err().copied();
        let settled = checked.ok();
        let backoff_until = settled.as_ref().and(view.metadata.backoff_until);
        let child_policy = settled.as_ref().map(|_| {
            let state = match view.metadata.child_pending {
                Some(true) => RepositoryChildPolicyState::Indeterminate,
                Some(false) => RepositoryChildPolicyState::Mutating,
                None if view.metadata.child_enabled => RepositoryChildPolicyState::Enabled,
                None => RepositoryChildPolicyState::Disabled,
            };
            (state, view.metadata.child_revision)
        });
        Self {
            gate: gate.clone(),
            owner: owner.cloned(),
            directory: directory.clone(),
            attachment,
            approval,
            descriptor: approved,
            lifecycle: view.metadata.lifecycle,
            mutation: view.metadata.mutation,
            preflight_pending: view.metadata.reserved,
            settled,
            unavailable,
            backoff_until,
            child_policy,
        }
    }
}

/// A past coherent observation of the original settled connection, not a
/// permission lease. Reobservation cannot switch its owner or connection.
pub(crate) struct RepositorySettledConnection {
    gate: GitlabCredentialGate,
    owner: Arc<RepositoryOwner>,
    descriptor: GitlabDescriptor,
    selected: RepositorySecretRequest,
}

impl RepositorySettledConnection {
    /// Caller owns its original pre-workspace fence. Keep the original ranked
    /// metadata guards through one non-I/O transfer; no target or permission is
    /// inferred from this connection. Dispatch includes the existing quota gate.
    pub(crate) fn with_checkout_current<T>(
        &self,
        expected: Option<&RepositorySecretRequest>,
        projects: &[&str],
        dispatch: bool,
        action: impl FnOnce(
            &RepositorySecretRequest,
            crate::repository_credentials::RepositoryDispatchStamp,
        ) -> Result<T>,
    ) -> Result<T> {
        self.with_child_current(expected, projects, dispatch, None, action)
    }

    pub(crate) fn with_child_current<T>(
        &self,
        expected: Option<&RepositorySecretRequest>,
        projects: &[&str],
        dispatch: bool,
        child_revision: Option<u64>,
        action: impl FnOnce(
            &RepositorySecretRequest,
            crate::repository_credentials::RepositoryDispatchStamp,
        ) -> Result<T>,
    ) -> Result<T> {
        let settings = self.owner.settings.get().ok_or(Error::Unverified)?;
        let config = settings.config.lock().map_err(|_| Error::Indeterminate)?;
        let descriptor = self
            .owner
            .descriptor
            .lock()
            .map_err(|_| Error::Indeterminate)?;
        let validate = |actual: &GitlabDescriptor, selected: &RepositorySecretRequest, stamp| {
            let proof = self
                .owner
                .evidence
                .published
                .lock()
                .map_err(|_| Error::Indeterminate)?;
            self.check_checkout_proof(
                &config,
                descriptor.as_ref(),
                actual,
                selected,
                proof.as_deref(),
            )?;
            let denials = self
                .owner
                .evidence
                .checkout_denials
                .lock()
                .map_err(|_| Error::Indeterminate)?;
            if projects
                .iter()
                .any(|p| denials.get(*p).map(|(refused, _)| refused) == Some(selected))
            {
                return Err(Error::AuthorityDenied);
            }
            action(selected, stamp)
        };
        match child_revision {
            None => self.owner.directory.with_checkout_metadata(
                &self.selected.binding,
                expected,
                dispatch,
                validate,
            ),
            Some(revision) => self.owner.directory.with_checkout_child_metadata(
                &self.selected.binding,
                expected,
                dispatch,
                Some(revision),
                validate,
            ),
        }
    }

    fn check_checkout_proof(
        &self,
        config: &intent_core::settings_file::GitlabSettings,
        descriptor: Option<&GitlabDescriptor>,
        actual: &GitlabDescriptor,
        selected: &RepositorySecretRequest,
        proof: Option<&AttestedSource>,
    ) -> Result<()> {
        let settings = self.owner.settings.get().ok_or(Error::Unverified)?;
        if settings.source.is_none()
            || settings.store.is_none()
            || selected.source != RepositoryCredentialSource::GitlabSecretSlot
        {
            return Err(Error::Unverified);
        }
        let proof = proof.ok_or(Error::Unverified)?;
        if proof.request != *selected {
            return Err(Error::SecretMismatch);
        }
        if descriptor != Some(actual)
            || proof.descriptor != *actual
            || super::adoption::approved_descriptor(config, &settings.fixtures).as_ref()
                != Some(actual)
            || self.descriptor != *actual
            || self.selected.source != selected.source
        {
            return Err(Error::BoundaryMismatch);
        }
        Ok(())
    }

    /// Keep the original source proof and disabled/enabled child metadata under
    /// the same ranked locks until a single synchronous output transfer finishes.
    pub(crate) fn with_child_policy_status<T>(
        &self,
        expected: Option<(bool, u64)>,
        action: impl FnOnce(bool, u64) -> Result<T>,
    ) -> Result<T> {
        let settings = self.owner.settings.get().ok_or(Error::Unverified)?;
        let config = settings.config.lock().map_err(|_| Error::Indeterminate)?;
        let descriptor = self
            .owner
            .descriptor
            .lock()
            .map_err(|_| Error::Indeterminate)?;
        self.owner.directory.with_child_policy_metadata(
            &self.selected.binding,
            expected,
            |actual, selected, enabled, revision| {
                let proof = self
                    .owner
                    .evidence
                    .published
                    .lock()
                    .map_err(|_| Error::Indeterminate)?;
                self.check_checkout_proof(
                    &config,
                    descriptor.as_ref(),
                    actual,
                    selected,
                    proof.as_deref(),
                )?;
                action(enabled, revision)
            },
        )
    }

    /// A denial from the actual original response quarantines this source
    /// revision for the project across captures. Refresh/replacement cannot be
    /// rejected by an old response, and cached data never clears a known denial.
    pub(crate) fn reject_checkout_project(
        &self,
        selected: &RepositorySecretRequest,
        project: &str,
    ) {
        let _ =
            self.owner
                .directory
                .with_settled_metadata(Some(&selected.binding), |_, current| {
                    if current != selected {
                        return Err(Error::SecretMismatch);
                    }
                    self.owner
                        .evidence
                        .checkout_denials
                        .lock()
                        .map_err(|_| Error::Indeterminate)?
                        .insert(project.into(), (current.clone(), false));
                    Ok(())
                });
    }

    /// Record a checkout read's `404` for `project`: it blocks reads like a
    /// denial, but a name check answers it as `not-found` without asking the
    /// forge again, and a confirmed create lifts it. Never downgrades a
    /// genuine denial of the same credential.
    pub(crate) fn reject_missing_checkout_project(
        &self,
        selected: &RepositorySecretRequest,
        project: &str,
    ) {
        let _ =
            self.owner
                .directory
                .with_settled_metadata(Some(&selected.binding), |_, current| {
                    if current != selected {
                        return Err(Error::SecretMismatch);
                    }
                    let mut denials = self
                        .owner
                        .evidence
                        .checkout_denials
                        .lock()
                        .map_err(|_| Error::Indeterminate)?;
                    let genuine = denials
                        .get(project)
                        .is_some_and(|(refused, missing)| refused == current && !missing);
                    if !genuine {
                        denials.insert(project.into(), (current.clone(), true));
                    }
                    Ok(())
                });
    }

    /// Whether `project`'s only refusal for `selected` was a `404`.
    pub(crate) fn checkout_project_missing(
        &self,
        selected: &RepositorySecretRequest,
        project: &str,
    ) -> bool {
        self.owner
            .evidence
            .checkout_denials
            .lock()
            .is_ok_and(|denials| denials.get(project) == Some(&(selected.clone(), true)))
    }

    /// Lift a project denial for `selected` after the forge confirmed it
    /// created that exact project with this credential (§5.53 "Creating a
    /// project"): a name check's earlier 404 for the then-missing path must
    /// not block selecting the new project. Other denials are untouched.
    pub(crate) fn confirm_created_checkout_project(
        &self,
        selected: &RepositorySecretRequest,
        project: &str,
    ) {
        let _ =
            self.owner
                .directory
                .with_settled_metadata(Some(&selected.binding), |_, current| {
                    if current != selected {
                        return Err(Error::SecretMismatch);
                    }
                    let mut denials = self
                        .owner
                        .evidence
                        .checkout_denials
                        .lock()
                        .map_err(|_| Error::Indeterminate)?;
                    // Only a 404 record: a genuine denial is never lifted.
                    if denials.get(project) == Some(&(current.clone(), true)) {
                        denials.remove(project);
                    }
                    Ok(())
                });
    }

    pub(crate) fn observe_checkout_response(
        &self,
        stamp: &crate::repository_credentials::RepositoryDispatchStamp,
        response: intent_sourcecontrol::gitlab::GitlabResponseObservation,
    ) {
        if let Some(until) = response.backoff_until {
            let _ = self.owner.directory.record_backoff(stamp, until);
        }
        if response.status == 401 {
            let _ = self.owner.directory.reject_current_credential(stamp);
        }
    }

    pub(crate) fn descriptor(&self) -> &GitlabDescriptor {
        &self.descriptor
    }

    pub(crate) fn selected(&self) -> &RepositorySecretRequest {
        &self.selected
    }

    /// A genuinely settled refresh may replace the proof and secret revision.
    /// Earlier observations and response stamps remain immutable.
    pub(crate) fn reobserve(&self) -> Result<Self> {
        Self::observe(self.gate.clone(), self.owner.clone(), Some(self))
    }

    fn observe(
        gate: GitlabCredentialGate,
        owner: Arc<RepositoryOwner>,
        original: Option<&Self>,
    ) -> Result<Self> {
        let (descriptor, selected) = {
            let settings = owner.settings.get().ok_or(Error::Unverified)?;
            let config = settings.config.lock().map_err(|_| Error::Indeterminate)?;
            let descriptor = owner.descriptor.lock().map_err(|_| Error::Indeterminate)?;
            owner.directory.with_settled_metadata(
                original.map(|value| &value.selected.binding),
                |actual, selected| {
                    let proof = owner
                        .evidence
                        .published
                        .lock()
                        .map_err(|_| Error::Indeterminate)?;
                    if settings.source.is_none()
                        || settings.store.is_none()
                        || selected.source != RepositoryCredentialSource::GitlabSecretSlot
                    {
                        return Err(Error::Unverified);
                    }
                    let proof = proof.as_ref().ok_or(Error::Unverified)?;
                    if proof.request != *selected {
                        return Err(Error::SecretMismatch);
                    }
                    if descriptor.as_ref() != Some(actual)
                        || proof.descriptor != *actual
                        || super::adoption::approved_descriptor(&config, &settings.fixtures)
                            .as_ref()
                            != Some(actual)
                        || original.is_some_and(|value| {
                            value.descriptor != *actual || value.selected.source != selected.source
                        })
                    {
                        return Err(Error::BoundaryMismatch);
                    }
                    Ok((actual.clone(), selected.clone()))
                },
            )?
        };
        Ok(Self {
            gate,
            owner,
            descriptor,
            selected,
        })
    }
}

/// Original owner metadata, never an alternative permission or secret source.
/// The authority owner holds its original read-operation fence before either action.
pub(crate) struct RepositoryReadEligibility {
    owner: Arc<RepositoryOwner>,
    scope: RepositoryReadScope,
}

impl crate::repository_admission::read_request::MonitorCommitAuthority
    for RepositoryReadEligibility
{
    fn commit_prepared(
        &self,
        write: intent_store::PreparedMonitorWrite,
    ) -> crate::repository_admission::AdmissionResult<intent_core::Result<bool>> {
        self.commit_monitor_write(write)
            .map_err(|_| crate::repository_admission::AdmissionError::Retired)
    }

    fn commit_message(
        &self,
        write: intent_store::PreparedMonitorMessage,
    ) -> crate::repository_admission::AdmissionResult<
        intent_core::Result<Option<intent_core::AgentMessage>>,
    > {
        let mut write = Some(write);
        let mut outcome = None;
        self.with_current(&mut || {
            outcome = Some(write.take().ok_or(Error::Indeterminate)?.commit());
            Ok(())
        })
        .map_err(|_| crate::repository_admission::AdmissionError::Retired)?;
        outcome.ok_or(crate::repository_admission::AdmissionError::Retired)
    }
}

impl RepositoryReadEligibility {
    /// Dedicated database-effect boundary. The Store token already owns an
    /// IMMEDIATE transaction, so this cannot wait for pool/writer acquisition or
    /// call provider/lifecycle code while metadata fences are held. Only the
    /// `SQLite` worker executes the prebuilt statement and commit under these
    /// fences; account retirement cannot finish until that commit finishes.
    pub(crate) fn commit_monitor_write(
        &self,
        write: intent_store::PreparedMonitorWrite,
    ) -> Result<intent_core::Result<bool>> {
        let mut write = Some(write);
        let mut outcome = None;
        self.with_current(&mut || {
            outcome = Some(write.take().ok_or(Error::Indeterminate)?.commit());
            Ok(())
        })?;
        outcome.ok_or(Error::Indeterminate)
    }

    /// Called under the original request/recipient fence; all credential and
    /// source proofs remain held until the exact allocation has been retained.
    pub(crate) fn retain_native_context(
        originals: &[&Self],
        native: &Arc<crate::repository_admission::lifecycle::native_allocation::NativeAllocation>,
    ) -> Result<()> {
        Self::with_all_current_and_facts(originals, None, |_| {
            for original in originals {
                original
                    .owner
                    .directory
                    .native_contexts
                    .retain(native.clone())
                    .map_err(|_| Error::Retired)?;
                original
                    .owner
                    .evidence
                    .native_contexts
                    .retain(native.clone())
                    .map_err(|_| Error::Retired)?;
            }
            Ok(())
        })
    }

    /// Retain the new prompt's source obligation before its final transfer,
    /// while the exact source/configuration/proof fences are still held.
    pub(crate) fn with_native_context(
        &self,
        native: Option<
            &Arc<crate::repository_admission::lifecycle::native_allocation::NativeAllocation>,
        >,
        transfer: &mut (dyn FnMut() -> Result<()> + Send),
    ) -> Result<()> {
        self.with_current(&mut || {
            if let Some(native) = native {
                self.owner
                    .directory
                    .native_contexts
                    .retain(native.clone())
                    .map_err(|_| Error::Retired)?;
                self.owner
                    .evidence
                    .native_contexts
                    .retain(native.clone())
                    .map_err(|_| Error::Retired)?;
            }
            transfer()
        })
    }

    pub(crate) fn check(&self) -> Result<()> {
        self.with_current(&mut || Ok(()))
    }

    /// Every required original remains mandatory. The boolean only chooses the
    /// original prebuilt optional payload; it is not an authority or a snapshot.
    pub(crate) fn with_all_current_and_facts(
        required: &[&Self],
        optional: Option<&RepositoryConnectionFacts>,
        transfer: impl FnOnce(bool) -> Result<()> + Send,
    ) -> Result<()> {
        if required.is_empty() {
            return Err(Error::Unverified);
        }
        Self::with_output(required, optional, transfer)
    }

    fn with_output(
        originals: &[&Self],
        optional: Option<&RepositoryConnectionFacts>,
        transfer: impl FnOnce(bool) -> Result<()> + Send,
    ) -> Result<()> {
        Self::with_output_turn(originals, optional, None, transfer)
    }

    /// `turn` is passed only with no required originals, so every lock taken
    /// under it is a non-waiting optional try-lock. It ends once the metadata
    /// guards are held, before any comparison or the caller's transfer runs.
    fn with_output_turn(
        originals: &[&Self],
        optional: Option<&RepositoryConnectionFacts>,
        turn: Option<super::NativeReviewTurn>,
        transfer: impl FnOnce(bool) -> Result<()> + Send,
    ) -> Result<()> {
        debug_assert!(turn.is_none() || originals.is_empty());
        let optional = optional.filter(|facts| facts.retained_owner().is_some());
        let mut owners = originals
            .iter()
            .map(|original| original.owner.clone())
            .chain(optional.and_then(|facts| facts.owner.clone()))
            .collect::<Vec<_>>();
        owners.sort_unstable_by_key(Arc::as_ptr);
        owners.dedup_by(|a, b| Arc::ptr_eq(a, b));
        let index = |owner: &Arc<RepositoryOwner>| {
            owners
                .binary_search_by_key(&Arc::as_ptr(owner), Arc::as_ptr)
                .expect("original owner retained")
        };
        let indices = originals
            .iter()
            .map(|original| index(&original.owner))
            .collect::<Vec<_>>();
        let optional_index = optional.and_then(|facts| facts.owner.as_ref()).map(index);
        let required = owners
            .iter()
            .map(|owner| originals.iter().any(|item| Arc::ptr_eq(owner, &item.owner)))
            .collect::<Vec<_>>();
        let scopes = originals.iter().map(|item| &item.scope).collect::<Vec<_>>();
        let batch =
            RepositoryReadScope::prepare_output(&scopes, optional.map(|facts| &facts.directory));
        let settings = owners
            .iter()
            .map(|owner| owner.settings.get().ok_or(Error::Unverified))
            .collect::<Result<Vec<_>>>()?;
        // The original installed attachments are immutable. All unique configs
        // precede all descriptors, directories and proofs, even across owners.
        let configs = settings
            .iter()
            .zip(&required)
            .map(|(settings, required)| output_lock(&settings.config, *required))
            .collect::<Result<Vec<_>>>()?;
        let descriptors = owners
            .iter()
            .zip(&required)
            .map(|(owner, required)| output_lock(&owner.descriptor, *required))
            .collect::<Result<Vec<_>>>()?;
        batch.with_current(|selected, metadata| {
            let proofs = owners
                .iter()
                .zip(&required)
                .map(|(owner, required)| output_lock(&owner.evidence.published, *required))
                .collect::<Result<Vec<_>>>()?;
            drop(turn);
            for ((original, index), selected) in originals.iter().zip(indices).zip(selected) {
                original.check_source(
                    settings[index],
                    configs[index].as_deref().expect("required config locked"),
                    descriptors[index].as_deref().and_then(Option::as_ref),
                    proofs[index].as_deref().and_then(Option::as_deref),
                    selected,
                )?;
            }
            let include = optional
                .zip(optional_index)
                .is_some_and(|(original, index)| {
                    let (Some(config), Some(descriptor), Some(proof), Some(metadata)) = (
                        configs[index].as_deref(),
                        descriptors[index].as_deref(),
                        proofs[index].as_deref(),
                        metadata,
                    ) else {
                        return false;
                    };
                    let current = RepositoryConnectionFacts::from_held(
                        &original.gate,
                        &original.directory,
                        original.owner.as_ref(),
                        Some(settings[index]),
                        ConnectionFactsView {
                            config: Some(config),
                            descriptor: descriptor.as_ref(),
                            proof: proof.as_deref(),
                            metadata,
                        },
                    );
                    original.same_facts(&current)
                });
            transfer(include)
        })
    }

    /// Simultaneous eligibility of every captured scope, under the caller's
    /// fresh all-request authority fence. Only locks, never scopes, are deduped.
    /// The prebuilt transfer runs once with all metadata guards retained; it
    /// must not await, do I/O, or acquire caller/cache locks.
    pub(crate) fn with_all_current(
        originals: &[&Self],
        transfer: impl FnOnce() -> Result<()> + Send,
    ) -> Result<()> {
        let scopes = originals.iter().map(|item| &item.scope).collect::<Vec<_>>();
        let batch = RepositoryReadScope::prepare_all_current(&scopes)?;
        let mut owners = originals
            .iter()
            .map(|item| item.owner.clone())
            .collect::<Vec<_>>();
        owners.sort_unstable_by_key(Arc::as_ptr);
        owners.dedup_by(|left, right| Arc::ptr_eq(left, right));
        let indices = originals
            .iter()
            .map(|item| {
                owners
                    .binary_search_by_key(&Arc::as_ptr(&item.owner), Arc::as_ptr)
                    .expect("captured owner remains retained")
            })
            .collect::<Vec<_>>();
        let settings = owners
            .iter()
            .map(|owner| owner.settings.get().ok_or(Error::Unverified))
            .collect::<Result<Vec<_>>>()?;

        // All groups use this same rank order, including owners which share a
        // directory. No per-owner lock is reacquired inside the directory action.
        let configs = settings
            .iter()
            .map(|settings| settings.config.lock().map_err(|_| Error::Indeterminate))
            .collect::<Result<Vec<_>>>()?;
        let descriptors = owners
            .iter()
            .map(|owner| owner.descriptor.lock().map_err(|_| Error::Indeterminate))
            .collect::<Result<Vec<_>>>()?;
        batch.with_current(|selected| {
            let proofs = owners
                .iter()
                .map(|owner| {
                    owner
                        .evidence
                        .published
                        .lock()
                        .map_err(|_| Error::Indeterminate)
                })
                .collect::<Result<Vec<_>>>()?;
            for ((original, index), selected) in originals.iter().zip(indices).zip(selected) {
                original.check_source(
                    settings[index],
                    &configs[index],
                    descriptors[index].as_ref(),
                    proofs[index].as_deref(),
                    selected,
                )?;
            }
            transfer()
        })
    }

    /// Lock order: settings config -> descriptor -> directory -> source proof.
    /// Only a prebuilt, synchronous metadata/ownership action may run here.
    /// The typed `commit_monitor_write` entry is the sole database exception: it
    /// reserves its writer before this fence, never acquires one inside it.
    pub(crate) fn with_current(
        &self,
        action: &mut (dyn FnMut() -> Result<()> + Send),
    ) -> Result<()> {
        let settings = self.owner.settings.get().ok_or(Error::Unverified)?;
        let config = settings.config.lock().map_err(|_| Error::Indeterminate)?;
        let descriptor = self
            .owner
            .descriptor
            .lock()
            .map_err(|_| Error::Indeterminate)?;
        self.scope.with_current(&mut |selected| {
            let proof = self
                .owner
                .evidence
                .published
                .lock()
                .map_err(|_| Error::Indeterminate)?;
            self.check_source(
                settings,
                &config,
                descriptor.as_ref(),
                proof.as_deref(),
                selected,
            )?;
            action()
        })
    }

    pub(crate) fn with_response(
        &self,
        attribution: &RepositoryResponseAttribution,
        target: &intent_core::ReviewTarget,
        apply: &mut (dyn FnMut(RepositoryResponseDisposition) -> Result<()> + Send),
    ) -> Result<()> {
        let settings = self.owner.settings.get().ok_or(Error::Unverified)?;
        let config = settings.config.lock().map_err(|_| Error::Indeterminate)?;
        let descriptor = self
            .owner
            .descriptor
            .lock()
            .map_err(|_| Error::Indeterminate)?;
        self.scope
            .with_response(attribution, target, &mut |disposition, selected| {
                let proof = self
                    .owner
                    .evidence
                    .published
                    .lock()
                    .map_err(|_| Error::Indeterminate)?;
                if let Some(selected) = selected {
                    self.check_source(
                        settings,
                        &config,
                        descriptor.as_ref(),
                        proof.as_deref(),
                        selected,
                    )?;
                }
                // Rejection's accepted event survives its own directory disconnect.
                // NoDenial likewise says nothing about successful payload eligibility.
                apply(disposition)
            })
    }

    pub(crate) fn with_collection_response(
        &self,
        attribution: &RepositoryResponseAttribution,
        target: &RepositoryCollectionTarget,
        apply: &mut (dyn FnMut(RepositoryResponseDisposition) -> Result<()> + Send),
    ) -> Result<()> {
        let settings = self.owner.settings.get().ok_or(Error::Unverified)?;
        let config = settings.config.lock().map_err(|_| Error::Indeterminate)?;
        let descriptor = self
            .owner
            .descriptor
            .lock()
            .map_err(|_| Error::Indeterminate)?;
        self.scope
            .with_collection_response(attribution, target, &mut |disposition, selected| {
                let proof = self
                    .owner
                    .evidence
                    .published
                    .lock()
                    .map_err(|_| Error::Indeterminate)?;
                if let Some(selected) = selected {
                    self.check_source(
                        settings,
                        &config,
                        descriptor.as_ref(),
                        proof.as_deref(),
                        selected,
                    )?;
                }
                // Rejection's accepted event survives its own directory disconnect.
                // NoDenial likewise says nothing about successful payload eligibility.
                apply(disposition)
            })
    }

    fn check_source(
        &self,
        settings: &super::adoption::SettingsAttachment,
        config: &intent_core::settings_file::GitlabSettings,
        descriptor: Option<&GitlabDescriptor>,
        proof: Option<&AttestedSource>,
        selected: &RepositorySecretRequest,
    ) -> Result<()> {
        if settings.source.is_none()
            || settings.store.is_none()
            || selected.source != RepositoryCredentialSource::GitlabSecretSlot
        {
            return Err(Error::Unverified);
        }
        let proof = proof.ok_or(Error::Unverified)?;
        if proof.request != *selected {
            return Err(Error::SecretMismatch);
        }
        let expected = self.scope.descriptor();
        if descriptor != Some(expected)
            || proof.descriptor != *expected
            || super::adoption::approved_descriptor(config, &settings.fixtures).as_ref()
                != Some(expected)
        {
            return Err(Error::BoundaryMismatch);
        }
        Ok(())
    }
}

/// Required locks retain their existing blocking/error semantics. Additional
/// optional locks never block and never recover poisoned data.
fn output_lock<T>(
    mutex: &Mutex<T>,
    required: bool,
) -> Result<Option<std::sync::MutexGuard<'_, T>>> {
    if required {
        mutex.lock().map(Some).map_err(|_| Error::Indeterminate)
    } else {
        Ok(mutex.try_lock().ok())
    }
}

/// Background observation lock: blocking, or `Ok(None)` while busy. Poison is
/// an error either way, unlike the optional output path.
fn observation_lock<T>(
    mutex: &Mutex<T>,
    blocking: bool,
) -> Result<Option<std::sync::MutexGuard<'_, T>>> {
    if blocking {
        return mutex.lock().map(Some).map_err(|_| Error::Indeterminate);
    }
    match mutex.try_lock() {
        Ok(guard) => Ok(Some(guard)),
        Err(std::sync::TryLockError::WouldBlock) => Ok(None),
        Err(std::sync::TryLockError::Poisoned(_)) => Err(Error::Indeterminate),
    }
}

impl crate::Services {
    /// Metadata only, including non-ready states. No read grant or source I/O.
    pub(crate) fn gitlab_repository_connection_facts(
        &self,
    ) -> Result<super::RepositoryConnectionFacts> {
        RepositoryConnectionFacts::observe(
            &self.gitlab_credential_gate,
            &self.repository_connection_directory(),
        )
    }
}

impl crate::Services {
    /// Observe only this Services instance's original settled, paired owner.
    /// This reads no secret and supplies no caller, target or read authority.
    pub(crate) fn gitlab_repository_settled_connection(
        &self,
    ) -> Result<super::RepositorySettledConnection> {
        let gate = (*self.gitlab_credential_gate).clone();
        let owner = gate.repository.get().cloned().ok_or(Error::Unverified)?;
        RepositorySettledConnection::observe(gate, owner, None)
    }

    /// Capture only this Services instance's installed owner and actual read
    /// admission. Dispatch deadlines do not govern eligibility of retained data.
    pub(crate) fn gitlab_repository_read_eligibility(
        &self,
        admission: &RepositoryCredentialAdmission,
    ) -> Result<super::RepositoryReadEligibility> {
        let owner = self
            .gitlab_credential_gate
            .repository
            .get()
            .cloned()
            .ok_or(Error::Unverified)?;
        let scope = RepositoryReadScope::capture(owner.directory.clone(), admission)?;
        Ok(RepositoryReadEligibility { owner, scope })
    }

    /// Capture the original installed source, with no selectable replacement.
    pub(crate) fn gitlab_repository_secret_reader(
        &self,
    ) -> Result<Arc<dyn RepositorySecretReader>> {
        let gate = (*self.gitlab_credential_gate).clone();
        let owner = gate.repository.get().cloned().ok_or(Error::Unverified)?;
        let settings = owner.settings.get().ok_or(Error::Unverified)?;
        let store = settings.store.clone().ok_or(Error::Unverified)?;
        Ok(Arc::new(GitlabRepositorySecretReader {
            owner,
            gate,
            store,
        }))
    }
}

impl RepositorySecretReader for GitlabRepositorySecretReader {
    fn load<'a>(
        &'a self,
        expected: &'a RepositorySecretRequest,
    ) -> CredentialFuture<'a, RepositorySecretSnapshot> {
        Box::pin(async move {
            if expected.source != RepositoryCredentialSource::GitlabSecretSlot {
                return Err(Error::Unverified);
            }
            let guard = self.gate.lock().await;
            let original = self.owner.current_source(expected)?;
            let store = self.store.clone();
            let lease = guard.lease();
            #[cfg(test)]
            let probe = self.owner.evidence.read_probe.lock().unwrap().clone();
            let loaded = tokio::task::spawn_blocking(move || {
                let _lease = lease;
                #[cfg(test)]
                if let Some(probe) = probe {
                    probe();
                }
                SecretMaterial::load(&store)
            })
            .await
            .map_err(|_| Error::Indeterminate)?;
            let current = self.owner.current_source(expected)?;
            if !Arc::ptr_eq(&original, &current) {
                return Err(Error::SecretMismatch);
            }
            let material = loaded?;
            let token = match material.access() {
                Ok(token) => token,
                Err(error) => {
                    self.owner.evidence.invalidate_matching(&original)?;
                    return Err(error);
                }
            };
            if material.fingerprint(&self.owner.evidence) != original.fingerprint {
                self.owner.evidence.invalidate_matching(&original)?;
                return Err(Error::SecretMismatch);
            }
            let snapshot = RepositorySecretSnapshot {
                request: original.request.clone(),
                token: SecretString::from(token.trim()),
            };
            drop(guard);
            Ok(snapshot)
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;

// The standalone credential test wrapper has no Services owner. Include these
// real-owner interaction cases only in the library's existing private owner.
#[cfg(test)]
#[path = "secret_reader/tests/read.rs"]
mod read_tests;
