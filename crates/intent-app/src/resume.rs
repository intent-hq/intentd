//! Startup policy for resuming interrupted agents: the daemon at start and an
//! orchestrator each time it claims a tenant seed one-shot `agent.resume` jobs
//! (see `intent_services::agent_resume_job`) when this policy allows it.

use intent_core::settings_file::ResumeInterruptedOnStart;

/// Whether a claimed tenant resumes its interrupted agents: always, unless
/// `agents.resumeInterruptedOnStart` is `off`. An orchestrator has no
/// display, so `auto` resumes, as it does on a headless daemon.
#[must_use]
pub fn resume_on_claim(setting: ResumeInterruptedOnStart) -> bool {
    !matches!(setting, ResumeInterruptedOnStart::Off)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_claimed_tenant_resumes_unless_the_setting_is_off() {
        assert!(resume_on_claim(ResumeInterruptedOnStart::Auto));
        assert!(resume_on_claim(ResumeInterruptedOnStart::On));
        assert!(!resume_on_claim(ResumeInterruptedOnStart::Off));
    }
}
