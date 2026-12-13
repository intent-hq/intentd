//! Command-only identity contract: never spawn a daemon or inspect host credentials.
use crate::common;

use std::ffi::OsStr;
use std::path::Path;
use std::process::Command;

#[derive(Debug, PartialEq, Eq)]
enum EnvSetting<'a> {
    Inherited,
    Removed,
    Set(&'a OsStr),
}

fn explicit_env<'a>(cmd: &'a Command, name: &str) -> EnvSetting<'a> {
    match cmd.get_envs().find(|(key, _)| *key == OsStr::new(name)) {
        None => EnvSetting::Inherited,
        Some((_, None)) => EnvSetting::Removed,
        Some((_, Some(value))) => EnvSetting::Set(value),
    }
}

fn fixture_command(data_dir: &Path, fixed: bool) -> Command {
    if fixed {
        common::hermetic_serve_command_fixed_port(data_dir)
    } else {
        common::hermetic_serve_command(data_dir)
    }
}

fn identity_contract(cmd: &Command, data_dir: &Path) -> Result<(), &'static str> {
    for name in [
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
        "GH_HOST",
    ] {
        if explicit_env(cmd, name) != EnvSetting::Removed {
            return Err(name);
        }
    }
    for (name, path) in [
        ("GH_CONFIG_DIR", data_dir.join("gh-config")),
        ("INTENTD_SECRETS_FILE", data_dir.join("secrets.json")),
    ] {
        if explicit_env(cmd, name) != EnvSetting::Set(path.as_os_str()) {
            return Err(name);
        }
    }
    let gh = data_dir.join("gh-config");
    if !gh.is_dir() || std::fs::read_dir(gh).unwrap().next().is_some() {
        return Err("GH_CONFIG_DIR must be empty");
    }
    Ok(())
}

#[test]
fn environment_probe_distinguishes_inherited_removed_and_explicit_values() {
    let mut cmd = Command::new("never-executed");
    assert_eq!(explicit_env(&cmd, "GH_TOKEN"), EnvSetting::Inherited);
    cmd.env_remove("GH_TOKEN");
    assert_eq!(explicit_env(&cmd, "GH_TOKEN"), EnvSetting::Removed);
    cmd.env("GH_TOKEN", "synthetic-token");
    assert_eq!(
        explicit_env(&cmd, "GH_TOKEN"),
        EnvSetting::Set(OsStr::new("synthetic-token"))
    );
    cmd.env("GH_TOKEN", "");
    assert_eq!(
        explicit_env(&cmd, "GH_TOKEN"),
        EnvSetting::Set(OsStr::new(""))
    );
}

#[test]
fn both_constructors_supply_complete_identity_and_preserve_port_behavior() {
    for fixed in [false, true] {
        let dir = common::test_tempdir("serve-contract-");
        let mut cmd = fixture_command(dir.path(), fixed);
        assert_eq!(identity_contract(&cmd, dir.path()), Ok(()));
        assert_eq!(cmd.get_program(), OsStr::new(env!("CARGO_BIN_EXE_intentd")));
        assert_eq!(cmd.get_args().collect::<Vec<_>>(), [OsStr::new("serve")]);
        assert_eq!(
            explicit_env(&cmd, "INTENTD_DATA_DIR"),
            EnvSetting::Set(dir.path().as_os_str())
        );
        assert_eq!(
            explicit_env(&cmd, "INTENTD_TCP_PORT"),
            if fixed {
                EnvSetting::Inherited
            } else {
                EnvSetting::Set(OsStr::new("0"))
            }
        );
        cmd.env("INTENTD_TCP_PORT", "54321");
        assert_eq!(
            explicit_env(&cmd, "INTENTD_TCP_PORT"),
            EnvSetting::Set(OsStr::new("54321"))
        );
    }
}

#[test]
fn every_missing_identity_setting_is_detected_before_spawn() {
    for fixed in [false, true] {
        for missing in [
            "GITHUB_TOKEN",
            "GH_TOKEN",
            "GH_ENTERPRISE_TOKEN",
            "GITHUB_ENTERPRISE_TOKEN",
            "GH_HOST",
            "GH_CONFIG_DIR",
            "INTENTD_SECRETS_FILE",
        ] {
            let dir = common::test_tempdir("serve-contract-mutation-");
            let cmd = fixture_command(dir.path(), fixed);
            assert_eq!(identity_contract(&cmd, dir.path()), Ok(()));
            // Rebuild explicit command settings while omitting exactly one setting.
            // No env_clear: an absent entry must model inheritance, not removal.
            let mut mutant = Command::new(cmd.get_program());
            mutant.args(cmd.get_args());
            for (key, value) in cmd.get_envs() {
                if key == OsStr::new(missing) {
                    continue;
                }
                match value {
                    Some(value) => {
                        mutant.env(key, value);
                    }
                    None => {
                        mutant.env_remove(key);
                    }
                }
            }
            assert_eq!(explicit_env(&mutant, missing), EnvSetting::Inherited);
            assert_eq!(identity_contract(&mutant, dir.path()), Err(missing));
            mutant.env(missing, "synthetic-host-value");
            assert_eq!(identity_contract(&mutant, dir.path()), Err(missing));
        }
    }
}

#[test]
fn empty_config_reuse_preserves_private_secrets_and_fixture_state() {
    let dir = common::test_tempdir("serve-contract-reuse-");
    std::fs::create_dir(dir.path().join("gh-config")).unwrap();
    let secrets = dir.path().join("secrets.json");
    std::fs::write(&secrets, "synthetic private fixture state").unwrap();
    for fixed in [false, true] {
        let cmd = fixture_command(dir.path(), fixed);
        assert_eq!(identity_contract(&cmd, dir.path()), Ok(()));
        assert_eq!(
            std::fs::read_to_string(&secrets).unwrap(),
            "synthetic private fixture state"
        );
    }
}

#[test]
fn populated_config_is_rejected_without_erasing_fixture_state() {
    for fixed in [false, true] {
        let dir = common::test_tempdir("serve-contract-populated-");
        let gh = dir.path().join("gh-config");
        std::fs::create_dir(&gh).unwrap();
        let hosts = gh.join("hosts.yml");
        std::fs::write(&hosts, "synthetic private identity").unwrap();
        let rejected = {
            let _suppress = common::suppress_failure_retention();
            std::panic::catch_unwind(|| fixture_command(dir.path(), fixed)).is_err()
        };
        assert!(rejected);
        assert_eq!(
            std::fs::read_to_string(hosts).unwrap(),
            "synthetic private identity"
        );
    }
}

#[cfg(unix)]
#[test]
fn config_symlink_is_rejected_even_when_target_is_empty() {
    for fixed in [false, true] {
        let dir = common::test_tempdir("serve-contract-symlink-");
        let other = common::test_tempdir("serve-contract-other-");
        std::os::unix::fs::symlink(other.path(), dir.path().join("gh-config")).unwrap();
        let rejected = {
            let _suppress = common::suppress_failure_retention();
            std::panic::catch_unwind(|| fixture_command(dir.path(), fixed)).is_err()
        };
        assert!(rejected);
        assert_eq!(std::fs::read_dir(other.path()).unwrap().count(), 0);
    }
}

#[cfg(unix)]
#[test]
fn secrets_symlink_is_rejected_without_reading_its_target() {
    for fixed in [false, true] {
        let dir = common::test_tempdir("serve-contract-secrets-link-");
        let other = common::test_tempdir("serve-contract-secrets-target-");
        let target = other.path().join("secrets.json");
        std::fs::write(&target, "synthetic outside secret").unwrap();
        std::os::unix::fs::symlink(&target, dir.path().join("secrets.json")).unwrap();
        let rejected = {
            let _suppress = common::suppress_failure_retention();
            std::panic::catch_unwind(|| fixture_command(dir.path(), fixed)).is_err()
        };
        assert!(rejected);
        assert_eq!(
            std::fs::read_to_string(target).unwrap(),
            "synthetic outside secret"
        );
    }
}

#[test]
fn reapplying_identity_after_overrides_restores_all_identity_settings() {
    let dir = common::test_tempdir("serve-contract-reapply-");
    let mut cmd = fixture_command(dir.path(), false);
    for key in [
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
        "GH_HOST",
        "GH_CONFIG_DIR",
        "INTENTD_SECRETS_FILE",
    ] {
        cmd.env(key, "synthetic-host-value");
    }
    cmd.env("MOCK_AGENT_VALUE", "keep-me");
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    assert_eq!(identity_contract(&cmd, dir.path()), Ok(()));
    assert_eq!(
        explicit_env(&cmd, "MOCK_AGENT_VALUE"),
        EnvSetting::Set(OsStr::new("keep-me"))
    );
}

#[test]
fn mock_token_exception_restores_private_paths_and_confines_endpoints() {
    let dir = common::test_tempdir("mock-token-contract-");
    let mut cmd = fixture_command(dir.path(), false);
    for key in [
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
        "GH_HOST",
        "GH_CONFIG_DIR",
        "INTENTD_SECRETS_FILE",
    ] {
        cmd.env(key, "synthetic-host-value");
    }
    cmd.env("INTENTD_GITHUB_API_BASE_URI", "http://127.0.0.1:32123");
    // fixture-identity: allow — synthetic command-only mock token contract; no process or network.
    common::mock_github_token(&mut cmd, dir.path(), "synthetic-mock-token");
    assert_eq!(
        explicit_env(&cmd, "GITHUB_TOKEN"),
        EnvSetting::Set(OsStr::new("synthetic-mock-token"))
    );
    assert_eq!(
        explicit_env(&cmd, "INTENTD_GITHUB_API_BASE_URI"),
        EnvSetting::Set(OsStr::new("http://127.0.0.1:32123"))
    );
    assert_eq!(
        explicit_env(&cmd, "INTENTD_GITHUB_LOGIN_BASE_URI"),
        EnvSetting::Set(OsStr::new("http://127.0.0.1:0"))
    );
    cmd.env_remove("GITHUB_TOKEN");
    assert_eq!(identity_contract(&cmd, dir.path()), Ok(()));
}

#[test]
fn mock_token_exception_rejects_missing_or_nonlocal_endpoints() {
    for (api, login) in [
        (None, None),
        (Some("https://api.github.com"), None),
        (Some("http://127.0.0.1:1234"), Some("https://github.com")),
        (Some("http://127.0.0.1.example.invalid:1234"), None),
    ] {
        let dir = common::test_tempdir("mock-token-invalid-");
        let mut cmd = fixture_command(dir.path(), false);
        if let Some(api) = api {
            cmd.env("INTENTD_GITHUB_API_BASE_URI", api);
        }
        if let Some(login) = login {
            cmd.env("INTENTD_GITHUB_LOGIN_BASE_URI", login);
        }
        let rejected = {
            let _suppress = common::suppress_failure_retention();
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // fixture-identity: allow — negative endpoint contract with a synthetic token; never spawned.
                common::mock_github_token(&mut cmd, dir.path(), "synthetic-mock-token");
            }))
            .is_err()
        };
        assert!(rejected);
    }
}

#[test]
fn pty_wrapper_copies_complete_constructor_after_synthetic_overrides() {
    let dir = common::test_tempdir("pty-identity-contract-");
    let mut cmd = portable_pty::CommandBuilder::new("never-executed");
    for key in [
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
        "GH_HOST",
        "GH_CONFIG_DIR",
        "INTENTD_SECRETS_FILE",
    ] {
        cmd.env(key, "synthetic-host-value");
    }
    cmd.env("FIXTURE", "keep-me");
    common::hermetic_pty_fixture_identity(&mut cmd, dir.path());
    for key in [
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "GH_ENTERPRISE_TOKEN",
        "GITHUB_ENTERPRISE_TOKEN",
        "GH_HOST",
    ] {
        assert_eq!(cmd.get_env(key), None);
    }
    for (key, path) in [
        ("GH_CONFIG_DIR", dir.path().join("gh-config")),
        ("INTENTD_SECRETS_FILE", dir.path().join("secrets.json")),
    ] {
        assert_eq!(cmd.get_env(key), Some(path.as_os_str()));
    }
    assert_eq!(
        cmd.get_env("INTENTD_DATA_DIR"),
        Some(dir.path().as_os_str())
    );
    assert_eq!(cmd.get_env("INTENTD_TCP_PORT"), Some(OsStr::new("0")));
    assert_eq!(cmd.get_env("FIXTURE"), Some(OsStr::new("keep-me")));
}

const RESUME: &str = common::RESUME_ON_START_TEST_DEFAULT_ENV;

#[test]
fn both_constructors_pin_resume_on_start_off() {
    for fixed in [false, true] {
        let dir = common::test_tempdir("serve-contract-resume-");
        let cmd = fixture_command(dir.path(), fixed);
        assert_eq!(
            explicit_env(&cmd, RESUME),
            EnvSetting::Set(OsStr::new("off"))
        );
    }
}

#[test]
fn resume_opt_in_survives_a_later_identity_reset() {
    let dir = common::test_tempdir("serve-contract-resume-opt-in-");
    let mut cmd = fixture_command(dir.path(), false);
    common::opt_into_resume_on_start(&mut cmd);
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    assert_eq!(
        explicit_env(&cmd, RESUME),
        EnvSetting::Set(OsStr::new("on"))
    );
    assert_eq!(identity_contract(&cmd, dir.path()), Ok(()));
}

#[test]
fn identity_reset_after_env_clear_restores_resume_off() {
    let dir = common::test_tempdir("serve-contract-resume-clear-");
    let mut cmd = fixture_command(dir.path(), false);
    common::opt_into_resume_on_start(&mut cmd);
    cmd.env_clear();
    assert_eq!(explicit_env(&cmd, RESUME), EnvSetting::Inherited);
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    assert_eq!(
        explicit_env(&cmd, RESUME),
        EnvSetting::Set(OsStr::new("off"))
    );
}

#[test]
fn identity_reset_repins_resume_after_an_explicit_removal() {
    let dir = common::test_tempdir("serve-contract-resume-removed-");
    let mut cmd = fixture_command(dir.path(), false);
    cmd.env_remove(RESUME);
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    assert_eq!(
        explicit_env(&cmd, RESUME),
        EnvSetting::Set(OsStr::new("off"))
    );
}

#[test]
fn harness_and_daemon_share_the_resume_seam_name() {
    assert_eq!(
        RESUME,
        intent_core::settings_file::RESUME_ON_START_TEST_DEFAULT_ENV
    );
}

#[test]
fn pty_wrapper_always_pins_resume_off() {
    let dir = common::test_tempdir("pty-resume-contract-");
    for preset in [None, Some("auto"), Some("on")] {
        let mut cmd = portable_pty::CommandBuilder::new("never-executed");
        match preset {
            Some(value) => cmd.env(RESUME, value),
            None => cmd.env_remove(RESUME),
        }
        common::hermetic_pty_fixture_identity(&mut cmd, dir.path());
        assert_eq!(cmd.get_env(RESUME), Some(OsStr::new("off")), "{preset:?}");
    }
}

const PREWARM: &str = common::PROVIDER_DISCOVERY_PREWARM_TEST_ENV;

#[test]
fn both_constructors_pin_provider_discovery_prewarm_off() {
    for fixed in [false, true] {
        let dir = common::test_tempdir("serve-contract-prewarm-");
        let cmd = fixture_command(dir.path(), fixed);
        assert_eq!(
            explicit_env(&cmd, PREWARM),
            EnvSetting::Set(OsStr::new("off"))
        );
    }
}

#[test]
fn provider_discovery_prewarm_opt_in_survives_a_later_identity_reset() {
    let dir = common::test_tempdir("serve-contract-prewarm-opt-in-");
    let mut cmd = fixture_command(dir.path(), false);
    common::opt_into_provider_discovery_prewarm(&mut cmd);
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    assert_eq!(
        explicit_env(&cmd, PREWARM),
        EnvSetting::Set(OsStr::new("on"))
    );
    assert_eq!(identity_contract(&cmd, dir.path()), Ok(()));
}

#[test]
fn identity_reset_after_env_clear_restores_provider_discovery_prewarm_off() {
    let dir = common::test_tempdir("serve-contract-prewarm-clear-");
    let mut cmd = fixture_command(dir.path(), false);
    common::opt_into_provider_discovery_prewarm(&mut cmd);
    cmd.env_clear();
    assert_eq!(explicit_env(&cmd, PREWARM), EnvSetting::Inherited);
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    assert_eq!(
        explicit_env(&cmd, PREWARM),
        EnvSetting::Set(OsStr::new("off"))
    );
}

#[test]
fn identity_reset_repins_provider_discovery_prewarm_after_an_explicit_removal() {
    let dir = common::test_tempdir("serve-contract-prewarm-removed-");
    let mut cmd = fixture_command(dir.path(), false);
    cmd.env_remove(PREWARM);
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    assert_eq!(
        explicit_env(&cmd, PREWARM),
        EnvSetting::Set(OsStr::new("off"))
    );
}

#[test]
fn harness_and_daemon_share_the_provider_discovery_prewarm_seam_name() {
    assert_eq!(
        PREWARM,
        intent_services::PROVIDER_DISCOVERY_PREWARM_TEST_ENV
    );
}

#[test]
fn pty_wrapper_always_pins_provider_discovery_prewarm_off() {
    let dir = common::test_tempdir("pty-prewarm-contract-");
    for preset in [None, Some("on")] {
        let mut cmd = portable_pty::CommandBuilder::new("never-executed");
        match preset {
            Some(value) => cmd.env(PREWARM, value),
            None => cmd.env_remove(PREWARM),
        }
        common::hermetic_pty_fixture_identity(&mut cmd, dir.path());
        assert_eq!(cmd.get_env(PREWARM), Some(OsStr::new("off")), "{preset:?}");
    }
}

const RUNNER_GIT_CONFIG: [&str; 2] = ["GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT"];

#[test]
fn both_constructors_drop_the_runners_git_config() {
    for fixed in [false, true] {
        let dir = common::test_tempdir("serve-contract-git-config-");
        let cmd = fixture_command(dir.path(), fixed);
        for key in RUNNER_GIT_CONFIG {
            assert_eq!(explicit_env(&cmd, key), EnvSetting::Removed, "{key}");
        }
    }
}

#[test]
fn test_owned_git_config_survives_a_later_identity_reset() {
    let dir = common::test_tempdir("serve-contract-git-config-owned-");
    let mut cmd = fixture_command(dir.path(), false);
    cmd.env("GIT_CONFIG_PARAMETERS", "'protocol.file.allow=always'")
        .env("GIT_CONFIG_COUNT", "1")
        .env("GIT_CONFIG_KEY_0", "user.name")
        .env("GIT_CONFIG_VALUE_0", "Fixture");
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    for (key, value) in [
        ("GIT_CONFIG_PARAMETERS", "'protocol.file.allow=always'"),
        ("GIT_CONFIG_COUNT", "1"),
        ("GIT_CONFIG_KEY_0", "user.name"),
        ("GIT_CONFIG_VALUE_0", "Fixture"),
    ] {
        assert_eq!(
            explicit_env(&cmd, key),
            EnvSetting::Set(OsStr::new(value)),
            "{key}"
        );
    }
}

/// Set only in the child the parent test starts.
const GIT_CONFIG_CHILD: &str = "INTENTD_GIT_CONFIG_CONTRACT_CHILD";

#[test]
fn numbered_git_config_in_the_runners_environment_is_dropped() {
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &common::exact_test_name(module_path!(), "runner_with_numbered_git_config"),
            "--test-threads=1",
        ])
        .env(GIT_CONFIG_CHILD, "1")
        .env("GIT_CONFIG_COUNT", "2")
        .env("GIT_CONFIG_KEY_0", "credential.helper")
        .env("GIT_CONFIG_VALUE_0", "inherited")
        .env("GIT_CONFIG_KEY_1", "user.name")
        .env("GIT_CONFIG_VALUE_1", "inherited")
        .status()
        .unwrap();
    assert!(status.success(), "the child's contract failed: {status}");
}

/// Run by the parent test in a child whose environment has the pairs; a
/// no-op otherwise.
#[test]
fn runner_with_numbered_git_config() {
    if std::env::var_os(GIT_CONFIG_CHILD).is_none() {
        return;
    }
    let dir = common::test_tempdir("serve-contract-git-config-numbered-");
    let mut cmd = fixture_command(dir.path(), false);
    cmd.env("GIT_CONFIG_KEY_1", "user.email");
    common::hermetic_fixture_identity(&mut cmd, dir.path());
    for key in [
        "GIT_CONFIG_KEY_0",
        "GIT_CONFIG_VALUE_0",
        "GIT_CONFIG_VALUE_1",
    ] {
        assert_eq!(explicit_env(&cmd, key), EnvSetting::Removed, "{key}");
    }
    assert_eq!(
        explicit_env(&cmd, "GIT_CONFIG_KEY_1"),
        EnvSetting::Set(OsStr::new("user.email"))
    );
}

#[test]
fn pty_wrapper_drops_the_runners_git_config() {
    let dir = common::test_tempdir("pty-git-config-contract-");
    let mut cmd = portable_pty::CommandBuilder::new("never-executed");
    // The builder snapshots the environment, so a preset value is what an
    // inherited one looks like.
    for key in RUNNER_GIT_CONFIG {
        cmd.env(key, "inherited");
    }
    common::hermetic_pty_fixture_identity(&mut cmd, dir.path());
    for key in RUNNER_GIT_CONFIG {
        assert_eq!(cmd.get_env(key), None, "{key}");
    }
}
