//! `intentd-accounts --version` / `-V`: what the container image smoke test and
//! operators run. It needs no settings and touches no database.
#![cfg(feature = "postgres")]

use std::process::{Command, Stdio};

#[test]
fn version_prints_one_line_without_settings() {
    for flag in ["--version", "-V"] {
        let out = Command::new(env!("CARGO_BIN_EXE_intentd-accounts"))
            .arg(flag)
            .env_clear()
            .stdin(Stdio::null())
            .output()
            .expect("run intentd-accounts");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{flag}: {stdout}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let line = stdout.trim_end();
        assert!(
            line.starts_with(&format!("intentd-accounts {} (", env!("CARGO_PKG_VERSION")))
                && line.ends_with(')'),
            "{flag}: {line:?}"
        );
        assert_eq!(stdout.lines().count(), 1, "{flag}: {stdout:?}");
    }
}
