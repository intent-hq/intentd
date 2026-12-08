//! Manifest scope validation, risk flags and grant subset checks
//! (PROTOCOL §5.60 "Permission scopes", "Risk tiers", "Approving scopes").

use super::*;
use serde_json::json;

fn features(v: &[&str]) -> Vec<String> {
    let mut f: Vec<String> = v.iter().map(|s| (*s).to_owned()).collect();
    f.sort();
    f
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "call sites pass json! literals"
)]
fn parse(level: u8, feats: &[&str], scopes: Value) -> Result<Scopes, Error> {
    let perms = json!({ "level": level, "features": feats, "scopes": scopes });
    parse_manifest_scopes(perms.as_object().unwrap(), level, &features(feats))
}

fn field(e: &Error) -> String {
    match e {
        Error::App(a) => a.data["field"].as_str().unwrap_or("").to_owned(),
        other => panic!("not an app error: {other}"),
    }
}

fn policy() -> PathPolicy {
    PathPolicy::new(&[], Some(PathBuf::from("/home/u")))
}

#[test]
fn a_dangerous_feature_needs_its_scope_and_a_scope_needs_its_feature() {
    let e = parse(3, &["network"], json!({})).unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes");
    let e = parse(3, &[], json!({ "exec": { "commands": ["git"] } })).unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/exec");
    let e = parse(
        3,
        &["fsRead"],
        json!({ "fs": { "read": ["/a"], "write": ["/b"] } }),
    )
    .unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/fs/write");
    let e = parse(3, &["fsWrite"], json!({ "fs": { "read": ["/a"] } })).unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/fs/read");
    // openExternal's scope is optional; a level 2 app may have only it.
    assert!(parse(2, &["openExternal"], json!({})).is_ok());
    assert!(parse(
        2,
        &["openExternal"],
        json!({ "openExternal": { "schemes": ["mailto"] } })
    )
    .is_ok());
    let e = parse(
        2,
        &["models"],
        json!({ "network": { "origins": ["https://a.com"] } }),
    )
    .unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/network");
    let e = parse(
        3,
        &["network"],
        json!({ "network": { "origins": ["https://a.com"], "extra": 1 } }),
    )
    .unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/network/extra");
}

#[test]
fn network_defaults_and_origin_rules() {
    let s = parse(
        3,
        &["network"],
        json!({ "network": { "origins": ["https://api.github.com"] } }),
    )
    .unwrap();
    let n = s.network.unwrap();
    assert_eq!(n.methods, ["GET", "HEAD"]);
    assert!(!n.allow_private_net);
    for good in [
        "https://a.com",
        "http://a.com:8080",
        "https://*.example.com",
        "https://[::1]:8443",
        "http://10.0.0.1",
        "https://xn--bcher-kva.de",
    ] {
        assert!(is_origin_pattern(good), "{good}");
    }
    for bad in [
        "https://a.com:443",
        "http://a.com:80",
        "https://*.com",
        "https://A.com",
        "https://a.com/",
        "https://u@a.com",
        "ftp://a.com",
        "https://a.com?x",
        "https://",
        "https://a.com:0",
        "https://a.com:080",
        "https://*.*.a.com",
        "https://bücher.de",
    ] {
        assert!(!is_origin_pattern(bad), "{bad}");
    }
    let e = parse(
        3,
        &["network"],
        json!({ "network": { "origins": ["*", "https://a.com"] } }),
    )
    .unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/network/origins");
    let e = parse(
        3,
        &["network"],
        json!({ "network": { "origins": ["https://a.com"], "methods": ["TRACE"] } }),
    )
    .unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/network/methods/0");
    let e = parse(
        3,
        &["network"],
        json!({ "network": { "origins": ["https://a.com", "https://a.com"] } }),
    )
    .unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/network/origins/1");
}

#[test]
fn origin_matching() {
    let u = |s: &str| reqwest::Url::parse(s).unwrap();
    assert!(origin_matches("https://a.com", &u("https://a.com/x?y")));
    assert!(origin_matches("https://a.com", &u("https://a.com:443/")));
    assert!(!origin_matches("https://a.com", &u("http://a.com/")));
    assert!(!origin_matches("https://a.com", &u("https://a.com:8443/")));
    assert!(origin_matches(
        "https://*.example.com",
        &u("https://x.y.example.com/")
    ));
    assert!(!origin_matches(
        "https://*.example.com",
        &u("https://example.com/")
    ));
    assert!(!origin_matches(
        "https://*.example.com",
        &u("https://badexample.com/")
    ));
    assert!(origin_matches("*", &u("http://anything:1/")));
    assert!(origin_matches(
        "https://[::1]:8443",
        &u("https://[0:0::1]:8443/")
    ));
}

#[test]
fn exec_fs_secrets_and_scheme_rules() {
    let s = parse(
        3,
        &["exec"],
        json!({ "exec": { "commands": ["git", "/usr/local/bin/ffmpeg"] } }),
    )
    .unwrap();
    let e = s.exec.unwrap();
    assert_eq!(e.cwd_mode, "temp");
    assert!(!e.allow_shell);
    for bad in [
        json!(["."]),
        json!([".."]),
        json!(["a b"]),
        json!(["rel/path"]),
        json!(["*", "git"]),
        json!([]),
    ] {
        assert!(
            parse(3, &["exec"], json!({ "exec": { "commands": bad } })).is_err(),
            "{bad}"
        );
    }
    assert!(parse(
        3,
        &["exec"],
        json!({ "exec": { "commands": ["git"], "cwdMode": "home" } })
    )
    .is_err());
    assert!(parse(
        3,
        &["fsRead"],
        json!({ "fs": { "read": ["~/Documents/Notes", "$USER_PICK", "/abs"] } })
    )
    .is_ok());
    for bad in [
        json!(["$USER_PICK", "$USER_PICK"]),
        json!(["relative"]),
        json!(["/a/../b"]),
        json!(["~user/x"]),
    ] {
        assert!(
            parse(3, &["fsRead"], json!({ "fs": { "read": bad } })).is_err(),
            "{bad}"
        );
    }
    let ok = parse(
        3,
        &["network", "exec", "secrets"],
        json!({
            "network": { "origins": ["https://api.github.com"] },
            "exec": { "commands": ["git"], "allowShell": true },
            "secrets": { "names": ["GITHUB_TOKEN"], "bindings": { "GITHUB_TOKEN": { "origins": ["https://api.github.com"], "commands": ["$SHELL"] } } }
        }),
    );
    assert!(ok.is_ok(), "{ok:?}");
    let e = parse(
        3,
        &["network", "secrets"],
        json!({
            "network": { "origins": ["https://a.com"] },
            "secrets": { "names": ["T"], "bindings": { "T": { "origins": ["https://b.com"] } } }
        }),
    )
    .unwrap_err();
    assert_eq!(
        field(&e),
        "/permissions/scopes/secrets/bindings/T/origins/0"
    );
    let e = parse(
        3,
        &["secrets"],
        json!({ "secrets": { "names": ["T"], "bindings": { "U": {} } } }),
    )
    .unwrap_err();
    assert_eq!(field(&e), "/permissions/scopes/secrets/bindings/U");
    assert!(parse(
        3,
        &["secrets"],
        json!({ "secrets": { "names": ["lower"] } })
    )
    .is_err());
    for bad in ["file", "javascript", "data", "http"] {
        assert!(
            parse(
                2,
                &["openExternal"],
                json!({ "openExternal": { "schemes": [bad] } })
            )
            .is_err(),
            "{bad}"
        );
    }
}

#[test]
fn risk_tiers_and_flags() {
    let p = policy();
    let none = Scopes::default();
    assert_eq!(
        risk(&features(&["models"]), &none, &p),
        Risk {
            tier: "standard",
            flags: vec![]
        }
    );
    let mail = parse(
        2,
        &["openExternal"],
        json!({ "openExternal": { "schemes": ["https", "mailto"] } }),
    )
    .unwrap();
    assert_eq!(risk(&features(&["openExternal"]), &mail, &p).tier, "scoped");
    let net = parse(
        3,
        &["network"],
        json!({ "network": { "origins": ["https://a.com"] } }),
    )
    .unwrap();
    assert_eq!(
        risk(&features(&["network"]), &net, &p),
        Risk {
            tier: "scoped",
            flags: vec![]
        }
    );
    let all = parse(
        3,
        &["network", "exec", "fsRead", "fsWrite"],
        json!({
            "network": { "origins": ["*"], "allowPrivateNet": true },
            "exec": { "commands": ["*"], "allowShell": true, "cwdMode": "any" },
            "fs": { "read": ["~/.ssh"], "write": ["~/"] }
        }),
    )
    .unwrap();
    let r = risk(
        &features(&["network", "exec", "fsRead", "fsWrite"]),
        &all,
        &p,
    );
    assert_eq!(r.tier, "critical");
    assert_eq!(
        r.flags,
        [
            "exec-any-command",
            "exec-cwd-any",
            "exec-shell",
            "fs-sensitive",
            "fs-write-broad",
            "network-any-origin",
            "network-private",
        ]
    );
    let root = parse(3, &["fsWrite"], json!({ "fs": { "write": ["/"] } })).unwrap();
    assert_eq!(critical_flags(&root, &p), ["fs-write-broad"]);
    let docs = parse(
        3,
        &["fsWrite"],
        json!({ "fs": { "write": ["~/Documents"] } }),
    )
    .unwrap();
    assert!(critical_flags(&docs, &p).is_empty());
}

#[test]
fn a_grant_is_a_subset_of_the_request() {
    let p = policy();
    let req = parse(3, &["network", "exec", "secrets"], json!({
        "network": { "origins": ["https://a.com", "https://b.com"], "methods": ["GET", "POST"] },
        "exec": { "commands": ["git", "ls"], "allowShell": true, "cwdMode": "approved-dirs" },
        "secrets": { "names": ["A", "B"], "bindings": { "A": { "origins": ["https://a.com", "https://b.com"], "commands": ["git", "$SHELL"] } } }
    })).unwrap();
    let all = features(&["network", "exec", "secrets"]);
    let ok = json!({
        "network": { "origins": ["https://a.com"], "methods": ["GET"] },
        "exec": { "commands": ["git"], "cwdMode": "temp" },
        "secrets": { "names": ["A"] }
    });
    let g = check_grant(&req, &all, Some(&ok), &p).unwrap().unwrap();
    // Bindings are restricted to the granted origins, commands and shell.
    assert_eq!(
        g.secrets.as_ref().unwrap().bindings["A"],
        Binding {
            origins: vec!["https://a.com".into()],
            commands: vec!["git".into()]
        }
    );
    assert!(!g.exec.as_ref().unwrap().allow_shell);
    let bad = [
        json!({ "network": { "origins": ["https://c.com"], "methods": ["GET"] }, "exec": { "commands": ["git"] }, "secrets": { "names": ["A"] } }),
        json!({ "network": { "origins": [], "methods": ["GET"] }, "exec": { "commands": ["git"] }, "secrets": { "names": ["A"] } }),
        json!({ "network": { "origins": ["https://a.com"], "methods": ["PUT"] }, "exec": { "commands": ["git"] }, "secrets": { "names": ["A"] } }),
        json!({ "network": { "origins": ["https://a.com"], "methods": ["GET"], "allowPrivateNet": true }, "exec": { "commands": ["git"] }, "secrets": { "names": ["A"] } }),
        json!({ "network": { "origins": ["https://a.com"], "methods": ["GET"] }, "exec": { "commands": ["git"], "cwdMode": "any" }, "secrets": { "names": ["A"] } }),
        json!({ "network": { "origins": ["https://a.com"], "methods": ["GET"] }, "exec": { "commands": ["git"] }, "secrets": { "names": ["A"], "bindings": { "A": { "origins": ["https://b.com"], "commands": [] } } } }),
        json!({ "network": { "origins": ["https://a.com"], "methods": ["GET"] }, "secrets": { "names": ["A"] } }),
    ];
    for b in bad {
        assert!(check_grant(&req, &all, Some(&b), &p).is_err(), "{b}");
    }
    // A scope for a feature that is not granted.
    assert!(check_grant(&req, &features(&["network"]), Some(&ok), &p).is_err());
    // Execution policy default and rules.
    assert_eq!(
        check_execution_policy(Some(&g), None)
            .unwrap()
            .unwrap()
            .exec,
        "auto"
    );
    let shell = check_grant(
        &req,
        &all,
        Some(&json!({
            "network": { "origins": ["https://a.com"], "methods": ["GET"] },
            "exec": { "commands": ["git"], "allowShell": true },
            "secrets": { "names": ["A"] }
        })),
        &p,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        check_execution_policy(Some(&shell), None)
            .unwrap()
            .unwrap()
            .exec,
        "prompt-each-time"
    );
    assert!(check_execution_policy(None, Some(&json!({ "exec": "auto" }))).is_err());
    assert!(check_execution_policy(Some(&g), Some(&json!({ "exec": "never" }))).is_err());
}

#[test]
#[expect(clippy::many_single_char_names, reason = "short fixture names")]
fn fs_grants_are_canonical_roots_of_the_request() {
    let dir = tempfile::tempdir().unwrap();
    let base = intent_core::canonicalize(dir.path()).unwrap();
    std::fs::create_dir_all(base.join("home/Notes")).unwrap();
    std::fs::create_dir_all(base.join("picked")).unwrap();
    std::fs::create_dir_all(base.join("data/apps")).unwrap();
    std::fs::write(base.join("home/file"), b"x").unwrap();
    let p = PathPolicy::new(&[base.join("data")], Some(base.join("home")));
    let req = parse(
        3,
        &["fsRead"],
        json!({ "fs": { "read": ["~/Notes", "$USER_PICK"] } }),
    )
    .unwrap();
    let f = features(&["fsRead"]);
    let g = |read: Value| check_grant(&req, &f, Some(&json!({ "fs": { "read": read } })), &p);
    let ok = g(json!([base.join("home/Notes"), base.join("picked")]))
        .unwrap()
        .unwrap();
    assert_eq!(ok.fs.unwrap().read.unwrap().len(), 2);
    assert!(
        g(json!([])).is_ok(),
        "a list with $USER_PICK may be granted empty"
    );
    assert!(
        g(json!(["~/Notes"])).is_ok(),
        "a requested entry as written"
    );
    assert!(g(json!(["~/Other"])).is_err(), "not a requested entry");
    assert!(g(json!(["Notes"])).is_err(), "relative");
    let e = g(json!([base.join("data/apps")])).unwrap_err();
    assert!(e.to_string().contains("blocked"), "{e}");
    assert!(
        g(json!([base.clone()])).is_ok(),
        "a root containing a blocked path is valid"
    );
    assert!(g(json!([base.join("missing")])).is_err());
    assert!(
        g(json!([base.join("home/file")])).is_err(),
        "not a directory"
    );
    let nine: Vec<PathBuf> = (0..9)
        .map(|i| {
            let d = base.join(format!("p{i}"));
            std::fs::create_dir_all(&d).unwrap();
            d
        })
        .collect();
    assert!(g(json!(nine)).is_err(), "more than 8 picks");
    // Without $USER_PICK only the literal entries are allowed.
    let lit = parse(3, &["fsRead"], json!({ "fs": { "read": ["~/Notes"] } })).unwrap();
    assert!(check_grant(
        &lit,
        &f,
        Some(&json!({ "fs": { "read": [base.join("picked")] } })),
        &p
    )
    .is_err());
}

#[test]
fn origins_must_be_their_whatwg_serialization() {
    for bad in [
        "https://a.com.",
        "https://[0:0::1]",
        "http://127.1",
        "http://0x7f.0.0.1",
        "https://a_b.com",
        "https://*.a.com.",
    ] {
        assert!(!is_origin_pattern(bad), "{bad}");
    }
    assert!(is_origin_pattern("https://[::1]"));
    assert!(is_origin_pattern("https://*.a.co"));
}

#[test]
fn absolute_path_syntax_is_platform_independent() {
    for ok in ["/usr/bin/git", "C:\\Tools\\x.exe", "d:/bin/y"] {
        assert!(is_command_entry(ok), "{ok}");
        assert!(is_absolute_syntax(ok), "{ok}");
    }
    assert!(parse(
        3,
        &["fsRead"],
        json!({ "fs": { "read": ["C:\\Users\\me\\Notes", "/x"] } })
    )
    .is_ok());
    assert!(
        !is_absolute_syntax(&["C", "relative"].join(":")),
        "a drive-relative form"
    );
    assert!(!is_absolute_syntax("relative/x"));
}

#[test]
fn fs_grants_take_requested_entries_as_written_and_empty_picks() {
    let dir = tempfile::tempdir().unwrap();
    let base = intent_core::canonicalize(dir.path()).unwrap();
    std::fs::create_dir_all(base.join("home/Notes")).unwrap();
    let p = PathPolicy::new(&[], Some(base.join("home")));
    let req = parse(
        3,
        &["fsRead", "fsWrite"],
        json!({ "fs": { "read": ["~/Notes"], "write": ["$USER_PICK"] } }),
    )
    .unwrap();
    let f = features(&["fsRead", "fsWrite"]);
    let g = check_grant(
        &req,
        &f,
        Some(&json!({ "fs": { "read": ["~/Notes"], "write": [] } })),
        &p,
    )
    .unwrap()
    .unwrap();
    let fs = g.fs.unwrap();
    assert_eq!(
        fs.read.unwrap(),
        [base.join("home/Notes").to_string_lossy().into_owned()]
    );
    assert_eq!(
        fs.write.unwrap(),
        Vec::<String>::new(),
        "a $USER_PICK list may be granted empty"
    );
    // A literal list may not be empty.
    assert!(check_grant(
        &req,
        &f,
        Some(&json!({ "fs": { "read": [], "write": [] } })),
        &p
    )
    .is_err());
}

#[test]
fn open_external_without_a_manifest_scope_takes_the_default_either_way() {
    let p = policy();
    let req = parse(2, &["openExternal"], json!({})).unwrap();
    let f = features(&["openExternal"]);
    assert_eq!(check_grant(&req, &f, None, &p).unwrap(), None);
    let g = check_grant(
        &req,
        &f,
        Some(&json!({ "openExternal": { "schemes": ["https"] } })),
        &p,
    )
    .unwrap()
    .unwrap();
    assert_eq!(g.open_external.unwrap().schemes, ["https"]);
    assert!(check_grant(
        &req,
        &f,
        Some(&json!({ "openExternal": { "schemes": ["mailto"] } })),
        &p
    )
    .is_err());
}
