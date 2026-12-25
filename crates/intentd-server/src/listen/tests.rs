use std::collections::HashMap;

use super::*;

fn config(vars: &[(&str, &str)]) -> Result<ListenConfig, String> {
    let vars: HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    ListenConfig::from_env(|name| vars.get(name).cloned(), Path::new("/data"))
}

#[test]
fn unset_listens_on_the_loopback_with_auth() {
    let config = config(&[]).unwrap();
    assert_eq!(
        config,
        ListenConfig {
            socket_path: PathBuf::from("/data/server.sock"),
            bind_addresses: vec![IpAddr::from([127, 0, 0, 1])],
            ws_port: DEFAULT_WS_PORT,
            tls_dir: PathBuf::from("/data"),
            insecure: false,
        }
    );
    assert_eq!(DEFAULT_WS_PORT, 5191, "next to intentd's 5181");
}

#[test]
fn blank_values_are_unset() {
    assert_eq!(
        config(&[
            (SOCKET_ENV, " "),
            (BIND_ENV, ""),
            (WS_PORT_ENV, " "),
            (TLS_DIR_ENV, ""),
            (INSECURE_ENV, "")
        ])
        .unwrap(),
        config(&[]).unwrap()
    );
}

#[test]
fn every_value_can_be_set() {
    let config = config(&[
        (SOCKET_ENV, "/run/o.sock"),
        (BIND_ENV, "10.0.0.5, 127.0.0.1"),
        (WS_PORT_ENV, "0"),
        (TLS_DIR_ENV, "/shared/tls"),
        (INSECURE_ENV, "1"),
    ])
    .unwrap();
    assert_eq!(config.socket_path, PathBuf::from("/run/o.sock"));
    assert_eq!(
        config.bind_addresses,
        [IpAddr::from([10, 0, 0, 5]), IpAddr::from([127, 0, 0, 1])]
    );
    assert_eq!(config.ws_port, 0);
    assert_eq!(config.tls_dir, PathBuf::from("/shared/tls"));
    assert!(config.insecure);
}

#[test]
fn the_loopback_is_always_bound_unless_a_wildcard_covers_it() {
    assert_eq!(
        config(&[(BIND_ENV, "10.0.0.5")]).unwrap().bind_addresses,
        [IpAddr::from([10, 0, 0, 5]), IpAddr::from([127, 0, 0, 1])]
    );
    for wide in ["0.0.0.0", "::"] {
        assert_eq!(
            config(&[(BIND_ENV, wide)]).unwrap().bind_addresses,
            [wide.parse::<IpAddr>().unwrap()]
        );
    }
}

#[test]
fn invalid_values_are_errors_never_defaults() {
    for (name, value) in [
        (BIND_ENV, "not-an-ip"),
        (BIND_ENV, "10.0.0.5,10.0.0.5"),
        (BIND_ENV, "0.0.0.0,10.0.0.5"),
        (WS_PORT_ENV, "70000"),
        (WS_PORT_ENV, "http"),
        (INSECURE_ENV, "yes"),
    ] {
        let error = config(&[(name, value)]).unwrap_err();
        assert!(error.contains(name), "{name}={value}: {error}");
    }
    assert!(!config(&[(INSECURE_ENV, "false")]).unwrap().insecure);
    assert!(!config(&[(INSECURE_ENV, "0")]).unwrap().insecure);
    assert!(config(&[(INSECURE_ENV, "true")]).unwrap().insecure);
}

fn public_hosts(raw: Option<&str>) -> Result<Vec<String>, String> {
    public_hosts_from_env(|name| {
        (name == PUBLIC_HOSTS_ENV)
            .then(|| raw.map(str::to_owned))
            .flatten()
    })
}

#[test]
fn public_hosts_are_a_trimmed_list_of_bare_names_or_addresses() {
    for unset in [None, Some(""), Some(" ")] {
        assert_eq!(public_hosts(unset).unwrap(), Vec::<String>::new());
    }
    assert_eq!(
        public_hosts(Some(" orch.example.com, 203.0.113.7,[2001:db8::1] ,")).unwrap(),
        ["orch.example.com", "203.0.113.7", "2001:db8::1"]
    );
    for invalid in [
        "https://orch.example.com",
        "orch.example.com:5191",
        "orch.example.com/ws",
        "[not-v6]",
    ] {
        let error = public_hosts(Some(invalid)).unwrap_err();
        assert!(error.contains(PUBLIC_HOSTS_ENV), "{invalid}: {error}");
    }
}

#[test]
fn multi_tenant_config_parses_router_domain_port_and_default_tenant() {
    let vars: HashMap<String, String> = [
        (PUBLIC_DOMAIN_ENV, "Intent.Example.COM."),
        (PUBLIC_PORT_ENV, "8443"),
        (DEFAULT_TENANT_ENV, "acme"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    let cfg =
        MultiTenantListenConfig::from_env(|name| vars.get(name).cloned(), Path::new("/data"), None)
            .unwrap();
    assert_eq!(cfg.router.domain.as_deref(), Some("intent.example.com"));
    assert_eq!(cfg.router.port, Some(8443));
    assert_eq!(cfg.router.default_tenant.as_deref(), Some("acme"));
    assert_eq!(
        cfg.router.hosts_for_tenant("alpha"),
        vec!["alpha.intent.example.com".to_owned()]
    );
    assert!(cfg.internal.is_none());
}

#[test]
fn multi_tenant_config_rejects_partial_internal_mtls() {
    let vars: HashMap<String, String> = [(INTERNAL_PORT_ENV, "5192")]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
    let err =
        MultiTenantListenConfig::from_env(|name| vars.get(name).cloned(), Path::new("/data"), None)
            .unwrap_err();
    assert!(err.contains(INTERNAL_CERT_ENV), "{err}");
}

#[test]
fn multi_tenant_config_parses_opt_in_health_listen() {
    // Unset or blank leaves the dedicated health listener disabled.
    let empty: HashMap<String, String> = HashMap::new();
    let cfg = MultiTenantListenConfig::from_env(
        |name| empty.get(name).cloned(),
        Path::new("/data"),
        None,
    )
    .unwrap();
    assert_eq!(cfg.health_listen, None);

    let blank: HashMap<String, String> = [(HEALTH_LISTEN_ENV.to_owned(), "   ".to_owned())]
        .into_iter()
        .collect();
    let cfg = MultiTenantListenConfig::from_env(
        |name| blank.get(name).cloned(),
        Path::new("/data"),
        None,
    )
    .unwrap();
    assert_eq!(cfg.health_listen, None);

    // Valid IPv4 and IPv6 socket addresses parse cleanly.
    for raw in ["0.0.0.0:8081", "127.0.0.1:0", "[::1]:8081"] {
        let vars: HashMap<String, String> = [(HEALTH_LISTEN_ENV.to_owned(), raw.to_owned())]
            .into_iter()
            .collect();
        let cfg = MultiTenantListenConfig::from_env(
            |name| vars.get(name).cloned(),
            Path::new("/data"),
            None,
        )
        .unwrap();
        assert_eq!(cfg.health_listen, Some(raw.parse().unwrap()));
    }

    // Invalid address fails with a clear error naming the env var.
    let bad: HashMap<String, String> = [(HEALTH_LISTEN_ENV.to_owned(), "not-a-socket".to_owned())]
        .into_iter()
        .collect();
    let err =
        MultiTenantListenConfig::from_env(|name| bad.get(name).cloned(), Path::new("/data"), None)
            .unwrap_err();
    assert!(err.contains(HEALTH_LISTEN_ENV), "{err}");
}
