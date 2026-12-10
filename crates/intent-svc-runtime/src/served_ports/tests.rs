use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use super::{bridge_enabled, port_owned, procargs2_environ, served_ports, Listener};

fn v4(addr: Ipv4Addr, port: u16, key: u64) -> Listener {
    Listener {
        addr: IpAddr::V4(addr),
        port,
        key,
        dual_stack: None,
    }
}

fn v6(addr: Ipv6Addr, port: u16, key: u64, dual_stack: Option<bool>) -> Listener {
    Listener {
        addr: IpAddr::V6(addr),
        port,
        key,
        dual_stack,
    }
}

fn keys(keys: &[u64]) -> HashSet<u64> {
    keys.iter().copied().collect()
}

#[test]
fn ipv4_loopback_and_any_listeners_in_the_tree_count() {
    let listeners = [
        v4(Ipv4Addr::LOCALHOST, 3000, 1),
        v4(Ipv4Addr::UNSPECIFIED, 5173, 2),
        v4(Ipv4Addr::new(192, 168, 1, 2), 8080, 3),
    ];
    assert_eq!(
        served_ports(&listeners, &keys(&[1, 2, 3]), &HashSet::new()),
        vec![3000, 5173],
        "a listener on another address cannot accept 127.0.0.1"
    );
}

#[test]
fn another_processs_ipv4_listener_excludes_the_port() {
    let listeners = [
        v4(Ipv4Addr::UNSPECIFIED, 3000, 1),
        v4(Ipv4Addr::LOCALHOST, 3000, 9),
    ];
    assert!(served_ports(&listeners, &keys(&[1]), &HashSet::new()).is_empty());
    assert!(port_owned(&listeners, &keys(&[1, 9]), 3000));
}

#[test]
fn ipv4_mapped_listener_of_another_process_excludes_the_port() {
    let mapped = Ipv4Addr::LOCALHOST.to_ipv6_mapped();
    let listeners = [
        v4(Ipv4Addr::UNSPECIFIED, 3000, 1),
        v6(mapped, 3000, 9, Some(false)),
    ];
    assert!(!port_owned(&listeners, &keys(&[1]), 3000));
}

#[test]
fn dual_stack_any_counts_only_when_verified_and_no_ipv4_listener_exists() {
    let dual = [v6(Ipv6Addr::UNSPECIFIED, 3000, 1, Some(true))];
    assert_eq!(
        served_ports(&dual, &keys(&[1]), &HashSet::new()),
        vec![3000]
    );
    let v6_only = [v6(Ipv6Addr::UNSPECIFIED, 3000, 1, Some(false))];
    assert!(served_ports(&v6_only, &keys(&[1]), &HashSet::new()).is_empty());
    let unknown = [v6(Ipv6Addr::UNSPECIFIED, 3000, 1, None)];
    assert!(served_ports(&unknown, &keys(&[1]), &HashSet::new()).is_empty());
    let loopback_v6 = [v6(Ipv6Addr::LOCALHOST, 3000, 1, Some(true))];
    assert!(served_ports(&loopback_v6, &keys(&[1]), &HashSet::new()).is_empty());
    let shadowed = [
        v6(Ipv6Addr::UNSPECIFIED, 3000, 1, Some(true)),
        v4(Ipv4Addr::LOCALHOST, 3000, 9),
    ];
    assert!(
        served_ports(&shadowed, &keys(&[1]), &HashSet::new()).is_empty(),
        "an IPv4 listener of another process accepts 127.0.0.1 first"
    );
}

#[test]
fn daemon_ports_are_never_served_and_output_is_sorted_and_unique() {
    let listeners = [
        v4(Ipv4Addr::LOCALHOST, 9000, 1),
        v4(Ipv4Addr::LOCALHOST, 4000, 2),
        v4(Ipv4Addr::UNSPECIFIED, 3000, 3),
        v4(Ipv4Addr::LOCALHOST, 3000, 4),
    ];
    assert_eq!(
        served_ports(
            &listeners,
            &keys(&[1, 2, 3, 4]),
            &[9000].into_iter().collect()
        ),
        vec![3000, 4000]
    );
}

#[test]
fn daemon_bridge_env_parser_treats_empty_and_zero_as_off() {
    assert!(!bridge_enabled(b""));
    assert!(!bridge_enabled(b"PATH=/bin\0HOME=/h\0"));
    assert!(!bridge_enabled(b"INTENT_DEV_DAEMON_BRIDGE=\0"));
    assert!(!bridge_enabled(b"INTENT_DEV_DAEMON_BRIDGE=0\0PATH=/bin"));
    assert!(!bridge_enabled(b"XINTENT_DEV_DAEMON_BRIDGE=1\0"));
    assert!(!bridge_enabled(b"INTENT_DEV_DAEMON_BRIDGE_X=1\0"));
    assert!(bridge_enabled(b"INTENT_DEV_DAEMON_BRIDGE=1"));
    assert!(bridge_enabled(b"PATH=/bin\0INTENT_DEV_DAEMON_BRIDGE=1\0"));
    assert!(bridge_enabled(b"INTENT_DEV_DAEMON_BRIDGE=true\0"));
    assert!(bridge_enabled(b"INTENT_DEV_DAEMON_BRIDGE=00\0"));
    assert!(
        bridge_enabled(b"INTENT_DEV_DAEMON_BRIDGE=0\0INTENT_DEV_DAEMON_BRIDGE=1\0"),
        "any enabling entry wins"
    );
}

#[test]
fn procargs2_environ_skips_argc_path_padding_and_arguments() {
    let mut buf = 2i32.to_ne_bytes().to_vec();
    buf.extend_from_slice(
        b"/usr/bin/node\0\0\0\0node\0server.js\0A=1\0INTENT_DEV_DAEMON_BRIDGE=1\0\0",
    );
    let env = procargs2_environ(&buf).unwrap();
    assert!(env.starts_with(b"A=1\0"));
    assert!(bridge_enabled(env));
    assert!(procargs2_environ(&[1, 0]).is_none());
    let mut short = 3i32.to_ne_bytes().to_vec();
    short.extend_from_slice(b"/bin/sh\0sh\0");
    assert!(
        procargs2_environ(&short).is_none(),
        "fewer arguments than argc"
    );
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashSet;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, TcpListener};

    use super::super::linux::{
        descendants, environ, ipv6_listeners, listeners, parent_of, parse_batch, parse_proc_net,
        process_sockets,
    };
    use super::super::Environ;
    use super::super::Snapshot;

    #[test]
    fn parses_proc_net_tcp_listen_rows_only() {
        let text = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n\
   0: 0100007F:0BB8 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 4242 1 0 100 0 0 10 0\n\
   1: 00000000:1435 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 4343 1 0 100 0 0 10 0\n\
   2: 0100007F:0BB8 0100007F:D431 01 00000000:00000000 00:00000000 00000000  1000        0 4444 1 0 20 4 30 10 -1\n";
        let rows = parse_proc_net(text, false);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].addr, IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert_eq!((rows[0].port, rows[0].key), (3000, 4242));
        assert_eq!(rows[1].addr, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        assert_eq!((rows[1].port, rows[1].key), (5173, 4343));
    }

    #[test]
    fn parses_proc_net_tcp6_any_address() {
        let text = "header\n   0: 00000000000000000000000000000000:0BB8 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 77 1 0 100 0 0 10 0\n";
        let rows = parse_proc_net(text, true);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].addr, IpAddr::V6(Ipv6Addr::UNSPECIFIED));
        assert_eq!(rows[0].dual_stack, None);
    }

    #[test]
    fn stat_parent_survives_parenthesised_comm() {
        assert_eq!(parent_of("123 (a) b (c)) S 77 123 123 0"), Some(77));
    }

    #[test]
    fn sock_diag_batch_reports_v6only_mode_and_done() {
        let mut msg = vec![0u8; 72];
        msg[0] = 10;
        msg[1] = 10;
        msg[4..6].copy_from_slice(&3000u16.to_be_bytes());
        msg[68..72].copy_from_slice(&55u32.to_ne_bytes());
        msg.extend_from_slice(&5u16.to_ne_bytes());
        msg.extend_from_slice(&11u16.to_ne_bytes());
        msg.extend_from_slice(&[0, 0, 0, 0]);
        let mut batch = Vec::new();
        let len = u32::try_from(16 + msg.len()).unwrap();
        batch.extend_from_slice(&len.to_ne_bytes());
        batch.extend_from_slice(&20u16.to_ne_bytes());
        batch.extend_from_slice(&[0; 10]);
        batch.extend_from_slice(&msg);
        batch.extend_from_slice(&16u32.to_ne_bytes());
        batch.extend_from_slice(&3u16.to_ne_bytes());
        batch.extend_from_slice(&[0; 10]);
        let mut out = Vec::new();
        assert!(parse_batch(&batch, &mut out).unwrap());
        assert_eq!(out.len(), 1);
        assert_eq!((out[0].port, out[0].key), (3000, 55));
        assert_eq!(out[0].dual_stack, Some(true));
    }

    #[test]
    fn live_ipv4_listener_is_found_and_owned_by_this_process() {
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = socket.local_addr().unwrap().port();
        let table = listeners().unwrap();
        let row = table
            .iter()
            .find(|l| l.port == port && l.addr == IpAddr::V4(Ipv4Addr::LOCALHOST))
            .expect("listener in /proc/net/tcp");
        assert!(process_sockets(std::process::id()).contains(&row.key));
        let snapshot = Snapshot::take().unwrap();
        assert!(
            !snapshot.served_by(std::process::id()).contains(&port),
            "the daemon's own ports are excluded"
        );
    }

    #[test]
    fn live_dual_stack_listener_reports_its_mode() {
        let Ok(socket) = TcpListener::bind((Ipv6Addr::UNSPECIFIED, 0)) else {
            return;
        };
        let port = socket.local_addr().unwrap().port();
        let Ok(table) = ipv6_listeners() else {
            return;
        };
        let row = table
            .iter()
            .find(|l| l.port == port)
            .expect("listener in the sock_diag dump");
        let bindv6only =
            std::fs::read_to_string("/proc/sys/net/ipv6/bindv6only").is_ok_and(|s| s.trim() == "1");
        assert_eq!(row.dual_stack, Some(!bindv6only));
    }

    #[test]
    fn descendants_include_the_root() {
        let me = std::process::id();
        let tree: HashSet<u32> = descendants(me).into_iter().collect();
        assert!(tree.contains(&me));
    }

    #[test]
    fn environ_reads_this_process_and_reports_an_exited_one_gone() {
        assert!(matches!(environ(std::process::id()), Environ::Read(block) if !block.is_empty()));
        assert!(matches!(environ(u32::MAX - 7), Environ::Gone));
    }
}
