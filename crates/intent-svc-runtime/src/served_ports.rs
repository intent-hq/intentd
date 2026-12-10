//! `servedPorts` (`guestServicePreview: 1`): which TCP ports a running service
//! script's process tree serves on IPv4 loopback, read from the host's real
//! listening sockets (never from output text).
//!
//! The guest preview tunnel connects to `127.0.0.1:<port>`, so a port counts
//! only when the socket that accepts that connection belongs to the tree
//! ([`served_ports`]):
//!
//! - If any IPv4 listener on `127.0.0.1` or `0.0.0.0` exists for the port
//!   (IPv4-mapped IPv6 binds included), every such listener must belong to
//!   the tree.
//! - With none, a `::` listener in the tree counts only when the socket is
//!   verified dual-stack (`IPV6_V6ONLY` off), and every dual-stack `::`
//!   listener on the port belongs to the tree. An IPv6-only socket, or one
//!   whose mode cannot be read, does not count.
//! - The daemon's own listener ports are never included.
//! - A tree with any process whose environment turns on the dev daemon
//!   bridge ([`DAEMON_BRIDGE_ENV`] set to anything but empty or `0`) shares
//!   no ports: such a server proxies to the daemon socket with full
//!   authority. A tree process whose environment cannot be read (other than
//!   one that has already exited) also shares nothing.
//!
//! Linux reads `/proc/net/tcp` for IPv4, `sock_diag` netlink for IPv6 (the
//! only source of `IPV6_V6ONLY`), and `/proc/<pid>/fd` for socket ownership.
//! macOS reads every visible process's sockets through libproc; listeners of
//! processes the daemon may not inspect are not seen. Other platforms report
//! no ports, so guest previews are refused there.

use std::collections::{BTreeSet, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Set by the dev app and stack sandboxes on a Vite server that proxies to
/// the daemon's socket with full authority; a tree carrying it is never
/// guest-shareable.
pub(crate) const DAEMON_BRIDGE_ENV: &str = "INTENT_DEV_DAEMON_BRIDGE";

/// Whether a NUL-separated environment block turns the daemon bridge on:
/// any `INTENT_DEV_DAEMON_BRIDGE=` entry whose value is neither empty nor
/// `0`.
pub(crate) fn bridge_enabled(environ: &[u8]) -> bool {
    let mut prefix = DAEMON_BRIDGE_ENV.as_bytes().to_vec();
    prefix.push(b'=');
    environ
        .split(|&b| b == 0)
        .filter_map(|entry| entry.strip_prefix(prefix.as_slice()))
        .any(|value| !value.is_empty() && value != b"0")
}

/// One tree process's environment, as far as it could be read.
#[cfg_attr(
    not(any(target_os = "linux", target_os = "macos")),
    expect(dead_code, reason = "no environment reader on this platform")
)]
enum Environ {
    Read(Vec<u8>),
    /// The process exited before it could be read: it serves nothing.
    Gone,
    Unreadable,
}

/// Whether one tree process keeps the whole tree from being shared.
#[cfg_attr(
    not(any(target_os = "linux", target_os = "macos")),
    expect(dead_code, reason = "no environment reader on this platform")
)]
fn blocks_sharing(environ: Environ) -> bool {
    match environ {
        Environ::Read(block) => bridge_enabled(&block),
        Environ::Gone => false,
        Environ::Unreadable => true,
    }
}

/// The environment block of a `KERN_PROCARGS2` buffer: after `argc`, the
/// exec path, its NUL padding and `argc` arguments. `None` when malformed.
#[cfg(any(target_os = "macos", test))]
pub(crate) fn procargs2_environ(buf: &[u8]) -> Option<&[u8]> {
    let argc = usize::try_from(i32::from_ne_bytes(buf.get(..4)?.try_into().ok()?)).ok()?;
    let mut rest = &buf[4..];
    let path_end = rest.iter().position(|&b| b == 0)?;
    rest = &rest[path_end..];
    let args_start = rest.iter().position(|&b| b != 0)?;
    rest = &rest[args_start..];
    for _ in 0..argc {
        let end = rest.iter().position(|&b| b == 0)?;
        rest = &rest[end + 1..];
    }
    Some(rest)
}

/// Opaque per-socket identity, shared by the system-wide listener table and
/// the per-process socket sets (an inode on Linux, a kernel socket handle on
/// macOS).
pub(crate) type SocketKey = u64;

/// One listening TCP socket on the host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Listener {
    pub addr: IpAddr,
    pub port: u16,
    pub key: SocketKey,
    /// For a `::` socket: `Some(true)` when verified dual-stack, `Some(false)`
    /// when `IPV6_V6ONLY` is on, `None` when the mode could not be read.
    pub dual_stack: Option<bool>,
}

/// Whether a listener accepts connections to `127.0.0.1` on its port by an
/// IPv4 bind (`127.0.0.1`, `0.0.0.0`, or their IPv4-mapped IPv6 forms).
fn accepts_ipv4_loopback(addr: IpAddr) -> bool {
    let v4 = match addr {
        IpAddr::V4(v4) => v4,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => v4,
            None => return false,
        },
    };
    v4 == Ipv4Addr::LOCALHOST || v4 == Ipv4Addr::UNSPECIFIED
}

fn is_dual_stack_any(listener: &Listener) -> bool {
    listener.addr == IpAddr::V6(Ipv6Addr::UNSPECIFIED) && listener.dual_stack == Some(true)
}

/// The ports `tree` serves under the ownership rule (see the module docs),
/// ascending without duplicates. `excluded` are the daemon's own ports.
pub(crate) fn served_ports(
    listeners: &[Listener],
    tree: &HashSet<SocketKey>,
    excluded: &HashSet<u16>,
) -> Vec<u16> {
    let candidates: BTreeSet<u16> = listeners
        .iter()
        .filter(|l| tree.contains(&l.key))
        .map(|l| l.port)
        .filter(|port| !excluded.contains(port))
        .collect();
    candidates
        .into_iter()
        .filter(|&port| port_owned(listeners, tree, port))
        .collect()
}

/// Whether the socket that accepts `127.0.0.1:<port>` belongs to `tree`.
pub(crate) fn port_owned(listeners: &[Listener], tree: &HashSet<SocketKey>, port: u16) -> bool {
    let on_port = || listeners.iter().filter(move |l| l.port == port);
    let mut ipv4 = on_port()
        .filter(|l| accepts_ipv4_loopback(l.addr))
        .peekable();
    if ipv4.peek().is_some() {
        return ipv4.all(|l| tree.contains(&l.key));
    }
    let mut dual = on_port().filter(|l| is_dual_stack_any(l)).peekable();
    dual.peek().is_some() && dual.all(|l| tree.contains(&l.key))
}

/// A consistent read of the host's listening sockets, for evaluating one or
/// more process trees against the same table.
pub(crate) struct Snapshot {
    listeners: Vec<Listener>,
    excluded: HashSet<u16>,
    #[cfg(target_os = "macos")]
    processes: macos::Processes,
}

impl Snapshot {
    /// Read the listener table and the daemon's own ports. `None` when the
    /// platform is unsupported or the table cannot be read.
    pub(crate) fn take() -> Option<Self> {
        #[cfg(target_os = "linux")]
        {
            let listeners = linux::listeners().ok()?;
            let own = linux::process_sockets(std::process::id());
            let excluded = listeners
                .iter()
                .filter(|l| own.contains(&l.key))
                .map(|l| l.port)
                .collect();
            Some(Self {
                listeners,
                excluded,
            })
        }
        #[cfg(target_os = "macos")]
        {
            let processes = macos::Processes::read()?;
            let listeners = processes.listeners();
            let own = processes.sockets_of(std::process::id());
            let excluded = listeners
                .iter()
                .filter(|l| own.contains(&l.key))
                .map(|l| l.port)
                .collect();
            Some(Self {
                listeners,
                excluded,
                processes,
            })
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            None
        }
    }

    /// The sockets held by `root` and its descendants, or `None` when the
    /// tree may not be shared with guests: a process in it turns the daemon
    /// bridge on, or its environment cannot be read.
    #[cfg_attr(
        not(target_os = "macos"),
        expect(
            clippy::unused_self,
            reason = "only the macOS reader keeps a process table"
        )
    )]
    fn shareable_tree(&self, root: u32) -> Option<HashSet<SocketKey>> {
        #[cfg(target_os = "linux")]
        {
            let pids = linux::descendants(root);
            if pids.iter().any(|&pid| blocks_sharing(linux::environ(pid))) {
                return None;
            }
            Some(pids.into_iter().flat_map(linux::process_sockets).collect())
        }
        #[cfg(target_os = "macos")]
        {
            let pids = self.processes.tree_pids(root);
            if pids.iter().any(|&pid| blocks_sharing(macos::environ(pid))) {
                return None;
            }
            Some(
                pids.into_iter()
                    .flat_map(|pid| self.processes.sockets_of(pid))
                    .collect(),
            )
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = root;
            None
        }
    }

    /// The ports `root`'s process tree serves (none for a tree that may not
    /// be shared).
    pub(crate) fn served_by(&self, root: u32) -> Vec<u16> {
        self.shareable_tree(root)
            .map(|tree| served_ports(&self.listeners, &tree, &self.excluded))
            .unwrap_or_default()
    }

    /// Whether `root`'s process tree serves `port` (one fresh evaluation,
    /// under the same rule as [`Self::served_by`]).
    pub(crate) fn serves(&self, root: u32, port: u16) -> bool {
        !self.excluded.contains(&port)
            && self
                .shareable_tree(root)
                .is_some_and(|tree| port_owned(&self.listeners, &tree, port))
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::{HashMap, HashSet};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    use super::{Listener, SocketKey};

    /// `TCP_LISTEN` in `/proc/net/tcp`'s `st` column and the kernel's
    /// `sock_diag` state numbering.
    const TCP_LISTEN: u32 = 10;

    /// Every listening TCP socket in the daemon's network namespace: IPv4
    /// from `/proc/net/tcp`, IPv6 from `sock_diag` (which carries
    /// `IPV6_V6ONLY`), falling back to `/proc/net/tcp6` without the mode.
    pub(super) fn listeners() -> std::io::Result<Vec<Listener>> {
        let mut out = parse_proc_net(&std::fs::read_to_string("/proc/net/tcp")?, false);
        match diag::ipv6_listeners() {
            Ok(v6) => out.extend(v6),
            Err(error) => {
                tracing::debug!(%error, "sock_diag IPv6 dump failed; dual-stack listeners are not counted");
                if let Ok(text) = std::fs::read_to_string("/proc/net/tcp6") {
                    out.extend(parse_proc_net(&text, true));
                }
            }
        }
        Ok(out)
    }

    /// Parse the listening rows of `/proc/net/tcp` (`v6 = false`) or
    /// `/proc/net/tcp6` (`v6 = true`; dual-stack mode unknown).
    pub(super) fn parse_proc_net(text: &str, v6: bool) -> Vec<Listener> {
        text.lines()
            .skip(1)
            .filter_map(|line| {
                let cols: Vec<&str> = line.split_whitespace().collect();
                let (local, state, inode) = (cols.get(1)?, cols.get(3)?, cols.get(9)?);
                if u32::from_str_radix(state, 16).ok()? != TCP_LISTEN {
                    return None;
                }
                let (addr_hex, port_hex) = local.split_once(':')?;
                let port = u16::from_str_radix(port_hex, 16).ok()?;
                let addr = if v6 {
                    IpAddr::V6(parse_v6(addr_hex)?)
                } else {
                    IpAddr::V4(parse_v4(addr_hex)?)
                };
                Some(Listener {
                    addr,
                    port,
                    key: inode.parse().ok()?,
                    dual_stack: None,
                })
            })
            .collect()
    }

    /// `/proc/net/tcp` prints the address as one host-order `u32` in hex.
    fn parse_v4(hex: &str) -> Option<Ipv4Addr> {
        let raw = u32::from_str_radix(hex, 16).ok()?;
        Some(Ipv4Addr::from(raw.to_ne_bytes()))
    }

    /// `/proc/net/tcp6` prints four host-order `u32` words in hex.
    fn parse_v6(hex: &str) -> Option<Ipv6Addr> {
        if hex.len() != 32 {
            return None;
        }
        let mut bytes = [0u8; 16];
        for word in 0..4 {
            let raw = u32::from_str_radix(&hex[word * 8..word * 8 + 8], 16).ok()?;
            bytes[word * 4..word * 4 + 4].copy_from_slice(&raw.to_ne_bytes());
        }
        Some(Ipv6Addr::from(bytes))
    }

    /// The socket inodes `pid` holds open (`/proc/<pid>/fd/* -> socket:[N]`).
    /// An unreadable process contributes nothing.
    pub(super) fn process_sockets(pid: u32) -> HashSet<SocketKey> {
        let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
            return HashSet::new();
        };
        entries
            .filter_map(Result::ok)
            .filter_map(|entry| std::fs::read_link(entry.path()).ok())
            .filter_map(|target| {
                let target = target.to_str()?;
                target
                    .strip_prefix("socket:[")?
                    .strip_suffix(']')?
                    .parse()
                    .ok()
            })
            .collect()
    }

    /// `/proc/<pid>/environ`; a process whose `/proc` entry is gone has
    /// exited.
    pub(super) fn environ(pid: u32) -> super::Environ {
        match std::fs::read(format!("/proc/{pid}/environ")) {
            Ok(block) => super::Environ::Read(block),
            Err(_) if !std::path::Path::new(&format!("/proc/{pid}")).exists() => {
                super::Environ::Gone
            }
            Err(_) => super::Environ::Unreadable,
        }
    }

    /// `root` and every live descendant. Uses `/proc/<pid>/task/*/children`
    /// when the kernel provides it, else one scan of every `/proc/*/stat`.
    pub(super) fn descendants(root: u32) -> Vec<u32> {
        let children_file = format!("/proc/{root}/task/{root}/children");
        if std::path::Path::new(&children_file).exists() {
            let mut out = vec![root];
            let mut next = 0;
            while next < out.len() {
                let pid = out[next];
                next += 1;
                let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
                    continue;
                };
                for task in tasks.filter_map(Result::ok) {
                    let Ok(text) = std::fs::read_to_string(task.path().join("children")) else {
                        continue;
                    };
                    for child in text.split_whitespace().filter_map(|c| c.parse().ok()) {
                        if !out.contains(&child) {
                            out.push(child);
                        }
                    }
                }
            }
            return out;
        }
        let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
        if let Ok(entries) = std::fs::read_dir("/proc") {
            for entry in entries.filter_map(Result::ok) {
                let Some(pid) = entry.file_name().to_str().and_then(|s| s.parse().ok()) else {
                    continue;
                };
                let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
                    continue;
                };
                if let Some(ppid) = parent_of(&stat) {
                    children.entry(ppid).or_default().push(pid);
                }
            }
        }
        let mut out = vec![root];
        let mut next = 0;
        while next < out.len() {
            if let Some(kids) = children.get(&out[next]) {
                for &kid in kids {
                    if !out.contains(&kid) {
                        out.push(kid);
                    }
                }
            }
            next += 1;
        }
        out
    }

    /// The ppid field of `/proc/<pid>/stat` (after the parenthesised comm,
    /// which may itself contain spaces and parentheses).
    pub(super) fn parent_of(stat: &str) -> Option<u32> {
        let rest = &stat[stat.rfind(')')? + 1..];
        rest.split_whitespace().nth(1)?.parse().ok()
    }

    /// `sock_diag` (`NETLINK_SOCK_DIAG`) dump of IPv6 TCP listeners with
    /// their `INET_DIAG_SKV6ONLY` attribute.
    mod diag {
        use std::net::{IpAddr, Ipv6Addr};
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

        use super::super::Listener;
        use super::TCP_LISTEN;

        const SOCK_DIAG_BY_FAMILY: u16 = 20;
        const NLMSG_ERROR: u16 = 2;
        const NLMSG_DONE: u16 = 3;
        const NLM_F_REQUEST: u16 = 0x1;
        const NLM_F_DUMP: u16 = 0x300;
        const INET_DIAG_SKV6ONLY: u16 = 11;
        const NLMSG_HDR_LEN: usize = 16;
        /// `struct inet_diag_req_v2`: family, protocol, ext, pad, states and
        /// the 48-byte `inet_diag_sockid`.
        const REQ_LEN: usize = 56;
        /// `struct inet_diag_msg`: four `u8`s, the sockid, then expires,
        /// rqueue, wqueue, uid and inode.
        const MSG_LEN: usize = 72;

        fn align4(n: usize) -> usize {
            (n + 3) & !3
        }

        pub(in super::super) fn ipv6_listeners() -> std::io::Result<Vec<Listener>> {
            // SAFETY: plain socket(2); the result is checked before use and
            // owned by `OwnedFd`, which closes it.
            let raw = unsafe {
                libc::socket(
                    libc::AF_NETLINK,
                    libc::SOCK_DGRAM | libc::SOCK_CLOEXEC,
                    libc::NETLINK_SOCK_DIAG,
                )
            };
            if raw < 0 {
                return Err(std::io::Error::last_os_error());
            }
            // SAFETY: `raw` is a fresh, valid descriptor owned by nobody else.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            let timeout = libc::timeval {
                tv_sec: 2,
                tv_usec: 0,
            };
            // SAFETY: `timeout` outlives the call and the length matches it.
            unsafe {
                libc::setsockopt(
                    fd.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_RCVTIMEO,
                    std::ptr::from_ref(&timeout).cast(),
                    u32::try_from(std::mem::size_of::<libc::timeval>()).unwrap_or(0),
                );
            }
            let mut request = [0u8; NLMSG_HDR_LEN + REQ_LEN];
            let total = u32::try_from(request.len()).expect("fixed request length");
            request[0..4].copy_from_slice(&total.to_ne_bytes());
            request[4..6].copy_from_slice(&SOCK_DIAG_BY_FAMILY.to_ne_bytes());
            request[6..8].copy_from_slice(&(NLM_F_REQUEST | NLM_F_DUMP).to_ne_bytes());
            request[8..12].copy_from_slice(&1u32.to_ne_bytes());
            let body = NLMSG_HDR_LEN;
            request[body] = u8::try_from(libc::AF_INET6).expect("AF_INET6 fits u8");
            request[body + 1] = u8::try_from(libc::IPPROTO_TCP).expect("IPPROTO_TCP fits u8");
            request[body + 4..body + 8].copy_from_slice(&(1u32 << TCP_LISTEN).to_ne_bytes());
            // SAFETY: `request` is a valid buffer of the given length; a
            // netlink socket with no address sends to the kernel.
            let sent =
                unsafe { libc::send(fd.as_raw_fd(), request.as_ptr().cast(), request.len(), 0) };
            if sent < 0 {
                return Err(std::io::Error::last_os_error());
            }
            let mut out = Vec::new();
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                // SAFETY: `buf` is a valid writable buffer of its length.
                let n =
                    unsafe { libc::recv(fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len(), 0) };
                let Ok(n) = usize::try_from(n) else {
                    return Err(std::io::Error::last_os_error());
                };
                if n == 0 {
                    return Ok(out);
                }
                if parse_batch(&buf[..n], &mut out)? {
                    return Ok(out);
                }
            }
        }

        /// Parse one `recv` batch into `out`; `Ok(true)` at `NLMSG_DONE`.
        pub(in super::super) fn parse_batch(
            mut data: &[u8],
            out: &mut Vec<Listener>,
        ) -> std::io::Result<bool> {
            let bad =
                || std::io::Error::new(std::io::ErrorKind::InvalidData, "short sock_diag message");
            while data.len() >= NLMSG_HDR_LEN {
                let len = u32::from_ne_bytes(data[0..4].try_into().expect("4 bytes")) as usize;
                let kind = u16::from_ne_bytes(data[4..6].try_into().expect("2 bytes"));
                if len < NLMSG_HDR_LEN || len > data.len() {
                    return Err(bad());
                }
                match kind {
                    NLMSG_DONE => return Ok(true),
                    NLMSG_ERROR => {
                        let code = data
                            .get(NLMSG_HDR_LEN..NLMSG_HDR_LEN + 4)
                            .map_or(0, |b| i32::from_ne_bytes(b.try_into().expect("4 bytes")));
                        return Err(std::io::Error::from_raw_os_error(-code));
                    }
                    SOCK_DIAG_BY_FAMILY => {
                        if let Some(listener) = parse_msg(&data[NLMSG_HDR_LEN..len]) {
                            out.push(listener);
                        }
                    }
                    _ => {}
                }
                data = &data[align4(len).min(data.len())..];
            }
            Ok(false)
        }

        fn parse_msg(msg: &[u8]) -> Option<Listener> {
            if msg.len() < MSG_LEN || u32::from(msg[1]) != TCP_LISTEN {
                return None;
            }
            // `inet_diag_sockid` starts at byte 4: sport, dport (network
            // order), then the 16-byte source address.
            let port = u16::from_be_bytes([msg[4], msg[5]]);
            let addr: [u8; 16] = msg[8..24].try_into().ok()?;
            let inode = u32::from_ne_bytes(msg[68..72].try_into().ok()?);
            let mut dual_stack = None;
            let mut attrs = &msg[MSG_LEN..];
            while attrs.len() >= 4 {
                let len = usize::from(u16::from_ne_bytes([attrs[0], attrs[1]]));
                let kind = u16::from_ne_bytes([attrs[2], attrs[3]]);
                if len < 4 || len > attrs.len() {
                    break;
                }
                if kind == INET_DIAG_SKV6ONLY && len >= 5 {
                    dual_stack = Some(attrs[4] == 0);
                }
                attrs = &attrs[align4(len).min(attrs.len())..];
            }
            Some(Listener {
                addr: IpAddr::V6(Ipv6Addr::from(addr)),
                port,
                key: u64::from(inode),
                dual_stack,
            })
        }
    }

    #[cfg(test)]
    pub(super) use diag::{ipv6_listeners, parse_batch};
}

#[cfg(target_os = "macos")]
mod macos {
    //! libproc reads. `socket_fdinfo` is not in the `libc` crate, so the
    //! offsets below follow `<sys/proc_info.h>` (stable since macOS 10.5).

    use std::collections::{HashMap, HashSet};
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    use super::{Listener, SocketKey};

    const PROC_PIDFDSOCKETINFO: libc::c_int = 3;
    const SOCKINFO_TCP: i32 = 2;
    const TSI_S_LISTEN: i32 = 1;
    const INI_IPV4: u8 = 0x1;
    const INI_IPV6: u8 = 0x2;
    /// `sizeof(struct socket_fdinfo)`.
    const SOCKET_FDINFO_LEN: usize = 792;
    // Offsets inside `struct socket_fdinfo` (`pfi` is 24 bytes, then `psi`).
    const OFF_SOI_SO: usize = 24 + 136;
    const OFF_SOI_FAMILY: usize = 24 + 160;
    const OFF_SOI_KIND: usize = 24 + 232;
    const OFF_PROTO: usize = 24 + 240;
    const OFF_LPORT: usize = OFF_PROTO + 4;
    const OFF_VFLAG: usize = OFF_PROTO + 24;
    const OFF_LADDR: usize = OFF_PROTO + 48;
    const OFF_TCP_STATE: usize = OFF_PROTO + 80;

    #[derive(Clone)]
    struct Socket {
        key: SocketKey,
        listener: Option<Listener>,
    }

    /// Every visible process: its parent and its TCP sockets.
    pub(super) struct Processes {
        parents: HashMap<u32, u32>,
        sockets: HashMap<u32, Vec<Socket>>,
    }

    fn read_i32(buf: &[u8], off: usize) -> i32 {
        i32::from_ne_bytes(buf[off..off + 4].try_into().expect("4 bytes"))
    }

    impl Processes {
        pub(super) fn read() -> Option<Self> {
            let pids = all_pids()?;
            let mut parents = HashMap::new();
            let mut sockets = HashMap::new();
            for pid in pids {
                if let Some(ppid) = parent_of(pid) {
                    parents.insert(pid, ppid);
                }
                let found = process_sockets(pid);
                if !found.is_empty() {
                    sockets.insert(pid, found);
                }
            }
            Some(Self { parents, sockets })
        }

        pub(super) fn listeners(&self) -> Vec<Listener> {
            self.sockets
                .values()
                .flatten()
                .filter_map(|s| s.listener.clone())
                .collect()
        }

        pub(super) fn sockets_of(&self, pid: u32) -> HashSet<SocketKey> {
            self.sockets
                .get(&pid)
                .into_iter()
                .flatten()
                .map(|s| s.key)
                .collect()
        }

        pub(super) fn tree_pids(&self, root: u32) -> Vec<u32> {
            let mut tree = vec![root];
            let mut next = 0;
            while next < tree.len() {
                let pid = tree[next];
                next += 1;
                for (&child, &parent) in &self.parents {
                    if parent == pid && child != pid && !tree.contains(&child) {
                        tree.push(child);
                    }
                }
            }
            tree
        }
    }

    /// The environment block from `KERN_PROCARGS2`; a process that no longer
    /// exists (`ESRCH`) has exited.
    pub(super) fn environ(pid: u32) -> super::Environ {
        let gone = || {
            i32::try_from(pid).is_ok_and(|p| {
                // SAFETY: signal 0 only probes for existence.
                let rc = unsafe { libc::kill(p, 0) };
                rc != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            })
        };
        let Ok(cpid) = libc::c_int::try_from(pid) else {
            return super::Environ::Unreadable;
        };
        let mut argmax: libc::c_int = 0;
        let mut size = std::mem::size_of::<libc::c_int>();
        let mut mib = [libc::CTL_KERN, libc::KERN_ARGMAX];
        // SAFETY: `argmax` is valid for `size` bytes.
        let rc = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                2,
                std::ptr::from_mut(&mut argmax).cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        let Some(capacity) = usize::try_from(argmax).ok().filter(|&n| rc == 0 && n > 0) else {
            return super::Environ::Unreadable;
        };
        let mut buf = vec![0u8; capacity];
        let mut size = capacity;
        let mut mib = [libc::CTL_KERN, libc::KERN_PROCARGS2, cpid];
        // SAFETY: `buf` is valid for `size` bytes.
        let rc = unsafe {
            libc::sysctl(
                mib.as_mut_ptr(),
                3,
                buf.as_mut_ptr().cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 {
            return if gone() {
                super::Environ::Gone
            } else {
                super::Environ::Unreadable
            };
        }
        match super::procargs2_environ(&buf[..size.min(capacity)]) {
            Some(block) => super::Environ::Read(block.to_vec()),
            None => super::Environ::Unreadable,
        }
    }

    fn all_pids() -> Option<Vec<u32>> {
        let mut capacity = 4096usize;
        loop {
            let mut buf = vec![0 as libc::pid_t; capacity];
            let bytes = i32::try_from(capacity * std::mem::size_of::<libc::pid_t>()).ok()?;
            // SAFETY: `buf` is valid for `bytes` bytes.
            let n = unsafe { libc::proc_listallpids(buf.as_mut_ptr().cast(), bytes) };
            let n = usize::try_from(n).ok()?;
            if n < capacity {
                buf.truncate(n);
                return Some(
                    buf.into_iter()
                        .filter_map(|p| u32::try_from(p).ok())
                        .filter(|&p| p != 0)
                        .collect(),
                );
            }
            capacity *= 2;
            if capacity > 1 << 20 {
                return None;
            }
        }
    }

    fn parent_of(pid: u32) -> Option<u32> {
        let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::zeroed();
        let size = i32::try_from(std::mem::size_of::<libc::proc_bsdinfo>()).ok()?;
        // SAFETY: `info` is valid for `size` bytes.
        let n = unsafe {
            libc::proc_pidinfo(
                i32::try_from(pid).ok()?,
                libc::PROC_PIDTBSDINFO,
                0,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if n != size {
            return None;
        }
        // SAFETY: the kernel filled the whole struct (`n == size`).
        Some(unsafe { info.assume_init() }.pbi_ppid)
    }

    fn process_sockets(pid: u32) -> Vec<Socket> {
        let Ok(cpid) = i32::try_from(pid) else {
            return Vec::new();
        };
        let entry = std::mem::size_of::<libc::proc_fdinfo>();
        let mut fds: Vec<libc::proc_fdinfo> = Vec::with_capacity(256);
        loop {
            let cap = fds.capacity();
            let Ok(bytes) = i32::try_from(cap * entry) else {
                return Vec::new();
            };
            // SAFETY: the vector's spare capacity is valid for `bytes` bytes.
            let n = unsafe {
                libc::proc_pidinfo(
                    cpid,
                    libc::PROC_PIDLISTFDS,
                    0,
                    fds.as_mut_ptr().cast(),
                    bytes,
                )
            };
            let Ok(n) = usize::try_from(n) else {
                return Vec::new();
            };
            if n == 0 {
                return Vec::new();
            }
            if n / entry < cap {
                // SAFETY: the kernel initialised `n / entry` entries.
                unsafe { fds.set_len(n / entry) };
                break;
            }
            if cap >= 1 << 16 {
                return Vec::new();
            }
            fds.reserve(cap * 2);
        }
        fds.iter()
            .filter(|fd| fd.proc_fdtype == libc::PROX_FDTYPE_SOCKET as u32)
            .filter_map(|fd| socket_info(cpid, fd.proc_fd))
            .collect()
    }

    fn socket_info(pid: i32, fd: i32) -> Option<Socket> {
        let mut buf = vec![0u8; SOCKET_FDINFO_LEN];
        let size = i32::try_from(SOCKET_FDINFO_LEN).ok()?;
        // SAFETY: `buf` is valid for `size` bytes.
        let n = unsafe {
            libc::proc_pidfdinfo(pid, fd, PROC_PIDFDSOCKETINFO, buf.as_mut_ptr().cast(), size)
        };
        if usize::try_from(n).ok()? < OFF_TCP_STATE + 4 {
            return None;
        }
        let key = u64::from_ne_bytes(buf[OFF_SOI_SO..OFF_SOI_SO + 8].try_into().ok()?);
        let family = read_i32(&buf, OFF_SOI_FAMILY);
        if read_i32(&buf, OFF_SOI_KIND) != SOCKINFO_TCP
            || read_i32(&buf, OFF_TCP_STATE) != TSI_S_LISTEN
            || !(family == libc::AF_INET || family == libc::AF_INET6)
        {
            return Some(Socket {
                key,
                listener: None,
            });
        }
        let port = u16::from_be(u16::try_from(read_i32(&buf, OFF_LPORT) & 0xffff).ok()?);
        let vflag = buf[OFF_VFLAG];
        let (addr, dual_stack) = if family == libc::AF_INET {
            let raw: [u8; 4] = buf[OFF_LADDR + 12..OFF_LADDR + 16].try_into().ok()?;
            (IpAddr::V4(Ipv4Addr::from(raw)), None)
        } else {
            let raw: [u8; 16] = buf[OFF_LADDR..OFF_LADDR + 16].try_into().ok()?;
            // An unspecified-address IPv6 listener without `IPV6_V6ONLY`
            // carries both version flags.
            let both = vflag & (INI_IPV4 | INI_IPV6) == (INI_IPV4 | INI_IPV6);
            (IpAddr::V6(Ipv6Addr::from(raw)), Some(both))
        };
        Some(Socket {
            key,
            listener: Some(Listener {
                addr,
                port,
                key,
                dual_stack,
            }),
        })
    }
}

#[cfg(test)]
mod tests;
