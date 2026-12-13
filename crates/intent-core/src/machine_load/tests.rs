use super::*;

const GIB: u64 = 1 << 30;

fn machine(id: &str) -> MachineOrderKey {
    MachineOrderKey::Machine {
        node_id: id.to_owned(),
    }
}

fn cloud(id: &str) -> MachineOrderKey {
    MachineOrderKey::Cloud {
        cloud_machine_id: id.to_owned(),
    }
}

fn host(cpu: Option<u8>, load: Option<u16>, used_gib: u64, total_gib: u64) -> HostResources {
    HostResources {
        cpu_percent: cpu,
        memory_used_bytes: used_gib * GIB,
        memory_total_bytes: total_gib * GIB,
        load_average_percent: load,
    }
}

fn slots(running: u32, cap: u32) -> RowLoad {
    RowLoad {
        running_agents: running,
        reclaimable_agents: 0,
        agent_cap: cap,
        resources: None,
    }
}

fn with_host(load: RowLoad, resources: HostResources) -> RowLoad {
    RowLoad {
        resources: Some(resources),
        ..load
    }
}

#[test]
fn a_missing_or_unknown_saved_strategy_is_the_users_order() {
    assert_eq!(MachineStrategy::parse_saved(None), MachineStrategy::Order);
    assert_eq!(
        MachineStrategy::parse_saved(Some("fastest")),
        MachineStrategy::Order
    );
    assert_eq!(
        MachineStrategy::parse_saved(Some(MachineStrategy::LeastBusy.as_str())),
        MachineStrategy::LeastBusy
    );
    assert_eq!(
        serde_json::to_value(MachineStrategy::LeastBusy).unwrap(),
        "leastBusy"
    );
}

#[test]
fn slots_count_idle_agents_as_free_and_no_cap_as_full() {
    assert_eq!(slots(3, 4).slots_percent(), 75);
    let reclaimable = RowLoad {
        reclaimable_agents: 2,
        ..slots(4, 4)
    };
    assert_eq!(reclaimable.slots_percent(), 50);
    assert_eq!(slots(0, 0).slots_percent(), 100);
}

#[test]
fn pressure_is_the_bottleneck_and_prefers_the_load_average() {
    // Slots 25 %, memory 50 %, load average 120 % (CPU use reads 80).
    let queued = with_host(slots(1, 4), host(Some(80), Some(120), 16, 32));
    assert_eq!(queued.pressure(), 120);
    assert!(queued.is_busy());
    // Without a load average (Windows) CPU use stands in.
    let windows = with_host(slots(1, 4), host(Some(30), None, 16, 32));
    assert_eq!(windows.pressure(), 50);
    assert!(!windows.is_busy());
    // Slots alone, with no host report.
    assert_eq!(slots(1, 2).pressure(), 50);
}

#[test]
fn low_free_memory_is_busy_whatever_the_pressure() {
    // 1 GiB free of 64: under 2 GiB (the cap), memory at 98 %.
    let starved = with_host(slots(0, 4), host(Some(5), Some(5), 63, 64));
    assert!(starved.memory_low());
    assert!(starved.is_busy());
    // 1.5 GiB free of 8 GiB is above 10 % (0.8 GiB): not low.
    let small = RowLoad {
        resources: Some(HostResources {
            memory_used_bytes: 8 * GIB - 3 * GIB / 2,
            ..host(Some(5), Some(5), 0, 8)
        }),
        ..slots(0, 4)
    };
    assert!(!small.memory_low(), "{small:?}");
}

#[test]
fn the_idle_row_goes_before_the_preferred_busy_one() {
    let order = [MachineOrderKey::Local, machine("studio"), machine("laptop")];
    let ranked = rank_by_load(&order, |key| match key {
        MachineOrderKey::Local => Some(with_host(slots(4, 4), host(Some(95), Some(300), 30, 32))),
        MachineOrderKey::Machine { node_id } if node_id == "studio" => {
            Some(with_host(slots(1, 8), host(Some(10), Some(15), 20, 128)))
        }
        _ => Some(with_host(slots(2, 4), host(Some(40), Some(60), 8, 16))),
    });
    assert_eq!(
        ranked,
        [machine("studio"), machine("laptop"), MachineOrderKey::Local]
    );
}

#[test]
fn close_rows_keep_the_users_order() {
    // 31 % and 38 % are one step apart from 45 %: the first two stay put.
    let order = [machine("a"), machine("b"), machine("c")];
    let ranked = rank_by_load(&order, |key| match key {
        MachineOrderKey::Machine { node_id } if node_id == "a" => {
            Some(with_host(slots(0, 4), host(None, Some(38), 1, 32)))
        }
        MachineOrderKey::Machine { node_id } if node_id == "b" => {
            Some(with_host(slots(0, 4), host(None, Some(31), 1, 32)))
        }
        _ => Some(with_host(slots(0, 4), host(None, Some(45), 1, 32))),
    });
    assert_eq!(ranked, [machine("a"), machine("b"), machine("c")]);
}

#[test]
fn on_a_shared_host_figure_fewer_agents_go_first() {
    // Same memory and load average: the free slots decide.
    let shared = host(Some(20), Some(30), 20, 32);
    let order = [machine("a"), machine("b")];
    let ranked = rank_by_load(&order, |key| match key {
        MachineOrderKey::Machine { node_id } if node_id == "a" => {
            Some(with_host(slots(1, 10), shared))
        }
        _ => Some(with_host(slots(0, 10), shared)),
    });
    assert_eq!(ranked, [machine("b"), machine("a")]);
}

#[test]
fn cloud_entries_go_after_unknown_load_and_before_busy_rows() {
    let order = [
        cloud("e2b"),
        machine("busy-hot"),
        machine("offline"),
        machine("busy-warm"),
        machine("idle"),
    ];
    let ranked = rank_by_load(&order, |key| match key {
        MachineOrderKey::Machine { node_id } => match node_id.as_str() {
            "busy-hot" => Some(slots(5, 4)),
            "busy-warm" => Some(slots(9, 10)),
            "idle" => Some(slots(0, 4)),
            _ => None,
        },
        _ => panic!("a cloud entry's load is never asked for"),
    });
    assert_eq!(
        ranked,
        [
            machine("idle"),
            machine("offline"),
            cloud("e2b"),
            machine("busy-warm"),
            machine("busy-hot"),
        ]
    );
}

#[test]
fn least_busy_respects_auto_overflow_and_on_request_roles() {
    use crate::machine_order::MachineRole;
    // Idle Mac is onRequest, Linux servers are auto, sandbox is overflow.
    let rows = [
        (machine("mac"), MachineRole::OnRequest),
        (machine("linux-busy"), MachineRole::Auto),
        (machine("linux-idle"), MachineRole::Auto),
        (machine("backup"), MachineRole::Overflow),
        (cloud("e2b"), MachineRole::Overflow),
    ];
    let load = |key: &MachineOrderKey| match key {
        MachineOrderKey::Machine { node_id } => match node_id.as_str() {
            "linux-busy" => Some(slots(4, 4)),
            "linux-idle" => Some(slots(1, 4)),
            "mac" | "backup" => Some(slots(0, 4)),
            _ => None,
        },
        _ => panic!("cloud load is never queried"),
    };

    // Unconstrained: Mac is excluded; idle auto -> overflow machine -> overflow cloud -> busy auto.
    let unconstrained = rank_by_load_with_roles(&rows, false, load);
    assert_eq!(
        unconstrained,
        [
            machine("linux-idle"),
            machine("backup"),
            cloud("e2b"),
            machine("linux-busy"),
        ]
    );

    // Platform-constrained: Mac is included (after auto/overflow) so os: "macos" matches it.
    let constrained = rank_by_load_with_roles(&rows, true, load);
    assert_eq!(
        constrained,
        [
            machine("linux-idle"),
            machine("backup"),
            cloud("e2b"),
            machine("linux-busy"),
            machine("mac"),
        ]
    );
}

#[test]
fn least_busy_bursts_to_sandbox_when_all_auto_runners_are_busy_and_skips_idle_on_request_mac() {
    use crate::machine_order::MachineRole;
    let rows = [
        (machine("mac"), MachineRole::OnRequest),
        (machine("linux"), MachineRole::Auto),
        (cloud("e2b"), MachineRole::Overflow),
    ];
    let ranked = rank_by_load_with_roles(&rows, false, |key| match key {
        MachineOrderKey::Machine { node_id } if node_id == "mac" => Some(slots(0, 4)),
        MachineOrderKey::Machine { node_id } if node_id == "linux" => Some(slots(4, 4)),
        _ => None,
    });
    assert_eq!(ranked, [cloud("e2b"), machine("linux")]);
}

#[test]
fn auto_cloud_entry_joins_primary_pool_and_on_request_cloud_never_auto_bursts() {
    use crate::machine_order::MachineRole;
    let rows = [
        (machine("linux"), MachineRole::Auto),
        (cloud("eager"), MachineRole::Auto),
        (cloud("manual"), MachineRole::OnRequest),
    ];
    let ranked = rank_by_load_with_roles(&rows, false, |_| Some(slots(2, 4)));
    assert_eq!(ranked, [cloud("eager"), machine("linux")]);
}

#[test]
fn multiple_on_request_macs_load_balance_when_constrained() {
    use crate::machine_order::MachineRole;
    let rows = [
        (machine("mac-busy"), MachineRole::OnRequest),
        (machine("mac-idle"), MachineRole::OnRequest),
    ];
    let ranked = rank_by_load_with_roles(&rows, true, |key| match key {
        MachineOrderKey::Machine { node_id } if node_id == "mac-busy" => Some(slots(3, 4)),
        _ => Some(slots(0, 4)),
    });
    assert_eq!(ranked, [machine("mac-idle"), machine("mac-busy")]);
}

#[test]
fn order_strategy_skips_on_request_for_unconstrained_and_keeps_list_order_for_auto_and_overflow() {
    use crate::machine_order::MachineRole;
    let rows = [
        (machine("mac"), MachineRole::OnRequest),
        (cloud("e2b"), MachineRole::Overflow),
        (machine("linux"), MachineRole::Auto),
    ];
    assert_eq!(
        walk_order_for_strategy(MachineStrategy::Order, &rows, false, |_| None),
        [cloud("e2b"), machine("linux")]
    );
    assert_eq!(
        walk_order_for_strategy(MachineStrategy::Order, &rows, true, |_| None),
        [cloud("e2b"), machine("linux"), machine("mac")]
    );
}
