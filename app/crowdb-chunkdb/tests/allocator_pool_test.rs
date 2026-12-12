// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;

use crowdb_chunkdb::allocator::DiskdbClientPool;
use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient, ServiceRegistryClient};

fn pool() -> DiskdbClientPool {
    let service = ServiceRegistryClient::new(PaxosKvClient::new(ClientConfig::new(Vec::new())));
    DiskdbClientPool::new(service)
}

#[test]
fn endpoint_refresh_is_one_complete_publication() {
    let pool = Arc::new(pool());
    let old = vec![(1, "old-a".into()), (2, "old-b".into())];
    let new = vec![(3, "new-a".into()), (4, "new-b".into())];
    pool.replace_endpoints_for_tests(old.clone());

    let writer = {
        let pool = Arc::clone(&pool);
        let old = old.clone();
        let new = new.clone();
        std::thread::spawn(move || {
            for index in 0..10_000 {
                pool.replace_endpoints_for_tests(if index % 2 == 0 { new.clone() } else { old.clone() });
            }
        })
    };
    for _ in 0..10_000 {
        let observed = pool.endpoint_snapshot_for_tests();
        assert!(
            observed == old || observed == new,
            "partial snapshot: {observed:?}"
        );
    }
    writer.join().expect("refresh thread panicked");
}

#[test]
fn pool_resolves_newly_admitted_and_non_up_disks_from_live_topology() {
    use crowdb_chunkdb::topology::{DiskLocation, TopologyCache};
    use crowdb_protocol::common::{DiskId, HwStatus};
    use crowdb_protocol::diskdb::rpc::DiskGroupValue;
    use crowdb_protocol::sysdata::DiskGroupEntry;

    let topology = TopologyCache::new();
    let pool = pool().with_topology(topology.clone());
    let up_disk = DiskId { high: 1, low: 10 };
    let offline_disk = DiskId { high: 1, low: 11 };
    assert_eq!(pool.dg_for_disk_for_tests(&up_disk), None);
    assert_eq!(pool.dg_for_disk_for_tests(&offline_disk), None);

    // Refreshing the topology cache makes both Up and non-Up disks routable
    // for block commit/free without any intervening strip allocation.
    topology.update_disk_location(
        up_disk,
        DiskLocation {
            rack_id: 1,
            node_id: 1,
            disk_group_id: 7,
        },
    );
    topology.update_disk_group(DiskGroupEntry {
        rack_id: 1,
        node_id: 1,
        dg_id: 7,
        value: DiskGroupValue {
            status: HwStatus::Up as i32,
            disk_ids: vec![up_disk, offline_disk],
            name: String::new(),
        },
    });
    assert_eq!(pool.dg_for_disk_for_tests(&up_disk), Some(7));
    assert_eq!(pool.dg_for_disk_for_tests(&offline_disk), Some(7));
}
