// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The disk operations the Web console and the CLI share: what they check
//! of an input, the request they assemble for a node's monitor, which
//! nodes they ask, and the lifecycle of a disk in Group 0.

#[path = "common/default_preparation.rs"]
mod default_preparation;

use crowdb_console_shared::deployment::registry::{NodeRecord, NodeRegistry, NODES_KEY};
use crowdb_console_shared::ops::disk::{
    self, candidates,
    device::{self, SuppliedDevice},
    file::FileDisk,
    lifecycle, Credentials, DiskAccess, DiskError,
};
use crowdb_paxos_kv_client::{HardwareClient, ServiceRegistryClient};
use crowdb_protocol::{
    common::{DiskId, DiskioHardwareScope, HwStatus, NodeValue, RackValue},
    disk_storage::{DiskExclusionRecord, DiskExclusionReporter, DiskStorageRecord, PhysicalBacking},
    diskdb::rpc::{DiskGroupValue, DiskValue},
    key::DiskKey,
    mgmt::node::{
        setup::SetupMedium,
        storage::{
            DiskBackend, DiskInventory, DiskObservation, SuppliedPreparation, SuppliedPreparationPhase,
        },
    },
    DiskIdExt,
};
use default_preparation::TestPreparationAuthority;

const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;
const OPERATION: &str = "12345678-1234-4234-8234-123456789abc";

fn file(capacity_bytes: u64) -> FileDisk {
    FileDisk {
        operation_id: OPERATION.into(),
        disk_group_id: 3,
        capacity_bytes,
        sparse: false,
        reserve_bytes: GIB,
    }
}

#[test]
fn a_file_disk_takes_whole_zones_and_the_same_input_gives_the_same_request() {
    // What the Web console receives as JSON is what the CLI builds from
    // its arguments: the omitted fields take the same defaults.
    let from_json: FileDisk =
        serde_json::from_str(&format!(r#"{{"operation_id":"{OPERATION}","disk_group_id":3}}"#)).unwrap();
    assert_eq!(from_json, file(16 * GIB));
    let request = from_json.request("cluster", 4, 7).unwrap();
    assert_eq!(request, file(16 * GIB).request("cluster", 4, 7).unwrap());
    let admission = request.admission.as_ref().unwrap();
    assert_eq!(
        (
            request.node_id,
            request.cluster_id.as_str(),
            request.capacity_bytes
        ),
        (7, "cluster", 16 * GIB)
    );
    assert_eq!(
        (
            admission.rack_id,
            admission.disk_group_id,
            admission.unit_size_bytes
        ),
        (4, 3, 1024 * 1024)
    );
    assert_eq!(admission.zone_size_bytes, 16 * GIB);

    // Up to 32 GiB the file is one zone; above, whole zones of 32 GiB.
    for (capacity, zone) in [(64 * MIB, 64 * MIB), (32 * GIB, 32 * GIB), (64 * GIB, 32 * GIB)] {
        assert_eq!(file(capacity).zone_size_bytes().unwrap(), zone, "{capacity}");
    }
    for capacity in [0, 64 * MIB - 1, 65 * MIB, 48 * GIB, u64::MAX] {
        let refused = file(capacity).zone_size_bytes().unwrap_err();
        assert!(
            matches!(refused, DiskError::Invalid(_)),
            "{capacity}: {refused:?}"
        );
    }
    let unknown_field: Result<FileDisk, _> = serde_json::from_str(&format!(
        r#"{{"operation_id":"{OPERATION}","disk_group_id":3,"zone_size_bytes":1}}"#
    ));
    assert!(unknown_field.is_err());
}

#[test]
fn identities_and_revisions_are_canonical() {
    assert!(disk::operation_id(OPERATION).is_ok());
    for id in [
        "not-a-uuid",
        "00000000-0000-0000-0000-000000000000",
        "12345678-1234-4234-8234-123456789ABC",
        "12345678123442348234123456789abc",
    ] {
        assert!(
            matches!(disk::operation_id(id), Err(DiskError::Invalid(_))),
            "{id}"
        );
    }
    assert_eq!(disk::revision("7").unwrap(), 7);
    for revision in ["0", "01", "-1", "", "seven"] {
        assert!(
            matches!(disk::revision(revision), Err(DiskError::Invalid(_))),
            "{revision}"
        );
    }
    let canonical = DiskId { high: 1, low: 2 }.to_display_string();
    assert_eq!(disk::disk_id(&canonical).unwrap(), DiskId { high: 1, low: 2 });
    assert!(matches!(disk::disk_id("1-2"), Err(DiskError::Invalid(_))));
    assert!(lifecycle::removal_operation("remove/disk/1").is_ok());
    assert!(matches!(
        lifecycle::removal_operation(""),
        Err(DiskError::Invalid(_))
    ));
    assert!(matches!(
        lifecycle::removal_operation(&"x".repeat(129)),
        Err(DiskError::Invalid(_))
    ));
}

fn medium(capacity_bytes: u64) -> SetupMedium {
    SetupMedium {
        path: "/opt/crowdb/data/disks/supplied".into(),
        backend: DiskBackend::File,
        backing_identity: "file:1:2".into(),
        resource_identity: Some("file:3:4".into()),
        capacity_bytes,
        media_type: None,
        initialize: true,
    }
}

fn observation(capacity_bytes: u64) -> DiskObservation {
    DiskObservation {
        path: "/opt/crowdb/data/disks/supplied".into(),
        backend: Some(DiskBackend::File),
        capacity_bytes: Some(capacity_bytes),
        allocated_bytes: Some(capacity_bytes),
        backing_identity: Some("file:1:2".into()),
        resource_identity: Some("file:3:4".into()),
        supplied: true,
        error: None,
        backing_filesystem: None,
    }
}

fn owner() -> NodeRecord {
    NodeRecord {
        discovery_id: "discovery-7".into(),
        node_id: 7,
        physical_host_id: "host-a".into(),
        rack_id: 4,
        host: "node-7".into(),
        web_port: 9090,
        kv_management_port: 10135,
        kv_rpc_port: 11135,
        ssh_port: 2222,
        ssh_user: "crowdb".into(),
        operation_id: "admit-7".into(),
        host_key: None,
        confirmed: true,
        cancelled: false,
    }
}

fn supplied(capacity_bytes: u64) -> SuppliedDevice {
    SuppliedDevice {
        operation_id: OPERATION.into(),
        disk_group_id: 3,
        medium: medium(capacity_bytes),
    }
}

#[test]
fn a_device_becomes_a_disk_of_whole_zones_under_the_identity_of_its_operation() {
    // 100 GiB and 5 MiB: three zones of 32 GiB; the rest stays unused.
    let capacity = 100 * GIB + 5 * MIB;
    let request = supplied(capacity)
        .request("cluster", &owner(), &observation(capacity))
        .unwrap();
    let record = &request.record;
    let (high, low) = uuid::Uuid::parse_str(OPERATION).unwrap().as_u64_pair();
    assert_eq!(record.disk_id, DiskId { high, low });
    assert_eq!(
        (
            record.version,
            record.rack_id,
            record.node_id,
            record.disk_group_id
        ),
        (2, 4, 7, 3)
    );
    assert_eq!(
        (
            record.geometry.zone_size_units,
            record.geometry.zone_count,
            record.geometry.capacity_units
        ),
        (32 * 1024, 3, 96 * 1024)
    );
    assert_eq!(record.geometry.unit_size_bytes, 1024 * 1024);
    let backing = record.physical_backing.as_ref().unwrap();
    assert_eq!(
        (
            backing.physical_host_id.as_str(),
            backing.resource_identity.as_str(),
            backing.capacity_bytes
        ),
        ("host-a", "file:3:4", capacity)
    );
    assert!(request.initialize && !record.sparse && !record.removed);
    // A file whose blocks are not all allocated is sparse.
    let mut thin = observation(capacity);
    thin.allocated_bytes = Some(GIB);
    assert!(
        supplied(capacity)
            .request("cluster", &owner(), &thin)
            .unwrap()
            .record
            .sparse
    );
    // Below 32 GiB the zone is the capacity, rounded down to 64 MiB.
    let small = supplied(200 * MIB)
        .request("cluster", &owner(), &observation(200 * MIB))
        .unwrap();
    assert_eq!(
        (
            small.record.geometry.zone_size_units,
            small.record.geometry.zone_count
        ),
        (192, 1)
    );

    for capacity in [0, 64 * MIB - 1, 1 << 53] {
        let refused = supplied(capacity).request("cluster", &owner(), &observation(capacity));
        assert!(
            matches!(refused, Err(DiskError::Invalid(_))),
            "{capacity}: {refused:?}"
        );
    }
    // Without the consent to initialize, or the reviewed resource, nothing is asked.
    let mut unreviewed = supplied(GIB);
    unreviewed.medium.initialize = false;
    assert!(matches!(unreviewed.reviewed(), Err(DiskError::Invalid(_))));
    let mut unreviewed = supplied(GIB);
    unreviewed.medium.resource_identity = None;
    assert!(matches!(unreviewed.reviewed(), Err(DiskError::Invalid(_))));
}

#[test]
fn a_medium_that_changed_since_it_was_reviewed_is_not_the_one_observed() {
    let inventory = |disk: DiskObservation| DiskInventory {
        observed_at_ms: 1,
        disks: vec![disk],
        filesystems: Vec::new(),
    };
    let reviewed = medium(GIB);
    assert!(device::observed(&inventory(observation(GIB)), &reviewed).is_some());
    let differences: [fn(&mut DiskObservation); 7] = [
        |disk| disk.path.push('2'),
        |disk| disk.supplied = false,
        |disk| disk.error = Some("in use".into()),
        |disk| disk.backend = Some(DiskBackend::BlockDevice),
        |disk| disk.backing_identity = Some("file:1:3".into()),
        |disk| disk.resource_identity = Some("file:3:5".into()),
        |disk| disk.capacity_bytes = Some(2 * GIB),
    ];
    for (index, differ) in differences.iter().enumerate() {
        let mut changed = observation(GIB);
        differ(&mut changed);
        assert!(
            device::observed(&inventory(changed), &reviewed).is_none(),
            "change {index}"
        );
    }
}

#[test]
fn an_accepted_operation_keeps_its_placement_and_its_medium() {
    let input = supplied(GIB);
    let request = input.request("cluster", &owner(), &observation(GIB)).unwrap();
    let accepted = SuppliedPreparation {
        version: 1,
        request: request.clone(),
        phase: SuppliedPreparationPhase::Accepted,
        verified_bytes: 0,
        error: None,
    };
    // The same input is submitted as it was accepted.
    assert_eq!(input.accepted_before(&accepted, "cluster", 7).unwrap(), request);
    // Another cluster, node, disk group or medium under the same identity is refused.
    let refused = |result: disk::DiskResult<_>| matches!(result, Err(DiskError::Refused(_)));
    assert!(refused(input.accepted_before(&accepted, "another", 7)));
    assert!(refused(input.accepted_before(&accepted, "cluster", 8)));
    let mut other_group = supplied(GIB);
    other_group.disk_group_id = 5;
    assert!(refused(other_group.accepted_before(&accepted, "cluster", 7)));
    let mut other_medium = supplied(GIB);
    other_medium.medium.media_type = Some(1);
    assert!(refused(other_medium.accepted_before(&accepted, "cluster", 7)));
}

struct Fixture {
    authority: TestPreparationAuthority,
    hardware: HardwareClient,
    cluster_id: String,
}

impl Fixture {
    /// Group 0 with rack 4, node 7 in it and its disk group 3.
    async fn start() -> Self {
        let authority = TestPreparationAuthority::start(&[7]).await;
        let hardware = HardwareClient::from_shared(authority.ctx.sysmd().shared_kv());
        let cluster_id = authority.bootstrap.identity.cluster_id.clone();
        let rack = RackValue {
            node_ids: vec![7],
            status: HwStatus::Up as i32,
            ..Default::default()
        };
        hardware.add_rack(4, &rack).await.unwrap();
        hardware.add_node(4, 7, &node("node-7")).await.unwrap();
        let group = DiskGroupValue {
            status: HwStatus::Up as i32,
            ..Default::default()
        };
        hardware.add_disk_group(4, 7, 3, &group).await.unwrap();
        // The DiskIO of node 7, which confirms what a removal waits for.
        let scope = DiskioHardwareScope {
            version: 1,
            rack_id: 4,
            node_id: 7,
            disk_group_id: 0,
        };
        ServiceRegistryClient::from_shared(hardware.shared_kv())
            .heartbeat_diskio_scoped(70, "node-7:7200", &scope, &[], &[])
            .await
            .unwrap();
        Self {
            authority,
            hardware,
            cluster_id,
        }
    }

    fn access(&self, cluster_id: &str) -> DiskAccess {
        DiskAccess {
            hardware: self.hardware.clone(),
            cluster_id: cluster_id.to_owned(),
            credentials: Credentials::default(),
        }
    }

    async fn register(&self, nodes: Vec<NodeRecord>) {
        let registry = NodeRegistry {
            cluster_id: self.cluster_id.clone(),
            nodes,
        };
        let kv = self.authority.ctx.kv();
        kv.put(0, 0, NODES_KEY, &serde_json::to_vec(&registry).unwrap(), None)
            .await
            .unwrap();
    }

    async fn refusal(&self, cluster_id: &str, node_id: u64) -> DiskError {
        match disk::target(&self.access(cluster_id), node_id).await {
            Ok(_) => panic!("node {node_id} is asked"),
            Err(error) => error,
        }
    }
}

fn node(host: &str) -> NodeValue {
    NodeValue {
        management_host: host.into(),
        ssh_port: 2222,
        ssh_user: "crowdb".into(),
        disk_group_ids: vec![3],
        status: HwStatus::Up as i32,
        ..Default::default()
    }
}

/// A node's monitor is asked only when Group 0 places the node once and
/// holds its confirmed admission in the cluster the caller named. A node
/// that has only a hardware record is not asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_node_with_a_confirmed_admission_is_asked() {
    let fixture = Fixture::start().await;
    let cluster = fixture.cluster_id.clone();
    // No registry yet: the cluster is not ready for the operation.
    assert!(matches!(
        fixture.refusal(&cluster, 7).await,
        DiskError::NotReady(_)
    ));
    assert!(matches!(
        fixture.refusal(&cluster, 8).await,
        DiskError::NotFound(_)
    ));

    // A node with a hardware record and no admission, as `node add` leaves it.
    fixture.register(Vec::new()).await;
    assert!(matches!(
        fixture.refusal(&cluster, 7).await,
        DiskError::Refused(_)
    ));
    for unusable in [
        NodeRecord {
            confirmed: false,
            ..owner()
        },
        NodeRecord {
            cancelled: true,
            ..owner()
        },
        NodeRecord {
            rack_id: 5,
            ..owner()
        },
    ] {
        fixture.register(vec![unusable]).await;
        assert!(matches!(
            fixture.refusal(&cluster, 7).await,
            DiskError::Refused(_)
        ));
    }

    fixture.register(vec![owner()]).await;
    let target = disk::target(&fixture.access(&cluster), 7).await.unwrap();
    assert_eq!((target.node_id(), target.rack_id()), (7, 4));
    // The registry of this cluster does not answer for another.
    assert!(matches!(
        fixture.refusal("another", 7).await,
        DiskError::Refused(_)
    ));

    // A node id that Group 0 places twice names no node.
    let rack = RackValue {
        node_ids: vec![7],
        status: HwStatus::Up as i32,
        ..Default::default()
    };
    fixture.hardware.add_rack(5, &rack).await.unwrap();
    fixture.hardware.add_node(5, 7, &node("node-7b")).await.unwrap();
    assert!(matches!(
        fixture.refusal(&cluster, 7).await,
        DiskError::Refused(_)
    ));
}

fn admitted(disk_id: DiskId) -> DiskStorageRecord {
    DiskStorageRecord {
        version: 2,
        operation_id: OPERATION.into(),
        rack_id: 4,
        node_id: 7,
        disk_group_id: 3,
        disk_id,
        backend: DiskBackend::File,
        backing_identity: "file:1:2".into(),
        media_type: None,
        sparse: false,
        removed: false,
        physical_backing: Some(PhysicalBacking {
            physical_host_id: "host-a".into(),
            resource_identity: "file:3:4".into(),
            capacity_bytes: GIB,
        }),
        geometry: DiskValue {
            status: HwStatus::Init as i32,
            disk_type: 0,
            device_path: "/opt/crowdb/data/disks/file.img".into(),
            unit_size_bytes: 1024 * 1024,
            capacity_units: 1024,
            zone_size_units: 1024,
            zone_count: 1,
        },
    }
}

/// A disk the monitor admitted is found by its id alone, and goes Offline
/// and is removed only at the revision the caller saw. What is removed
/// stays a candidate, found by its id as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disk_is_found_by_its_id_and_changes_at_the_revision_the_caller_saw() {
    let fixture = Fixture::start().await;
    fixture.register(vec![owner()]).await;
    let hardware = &fixture.hardware;
    let disk_id = DiskId { high: 9, low: 11 };
    let name = disk_id.to_display_string();
    assert!(matches!(
        disk::disk_key_of(hardware, &name).await,
        Err(DiskError::NotFound(_))
    ));
    hardware.admit_disk_storage(&admitted(disk_id)).await.unwrap();
    hardware
        .set_disk_status(4, 7, 3, &disk_id, HwStatus::Up)
        .await
        .unwrap();
    let key = DiskKey {
        rack_id: 4,
        node_id: 7,
        disk_group_id: 3,
        disk_id,
    };
    assert_eq!(disk::disk_key_of(hardware, &name).await.unwrap(), key);
    assert_eq!(disk::disk_key(hardware, 7, 3, &name).await.unwrap(), key);
    assert!(matches!(
        disk::disk_key(hardware, 8, 3, &name).await,
        Err(DiskError::NotFound(_))
    ));

    let registered = lifecycle::observe(hardware, &key).await.unwrap();
    assert!(!registered.offline && !registered.removed);
    let revision: u64 = registered.disk_revision.as_deref().unwrap().parse().unwrap();
    // Another revision than Group 0 holds changes nothing.
    let stale = lifecycle::offline(hardware, &key, revision + 1).await;
    assert!(matches!(stale, Err(DiskError::Refused(_))), "{stale:?}");
    assert_eq!(lifecycle::observe(hardware, &key).await.unwrap(), registered);

    let offline = lifecycle::offline(hardware, &key, revision).await.unwrap();
    assert!(offline.offline && !offline.removed);
    let offline_revision: u64 = offline.disk_revision.as_deref().unwrap().parse().unwrap();
    assert_eq!(
        lifecycle::observe(hardware, &key).await.unwrap().disk_revision,
        offline.disk_revision
    );
    let stale = lifecycle::remove(hardware, &key, revision).await;
    assert!(matches!(stale, Err(DiskError::Refused(_))), "{stale:?}");
    // The DiskIO of the node has not confirmed that it left the disk: the
    // conditions say so, and the removal is refused.
    assert!(!offline.remove_conditions.is_empty(), "{offline:?}");
    let early = lifecycle::remove(hardware, &key, offline_revision).await;
    assert!(matches!(early, Err(DiskError::Refused(_))), "{early:?}");
    hardware
        .acknowledge_disk_exclusion(&DiskExclusionRecord {
            version: 1,
            rack_id: 4,
            node_id: 7,
            disk_group_id: 3,
            disk_id,
            disk_revision: offline_revision,
            reporter: DiskExclusionReporter::Diskio,
            instance_id: 70,
            owner_revision: None,
        })
        .await
        .unwrap();
    let ready = lifecycle::observe(hardware, &key).await.unwrap();
    assert_eq!(ready.remove_conditions, Vec::<String>::new());

    let removal = lifecycle::remove(hardware, &key, offline_revision).await.unwrap();
    assert_eq!((removal.disk_id.as_str(), removal.removed), (name.as_str(), true));
    assert_eq!(removal.offline_revision, offline_revision.to_string());
    let removed = lifecycle::observe(hardware, &key).await.unwrap();
    assert!(removed.removed && removed.disk_revision.is_none());
    assert_eq!(
        removed.operation_id.as_deref(),
        Some(removal.operation_id.as_str())
    );
    // The reservation of the id outlives the removal.
    assert_eq!(disk::disk_key_of(hardware, &name).await.unwrap(), key);

    let page = candidates::removed_page(hardware, 7, None, 32).await.unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(
        (page.items[0].disk_id.as_str(), page.items[0].disk_group_id),
        (name.as_str(), 3)
    );
    for (after, limit) in [(None, 0), (None, 65), (Some("foreign-node"), 32)] {
        let refused = candidates::removed_page(hardware, 7, after, limit).await;
        assert!(matches!(refused, Err(DiskError::Invalid(_))), "{after:?} {limit}");
    }
    // Adding it again names the removal it undoes.
    let access = fixture.access(&fixture.cluster_id);
    let wrong = lifecycle::readd(&access, &key, "another-removal").await;
    assert!(matches!(wrong, Err(DiskError::Refused(_))), "{wrong:?}");
    // The node is not reached: the medium is not checked, and the disk stays removed.
    let unreached = lifecycle::readd(&access, &key, &removal.operation_id).await;
    let Err(DiskError::Unconfirmed(reason)) = unreached else {
        panic!("{unreached:?}");
    };
    assert!(reason.contains("disk membership was not changed"), "{reason}");
    assert!(lifecycle::observe(hardware, &key).await.unwrap().removed);
}
