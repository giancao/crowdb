// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod bootstrap;
mod crash;
mod credentials;
mod layout;
mod liveness;
mod monitor_log;
mod node;
mod probe;
mod process;
mod profile;
mod status;

pub use bootstrap::{IcebergBootstrap, IcebergBootstrapError};
pub use crash::CrashRetention;
pub use credentials::{show_client_credentials, ClientCredentials, CredentialError, ServerCredentials};
pub use liveness::{probe_liveness, LivenessError, LivenessServer};
pub use monitor_log::{MonitorEvent, MonitorEventKind, MonitorLog, MonitorLogError};
#[cfg(feature = "test-util")]
pub use node::{
    accept_file_for_tests, accept_member_trust_for_tests, check_member_trust_for_tests,
    check_retained_medium_for_tests, file_operations_for_tests, member_trust_ready_for_tests,
    node_health_for_tests, prepare_file_for_tests, prepare_supplied_disk_for_tests, publish_file_for_tests,
    resume_file_operations_for_tests, runtime_observation_for_tests, verify_blank_medium_for_tests,
    InitializationForTests, NodeServiceForTests, NodeSetupForTests, SuppliedOperationsForTests,
};
pub use node::{
    accept_node_policy, accept_node_policy_with_port_offset, control_node, discover_disks, read_node_policy,
    resolve_node_policy_with_port_offset, run_node, run_node_with_inputs, serve_node_management,
    CandidateCache, DiscoveryConfig, DiscoveryError, NodeDiscovery, NodeIdentity, NodeIdentityError,
    NodeManagementError, NodeRuntimeConfig, NODE_SERVICE_TYPE,
};
#[cfg(feature = "test-util")]
pub use node::{
    member_recovery_destinations_for_tests, recovery_authority_work_for_tests,
    unique_member_endpoints_for_tests,
};
pub use probe::{ProbeError, ProbeExecutor};
pub use process::{ProcessError, ProcessManager};
pub use profile::{
    DeploymentProfile, DiskProfile, GroupProfile, GroupRole, LogProfile, NodeProfile, PathProfile, ProbeKind,
    ProbeProfile, ProfileError, PublicEndpoint, RestartProfile, ServiceProfile,
};
pub use status::{MonitorPhase, MonitorStatus, ServiceStatus, StatusError, StatusStore};

#[cfg(feature = "test-util")]
pub use node::{apply_member_endpoints_for_tests, rebind_recovery_services_for_tests};

pub use node::{initialization_failure, read_recovery_identity};

#[cfg(feature = "test-util")]
pub use node::cleanup_node_for_tests;

#[cfg(feature = "test-util")]
pub use node::capture_recovery_owners_for_tests;

#[cfg(feature = "test-util")]
pub use node::NodeDispatchForTests;
