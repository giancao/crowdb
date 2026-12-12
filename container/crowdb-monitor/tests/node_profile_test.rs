// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_monitor::DeploymentProfile;
use crowdb_protocol::port::ports::{
    ACCESS_SERVER_DATASET_HTTP_BASE, ACCESS_SERVER_HTTP_BASE, ACCESS_SERVER_ICEBERG_HTTP_BASE, WEB_BASE,
};
use std::{collections::BTreeMap, path::Path};

fn catalog() -> DeploymentProfile {
    DeploymentProfile::load(Path::new(env!("CARGO_MANIFEST_DIR")).join("../oci-image/node-profile.toml"))
        .unwrap()
}

#[test]
fn member_endpoint_refresh_uses_the_profile_and_rejects_zero() {
    let source = include_str!("../../oci-image/node-profile.toml");
    assert_eq!(catalog().member_endpoint_refresh_ms.get(), 10_000);
    let fast = DeploymentProfile::parse(&format!("member_endpoint_refresh_ms = 1000\n{source}")).unwrap();
    assert_eq!(fast.member_endpoint_refresh_ms.get(), 1000);
    assert!(DeploymentProfile::parse(&format!("member_endpoint_refresh_ms = 0\n{source}")).is_err());
}

#[test]
fn node_catalog_has_no_rendered_service_configuration() {
    let profile = catalog();
    profile.validate_node_catalog().unwrap();
    assert!(profile.services.iter().all(|service| service.args.is_empty()));
    let web = profile
        .services
        .iter()
        .find(|service| service.id == "web")
        .unwrap();
    assert!(
        web.dependencies.is_empty(),
        "management starts before cluster preparation"
    );
    let endpoints: BTreeMap<_, _> = profile
        .public_endpoints
        .iter()
        .map(|endpoint| (endpoint.id.as_str(), endpoint.port))
        .collect();
    assert_eq!(
        endpoints,
        BTreeMap::from([
            ("web", WEB_BASE),
            ("s3", ACCESS_SERVER_HTTP_BASE),
            ("iceberg", ACCESS_SERVER_ICEBERG_HTTP_BASE),
            ("dataset", ACCESS_SERVER_DATASET_HTTP_BASE),
        ])
    );
}

#[test]
fn incomplete_catalog_and_preset_topology_are_rejected() {
    let mut missing = catalog();
    missing.services.pop();
    assert!(missing.validate_node_catalog().is_err());
    let mut unknown = catalog();
    unknown.services.last_mut().unwrap().id = "unknown".into();
    assert!(unknown.validate_node_catalog().is_err());
    // A profile has no tables for members or media: naming one fails the decode.
    let source =
        std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../oci-image/node-profile.toml"))
            .unwrap();
    for table in [
        "[[nodes]]\nnode_id = 1\nrack_id = 1\n",
        "[[groups]]\nstore_id = 0\ngroup_id = 0\n",
        "[[disks]]\ndisk_id = \"1\"\n",
    ] {
        let error = DeploymentProfile::parse(&format!("{source}\n{table}")).unwrap_err();
        assert!(
            matches!(error, crowdb_monitor::ProfileError::Decode(_)),
            "{table}: {error}"
        );
    }
}

#[test]
fn obsolete_startup_modes_are_absent_from_monitor_arguments() {
    for mode in ["single", "manual"] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_crowdb-monitor"))
            .args(["run", "--mode", mode])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("unexpected argument '--mode'"));
    }
}
