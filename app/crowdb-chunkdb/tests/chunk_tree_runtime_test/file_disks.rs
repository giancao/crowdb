// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Run the production `DiskIO` server with one file-backed zone per disk.
use super::common::cluster::{
    seed_hardware_layout_with_zones, DiskdbServer, KvCluster, UNIT_SIZE_BYTES, ZONE_SIZE_UNITS,
};
use std::{
    fmt::Write,
    path::Path,
    process::{Child, Command},
    time::Duration,
};

pub(super) const WRITE_AGE_MS: u64 = 1_000;

pub(super) struct FileDisks {
    child: Child,
    _files: tempfile::TempDir,
}

impl Drop for FileDisks {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(super) async fn start(cluster: &KvCluster, binary: &Path) -> (DiskdbServer, FileDisks) {
    let layout = [(100, vec![10]), (101, vec![11]), (102, vec![12]), (103, vec![13])];
    let groups = seed_hardware_layout_with_zones(&cluster.make_hardware_client(), &layout, 1).await;
    let diskdb = DiskdbServer::start_with_disk_groups_and_zones(cluster, &groups, 1).await;
    let files = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut config = format!(
        "[server]\nbind_address = \"127.0.0.1\"\nlisten_port = {}\no_direct = true\nmax_write_request_age_ms = {WRITE_AGE_MS}\nmax_clock_skew_ms = 0\n",
        addr.port()
    );
    let bytes = u64::from(UNIT_SIZE_BYTES) * ZONE_SIZE_UNITS;
    for group in &groups {
        for n in 1..=3 {
            let id = group * 10 + n;
            let path = files.path().join(format!("disk-{id}"));
            std::fs::File::create(&path).unwrap().set_len(bytes).unwrap();
            let quoted_path = toml::Value::String(path.to_str().unwrap().to_owned());
            writeln!(
                config,
                "[[disk]]\nid = \"{id:x}\"\npath = {quoted_path}\nzone_capacity = {bytes}"
            )
            .unwrap();
        }
    }
    let path = files.path().join("diskio.toml");
    std::fs::write(&path, config).unwrap();
    drop(listener);
    let child = Command::new(binary)
        .arg("--config")
        .arg(path)
        .arg("--log-dir")
        .arg(files.path())
        .spawn()
        .expect("start configured DiskIO binary");
    let mut disks = FileDisks { child, _files: files };
    tokio::time::timeout(Duration::from_secs(10), async {
        while tokio::net::TcpStream::connect(addr).await.is_err() {
            assert!(disks.child.try_wait().unwrap().is_none(), "file DiskIO exited");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("file DiskIO readiness");
    for (index, group) in groups.iter().enumerate() {
        let index = index as u64;
        cluster
            .make_service_registry_client()
            .heartbeat_diskio_at(
                2000 + index,
                &addr.to_string(),
                100 + index,
                10 + index,
                &[*group],
                &[],
            )
            .await
            .unwrap();
    }
    (diskdb, disks)
}
