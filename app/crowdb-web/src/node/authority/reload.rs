// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Reload the confirmed Group 0 topology into the console's copy.

use crowdb_console_shared::config::{
    DiskEntry, DiskGroupEntry, GroupEntry, NodeEntry, ReplicaEntry, StoreEntry,
};
use crowdb_console_shared::error::{Error, Result};
use crowdb_console_shared::ops::{hardware, OpContext};

use crate::state::AppState;

impl AppState {
    pub(crate) async fn reload_group0(&self) -> Result<()> {
        let ctx = self.op_context().await?;
        let (racks, mut nodes, (stores, groups)) = tokio::try_join!(
            hardware::list_racks_from_group0(&ctx),
            hardware::list_nodes_from_group0(&ctx, None),
            logical_topology(&ctx),
        )?;
        // Private SSH material remains local; Group 0 owns connection identity.
        let previous = ctx.config().nodes.clone();
        for node in &mut nodes {
            if let Some(local) = previous
                .iter()
                .find(|local| local.id == node.id && local.ssh_credential_ref == node.ssh_credential_ref)
            {
                node.ssh_key.clone_from(&local.ssh_key);
                node.ssh_password.clone_from(&local.ssh_password);
            }
        }
        let (disk_groups, disks) = disk_topology(&ctx, &nodes).await?;
        crate::services::remote::refresh(self).await?;
        let mut config = self
            .config
            .write()
            .map_err(|error| Error::Config(error.to_string()))?;
        config.racks = racks;
        config.nodes = nodes;
        config.stores = stores;
        config.groups = groups;
        config.disk_groups = disk_groups;
        config.disks = disks;
        Ok(())
    }
}

async fn logical_topology(ctx: &OpContext) -> Result<(Vec<StoreEntry>, Vec<GroupEntry>)> {
    let sysmd = ctx.sysmd();
    let raw_stores = sysmd.list_stores().await?;
    let groups = futures::future::try_join_all(raw_stores.iter().map(|store| {
        let sysmd = &sysmd;
        async move {
            let groups = sysmd.list_groups_in_store(store.store_id).await?;
            futures::future::try_join_all(groups.into_iter().map(|group| async move {
                let replicas = sysmd
                    .list_replicas_in_group(store.store_id, group.group_id)
                    .await?
                    .into_iter()
                    .map(|replica| ReplicaEntry {
                        replica_id: replica.replica_id,
                        node_id: replica.node_id,
                    })
                    .collect();
                Ok::<_, Error>(GroupEntry {
                    store_id: store.store_id,
                    group_id: group.group_id,
                    replicas,
                })
            }))
            .await
        }
    }))
    .await?
    .into_iter()
    .flatten()
    .collect();
    let stores = raw_stores
        .into_iter()
        .map(|store| StoreEntry {
            store_id: store.store_id,
            nodes: store.node_ids,
        })
        .collect();
    Ok((stores, groups))
}

async fn disk_topology(
    ctx: &OpContext,
    nodes: &[NodeEntry],
) -> Result<(Vec<DiskGroupEntry>, Vec<DiskEntry>)> {
    let groups = futures::future::try_join_all(nodes.iter().map(|node| async move {
        let groups = hardware::list_disk_groups_from_group0(ctx, node.id).await?;
        futures::future::try_join_all(groups.into_iter().map(|group| async move {
            let disks = hardware::list_disks_from_group0(ctx, node.id, group.id).await?;
            Ok::<_, Error>((group, disks))
        }))
        .await
    }))
    .await?;
    let mut disk_groups = Vec::new();
    let mut disks = Vec::new();
    for (group, group_disks) in groups.into_iter().flatten() {
        disk_groups.push(group);
        disks.extend(group_disks);
    }
    Ok((disk_groups, disks))
}
