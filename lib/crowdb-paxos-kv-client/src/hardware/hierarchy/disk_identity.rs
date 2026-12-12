// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Reserve before Rack mutation so concurrent nodes cannot publish one disk ID.
use super::{mutation, HardwareClient};
use crate::{Error, GetOutcome, ReadMode, Result};
use crowdb_protocol::{disk_storage::DiskIdReservation, key::DiskKey};

impl HardwareClient {
    /// Where the id of a disk is reserved: the node and the disk group it
    /// was admitted to. The reservation outlives the removal of the disk.
    ///
    /// # Errors
    /// Returns a read error, or a reservation that does not validate.
    pub async fn disk_location(&self, disk_id: &crowdb_protocol::common::DiskId) -> Result<Option<DiskKey>> {
        let path = DiskIdReservation::key_for(disk_id);
        let GetOutcome::Found { value, .. } = self
            .kv
            .get(0, 0, path.as_bytes(), ReadMode::Linearizable, None)
            .await?
        else {
            return Ok(None);
        };
        let reservation: DiskIdReservation = mutation::decode(&path, &value)?;
        reservation
            .validate()
            .map(Some)
            .map_err(|error| Error::Server(error.into()))
    }

    /// Reserve an ID at one immutable location, across independent Rack updates.
    /// Reservations never authorize membership or release on Remove. A rejected
    /// or interrupted admission may leave only its identity reservation.
    ///
    /// # Errors
    /// Rejects IDs retained at another location, unsupported reservations. Same-location retries are read-only.
    pub async fn reserve_disk_id(&self, key: &DiskKey) -> Result<()> {
        let path = DiskIdReservation::key_for(&key.disk_id);
        let expected = DiskIdReservation::new(key);
        for _ in 0..10 {
            if let GetOutcome::Found { value, .. } = self
                .kv
                .get(0, 0, path.as_bytes(), ReadMode::Linearizable, None)
                .await?
            {
                let current: DiskIdReservation = mutation::decode(&path, &value)?;
                let placement = current.validate().map_err(|error| Error::Server(error.into()))?;
                if current != expected || placement != *key {
                    return Err(Error::Server(
                        "disk ID is already reserved at another physical location".into(),
                    ));
                }
                return Ok(());
            }
            let value = serde_json::to_vec(&expected).map_err(|error| Error::Server(error.to_string()))?;
            match self.kv.put_cas(0, 0, path.as_bytes(), &value, 0).await {
                Ok(_) => return Ok(()),
                Err(Error::CasFailed { .. } | Error::CasBusy | Error::OutcomeUnknown) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::OutcomeUnknown)
    }
}
