// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! One dial per peer endpoint at a time.

use std::collections::HashMap;
use std::sync::Arc;

use arc_swap::ArcSwap;
use tokio::sync::watch;

/// The peer endpoints a transport is dialing.
///
/// A call that finds no connection while another call dials the same endpoint
/// waits for that dial and uses its connections. Two groups dialed side by
/// side replace one another, and closing the replaced group cuts off the
/// requests the peer has already started on it.
#[derive(Default)]
pub struct PeerDials {
    current: ArcSwap<HashMap<String, watch::Receiver<()>>>,
}

/// The right to dial one endpoint. Dropping it lets the waiting calls go on.
pub struct PeerDial<'a> {
    dials: &'a PeerDials,
    endpoint: String,
    _finished: watch::Sender<()>,
}

impl PeerDials {
    /// Claims the dial of `endpoint`.
    ///
    /// # Errors
    /// Another call holds it: `changed()` on the returned signal completes
    /// once that call has given the dial up, whether it connected or not.
    pub fn begin(&self, endpoint: &str) -> Result<PeerDial<'_>, watch::Receiver<()>> {
        let (finished, signal) = watch::channel(());
        let mut held = None;
        self.current.rcu(|current| {
            held = current.get(endpoint).cloned();
            if held.is_some() {
                return Arc::clone(current);
            }
            let mut next = HashMap::clone(current);
            next.insert(endpoint.to_owned(), signal.clone());
            Arc::new(next)
        });
        match held {
            Some(signal) => Err(signal),
            None => Ok(PeerDial {
                dials: self,
                endpoint: endpoint.to_owned(),
                _finished: finished,
            }),
        }
    }
}

impl Drop for PeerDial<'_> {
    fn drop(&mut self) {
        // A call that arrives from here on starts a dial of its own; the ones
        // already waiting wake when the sender goes with this guard.
        self.dials.current.rcu(|current| {
            let mut next = HashMap::clone(current);
            next.remove(&self.endpoint);
            Arc::new(next)
        });
    }
}
