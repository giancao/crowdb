// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Root retention through the native catalog and back into a Rust host.

use crowdb_tree_ffi::chunk::{CatalogFuture, RootCatalogObject, RootCatalogStore};
use crowdb_tree_ffi::{ChunkRootCatalog, CtError};
use std::sync::{Arc, Mutex};

/// A host that keeps a fixed set of generations and records what it is asked.
#[derive(Default)]
struct Retained {
    generations: Vec<u64>,
    /// Answers every list with these instead, whatever the cursor.
    answer: Option<Vec<u64>>,
    lists: Mutex<Vec<(u64, u64, u32)>>,
    reclaims: Mutex<Vec<(u64, u64)>>,
    /// Every call in the order the host received it.
    order: Mutex<Vec<String>>,
}

impl RootCatalogStore for Retained {
    fn supports_staging(&self) -> bool {
        true
    }
    fn load(&self, _: u64, _: RootCatalogObject) -> Result<Option<Vec<u8>>, CtError> {
        Err(CtError::NotSupported)
    }
    fn reclaim_before(&self, _: u64, _: u64) -> u64 {
        panic!("the native catalog used the synchronous callback");
    }
    fn reclaim_before_async(&self, tree: u64, generation: u64) -> CatalogFuture<'_, u64> {
        Box::pin(async move {
            self.order
                .lock()
                .unwrap()
                .push(format!("retire below {generation}"));
            self.reclaims.lock().unwrap().push((tree, generation));
            Ok(self.generations.iter().filter(|kept| **kept < generation).count() as u64)
        })
    }
    fn list_generations_async(&self, tree: u64, after: u64, limit: u32) -> CatalogFuture<'_, Vec<u64>> {
        Box::pin(async move {
            self.order.lock().unwrap().push(format!("list after {after}"));
            self.lists.lock().unwrap().push((tree, after, limit));
            if let Some(answer) = &self.answer {
                return Ok(answer.clone());
            }
            Ok(self
                .generations
                .iter()
                .copied()
                .filter(|kept| *kept > after)
                .take(limit as usize)
                .collect())
        })
    }
    fn pin_generation(&self, _: u64, _: u64, _: u64, _: u64) -> Result<(), CtError> {
        panic!("the native catalog used the synchronous pin");
    }
    fn pin_generation_async(&self, tree: u64, high: u64, low: u64, generation: u64) -> CatalogFuture<'_, ()> {
        Box::pin(async move {
            self.order
                .lock()
                .unwrap()
                .push(format!("pin {generation} of {tree} as {high}/{low}"));
            Ok(())
        })
    }
    fn unpin_generation_async(&self, tree: u64, high: u64, low: u64) -> CatalogFuture<'_, ()> {
        Box::pin(async move {
            self.order
                .lock()
                .unwrap()
                .push(format!("unpin {high}/{low} of {tree}"));
            Ok(())
        })
    }
}

/// A host that supports staging and nothing of retention.
struct NoRetention;

impl RootCatalogStore for NoRetention {
    fn supports_staging(&self) -> bool {
        true
    }
    fn load(&self, _: u64, _: RootCatalogObject) -> Result<Option<Vec<u8>>, CtError> {
        Err(CtError::NotSupported)
    }
}

fn open(store: Retained) -> (Arc<Retained>, ChunkRootCatalog) {
    let store = Arc::new(store);
    let catalog = ChunkRootCatalog::open_callback(store.clone()).unwrap();
    (store, catalog)
}

#[tokio::test(flavor = "current_thread")]
async fn the_native_catalog_lists_the_hosts_generations_page_by_page() {
    // The last value has eight different bytes: a byte order that differed
    // between the two sides would not survive the trip.
    let wide = 0x0102_0304_0506_0708;
    let (store, catalog) = open(Retained {
        generations: vec![3, 4, 9, wide],
        ..Retained::default()
    });

    assert_eq!(catalog.retained_generations(42, 0, 2).await, Ok(vec![3, 4]));
    assert_eq!(catalog.retained_generations(42, 4, 2).await, Ok(vec![9, wide]));
    assert_eq!(catalog.retained_generations(42, wide, 2).await, Ok(vec![]));
    assert_eq!(catalog.retained_generations(42, 3, 8).await, Ok(vec![4, 9, wide]));

    assert_eq!(
        *store.lists.lock().unwrap(),
        vec![(42, 0, 2), (42, 4, 2), (42, wide, 2), (42, 3, 8)]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_host_answer_that_breaks_the_order_the_cursor_or_the_limit_is_corruption() {
    for answer in [vec![5, 4], vec![4, 4], vec![3], vec![4, 5, 6]] {
        let (_, catalog) = open(Retained {
            answer: Some(answer),
            ..Retained::default()
        });
        assert_eq!(
            catalog.retained_generations(42, 3, 2).await,
            Err(CtError::Corruption)
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_list_outside_the_bounds_is_rejected_before_it_reaches_the_host() {
    let (store, catalog) = open(Retained::default());
    assert_eq!(
        catalog.retained_generations(42, 0, 0).await,
        Err(CtError::InvalidArgument)
    );
    assert_eq!(
        catalog.retained_generations(42, 0, 257).await,
        Err(CtError::InvalidArgument)
    );
    assert_eq!(
        catalog.retained_generations(0, 0, 1).await,
        Err(CtError::InvalidArgument)
    );
    assert!(store.lists.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn the_native_catalog_passes_the_request_and_the_retired_count() {
    let (store, catalog) = open(Retained {
        generations: vec![3, 4, 9],
        ..Retained::default()
    });
    assert_eq!(catalog.retire_roots_before(42, 9).await, Ok(2));
    assert_eq!(*store.reclaims.lock().unwrap(), vec![(42, 9)]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_host_without_retention_answers_not_supported() {
    let catalog = ChunkRootCatalog::open_callback(Arc::new(NoRetention)).unwrap();
    assert_eq!(
        catalog.retained_generations(42, 0, 4).await,
        Err(CtError::NotSupported)
    );
    assert_eq!(
        catalog.retire_roots_before(42, 9).await,
        Err(CtError::NotSupported)
    );
}

/// The start and the end of a collection round, as the Tree runs them,
/// through the native catalog and back into the host.
#[tokio::test(flavor = "current_thread")]
async fn a_round_retires_lists_and_pins_the_oldest_and_its_end_releases_the_pin() {
    let (store, catalog) = open(Retained {
        generations: vec![3, 4, 9],
        ..Retained::default()
    });
    let roots = catalog.retain_roots(42, 9, (70, 80)).await.unwrap();
    assert_eq!(roots.retired, 2);
    assert_eq!(roots.generations, vec![3, 4, 9]);
    assert!(roots.pinned);
    catalog.release_roots(42, (70, 80)).await.unwrap();
    assert_eq!(
        *store.order.lock().unwrap(),
        vec![
            "unpin 70/80 of 42",
            "retire below 9",
            "list after 0",
            "pin 3 of 42 as 70/80",
            "unpin 70/80 of 42"
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_round_on_a_host_that_keeps_nothing_takes_no_pin() {
    let (store, catalog) = open(Retained::default());
    let roots = catalog.retain_roots(42, 9, (70, 80)).await.unwrap();
    assert_eq!(roots.retired, 0);
    assert!(roots.generations.is_empty());
    assert!(!roots.pinned);
    assert_eq!(
        *store.order.lock().unwrap(),
        vec!["unpin 70/80 of 42", "retire below 9", "list after 0"]
    );
}
