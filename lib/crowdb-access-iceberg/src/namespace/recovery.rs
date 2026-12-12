use std::sync::Arc;

use crowdb_chunk_kv_client::MultiScanContinuation;

use crate::catalog::CatalogError;
use crate::key::OperationId;

use super::{NamespaceCreator, NamespaceRecoveryStore};

pub struct NamespaceRecovery {
    pub(super) creator: NamespaceCreator,
    pub(super) store: Arc<dyn NamespaceRecoveryStore>,
}

#[derive(Debug)]
pub struct NamespaceRecoveryPage {
    pub continuation: Option<MultiScanContinuation>,
    pub completed: usize,
    pub deferred: usize,
    pub failures: Vec<(OperationId, CatalogError)>,
}

impl NamespaceRecovery {
    #[must_use]
    pub fn new<Store: NamespaceRecoveryStore + 'static>(store: Arc<Store>) -> Self {
        Self {
            creator: NamespaceCreator::new(store.clone()),
            store,
        }
    }
}
