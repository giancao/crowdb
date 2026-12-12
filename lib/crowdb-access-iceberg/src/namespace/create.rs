use std::sync::Arc;

use crate::catalog::{CatalogContext, CatalogError};
use crate::operation::RequestIdentity;

use super::{NamespaceIdentifier, NamespaceProperties, NamespaceRepository, NamespaceStore};

mod resource;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NamespaceCreationOutcome {
    pub status: u16,
    pub body: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct NamespaceCreateRequest {
    pub context: CatalogContext,
    pub identity: RequestIdentity,
    pub principal: String,
    pub identifier: NamespaceIdentifier,
    pub properties: NamespaceProperties,
}

#[derive(Clone)]
pub struct NamespaceCreator {
    pub(super) repository: NamespaceRepository,
    pub(super) names: Arc<dyn NamespaceStore>,
}

impl NamespaceCreator {
    pub(crate) fn from_parts(
        store: Arc<dyn crate::catalog::CatalogStore>,
        names: Arc<dyn NamespaceStore>,
    ) -> Self {
        Self {
            repository: NamespaceRepository::from_parts(store, names.clone()),
            names,
        }
    }
    #[must_use]
    pub fn new<Store: NamespaceStore + 'static>(store: Arc<Store>) -> Self {
        Self {
            repository: NamespaceRepository::new(store.clone()),
            names: store,
        }
    }

    /// # Errors
    /// Rejects invalid input, missing parents and unavailable storage. Retries use current resources.
    pub async fn create(
        &self,
        request: &NamespaceCreateRequest,
    ) -> Result<NamespaceCreationOutcome, CatalogError> {
        self.create_resource(request).await
    }
}
