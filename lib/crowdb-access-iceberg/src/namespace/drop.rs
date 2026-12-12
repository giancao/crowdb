use std::sync::Arc;

use crate::catalog::{CatalogContext, CatalogError};
use crate::operation::RequestIdentity;

use super::{NamespaceCreator, NamespaceIdentifier, NamespaceStore};

mod resource;

pub use resource::NamespaceDropOutcome;

#[derive(Clone, Debug)]
pub struct NamespaceDropRequest {
    pub context: CatalogContext,
    pub identity: RequestIdentity,
    pub principal: String,
    pub identifier: NamespaceIdentifier,
}

pub struct NamespaceDropper {
    pub(super) creator: NamespaceCreator,
}

impl NamespaceDropper {
    #[must_use]
    pub fn new<Store: NamespaceStore + 'static>(store: Arc<Store>) -> Self {
        Self {
            creator: NamespaceCreator::new(store),
        }
    }

    /// # Errors
    /// Rejects invalid requests and uncertain storage. Each call selects the current name.
    pub async fn drop_namespace(
        &self,
        request: &NamespaceDropRequest,
    ) -> Result<Option<NamespaceDropOutcome>, CatalogError> {
        self.drop_resource(request).await
    }
}
