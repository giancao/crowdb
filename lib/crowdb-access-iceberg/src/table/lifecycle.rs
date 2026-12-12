use crate::{
    catalog::{CatalogContext, CatalogError, CatalogStore},
    namespace::{NamespaceIdentifier, NamespaceRepository, NamespaceStore},
    operation::RequestIdentity,
};
use std::sync::Arc;

mod drop;
mod operation;
mod preparation;

pub use operation::TablePurgeTask;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TableLifecycleAction {
    Drop {
        purge_requested: bool,
    },
    Rename {
        namespace: NamespaceIdentifier,
        name: String,
    },
}

#[derive(Clone, Debug)]
pub struct TableLifecycleRequest {
    pub context: CatalogContext,
    pub identity: RequestIdentity,
    pub principal: String,
    pub namespace: NamespaceIdentifier,
    pub name: String,
    pub action: TableLifecycleAction,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableLifecycleOutcome {
    pub status: u16,
    pub body: Vec<u8>,
}

pub struct TableLifecycles {
    store: Arc<dyn CatalogStore>,
    names: Arc<dyn NamespaceStore>,
    namespaces: NamespaceRepository,
}

impl TableLifecycles {
    #[must_use]
    pub fn new<Store: NamespaceStore + 'static>(store: Arc<Store>) -> Self {
        Self::from_parts(store.clone(), store)
    }

    pub(crate) fn from_parts(store: Arc<dyn CatalogStore>, names: Arc<dyn NamespaceStore>) -> Self {
        Self {
            namespaces: NamespaceRepository::from_parts(store.clone(), names.clone()),
            store,
            names,
        }
    }

    /// # Errors
    /// Rejects invalid requests, retired catalogs and uncertain storage outcomes.
    pub async fn execute(
        &self,
        request: &TableLifecycleRequest,
    ) -> Result<TableLifecycleOutcome, CatalogError> {
        preparation::validate(request)?;
        if matches!(request.action, TableLifecycleAction::Rename { .. }) {
            let status = super::TableRenames::from_parts(self.store.clone(), self.names.clone())
                .execute(request)
                .await?;
            return TableLifecycleOutcome::new(status);
        }
        TableLifecycleOutcome::new(self.drop_current(request).await?)
    }
}

impl TableLifecycleOutcome {
    fn new(status: u16) -> Result<Self, CatalogError> {
        let body = if status == 204 {
            Vec::new()
        } else {
            let kind = if status == 404 {
                "NoSuchTableException"
            } else {
                "CommitFailedException"
            };
            serde_json::to_vec(&serde_json::json!({"error": {"code": status, "type": kind,
                "message": "Table lifecycle target conflicts with current authority"}}))
            .map_err(|_| crate::error::ValidationError::Record)?
        };
        Ok(Self { status, body })
    }
}
