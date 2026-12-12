use crate::catalog::{CasOutcome, CatalogContext, CatalogError};
use crate::error::ValidationError;
use crate::record::StorageRecord;

use super::{
    NamespaceAuthority, NamespaceIdentifier, NamespaceLifecycle, NamespaceRepository, PropertyChanges,
};

#[derive(Clone, Debug)]
pub struct NamespacePropertyRequest {
    pub context: CatalogContext,
    pub identifier: NamespaceIdentifier,
    pub changes: PropertyChanges,
}

impl NamespaceRepository {
    /// Applies one independent set of property changes to the current authority.
    /// Repeating a removal reports its current missing state rather than replaying
    /// an earlier response. No operation or response record is persisted.
    /// # Errors
    /// Rejects invalid changes, retired contexts, deletion races and storage failures.
    pub async fn update_properties(
        &self,
        request: &NamespacePropertyRequest,
    ) -> Result<Option<super::PropertyUpdate>, CatalogError> {
        request.changes.validate()?;
        let Some(mut authority) = self
            .settle_property_target(request.context, &request.identifier)
            .await?
        else {
            self.check_context(request.context).await?;
            return Ok(None);
        };
        let key = super::authority_key(authority.catalog, authority.namespace);
        let key_bytes = key.encode()?;
        for _ in 0..16 {
            if authority.lifecycle != NamespaceLifecycle::Ready {
                return Err(CatalogError::Conflict);
            }
            let update = authority.properties.apply(&request.changes)?;
            if update.properties == authority.properties {
                self.check_context(request.context).await?;
                return Ok(Some(update));
            }
            let expected = StorageRecord::NamespaceAuthority(Box::new(authority.clone())).encode()?;
            let mut next = authority.clone();
            next.properties = update.properties.clone();
            next.property_revision = next
                .property_revision
                .checked_add(1)
                .ok_or(ValidationError::GenerationExhausted)?;
            next.mutation_revision = next
                .mutation_revision
                .checked_add(1)
                .ok_or(ValidationError::GenerationExhausted)?;
            let value = StorageRecord::NamespaceAuthority(Box::new(next)).encode()?;
            match self
                .store
                .compare_exchange(
                    &key_bytes,
                    Some(&expected),
                    &value,
                    crate::operation::mutation_identity(&key_bytes, Some(&expected), &value),
                )
                .await?
            {
                CasOutcome::Applied(_) => {
                    self.check_context(request.context).await?;
                    return Ok(Some(update));
                }
                CasOutcome::Conflict(Some(observed)) => {
                    let observed = match StorageRecord::decode(&key, &observed.bytes)? {
                        StorageRecord::NamespaceAuthority(observed) => observed,
                        StorageRecord::RetiredNamespace { .. } => return Err(CatalogError::Conflict),
                        _ => return Err(ValidationError::Record.into()),
                    };
                    if observed.identifier != authority.identifier
                        || observed.name_epoch != authority.name_epoch
                        || observed.parent != authority.parent
                    {
                        return Err(CatalogError::Conflict);
                    }
                    authority = *observed;
                }
                CasOutcome::Conflict(None) => return Ok(None),
            }
        }
        Err(CatalogError::Busy)
    }

    async fn settle_property_target(
        &self,
        context: CatalogContext,
        identifier: &NamespaceIdentifier,
    ) -> Result<Option<NamespaceAuthority>, CatalogError> {
        self.check_context(context).await?;
        let mut selected = self.resolve(context, identifier).await?;
        if selected
            .as_ref()
            .is_some_and(|authority| authority.creating_child.is_some())
        {
            selected = Some(
                super::NamespaceCreator::help_creating_child(
                    self.store.clone(),
                    self.names.clone(),
                    context,
                    selected.ok_or(ValidationError::Record)?,
                    &mut 16,
                )
                .await?,
            );
        }
        if selected
            .as_ref()
            .is_some_and(|authority| authority.lifecycle == super::NamespaceLifecycle::Dropping)
        {
            let creator = super::NamespaceCreator {
                repository: self.clone(),
                names: self.names.clone(),
            };
            selected = Box::pin(super::NamespaceDropper { creator }.help_resource_drop(
                context,
                selected.ok_or(ValidationError::Record)?,
                &mut 16,
            ))
            .await?;
        }
        Ok(selected)
    }
}
