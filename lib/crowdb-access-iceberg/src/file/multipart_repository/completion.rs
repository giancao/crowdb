use crate::catalog::CatalogError;
use crate::error::ValidationError;
use crate::file::{
    AssemblyProgress, MultipartCompletion, MultipartPhase, MultipartSelection, MultipartSession,
};
use crate::operation::PayloadStore;

use super::{check_live, increment, MultipartMutation, MultipartRepository};

impl MultipartRepository {
    /// Loads the durable Complete selection, including any streamed part snapshots.
    /// # Errors
    /// Rejects missing, corrupt or foreign selection payloads.
    pub async fn load_selection(
        &self,
        session: &MultipartSession,
    ) -> Result<MultipartSelection, CatalogError> {
        session.validate()?;
        let completion = session.completion.as_ref().ok_or(ValidationError::Record)?;
        let bytes = PayloadStore::new(self.store.clone())
            .get(&completion.selection)
            .await?;
        let selection = MultipartSelection::decode(&bytes)?;
        if selection.count() != completion.selected_parts {
            return Err(ValidationError::Record.into());
        }
        Ok(selection)
    }

    /// Freezes a caller-selected stream descriptors and their revisions.
    /// # Errors
    /// Rejects expired sessions, unresolved mutations and invalid selection bounds.
    pub async fn freeze_completion(
        &self,
        session: &MultipartSession,
        selection: &MultipartSelection,
        now_ms: u64,
    ) -> Result<MultipartMutation<()>, CatalogError> {
        session.validate()?;
        check_live(session, now_ms)?;
        if session.phase != MultipartPhase::Open {
            return Err(CatalogError::Conflict);
        }
        if selection
            .parts()
            .iter()
            .any(|part| part.number > session.limits.max_parts)
        {
            return Err(ValidationError::Record.into());
        }
        let mut next = increment(session)?;
        let current = self.load(session.context, session.upload).await?;
        if current.as_ref() != Some(session) {
            return Ok(MultipartMutation::Conflict(current));
        }
        let reference = PayloadStore::new(self.store.clone())
            .put(session.context.catalog, session.upload, &selection.encode())
            .await?;
        next.phase = MultipartPhase::Completing;
        next.completion = Some(MultipartCompletion {
            progress: AssemblyProgress {
                selection: reference.digest,
                next_part: 0,

                completed_bytes: 0,
            },
            selection: reference,
            selected_parts: selection.count(),
            publication: None,
        });
        self.exchange_state(session, &next, ()).await
    }
}
