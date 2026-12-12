//! Stable catalog identity and capability contracts.

mod capability;
mod context;
mod deadline;
mod recovery;
mod repository;
mod root;
mod state;
mod storage;

pub use capability::{Capabilities, FormatAction, FormatSupport};
pub(crate) use context::check_context;
pub use deadline::ClearBounds;
pub use repository::{CatalogError, CatalogRepository, ManagementPrivilege};
pub use root::{ActiveCatalogRecord, RootState};
pub(crate) use state::validate_display_name;
pub use state::{CatalogAuthority, CatalogContext, CatalogLifecycle, CatalogStorageLayout, ClearTransition};
pub use storage::{
    CasOutcome, CatalogStore, CatalogStoreOperationCounts, CatalogStoreOperationMeter, RoutedCatalogStore,
    StoreError, StoredValue,
};
