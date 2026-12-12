//! Multipart namespace identity and bounded authority properties.

mod authority;
mod create;
mod drop;
mod identifier;
mod key;
mod list;
mod list_token;
mod properties;
mod recovery;
mod recovery_scan;
mod rename;
mod repair;
mod repository;
mod retirement;
mod storage;
mod update;

pub use authority::{NamespaceAuthority, NamespaceLifecycle, NamespaceMapping, NamespaceMappingState};
pub use create::{NamespaceCreateRequest, NamespaceCreationOutcome, NamespaceCreator};
pub use drop::{NamespaceDropOutcome, NamespaceDropRequest, NamespaceDropper};
pub use identifier::{NamespaceIdentifier, MAX_IDENTIFIER_BYTES, MAX_NAMESPACE_LEVELS};
pub use key::{authority_key, child_range, name_key};
pub use list::{NamespaceListPage, NamespaceLister};
pub use properties::{NamespaceProperties, PropertyChanges, PropertyUpdate, MAX_PROPERTIES};
pub use recovery::{NamespaceRecovery, NamespaceRecoveryPage};
pub use recovery_scan::{NamespaceRecoveryScan, NamespaceRecoveryStore};
pub use rename::NamespaceRename;
pub use repository::NamespaceRepository;
pub(crate) use retirement::{retire_absent_namespace, retire_namespace_slot, NamespaceSlot};
pub use storage::{ChildScan, NamespaceStore};
pub use update::NamespacePropertyRequest;
