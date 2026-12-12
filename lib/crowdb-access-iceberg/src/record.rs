//! Bounded, versioned `FlatBuffer` storage records, separate from REST models.

mod authority;
mod envelope;
mod file;
mod gc;
mod gc_key;
mod gc_node;
mod management;
mod multipart;
mod namespace;
mod payload;
mod root;
mod storage_key;
mod table;
mod table_lifecycle;
mod write_intent;

pub use envelope::{StorageRecord, MAX_RECORD_BYTES};
pub use storage_key::StorageRecordKey;
