use std::sync::Arc;

use crate::{
    AuthorityError, DatasetIdentity, DatasetReadRequest, DatasetReadResponse, DatasetReadService,
    DatasetScanRequest, DatasetScanResponse, ReadSurface,
};

#[derive(Debug, thiserror::Error)]
pub enum DatasetClientError {
    #[error(transparent)]
    Authority(#[from] AuthorityError),
    #[error(transparent)]
    Transport(#[from] crate::ReadTransportError),
}

/// Fat client facade for direct access to the same Dataset authority and
/// bounded transport. Storage routing remains inside the supplied authority.
pub struct DatasetDirectClient {
    service: Arc<DatasetReadService>,
}

#[allow(clippy::missing_errors_doc)]
impl DatasetDirectClient {
    #[must_use]
    pub fn new(service: Arc<DatasetReadService>) -> Self {
        Self { service }
    }

    pub async fn read(&self, request: DatasetReadRequest) -> Result<DatasetReadResponse, DatasetClientError> {
        Ok(self.service.read_surface(ReadSurface::Native, request).await?)
    }

    pub async fn scan(&self, request: DatasetScanRequest) -> Result<DatasetScanResponse, DatasetClientError> {
        Ok(self.service.scan_surface(ReadSurface::Native, request).await?)
    }

    #[must_use]
    pub fn identity(&self) -> &DatasetIdentity {
        self.service.identity()
    }
}
