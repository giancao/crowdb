//! Dataset HTTP listener. Framing and authentication live here; read
//! semantics are delegated to `crowdb-access-dataset`.

mod api;
mod cleanup;
use cleanup::start_cleanup;
mod models;

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use crowdb_access_dataset::{
    AuthorityError, ChunkKvDatasetStore, ChunkPayloadStorage, DatasetAuthority, DatasetReadService,
    DatasetUploads, UploadedChunkReader,
};
use crowdb_chunk_kv_client::{
    ChunkKvClient, ChunkKvRpcTransport, ClientConfig as ChunkKvConfig, Group0ChunkKvRangeCatalogSource,
};
use crowdb_paxos_kv_client::{ClientConfig as KvConfig, PaxosKvClient};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioExecutor;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as HttpServer;
use tokio::net::TcpListener;
use tokio::task::JoinSet;

const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type DatasetBody = http_body_util::combinators::UnsyncBoxBody<Bytes, BoxError>;

fn body(bytes: Bytes) -> DatasetBody {
    Full::new(bytes).map_err(|never| match never {}).boxed_unsync()
}

#[derive(Clone)]
pub struct DatasetHttpService {
    reads: Arc<DatasetReadService>,
    bearer: Option<Arc<str>>,
    request_timeout: Duration,
    api_admission: Arc<api::ApiAdmission>,
    uploads: Option<Arc<DatasetUploads>>,
}

impl DatasetHttpService {
    async fn handle(&self, request: Request<Incoming>) -> Response<DatasetBody> {
        if request.uri().path().starts_with("/api/dataset/") {
            self.handle_api(request).await
        } else {
            Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(body(Bytes::new()))
                .expect("static 404 response")
        }
    }

    fn authorized(&self, request: &Request<Incoming>) -> bool {
        let Some(expected) = &self.bearer else { return true };
        request
            .headers()
            .get(hyper::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .is_some_and(|value| value.as_bytes() == expected.as_bytes())
    }

    #[must_use]
    pub fn new(reads: Arc<DatasetReadService>, request_timeout: Duration) -> Self {
        Self {
            reads,
            bearer: None,
            request_timeout,
            api_admission: Arc::new(api::ApiAdmission::new(3)),
            uploads: None,
        }
    }

    /// Protects every Dataset route with one bearer token, including
    /// publication, reads, retention, reclamation, and cancellation.
    #[must_use]
    pub fn with_bearer(mut self, token: impl Into<Arc<str>>) -> Self {
        self.bearer = Some(token.into());
        self
    }

    /// Configures JSON control admission. Each request reserves an 8-MiB
    /// input and 8-MiB output window; zero disables new API admission.
    #[must_use]
    pub fn with_api_capacity(mut self, max_in_flight: usize) -> Self {
        self.api_admission = Arc::new(api::ApiAdmission::new(max_in_flight));
        self
    }

    #[must_use]
    pub fn with_uploads(mut self, uploads: Arc<DatasetUploads>) -> Self {
        self.uploads = Some(uploads);
        self
    }
}

fn status_for_authority(error: &AuthorityError) -> StatusCode {
    match error {
        AuthorityError::Invalid(_) => StatusCode::BAD_REQUEST,
        AuthorityError::AlreadyExists
        | AuthorityError::DatasetNotEmpty
        | AuthorityError::DatasetReplaced
        | AuthorityError::ParentConflict
        | AuthorityError::HeadConflict
        | AuthorityError::SnapshotHeadConflict { .. }
        | AuthorityError::CursorConflict
        | AuthorityError::ReclaimPending { .. }
        | AuthorityError::SnapshotProtected => StatusCode::CONFLICT,
        AuthorityError::NotFound | AuthorityError::SnapshotNotFound => StatusCode::NOT_FOUND,
        AuthorityError::AncestryCycle | AuthorityError::Corrupt | AuthorityError::Store(_) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

/// Runs Dataset as a standalone Access Server command.
///
/// # Errors
/// Returns configuration, Chunk-KV discovery, authentication, or listener
/// failures.
pub async fn run(arguments: Vec<String>) -> Result<(), BoxError> {
    run_with_shutdown(arguments, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

/// Runs Dataset with a caller-owned shutdown signal for combined processes.
///
/// # Errors
/// Returns configuration, Chunk-KV discovery, authentication, or listener
/// failures.
pub async fn run_with_shutdown(
    arguments: Vec<String>,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), BoxError> {
    let (access, arguments) = crate::config::load_args(arguments)?;
    run_configured(&access, &arguments, shutdown).await
}

/// Runs a listener using the process's validated startup configuration.
/// # Errors
/// Returns authentication, storage, argument, or listener failures.
pub async fn run_configured(
    access: &crate::config::AccessConfig,
    arguments: &[String],
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), BoxError> {
    if !arguments.is_empty() && arguments != ["serve"] {
        return Err("unexpected Dataset server arguments".into());
    }
    let bearer = crate::config::AccessSecrets::load(access.common.credentials_file.as_deref())?.dataset()?;
    let address = access
        .dataset
        .listen
        .clone()
        .unwrap_or_else(|| format!("127.0.0.1:{}", crowdb_protocol::ACCESS_SERVER_DATASET_HTTP_BASE));
    let _: std::net::SocketAddr = address.parse()?;
    let seeds = if access.common.management_seeds.is_empty() {
        std::env::var("CROWDB_MANAGEMENT_SEEDS")?
            .split(',')
            .map(str::trim)
            .filter(|seed| !seed.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>()
    } else {
        access.common.management_seeds.clone()
    };
    if seeds.is_empty() {
        return Err("one or more management seeds are required".into());
    }
    let control = Arc::new(PaxosKvClient::new(KvConfig::new(seeds.clone())));
    let source = Arc::new(Group0ChunkKvRangeCatalogSource::from_shared(Arc::clone(&control)));
    let chunk_config = ChunkKvConfig {
        catalog_refresh_interval_ms: access.common.route_refresh_interval_ms,
        ..Default::default()
    };
    let transport = Arc::new(ChunkKvRpcTransport::with_config(
        chunk_config.max_owner_connections,
        1,
        2,
        &access.common.chunk_kv_rpc,
    )?);
    let client = Arc::new(ChunkKvClient::new(chunk_config, source, transport)?);
    client.refresh_catalog().await?;
    let store = Arc::new(ChunkKvDatasetStore::new(client));
    let settings = &access.small_write;
    let large = access.dataset_large_write();
    large.client.validate()?;
    let chunks = connect_payloads(
        seeds,
        control,
        access.dataset.max_in_flight,
        access.dataset_small_write(),
        access.common.route_refresh_interval_ms,
    )
    .await?;
    let uploads = Arc::new(DatasetUploads::new(
        store.clone(),
        Arc::new(ChunkPayloadStorage::with_policy(
            chunks.clone(),
            large,
            settings.threshold_ratio,
        )),
    ));
    let authority = Arc::new(
        DatasetAuthority::with_chunk_reader(store, Arc::new(UploadedChunkReader::new((*uploads).clone())))
            .with_reclaim_grace_seconds(access.dataset.reclaim_grace_seconds),
    );
    let identity = crowdb_access_dataset::DatasetIdentity::new(
        crowdb_access_dataset::NamespacePath::root(),
        std::env::var("CROWDB_DATASET_NAME").unwrap_or_else(|_| "default".into()),
    )?;
    let reads = Arc::new(DatasetReadService::new(
        Arc::clone(&authority),
        identity,
        access.dataset.max_in_flight,
    )?);
    let mut service =
        DatasetHttpService::new(reads, Duration::from_secs(access.dataset.request_timeout_seconds))
            .with_api_capacity(access.dataset.max_in_flight)
            .with_uploads(Arc::clone(&uploads));
    service = service.with_bearer(Arc::<str>::from(bearer));
    let listener = TcpListener::bind(address).await?;
    let expiry = start_cleanup(authority, Some(uploads));
    let result = serve(listener, Arc::new(service), shutdown).await;
    expiry.abort();
    let _ = expiry.await;
    chunks.shutdown_small_writes().await?;
    result?;
    Ok(())
}

/// Starts the real bounded cleanup loop without opening a listener.
#[cfg(feature = "test-util")]
#[must_use]
pub fn start_dataset_cleanup_for_tests(
    authority: Arc<DatasetAuthority>,
    uploads: Option<Arc<DatasetUploads>>,
) -> tokio::task::JoinHandle<()> {
    start_cleanup(authority, uploads)
}

async fn connect_payloads(
    seeds: Vec<String>,
    control: Arc<PaxosKvClient>,
    capacity: usize,
    mut small_write: crowdb_chunk_client::SmallWritePolicy,
    refresh_ms: std::num::NonZeroU64,
) -> Result<crowdb_chunk_client::ChunkIoClient, BoxError> {
    use crowdb_chunk_client::{ChunkIoClient, ChunkIoClientConfig};
    small_write.max_pipelines = capacity.clamp(1, 8);
    small_write.memory_budget = 128 * 1024 * 1024;
    Ok(ChunkIoClient::connect_with_route_refresh(
        ChunkIoClientConfig {
            management_seeds: seeds,
            diskio_connections_per_endpoint: 4,
            diskio_rpc_workers: 2,
            small_write,
        },
        control,
        crowdb_chunk_client::ChunkReadPolicy::default(),
        None,
        refresh_ms,
    )
    .await?)
}

/// Runs the Dataset listener until shutdown resolves.
///
/// # Errors
/// Returns listener or connection acceptance failures.
pub async fn serve(
    listener: TcpListener,
    service: Arc<DatasetHttpService>,
    shutdown: impl std::future::Future<Output = ()>,
) -> std::io::Result<()> {
    tokio::pin!(shutdown);
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept(), if connections.len() < 128 => {
                let (stream, _) = accepted?;
                let service = Arc::clone(&service);
                connections.spawn(async move {
                    let handler = service_fn(move |request| {
                        let service = Arc::clone(&service);
                        async move { Ok::<_, Infallible>(service.handle(request).await) }
                    });
                    let mut server = HttpServer::new(TokioExecutor::new());
                    server.http1().keep_alive(true)
                        .timer(TokioTimer::new())
                        .header_read_timeout(Duration::from_secs(30));
                    let _ = server.serve_connection(TokioIo::new(stream), handler).await;
                });
            }
        }
    }
    drop(listener);
    if tokio::time::timeout(Duration::from_secs(10), async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
    Ok(())
}

fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |value| value.as_secs())
}
