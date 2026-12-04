// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! HTTP client for `crowdb-paxos-kv-server`'s management API.
//!
//! Endpoints used in C1: `/health`, `/topology`. Other endpoints are
//! exposed as additional methods so later phases (`store add`, etc.) can
//! reuse the same client.

use std::time::Duration;

use crowdb_protocol::mgmt::{
    HealthResponse as HealthInfo, MetricsResponse, StoreStatus as StoreView, TopologyResponse, WipeResult,
};

use super::{log_ops_http, Error, Result};

/// How long one request waits for a persistent flush before the caller
/// looks at the replica's state again. It is not a deadline for the round.
const PERSISTENT_FLUSH_WAIT: Duration = Duration::from_secs(60);

/// Thin wrapper around a `reqwest::Client` bound to one `crowdb-paxos-kv-server`
/// management base URL (e.g. `http://127.0.0.1:10135`).
#[derive(Debug, Clone)]
pub struct ServerClient {
    base_url: String,
    inner: reqwest::Client,
}

impl ServerClient {
    /// The endpoint a peer reaches `endpoint` at: a listen address that
    /// names no host takes the host of this management address.
    ///
    /// # Errors
    /// Fails when the management address has no host.
    pub fn resolve_rpc_endpoint(&self, endpoint: &str) -> Result<String> {
        let endpoint = endpoint
            .strip_prefix("http://")
            .or_else(|| endpoint.strip_prefix("https://"))
            .unwrap_or(endpoint);
        let Ok(address) = endpoint.parse::<std::net::SocketAddr>() else {
            return Ok(endpoint.to_owned());
        };
        if !address.ip().is_unspecified() {
            return Ok(endpoint.to_owned());
        }
        let origin = reqwest::Url::parse(&self.base_url).map_err(|error| Error::Config(error.to_string()))?;
        let host = origin
            .host_str()
            .ok_or_else(|| Error::Config("missing management host".into()))?
            .trim_matches(['[', ']']);
        Ok(if host.contains(':') {
            format!("[{host}]:{}", address.port())
        } else {
            format!("{host}:{}", address.port())
        })
    }

    /// Build a new client. `base_url` may include or omit a trailing slash.
    ///
    /// # Errors
    /// Fails if the underlying `reqwest::Client` cannot be constructed.
    pub fn new(base_url: impl Into<String>) -> Result<Self> {
        Self::with_builder(
            base_url.into(),
            reqwest::Client::builder().timeout(Duration::from_secs(5)),
        )
    }

    /// Root verification and journal recovery may outlive a topology request.
    /// Bound connection establishment and wait for the operation's actual result.
    ///
    /// # Errors
    /// Returns the transport construction error.
    pub fn for_root_maintenance(base_url: String) -> Result<Self> {
        Self::with_builder(
            base_url,
            reqwest::Client::builder().connect_timeout(Duration::from_secs(5)),
        )
    }

    fn with_builder(mut base: String, builder: reqwest::ClientBuilder) -> Result<Self> {
        while base.ends_with('/') {
            base.pop();
        }
        let inner = builder.build().map_err(|e| Error::UpstreamRpc {
            node_id: base.clone(),
            status: format!("client build failed: {e}"),
        })?;
        Ok(Self {
            base_url: base,
            inner,
        })
    }

    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Borrow the underlying `reqwest::Client`. Used by sibling modules
    /// (e.g. `crate::mgmt`) to issue POST/DELETE requests without
    /// reinstantiating a client.
    #[must_use]
    pub(crate) fn inner(&self) -> &reqwest::Client {
        &self.inner
    }

    /// `GET /health`.
    ///
    /// # Errors
    /// Returns `Error::UpstreamRpc` for transport / decode failures.
    pub async fn health(&self) -> Result<HealthInfo> {
        self.get_json("/health").await
    }

    /// `GET /topology`. Resolve wildcard store listeners against the
    /// reporting management origin before callers cache them. Explicit peer
    /// endpoints retain their advertised addresses.
    ///
    /// # Errors
    /// Returns `Error::UpstreamRpc` for transport / decode failures.
    pub async fn topology(&self) -> Result<Vec<StoreView>> {
        let mut resp: TopologyResponse = self.get_json("/topology").await?;
        for store in &mut resp.stores {
            if let Some(endpoint) = &store.listen_addr {
                store.listen_addr = Some(self.resolve_rpc_endpoint(endpoint)?);
            }
        }
        Ok(resp.stores)
    }

    /// `GET /metrics?prefix=...`. Returns a structured snapshot of the
    /// server's registry metrics. `prefix` filters by metric name; pass
    /// an empty string for all metrics.
    ///
    /// # Errors
    /// Returns `Error::UpstreamRpc` for transport / decode failures.
    pub async fn metrics(&self, prefix: &str) -> Result<MetricsResponse> {
        let path = if prefix.is_empty() {
            "/metrics".to_string()
        } else {
            let mut q = form_urlencoded::Serializer::new(String::from("/metrics?"));
            q.append_pair("prefix", prefix);
            q.finish()
        };
        self.get_json(&path).await
    }

    /// `POST /stores/{sid}/groups/{gid}/flush` — drain the local
    /// replica's L0 memtable into L1 on this node. Used by the bench's
    /// `--flush-after-prepopulate` flag and as an admin drain.
    ///
    /// With `persistent` the node runs one flush with persistent and
    /// answers when it has ended. How long that takes follows the Tree's
    /// dirty pages, so the request waits [`PERSISTENT_FLUSH_WAIT`] instead
    /// of the client's default timeout. The round goes on at the node when
    /// this client stops waiting.
    ///
    /// Returns the replica's durable slot, or `None` when a persistent
    /// round had not ended within the wait.
    ///
    /// # Errors
    /// Returns `Error::UpstreamRpc` for transport failures or a non-2xx
    /// response (e.g. 404 when the store/group is not hosted here, 503
    /// when the round failed).
    pub async fn flush(&self, store_id: u64, group_id: u64, persistent: bool) -> Result<Option<u64>> {
        let path = format!("/stores/{store_id}/groups/{group_id}/flush");
        let url = format!("{}{path}", self.base_url);
        let cid = crate::corr_id::current_or_new();
        let started = std::time::Instant::now();
        let mut request = self
            .inner
            .post(&url)
            .header(crate::corr_id::HEADER, &cid)
            .json(&crowdb_protocol::mgmt::FlushRequest { persistent });
        if persistent {
            request = request.timeout(PERSISTENT_FLUSH_WAIT);
        }
        let resp = match request.send().await {
            Ok(resp) => resp,
            Err(e) => {
                log_ops_http(
                    &cid,
                    "POST",
                    &url,
                    0,
                    started.elapsed().as_millis(),
                    Some(&format!("transport error: {e}")),
                );
                if persistent && e.is_timeout() {
                    return Ok(None);
                }
                return Err(Error::UpstreamRpc {
                    node_id: self.base_url.clone(),
                    status: format!("POST {path}: {e}"),
                });
            }
        };
        let status = resp.status();
        log_ops_http(
            &cid,
            "POST",
            &url,
            status.as_u16(),
            started.elapsed().as_millis(),
            None,
        );
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(Error::UpstreamRpc {
                node_id: self.base_url.clone(),
                status: format!("POST {path}: HTTP {status}: {text}"),
            });
        }
        let result = resp
            .json::<crowdb_protocol::mgmt::FlushResult>()
            .await
            .map_err(|e| Error::UpstreamRpc {
                node_id: self.base_url.clone(),
                status: format!("POST {path}: decode: {e}"),
            })?;
        Ok(Some(result.durable_slot))
    }

    /// `POST /stores/{sid}/groups/{gid}/wipe-user-data` — drop and
    /// recreate the WAL + engine user data for the group on this node.
    /// Used by `bench kv clean` to reset a cluster between write
    /// sub-tests without a full redeploy.
    ///
    /// # Errors
    /// Returns `Error::UpstreamRpc` for transport failures or a non-2xx
    /// response.
    pub async fn wipe_user_data(&self, store_id: u64, group_id: u64) -> Result<WipeResult> {
        let path = format!("/stores/{store_id}/groups/{group_id}/wipe-user-data");
        let url = format!("{}{path}", self.base_url);
        let cid = crate::corr_id::current_or_new();
        let started = std::time::Instant::now();
        let resp = self
            .inner
            .post(&url)
            .header(crate::corr_id::HEADER, &cid)
            .send()
            .await
            .map_err(|e| {
                log_ops_http(
                    &cid,
                    "POST",
                    &url,
                    0,
                    started.elapsed().as_millis(),
                    Some(&format!("transport error: {e}")),
                );
                Error::UpstreamRpc {
                    node_id: self.base_url.clone(),
                    status: format!("POST {path}: {e}"),
                }
            })?;
        let status = resp.status();
        log_ops_http(
            &cid,
            "POST",
            &url,
            status.as_u16(),
            started.elapsed().as_millis(),
            None,
        );
        if !status.is_success() {
            return Err(Error::UpstreamRpc {
                node_id: self.base_url.clone(),
                status: format!("POST {path}: HTTP {status}"),
            });
        }
        resp.json::<WipeResult>().await.map_err(|e| Error::UpstreamRpc {
            node_id: self.base_url.clone(),
            status: format!("POST {path}: decode error: {e}"),
        })
    }

    pub(crate) async fn get_json<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let url = format!("{}{path}", self.base_url);
        let cid = crate::corr_id::current_or_new();
        let started = std::time::Instant::now();
        let resp = self
            .inner
            .get(&url)
            .header(crate::corr_id::HEADER, &cid)
            .send()
            .await
            .map_err(|e| {
                log_ops_http(
                    &cid,
                    "GET",
                    &url,
                    0,
                    started.elapsed().as_millis(),
                    Some(&format!("transport error: {e}")),
                );
                Error::UpstreamRpc {
                    node_id: self.base_url.clone(),
                    status: format!("GET {path}: {e}"),
                }
            })?;
        let status = resp.status();
        log_ops_http(
            &cid,
            "GET",
            &url,
            status.as_u16(),
            started.elapsed().as_millis(),
            None,
        );
        if !status.is_success() {
            return Err(Error::UpstreamRpc {
                node_id: self.base_url.clone(),
                status: format!("GET {path}: HTTP {status}"),
            });
        }
        resp.json::<T>().await.map_err(|e| Error::UpstreamRpc {
            node_id: self.base_url.clone(),
            status: format!("GET {path}: decode: {e}"),
        })
    }
}
