#[path = "common/iceberg_file_blocks.rs"]
#[allow(dead_code)]
mod blocks;
#[path = "common/iceberg_store.rs"]
mod common;
#[path = "common/iceberg_table_http.rs"]
#[allow(dead_code)]
mod fixture;

use crowdb_access_iceberg::{
    catalog::{CatalogRepository, CatalogStore, ClearBounds},
    file::{FileGrantIssuer, FileOperation, TableLocation},
    operation::mutation_identity,
    record::StorageRecord,
    table::storage_head_key,
    wire::BearerAuthenticator,
};
use fixture::TestTableHttp;
use reqwest::Method;
use serde_json::{json, Value};

#[tokio::test]
async fn credential_refresh_requires_selected_version_read_capability() {
    let fixture = TestTableHttp::vending_with_capabilities(0x0033).await;
    fixture.install("events").await;
    let path = "/v1/namespaces/analytics/tables/events/credentials";
    assert_eq!(fixture.request(Method::GET, path, "r", None).await.status(), 406);
    let repository = CatalogRepository::new(fixture.store.clone(), ClearBounds::default()).unwrap();
    common::activate_bits(&repository, 0x3fff).await;
    assert_eq!(fixture.request(Method::GET, path, "r", None).await.status(), 200);
    fixture.finish().await;
}

#[tokio::test]
async fn read_only_format_profile_never_vends_file_mutation_permission() {
    let fixture = TestTableHttp::vending_with_capabilities(0x0300).await;
    fixture.install("events").await;
    let path = "/v1/namespaces/analytics/tables/events/credentials";
    let response = fixture.request(Method::GET, path, "w", None).await;
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    let config = &body["storage-credentials"][0]["config"];
    let authentication =
        BearerAuthenticator::new(&"r".repeat(32), &"w".repeat(32), &"m".repeat(32), &"c".repeat(32)).unwrap();
    let issuer = FileGrantIssuer::new(authentication.namespace_token_key(), 1_800_000).unwrap();
    let now = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let grant = issuer
        .verify(
            config["s3.access-key-id"].as_str().unwrap(),
            config["s3.session-token"].as_str().unwrap(),
            fixture.context,
            now,
        )
        .unwrap();
    assert!(grant.grant().operations.allows(FileOperation::Get));
    assert!(!grant.grant().operations.allows(FileOperation::Put));
    let repository = CatalogRepository::new(fixture.store.clone(), ClearBounds::default()).unwrap();
    common::activate_bits(&repository, 0x3fff).await;
    let response = fixture.request(Method::GET, path, "w", None).await;
    assert_eq!(response.status(), 200);
    let body: Value = response.json().await.unwrap();
    let config = &body["storage-credentials"][0]["config"];
    let now = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let grant = issuer
        .verify(
            config["s3.access-key-id"].as_str().unwrap(),
            config["s3.session-token"].as_str().unwrap(),
            fixture.context,
            now,
        )
        .unwrap();
    assert!(grant.grant().operations.allows(FileOperation::Put));
    fixture.finish().await;
}

async fn draft(fixture: &TestTableHttp) -> Value {
    let response = fixture
        .post(
            "/v1/namespaces/analytics/tables",
            "w",
            None,
            &json!({"name":"events","stage-create":true,"schema":{"type":"struct","fields":[]}}),
        )
        .await;
    let status = response.status();
    let bytes = response.bytes().await.unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&bytes));
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn unpublished_credentials_reject_a_storage_layout_different_from_catalog_authority() {
    let fixture = TestTableHttp::vending().await;
    let repository = CatalogRepository::new(fixture.store.clone(), ClearBounds::default()).unwrap();
    assert_eq!(
        repository.status().await.unwrap().1.storage_layout,
        crowdb_access_iceberg::catalog::CatalogStorageLayout::Native
    );
    let staged = draft(&fixture).await;
    let path = staged["config"]["client.refresh-credentials-endpoint"]
        .as_str()
        .unwrap();
    let (route, query) = path.split_once('?').unwrap();
    let wrong = format!(
        "{route}?{}",
        query
            .split('&')
            .filter(|field| !field.starts_with("storage-namespace-id="))
            .collect::<Vec<_>>()
            .join("&")
    );
    assert_ne!(wrong, path);
    assert_eq!(fixture.request(Method::GET, path, "w", None).await.status(), 200);
    let response = fixture.request(Method::GET, &wrong, "w", None).await;
    let status = response.status();
    let body = response.text().await.unwrap();
    assert_eq!(status, 404, "{body}");
    fixture.finish().await;
}

#[tokio::test]
async fn client_prepared_tables_refresh_from_complete_identity_without_a_retained_draft() {
    let fixture = TestTableHttp::vending().await;
    let auth =
        BearerAuthenticator::new(&"r".repeat(32), &"w".repeat(32), &"m".repeat(32), &"c".repeat(32)).unwrap();
    let issuer = FileGrantIssuer::new(auth.namespace_token_key(), 1_800_000).unwrap();
    let first = draft(&fixture).await;
    let second = draft(&fixture).await;
    assert_ne!(first["metadata"]["location"], second["metadata"]["location"]);
    for draft in [&first, &second] {
        let path = draft["config"]["client.refresh-credentials-endpoint"]
            .as_str()
            .unwrap();
        for role in ["r", "m", "c"] {
            assert_eq!(fixture.request(Method::GET, path, role, None).await.status(), 404);
        }
        let response = fixture.request(Method::GET, path, "w", None).await;
        assert_eq!(response.status(), 200);
        let value: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        assert_eq!(value["storage-credentials"].as_array().unwrap().len(), 1);
        let credential = &value["storage-credentials"][0];
        assert_eq!(
            credential["prefix"],
            format!("{}/", draft["metadata"]["location"].as_str().unwrap())
        );
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap();
        let grant = issuer
            .verify(
                credential["config"]["s3.access-key-id"].as_str().unwrap(),
                credential["config"]["s3.session-token"].as_str().unwrap(),
                fixture.context,
                now,
            )
            .unwrap();
        let table: TableLocation = format!("{}/", draft["metadata"]["location"].as_str().unwrap())
            .parse()
            .unwrap();
        assert_eq!(grant.grant().table, table.table);
        assert!(grant.grant().operations.allows(FileOperation::Put));
        let wrong = path.replace("/events/", "/other/");
        // A table's storage identity is client-owned before first publication.
        assert_eq!(
            fixture.request(Method::GET, &wrong, "w", None).await.status(),
            200
        );
        assert_eq!(
            fixture
                .request(
                    Method::GET,
                    &format!("{path}&table-id={}", table.table),
                    "w",
                    None
                )
                .await
                .status(),
            400
        );
    }
    assert_eq!(
        fixture
            .request(
                Method::GET,
                "/v1/namespaces/analytics/tables/events/credentials",
                "w",
                None
            )
            .await
            .status(),
        404
    );
    retire_first(&fixture, &first, &second).await;
    fixture.finish().await;
}

async fn retire_first(fixture: &TestTableHttp, first: &Value, second: &Value) {
    let first_table: TableLocation = format!("{}/", first["metadata"]["location"].as_str().unwrap())
        .parse()
        .unwrap();
    let key = storage_head_key(first_table).encode().unwrap();
    let bytes = StorageRecord::RetiredTable(first_table).encode().unwrap();
    fixture
        .store
        .compare_exchange(&key, None, &bytes, mutation_identity(&key, None, &bytes))
        .await
        .unwrap();
    assert_eq!(
        fixture
            .request(
                Method::GET,
                first["config"]["client.refresh-credentials-endpoint"]
                    .as_str()
                    .unwrap(),
                "w",
                None
            )
            .await
            .status(),
        404
    );
    assert_eq!(
        fixture
            .request(
                Method::GET,
                second["config"]["client.refresh-credentials-endpoint"]
                    .as_str()
                    .unwrap(),
                "w",
                None
            )
            .await
            .status(),
        200
    );
}

#[tokio::test]
async fn published_table_credentials_preserve_read_only_roles() {
    let fixture = TestTableHttp::vending().await;
    let (head, _) = fixture.install("events").await;
    let auth =
        BearerAuthenticator::new(&"r".repeat(32), &"w".repeat(32), &"m".repeat(32), &"c".repeat(32)).unwrap();
    let issuer = FileGrantIssuer::new(auth.namespace_token_key(), 1_800_000).unwrap();
    for role in ["r", "w", "m", "c"] {
        let response = fixture
            .request(
                Method::GET,
                "/v1/namespaces/analytics/tables/events/credentials",
                role,
                None,
            )
            .await;
        assert_eq!(response.status(), 200);
        let body: Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        let config = &body["storage-credentials"][0]["config"];
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .try_into()
            .unwrap();
        let grant = issuer
            .verify(
                config["s3.access-key-id"].as_str().unwrap(),
                config["s3.session-token"].as_str().unwrap(),
                fixture.context,
                now,
            )
            .unwrap();
        assert_eq!(grant.grant().table, head.table);
        assert_eq!(grant.grant().operations.allows(FileOperation::Put), role == "w");
        assert!(grant.grant().operations.allows(FileOperation::Get));
    }
    fixture.finish().await;
}

fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap()
}

#[tokio::test]
async fn a_configured_grant_lifetime_bounds_the_vended_credential_and_its_window() {
    let fixture = TestTableHttp::vending_with_grant_ttl(4_000).await;
    fixture.install("events").await;
    let before = wall_ms();
    let response = fixture
        .request(
            Method::GET,
            "/v1/namespaces/analytics/tables/events/credentials",
            "w",
            None,
        )
        .await;
    assert_eq!(response.status(), 200);
    let after = wall_ms();
    let body: Value = response.json().await.unwrap();
    let config = &body["storage-credentials"][0]["config"];
    let (key, token) = (
        config["s3.access-key-id"].as_str().unwrap(),
        config["s3.session-token"].as_str().unwrap(),
    );
    let auth =
        BearerAuthenticator::new(&"r".repeat(32), &"w".repeat(32), &"m".repeat(32), &"c".repeat(32)).unwrap();
    let verified = FileGrantIssuer::new(auth.namespace_token_key(), 4_000)
        .unwrap()
        .verify(key, token, fixture.context, after)
        .unwrap();
    let grant = verified.grant();
    // Issued at the start of a two second window, so between two and four seconds are left.
    assert_eq!(grant.expires_ms - grant.issued_ms, 4_000);
    assert_eq!(grant.issued_ms % 2_000, 0);
    assert!(grant.expires_ms > before + 2_000 && grant.expires_ms <= after + 4_000);
    // A server configured with a shorter lifetime does not accept this grant.
    assert!(FileGrantIssuer::new(auth.namespace_token_key(), 3_999)
        .unwrap()
        .verify(key, token, fixture.context, after)
        .is_err());
    fixture.finish().await;
}

#[tokio::test]
async fn the_grant_lifetime_is_set_within_bounds_and_before_the_routes_that_use_it() {
    let service = || {
        let store = std::sync::Arc::new(common::TestStore::default());
        let repository =
            std::sync::Arc::new(CatalogRepository::new(store.clone(), ClearBounds::default()).unwrap());
        let auth =
            BearerAuthenticator::new(&"r".repeat(32), &"w".repeat(32), &"m".repeat(32), &"c".repeat(32))
                .unwrap();
        (
            crowdb_access_server::iceberg::IcebergHttpService::new(
                repository,
                auth,
                std::time::Duration::from_secs(2),
            ),
            store,
        )
    };
    for ttl_ms in [0, 999, 1_800_001] {
        assert!(service().0.with_file_grant_ttl(ttl_ms).is_err());
    }
    assert!(service().0.with_file_grant_ttl(1_000).is_ok());
    let (vending, store) = service();
    let vending = vending
        .with_tables(
            store.clone(),
            std::sync::Arc::new(blocks::TestFileBlocks::default()),
        )
        .unwrap()
        .with_table_credentials(store, "http://127.0.0.1:1".into())
        .unwrap();
    assert!(vending.with_file_grant_ttl(4_000).is_err());
}
