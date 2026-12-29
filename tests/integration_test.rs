use std::sync::Arc;
use std::time::Duration;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tower::ServiceExt;

use rust_api::{create_router, run_healthcheck, AppConfig, ItemRepo, WritePolicy};
use test_support::fixtures::REAL_ARXIV_PAPERS;

fn test_config(api_key: Option<&str>) -> AppConfig {
    AppConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        grpc_host: "127.0.0.1".to_string(),
        grpc_port: None,
        grpc_max_connections: 32,
        grpc_max_concurrent_streams: 16,
        initial_corpus_jsonl: None,
        allowed_origins: vec![],
        api_key: api_key.map(Arc::from),
        allow_unauthenticated_writes: false,
        max_concurrency: 128,
        max_in_memory_items: 50_000,
        request_timeout_secs: 5,
        shutdown_drain_timeout: Duration::from_secs(15),
    }
}

async fn read_json(body: Body) -> Value {
    let bytes = body.collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn healthcheck_probe_and_router_work_end_to_end() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let mut config = test_config(Some("test-secret-key"));
    config.port = port;

    let app = create_router(
        ItemRepo::in_memory(),
        &config,
        WritePolicy::RequireKey(Arc::from("test-secret-key")),
    );

    let ready_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready_res.status(), StatusCode::OK);
    let ready_json = read_json(ready_res.into_body()).await;
    assert_eq!(ready_json["status"].as_str().unwrap(), "ready");
    assert_eq!(ready_json["backend"].as_str().unwrap(), "InMemory");

    let health_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health_res.status(), StatusCode::OK);
    let health_json = read_json(health_res.into_body()).await;
    assert_eq!(health_json["status"].as_str().unwrap(), "healthy");

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // CLI 어댑터의 자체 TCP 헬스체크 프로브가 실제 서버를 대상으로 성공하는지 검증
    let healthy = tokio::task::spawn_blocking(move || run_healthcheck(port))
        .await
        .unwrap();

    assert!(
        healthy,
        "Expected healthcheck probe against port {} to succeed",
        port
    );
}

#[tokio::test]
async fn api_key_auth_enforces_constant_time_check() {
    let app = create_router(
        ItemRepo::in_memory(),
        &test_config(Some("secret-123")),
        WritePolicy::RequireKey(Arc::from("secret-123")),
    );
    let payload = json!({"title": "Auth Test", "content": "Protected write"}).to_string();

    // 1. 읽기(GET)는 공개 접근 허용 -> 200
    let get_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/items")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_res.status(), StatusCode::OK);

    // 2. 쓰기(POST) 시 키 누락 -> 401
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .body(Body::from(payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // 3. 쓰기(POST) 시 잘못된 키 -> 401
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .header("x-api-key", "wrong-key")
                .body(Body::from(payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // 3-2. 다른 길이/잘못된 Bearer 토큰 거부 -> 401 (`constant_time_eq` 길이 분기 포함)
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .header("authorization", "Bearer short")
                .body(Body::from(payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // 4. 쓰기(POST) 시 올바른 x-api-key -> 201
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .header("x-api-key", "secret-123")
                .body(Body::from(payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);

    // 5. 쓰기(POST) 시 올바른 Bearer 토큰 -> 201
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .header("authorization", "Bearer secret-123")
                .body(Body::from(payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);

    // 6. 명시적 ALLOWED_ORIGINS 설정 시 해당 Origin CORS 헤더 반환 검증
    let mut cors_cfg = test_config(None);
    cors_cfg.allowed_origins = vec!["https://allowed.example".to_string()];
    let cors_app = create_router(ItemRepo::in_memory(), &cors_cfg, WritePolicy::DenyAll);
    let cors_res = cors_app
        .oneshot(
            Request::builder()
                .uri("/health")
                .header("origin", "https://allowed.example")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cors_res.status(), StatusCode::OK);
    assert_eq!(
        cors_res
            .headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("https://allowed.example")
    );
}

#[tokio::test]
async fn crud_and_bm25_search_pipeline_work_end_to_end() {
    let app = create_router(ItemRepo::in_memory(), &test_config(None), WritePolicy::AllowAll);

    // 1. 빈 제목은 Newtype 검증으로 400 Bad Request
    let bad_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"title": "   ", "content": "invalid"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST);

    // 2. 검색 테스트용 문서 3건 생성
    let docs = [
        (
            "Autonomous Science Rust Search Engine",
            "Inverted index and Okapi BM25 ranking for million-scale scientific papers",
        ),
        (
            "General Backend Notes",
            "Notes mentioning rust once in the body without search focus",
        ),
        (
            "Kubernetes GitOps with Argo CD",
            "Zero-downtime rolling updates and HPA autoscaling",
        ),
    ];

    let mut created_ids = Vec::new();
    for (title, content) in docs {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/items")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"title": title, "content": content}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
        let body = read_json(res.into_body()).await;
        created_ids.push(body["id"].as_str().unwrap().to_string());
    }

    // 3. BM25 검색 (`GET /api/items/search?q=rust+bm25&limit=5`)
    let search_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/items/search?q=rust%20bm25&limit=5")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(search_res.status(), StatusCode::OK);
    let hits = read_json(search_res.into_body()).await;
    let hits_arr = hits.as_array().unwrap();
    assert_eq!(hits_arr.len(), 2);
    // 제목 + 본문 모두 매칭된 1번 문서가 1순위여야 함
    assert_eq!(hits_arr[0]["item"]["id"].as_str().unwrap(), created_ids[0]);
    assert!(hits_arr[0]["score"].as_f64().unwrap() > hits_arr[1]["score"].as_f64().unwrap());

    // 3-1. 단건 조회 (`GET /api/items/{id}`) 정상 200 및 미존재 UUID 404 검증
    let get_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/items/{}", created_ids[0]))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_res.status(), StatusCode::OK);
    let fetched_body = read_json(get_res.into_body()).await;
    assert_eq!(fetched_body["id"].as_str().unwrap(), created_ids[0]);

    let missing_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/items/00000000-0000-0000-0000-000000000000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_res.status(), StatusCode::NOT_FOUND);

    // 4. 수정(PUT) 후 역색인 갱신 확인
    let update_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri(format!("/api/items/{}", created_ids[1]))
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"title": "Quantum Chemistry Pipeline"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(update_res.status(), StatusCode::OK);

    let updated_search = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/items/search?q=quantum")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(updated_search.status(), StatusCode::OK);
    let updated_hits = read_json(updated_search.into_body()).await;
    assert_eq!(updated_hits.as_array().unwrap().len(), 1);
    assert_eq!(
        updated_hits[0]["item"]["id"].as_str().unwrap(),
        created_ids[1]
    );

    // 5. 삭제(DELETE) 후 404 및 검색 결과 제외 확인
    let del_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri(format!("/api/items/{}", created_ids[1]))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    let after_del = app
        .oneshot(
            Request::builder()
                .uri("/api/items/search?q=quantum")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let after_del_hits = read_json(after_del.into_body()).await;
    assert!(after_del_hits.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn internal_probe_and_rif_load_shedding_work() {
    // 1. 정상 max_concurrency 환경: API 호출 후 /internal/probe가 200과 RIF/완료 집계를 반환하는지 검증
    let normal_cfg = test_config(None);
    let app = create_router(ItemRepo::in_memory(), &normal_cfg, WritePolicy::AllowAll);

    let api_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/items")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(api_res.status(), StatusCode::OK);

    let probe_res = app
        .oneshot(
            Request::builder()
                .uri("/internal/probe")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(probe_res.status(), StatusCode::OK);
    let snap = read_json(probe_res.into_body()).await;
    assert_eq!(snap["rif"].as_u64().unwrap(), 0);
    assert_eq!(
        snap["max_rif"].as_u64().unwrap(),
        normal_cfg.max_concurrency as u64
    );
    assert_eq!(snap["completed_total"].as_u64().unwrap(), 1);
    assert_eq!(snap["shed_total"].as_u64().unwrap(), 0);

    // 2. max_concurrency = 0 과부하 상태: /api/items는 503 Load Shedding, /internal/probe와 /health는 계속 200 응답
    let mut saturated_cfg = test_config(None);
    saturated_cfg.max_concurrency = 0;
    let saturated_app = create_router(
        ItemRepo::in_memory(),
        &saturated_cfg,
        WritePolicy::AllowAll,
    );

    let shed_res = saturated_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/items")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(shed_res.status(), StatusCode::SERVICE_UNAVAILABLE);

    let health_res = saturated_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health_res.status(), StatusCode::OK);

    let probe_after = saturated_app
        .oneshot(
            Request::builder()
                .uri("/internal/probe")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(probe_after.status(), StatusCode::OK);
    let snap_after = read_json(probe_after.into_body()).await;
    assert_eq!(snap_after["rif"].as_u64().unwrap(), 0);
    assert!(snap_after["shed_total"].as_u64().unwrap() >= 1);
}

#[tokio::test]
async fn write_policy_deny_all_rejects_rest_writes_even_with_empty_key() {
    let app = create_router(ItemRepo::in_memory(), &test_config(None), WritePolicy::DenyAll);
    let payload = json!({"title": "Blocked", "content": "Must fail closed"}).to_string();

    for (method, uri) in [
        ("POST", "/api/items"),
        ("PUT", "/api/items/00000000-0000-0000-0000-000000000000"),
        ("DELETE", "/api/items/00000000-0000-0000-0000-000000000000"),
    ] {
        let mut builder = Request::builder().method(method).uri(uri);
        if method != "DELETE" {
            builder = builder.header("content-type", "application/json");
        }
        let body = if method == "DELETE" {
            Body::empty()
        } else {
            Body::from(payload.clone())
        };
        let res = app
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "{method} {uri}");
    }

    // Reads remain open under DenyAll
    let read_res = app
        .oneshot(Request::builder().uri("/api/items").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(read_res.status(), StatusCode::OK);
}

#[tokio::test]
async fn keyset_pagination_api_validates_cursor_and_traverses_pages() {
    let app = create_router(ItemRepo::in_memory(), &test_config(None), WritePolicy::AllowAll);

    for (title, content) in REAL_ARXIV_PAPERS {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/items")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"title": title, "content": content}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::CREATED);
    }

    // Invalid bounds & malformed cursor -> 400 Bad Request
    for bad_uri in [
        "/api/items?limit=0",
        "/api/items?limit=101",
        "/api/items?limit=10&cursor=malformed_cursor",
    ] {
        let bad_res = app
            .clone()
            .oneshot(Request::builder().uri(bad_uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(bad_res.status(), StatusCode::BAD_REQUEST, "uri={bad_uri}");
    }

    // Traverse all 5 items across 3 pages (limit=2 -> 2 + 2 + 1)
    let mut collected_ids = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let uri = match &cursor {
            Some(c) => format!("/api/items?limit=2&cursor={c}"),
            None => "/api/items?limit=2".to_string(),
        };
        let res = app
            .clone()
            .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let page = read_json(res.into_body()).await;
        for item in page["items"].as_array().unwrap() {
            collected_ids.push(item["id"].as_str().unwrap().to_string());
        }
        let has_more = page["has_more"].as_bool().unwrap();
        cursor = page["next_cursor"].as_str().map(|s| s.to_string());
        if !has_more {
            assert!(cursor.is_none());
            break;
        }
        assert!(cursor.is_some());
    }

    assert_eq!(collected_ids.len(), 5);
    let unique: std::collections::HashSet<&String> = collected_ids.iter().collect();
    assert_eq!(unique.len(), 5);
}

#[tokio::test]
async fn post_item_ignores_client_supplied_id_and_created_at() {
    let app = create_router(ItemRepo::in_memory(), &test_config(None), WritePolicy::AllowAll);
    let client_id = "00000000-0000-0000-0000-000000000042";

    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/items")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "id": client_id,
                        "created_at": "2000-01-01T00:00:00Z",
                        "title": REAL_ARXIV_PAPERS[0].0,
                        "content": REAL_ARXIV_PAPERS[0].1
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::CREATED);
    let created = read_json(res.into_body()).await;
    let server_id = created["id"].as_str().unwrap();
    assert_ne!(server_id, client_id);
    assert_ne!(created["created_at"].as_str().unwrap(), "2000-01-01T00:00:00Z");

    let forged_get = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/items/{client_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forged_get.status(), StatusCode::NOT_FOUND);
}
