use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use axum::body::Body;
use grpc_service::pb::item_service_client::ItemServiceClient;
use grpc_service::{item_to_reply, pb, percentile, scored_to_reply, spawn_grpc_server};
use http_body_util::BodyExt;
use hyper::Request;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use prost::Message;
use rust_api::domain::model::{CreateItem, SearchQuery};
use rust_api::domain::port::ItemRepository;
use rust_api::{create_router, AppConfig, InMemoryItemRepository, ItemRepo};
use serde::Serialize;
use tokio::net::TcpListener;

const DOC_COUNT: usize = 1_000;
const WARMUP_ITERS: usize = 50;
const BENCH_ITERS: usize = 500;

#[derive(Debug, Serialize)]
struct PayloadSizeResult {
    workload: String,
    rest_json_bytes: usize,
    grpc_protobuf_bytes: usize,
    reduction_pct: f64,
}

#[derive(Debug, Serialize)]
struct RpcLatencyResult {
    protocol: String,
    operation: String,
    iterations: usize,
    qps: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
}

#[derive(Debug, Serialize)]
struct Lab3Report {
    payload_sizes: Vec<PayloadSizeResult>,
    rpc_latencies: Vec<RpcLatencyResult>,
}

fn generate_paper(i: usize) -> CreateItem {
    let domains = [
        "molecular dynamics",
        "protein folding",
        "catalyst synthesis",
        "battery electrolyte",
        "photovoltaic perovskite",
        "genomic sequencing",
        "neural operator",
        "fluid turbulence",
    ];
    let methods = [
        "transformer attention",
        "bayesian optimization",
        "monte carlo sampling",
        "graph neural network",
        "density functional theory",
        "reinforcement learning",
        "variational inference",
        "spectral clustering",
    ];
    let d = domains[i % domains.len()];
    let m = methods[(i / domains.len()) % methods.len()];

    // Every 50th paper carries the rare target query (20 / 1000 docs) so limit=10 returns a full top-10 page.
    let rare_tag = if i.is_multiple_of(50) {
        " quantum-annealing superconductor"
    } else {
        ""
    };

    CreateItem {
        title: format!("Paper #{i}: {d} via {m}{rare_tag}"),
        content: format!(
            "Autonomous science benchmark {i} exploring {d} and {m} with zero-copy pipelines \
             across {} trials.{rare_tag}",
            (i % 100) + 10
        ),
    }
}

fn summarize_latencies(
    protocol: &str,
    operation: &str,
    mut samples_us: Vec<f64>,
    total_secs: f64,
) -> RpcLatencyResult {
    let iterations = samples_us.len();
    samples_us.sort_by(f64::total_cmp);
    RpcLatencyResult {
        protocol: protocol.to_string(),
        operation: operation.to_string(),
        iterations,
        qps: iterations as f64 / total_secs.max(1e-9),
        p50_us: percentile(&samples_us, 0.50),
        p95_us: percentile(&samples_us, 0.95),
        p99_us: percentile(&samples_us, 0.99),
    }
}

async fn bench_rest(
    client: &Client<HttpConnector, Body>,
    uri: &str,
    operation: &str,
) -> RpcLatencyResult {
    let mut samples_us = Vec::with_capacity(BENCH_ITERS);
    let t_total = Instant::now();
    for _ in 0..BENCH_ITERS {
        let t0 = Instant::now();
        let res = client
            .request(Request::get(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        black_box(bytes);
        samples_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
    }
    summarize_latencies(
        "REST (HTTP/1.1 + JSON)",
        operation,
        samples_us,
        t_total.elapsed().as_secs_f64(),
    )
}

#[tokio::main]
async fn main() {
    let mem_repo = InMemoryItemRepository::new();
    let mut sample_item = None;
    for i in 0..DOC_COUNT {
        let item = mem_repo
            .create(generate_paper(i))
            .await
            .expect("seed create succeeds");
        if i == 0 {
            sample_item = Some(item);
        }
    }
    let sample_item = sample_item.expect("at least one item created");
    let sample_id = sample_item.id;

    let top10_hits = mem_repo
        .search(SearchQuery::try_new("quantum superconductor", Some(10)).unwrap())
        .await
        .expect("search succeeds");
    assert_eq!(top10_hits.len(), 10, "expected full top-10 BM25 page");

    // 1. Measure exact serialized wire sizes (JSON vs Protobuf)
    let single_json_bytes = serde_json::to_vec(&sample_item).unwrap().len();
    let single_pb_bytes = item_to_reply(&sample_item).encode_to_vec().len();

    let search_json_bytes = serde_json::to_vec(&top10_hits).unwrap().len();
    let search_pb_bytes: usize = top10_hits
        .into_iter()
        .map(|hit| scored_to_reply(hit).encode_to_vec().len())
        .sum();

    let payload_sizes = vec![
        PayloadSizeResult {
            workload: "Single Item (GetItem)".to_string(),
            rest_json_bytes: single_json_bytes,
            grpc_protobuf_bytes: single_pb_bytes,
            reduction_pct: (1.0 - single_pb_bytes as f64 / single_json_bytes as f64) * 100.0,
        },
        PayloadSizeResult {
            workload: "Top-10 BM25 Search".to_string(),
            rest_json_bytes: search_json_bytes,
            grpc_protobuf_bytes: search_pb_bytes,
            reduction_pct: (1.0 - search_pb_bytes as f64 / search_json_bytes as f64) * 100.0,
        },
    ];

    // 2. Spawn live REST (Axum HTTP/1.1) and gRPC (Tonic HTTP/2) servers sharing the same ItemRepo
    let shared_repo = ItemRepo::from(mem_repo);
    let config = AppConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        allowed_origins: vec![],
        api_key: None,
        max_concurrency: 1024,
        request_timeout_secs: 30,
    };
    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let app = create_router(shared_repo.clone(), &config);
    let rest_server = tokio::spawn(async move {
        let _ = axum::serve(rest_listener, app).await;
    });

    let (grpc_addr, grpc_server) = spawn_grpc_server(shared_repo).await.unwrap();

    let rest_client: Client<HttpConnector, Body> =
        Client::builder(TokioExecutor::new()).build_http();
    let mut grpc_client = ItemServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();

    let get_uri = format!("http://{rest_addr}/api/items/{sample_id}");
    let search_uri =
        format!("http://{rest_addr}/api/items/search?q=quantum%20superconductor&limit=10");
    let id_str = sample_id.to_string();

    // Warmup both stacks
    for _ in 0..WARMUP_ITERS {
        let res = rest_client
            .request(Request::get(&get_uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        black_box(res.into_body().collect().await.unwrap().to_bytes());

        let rep = grpc_client
            .get_item(pb::GetItemRequest { id: id_str.clone() })
            .await
            .unwrap();
        black_box(rep);
    }

    // 3a. REST GetItem
    let rest_get_res = bench_rest(&rest_client, &get_uri, "GetItem").await;

    // 3b. gRPC GetItem
    let mut grpc_get_lat = Vec::with_capacity(BENCH_ITERS);
    let t_total = Instant::now();
    for _ in 0..BENCH_ITERS {
        let t0 = Instant::now();
        let rep = grpc_client
            .get_item(pb::GetItemRequest { id: id_str.clone() })
            .await
            .unwrap();
        black_box(rep.into_inner());
        grpc_get_lat.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let grpc_get_res = summarize_latencies(
        "gRPC (HTTP/2 + Protobuf)",
        "GetItem",
        grpc_get_lat,
        t_total.elapsed().as_secs_f64(),
    );

    // Warmup search paths
    for _ in 0..WARMUP_ITERS {
        let res = rest_client
            .request(Request::get(&search_uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        black_box(res.into_body().collect().await.unwrap().to_bytes());

        let mut st = grpc_client
            .search_items_stream(pb::SearchItemsRequest {
                query: "quantum superconductor".to_string(),
                limit: 10,
            })
            .await
            .unwrap()
            .into_inner();
        while let Some(msg) = st.message().await.unwrap() {
            black_box(msg);
        }
    }

    // 3c. REST Search Top-10
    let rest_search_res = bench_rest(&rest_client, &search_uri, "Search Top-10").await;

    // 3d. gRPC SearchItemsStream Top-10
    let mut grpc_search_lat = Vec::with_capacity(BENCH_ITERS);
    let t_total = Instant::now();
    for _ in 0..BENCH_ITERS {
        let t0 = Instant::now();
        let mut st = grpc_client
            .search_items_stream(pb::SearchItemsRequest {
                query: "quantum superconductor".to_string(),
                limit: 10,
            })
            .await
            .unwrap()
            .into_inner();
        while let Some(msg) = st.message().await.unwrap() {
            black_box(msg);
        }
        grpc_search_lat.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let grpc_search_res = summarize_latencies(
        "gRPC (HTTP/2 + Stream)",
        "Search Top-10",
        grpc_search_lat,
        t_total.elapsed().as_secs_f64(),
    );

    let rpc_latencies = vec![rest_get_res, grpc_get_res, rest_search_res, grpc_search_res];

    println!("==================================================================");
    println!(" Phase 3 Benchmark: REST (Axum JSON) vs gRPC (Tonic Protobuf)");
    println!("==================================================================");
    println!("\n[1] Wire Payload Size (Bytes)");
    println!(
        "{:<24} | {:>11} | {:>13} | {:>10}",
        "Workload", "REST (JSON)", "gRPC (Proto)", "Reduction"
    );
    println!("{:-<24}-+-{:-<11}-+-{:-<13}-+-{:-<10}", "", "", "", "");
    for row in &payload_sizes {
        println!(
            "{:<24} | {:>9} B | {:>11} B | {:>8.1}%",
            row.workload, row.rest_json_bytes, row.grpc_protobuf_bytes, row.reduction_pct
        );
    }

    println!("\n[2] Loopback Round-Trip Latency & QPS ({BENCH_ITERS} iterations)");
    for row in &rpc_latencies {
        println!(
            "  - {:<24} [{:<13}] : {:>8.1} QPS | p50={:>6.1}us | p95={:>6.1}us | p99={:>6.1}us",
            row.protocol, row.operation, row.qps, row.p50_us, row.p95_us, row.p99_us
        );
    }

    let report = Lab3Report {
        payload_sizes,
        rpc_latencies,
    };
    let out_dir = Path::new("target");
    fs::create_dir_all(out_dir).expect("target directory exists");
    let out_path = out_dir.join("lab3-results.json");
    let json = serde_json::to_string_pretty(&report).expect("report serializes");
    fs::write(&out_path, json).expect("writes target/lab3-results.json");
    println!("\nSaved metrics JSON -> {}", out_path.display());

    rest_server.abort();
    grpc_server.abort();
}
