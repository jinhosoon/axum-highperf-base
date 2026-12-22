# axum-highperf-base (Rust REST · gRPC & In-Memory BM25 Search Engine)

> 대규모 과학 문헌·LM 근거 탐색을 위한 초경량 Rust 검색 엔진 코어 & 서빙 백엔드 — 외부 검색 크레이트·DB 의존성 없는 역색인(Okapi BM25 Top-K) + `Arc<Item>` 64-Shard `RwLock` + CAS RIF 백프레셔 + `tonic` gRPC 스트리밍 + Nix Flake + Argo CD GitOps

![Rust](https://img.shields.io/badge/Rust-000000?style=for-the-badge&logo=rust&logoColor=white)
![Axum](https://img.shields.io/badge/Axum-0.8-orange?style=for-the-badge)
![Nix](https://img.shields.io/badge/Nix_Flakes-5277C3?style=for-the-badge&logo=nixos&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-326CE5?style=for-the-badge&logo=kubernetes&logoColor=white)
![Argo CD](https://img.shields.io/badge/Argo_CD-EF7B4D?style=for-the-badge&logo=argo&logoColor=white)

## 아키텍처

```text
Client (REST HTTP/1.1) ──▶ rust-api (Axum REST + Arc<Item> 64-Shard + Okapi BM25 + RIF Backpressure)
Client (gRPC HTTP/2)   ──▶ grpc-service (tonic + Protobuf Unary CRUD & SearchItemsStream)

CI/CD: Developer → GitHub → GitHub Actions (RustSec + cargo test --workspace) → GHCR → k8s/ → Argo CD → Kubernetes HPA
```

## 워크스페이스 서비스 구성

| 크레이트 / 바이너리 | 역할 | 프로토콜 / 포트 |
|---|---|---|
| `domain` (`crates/domain/`) | 외부 웹/DB 의존성 없는 순수 도메인 (`Item`, Newtype, `PageCursor`/`ItemPage`, `AppError`, `ItemRepository` Port, `constant_time_eq`, `WritePolicy`, `LoadTracker`/`RifGuard`) | Library Crate |
| `search-core` (`crates/search-core/`) | 웹(Axum)·gRPC·OpenSearch·DB 의존성 **0%** 순수 Rust 검색 엔진 코어 (`Arc<Item>` 64-Shard `RwLock`, 과학 논문 분석기, 밀집 `u32` Okapi BM25 Top-K, `BTreeSet` Keyset, 배치 색인, `criterion` 벤치) | Library Crate |
| `rust-api` (`src/`) | **단일 프로세스 통합 서버** (REST + 선택적 `GRPC_PORT` gRPC 동일 `SearchEngine`·`LoadTracker` 공유, JSONL 스트리밍 로더 + `/ready` 워밍업 게이트, CAS RIF Backpressure) | HTTP/1.1 (`PORT=8080`) + HTTP/2 gRPC (`GRPC_PORT`) |
| `grpc-service` (`crates/grpc-service/`) | `domain` + `search-core` 직접 의존 `tonic` 0.14 gRPC 어댑터 (`rust-api` 내장 통합 또는 단독 바이너리 실행 지원, `TCP_NODELAY`, 연결·스트림 상한, 스트림 본문 데드라인) | Library + Binary (`50051`) |

> **관련 아카이브**: PostgreSQL 16 (`PgBouncer`) vs MySQL 8.4 InnoDB 10만 건 벤치마크 및 `sqlx` 어댑터 실험은 별도 저장소 [jinhosoon/rdb-benchmark-lab](https://github.com/jinhosoon/rdb-benchmark-lab)로 분리했습니다. 이 저장소는 외부 DB 의존성 없는 **독립 실행형 Rust 검색 엔진 코어**에 집중합니다.
>
> **단일 프로세스 듀얼 포트 & 코퍼스 워밍업 (Step 1-B)**: `rust-api` 실행 시 `GRPC_PORT=50051`을 함께 설정하면 단일 프로세스 안에서 REST(`:8080`)와 gRPC(`:50051`)가 **동일한 `SearchEngine` 인덱스와 단일 `LoadTracker` RIF 예산**을 공유합니다. 또한 `INITIAL_CORPUS_JSONL` 지정 시 백그라운드 스트리밍 적재가 끝날 때까지 `/health`는 `200`, `/ready`는 `503 warming_up`을 반환하고 **쓰기 요청만** 차단(REST `503 + Retry-After: 5`, gRPC `UNAVAILABLE`)하다가 적재 완료 즉시 `200 ready`로 전환됩니다. 적재 실패·패닉 또는 HTTP/gRPC 서버 조기 종료 시 양쪽 리스너를 모두 닫고 종료 코드 `1`로 종료합니다(Kubernetes에서는 `CrashLoopBackOff`로 즉시 드러남).

## 기술 스택

| 영역 | 기술 |
|---|---|
| **백엔드 / 타입 설계** | Rust, Axum 0.8, Tokio, `thiserror`, Newtype (`ItemTitle`, `ItemContent`, `SearchQuery`), 닫힌 `enum ItemRepo` 정적 다형성 |
| **검색 / 동시성 엔진** | 외부 검색 크레이트 없는 **인메모리 역색인(Inverted Index) + Okapi BM25** ($k_1=1.2, b=0.75$, 제목 가중치 2x), **`Arc<Item>` 64-Shard `RwLock`** |
| **과부하 보호** | Lock-free CAS `LoadTracker` (Future 취소 안전 RAII `RifGuard`), Fail-Fast `503` Load Shedding, `GET /internal/probe` |
| **gRPC / 스트리밍** | `tonic` 0.14 + `prost` 0.14 (`proto/items.proto`), Unary CRUD & BM25 `SearchItemsStream`, accepted 소켓 `TCP_NODELAY` |
| **미들웨어** | Tower (`ConcurrencyLimit`, `Timeout`, `Compression`, `CORS`, `Trace`) |
| **재현 가능 빌드** | Nix Flakes (`flake.nix` — `devShells.default`, `packages.default`) |
| **컨테이너** | Docker 멀티 스테이지 빌드 (`debian:bookworm-slim`, non-root, `rust-api` 릴리스 바이너리) |
| **오케스트레이션 / GitOps** | Kubernetes (`Deployment`, `Service`, `HPA`), GitHub Actions → GHCR → Argo CD |

---

## 실측 벤치마크 결과 (`rust-api` 기준, Before vs After)

Arch Linux 환경에서 `release` 프로파일(`opt-level = 3`, `lto = true`, `codegen-units = 1`, `strip = true`)로 `rust-api` 코어를 실측한 결과입니다.

| 벤치마크 항목 | Baseline (Before) | Optimized (After) | 개선 배수 / 지표 |
|---|---|---|---|
| **10,000건 과학 논문 색인** | — | **92.1 ms** | **108,523 docs/sec** |
| **10,000건 검색 (QPS)** | Linear Scan `O(N)`: `583.7 QPS` | **Inverted Index + BM25**: **`6,330.1 QPS`** | **10.8x faster** |
| **10,000건 검색 지연시간 (p50 / p95 / p99)** | `1,724.6 / 1,819.1 / 1,853.2 µs` | **`156.8 / 165.2 / 170.2 µs`** | p99 지연시간 **90.8% 단축** |
| **고동시성 R/W (32 tasks, 80% R / 20% W)** | 단일 `RwLock<HashMap>`: `3,400,395 ops/sec` | **64-Shard `RwLock`**: **`15,055,618 ops/sec`** | **4.43x higher throughput** |
| **HTTP Router E2E (`GET /health`)** | — | **`463,319.2 RPS`** | `p50=2.0 µs`, `p99=2.3 µs` |
| **HTTP Router E2E (`GET /api/items/search`)** | — | **`5,853.1 RPS`** (10,000건 대상) | `p50=169.9 µs`, `p99=180.3 µs` |
| **릴리스 바이너리 크기** | `2.0 MB` (REST 단독) | **`3.67 MiB`** (`3,844,640 bytes`, `3.84 MB`, REST + Tonic gRPC 통합 단일 바이너리) | LTO + `strip = true` |

![Benchmark Result](docs/images/benchmark-result.png)

### 200,000건 실제 arXiv 논문(`arxiv-200k.jsonl`, 186 MB) 단일 프로세스 코어 고정 실측 (Step 1-B, `b7f31b1`)

> **측정 환경 & 한계 선제 명시**: `6-core / 15.5 GiB` 단일 호스트 Co-located (`scaling_governor=performance`, 커밋 `b7f31b1` · 코드 `4f986e7`, 서버 `taskset -c 0-3`, `fortio 1.77` `--cpuset-cpus=4-5` `-r 0.00001` (`10 µs` 히스토그램 해상도) `-c 16 -qps 0 -t 10s`, `grpc-load-driver` `taskset -c 4-5`; 각 조건 **첫 회 폐기 후 7회 측정** 중앙값 · min–max · IQR). `InvertedIndex`는 단일 `RwLock` 구조이므로 20만 건 규모에서 고빈도 동시 쓰기(Write)가 섞이면 쓰기 락 경합이 발생합니다. **저장소가 Pod별 인메모리이므로 `replicas >= 2`이면 쓰기가 한 Pod에만 반영되고 Pod 교체 시 사라집니다.** 또한 `arxiv-200k.jsonl`은 기본 `k8s/deployment.yaml` 메모리 제한(`128Mi`) 및 기본 `MAX_IN_MEMORY_ITEMS=50000`에 들어가지 않으므로 20만 건 단일 Pod 예제는 [deploy/arxiv-200k/deployment.yaml](deploy/arxiv-200k/deployment.yaml)로 분리했습니다 (`docker run --read-only --memory=768m --cpus=2`에서 `/ready 200` (`5,795 ms`), 프로세스 `VmHWM 396,312 kB` (`387.02 MiB`), cgroup `memory.peak 569.66 MiB` (`383.4 MiB / 768 MiB`) 확인, **실제 Kubernetes 클러스터에서는 미검증**).

- **스트리밍 기동 적재 (`INITIAL_CORPUS_JSONL`, 서버 4코어 `0-3` 고정)**: `/health` **`11.16 ms`** 즉시 기동 (`/ready` `503 warming_up` 확인) → **200,000건 적재 완료 `4.921 s` (`40,642.15 docs/sec`)** → `/ready` `200 ready` 자동 개방
- **프로세스 메모리 (`VmRSS` / `VmHWM`)**: 20만 건 색인 직후 **`389.84 MB`**, 전체 REST/gRPC 부하 직후 **`396.23 MB`** (`AsyncReadExt::take(128 KiB + 1)`로 개행 없는 초대형 라인도 버퍼링 전 차단)

| 200,000건 arXiv 워크로드 (`server 0-3`, `loadgen 4-5`, `-r 0.00001`, 7-run 중앙값) | QPS (min–max, IQR) | `avg` | `p50` | `p95` | `p99` (IQR) | 부하기 CPU (`cpu4-5` 중앙값) | `HTTP 200` |
|---|---|---|---|---|---|---|---|
| **고빈도 단일어 BM25** (`q=quantum`, `limit=10`) | **`20,786.12`** (`20,563–21,283`, IQR `473.37`) | `0.77 ms` | `0.77 ms` | `1.18 ms` | **`1.44 ms`** (`0.053 ms`) | `45.92% / 200%` (`avg 22.96%`) | `100.0%` (`1,464,859`건) |
| **다중어 + 불용어 제거 BM25** (`q=neural networks and learning`) | **`11,855.22`** (`11,753–11,913`, IQR `105.42`) | `1.35 ms` | `1.33 ms` | `2.16 ms` | **`2.44 ms`** (`0.012 ms`) | `30.30% / 200%` (`avg 15.15%`) | `100.0%` (`828,500`건) |
| **학술 복합어 + 어간 정규화 BM25** (`q=quark-antiquark energies`) | **`3,683.84`** (`3,495–3,692`, IQR `12.33`) | `4.34 ms` | `4.37 ms` | `6.58 ms` | **`6.99 ms`** (`0.064 ms`) | `23.28% / 200%` (`avg 11.64%`) | `100.0%` (`256,204`건) |
| **20만 건 Keyset 첫 페이지** (`GET /api/items?limit=20`) | **`94,315.70`** (`93,015–95,683`, IQR `1,037.90`) | `0.170 ms` | `0.166 ms` | `0.257 ms` | **`0.346 ms`** (`0.024 ms`) | `98.64% / 200%` (`avg 49.32%`) | `100.0%` (`6,619,373`건) |

> **코어 고정 전/후 비교 (`q=quark-antiquark energies`, `b7f31b1`, `performance`, `-r 0.00001`, 각 1회씩 연속 측정)**:
> - **비고정 (6코어 공유)**: QPS 중앙값 `4,434.39` (`4,357.18–4,483.74`, IQR **`66.28`**), `avg 3.61 ms`, `p50 3.65 ms`, `p99 6.94 ms` (IQR `0.249 ms`). *(비고정 `/proc/stat` CPU는 서버 CPU까지 합산되므로 부하기 병목 판단에 사용하지 않음.)*
> - **고정 (`server 0-3`, `fortio 4-5`)**: QPS 중앙값 `3,233.63` (`3,222.31–3,248.26`, IQR **`8.49`**), `avg 4.95 ms`, `p50 5.05 ms`, `p99 8.40 ms` (IQR `0.084 ms`), 부하기 CPU `21.92% / 200%`.
> - **해석**: 4코어로 서버 자원을 격리한 결과 QPS 범위와 IQR이 축소되었으며(`126.56 / IQR 66.28` → `25.95 / IQR 8.49`, `p99` IQR `0.249 ms → 0.084 ms`), 이는 **코어 경합 가설과 일치**합니다(각 1회 연속 측정). 단, 예전 README에서 관측됐던 큰 편차(`1,563.7~2,924.8 QPS`)는 이번 비고정 조건에서도 재현되지 않았고 원인은 확인하지 못했습니다(`governor`와 백그라운드 부하 등 측정 조건이 달랐습니다). 같은 고정 조건에서도 서버를 따로 띄운 두 측정의 QPS 중앙값이 3,233.63과 3,683.84로 약 14% 달랐고 원인은 확인하지 못했다. IQR은 한 번 띄운 서버 안에서의 편차만 나타내므로, 이보다 작은 차이는 성능 차이로 해석하지 않는다.

#### REST 단독 vs 동시 gRPC `SearchItemsStream` 병행 (`server 0-3`, `loadgen 4-5`, `-r 0.00001`, 7-run 중앙값)

동일 200,000건 프로세스에서 `q=quantum&limit=10` REST 부하(`fortio -c 16`)와 gRPC `SearchItemsStream` 부하(`grpc-load-driver -c 16`)를 동시에 인가해 공유 `LoadTracker` 집계·지연 및 과부하 보호 동작을 확인했습니다.

| 조건 (`q=quantum&limit=10`, 200k arXiv) | REST QPS (min–max, IQR) | REST `avg / p50 / p99` | gRPC `streams/s` (min–max, IQR) | 부하기 CPU (`cpu4-5`) | REST (`200` / `503`) · gRPC (`완료` / `RE`) · `shed_total` & `rif` |
|---|---|---|---|---|---|
| **REST 단독** (`-c 16`, `MAX_CONCURRENCY=1024`) | **`20,786.12`** (`20,563–21,283`, `473.37`) | `0.77 / 0.77 / 1.44 ms` | — | `45.92% / 200%` | REST `1,464,859` / `0` · `shed_total=0` · `rif=0` |
| **REST + gRPC 병행** (`-c 16` + `-c 16`, `MAX_CONCURRENCY=1024`) | **`8,856.42`** (`8,754–9,122`, `164.56`) | `1.81 / 1.79 / 3.39 ms` | **`10,400.70`** (`10,318–10,629`, `146.80`) | `100.86% / 200%` | REST `622,611` / `0` · gRPC `876,844` / `0` (`probe` 일치) · **`rif=0`** |
| **공유 RIF 상한 2** (`-c 16` + `-c 16`, `MAX_CONCURRENCY=2`, 5s×7) | — *(503 혼재)* | — *(503 혼재)* | — | `169.46% / 200%` (`avg 84.73%`) | REST `92,771` / **`463,388`** · gRPC `287,291` / **`1,794,378`** (`other=0`) · `shed_total=2,257,856` (`diff +90`) · **`rif=0`** |

> **측정 참고**:
> - 모든 고정 실행에서 부하기(`cpu4-5`) 평균 점유율은 최대 `84.73%` (`169.46% / 200%`, 일반 부하는 최대 `50.43%` / `100.86%`)로 임계치(`180% / 200%`) 미만이었습니다.
> - `MAX_CONCURRENCY=2` 구간의 REST QPS/지연은 빠르게 거부된 `503` 응답이 섞여 있으므로 성능 지표로 표기하지 않았습니다. 서버 `/internal/probe`의 `shed_total` 증분(`2,257,856`)과 클라이언트 관측 차단 합계(`REST 463,388 + gRPC 1,794,378 = 2,257,766`)는 `+90`건 차이가 나며, 이는 각 7회 실행 직전 `fortio` warmup 요청(`-c 16`, 총 112건) 중 초과 거부된 건수에서 비롯합니다. 종료 후 `rif`는 모든 실행에서 `0`으로 복귀했습니다.

#### `criterion` 마이크로 벤치마크 (`search-core`, `step1b_post_r5`, `REAL_ARXIV_PAPERS` 기준)

| 벤치마크 (`bm25_bench`) | Post-R5 중앙값 |
|---|---|
| `tokenize_real_arxiv_abstracts` | **`32.00 µs`** |
| `index_real_arxiv_papers` | **`108.98 µs`** |
| `index_batch_real_arxiv_papers` | **`110.33 µs`** |
| `search_bm25_single_term_quantum` | **`520.03 ns`** |
| `search_bm25_multi_term_quantum_graph_cubes` | **`1.08 µs`** |
| `keyset_find_page` | **`401.66 ns`** |

---

## 빠른 시작

### 로컬 실행 (Cargo Workspace)

> **사전 요구사항**: `crates/grpc-service` 빌드에 `protoc`(`protobuf-compiler` / `protobuf`) 실행 파일이 필요합니다. 별도로 설치하거나 아래 `nix develop` 셸에 진입하면 바로 빌드·테스트할 수 있습니다.

```bash
# 전체 워크스페이스 테스트, Lint 및 벤치마크 컴파일 검증
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo bench --workspace --no-run

# search-core 마이크로 벤치마크 실행 (criterion)
cargo bench -p search-core

# REST 단독 실행 (쓰기 API는 기본 DenyAll; 로컬 개발 시 API_KEY 또는 ALLOW_UNAUTHENTICATED_WRITES=1 지정)
API_KEY=<YOUR_SECRET> cargo run --release -p rust-api

# 단일 프로세스 통합 실행 (REST :8080 + gRPC :50051 동일 SearchEngine·LoadTracker 공유)
API_KEY=<YOUR_SECRET> GRPC_PORT=50051 cargo run --release -p rust-api

# (선택) 초기 JSONL 논문 코퍼스 스트리밍 적재 + /ready 워밍업 게이트 활성화
API_KEY=<YOUR_SECRET> MAX_IN_MEMORY_ITEMS=250000 INITIAL_CORPUS_JSONL=local-labs/datasets/arxiv-200k.jsonl GRPC_PORT=50051 cargo run --release -p rust-api
```

### Nix Flakes 재현 가능 빌드/개발 환경

```bash
# Rust 툴체인 + protoc가 포함된 개발 셸 진입
nix develop

# Cargo.lock 기반 100% 재현 가능한 rust-api 릴리스 바이너리 빌드
nix build
./result/bin/rust-api
```

### Docker 실행

```bash
docker build -t rust-api .
docker run -e API_KEY=<YOUR_SECRET> -p 8080:8080 rust-api
```

---

## API 레퍼런스

### `rust-api` HTTP REST 엔드포인트

| Method | Endpoint | 설명 | 쓰기 인증 (`WritePolicy`) |
|---|---|---|---|
| `GET` | `/health` | **Liveness Probe** (프로세스/HTTP 생존 확인) | 불필요 |
| `GET` | `/ready` | **Readiness Probe** (`INITIAL_CORPUS_JSONL` 적재 중 HTTP `503` `"warming_up"`, 완료 후 HTTP `200` `"ready"` + `indexed_items` 반환) | 불필요 |
| `GET` | `/internal/probe` | REST + gRPC **공유** 인플라이트 부하 스냅샷 (`rif`, `max_rif`, `latency_ema_us`, `completed_total`, `shed_total`) | 불필요 |
| `GET` | `/api/items?limit=<n>&cursor=<c>` | **Keyset(Cursor) 페이징 조회** (`(created_at DESC, id DESC)`, `limit`: 1~100, 기본 20 → `ItemPage`) | 불필요 |
| `GET` | `/api/items/search?q=<keyword>&limit=<n>` | **역색인 + Okapi BM25 랭킹 검색** (`limit`: 1~100, 기본 10) | 불필요 |
| `GET` | `/api/items/{id}` | 단일 아이템 조회 | 불필요 |
| `POST` | `/api/items` | 아이템 생성 (저장소 + 역색인 동기화; 워밍업 중 `503 + Retry-After: 5`) | **필수** (`API_KEY` 미설정 시 기본 `DenyAll` → `401`) |
| `PUT` | `/api/items/{id}` | 아이템 부분 수정 (역색인 갱신; 워밍업 중 `503 + Retry-After: 5`) | **필수** (`API_KEY` 미설정 시 기본 `DenyAll` → `401`) |
| `DELETE` | `/api/items/{id}` | 아이템 삭제 (역색인 정리; 워밍업 중 `503 + Retry-After: 5`) | **필수** (`API_KEY` 미설정 시 기본 `DenyAll` → `401`) |

> **Breaking Change (`GET /api/items`)**: 무제한 `find_all`을 제거하고 Keyset 커서 페이징을 도입함에 따라, 응답 형식이 기존 `Vec<Item>` JSON 배열에서 `{ items, next_cursor, has_more }` 구조(`ItemPage`)로 변경되었습니다.

### `grpc-service` RPC (`items.v1.ItemService`)

- `CreateItem (CreateItemRequest) returns (ItemReply)` *(쓰기 RPC — `WritePolicy` 적용: 기본 `DenyAll`, `API_KEY` 설정 시 `x-api-key` 또는 `authorization: Bearer <token>` 필수, 워밍업 중 `Code::Unavailable`)*
- `GetItem (GetItemRequest) returns (ItemReply)`
- `DeleteItem (DeleteItemRequest) returns (DeleteItemReply)` *(쓰기 RPC — 동일 `WritePolicy` 및 워밍업 게이트 적용)*
- `SearchItemsStream (SearchItemsRequest) returns (stream ScoredItemReply)` *(공유 `LoadTracker` RIF → `Code::ResourceExhausted`, `64 KiB` 디코드 상한 → `Code::OutOfRange`, 스트림 본문 데드라인 `min(grpc-timeout, request_timeout)`은 **핸들러 실행 시작 시점 기준**으로 계산되며 초과 절단 시 `Code::DeadlineExceeded`)*

> **스트림 정체 메모리 상한 & 연결 강제 회수 한계 (정직한 선제 공개)**: 느리거나 읽기를 멈춘 HTTP/2 클라이언트는 연결이 끊길 때까지 `hyper`/`h2` 송신 버퍼를 점유할 수 있습니다(HTTP/2 PING은 flow control 영향을 받지 않아 keepalive만으로 정리 불가). 본 서버는 (1) 데드라인 도달 시 `RifGuard`를 즉시 해제하고, (2) 전역 TCP 연결 수 `C`(`GRPC_MAX_CONNECTIONS`, 기본 `32`)와 연결당 동시 스트림 수 `M`(`GRPC_MAX_CONCURRENT_STREAMS`, 기본 `16`)을 제한해 정체 메모리의 보수적 상한을 **`C × M × (스트림당 약 150 KiB)`**(기본값 `32 × 16 × 150 KiB ≈ 75 MiB`, **`소스 기반 계산, 실측 아님`**)로 유한화하며, (3) `Server::builder()`에 `.max_connection_age(300초)` 및 `.max_connection_age_grace(30초)`를 적용해 멈춘 연결을 강제 회수합니다.
> - 산정 근거: (a) `h2-0.4.21`의 `max_send_buffer_size` `400 KiB`는 연결당이 아니라 **스트림당** 상한이며(`server.rs:980`), (b) 아이템 길이 제한이 문자 수 기준이라 UTF-8 최대 약 `40 KB`, (c) `GuardedSearchStream`이 아이템마다 yield하므로 `tonic` `EncodeBody`의 미전송 청크는 32 KiB 묶음이 아니라 **아이템 1건(최대 약 `40 KB` + 프레이밍)**이며, `hyper` `buffered_data`와 `h2` 큐 여유분까지 감안해 스트림당 `150 KiB`를 보수적 상한으로 둡니다.
> - 연결 상한 `C`에 도달하면 초과 연결은 OS `listen` backlog에서 대기합니다.
> - **`tonic 0.14.9` 연결 회수 한계**: `max_connection_age`(300s)와 `max_connection_age_grace`(30s)를 함께 설정하면 `tonic` 0.14.9는 `age` 시점에 `GOAWAY`를 먼저 보내지 않고 `age + grace`(`330초`)에 연결을 즉시 끊습니다(`ForcefulShutdown`). 따라서 정상 클라이언트도 약 330초마다 재연결하며, 그 순간 진행 중이던 RPC가 실패하거나 `CreateItem`의 성공 여부를 호출자가 알 수 없게 될 수 있습니다.

### 환경변수 설정

| 서비스 | 환경변수 | 기본값 | 설명 |
|---|---|---|---|
| `rust-api` | `RUST_LOG` | `rust_api=debug,grpc_service=info,tower_http=debug` | 로그 레벨 필터 |
| `rust-api` | `ALLOWED_ORIGINS` | *(미설정 시 로컬 기본 오리진)* | 허용할 CORS Origin 목록 (쉼표 구분) |
| `rust-api` / `grpc-service` | `API_KEY` | *(미설정 시 `DenyAll`)* | REST(`POST`/`PUT`/`DELETE`) 및 gRPC(`CreateItem`/`DeleteItem`) 쓰기 보호 키 (**루프백 예외 없음**; 설정 시 항상 `ALLOW_UNAUTHENTICATED_WRITES`보다 우선) |
| `rust-api` / `grpc-service` | `ALLOW_UNAUTHENTICATED_WRITES` | `false` | `API_KEY` 미설정 상태에서 `1`/`true` 명시 시에만 무인증 쓰기 허용 (`AllowAll` + 기동 `WARN` 로그) |
| `rust-api` | `MAX_CONCURRENCY` | `1024` | REST + gRPC **공유** RIF 백프레셔 임계치 (`503` / `RESOURCE_EXHAUSTED`, `Semaphore::MAX_PERMITS` 상한 검증) |
| `rust-api` | `MAX_IN_MEMORY_ITEMS` | `50000` | 검색 엔진 최대 저장 항목 수 (20만 건 적재 시 `250000` 등 지정; 기본 K8s `128Mi` 메모리 제한 초과) |
| `rust-api` | `INITIAL_CORPUS_JSONL` | *(미설정 시 비활성화)* | 기동 시 백그라운드 스트리밍 적재할 JSONL(`{"title","content"}`) 경로 (`128 KiB` 라인 캡; 완료 전 쓰기 차단·실패 시 `exit 1`) |
| `rust-api` | `GRPC_HOST` / `GRPC_PORT` | `HOST` / *(미설정 시 비활성화)* | `GRPC_PORT`(예: `50051`) 설정 시 단일 프로세스 안에서 동일 인덱스·`LoadTracker`를 공유하는 gRPC 리스너 동시 기동 |
| `rust-api` / `grpc-service` | `GRPC_MAX_CONNECTIONS` | `32` | gRPC 전역 최대 동시 TCP 연결 수 `C` (초과 시 OS `listen` backlog 대기) |
| `rust-api` / `grpc-service` | `GRPC_MAX_CONCURRENT_STREAMS` | `16` | gRPC 연결당 최대 동시 HTTP/2 스트림 수 `M` |
| `rust-api` / `grpc-service` | `SHUTDOWN_DRAIN_TIMEOUT_SECS` | `15` | Graceful shutdown 시 HTTP+gRPC 합산 drain 대기 상한(범위 `1~300`초; Kubernetes에서는 `terminationGracePeriodSeconds`, 현재 `30`초보다 짧아야 함) |
| `grpc-service` (단독 바이너리) | `GRPC_HOST` / `GRPC_PORT` | `0.0.0.0` / `50051` | 단독 gRPC 서버 실행 시 바인딩 호스트 및 포트 |

> **참고**: 외부 RDB 어댑터 분리 이후 `DATABASE_URL`이 설정되어 있으면 무시되며, 기동 시 인메모리 휘발 저장임을 알리는 `WARN` 로그가 출력됩니다. `SIGTERM`/`SIGINT` 수신 시 진행 중인 코퍼스 적재 태스크를 `abort`하고 정상 종료 코드 `0`을 반환합니다.

### 요청 예시

```bash
# 헬스체크
curl http://localhost:8080/health

# 아이템 생성 (API_KEY 설정 필수; 미설정 + ALLOW_UNAUTHENTICATED_WRITES 미지정 시 401 DenyAll)
curl -X POST http://localhost:8080/api/items \
  -H "Content-Type: application/json" \
  -H "x-api-key: <YOUR_SECRET>" \
  -d '{"title": "Autonomous Science Search", "content": "Rust Inverted Index + Okapi BM25 ranking"}'

# BM25 관련도 순위 검색
curl "http://localhost:8080/api/items/search?q=rust+bm25&limit=5"

# 노드 부하 프로브 스냅샷 (REST + gRPC 공유 집계)
curl http://localhost:8080/internal/probe
```

---

## 프로젝트 구조 (Cargo Workspace 아키텍처)

> 타입 주도 도메인 설계(Newtype · `thiserror`), 제네릭 전염 없는 닫힌 `enum ItemRepo` 정적 디스패치, Tower 미들웨어 구성(Composition)을 코어로 두고 `grpc-service`는 `rust-api`를 거치지 않고 `domain`과 `search-core`에 직접 의존합니다.

```text
├── src/                                # [Unified REST + optional gRPC Server (`rust-api`)]
│   ├── main.rs                         # 엔트리포인트: 로깅, DI 조립, ExitCode 반환 (lib 내 process::exit 금지)
│   ├── lib.rs                          # 라이브러리 모듈 & `domain` / `search_core` / `grpc_service` 재노출
│   ├── server.rs                       # 단일 프로세스 듀얼 포트 구동, 로더·서버 조기 에러 감시 & Graceful Shutdown
│   ├── loader.rs                       # 백그라운드 JSONL 스트리밍 로더 (`take(128 KiB + 1)` 라인 캡 + `/ready` 게이트)
│   ├── config.rs                       # 환경변수 1회 로드, Fail-closed `WritePolicy` 결정 및 범위 검증
│   ├── telemetry.rs                    # 구조화 로깅 초기화 & SIGTERM/Ctrl+C Graceful Shutdown
│   ├── cli.rs                          # 컨테이너 자체 TCP 헬스체크 프로브 (`--healthcheck`)
│   ├── store/
│   │   └── mod.rs                      # 닫힌 다형성 enum ItemRepo & ReadinessStatus 열거형
│   └── http/
│       ├── mod.rs                      # Axum Router + Tower 미들웨어 + warmup_write_gate + /internal/probe
│       ├── handler.rs                  # HealthCheck/Readiness + Keyset 페이징 CRUD / BM25 검색 핸들러
│       ├── middleware.rs               # 최소 권한 CORS, Fail-closed API Key 인증, 워밍업 쓰기 503 게이트
│       ├── probe.rs                    # `domain::LoadTracker` / `RifGuard` 재노출 + REST 503 Load Shedding
│       └── error.rs                    # `HttpError(AppError)` Orphan-Rule-safe IntoResponse 변환
├── crates/
│   ├── domain/                         # [Core Domain] 외부 웹/DB 프레임워크 의존성 Zero
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── auth.rs                 # 상수 시간 비교 (constant_time_eq) & Fail-closed WritePolicy
│   │   │   ├── load.rs                 # REST·gRPC 공유 Lock-free CAS LoadTracker / RAII RifGuard
│   │   │   ├── model.rs                # Newtype, PageCursor/PageQuery/ItemPage, Item, ScoredItem
│   │   │   ├── error.rs                # thiserror 기반 AppError
│   │   │   └── port.rs                 # ItemRepository 저장소 계약 (`search-core` 전용)
│   │   └── tests/                      # 도메인 모델·페이지 커서·인증/WritePolicy 테스트
│   ├── search-core/                    # [Pure Search Engine] 웹/gRPC/OpenSearch/DB 의존성 Zero
│   │   ├── src/
│   │   │   ├── lib.rs                  # SearchEngine (64-Shard RwLock + 밀집 u32 BM25 Top-K + Keyset + index_batch)
│   │   │   └── analyzer.rs             # 과학 논문 분석기 (TECH_TOKENS 경계, 불용어 73종 match, 단일 stemmer)
│   │   ├── benches/bm25_bench.rs       # criterion 마이크로 벤치마크 (REAL_ARXIV_PAPERS 기준)
│   │   └── tests/                      # analyzer_test.rs, search_engine_test.rs, internal/cancel_safety.rs
│   ├── grpc-service/                   # [gRPC Adapter] domain + search-core 직접 의존 tonic 서버
│   │   ├── build.rs
│   │   ├── proto/items.proto
│   │   ├── src/{lib.rs,main.rs}        # GrpcServerConfig, GuardedSearchStream, PermittedTcpStream, WritePolicy
│   │   └── tests/                      # gRPC CRUD/스트리밍/인증/데드라인/연결 상한 테스트
│   └── test-support/                   # [dev-dependencies 전용] 공용 arXiv 픽스처
├── tests/                              # 워크스페이스 HTTP 통합·설정·프로브·ItemRepo·로더/통합 서버 테스트
│   ├── config_and_probe_test.rs
│   ├── integration_test.rs             # REST, API Key/DenyAll 인증, Keyset 페이징, RIF Shedding
│   ├── memory_store_test.rs            # ItemRepo & ReadinessStatus
│   └── unified_and_loader_test.rs      # 워밍업 게이트, take 라인 캡, 조기 종료/시그널 전파, 공유 RIF
├── flake.nix                           # Nix Flakes 재현 가능 개발/빌드 환경 (`flake.lock` 포함)
├── Dockerfile                          # 멀티 스테이지 빌드 (보안 강화 + 자체 헬스체크)
├── k8s/                                # 기본 소규모 Deployment (RollingUpdate), Service, HPA (2~10 Pods)
├── deploy/arxiv-200k/                  # 20만 건 PVC 마운트 단일 Pod 독립 Deployment 예제 (Argo CD k8s/ 분리)
├── docs/images/                        # 벤치마크, Argo CD GitOps, HPA 오토스케일링 실측 캡처
└── .github/workflows/
    └── ci-cd.yaml                      # CI/CD 파이프라인 (PR: RustSec + Clippy + Test + Bench no-run / main: GHCR)
```

---

## 설계 원칙 & 로드맵 (Roadmap)

### 핵심 설계 원칙
1. **엔진별 고유 아키텍처 독립 설계 (억지 공통 포트 배제)**: 순수 Rust 인메모리/임베디드 검색 코어와 OpenSearch 파이프라인을 하나의 최소공통분모 인터페이스에 억지로 끼워 맞추지 않고, 각 엔진의 고유 데이터 모델과 강점에 맞춰 독립 크레이트로 설계합니다.
2. **재사용 가능한 제로 의존성 코어**: 코어 검색 엔진 크레이트는 웹(Axum)·gRPC·외부 클라이언트 의존성을 `0`으로 유지하여, 다른 Rust 프로젝트에서 `Cargo.toml` 의존성 한 줄로 임베딩하거나 `2.0 MB` 컨테이너로 즉시 배포할 수 있게 합니다.
3. **3단 분리 벤치마킹**:
   - `benches/*.rs` (`criterion`, Git 포함): 토크나이저·BM25·Top-K Heap 나노/마이크로초 회귀 측정 (`cargo bench`)
   - `local-labs/` (Git 제외): 대용량 실제 논문 데이터(`arxiv-200k.jsonl`) 기반 E2E `fortio` 부하 테스트 및 메모리/CPU 프로파일링
   - [jinhosoon/rdb-benchmark-lab](https://github.com/jinhosoon/rdb-benchmark-lab): 외부 RDB(PostgreSQL 16 vs MySQL 8.4) 10만 건 비교 아카이브

### 단계별 진행 로드맵
- **[완료] Foundation (PR #11)**: 외부 RDB 코드를 [rdb-benchmark-lab](https://github.com/jinhosoon/rdb-benchmark-lab)으로 분리, 순수 Rust 역색인 + Okapi BM25 Top-K 엔진(`6,330 QPS`, `p99 170 µs`), `Arc<Item>` 64-Shard `RwLock`, Keyset 커서 페이징, Lock-free CAS RIF `503` 백프레셔, REST/gRPC 상수 시간 `API_KEY` 인증, `2.0 MB` 컨테이너 · Nix Flake · Argo CD + K8s HPA(`2 → 6` Pod 무중단 증설) 실측 검증
- **[완료] Step 1-A — `crates/search-core` 독립 & 마이크로 벤치마크**: `SearchEngine`을 독립 순수 라이브러리 크레이트(`crates/search-core`)로 추출, `domain::constant_time_eq` 이동으로 `grpc-service → rust-api` 역의존 제거, `criterion` 벤치마크(`benches/bm25_bench.rs`) 및 CI `pull_request` / `clippy` / `cargo bench --no-run` 게이트 추가
- **[완료] Step 1-B — 단일 프로세스 통합 & 과학 논문 분석기 & 200k 로더 (hardening 포함)**: 단일 프로세스 듀얼 포트(`GRPC_PORT` 설정 시 REST+gRPC 동일 `SearchEngine`·`LoadTracker` 공유, 양방향 조기 에러 전파, `SHUTDOWN_DRAIN_TIMEOUT_SECS` 기본 `15s` 상한, `localhost` 등 호스트명 바인딩), 기본 Fail-closed `WritePolicy`(루프백 예외 제거), gRPC `max_connection_age(300s)`/`max_connection_age_grace(30s)` 회수 · `64 KiB` 디코드 상한(`Code::OutOfRange`) · 스트림 본문 데드라인(`Code::DeadlineExceeded`) · 전역 연결/스트림 상한(`C=32`, `M=16`), 과학 논문 분석기(`TECH_TOKENS` 경계, 컴파일러 검증 `match` 영문 불용어 **73종**, 단일 `normalize_scientific_stem`, `U+212A` ASCII 폴딩), `arxiv-200k.jsonl` 스트리밍 로더(`take(128 KiB + 1)`, **`40,642 docs/s`**, `RSS 389.84 MB`), 워밍업 쓰기 게이트(`503 + Retry-After: 5` / `UNAVAILABLE`, 실패 시 `exit 1`), [deploy/arxiv-200k/deployment.yaml](deploy/arxiv-200k/deployment.yaml) 예제 + 코어 고정 7회 중앙값 실측(`server 0-3` / `loadgen 4-5`, `-r 0.00001`: `q=quantum` **`20,786 QPS`** / `p99 1.44 ms`, Keyset `94,316 QPS` / `p99 0.346 ms`, REST+gRPC 병행 `8,856 QPS` + `10,401 streams/s`, `MAX_CONCURRENCY=2` 공유 차단 `2,257,856`건 및 `rif=0` 복귀)
- **[예정] Step 2 — `crates/opensearch-pipeline` (독립 설계)**: OpenSearch 과학 논문 전용 Custom Analyzer·매핑 튜닝, 20만 건 `arxiv-200k.jsonl` 비동기 스트리밍 `_bulk` 색인 파이프라인(메모리·처리량 프로파일링), LM 근거 탐색용 Hybrid Search(BM25 + Vector k-NN / RRF) 및 `search-core` vs `OpenSearch` 실측 비교

## 보안 설계

- **애플리케이션 보안**:
  - 기본 Fail-closed `WritePolicy` (루프백 예외 없음): `API_KEY` 미설정 시 기본 `DenyAll`, 명시적 `ALLOW_UNAUTHENTICATED_WRITES=1` opt-in 시에만 `AllowAll` + `WARN` 로그
  - 최소 권한 CORS 정책 (`ALLOWED_ORIGINS` 기반 Origin 제한 및 명시적 메서드/헤더 허용)
  - 상수 시간 비교(`constant_time_eq`)를 적용한 API Key 인증 미들웨어로 타이밍 공격 완화
  - Newtype(`ItemTitle`, `ItemContent`, `SearchQuery`)으로 잘못된 입력 상태를 컴파일 타임에 차단
  - 요청 본문/gRPC 디코드 크기 제한 (`64 KiB`, gRPC 초과 시 `Code::OutOfRange`), `INITIAL_CORPUS_JSONL` `take(128 KiB + 1)` 라인 캡, 최대 저장 개수(`50,000`개) 제한 및 REST·gRPC 공유 Lock-free CAS `503` / `RESOURCE_EXHAUSTED` Load Shedding으로 메모리 고갈/큐 포화 방어
  - Kubernetes Secret 주입 예시 (실제 Secret 매니페스트·값은 절대 커밋 금지):
    ```bash
    kubectl create secret generic rust-api-secrets --from-literal=api-key='<YOUR_SECRET>'
    ```
- **컨테이너 & Kubernetes 보안 (Pod Security Standards — Restricted)**:
  - Non-root 유저(`UID/GID 10001`), `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `automountServiceAccountToken: false`
  - `curl`/`wget` 없는 자체 바이너리 헬스체크(`rust-api --healthcheck`)
- **CI/CD 공급망 보안**: `contents: read` 최소 권한 원칙 + `rustsec/audit-check` 의존성 취약점 자동 감사

## 배포 (GitOps)

1. `main` 브랜치에 코드 Push
2. GitHub Actions가 Docker 이미지를 빌드하여 GHCR에 Push
3. `k8s/deployment.yaml`의 이미지 태그를 자동 업데이트
4. Argo CD가 변경을 감지하고 Kubernetes 클러스터에 Sync

### Argo CD 실시간 배포 검증 화면 (Arch Linux `kind` 클러스터)

![Argo CD GitOps Deployment](docs/images/argocd-gitops.png)

### Kubernetes 인클러스터 부하 테스트 & HPA 오토스케일링 검증 (`fortio`, 90s)

클러스터 내부에서 `fortio` (`-c 32 -qps 0 -t 90s`)로 `GET /api/items/search?q=rust+bm25+quantum&limit=10`에 최대 부하를 인가하여 HPA 동작과 무중단 처리량을 검증했습니다. 이 과정에서 **`k8s/deployment.yaml`에 고정된 `replicas: 2`와 Argo CD `selfHeal: true`가 HPA의 스케일링을 되돌리는 충돌**을 발견하고, `spec.replicas`를 제거해 HPA에 단일 소유권(Single Source of Truth)을 부여(`8a73364`)하여 해결했습니다.

| 지표 (Fortio 90초, 32 동시 연결) | 수정 전 (HPA vs Argo CD 충돌) | 수정 후 (`spec.replicas` 제거) | 개선 효과 |
|---|---|---|---|
| **HPA Scale-Out** | `2`개 고정 (Argo CD가 롤백) | **`2 → 4 → 6` Pod 정상 증설** | GitOps 드리프트 충돌 해소 |
| **총 처리 요청 수 (90초)** | `844,564` req | **`975,417` req** | **+15.5% 증가** |
| **지속 처리량 (QPS)** | `9,381.0 QPS` | **`10,837.3 QPS`** | **+1,456 QPS 향상** |
| **평균 응답 지연시간** | `3.410 ms` | **`2.952 ms`** (`p50: 0.83ms`, `p90: 3.89ms`) | **-13.4% 단축** |
| **HTTP 200 성공률** | `100.0%` | **`100.0%` (에러 0건)** | 스케일링 중 무중단 유지 |
| **CPU 부하 분산** | `250%` 한계치 포화 지속 | `250%` → **4 Pod 증설 직후 `125%`로 절반 분산** | 즉각적 병목 해소 |

![HPA Scaled to 6 Healthy Pods](docs/images/hpa-scale-6healthy.jpg)

<details>
<summary>HPA 단계별 증설 과정 보기 (<code>2 → 4 → 6</code> Pod 실시간 캡처)</summary>

**1단계: `2 → 4` Pod 증설 시작 (`Progressing`, `8a73364` 반영)**
![HPA Scale 2 to 4](docs/images/hpa-scale-2to4.png)

**2단계: `4 → 6` Pod 2차 증설 (`ContainerCreating`)**
![HPA Scale 4 to 6](docs/images/hpa-scale-4to6.jpg)

</details>

<details>
<summary>실제 구동 중인 Pod 구조화 로그 (<code>tracing</code>) 보기</summary>

![Argo CD Pod Logs](docs/images/argocd-pod-logs.png)

</details>

![Architecture](/architecture.svg)

---

## AI-Assisted Engineering Workflow

이 프로젝트는 **Antigravity (AI Coding Agent)** 및 **MCP 생태계**(`Notion`, `GitHub`, `Context7`, `Sequential Thinking`, `Graphify`)와 페어 프로그래밍 형태로 설계·검증되었습니다.

- **역할 분담 (Human-in-the-Loop)**: 아키텍처 의사결정(헥사고날 → Idiomatic Rust `enum` 다형성·Newtype 전환), 성능 병목 가설 수립(역색인+BM25, `Arc<Item>` 64-Shard `RwLock`, CAS RIF 백프레셔), 실측 검증 및 Kubernetes/Argo CD 트러블슈팅(`RUSTSEC-2026-0543` `jiff` 전환, HPA vs Argo CD `selfHeal` 충돌 해결)의 최종 판단과 검증은 개발자가 직접 주도했습니다.
- **재현성과 검증 원칙**: 모든 변경 코드는 `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`, `nix build`, `fortio` 인클러스터 부하 테스트를 통해 실제 실행 결과로 검증했습니다.
