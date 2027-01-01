# axum-highperf-base

Rust로 직접 만든 **검색 엔진과 API 서버**입니다.
검색 핵심(역색인과 BM25 순위 계산)은 외부 검색 라이브러리나 DB 없이 구현했고, 제목과 본문이 있는 글을 REST나 gRPC로 저장하고 검색할 수 있습니다. 더 큰 규모의 색인을 운영하기 위한 OpenSearch 파이프라인도 별도로 개발하고 있습니다.

성능은 실제 arXiv 논문 20만 건으로 시험했습니다.

![Rust](https://img.shields.io/badge/Rust-000000?style=for-the-badge&logo=rust&logoColor=white)
![Axum](https://img.shields.io/badge/Axum-0.8-orange?style=for-the-badge)
![Nix](https://img.shields.io/badge/Nix_Flakes-5277C3?style=for-the-badge&logo=nixos&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-326CE5?style=for-the-badge&logo=kubernetes&logoColor=white)
![Argo CD](https://img.shields.io/badge/Argo_CD-EF7B4D?style=for-the-badge&logo=argo&logoColor=white)

## 한눈에 보기

| 지금 되는 것 | 아직 안 되는 것 |
|---|---|
| 키워드 검색(BM25), 글 추가·수정·삭제 | 의미로 찾는 벡터 검색 |
| REST와 gRPC를 한 서버에서 제공 | 재시작해도 남는 저장(지금은 메모리에만 저장) |
| 과부하 시 요청을 거절해 서버 보호 | 여러 서버 사이의 데이터 일치 |
| OpenSearch 색인 만들기, 추가·삭제, 교체 명령 | 검색 결과의 정확도 평가 |
| GitHub Actions와 Argo CD로 Kubernetes에 자동 배포 | 한국어 형태소 분석(조사가 붙은 단어는 그대로 입력해야 찾음) |

**논문 20만 건으로 측정한 결과** (PC 1대, 서버 4코어, 동시 연결 16개, 7회 중앙값)

| 항목 | 결과 |
|---|---|
| 검색 처리량 | 검색어에 따라 초당 **3,684 ~ 20,786건** |
| 가장 느린 1%의 응답 시간(p99) | **1.44 ~ 6.99 ms** |
| 20만 건을 읽고 검색 준비까지 | **4.9초** |
| 색인 직후 메모리 | 약 **390 MB** |

*(위 표 제목의 "7회 중앙값"은 검색 처리량과 p99에만 해당하며, 기동·적재 시간과 메모리는 7회 중앙값 표 위 목록의 단일 측정값입니다.)*

측정 방법과 한계는 [상세 벤치마크](#200000건-실제-arxiv-논문arxiv-200kjsonl-186-mb-단일-프로세스-코어-고정-실측-step-1-b-b7f31b1)에 적었습니다.

## 바로 실행해 보기

Docker만 있으면 됩니다. 아래 설정은 인증 없이 쓰기를 허용하므로 내 컴퓨터에서만 사용하세요.

```bash
docker run --rm -p 127.0.0.1:8080:8080 -e ALLOW_UNAUTHENTICATED_WRITES=1 \
  ghcr.io/jinhosoon/axum-highperf-base:1cea260
```

다른 터미널에서 글을 하나 넣고 검색합니다.

```bash
curl -X POST http://localhost:8080/api/items \
  -H "Content-Type: application/json" \
  -d '{"title": "Getting started with Docker", "content": "Run containers on your laptop and publish ports"}'

curl "http://localhost:8080/api/items/search?q=container&limit=5"
```

소스에서 빌드하는 방법은 [빠른 시작](#빠른-시작)을 보세요.

## 아키텍처

```mermaid
flowchart LR
    client["사용자 / 다른 서버"]
    subgraph server["rust-api (프로세스 하나)"]
        rest["REST API"]
        grpc["gRPC API (선택)"]
        guard["인증 · 과부하 차단"]
        core["search-core<br/>역색인 + BM25<br/>(메모리 저장)"]
        rest --> guard
        grpc --> guard
        guard --> core
    end
    client -->|HTTP| rest
    client -->|HTTP/2| grpc

    subgraph pipeline["opensearch-pipeline (별도 명령줄 도구)"]
        cli["색인 만들기 · 교체<br/>문서 추가 · 삭제 · 검색"]
    end
    file["JSONL 파일"] --> cli
    cli --> os[("OpenSearch")]
```

`rust-api`와 `opensearch-pipeline`은 아직 서로 연결되어 있지 않습니다. 두 검색 엔진은 각각 독립적으로 동작합니다.

## 워크스페이스 서비스 구성

| 크레이트 / 바이너리 | 역할 | 프로토콜 / 포트 |
|---|---|---|
| `domain` (`crates/domain/`) | 외부 웹/DB 의존성 없는 순수 도메인 (`Item`, Newtype, `PageCursor`/`ItemPage`, `AppError`, `ItemRepository` Port, `constant_time_eq`, `WritePolicy`, `LoadTracker`/`RifGuard`) | Library Crate |
| `search-core` (`crates/search-core/`) | 웹(Axum)·gRPC·OpenSearch·DB 의존성 **0%** 순수 Rust 검색 엔진 코어 (`Arc<Item>` 64-Shard `RwLock`, 과학 논문 분석기, 밀집 `u32` Okapi BM25 Top-K, `BTreeSet` Keyset, 배치 색인, `criterion` 벤치) | Library Crate |
| `rust-api` (`src/`) | **단일 프로세스 통합 서버** (REST + 선택적 `GRPC_PORT` gRPC 동일 `SearchEngine`·`LoadTracker` 공유, JSONL 스트리밍 로더 + `/ready` 워밍업 게이트, CAS RIF Backpressure) | HTTP/1.1 (`PORT=8080`) + HTTP/2 gRPC (`GRPC_PORT`) |
| `grpc-service` (`crates/grpc-service/`) | `domain` + `search-core` 직접 의존 `tonic` 0.14 gRPC 어댑터 (`rust-api` 내장 통합 또는 단독 바이너리 실행 지원, `TCP_NODELAY`, 연결·스트림 상한, 스트림 본문 데드라인) | Library + Binary (`50051`) |
| `opensearch-pipeline` (`crates/opensearch-pipeline/`) | `ItemRepository`·`rust-api`와 100% 독립된 OpenSearch 3.10.1 파이프라인 (Custom Analyzer·`strict` 매핑, 스트리밍 `_bulk` `128 KiB` 캡·항목별 `429` 재시도·`SIGINT`/`SIGTERM` `refresh_interval` 복구·`_count` 검증, BM25 Query DSL·`_explain`) | Library + CLI (`https` 기본 / `OPENSEARCH_ALLOW_INSECURE=1`) |

> **관련 아카이브**: PostgreSQL 16 (`PgBouncer`) vs MySQL 8.4 InnoDB 10만 건 벤치마크 및 `sqlx` 어댑터 실험은 별도 저장소 [jinhosoon/rdb-benchmark-lab](https://github.com/jinhosoon/rdb-benchmark-lab)로 분리했습니다. 이 저장소는 외부 DB 의존성 없는 **독립 실행형 Rust 검색 엔진 코어**에 집중합니다.
>
> **단일 프로세스 듀얼 포트 & 코퍼스 워밍업 (Step 1-B)**: `rust-api` 실행 시 `GRPC_PORT=50051`을 함께 설정하면 단일 프로세스 안에서 REST(`:8080`)와 gRPC(`:50051`)가 **동일한 `SearchEngine` 인덱스와 단일 `LoadTracker` RIF 예산**을 공유합니다. 또한 `INITIAL_CORPUS_JSONL` 지정 시 백그라운드 스트리밍 적재가 끝날 때까지 `/health`는 `200`, `/ready`는 `503 warming_up`을 반환하고 **쓰기 요청만** 차단(REST `503 + Retry-After: 5`, gRPC `UNAVAILABLE`)하다가 적재 완료 즉시 `200 ready`로 전환됩니다. 적재 실패·패닉 또는 HTTP/gRPC 서버 조기 종료 시 양쪽 리스너를 모두 닫고 종료 코드 `1`로 종료합니다(Kubernetes에서는 `CrashLoopBackOff`로 즉시 드러남).
>
> **메모리 전용 저장 · 결정론적 코퍼스 ID 한계**:
> - `search-core`는 **메모리 전용**입니다. API로 추가·수정한 내용과 삭제한 상태는 재시작하면 사라지며, 코퍼스 JSONL에서 삭제한 문서는 재기동 시 다시 적재됩니다.
> - 쓰기를 받는 구성은 **Pod 1개로만** 운영해야 합니다. `k8s/` 데모는 최소 `2`개 Pod(HPA `2~10`)로 동작하므로 쓰기 결과가 Pod마다 달라집니다.
> - 여러 Pod에서의 일관된 쓰기와 영구 저장은 **Step 2 예정**(OpenSearch 파이프라인 · 쓰기 REST API)입니다.
> - 코퍼스 문서의 `id`는 `UUID v5`(동일 코퍼스 재적재 시 동일 ID), `created_at`은 **실제 제출 시각이 아니라 arXiv ID의 연월(`YYMM.NNNN`/`YYMM.NNNNN` → 해당 월 1일 00:00 UTC)**이며 미지정·비정규 ID는 `UNIX_EPOCH`입니다.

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

### 왜 Elasticsearch가 아니라 OpenSearch인가 & 200,000건 3-엔진 키워드 실측 비교 (`9b631a0`)

#### 왜 Elasticsearch가 아니라 OpenSearch인가
- **확정 엔진**: **OpenSearch `3.10.1`** (`opensearchproject/opensearch@sha256:e4376b22e50c281676aba06a35eefcb28c6481d956ac751c71f2a4551eb4a108`, Lucene `10.6.0`).
- **핵심 결정 이유**: 추후 하이브리드 검색에 쓸 **내장 RRF(Reciprocal Rank Fusion)**가 OpenSearch에는 무료로 기본 포함되어 있는 반면, Elasticsearch `9.5.9`에서는 Enterprise 라이선스가 필요합니다(체험판 미사용 원칙).
- **키워드 검색 & 적재 해석**: 20만 건 `arxiv-200k.jsonl` 7회 중앙값에서 OpenSearch `3.10.1`이 Elasticsearch `9.5.9` (무료 Basic) 대비 QPS가 `6~14%` 높고 `p99`가 `3~10%` 짧았으나 실행 간 편차 범위이므로 엔진 선택 근거로 사용하지 않았습니다. 또한 적재 시간(`38,271 ms` vs `74,425 ms`)은 **1회 측정** 결과이며 적재 직후 세그먼트 수가 OpenSearch `2개`, Elasticsearch `6개`로 달랐으므로 우열을 단정하지 않습니다.
- **미측정 범위 및 재검토 조건**: Elasticsearch의 벡터 검색 속도·Recall 및 두 엔진의 정답셋 기반 검색 품질은 측정하지 않았습니다(벡터 비교 미실시). 내장 RRF 라이선스 조건이 변경되거나 Elasticsearch 전용 기능이 필요해질 때 재검토합니다.

#### 1) 비교 환경 · 이미지 Digest · 불가피한 설정 차이

| 항목 | OpenSearch `3.10.1` | Elasticsearch `9.5.9` (무료 Basic) | `search-core` (`rust-api`) |
|---|---|---|---|
| **이미지 / 버전** | `opensearchproject/opensearch:3.10.1` (Lucene `10.6.0`) | `docker.elastic.co/elasticsearch/elasticsearch:9.5.9` (Lucene `10.5.2`) | Rust 단일 바이너리 (`9b631a0`) |
| **Digest / 라이선스** | `sha256:e4376b22e50c281676aba06a35eefcb28c6481d956ac751c71f2a4551eb4a108` | `sha256:6c764ee6c0ba9b3abc25d153b726c59e221b9c0aa12acb5d0edb322d0e79b14b` · `/_license`: `basic` (`active`) | — |
| **실행 격리** | Docker `--cpuset-cpus=0-3`, `2 GiB` Heap, `4 GiB` 메모리 상한 (단독) | Docker `--cpuset-cpus=0-3`, `2 GiB` Heap, `4 GiB` 메모리 상한 (단독) | `taskset -c 0-3` 네이티브 프로세스 (단독) |
| **부하기 / 조건** | `fortio -r 0.00001 -p 50,75,90,95,99,99.9 -c 16 -qps 0 -t 10s` (`cpu 4-5`, 1 warmup + 7-run, `performance`, `kind` 정지) | 좌동 | 좌동 |

#### 2) 200,000건 적재 (`1회 측정`) · 메모리 · 색인 크기 · 쿼리 전후 세그먼트 수

| 엔진 | 전체 적재 시간 (`1회 측정`) | 적재 속도 (`1회 측정`) | 검증 문서 수 | 클라이언트 `VmHWM` | 서버 메모리 (적재 후 / 부하 후) | `cgroup memory.peak` | 디스크 색인 크기 | 세그먼트 수 (쿼리 전 / 후) |
|---|---|---|---|---|---|---|---|---|
| **OpenSearch `3.10.1`** | `38,271 ms` (`36,280` + `1,989 ms`) | `5,225.89 docs/s` (`retried=0`) | `200,000` | `45,004 KiB` (`43.95 MiB`) | `2.707 GiB` / `2.801 GiB` | `3,456,577,536 B` (`3,296.45 MiB`) | `166,851,466 B` (`159.12 MiB`) | `2` / `2` |
| **Elasticsearch `9.5.9` Basic** | `74,425 ms` (`74,107` + `307 ms`) | `2,687.27 docs/s` (`retried=0`) | `200,000` | `42,420 KiB` (`41.43 MiB`) | `2.863 GiB` / `3.021 GiB` | `3,427,971,072` / `3,466,567,680 B` | `168,802,040 B` (`160.98 MiB`) | `6` / `6` |
| **`search-core`** | `5,002.92 ms` (기동+스트리밍) | — | `200,000` | — | `399,612 KiB` / `405,620 KiB` RSS | — | — | — |

#### 3) 200,000건 키워드 검색 성능 비교 (`7-run` 중앙값 · min–max · IQR, `limit=10`, 단위 `ms`)

| 질의 | 엔진 | QPS 중앙값 (`min–max`, `IQR`) | `avg` | `p50` | `p75` | `p90` | `p95` | `p99` (`IQR`) | `p99.9` | 부하기 CPU (`cpu4-5`) | 총 `200` / 실패 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| **`quantum`** | OpenSearch `3.10.1` | `5,998.17` (`4,114.52–6,014.19`, `96.66`) | `2.667` | `2.344` | `3.340` | `4.458` | `5.261` | `6.933` (`0.181`) | `9.189` | `37.94% / 200%` | `400,515` / `0` |
| **`quantum`** | ES `9.5.9` Basic | `5,369.01` (`3,446.03–5,386.38`, `381.32`) | `2.979` | `2.600` | `3.683` | `4.876` | `5.785` | `7.688` (`0.750`) | `10.261` | `35.92% / 200%` | `350,185` / `0` |
| **`quantum`** | `search-core` | `19,793.32` (`19,679.43–19,992.76`, `70.26`) | `0.808` | `0.814` | `0.995` | `1.157` | `1.239` | `1.380` (`0.006`) | `1.600` | `37.10% / 200%` | `1,386,704` / `0` |
| **`neural networks and learning`** | OpenSearch `3.10.1` | `4,725.62` (`4,563.66–4,772.20`, `34.09`) | `3.385` | `2.980` | `4.223` | `5.475` | `6.363` | `8.163` (`0.135`) | `12.437` | `50.30% / 200%` | `329,839` / `0` |
| **`neural networks and learning`** | ES `9.5.9` Basic | `4,161.39` (`4,041.01–4,169.63`, `5.80`) | `3.844` | `3.438` | `4.764` | `6.122` | `7.002` | `8.893` (`0.057`) | `13.740` | `32.00% / 200%` | `290,190` / `0` |
| **`neural networks and learning`** | `search-core` | `11,708.65` (`11,249.33–11,870.31`, `232.86`) | `1.366` | `1.329` | `1.691` | `1.978` | `2.251` | `2.458` (`0.019`) | `2.689` | `26.30% / 200%` | `817,648` / `0` |
| **`quark-antiquark energies`** | OpenSearch `3.10.1` | `3,586.40` (`3,483.14–3,644.06`, `62.35`) | `4.460` | `4.086` | `5.455` | `6.821` | `7.760` | `9.606` (`0.312`) | `16.974` | `29.06% / 200%` | `251,646` / `0` |
| **`quark-antiquark energies`** | ES `9.5.9` Basic | `3,372.90` (`3,164.77–3,375.81`, `58.73`) | `4.742` | `4.465` | `5.836` | `7.231` | `8.071` | `9.902` (`1.476`) | `16.727` | `28.80% / 200%` | `233,524` / `0` |
| **`quark-antiquark energies`** | `search-core` | `3,576.70` (`3,550.24–3,625.56`, `40.78`) | `4.472` | `4.390` | `5.442` | `6.086` | `6.608` | `7.245` (`0.408`) | `8.513` | `16.14% / 200%` | `250,809` / `0` |

> **비교 해석 시 유의사항**:
> - **`search-core` 비대칭 조건**: `search-core`는 호스트 네이티브 프로세스로 실행되어 **Docker 네트워크를 거치지 않았고 영구 저장(디스크 색인·translog·복구)이 없는 순수 메모리 구조**입니다. OpenSearch `3.10.1`과 Elasticsearch `9.5.9`는 Docker 브리지/네트워크(`127.0.0.1:9200`)와 디스크 영구 저장 위에서 동작합니다.
> - **질의별 처리량**: `quantum`과 `neural networks and learning`에서는 `search-core`의 처리량이 높지만, **`quark-antiquark energies`에서는 `search-core`(`3,576.70 QPS`)와 OpenSearch `3.10.1`(`3,586.40 QPS`)의 처리량이 비슷합니다.**
> - **적재 시간 및 세그먼트 수**: 위 20만 건 적재 수치는 모두 **1회 측정** 결과이며, 적재 완료 시점의 세그먼트 수가 OpenSearch `2개`, Elasticsearch `6개`(쿼리 전후 `2/2`, `6/6` 유지)로 달랐습니다.
> - **분석기 차이**: 두 엔진 모두 `TECH_TOKENS`(`c++`, `c#`, `f#`, `g++` 단어 경계 보존, `c++11` → `["c", "11"]`), 복합어 동시 추출(`quark-antiquark` + `quark` + `antiquark`), 영문 불용어 73종 제거를 적용하지만, `search-core`는 단일 `normalize_scientific_stem`을, OpenSearch `scientific_paper_analyzer`는 Lucene `word_delimiter_graph` + 다단계 `porter_stem`을 사용합니다.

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

# 로컬 OpenSearch 3.10.1 실행 (개발 전용, http://127.0.0.1:9200, 보안 플러그인 비활성)
docker compose -f deploy/opensearch-local/compose.yaml up -d --wait
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- init --file local-labs/datasets/arxiv-200k.jsonl --alias papers --shards 1 --replicas 0
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- upsert --file delta.jsonl --alias papers
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- delete --ids-file delete-ids.txt --alias papers
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- status --alias papers
# 검색 무중단 색인 교체 (복사 중 쓰기 거부; 옛 색인은 잠긴 채 보존)
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- rebuild --alias papers
# rebuild 프로세스가 끝난 것을 확인한 뒤에만 실행 (index.blocks.write만 해제)
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- unlock --alias papers
# 실험용(단독 색인 전용): alias이거나 alias가 붙은 운영 색인은 ingest에서 거부됨
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- create-index --index arxiv_v1 --shards 1 --replicas 0
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- ingest --index arxiv_v1 --file local-labs/datasets/arxiv-200k.jsonl
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- search --index papers --query "quark-antiquark energies" --limit 5
OPENSEARCH_ALLOW_INSECURE=1 OPENSEARCH_URL=http://127.0.0.1:9200 cargo run --release -p opensearch-pipeline -- explain --index papers --id 0704.0001 --query "quark-antiquark energies"
```

> **OpenSearch alias 쓰기·교체 명령 사용 시 주의 (알고 있는 한계)**:
> - `rebuild`는 **검색만 무중단**이며, 복사·교체 동안 **쓰기는 거부**됩니다(`200,000`건 실측 중앙값: 총 `100.3 s`, 쓰기 차단 `96.2 s`).
> - `rebuild`는 반드시 한 번에 하나만 실행하세요. 겹치면 alias가 교체된 뒤 오류가 날 수 있고, 그 사이의 쓰기가 옛 색인에만 남을 수 있습니다. CRITICAL 오류가 나오면 옛 색인을 지우기 전에 확인하고 복구하세요.
> - `rebuild` 시 디스크에 색인 **두 벌**이 들어갈 공간이 필요합니다(옛 색인은 자동 삭제되지 않고 잠긴 채 남습니다).
> - `upsert` 재시도가 같은 논문의 더 최신 쓰기를 덮을 수 있습니다(쓰기 API 도입 시 버전 확인과 함께 다룰 예정).
> - 예전에 삭제한 ID도 `upsert` 파일에 포함되어 있으면 다시 생성됩니다.
> - `ingest`는 실험용이며, 대상이 alias이거나 alias가 붙은 운영 색인이면 거부됩니다.
> - `unlock`은 `index.blocks.write`만 해제하며 `read_only` / `read_only_allow_delete`는 해제하지 않습니다.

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
| `rust-api` / `grpc-service` | `MAX_CONCURRENCY` | `1024` | REST + gRPC **공유**(단독 실행 시 gRPC 전용) RIF 백프레셔 임계치 (`503` / `RESOURCE_EXHAUSTED`, `Semaphore::MAX_PERMITS` 상한 검증) |
| `rust-api` / `grpc-service` | `MAX_IN_MEMORY_ITEMS` | `50000` | 검색 엔진 최대 저장 항목 수 (20만 건 적재 시 `250000` 등 지정; 기본 K8s `128Mi` 메모리 제한 초과) |
| `rust-api` | `INITIAL_CORPUS_JSONL` | *(미설정 시 비활성화)* | 기동 시 백그라운드 스트리밍 적재할 JSONL(`{"arxiv_id"?: "...","title","content"}`) 경로 (`128 KiB` 라인 캡; 결정론적 `UUID v5`, 중복 ID 거부, 완료 전 쓰기 차단·실패 시 `exit 1`) |
| `rust-api` | `GRPC_HOST` / `GRPC_PORT` | `HOST` / *(미설정 시 비활성화)* | `GRPC_PORT`(예: `50051`) 설정 시 단일 프로세스 안에서 동일 인덱스·`LoadTracker`를 공유하는 gRPC 리스너 동시 기동 |
| `rust-api` / `grpc-service` | `GRPC_MAX_CONNECTIONS` | `32` | gRPC 전역 최대 동시 TCP 연결 수 `C` (초과 시 OS `listen` backlog 대기) |
| `rust-api` / `grpc-service` | `GRPC_MAX_CONCURRENT_STREAMS` | `16` | gRPC 연결당 최대 동시 HTTP/2 스트림 수 `M` |
| `rust-api` / `grpc-service` | `SHUTDOWN_DRAIN_TIMEOUT_SECS` | `15` | Graceful shutdown 시 HTTP+gRPC 합산 drain 대기 상한(범위 `1~300`초; Kubernetes에서는 `terminationGracePeriodSeconds`, 현재 `30`초보다 짧아야 함) |
| `grpc-service` (단독 바이너리) | `GRPC_HOST` / `GRPC_PORT` | `0.0.0.0` / `50051` | 단독 gRPC 서버 실행 시 바인딩 호스트 및 포트 |
| `opensearch-pipeline` | `OPENSEARCH_URL` | `https://127.0.0.1:9200` (insecure 시 `http://127.0.0.1:9200`) | OpenSearch 엔드포인트 (`https://` 기본; 임베디드 자격증명 불가) |
| `opensearch-pipeline` | `OPENSEARCH_ALLOW_INSECURE` | `false` | `1`/`true` 명시 시에만 평문 `http://` 허용 (단, **`http://`에서는 비밀번호/API 키 전송 무조건 거부**) |
| `opensearch-pipeline` | `OPENSEARCH_USER` / `OPENSEARCH_PASSWORD` | *(미설정)* | `https://` Basic 인증 자격증명 (`OPENSEARCH_API_KEY`와 동시 설정 불가) |
| `opensearch-pipeline` | `OPENSEARCH_API_KEY` | *(미설정)* | `https://` `Authorization: ApiKey <key>` 인증 키 |
| `opensearch-pipeline` | `OPENSEARCH_TIMEOUT_SECS` / `OPENSEARCH_MAX_RESPONSE_BYTES` | `30` / `16777216` (`16 MiB`) | 요청+본문 전체 타임아웃(`1~300s`) 및 응답 본문 바이트 상한(`4 KiB~64 MiB`) |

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
│   ├── opensearch-pipeline/            # [Independent OpenSearch Pipeline] ItemRepository/rust-api 비의존
│   │   ├── src/{lib.rs,main.rs,cli.rs,client.rs,bulk.rs,config.rs,error.rs,mapping.rs,model.rs,query.rs}
│   │   ├── src/lifecycle/              # alias 생명주기 (`mod.rs`, `init.rs`, `write.rs`, `status.rs`, `rebuild.rs`)
│   │   ├── benches/pipeline_bench.rs   # criterion 마이크로 벤치마크
│   │   └── tests/                      # unit_and_dsl, offline_pipeline, lifecycle_mock, rebuild_mock, live_opensearch, common/, internal/
│   └── test-support/                   # [dev-dependencies 전용] fixtures.rs, temp.rs, log_buf.rs, child.rs
├── tests/                              # 워크스페이스 HTTP 통합·설정·프로브·ItemRepo·로더/통합 서버·종료 신호 테스트
│   ├── config_and_probe_test.rs
│   ├── integration_test.rs             # REST, API Key/DenyAll 인증, Keyset 페이징, RIF Shedding
│   ├── memory_store_test.rs            # ItemRepo & ReadinessStatus
│   ├── shutdown_signal_test.rs         # rust-api 바이너리 SIGINT/SIGTERM 정상 종료 검증 (별도 프로세스)
│   └── unified_and_loader_test.rs      # 워밍업 게이트, take 라인 캡, 조기 종료/시그널 전파, 공유 RIF
├── flake.nix                           # Nix Flakes 재현 가능 개발/빌드 환경 (`flake.lock` 포함)
├── Dockerfile                          # 멀티 스테이지 빌드 (보안 강화 + 자체 헬스체크)
├── k8s/                                # 기본 소규모 Deployment (RollingUpdate), Service, HPA (2~10 Pods)
├── deploy/arxiv-200k/                  # 20만 건 PVC 마운트 단일 Pod 독립 Deployment 예제 (Argo CD k8s/ 분리)
├── deploy/opensearch-local/            # 로컬 개발·테스트 전용 OpenSearch 3.10.1 compose (보안 비활성, 127.0.0.1)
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
- **[진행 중] Step 2 — `crates/opensearch-pipeline` (OpenSearch `3.10.1` 확정, 독립 설계)**:
  - **엔진 비교·확정 및 어휘 파이프라인·스트리밍 `_bulk` 적재기** (**구현·실측 완료**, PR #21): `ItemRepository`/`rust-api` 비의존 크레이트, 과학 논문 Custom Analyzer(`TECH_TOKENS`, `word_delimiter_graph`, 73종 불용어, `porter_stem`) 및 `dynamic: "strict"` 매핑, 스트리밍 `_bulk` 적재기(`128 KiB` 라인 캡, 항목별 `429` 재시도, `SIGINT`/`SIGTERM` `refresh_interval` 복구, `_count` 검증), BM25 Query DSL/`_explain`, OpenSearch `3.10.1` vs ES `9.5.9 Basic` vs `search-core` 20만 건 키워드 비교
  - **alias 기반 쓰기·상태 명령 (`init` · `upsert` · `delete` · `status`)** (**구현·검증 완료**, PR #26): `require_alias=true`, `ingest` 운영 색인 거부, `_refresh`/`_count` `_shards.failed > 0` 오류 처리, 잠금 `403` 무재시도, `"1s"` 복구 3회 `await` 재시도, `watch::Sender` drop 거짓 취소 방지(`wait_for_cancel`), 실제 OpenSearch `3.10.1` 라이브 검증 완료
  - **검색 무중단 색인 교체·잠금 해제 (`rebuild` · `unlock`)** (**구현·실측 완료**, `feat/opensearch-rebuild`): `WriteBlockGuard`, 샤드별 `max_seq_no`(`-1` 포함) 검증, `is_write_index: true` 동시 `init` 차단, 30초 단일 비재시도 alias 교체, `cluster_block_exception` 전용 `WriteBlocked`, `200,000`건 `rebuild` 3회 실측(OpenSearch `3.10.1`, `cpuset 0-3`, `2 GiB` Heap, `1` shard/`0` replica): 총 **`105.7 / 100.3 / 94.0 s`**(중앙값 **`100.3 s`**), **쓰기 차단 `101.6 / 96.2 / 92.7 s`**(중앙값 **`96.2 s`**)
  - **예정**:
    - 벡터 k-NN(`384`차원 `bge-small-en-v1.5`) 및 내장 Hybrid RRF 검색
    - 논문 추가·수정·삭제 쓰기 REST API (`crates/opensearch-api`)
    - Kubernetes StatefulSet·TLS·보안 플러그인 활성화 배포 (`deploy/opensearch-k8s/`)
    - BEIR SciFact 검색 품질 평가 및 최종 비교 측정

## 보안 설계

- **애플리케이션 보안**:
  - 기본 Fail-closed `WritePolicy` (루프백 예외 없음): `API_KEY` 미설정 시 기본 `DenyAll`, 명시적 `ALLOW_UNAUTHENTICATED_WRITES=1` opt-in 시에만 `AllowAll` + `WARN` 로그
  - 최소 권한 CORS 정책 (`ALLOWED_ORIGINS` 기반 Origin 제한 및 명시적 메서드/헤더 허용)
  - 상수 시간 비교(`constant_time_eq`)를 적용한 API Key 인증 미들웨어로 타이밍 공격 완화
  - Newtype(`ItemTitle`, `ItemContent`, `SearchQuery`)으로 검증을 통과한 값만 도메인 타입으로 만들 수 있게 제한(값 검사는 실행 중에 수행)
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

```mermaid
flowchart LR
    dev["개발자"] -->|PR 머지| repo["GitHub main"]
    repo --> ci["GitHub Actions<br/>검사 · 테스트 · 이미지 빌드"]
    ci -->|이미지 저장| ghcr["GHCR"]
    ci -->|이미지 태그 갱신| manifest["k8s/deployment.yaml"]
    manifest -->|변경 감지| argo["Argo CD"]
    argo -->|자동 반영| pods["rust-api Pod 2~10개"]
    ghcr -->|이미지 내려받기| pods
    hpa["HPA<br/>CPU 50% 기준"] -->|개수 조절| pods
    svc["Service (ClusterIP)"] --> pods
```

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

---

## AI-Assisted Engineering Workflow

이 프로젝트는 **Antigravity (AI Coding Agent)**, **Claude Code**, **MCP 생태계**(`Notion`, `GitHub`, `Context7`, `Sequential Thinking`, `Graphify`)와 협업하여 설계·검증되었습니다.

- **역할 분담 (Human-in-the-Loop)**: 구현은 **Antigravity**, 코드 리뷰와 검증은 **Claude Code**, 최종 판단과 머지는 **개발자**가 맡았습니다. 아키텍처 의사결정(헥사고날 → Idiomatic Rust `enum` 다형성·Newtype 전환), 성능 병목 가설 수립(역색인+BM25, `Arc<Item>` 64-Shard `RwLock`, CAS RIF 백프레셔), 실측 검증 및 Kubernetes/Argo CD 트러블슈팅(`RUSTSEC-2026-0543` `jiff` 전환, HPA vs Argo CD `selfHeal` 충돌 해결)의 최종 판단과 검증은 개발자가 직접 주도했습니다.
- **재현성과 검증 원칙**: 모든 변경 코드는 `cargo test --workspace`, `cargo clippy --workspace --all-targets -- -D warnings`, `nix build`, `fortio` 인클러스터 부하 테스트를 통해 실제 실행 결과로 검증했습니다.
