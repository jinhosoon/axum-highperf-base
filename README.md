# axum-highperf-base (Rust REST · gRPC & In-Memory BM25 Search Engine)

> Axum 0.8 기반 고성능 비동기 백엔드 + `Arc<Item>` 64-Shard `RwLock` + 인메모리 역색인(Okapi BM25) + CAS RIF 백프레셔 + `tonic` gRPC 스트리밍 + Nix Flake + Argo CD GitOps 파이프라인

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
| `domain` (`crates/domain/`) | 외부 웹/DB 의존성 없는 순수 도메인 (`Item`, Newtype, `PageCursor`/`ItemPage`, `AppError`, `ItemRepository` Port) | Library Crate |
| `store-postgres` (`crates/store-postgres/`) | PostgreSQL 16 Outbound Adapter (`sqlx` 0.8 + `jiff-sqlx`, `GENERATED ALWAYS AS tsvector` + **GIN**, `(created_at DESC, id DESC)` Keyset 인덱스) | Library Crate (`postgres` feature) |
| `store-mysql` (`crates/store-mysql/`) | MySQL 8.4 InnoDB Outbound Adapter (`sqlx` 0.8 + `time`, `seq_id` Clustered PK + `BINARY(16)` UUID + **FULLTEXT Boolean** + OR 전개 Keyset) | Library Crate (`mysql` feature) |
| `rust-api` (`src/`) | 코어 어댑터, `Arc<Item>` 64-Shard `RwLock` + Top-K `BinaryHeap` BM25 + `BTreeSet` Keyset 페이징, `DATABASE_URL` 스킴 기반 PG/MySQL 전환, CAS RIF Backpressure | HTTP/1.1 (`PORT=8080`) |
| `grpc-service` (`crates/grpc-service/`) | `ItemRepo` 재사용 `tonic` 0.14 gRPC 서버 (`Create/Get/Delete`, `SearchItemsStream`), REST와 PG/MySQL 공유 가능, `TCP_NODELAY` 적용 | HTTP/2 gRPC (`GRPC_PORT=50051`) |

## 기술 스택

| 영역 | 기술 |
|---|---|
| **백엔드 / 타입 설계** | Rust, Axum 0.8, Tokio, `thiserror`, Newtype (`ItemTitle`, `ItemContent`, `SearchQuery`), 닫힌 `enum ItemRepo` 정적 다형성 (`postgres://` · `mysql://` 스킴 디스패치) |
| **영속 저장소 (DB)** | **PostgreSQL 16** (`sqlx` 0.8 + `jiff-sqlx`, `STORAGE MAIN` + `LZ4`, `websearch_to_tsquery` + `ts_rank(..., 1)` **GIN FTS**, RVC Keyset) & **MySQL 8.4** (`sqlx` 0.8 InnoDB Clustered `seq_id`, `FULLTEXT Boolean` + 앱 불용어 필터, OR 전개 Keyset, `max_execution_time`), Search Bulkhead & 격리 하네스 |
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
| **릴리스 바이너리 크기** | — | **`2.0 MB`** (`target/release/rust-api`) | LTO + `strip = true` |

![Benchmark Result](docs/images/benchmark-result.png)

---

## 빠른 시작

### 로컬 실행 (Cargo Workspace)

> **사전 요구사항**: `crates/grpc-service` 빌드에 `protoc`(`protobuf-compiler` / `protobuf`) 실행 파일이 필요합니다. 별도로 설치하거나 아래 `nix develop` 셸에 진입하면 바로 빌드·테스트할 수 있습니다.

```bash
# 전체 워크스페이스 테스트 및 Lint 검증
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

# 1) REST API 백엔드 실행 (http://0.0.0.0:8080 — DATABASE_URL 미설정 시 InMemory 모드)
cargo run --release -p rust-api

# 2) PostgreSQL 16 모드 실행 (REST + gRPC 공유 영속 저장소)
docker compose up -d postgres
DATABASE_URL="postgres://app:app_dev_password@127.0.0.1:5432/items" cargo run --release -p rust-api
DATABASE_URL="postgres://app:app_dev_password@127.0.0.1:5432/items" cargo run --release -p grpc-service

# 2-1) PgBouncer Transaction Pooling 모드 (다중 인스턴스 백엔드 연결 상한 제어)
# ※ sqlx 0.8 + PgBouncer 1.21+ 조합에서는 MAX_PREPARED_STATEMENTS >= DB_STATEMENT_CACHE_CAPACITY 및 DB_RUN_MIGRATIONS=false 필수
# ※ PgBouncer는 startup `options`를 무시(IGNORE_STARTUP_PARAMETERS=options)하므로 타임아웃은 PG 서버/Role 기본값(-c statement_timeout=5000) + PgBouncer QUERY_TIMEOUT=6으로 제어
docker compose --profile pgbouncer up -d
DATABASE_URL="postgres://app:app_dev_password@127.0.0.1:6432/items" DB_RUN_MIGRATIONS=false cargo run --release -p rust-api

# 2-2) MySQL 8.4 InnoDB 모드 실행 (`mysql://` 스킴으로 ItemRepo::Mysql 자동 전환)
docker compose --profile mysql up -d --wait mysql
DATABASE_URL="mysql://app:app_dev_password@127.0.0.1:3306/items" cargo run --release -p rust-api
DATABASE_URL="mysql://app:app_dev_password@127.0.0.1:3306/items" cargo run --release -p grpc-service

# 3) DB 어댑터 Feature 조합 검증 (--no-default-features / postgres / mysql)
cargo check -p rust-api --no-default-features
cargo check -p rust-api --no-default-features --features postgres
cargo check -p rust-api --no-default-features --features mysql

# 4) PostgreSQL / PgBouncer / MySQL 라이브 통합 테스트
# ※ `DATABASE_URL`(임시 스키마 `test_<uuid>`)과 `MYSQL_URL`(임시 DB `test_<uuid>`) 테스트는 격리 환경에서 자동 삭제되지만,
#   `PGBOUNCER_URL` 테스트는 PgBouncer의 `IGNORE_STARTUP_PARAMETERS=options` 제약으로 스키마 격리 없이 대상 DB에 직접 쓰기·삭제하므로 전용 테스트 DB에서 실행하세요.
DATABASE_URL="postgres://app:app_dev_password@127.0.0.1:5432/items" \
  PGBOUNCER_URL="postgres://app:app_dev_password@127.0.0.1:6432/items" \
  MYSQL_URL="mysql://app:app_dev_password@127.0.0.1:3306/items" \
  cargo test --workspace -- --ignored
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
docker run -p 8080:8080 rust-api
```

---

## API 레퍼런스

### `rust-api` HTTP REST 엔드포인트

| Method | Endpoint | 설명 | 인증 (`API_KEY` 설정 시) |
|---|---|---|---|
| `GET` | `/health` | **Liveness Probe** (프로세스/HTTP 생존 확인; DB 장애로 인한 재시작 루프 방지) | 불필요 |
| `GET` | `/ready` | **Readiness Probe** (저장소 연결 및 `items` 스키마 준비 검증, 미준비 시 `503 Service Unavailable`) | 불필요 |
| `GET` | `/internal/probe` | 현재 인플라이트 부하 스냅샷 (`rif`, `max_rif`, `latency_ema_us`, `completed_total`, `shed_total`) | 불필요 |
| `GET` | `/api/items?limit=<n>&cursor=<c>` | **Keyset(Cursor) 페이징 조회** (`(created_at DESC, id DESC)`, `limit`: 1~100, 기본 20 → `ItemPage`) | 불필요 |
| `GET` | `/api/items/search?q=<keyword>&limit=<n>` | **역색인 + Okapi BM25 랭킹 검색** (`limit`: 1~100, 기본 10) | 불필요 |
| `GET` | `/api/items/{id}` | 단일 아이템 조회 | 불필요 |
| `POST` | `/api/items` | 아이템 생성 (저장소 + 역색인 동기화) | `x-api-key` 또는 `Bearer` 토큰 |
| `PUT` | `/api/items/{id}` | 아이템 부분 수정 (역색인 갱신) | `x-api-key` 또는 `Bearer` 토큰 |
| `DELETE` | `/api/items/{id}` | 아이템 삭제 (역색인 정리) | `x-api-key` 또는 `Bearer` 토큰 |

> **Breaking Change (`GET /api/items`)**: 무제한 `find_all`을 제거하고 Keyset 커서 페이징을 도입함에 따라, 응답 형식이 기존 `Vec<Item>` JSON 배열에서 `{ items, next_cursor, has_more }` 구조(`ItemPage`)로 변경되었습니다.

### `grpc-service` RPC (`items.v1.ItemService`)

- `CreateItem (CreateItemRequest) returns (ItemReply)` *(쓰기 RPC — `API_KEY` 설정 시 `x-api-key` 또는 `authorization: Bearer <token>` 메타데이터 필수, 미인증 시 `Unauthenticated`)*
- `GetItem (GetItemRequest) returns (ItemReply)`
- `DeleteItem (DeleteItemRequest) returns (DeleteItemReply)` *(쓰기 RPC — `API_KEY` 설정 시 메타데이터 필수)*
- `SearchItemsStream (SearchItemsRequest) returns (stream ScoredItemReply)`

### 환경변수 설정

| 서비스 | 환경변수 | 기본값 | 설명 |
|---|---|---|---|
| `rust-api` | `RUST_LOG` | `rust_api=debug,grpc_service=info,store_postgres=info,store_mysql=info,tower_http=debug` | 로그 레벨 필터 |
| `rust-api` | `ALLOWED_ORIGINS` | *(미설정 시 로컬 기본 오리진)* | 허용할 CORS Origin 목록 (쉼표 구분) |
| `rust-api` / `grpc-service` | `API_KEY` | *(미설정 시 비활성화)* | REST(`POST`/`PUT`/`DELETE`) 및 gRPC(`CreateItem`/`DeleteItem`) 쓰기 보호용 API 키 |
| `rust-api` | `MAX_CONCURRENCY` | `1024` | RIF 백프레셔 / `503` Load Shedding 임계치 (`Semaphore::MAX_PERMITS` 상한 검증) |
| `rust-api` | `MAX_IN_MEMORY_ITEMS` | `50000` | 인메모리 어댑터 최대 저장 항목 수 |
| `rust-api` / `grpc-service` | `DATABASE_URL` | *(미설정 시 InMemory)* | DB 접속 URI (`postgres://`·`postgresql://` → PostgreSQL, `mysql://`·`mariadb://` → MySQL 8.4 자동 전환) |
| `rust-api` / `grpc-service` | `DB_MAX_CONNECTIONS` | `cores * 2` (`4..=32`) | DB 커넥션 풀 최대 연결 수 (`1..=200`, 호스트 코어 수 기반 기본값 산출) |
| `rust-api` / `grpc-service` | `DB_STATEMENT_TIMEOUT_MS` | `5000` | DB 세션 쿼리 타임아웃 ms (`100..=60000` — Direct PG `options` [PgBouncer는 서버/Role 기본값 + `QUERY_TIMEOUT` 백스톱], MySQL `max_execution_time` + `innodb_lock_wait_timeout`) |
| `rust-api` / `grpc-service` | `DB_SEARCH_MAX_CONCURRENCY` | `DB_MAX_CONNECTIONS / 2` | FTS `search()` 전용 Bulkhead 세마포어 상한 (`1..=DB_MAX_CONNECTIONS`) |
| `rust-api` / `grpc-service` | `DB_STATEMENT_CACHE_CAPACITY` | `100` | `sqlx` 커넥션별 Prepared Statement LRU 캐시 크기 (`0..=1000`, PgBouncer `MAX_PREPARED_STATEMENTS` 이하 권장) |
| `rust-api` / `grpc-service` | `DB_RUN_MIGRATIONS` | `true` | 기동 시 SQLx 마이그레이션 실행 여부 (PgBouncer Transaction Pooling·다중 레플리카는 `false` 권장) |
| `grpc-service` | `GRPC_HOST` / `GRPC_PORT` | `0.0.0.0` / `50051` | gRPC 서버 바인딩 호스트 및 포트 |

### 요청 예시

```bash
# 헬스체크
curl http://localhost:8080/health

# 아이템 생성 (API_KEY 설정 시 -H "x-api-key: <KEY>" 추가)
curl -X POST http://localhost:8080/api/items \
  -H "Content-Type: application/json" \
  -d '{"title": "Autonomous Science Search", "content": "Rust Inverted Index + Okapi BM25 ranking"}'

# BM25 관련도 순위 검색
curl "http://localhost:8080/api/items/search?q=rust+bm25&limit=5"

# 노드 부하 프로브 스냅샷
curl http://localhost:8080/internal/probe
```

---

## 프로젝트 구조 (Cargo Workspace 아키텍처)

> 타입 주도 도메인 설계(Newtype · `thiserror`), 제네릭 전염 없는 닫힌 `enum ItemRepo` 정적 디스패치, Tower 미들웨어 구성(Composition)을 코어로 두고 `grpc-service`가 `rust-api`의 도메인/스토리지 계약을 재사용합니다.

```text
├── src/                                # [HTTP Adapter & Memory Engine (`rust-api`)]
│   ├── main.rs                         # 엔트리포인트: 로깅, DI 조립, Axum HTTP 서버
│   ├── lib.rs                          # 라이브러리 모듈 & `domain` 재노출
│   ├── config.rs                       # 환경변수 1회 로드 및 범위 검증
│   ├── telemetry.rs                    # 구조화 로깅 초기화 & SIGTERM/Ctrl+C Graceful Shutdown
│   ├── cli.rs                          # 컨테이너 자체 TCP 헬스체크 프로브 (`--healthcheck`)
│   ├── store/
│   │   ├── mod.rs                      # 닫힌 다형성 enum ItemRepo (0-cost 정적 디스패치)
│   │   └── memory.rs                   # Arc<Item> 64-Shard RwLock + 밀집 u32 BM25 Top-K + BTreeSet Keyset 페이징
│   └── http/
│       ├── mod.rs                      # Axum Router + Tower 미들웨어 + /internal/probe
│       ├── handler.rs                  # HealthCheck + Keyset 페이징 CRUD / BM25 검색 핸들러
│       ├── middleware.rs               # 최소 권한 CORS, 상수 시간 API Key 인증
│       ├── probe.rs                    # Lock-free CAS LoadTracker, RAII RifGuard, 503 Load Shedding
│       └── error.rs                    # `HttpError(AppError)` Orphan-Rule-safe IntoResponse 변환
├── crates/
│   ├── domain/                         # [Core Domain] 외부 웹/DB 프레임워크 의존성 Zero
│   │   ├── src/
│   │   │   ├── lib.rs
│   │   │   ├── model.rs                # Newtype, PageCursor/PageQuery/ItemPage, Item, ScoredItem
│   │   │   ├── error.rs                # thiserror 기반 AppError
│   │   │   └── port.rs                 # ItemRepository 저장소 계약
│   │   └── tests/                      # 도메인 모델·페이지 커서 단위 테스트
│   ├── store-postgres/                 # [Postgres Adapter] sqlx 0.8 + jiff-sqlx + GIN FTS + Keyset
│   │   ├── build.rs
│   │   ├── migrations/
│   │   │   ├── 0001_create_items.sql   # items 테이블 + tsvector GIN + Keyset 인덱스
│   │   │   └── 0002_tune_fts_storage.sql # search_tsv STORAGE MAIN + LZ4 TOAST 압축 튜닝
│   │   ├── src/
│   │   │   └── lib.rs                  # PostgresPoolConfig, PostgresItemRepository (순수 프로덕션 코드)
│   │   └── tests/                      # PostgreSQL 설정·DDL·격리 라이브 테스트
│   ├── store-mysql/                    # [MySQL Adapter] sqlx 0.8 + InnoDB Clustered seq_id + FULLTEXT
│   │   ├── build.rs
│   │   ├── migrations/
│   │   │   └── 0001_create_items.sql   # seq_id PK + BINARY(16) + DATETIME(6) + Keyset + FULLTEXT
│   │   ├── src/
│   │   │   └── lib.rs                  # MysqlPoolConfig, MysqlItemRepository (순수 프로덕션 코드)
│   │   └── tests/                      # MySQL 설정·불용어·DDL·격리 라이브 테스트
│   ├── grpc-service/                   # [gRPC Adapter] tonic HTTP/2 + Protobuf 서버
│   │   ├── build.rs
│   │   ├── proto/items.proto
│   │   ├── src/{lib.rs,main.rs}
│   │   └── tests/                      # gRPC Unary/Streaming 및 REST↔PG/MySQL 공유 스토리지 테스트
│   └── test-support/                   # [dev-dependencies 전용] PG 스키마·MySQL DB 격리 하네스·공용 픽스처
├── tests/                              # 워크스페이스 통합·설정·프로브·인메모리 저장소 테스트 (`internal/` 포함)
│   └── integration_test.rs             # REST, API Key 인증, Keyset 페이징, RIF Shedding 통합 테스트
├── docker/mysql/init/                  # MySQL 8.4 격리 테스트 DB(`test_%`) 권한 초기화 스크립트
├── docker-compose.yml                  # 로컬 PostgreSQL 16 + PgBouncer(--profile pgbouncer) + MySQL 8.4(--profile mysql)
├── flake.nix                           # Nix Flakes 재현 가능 개발/빌드 환경 (`flake.lock` 포함)
├── Dockerfile                          # 멀티 스테이지 빌드 (보안 강화 + 자체 헬스체크)
├── k8s/                                # Deployment (RollingUpdate), Service, HPA (2~10 Pods)
├── docs/images/                        # 벤치마크, Argo CD GitOps, HPA 오토스케일링 실측 캡처
└── .github/workflows/
    └── ci-cd.yaml                      # CI/CD 파이프라인 (RustSec 감사 + Workspace 테스트)
```

## 보안 설계

- **애플리케이션 보안**:
  - 최소 권한 CORS 정책 (`ALLOWED_ORIGINS` 기반 Origin 제한 및 명시적 메서드/헤더 허용)
  - 상수 시간 비교(`constant_time_eq`)를 적용한 API Key 인증 미들웨어로 타이밍 공격 완화
  - Newtype(`ItemTitle`, `ItemContent`, `SearchQuery`)으로 잘못된 입력 상태를 컴파일 타임에 차단
  - 요청 본문 크기 제한 (`64 KiB`), 필드 길이 제한, 최대 저장 개수(`50,000`개) 제한 및 Lock-free CAS `503` Load Shedding으로 메모리 고갈/큐 포화 방어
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
