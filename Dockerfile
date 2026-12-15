# ──────────────────────────────────────────────
# Stage 1: Build
# ──────────────────────────────────────────────
FROM rust:1-slim AS builder

WORKDIR /app

# 의존성 캐싱: 워크스페이스 Cargo.toml/lock만 먼저 복사하여 레이어 캐시 활용
COPY Cargo.toml Cargo.lock* ./
COPY crates/domain/Cargo.toml ./crates/domain/Cargo.toml
COPY crates/store-postgres/Cargo.toml ./crates/store-postgres/Cargo.toml
COPY crates/store-mysql/Cargo.toml ./crates/store-mysql/Cargo.toml
COPY crates/grpc-service/Cargo.toml ./crates/grpc-service/Cargo.toml
COPY crates/test-support/Cargo.toml ./crates/test-support/Cargo.toml
RUN mkdir -p src crates/domain/src crates/store-postgres/src crates/store-mysql/src crates/grpc-service/src crates/test-support/src && \
    echo "" > src/lib.rs && \
    echo "fn main() {}" > src/main.rs && \
    echo "" > crates/domain/src/lib.rs && \
    echo "" > crates/store-postgres/src/lib.rs && \
    echo "" > crates/store-mysql/src/lib.rs && \
    echo "" > crates/grpc-service/src/lib.rs && \
    echo "fn main() {}" > crates/grpc-service/src/main.rs && \
    echo "" > crates/test-support/src/lib.rs && \
    cargo build --release -p rust-api && \
    rm -rf src crates/domain/src crates/store-postgres/src crates/store-mysql/src

# 실제 소스 복사 후 빌드
COPY crates/domain/src ./crates/domain/src
COPY crates/store-postgres/build.rs ./crates/store-postgres/build.rs
COPY crates/store-postgres/migrations ./crates/store-postgres/migrations
COPY crates/store-postgres/src ./crates/store-postgres/src
COPY crates/store-mysql/build.rs ./crates/store-mysql/build.rs
COPY crates/store-mysql/migrations ./crates/store-mysql/migrations
COPY crates/store-mysql/src ./crates/store-mysql/src
COPY src ./src
RUN touch crates/domain/src/lib.rs crates/store-postgres/src/lib.rs crates/store-mysql/src/lib.rs src/lib.rs src/main.rs && cargo build --release -p rust-api

# ──────────────────────────────────────────────
# Stage 2: Runtime (경량 + 보안)
# ──────────────────────────────────────────────
FROM debian:bookworm-slim AS runtime

# 최소 런타임 의존성만 설치, 캐시 제거
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# 비 root 사용자 생성
RUN groupadd --gid 10001 appgroup && \
    useradd --uid 10001 --gid appgroup --shell /bin/false --create-home appuser

# 바이너리 복사 (실행 권한만)
COPY --from=builder --chmod=555 /app/target/release/rust-api /usr/local/bin/rust-api

USER appuser
EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
    CMD ["rust-api", "--healthcheck"]

ENTRYPOINT ["rust-api"]
