use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

/// 애플리케이션 런타임 설정
#[derive(Debug, Clone)]
pub struct AppConfig {
    pub host: String,
    pub port: u16,
    pub grpc_host: String,
    pub grpc_port: Option<u16>,
    pub initial_corpus_jsonl: Option<PathBuf>,
    pub allowed_origins: Vec<String>,
    pub api_key: Option<Arc<str>>,
    pub max_concurrency: usize,
    pub max_in_memory_items: usize,
    pub request_timeout_secs: u64,
}

impl AppConfig {
    /// 환경변수에서 설정을 1회 로드 (요청마다 `std::env::var` 시스템 콜을 호출하지 않도록 캐싱)
    pub fn from_env() -> Self {
        let host = std::env::var("HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
        let port = std::env::var("PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(8080);
        let grpc_host = std::env::var("GRPC_HOST").unwrap_or_else(|_| host.clone());
        let grpc_port = Self::parse_optional_port(std::env::var("GRPC_PORT").ok().as_deref());
        let initial_corpus_jsonl =
            Self::parse_optional_path(std::env::var("INITIAL_CORPUS_JSONL").ok().as_deref());

        let allowed_origins = std::env::var("ALLOWED_ORIGINS")
            .ok()
            .map(|val| {
                val.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        let api_key = std::env::var("API_KEY")
            .ok()
            .filter(|k| !k.is_empty())
            .map(Arc::from);

        let max_concurrency =
            Self::parse_max_concurrency(std::env::var("MAX_CONCURRENCY").ok().as_deref());
        let max_in_memory_items = Self::parse_max_in_memory_items(
            std::env::var("MAX_IN_MEMORY_ITEMS").ok().as_deref(),
        );

        Self {
            host,
            port,
            grpc_host,
            grpc_port,
            initial_corpus_jsonl,
            allowed_origins,
            api_key,
            max_concurrency,
            max_in_memory_items,
            request_timeout_secs: 10,
        }
    }

    fn parse_positive_usize_bounded(raw: Option<&str>, default: usize, max: usize) -> usize {
        raw.map(str::trim)
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|&n| (1..=max).contains(&n))
            .unwrap_or(default)
    }

    /// `MAX_CONCURRENCY` 문자열을 Tokio `Semaphore::MAX_PERMITS` 이내의 안전한 양수로 파싱
    pub fn parse_max_concurrency(raw: Option<&str>) -> usize {
        Self::parse_positive_usize_bounded(raw, 1024, tokio::sync::Semaphore::MAX_PERMITS)
    }

    /// `MAX_IN_MEMORY_ITEMS` 문자열을 양수(`>= 1`, 기본 `50_000`)로 파싱
    pub fn parse_max_in_memory_items(raw: Option<&str>) -> usize {
        Self::parse_positive_usize_bounded(raw, 50_000, usize::MAX)
    }

    /// 선택적 포트(`GRPC_PORT`) 파싱 — 미설정·빈 문자열·`"0"`이면 비활성화(`None`)
    pub fn parse_optional_port(raw: Option<&str>) -> Option<u16> {
        raw.map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|v| v.parse::<u16>().ok())
            .filter(|&port| port > 0)
    }

    /// 선택적 파일 경로(`INITIAL_CORPUS_JSONL`) 파싱
    pub fn parse_optional_path(raw: Option<&str>) -> Option<PathBuf> {
        raw.map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
    }

    pub fn bind_addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    pub fn grpc_socket_addr(&self) -> Option<Result<SocketAddr, std::net::AddrParseError>> {
        self.grpc_port
            .map(|port| format!("{}:{port}", self.grpc_host).parse())
    }
}
