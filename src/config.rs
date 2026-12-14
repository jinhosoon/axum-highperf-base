use std::sync::Arc;

/// 애플리케이션 런타임 설정
#[derive(Debug, Clone)]
pub struct AppConfig {
    pub host: String,
    pub port: u16,
    pub allowed_origins: Vec<String>,
    pub api_key: Option<Arc<str>>,
    pub max_concurrency: usize,
    pub max_in_memory_items: usize,
    pub request_timeout_secs: u64,
    pub database_url: Option<String>,
    pub db_max_connections: usize,
    pub db_statement_timeout_ms: u64,
    pub db_search_max_concurrency: usize,
}

impl AppConfig {
    /// 환경변수에서 설정을 1회 로드 (요청마다 `std::env::var` 시스템 콜을 호출하지 않도록 캐싱)
    pub fn from_env() -> Self {
        let host = std::env::var("HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
        let port = std::env::var("PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(8080);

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
        let database_url = std::env::var("DATABASE_URL")
            .ok()
            .map(|val| val.trim().to_string())
            .filter(|val| !val.is_empty());
        let db_max_connections = Self::parse_db_max_connections(
            std::env::var("DB_MAX_CONNECTIONS").ok().as_deref(),
        );
        let db_statement_timeout_ms = Self::parse_db_statement_timeout_ms(
            std::env::var("DB_STATEMENT_TIMEOUT_MS").ok().as_deref(),
        );
        let db_search_max_concurrency = Self::parse_db_search_max_concurrency(
            std::env::var("DB_SEARCH_MAX_CONCURRENCY").ok().as_deref(),
            db_max_connections,
        );

        Self {
            host,
            port,
            allowed_origins,
            api_key,
            max_concurrency,
            max_in_memory_items,
            request_timeout_secs: 10,
            database_url,
            db_max_connections,
            db_statement_timeout_ms,
            db_search_max_concurrency,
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

    /// 호스트 CPU 코어 수 기준 기본 풀 크기 (`(cores * 2).clamp(4, 32)`)
    pub fn default_db_max_connections() -> usize {
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        cpus.saturating_mul(2).clamp(4, 32)
    }

    /// `DB_MAX_CONNECTIONS` 문자열을 안전한 범위(`1..=200`, 기본 `(cores * 2).clamp(4, 32)`)로 파싱
    pub fn parse_db_max_connections(raw: Option<&str>) -> usize {
        Self::parse_positive_usize_bounded(raw, Self::default_db_max_connections(), 200)
    }

    /// `DB_STATEMENT_TIMEOUT_MS` 문자열을 `100..=60_000`ms (기본 `5_000`)로 파싱
    pub fn parse_db_statement_timeout_ms(raw: Option<&str>) -> u64 {
        raw.map(str::trim)
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|&ms| (100..=60_000).contains(&ms))
            .unwrap_or(5_000)
    }

    /// `DB_SEARCH_MAX_CONCURRENCY` 문자열을 `1..=db_max_connections` (기본 `db_max_connections / 2`)로 파싱
    pub fn parse_db_search_max_concurrency(raw: Option<&str>, db_max_connections: usize) -> usize {
        let max_conns = db_max_connections.max(1);
        let default = (max_conns / 2).max(1);
        Self::parse_positive_usize_bounded(raw, default, max_conns)
    }

    pub fn bind_addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_max_concurrency_handles_bounds() {
        assert_eq!(AppConfig::parse_max_concurrency(None), 1024);
        assert_eq!(AppConfig::parse_max_concurrency(Some("0")), 1024);
        assert_eq!(
            AppConfig::parse_max_concurrency(Some(&usize::MAX.to_string())),
            1024
        );
        assert_eq!(AppConfig::parse_max_concurrency(Some("512")), 512);
        assert_eq!(
            AppConfig::parse_max_concurrency(Some(
                &tokio::sync::Semaphore::MAX_PERMITS.to_string()
            )),
            tokio::sync::Semaphore::MAX_PERMITS
        );
    }

    #[test]
    fn parse_max_in_memory_items_handles_bounds() {
        assert_eq!(AppConfig::parse_max_in_memory_items(None), 50_000);
        assert_eq!(AppConfig::parse_max_in_memory_items(Some("0")), 50_000);
        assert_eq!(
            AppConfig::parse_max_in_memory_items(Some("150000")),
            150_000
        );
    }

    #[test]
    fn parse_db_max_connections_handles_bounds() {
        let default_conns = AppConfig::default_db_max_connections();
        assert!((4..=32).contains(&default_conns));
        assert_eq!(AppConfig::parse_db_max_connections(None), default_conns);
        assert_eq!(AppConfig::parse_db_max_connections(Some("0")), default_conns);
        assert_eq!(AppConfig::parse_db_max_connections(Some("201")), default_conns);
        assert_eq!(AppConfig::parse_db_max_connections(Some("200")), 200);
        assert_eq!(AppConfig::parse_db_max_connections(Some("64")), 64);
    }

    #[test]
    fn parse_db_statement_timeout_and_search_bulkhead_handle_bounds() {
        assert_eq!(AppConfig::parse_db_statement_timeout_ms(None), 5_000);
        assert_eq!(AppConfig::parse_db_statement_timeout_ms(Some("99")), 5_000);
        assert_eq!(
            AppConfig::parse_db_statement_timeout_ms(Some("60001")),
            5_000
        );
        assert_eq!(
            AppConfig::parse_db_statement_timeout_ms(Some("2500")),
            2_500
        );

        assert_eq!(AppConfig::parse_db_search_max_concurrency(None, 12), 6);
        assert_eq!(AppConfig::parse_db_search_max_concurrency(Some("0"), 12), 6);
        assert_eq!(
            AppConfig::parse_db_search_max_concurrency(Some("13"), 12),
            6
        );
        assert_eq!(
            AppConfig::parse_db_search_max_concurrency(Some("10"), 12),
            10
        );
    }
}
