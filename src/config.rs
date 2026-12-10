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

        Self {
            host,
            port,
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
}
