use std::sync::Arc;

/// 상수 시간(Constant-time) 바이트 비교로 타이밍 공격 방지
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

/// REST 및 gRPC 쓰기 작업(Create/Update/Delete)에 대한 Fail-closed 인증 정책
///
/// - 루프백(`127.0.0.1`, `::1`) 바인딩에도 자동 예외를 두지 않습니다 (사이드카 프록시/포트포워딩 우회 방지).
/// - `API_KEY`가 비어 있지 않으면 `ALLOW_UNAUTHENTICATED_WRITES` 설정 여부와 무관하게 항상 `RequireKey`가 우선합니다.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum WritePolicy {
    /// 유효한 `x-api-key` 또는 `Authorization: Bearer <key>` 필수
    RequireKey(Arc<str>),
    /// 모든 쓰기 요청 거부 (`401 Unauthorized` / gRPC `UNAUTHENTICATED`) — 기본값
    #[default]
    DenyAll,
    /// 명시적 opt-in(`ALLOW_UNAUTHENTICATED_WRITES=1`/`true`) 시에만 허용
    AllowAll,
}

impl WritePolicy {
    /// 설정 값으로부터 쓰기 정책 결정 (`RequireKey` > `AllowAll` opt-in > 기본 `DenyAll`)
    pub fn from_config(api_key: Option<Arc<str>>, allow_unauthenticated_writes: bool) -> Self {
        if let Some(key) = api_key.filter(|k| !k.is_empty()) {
            return Self::RequireKey(key);
        }
        if allow_unauthenticated_writes {
            return Self::AllowAll;
        }
        Self::DenyAll
    }

    /// 전달된 자격 증명이 현재 쓰기 정책을 통과하는지 상수 시간으로 검증
    pub fn is_authorized(&self, provided: Option<&str>) -> bool {
        match self {
            Self::RequireKey(expected) => provided
                .map(|p| constant_time_eq(p.as_bytes(), expected.as_bytes()))
                .unwrap_or(false),
            Self::DenyAll => false,
            Self::AllowAll => true,
        }
    }
}
