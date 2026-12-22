//! 과학 논문 특화 경량 분석기(Analyzer) & 불용어/어간 정규화
//!
//! 외부 크레이트 의존성 0%를 유지하면서 영문 학술 코퍼스(`arXiv`)와 한글 토큰 모두에 대해:
//! 1. ASCII 바이트 슬라이싱 Fast-Path로 단어당 불필요한 중간 `Vec`/`String` 힙 할당 제거
//! 2. 하이픈/밑줄 복합어(`COVID-19`, `quark-antiquark`, `quantum_field`)의 결합 토큰과 분리 서브토큰 동시 추출
//! 3. 명시적 화이트리스트(`TECH_TOKENS`) + 단어 경계 조건으로 기술 약어(`C++`, `C#`, `F#`, `G++`)만 보존하고 수식(`x+y`, `n+1`, `a+b`) 오염 차단
//! 4. 컴파일러 검증 `match` 기반 영문 학술 불용어 73종 제거
//! 5. 단일 `normalize_scientific_stem(&str) -> Cow<'_, str>`로 `-ies`/`-y → -i`/`-ing`/`-ed`/`-es`/`-s` 정규화 (공개 API == 토크나이저 결과 보장)
//!
//! ※ `AnalyzerConfig` 분리는 이번 PR 범위에서 제외하며, 모든 토큰화/색인/검색은 동일 기본 정책을 사용합니다.

use std::borrow::Cow;

/// 보존 대상 기술 식별자 화이트리스트 (소문자 비교 + 비영숫자 단어 경계 필수)
pub const TECH_TOKENS: &[&str] = &["c++", "c#", "f#", "g++"];

/// 영문 학술 불용어 개수 (`ENGLISH_STOPWORDS` 검증 테스트와 1:1 대응)
pub const ENGLISH_STOPWORD_COUNT: usize = 73;

/// 영문 학술 불용어 목록 (총 73종; 매칭 자체는 `is_english_stopword`의 컴파일러 검증 `match` 사용)
pub const ENGLISH_STOPWORDS: &[&str] = &[
    "a", "about", "also", "an", "and", "are", "as", "at", "be", "been", "between", "both", "but",
    "by", "can", "each", "for", "from", "had", "has", "have", "here", "however", "if", "in",
    "into", "is", "it", "its", "may", "more", "most", "no", "not", "of", "on", "only", "or",
    "other", "our", "out", "over", "same", "some", "such", "than", "that", "the", "their", "them",
    "then", "there", "these", "they", "this", "those", "through", "to", "under", "up", "was", "we",
    "were", "what", "when", "where", "which", "while", "who", "with", "within", "without", "would",
];

/// ASCII 스택 소문자 버퍼 크기 (대부분의 영문·학술 단어를 힙 할당 없이 소문자화)
const ASCII_STACK_BUF_BYTES: usize = 64;
/// 평균 영문 단어+구두점 길이(약 6B) 기준 초기 토큰 벡터 용량 추정치
const TOKEN_VEC_BYTES_PER_TOKEN_ESTIMATE: usize = 6;
/// `TECH_TOKENS` 원소 최대 바이트 길이 (`c++`, `g++` = 3B; 여유 4B)
const TECH_TOKEN_MAX_BYTES: usize = 4;
/// 어간 정규화를 적용할 최소 토큰 길이 (짧은 약어 오변형 방지)
const MIN_STEM_TOKEN_LEN: usize = 4;
/// `-ies` 제거 후 남아야 하는 최소 어간 길이 (`tries` → `tri` 허용, `dies` 보존)
const MIN_IES_STEM_LEN: usize = 2;
/// 자음 + `-y` → `-i` 변환을 적용할 최소 어간 길이 (`energy` → `energi`, `city` 보존)
const MIN_Y_TO_I_STEM_LEN: usize = 4;
/// `-ing` / `-ed` 제거 후 남아야 하는 최소 어간 길이 (`running` → `run`, `sing` 보존)
const MIN_ING_ED_STEM_LEN: usize = 4;
/// `-es` / `-s` 복수형 제거 후 남아야 하는 최소 어간 길이 (`gas`/`bus` 보존)
const MIN_PLURAL_STEM_LEN: usize = 3;

/// 컴파일러 검증 `match` 기반 영문 학술 불용어 73종 판별 (정렬·최대길이 불변식 누락 원천 방지)
#[inline]
pub fn is_english_stopword(token: &str) -> bool {
    matches!(
        token,
        "a" | "about"
            | "also"
            | "an"
            | "and"
            | "are"
            | "as"
            | "at"
            | "be"
            | "been"
            | "between"
            | "both"
            | "but"
            | "by"
            | "can"
            | "each"
            | "for"
            | "from"
            | "had"
            | "has"
            | "have"
            | "here"
            | "however"
            | "if"
            | "in"
            | "into"
            | "is"
            | "it"
            | "its"
            | "may"
            | "more"
            | "most"
            | "no"
            | "not"
            | "of"
            | "on"
            | "only"
            | "or"
            | "other"
            | "our"
            | "out"
            | "over"
            | "same"
            | "some"
            | "such"
            | "than"
            | "that"
            | "the"
            | "their"
            | "them"
            | "then"
            | "there"
            | "these"
            | "they"
            | "this"
            | "those"
            | "through"
            | "to"
            | "under"
            | "up"
            | "was"
            | "we"
            | "were"
            | "what"
            | "when"
            | "where"
            | "which"
            | "while"
            | "who"
            | "with"
            | "within"
            | "without"
            | "would"
    )
}

/// Porter Step 1b 관례에 따라 이중 자음 축약 대상에서 `l`, `s`, `z`를 제외
/// (`falling → fall`, `passing → pass`, 미국식 `modeling → model` vs 영국식 `modelling → modell`).
#[inline]
fn is_double_consonant(bytes: &[u8]) -> bool {
    if bytes.len() < 2 {
        return false;
    }
    let last = bytes[bytes.len() - 1];
    let prev = bytes[bytes.len() - 2];
    last == prev
        && last.is_ascii_alphabetic()
        && !matches!(last, b'a' | b'e' | b'i' | b'o' | b'u' | b'l' | b's' | b'z')
}

/// 소문자화된 단일 토큰에 대한 경량 영문 어미 정규화 (`energy → energi` 포함).
/// 공개 API와 `tokenize` 내부가 동일한 이 함수 하나를 공유하므로 결과가 항상 일치합니다.
/// 비ASCII(한글 등)·숫자·기호 포함 토큰은 원형(`Cow::Borrowed`)을 그대로 반환합니다.
#[inline]
pub fn normalize_scientific_stem(token: &str) -> Cow<'_, str> {
    let bytes = token.as_bytes();
    if bytes.len() < MIN_STEM_TOKEN_LEN || !bytes.iter().all(|b| b.is_ascii_lowercase()) {
        return Cow::Borrowed(token);
    }

    if let Some(stem) = token.strip_suffix("ies") {
        if stem.len() >= MIN_IES_STEM_LEN {
            return Cow::Borrowed(&token[..token.len() - 2]);
        }
    }

    if let Some(stem) = token.strip_suffix('y') {
        if stem.len() >= MIN_Y_TO_I_STEM_LEN
            && !matches!(
                stem.as_bytes()[stem.len() - 1],
                b'a' | b'e' | b'i' | b'o' | b'u'
            )
        {
            let mut out = String::with_capacity(token.len());
            out.push_str(stem);
            out.push('i');
            return Cow::Owned(out);
        }
    }

    if let Some(stem) = token.strip_suffix("ing") {
        if stem.len() >= MIN_ING_ED_STEM_LEN {
            if is_double_consonant(stem.as_bytes()) {
                return Cow::Borrowed(&stem[..stem.len() - 1]);
            }
            return Cow::Borrowed(stem);
        }
    }

    if let Some(stem) = token.strip_suffix("ed") {
        if stem.len() >= MIN_ING_ED_STEM_LEN && !token.ends_with("eed") {
            if is_double_consonant(stem.as_bytes()) {
                return Cow::Borrowed(&stem[..stem.len() - 1]);
            }
            return Cow::Borrowed(stem);
        }
    }

    if let Some(stem) = token.strip_suffix("es") {
        if stem.len() >= MIN_PLURAL_STEM_LEN
            && (stem.ends_with('s')
                || stem.ends_with('x')
                || stem.ends_with('z')
                || stem.ends_with("ch")
                || stem.ends_with("sh"))
        {
            return Cow::Borrowed(stem);
        }
    }

    if let Some(stem) = token.strip_suffix('s') {
        if stem.len() >= MIN_PLURAL_STEM_LEN
            && !token.ends_with("ss")
            && !token.ends_with("us")
            && !token.ends_with("is")
        {
            return Cow::Borrowed(stem);
        }
    }

    Cow::Borrowed(token)
}

#[inline]
fn is_tech_token(candidate_lower: &str) -> bool {
    TECH_TOKENS.contains(&candidate_lower)
}

#[inline]
fn push_ascii_word(out: &mut Vec<String>, raw_bytes: &[u8]) {
    if raw_bytes.is_empty() {
        return;
    }

    let mut stack_buf = [0u8; ASCII_STACK_BUF_BYTES];
    let heap_fallback: String;
    let lower: &str = if raw_bytes.len() <= stack_buf.len() {
        for (dst, &src) in stack_buf[..raw_bytes.len()].iter_mut().zip(raw_bytes) {
            *dst = src.to_ascii_lowercase();
        }
        // SAFETY: `raw_bytes` is guaranteed ASCII by caller, so `to_ascii_lowercase` stays valid UTF-8.
        std::str::from_utf8(&stack_buf[..raw_bytes.len()]).unwrap_or("")
    } else {
        heap_fallback = raw_bytes
            .iter()
            .map(|b| (b.to_ascii_lowercase()) as char)
            .collect();
        heap_fallback.as_str()
    };

    if lower.is_empty() || is_english_stopword(lower) {
        return;
    }

    let stemmed = normalize_scientific_stem(lower);
    if !stemmed.is_empty() && !is_english_stopword(&stemmed) {
        out.push(stemmed.into_owned());
    }
}

#[inline]
fn push_unicode_word(out: &mut Vec<String>, raw: &str) {
    if raw.is_empty() {
        return;
    }
    if raw.is_ascii() {
        push_ascii_word(out, raw.as_bytes());
        return;
    }
    let lower = raw.to_lowercase();
    if lower.is_ascii() {
        push_ascii_word(out, lower.as_bytes());
        return;
    }
    if !lower.is_empty() {
        out.push(lower);
    }
}

#[inline]
fn is_ascii_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
}

/// ASCII 전용 고속 패스 (영문 논문 초록의 99%+ 처리: 불용어 힙 할당 0회)
fn tokenize_ascii(bytes: &[u8]) -> Vec<String> {
    let mut tokens = Vec::with_capacity(bytes.len() / TOKEN_VEC_BYTES_PER_TOKEN_ESTIMATE);
    let len = bytes.len();
    let mut i = 0;

    while i < len {
        if !is_ascii_word_byte(bytes[i]) {
            i += 1;
            continue;
        }

        let start = i;
        let mut has_connector = false;
        while i < len {
            let b = bytes[i];
            if is_ascii_word_byte(b) {
                i += 1;
            } else if (b == b'-' || b == b'_') && i + 1 < len && is_ascii_word_byte(bytes[i + 1]) {
                has_connector = true;
                i += 1;
            } else {
                break;
            }
        }
        let end = i;

        // 기술 토큰 화이트리스트(`c++`, `c#`, `f#`, `g++`) + 비영숫자 단어 경계 검증
        // (`"c++11"` -> `["c","11"]`, `"x+y"` -> `["x","y"]`, `"C++,"` -> `["c++"]`)
        if !has_connector && end < len && (bytes[end] == b'+' || bytes[end] == b'#') {
            let mut tech_end = end;
            while tech_end < len && (bytes[tech_end] == b'+' || bytes[tech_end] == b'#') {
                tech_end += 1;
            }
            let at_boundary = tech_end == len || !bytes[tech_end].is_ascii_alphanumeric();
            let candidate_len = tech_end - start;
            if at_boundary && candidate_len <= TECH_TOKEN_MAX_BYTES {
                let mut cand_buf = [0u8; TECH_TOKEN_MAX_BYTES];
                for (dst, &src) in cand_buf[..candidate_len]
                    .iter_mut()
                    .zip(&bytes[start..tech_end])
                {
                    *dst = src.to_ascii_lowercase();
                }
                if let Ok(cand) = std::str::from_utf8(&cand_buf[..candidate_len]) {
                    if is_tech_token(cand) {
                        tokens.push(cand.to_string());
                        i = tech_end;
                        continue;
                    }
                }
            }
        }

        if has_connector {
            let compound: String = bytes[start..end]
                .iter()
                .map(|b| b.to_ascii_lowercase() as char)
                .collect();
            tokens.push(compound);
            for part in bytes[start..end].split(|&b| b == b'-' || b == b'_') {
                push_ascii_word(&mut tokens, part);
            }
        } else {
            push_ascii_word(&mut tokens, &bytes[start..end]);
        }
    }

    tokens
}

/// 과학 논문 및 한·영 텍스트 토크나이저 (ASCII fast-path와 유니코드 경로 결과 동일 보장)
pub fn tokenize(text: &str) -> Vec<String> {
    if text.is_ascii() {
        return tokenize_ascii(text.as_bytes());
    }

    let mut tokens = Vec::with_capacity(text.len() / TOKEN_VEC_BYTES_PER_TOKEN_ESTIMATE);
    let mut chars = text.char_indices().peekable();

    while let Some(&(start, ch)) = chars.peek() {
        if !ch.is_alphanumeric() {
            chars.next();
            continue;
        }

        let mut end = start;
        let mut has_connector = false;
        while let Some(&(idx, c)) = chars.peek() {
            if c.is_alphanumeric() {
                end = idx + c.len_utf8();
                chars.next();
            } else if c == '-' || c == '_' {
                let mut lookahead = chars.clone();
                lookahead.next();
                if lookahead.peek().is_some_and(|&(_, nc)| nc.is_alphanumeric()) {
                    has_connector = true;
                    end = idx + c.len_utf8();
                    chars.next();
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        // 유니코드 경로에서도 `chars.clone()` 룩어헤드로 동일한 화이트리스트 + 경계 규칙 적용
        if !has_connector {
            let base = &text[start..end];
            if base.is_ascii() && base.len() <= TECH_TOKEN_MAX_BYTES {
                let mut lookahead = chars.clone();
                let mut tech_end = end;
                let mut saw_symbol = false;
                while let Some(&(idx, c)) = lookahead.peek() {
                    if c == '+' || c == '#' {
                        saw_symbol = true;
                        tech_end = idx + c.len_utf8();
                        lookahead.next();
                    } else {
                        break;
                    }
                }
                if saw_symbol {
                    let at_boundary = lookahead
                        .peek()
                        .is_none_or(|&(_, next_c)| !next_c.is_alphanumeric());
                    let cand_len = tech_end - start;
                    if at_boundary && cand_len <= TECH_TOKEN_MAX_BYTES {
                        let cand = text[start..tech_end].to_ascii_lowercase();
                        if is_tech_token(&cand) {
                            tokens.push(cand);
                            chars = lookahead;
                            continue;
                        }
                    }
                }
            }
        }

        let span = &text[start..end];
        if has_connector {
            tokens.push(span.to_lowercase());
            for part in span.split(['-', '_']) {
                push_unicode_word(&mut tokens, part);
            }
        } else {
            push_unicode_word(&mut tokens, span);
        }
    }

    tokens
}
