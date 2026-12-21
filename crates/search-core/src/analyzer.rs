/// 과학 논문 특화 경량 분석기(Analyzer) & 불용어/어간 정규화
///
/// 외부 크레이트 의존성 0%를 유지하면서 영문 학술 코퍼스(`arXiv`)와 한글 토큰 모두에 대해:
/// 1. ASCII 바이트 슬라이싱 Fast-Path로 단어당 불필요한 중간 `Vec`/`String` 힙 할당 제거
/// 2. 하이픈/밑줄 복합어(`COVID-19`, `quark-antiquark`, `quantum_field`)의 결합 토큰과 분리 서브토큰 동시 추출
/// 3. 기술 약어/기호(`C++`, `C#`) 보존
/// 4. 고빈도 영문 학술 불용어(Stopwords) `O(log N)` 이진 탐색 제거 (20만 건 역색인 메모리 절감 + 다중어 BM25 노이즈 억제)
/// 5. 경량 영문 복수형/접미사 정규화(`energies` → `energi`, `energy` → `energi`, `graphs` → `graph`, `subprocesses` → `subprocess`; 한글/비ASCII 원형 보존)
const ENGLISH_STOPWORDS: &[&str] = &[
    "a", "about", "also", "an", "and", "are", "as", "at", "be", "been", "between", "both", "but",
    "by", "can", "each", "for", "from", "had", "has", "have", "here", "however", "if", "in",
    "into", "is", "it", "its", "may", "more", "most", "no", "not", "of", "on", "only", "or",
    "other", "our", "out", "over", "same", "some", "such", "than", "that", "the", "their", "them",
    "then", "there", "these", "they", "this", "those", "through", "to", "under", "up", "was", "we",
    "were", "what", "when", "where", "which", "while", "who", "with", "within", "without", "would",
];

#[inline]
pub fn is_english_stopword(token: &str) -> bool {
    // 길이 1~7 범위 밖의 토큰은 즉시 탈락시켜 이진 탐색 비용 절약
    if !(1..=7).contains(&token.len()) {
        return false;
    }
    ENGLISH_STOPWORDS.binary_search(&token).is_ok()
}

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

/// 소문자화된 단일 토큰에 대한 경량 영문 어미 정규화 (비ASCII/한글·숫자/기호 포함 토큰은 원형 유지)
#[inline]
pub fn normalize_scientific_stem(token: &str) -> &str {
    let bytes = token.as_bytes();
    if bytes.len() < 4 || !bytes.iter().all(|b| b.is_ascii_lowercase()) {
        return token;
    }

    if let Some(stem) = token.strip_suffix("ies") {
        if stem.len() >= 2 {
            // `energies` -> `energi`, `properties` -> `properti`
            return &token[..token.len() - 2];
        }
    }

    if let Some(stem) = token.strip_suffix('y') {
        if stem.len() >= 4
            && !matches!(
                stem.as_bytes()[stem.len() - 1],
                b'a' | b'e' | b'i' | b'o' | b'u'
            )
        {
            return stem;
        }
    }

    if let Some(stem) = token.strip_suffix("ing") {
        if stem.len() >= 4 {
            if is_double_consonant(stem.as_bytes()) {
                return &stem[..stem.len() - 1];
            }
            return stem;
        }
    }

    if let Some(stem) = token.strip_suffix("ed") {
        if stem.len() >= 4 && !token.ends_with("eed") {
            if is_double_consonant(stem.as_bytes()) {
                return &stem[..stem.len() - 1];
            }
            return stem;
        }
    }

    if let Some(stem) = token.strip_suffix("es") {
        if stem.len() >= 3
            && (stem.ends_with('s')
                || stem.ends_with('x')
                || stem.ends_with('z')
                || stem.ends_with("ch")
                || stem.ends_with("sh"))
        {
            return stem;
        }
    }

    if let Some(stem) = token.strip_suffix('s') {
        if stem.len() >= 3
            && !token.ends_with("ss")
            && !token.ends_with("us")
            && !token.ends_with("is")
        {
            return stem;
        }
    }

    token
}

/// 스택 버퍼(최대 64바이트 ASCII)에서 소문자화를 수행한 뒤 불용어를 걸러내고 최종 토큰만 `1회` 힙 할당
#[inline]
fn push_ascii_word(out: &mut Vec<String>, raw_bytes: &[u8]) {
    if raw_bytes.is_empty() {
        return;
    }

    let mut stack_buf = [0u8; 64];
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
    if lower.ends_with('y')
        && lower.len() >= 5
        && lower.as_bytes().iter().all(|b| b.is_ascii_lowercase())
        && stemmed.len() == lower.len() - 1
    {
        let mut s = String::with_capacity(lower.len());
        s.push_str(stemmed);
        s.push('i');
        if !is_english_stopword(&s) {
            out.push(s);
        }
    } else if !stemmed.is_empty() && !is_english_stopword(stemmed) {
        out.push(stemmed.to_string());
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
    if !lower.is_empty() {
        out.push(lower);
    }
}

#[inline]
fn is_ascii_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
}

/// ASCII 전용 고속 패스 (과학 논문 영문 초록의 99%+ 처리: `Vec` 파트 할당 0회, 불용어 `String` 할당 0회)
fn tokenize_ascii(bytes: &[u8]) -> Vec<String> {
    let mut tokens = Vec::with_capacity(bytes.len() / 6);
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

        // 후행 `+` / `#` 기술 표기 보존 (`C++`, `C#`, `g++`)
        if !has_connector && (end - start) <= 8 {
            let mut tech_end = end;
            while tech_end < len
                && (bytes[tech_end] == b'+' || bytes[tech_end] == b'#')
                && (tech_end - end) < 2
            {
                tech_end += 1;
            }
            if tech_end > end {
                let tech_token: String = bytes[start..tech_end]
                    .iter()
                    .map(|b| b.to_ascii_lowercase() as char)
                    .collect();
                tokens.push(tech_token);
                i = tech_end;
                continue;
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

/// 과학 논문 및 한·영 텍스트 토크나이저
pub fn tokenize(text: &str) -> Vec<String> {
    if text.is_ascii() {
        return tokenize_ascii(text.as_bytes());
    }

    let mut tokens = Vec::with_capacity(text.len() / 6);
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

        if !has_connector {
            let base = &text[start..end];
            if base.len() <= 8 && base.is_ascii() {
                let mut tech_end = end;
                while let Some(&(idx, c)) = chars.peek() {
                    if (c == '+' || c == '#') && (idx - end) < 2 {
                        tech_end = idx + c.len_utf8();
                        chars.next();
                    } else {
                        break;
                    }
                }
                if tech_end > end {
                    tokens.push(text[start..tech_end].to_ascii_lowercase());
                    continue;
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
