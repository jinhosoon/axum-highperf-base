pub mod analyzer;

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use jiff::Timestamp;
use tokio::sync::RwLock;
use uuid::Uuid;

pub use analyzer::{
    is_english_stopword, normalize_scientific_stem, tokenize, ENGLISH_STOPWORDS,
    ENGLISH_STOPWORD_COUNT, TECH_TOKENS,
};

use domain::{
    error::AppError,
    model::{
        CorpusItemInput, CreateItem, Item, ItemPage, PageCursor, PageQuery, ScoredItem,
        SearchQuery, UpdateItem,
    },
    port::ItemRepository,
};

/// 검색 엔진 기본 최대 저장 항목 수 (`MAX_IN_MEMORY_ITEMS` 미설정 시)
pub const DEFAULT_MAX_ITEMS: usize = 50_000;

/// 호환성 별칭 (`DEFAULT_MAX_ITEMS`)
pub const DEFAULT_MAX_IN_MEMORY_ITEMS: usize = DEFAULT_MAX_ITEMS;

/// 동시성 락 경합 완화를 위한 샤드 개수 (2의 거듭제곱)
pub const NUM_SHARDS: usize = 64;

/// Okapi BM25 하이퍼파라미터 및 필드 가중치
const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;
const TITLE_WEIGHT: usize = 2;
const CONTENT_WEIGHT: usize = 1;

#[inline]
fn bm25_term_score(eff_tf: f64, doc_eff_len: f64, idf: f64, safe_avgdl: f64) -> f64 {
    let numerator = eff_tf * (BM25_K1 + 1.0);
    let denominator = eff_tf + BM25_K1 * (1.0 - BM25_B + BM25_B * (doc_eff_len / safe_avgdl));
    idf * (numerator / denominator)
}

#[derive(Debug, Clone, Copy)]
struct WorstHeapItem {
    score: f64,
    doc_id: Uuid,
}

impl PartialEq for WorstHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.score.to_bits() == other.score.to_bits() && self.doc_id == other.doc_id
    }
}

impl Eq for WorstHeapItem {}

impl PartialOrd for WorstHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for WorstHeapItem {
    /// Min-heap comparator: lowest `score` (and largest `doc_id` on ties) rises to `peek()`.
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.doc_id.cmp(&other.doc_id))
    }
}

#[inline]
fn push_top_k(heap: &mut BinaryHeap<WorstHeapItem>, limit: usize, score: f64, doc_id: Uuid) {
    if heap.len() < limit {
        heap.push(WorstHeapItem { score, doc_id });
    } else if let Some(mut worst) = heap.peek_mut() {
        let better = score
            .total_cmp(&worst.score)
            .then_with(|| worst.doc_id.cmp(&doc_id))
            == CmpOrdering::Greater;
        if better {
            *worst = WorstHeapItem { score, doc_id };
        }
    }
}

/// 인메모리 역색인(Inverted Index) + Okapi BM25 랭킹 + Keyset ordered index
#[derive(Debug, Default)]
struct InvertedIndex {
    /// term -> dense contiguous postings `(doc_idx, weighted_tf)`
    postings: HashMap<String, Vec<(u32, f32)>>,
    /// dense internal doc_idx -> external UUID (None if freed)
    doc_ids: Vec<Option<Uuid>>,
    /// dense internal doc_idx -> precomputed weighted token length
    doc_eff_len: Vec<f32>,
    /// external UUID -> dense internal doc_idx
    uuid_to_idx: HashMap<Uuid, u32>,
    free_slots: Vec<u32>,
    active_docs: usize,
    total_eff_len: u64,
    /// Ordered set for O(log N + limit) Keyset pagination `(created_at DESC, id DESC)`
    ordered_ids: BTreeSet<(Timestamp, Uuid)>,
}

impl InvertedIndex {
    fn index_item(&mut self, item: &Item) {
        let title_tokens = tokenize(item.title.as_str());
        let content_tokens = tokenize(item.content.as_str());

        let eff_len_usize =
            title_tokens.len() * TITLE_WEIGHT + content_tokens.len() * CONTENT_WEIGHT;
        let eff_len_f32 = eff_len_usize as f32;

        let doc_idx = if let Some(reused) = self.free_slots.pop() {
            let slot = reused as usize;
            self.doc_ids[slot] = Some(item.id);
            self.doc_eff_len[slot] = eff_len_f32;
            reused
        } else {
            let next = self.doc_ids.len() as u32;
            self.doc_ids.push(Some(item.id));
            self.doc_eff_len.push(eff_len_f32);
            next
        };

        self.uuid_to_idx.insert(item.id, doc_idx);
        self.active_docs += 1;
        self.total_eff_len += eff_len_usize as u64;
        self.ordered_ids.insert((item.created_at, item.id));

        let mut term_counts: HashMap<String, u32> = HashMap::new();
        for token in title_tokens {
            *term_counts.entry(token).or_insert(0) += TITLE_WEIGHT as u32;
        }
        for token in content_tokens {
            *term_counts.entry(token).or_insert(0) += CONTENT_WEIGHT as u32;
        }

        for (term, eff_tf) in term_counts {
            self.postings
                .entry(term)
                .or_default()
                .push((doc_idx, eff_tf as f32));
        }
    }

    fn remove_item(&mut self, item: &Item) {
        let Some(doc_idx) = self.uuid_to_idx.remove(&item.id) else {
            return;
        };

        self.ordered_ids.remove(&(item.created_at, item.id));
        if let Some(slot) = self.doc_ids.get_mut(doc_idx as usize) {
            *slot = None;
        }
        if let Some(len_slot) = self.doc_eff_len.get_mut(doc_idx as usize) {
            self.total_eff_len = self.total_eff_len.saturating_sub(*len_slot as u64);
            *len_slot = 0.0;
        }
        self.active_docs = self.active_docs.saturating_sub(1);
        self.free_slots.push(doc_idx);

        let mut unique_terms: HashSet<String> = HashSet::new();
        for token in tokenize(item.title.as_str()) {
            unique_terms.insert(token);
        }
        for token in tokenize(item.content.as_str()) {
            unique_terms.insert(token);
        }

        for term in unique_terms {
            if let Some(posting) = self.postings.get_mut(&term) {
                if let Some(pos) = posting.iter().position(|&(idx, _)| idx == doc_idx) {
                    posting.swap_remove(pos);
                }
                if posting.is_empty() {
                    self.postings.remove(&term);
                }
            }
        }
    }

    fn page_ids(&self, cursor: Option<&PageCursor>, take_n: usize) -> Vec<Uuid> {
        match cursor {
            Some(c) => self
                .ordered_ids
                .range((Bound::Unbounded, Bound::Excluded((c.created_at, c.id))))
                .rev()
                .take(take_n)
                .map(|&(_, id)| id)
                .collect(),
            None => self
                .ordered_ids
                .iter()
                .rev()
                .take(take_n)
                .map(|&(_, id)| id)
                .collect(),
        }
    }

    /// Okapi BM25 + Bounded Min-Heap Top-K (`O(N log K)`) 랭킹 검색
    fn search(&self, query: &SearchQuery) -> Vec<(Uuid, f64)> {
        let total_docs = self.active_docs as f64;
        if total_docs == 0.0 || query.limit() == 0 {
            return Vec::new();
        }

        let mut query_terms: Vec<String> = tokenize(query.query());
        if query_terms.is_empty() {
            return Vec::new();
        }
        query_terms.sort();
        query_terms.dedup();

        let avgdl = (self.total_eff_len as f64) / total_docs;
        let safe_avgdl = if avgdl > 0.0 { avgdl } else { 1.0 };

        let mut matched: Vec<(&[(u32, f32)], f64)> = Vec::with_capacity(query_terms.len());
        for term in &query_terms {
            if let Some(posting) = self.postings.get(term) {
                let df = posting.len() as f64;
                // Lucene/Okapi smoothed IDF (항상 양수 보장)
                let idf = ((total_docs - df + 0.5) / (df + 0.5) + 1.0).ln();
                matched.push((posting.as_slice(), idf));
            }
        }

        if matched.is_empty() {
            return Vec::new();
        }

        let limit = query.limit();
        let mut heap: BinaryHeap<WorstHeapItem> = BinaryHeap::with_capacity(limit);

        if matched.len() == 1 {
            // Single-term zero-HashMap streaming fast path
            let (posting, idf) = matched[0];
            for &(doc_idx, eff_tf) in posting {
                let Some(doc_id) = self.doc_ids.get(doc_idx as usize).and_then(|id| *id) else {
                    continue;
                };
                let dl = f64::from(self.doc_eff_len[doc_idx as usize]);
                let score = bm25_term_score(f64::from(eff_tf), dl, idf, safe_avgdl);
                push_top_k(&mut heap, limit, score, doc_id);
            }
        } else {
            let cap = matched.iter().map(|(p, _)| p.len()).max().unwrap_or(0);
            let mut scores: HashMap<u32, f64> = HashMap::with_capacity(cap);
            for (posting, idf) in matched {
                for &(doc_idx, eff_tf) in posting {
                    let dl = f64::from(self.doc_eff_len[doc_idx as usize]);
                    let term_score = bm25_term_score(f64::from(eff_tf), dl, idf, safe_avgdl);
                    *scores.entry(doc_idx).or_insert(0.0) += term_score;
                }
            }
            for (doc_idx, score) in scores {
                if let Some(doc_id) = self.doc_ids.get(doc_idx as usize).and_then(|id| *id) {
                    push_top_k(&mut heap, limit, score, doc_id);
                }
            }
        }

        let mut ranked: Vec<(Uuid, f64)> =
            heap.into_iter().map(|e| (e.doc_id, e.score)).collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        ranked
    }
}

#[inline]
fn shard_index(id: Uuid) -> usize {
    let bytes = id.as_bytes();
    let mixed = u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]) ^ u64::from_le_bytes([
        bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    ]);
    (mixed as usize) & (NUM_SHARDS - 1)
}

type ShardMap = RwLock<HashMap<Uuid, Arc<Item>>>;
type ShardWriteGuard<'a> = tokio::sync::RwLockWriteGuard<'a, HashMap<Uuid, Arc<Item>>>;

/// 순수 Rust 64-Shard `RwLock` + 인메모리 역색인(Okapi BM25 Top-K) 검색 엔진 코어
#[derive(Debug, Clone)]
pub struct SearchEngine {
    shards: Arc<[ShardMap; NUM_SHARDS]>,
    index: Arc<RwLock<InvertedIndex>>,
    count: Arc<AtomicUsize>,
    ready: Arc<AtomicBool>,
    max_items: usize,
}

/// 기존 호출자 호환을 위한 타입 별칭
pub type InMemoryItemRepository = SearchEngine;

impl Default for SearchEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl SearchEngine {
    pub fn new() -> Self {
        Self::with_max_items(DEFAULT_MAX_ITEMS)
    }

    pub fn with_max_items(max_items: usize) -> Self {
        let shards = std::array::from_fn(|_| RwLock::new(HashMap::new()));
        Self {
            shards: Arc::new(shards),
            index: Arc::new(RwLock::new(InvertedIndex::default())),
            count: Arc::new(AtomicUsize::new(0)),
            ready: Arc::new(AtomicBool::new(true)),
            max_items: max_items.max(1),
        }
    }

    pub fn len(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn max_items(&self) -> usize {
        self.max_items
    }

    /// 엔진 준비 상태 조회 (`INITIAL_CORPUS_JSONL` 스트리밍 적재 중에는 `false`, 완료 후 `true`)
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    /// 기동 워밍업 게이트 상태 설정 (`/ready` 프로브 제어)
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    /// 대량 코퍼스 스트리밍 적재용 배치 색인 (`index → shards[0..64]` 고정 순서 준수 및 취소 안전성 보장)
    ///
    /// - 락 획득 전에 도메인 검증(`Item::try_new`)과 배치 내 중복 ID 검사를 마쳐 락 보유 시간을 최소화합니다.
    /// - 커밋 직전에 기존 샤드 맵 중복 ID를 확인해 중복 발견 시 부분 삽입 없이 배치 전체를 거부합니다.
    /// - 배치 전체 건수(`inputs.len()`)를 원자적으로 예약하며, 남은 용량이 부족하면 부분 삽입 없이 전체 배치를 `AppError::TooManyRequests`로 거부합니다.
    pub async fn index_batch(&self, inputs: Vec<CreateItem>) -> Result<usize, AppError> {
        if inputs.is_empty() {
            return Ok(0);
        }

        let mut validated = Vec::with_capacity(inputs.len());
        for input in inputs {
            validated.push(Arc::new(Item::try_new(input)?));
        }

        self.commit_validated_batch(validated).await
    }

    /// 결정론적 코퍼스 문서 배치 색인 (`UUID v5`, arXiv `YYMM` 시각 또는 `UNIX_EPOCH`)
    ///
    /// - 배치 내 중복 ID 또는 이미 색인된 ID가 하나라도 있으면 부분 삽입 없이 배치 전체를 거부합니다.
    pub async fn index_corpus_batch(
        &self,
        inputs: Vec<CorpusItemInput>,
    ) -> Result<usize, AppError> {
        if inputs.is_empty() {
            return Ok(0);
        }

        let mut validated = Vec::with_capacity(inputs.len());
        for input in inputs {
            validated.push(Arc::new(Item::try_new_from_corpus(input)?));
        }

        self.commit_validated_batch(validated).await
    }

    async fn commit_validated_batch(&self, validated: Vec<Arc<Item>>) -> Result<usize, AppError> {
        let mut seen_in_batch = HashSet::with_capacity(validated.len());
        for item in &validated {
            if !seen_in_batch.insert(item.id) {
                return Err(AppError::BadRequest(format!(
                    "Duplicate item id '{}' within batch",
                    item.id
                )));
            }
        }

        let mut idx = self.index.write().await;
        // 고정 락 계층(`index` → 오름차순 `shard_idx`)으로 필요한 샤드만 중복 없이 획득
        let mut by_shard: [Vec<Arc<Item>>; NUM_SHARDS] = std::array::from_fn(|_| Vec::new());
        for item in validated {
            by_shard[shard_index(item.id)].push(item);
        }

        let mut shard_guards: Vec<(usize, ShardWriteGuard<'_>)> = Vec::new();
        for (s_idx, bucket) in by_shard.iter().enumerate() {
            if !bucket.is_empty() {
                let guard = self.shards[s_idx].write().await;
                shard_guards.push((s_idx, guard));
            }
        }

        // 모든 `.await`가 끝난 뒤 기존 중복 여부 및 용량을 커밋 전에 원자적으로 검사 (부분 삽입·누수 0)
        for (s_idx, guard) in &shard_guards {
            for item in &by_shard[*s_idx] {
                if guard.contains_key(&item.id) {
                    return Err(AppError::BadRequest(format!(
                        "Duplicate item id '{}' already exists",
                        item.id
                    )));
                }
            }
        }

        let batch_len = by_shard.iter().map(Vec::len).sum::<usize>();
        self.try_reserve_many(batch_len)?;

        for (s_idx, mut guard) in shard_guards {
            for item in &by_shard[s_idx] {
                guard.insert(item.id, Arc::clone(item));
                idx.index_item(item);
            }
        }

        Ok(batch_len)
    }

    /// 일관된 전역 락 획득 순서(`index` → `shard`)로 데드락을 방지하고,
    /// 이후 `.await` 없이 상태·샤드·역색인을 원자적으로 커밋하기 위한 헬퍼
    async fn lock_index_and_shard(
        &self,
        id: Uuid,
    ) -> (
        tokio::sync::RwLockWriteGuard<'_, InvertedIndex>,
        tokio::sync::RwLockWriteGuard<'_, HashMap<Uuid, Arc<Item>>>,
    ) {
        let idx = self.index.write().await;
        let shard = self.shards[shard_index(id)].write().await;
        (idx, shard)
    }

    /// Lock-free CAS로 최대 저장 용량(`self.max_items`)을 원자적으로 검증·예약
    fn try_reserve_capacity(&self) -> Result<(), AppError> {
        self.try_reserve_many(1)
    }

    fn try_reserve_many(&self, n: usize) -> Result<(), AppError> {
        let mut current = self.count.load(Ordering::Acquire);
        loop {
            if current.saturating_add(n) > self.max_items {
                return Err(AppError::TooManyRequests(
                    "Maximum storage capacity reached".to_string(),
                ));
            }
            match self.count.compare_exchange_weak(
                current,
                current + n,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => current = actual,
            }
        }
    }
}

impl ItemRepository for SearchEngine {
    async fn find_page(&self, query: PageQuery) -> Result<ItemPage, AppError> {
        let idx = self.index.read().await;
        let candidate_ids = idx.page_ids(query.cursor(), query.limit() + 1);

        let has_more = candidate_ids.len() > query.limit();
        let mut items = Vec::with_capacity(query.limit().min(candidate_ids.len()));
        for id in candidate_ids.into_iter().take(query.limit()) {
            let guard = self.shards[shard_index(id)].read().await;
            if let Some(item) = guard.get(&id) {
                items.push(Arc::clone(item));
            }
        }
        drop(idx);

        let next_cursor = if has_more {
            items.last().map(|it| {
                PageCursor {
                    created_at: it.created_at,
                    id: it.id,
                }
                .encode()
            })
        } else {
            None
        };

        Ok(ItemPage {
            items,
            next_cursor,
            has_more,
        })
    }

    async fn find_by_id(&self, id: Uuid) -> Result<Option<Arc<Item>>, AppError> {
        let guard = self.shards[shard_index(id)].read().await;
        Ok(guard.get(&id).map(Arc::clone))
    }

    async fn create(&self, input: CreateItem) -> Result<Arc<Item>, AppError> {
        let item = Arc::new(Item::try_new(input)?);

        // 모든 쓰기 락을 먼저 획득한 뒤 `.await` 없이 용량 예약·삽입·색인을 완료해 취소 안전성 보장
        let (mut idx, mut shard) = self.lock_index_and_shard(item.id).await;
        self.try_reserve_capacity()?;
        shard.insert(item.id, Arc::clone(&item));
        idx.index_item(&item);

        Ok(item)
    }

    async fn update(&self, id: Uuid, input: UpdateItem) -> Result<Arc<Item>, AppError> {
        let (mut idx, mut shard) = self.lock_index_and_shard(id).await;
        let existing = shard
            .get_mut(&id)
            .ok_or_else(|| AppError::NotFound(format!("Item with id '{}' not found", id)))?;
        let mut next = (**existing).clone();
        next.apply_update(input)?;
        let updated_item = Arc::new(next);
        let old_item = std::mem::replace(existing, Arc::clone(&updated_item));

        idx.remove_item(&old_item);
        idx.index_item(&updated_item);

        Ok(updated_item)
    }

    async fn delete(&self, id: Uuid) -> Result<(), AppError> {
        let (mut idx, mut shard) = self.lock_index_and_shard(id).await;
        let removed = shard
            .remove(&id)
            .ok_or_else(|| AppError::NotFound(format!("Item with id '{}' not found", id)))?;

        self.count.fetch_sub(1, Ordering::AcqRel);
        idx.remove_item(&removed);

        Ok(())
    }

    async fn search(&self, query: SearchQuery) -> Result<Vec<ScoredItem>, AppError> {
        let ranked = {
            let idx = self.index.read().await;
            idx.search(&query)
        };

        let mut results = Vec::with_capacity(ranked.len());
        for (doc_id, score) in ranked {
            let guard = self.shards[shard_index(doc_id)].read().await;
            if let Some(item) = guard.get(&doc_id) {
                results.push(ScoredItem {
                    item: Arc::clone(item),
                    score,
                });
            }
        }
        Ok(results)
    }
}

#[cfg(test)]
#[path = "../tests/internal/cancel_safety.rs"]
mod tests;
