use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use jiff::Timestamp;
use tokio::sync::RwLock;
use uuid::Uuid;

use domain::{
    error::AppError,
    model::{
        CreateItem, Item, ItemPage, PageCursor, PageQuery, ScoredItem, SearchQuery, UpdateItem,
    },
    port::ItemRepository,
};

/// 인메모리 저장소 기본 최대 저장 항목 수 (`MAX_IN_MEMORY_ITEMS` 미설정 시)
pub const DEFAULT_MAX_IN_MEMORY_ITEMS: usize = 50_000;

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

        let query_terms: HashSet<String> = tokenize(query.query()).into_iter().collect();
        if query_terms.is_empty() {
            return Vec::new();
        }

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

/// 한·영 유니코드 알파벳/숫자 기반 토크나이저 (소문자 정규화 + 구두점 분리)
pub fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_lowercase())
        .collect()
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

/// Outbound Adapter: 64-Shard `RwLock` + 인메모리 역색인(BM25) 기반 고동시성 저장소
#[derive(Debug, Clone)]
pub struct InMemoryItemRepository {
    shards: Arc<[ShardMap; NUM_SHARDS]>,
    index: Arc<RwLock<InvertedIndex>>,
    count: Arc<AtomicUsize>,
    max_items: usize,
}

impl Default for InMemoryItemRepository {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryItemRepository {
    pub fn new() -> Self {
        Self::with_max_items(DEFAULT_MAX_IN_MEMORY_ITEMS)
    }

    pub fn with_max_items(max_items: usize) -> Self {
        let shards = std::array::from_fn(|_| RwLock::new(HashMap::new()));
        Self {
            shards: Arc::new(shards),
            index: Arc::new(RwLock::new(InvertedIndex::default())),
            count: Arc::new(AtomicUsize::new(0)),
            max_items: max_items.max(1),
        }
    }

    pub fn len(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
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
        let mut current = self.count.load(Ordering::Acquire);
        loop {
            if current >= self.max_items {
                return Err(AppError::TooManyRequests(
                    "Maximum storage capacity reached".to_string(),
                ));
            }
            match self.count.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => current = actual,
            }
        }
    }
}

impl ItemRepository for InMemoryItemRepository {
    async fn find_all(&self) -> Result<Vec<Arc<Item>>, AppError> {
        let mut items = Vec::with_capacity(self.len());
        for shard in self.shards.iter() {
            let guard = shard.read().await;
            items.extend(guard.values().map(Arc::clone));
        }
        Ok(items)
    }

    async fn find_page(&self, query: PageQuery) -> Result<ItemPage, AppError> {
        let candidate_ids = {
            let idx = self.index.read().await;
            idx.page_ids(query.cursor(), query.limit() + 1)
        };

        let has_more = candidate_ids.len() > query.limit();
        let mut items = Vec::with_capacity(query.limit().min(candidate_ids.len()));
        for id in candidate_ids.into_iter().take(query.limit()) {
            let guard = self.shards[shard_index(id)].read().await;
            if let Some(item) = guard.get(&id) {
                items.push(Arc::clone(item));
            }
        }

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
mod tests {
    use super::*;

    #[tokio::test]
    async fn crud_lifecycle_works() {
        let repo = InMemoryItemRepository::new();

        let created = repo
            .create(CreateItem {
                title: "Item 1".to_string(),
                content: "Content 1".to_string(),
            })
            .await
            .unwrap();

        let fetched = repo.find_by_id(created.id).await.unwrap().unwrap();
        assert_eq!(fetched.title, "Item 1");

        let updated = repo
            .update(
                created.id,
                UpdateItem {
                    title: Some("Updated".to_string()),
                    content: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(updated.title, "Updated");

        repo.delete(created.id).await.unwrap();
        assert!(repo.find_by_id(created.id).await.unwrap().is_none());
        assert_eq!(repo.len(), 0);
    }

    #[tokio::test]
    async fn inverted_index_bm25_ranks_title_and_korean_tokens() {
        let repo = InMemoryItemRepository::new();

        let doc_title_match = repo
            .create(CreateItem {
                title: "Rust 역색인 BM25 검색 엔진".to_string(),
                content: "고성능 비동기 백엔드 아키텍처 설계".to_string(),
            })
            .await
            .unwrap();

        let doc_body_match = repo
            .create(CreateItem {
                title: "일반 백엔드 노트".to_string(),
                content: "Rust 언어로 간단한 서버를 만들고 bm25 개념을 참고함".to_string(),
            })
            .await
            .unwrap();

        let _doc_unrelated = repo
            .create(CreateItem {
                title: "Kubernetes Argo CD".to_string(),
                content: "GitOps 무중단 배포 파이프라인".to_string(),
            })
            .await
            .unwrap();

        let q = SearchQuery::try_new("rust bm25", Some(5)).unwrap();
        let results = repo.search(q).await.unwrap();

        assert_eq!(results.len(), 2);
        // 제목 가중치 부스팅 덕분에 doc_title_match가 1순위여야 함
        assert_eq!(results[0].item.id, doc_title_match.id);
        assert_eq!(results[1].item.id, doc_body_match.id);
        assert!(results[0].score > results[1].score);

        // 한글 토큰 검색 및 삭제 후 인덱스 동기화 검증
        let kr_results = repo
            .search(SearchQuery::try_new("역색인", Some(5)).unwrap())
            .await
            .unwrap();
        assert_eq!(kr_results.len(), 1);
        assert_eq!(kr_results[0].item.id, doc_title_match.id);

        repo.delete(doc_title_match.id).await.unwrap();
        let after_delete = repo
            .search(SearchQuery::try_new("역색인", Some(5)).unwrap())
            .await
            .unwrap();
        assert!(after_delete.is_empty());
    }

    #[tokio::test]
    async fn cancelled_create_does_not_leak_count_or_desync_index() {
        let repo = InMemoryItemRepository::new();
        let idx_guard = repo.index.write().await;

        {
            let fut = repo.create(CreateItem {
                title: "Cancelled item".to_string(),
                content: "Should never leak count or index".to_string(),
            });
            tokio::pin!(fut);
            tokio::select! {
                biased;
                res = &mut fut => panic!("create unexpectedly completed while index locked: {res:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }
        drop(idx_guard);

        assert_eq!(repo.len(), 0);
        assert!(repo.find_all().await.unwrap().is_empty());
        assert!(repo
            .search(SearchQuery::try_new("cancelled", Some(5)).unwrap())
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn cancelled_delete_preserves_item_and_index_consistency() {
        let repo = InMemoryItemRepository::new();
        let item1 = repo
            .create(CreateItem {
                title: "grpc grpc".to_string(),
                content: "x".to_string(),
            })
            .await
            .unwrap();
        let item2 = repo
            .create(CreateItem {
                title: "grpc".to_string(),
                content: "x".to_string(),
            })
            .await
            .unwrap();

        let shard_guard = repo.shards[shard_index(item1.id)].write().await;
        {
            let fut = repo.delete(item1.id);
            tokio::pin!(fut);
            tokio::select! {
                biased;
                res = &mut fut => panic!("delete unexpectedly completed while shard locked: {res:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }
        drop(shard_guard);

        assert_eq!(repo.len(), 2);
        assert!(repo.find_by_id(item1.id).await.unwrap().is_some());
        let top1 = repo
            .search(SearchQuery::try_new("grpc", Some(1)).unwrap())
            .await
            .unwrap();
        assert_eq!(top1.len(), 1);
        assert_eq!(top1[0].item.id, item1.id);

        repo.delete(item1.id).await.unwrap();
        assert_eq!(repo.len(), 1);
        let after_real_delete = repo
            .search(SearchQuery::try_new("grpc", Some(1)).unwrap())
            .await
            .unwrap();
        assert_eq!(after_real_delete.len(), 1);
        assert_eq!(after_real_delete[0].item.id, item2.id);
    }

    #[tokio::test]
    async fn cancelled_update_preserves_original_item_and_index() {
        let repo = InMemoryItemRepository::new();
        let created = repo
            .create(CreateItem {
                title: "original title".to_string(),
                content: "immutable body".to_string(),
            })
            .await
            .unwrap();

        let shard_guard = repo.shards[shard_index(created.id)].write().await;
        {
            let fut = repo.update(
                created.id,
                UpdateItem {
                    title: Some("updated title".to_string()),
                    content: None,
                },
            );
            tokio::pin!(fut);
            tokio::select! {
                biased;
                res = &mut fut => panic!("update unexpectedly completed while shard locked: {res:?}"),
                _ = tokio::task::yield_now() => {}
            }
        }
        drop(shard_guard);

        let stored = repo.find_by_id(created.id).await.unwrap().unwrap();
        assert_eq!(stored.title, "original title");
        assert_eq!(
            repo.search(SearchQuery::try_new("original", Some(5)).unwrap())
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(repo
            .search(SearchQuery::try_new("updated", Some(5)).unwrap())
            .await
            .unwrap()
            .is_empty());
    }

    fn real_arxiv_sample_papers() -> Vec<(&'static str, &'static str)> {
        // Verbatim real published arXiv papers from gfissore/arxiv-abstracts-2021
        // (0704.0001, 0704.0002, 0704.0007, 0704.0010, 0704.0034)
        vec![
            (
                "Calculation of prompt diphoton production cross sections at Tevatron and LHC energies",
                "A fully differential calculation in perturbative quantum chromodynamics is presented for the production of massive photon pairs at hadron colliders. All next-to-leading order perturbative contributions from quark-antiquark, gluon-(anti)quark, and gluon-gluon subprocesses are included.",
            ),
            (
                "Sparsity-certifying Graph Decompositions",
                "We describe a new algorithm, the (k,l)-pebble game with colors, and use it obtain a characterization of the family of (k,l)-sparse graphs and algorithmic solutions to a family of problems concerning tree decompositions of graphs.",
            ),
            (
                "Polymer Quantum Mechanics and its Continuum Limit",
                "A rather non-standard quantum representation of the canonical commutation relations of quantum mechanics systems, known as the polymer representation has gained some attention in recent years, due to its possible relation with Planck scale physics.",
            ),
            (
                "Partial cubes: structures, characterizations, and constructions",
                "Partial cubes are isometric subgraphs of hypercubes. Structures on a graph defined by means of semicubes, and Djokovic's and Winkler's relations play an important role in the theory of partial cubes.",
            ),
            (
                "Origin of adaptive mutants: a quantum measurement?",
                "This is a supplement to the paper arXiv:q-bio/0701050, containing the text of correspondence sent to Nature in 1990.",
            ),
        ]
    }

    #[tokio::test]
    async fn keyset_pagination_traverses_real_arxiv_papers_without_duplicates_or_skips() {
        let repo = InMemoryItemRepository::new();
        let mut created_ids = Vec::new();
        for (title, content) in real_arxiv_sample_papers() {
            let item = repo
                .create(CreateItem {
                    title: title.to_string(),
                    content: content.to_string(),
                })
                .await
                .unwrap();
            created_ids.push(item.id);
        }

        let mut seen = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let page = repo
                .find_page(PageQuery::try_new(Some(2), cursor.as_deref()).unwrap())
                .await
                .unwrap();
            for item in &page.items {
                seen.push(item.id);
            }
            if !page.has_more {
                assert!(page.next_cursor.is_none());
                break;
            }
            cursor = page.next_cursor;
        }

        assert_eq!(seen.len(), 5);
        let unique: HashSet<Uuid> = seen.iter().copied().collect();
        assert_eq!(unique.len(), 5);

        // Delete middle item and confirm keyset skips deleted entry cleanly
        repo.delete(created_ids[2]).await.unwrap();
        let mut after_delete = Vec::new();
        cursor = None;
        loop {
            let page = repo
                .find_page(PageQuery::try_new(Some(2), cursor.as_deref()).unwrap())
                .await
                .unwrap();
            after_delete.extend(page.items.iter().map(|i| i.id));
            if !page.has_more {
                break;
            }
            cursor = page.next_cursor;
        }
        assert_eq!(after_delete.len(), 4);
        assert!(!after_delete.contains(&created_ids[2]));
    }

    #[tokio::test]
    async fn topk_heap_matches_full_sort_ranking_on_real_arxiv_papers() {
        let repo = InMemoryItemRepository::new();
        for (title, content) in real_arxiv_sample_papers() {
            repo.create(CreateItem {
                title: title.to_string(),
                content: content.to_string(),
            })
            .await
            .unwrap();
        }

        // Single-term fast path ("quantum"): matches 3 papers (0704.0007, 0704.0034, 0704.0001)
        let full_single = repo
            .search(SearchQuery::try_new("quantum", Some(10)).unwrap())
            .await
            .unwrap();
        assert_eq!(full_single.len(), 3);
        let top2_single = repo
            .search(SearchQuery::try_new("quantum", Some(2)).unwrap())
            .await
            .unwrap();
        assert_eq!(top2_single.len(), 2);
        assert_eq!(top2_single[0].item.id, full_single[0].item.id);
        assert_eq!(top2_single[1].item.id, full_single[1].item.id);
        assert!(top2_single[0].score >= top2_single[1].score);

        // Multi-term path ("quantum graph cubes")
        let full_multi = repo
            .search(SearchQuery::try_new("quantum graph cubes", Some(10)).unwrap())
            .await
            .unwrap();
        assert!(full_multi.len() >= 4);
        let top2_multi = repo
            .search(SearchQuery::try_new("quantum graph cubes", Some(2)).unwrap())
            .await
            .unwrap();
        assert_eq!(top2_multi.len(), 2);
        assert_eq!(top2_multi[0].item.id, full_multi[0].item.id);
        assert_eq!(top2_multi[1].item.id, full_multi[1].item.id);
    }
}
