//! Atomic alias rebuild, guarded unlock, and `WriteBlockGuard` cleanup (`rebuild`, `unlock`).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::bulk::{restore_refresh_interval_with_retry, wait_for_cancel};
use crate::client::{OpenSearchClient, SwapAliasError};
use crate::config::IndexName;
use crate::error::PipelineError;

use super::{annotate_leftover_index, generate_backing_index_name, require_single_alias_target};

/// Output returned by [`unlock_alias_write`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnlockAliasResult {
    pub alias: String,
    pub index: String,
    pub unlocked: bool,
}

/// Output returned by [`rebuild_alias`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebuildAliasResult {
    pub alias: String,
    pub old_index: String,
    pub new_index: String,
    pub doc_count: u64,
    pub shards: u32,
    pub replicas: u32,
    pub total_elapsed_ms: u128,
    pub write_blocked_elapsed_ms: u128,
    pub old_index_note: String,
}

struct PreparedRebuild {
    old_seq_nos: BTreeMap<u32, i64>,
    new_count: u64,
}

const UNLOCK_MAX_ATTEMPTS: u32 = 3;
const UNLOCK_RETRY_DELAY_MS: u64 = 100;
const REINDEX_POLL_INTERVAL: Duration = Duration::from_secs(1);

struct WriteBlockGuard {
    armed: bool,
    client: OpenSearchClient,
    index: IndexName,
    handle: tokio::runtime::Handle,
}

impl WriteBlockGuard {
    fn new(client: OpenSearchClient, index: IndexName) -> Self {
        Self {
            armed: true,
            client,
            index,
            handle: tokio::runtime::Handle::current(),
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WriteBlockGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Log recovery guidance BEFORE spawning in case the runtime is already shutting down.
        tracing::warn!(
            index = %self.index,
            recovery = %format!("inspect with status and run unlock (or PUT /{}/_settings {{\"index\":{{\"blocks\":{{\"write\":false}}}}}}) once rebuild has exited", self.index),
            "WriteBlockGuard dropped while armed; scheduling write block unlock"
        );
        let client = self.client.clone();
        let index = self.index.clone();
        self.handle.spawn(async move {
            if let Err(err) = unlock_index_write_with_retry(&client, &index).await {
                tracing::warn!(
                    error = %err,
                    index = %index,
                    "Failed to unlock write block after dropped rebuild future"
                );
            }
        });
    }
}

async fn unlock_index_write_with_retry(
    client: &OpenSearchClient,
    index: &IndexName,
) -> Result<(), PipelineError> {
    let mut last_err = None;
    for attempt in 1..=UNLOCK_MAX_ATTEMPTS {
        match client.unlock_index_write(index).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                last_err = Some(err);
                if attempt < UNLOCK_MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_millis(
                        UNLOCK_RETRY_DELAY_MS * u64::from(attempt),
                    ))
                    .await;
                }
            }
        }
    }
    let detail = last_err
        .map(|e| e.to_string())
        .unwrap_or_else(|| "unknown error".into());
    Err(PipelineError::Http(format!(
        "failed to unlock index '{index}' after {UNLOCK_MAX_ATTEMPTS} attempts ({detail}); inspect with status and run unlock once rebuild has exited"
    )))
}

/// Clears `index.blocks.write` on the single index backing `alias` only when no `_reindex`
/// or pending `index-aliases` tasks exist (refuses if either check fails).
///
/// Does not remove `read_only` or `read_only_allow_delete` blocks.
pub async fn unlock_alias_write(
    client: &OpenSearchClient,
    alias: &IndexName,
) -> Result<UnlockAliasResult, PipelineError> {
    let index = require_single_alias_target(client, alias).await?;

    let reindex_tasks = client.list_active_reindex_tasks().await.map_err(|err| {
        PipelineError::Validation(format!(
            "refusing unlock on '{index}': failed to inspect active _reindex tasks ({err})"
        ))
    })?;
    if !reindex_tasks.is_empty() {
        return Err(PipelineError::Validation(format!(
            "refusing unlock on '{index}': {} active _reindex task(s) running ({:?})",
            reindex_tasks.len(),
            reindex_tasks
        )));
    }

    let pending_aliases = client.has_pending_alias_tasks().await.map_err(|err| {
        PipelineError::Validation(format!(
            "refusing unlock on '{index}': failed to inspect pending cluster tasks ({err})"
        ))
    })?;
    if pending_aliases {
        return Err(PipelineError::Validation(format!(
            "refusing unlock on '{index}': pending 'index-aliases' task detected in _cluster/pending_tasks"
        )));
    }

    client.unlock_index_write(&index).await?;
    Ok(UnlockAliasResult {
        alias: alias.as_str().to_string(),
        index: index.as_str().to_string(),
        unlocked: true,
    })
}

async fn cleanup_unlock_with_guard(
    client: &OpenSearchClient,
    old_index: &IndexName,
    guard: &mut WriteBlockGuard,
    base_err: PipelineError,
) -> PipelineError {
    match unlock_index_write_with_retry(client, old_index).await {
        Ok(()) => {
            guard.disarm();
            base_err
        }
        Err(unlock_err) => {
            guard.disarm();
            PipelineError::Validation(format!(
                "{base_err} | AND unlock failed on '{old_index}': {unlock_err}"
            ))
        }
    }
}

async fn cancel_matching_reindex_tasks(
    client: &OpenSearchClient,
    old_index: &IndexName,
    new_index: &IndexName,
) {
    if let Ok(tasks) = client.list_active_reindex_tasks().await {
        let old_marker = format!("[{old_index}]");
        let new_marker = format!("[{new_index}]");
        for task in tasks {
            if task.description.contains(&old_marker) && task.description.contains(&new_marker) {
                let _ = client.cancel_task(&task.task_id).await;
            }
        }
    }
}

/// Runs rebuild steps 3–7 (block old, snapshot seq_no, async reindex, verify new & pre-swap state).
///
/// The caller handles leftover-index annotation and write-block unlock in one single place on error.
async fn prepare_rebuild(
    client: &OpenSearchClient,
    old_index: &IndexName,
    new_index: &IndexName,
    shards: u32,
    cancel_rx: &mut watch::Receiver<bool>,
    poll_interval: Duration,
) -> Result<PreparedRebuild, PipelineError> {
    // Step 3: block writes on old index (WriteBlockGuard is already armed by caller).
    client.block_index_write(old_index).await?;

    // Step 4: refresh old index, record doc count and all primary shard max_seq_no values.
    client.refresh_index(old_index).await?;
    let old_count = client.count(old_index).await?;
    let old_seq_nos: BTreeMap<u32, i64> = client.get_primary_max_seq_nos(old_index).await?;
    if old_seq_nos.len() != shards as usize {
        return Err(PipelineError::Validation(format!(
            "primary shard count mismatch on '{old_index}': expected {shards}, got {} ({old_seq_nos:?})",
            old_seq_nos.len()
        )));
    }

    if *cancel_rx.borrow() {
        return Err(PipelineError::Cancelled(
            "rebuild cancelled before starting _reindex".into(),
        ));
    }

    // Step 5: start async _reindex (op_type: create) and poll until completion.
    let task_id = match client.start_reindex_async(old_index, new_index).await {
        Ok(id) => id,
        Err(err) => {
            cancel_matching_reindex_tasks(client, old_index, new_index).await;
            return Err(err);
        }
    };

    loop {
        if *cancel_rx.borrow() {
            let _ = client.cancel_task(&task_id).await;
            return Err(PipelineError::Cancelled(format!(
                "rebuild cancelled during _reindex task '{task_id}'"
            )));
        }

        let status = match client.get_task_status(&task_id).await {
            Ok(s) => s,
            Err(err) => {
                let _ = client.cancel_task(&task_id).await;
                return Err(err);
            }
        };

        if status.completed {
            if let Some(err_detail) = status.error {
                return Err(PipelineError::upstream(
                    502,
                    &format!("_reindex task '{task_id}' failed: {err_detail}"),
                ));
            }
            if !status.failures.is_empty() || status.version_conflicts > 0 {
                return Err(PipelineError::Validation(format!(
                    "_reindex task '{task_id}' reported {} failure(s) and {} version_conflict(s)",
                    status.failures.len(),
                    status.version_conflicts
                )));
            }
            break;
        }

        tokio::select! {
            () = wait_for_cancel(cancel_rx) => {
                let _ = client.cancel_task(&task_id).await;
                return Err(PipelineError::Cancelled(format!(
                    "rebuild cancelled while polling _reindex task '{task_id}'"
                )));
            }
            _ = tokio::time::sleep(poll_interval) => {}
        }
    }

    // Step 6: restore new index refresh_interval="1s", refresh, verify exact doc count.
    restore_refresh_interval_with_retry(client, new_index).await?;
    client.refresh_index(new_index).await?;
    let new_count = client.count(new_index).await?;
    if new_count != old_count {
        return Err(PipelineError::Validation(format!(
            "rebuild doc count mismatch: old '{old_index}'={old_count}, new '{new_index}'={new_count}"
        )));
    }

    // Step 7: pre-swap re-verification (old still locked AND every primary shard max_seq_no unchanged).
    let pre_swap_settings = client.get_index_settings_summary(old_index).await?;
    if !pre_swap_settings.write_block_active {
        return Err(PipelineError::Validation(format!(
            "pre-swap check failed: '{old_index}' is no longer write-blocked"
        )));
    }
    let pre_swap_seq_nos = client.get_primary_max_seq_nos(old_index).await?;
    if pre_swap_seq_nos != old_seq_nos {
        return Err(PipelineError::Validation(format!(
            "pre-swap check failed: '{old_index}' shard max_seq_no changed (before={old_seq_nos:?}, now={pre_swap_seq_nos:?})"
        )));
    }

    Ok(PreparedRebuild {
        old_seq_nos,
        new_count,
    })
}

/// Rebuilds the single backing index behind `alias` into a freshly created index with the latest
/// mapping/analyzer while keeping search online and blocking writes until atomic swap completes.
pub async fn rebuild_alias(
    client: &OpenSearchClient,
    alias: &IndexName,
    cancel_rx: watch::Receiver<bool>,
) -> Result<RebuildAliasResult, PipelineError> {
    rebuild_alias_with_poll(client, alias, cancel_rx, REINDEX_POLL_INTERVAL).await
}

/// Same as [`rebuild_alias`] with an explicit `_reindex` task polling interval.
pub async fn rebuild_alias_with_poll(
    client: &OpenSearchClient,
    alias: &IndexName,
    mut cancel_rx: watch::Receiver<bool>,
    poll_interval: Duration,
) -> Result<RebuildAliasResult, PipelineError> {
    let total_started = Instant::now();

    // Step 1: resolve single old backing index; refuse if already write-blocked.
    let old_index = require_single_alias_target(client, alias).await?;
    let old_settings = client.get_index_settings_summary(&old_index).await?;
    if old_settings.write_blocked {
        return Err(PipelineError::Validation(format!(
            "alias '{alias}' backing index '{old_index}' is already write-blocked ({:?}); inspect with status and resolve with unlock before rebuild",
            old_settings.write_blocks
        )));
    }
    let shards = old_settings.number_of_shards;
    let replicas = old_settings.number_of_replicas;

    // Step 2: create new index copying shard/replica counts with refresh_interval = "-1".
    let new_index = generate_backing_index_name(alias)?;
    if let Err(err) = client
        .create_scientific_index_with_refresh(&new_index, shards, replicas, "-1")
        .await
    {
        return Err(PipelineError::Validation(format!(
            "index creation failed ({err}); new index '{new_index}' 생성됐을 수 있음 — inspect via GET /{new_index} before retrying or deleting"
        )));
    }

    // Arm WriteBlockGuard BEFORE sending _block/write so timeout/partial ack/drop unlocks.
    let mut guard = WriteBlockGuard::new(client.clone(), old_index.clone());
    let blocked_started = Instant::now();

    let prepared = match prepare_rebuild(
        client,
        &old_index,
        &new_index,
        shards,
        &mut cancel_rx,
        poll_interval,
    )
    .await
    {
        Ok(p) => p,
        Err(err) => {
            return Err(cleanup_unlock_with_guard(
                client,
                &old_index,
                &mut guard,
                annotate_leftover_index(err, &new_index),
            )
            .await);
        }
    };

    // Step 8: re-check cancel right before disarming; once swap starts, ignore cancel through step 10.
    if *cancel_rx.borrow() {
        let err = PipelineError::Cancelled("rebuild cancelled before atomic alias swap".into());
        return Err(cleanup_unlock_with_guard(
            client,
            &old_index,
            &mut guard,
            annotate_leftover_index(err, &new_index),
        )
        .await);
    }
    guard.disarm();
    let swap_res = client
        .swap_alias_atomic(alias, &old_index, &new_index)
        .await;

    // Step 9: resolve uncertain/failed swap outcomes without unlocking unless definitively rejected.
    if let Err(swap_err) = swap_res {
        let recheck = client.resolve_alias(alias).await;
        match recheck {
            Ok(targets) if targets.as_slice() == [new_index.as_str()] => {
                // Swap actually succeeded on cluster; proceed to step 10.
            }
            Ok(targets) if targets.as_slice() == [old_index.as_str()] => {
                if let SwapAliasError::Definitive4xx { status, body } = swap_err {
                    let base = annotate_leftover_index(
                        PipelineError::upstream(status, &body),
                        &new_index,
                    );
                    let mut tmp_guard = WriteBlockGuard::new(client.clone(), old_index.clone());
                    return Err(cleanup_unlock_with_guard(client, &old_index, &mut tmp_guard, base).await);
                }
                let detail = match swap_err {
                    SwapAliasError::Uncertain(e) => e.to_string(),
                    SwapAliasError::Definitive4xx { status, body } => {
                        format!("HTTP {status}: {body}")
                    }
                };
                return Err(PipelineError::Validation(format!(
                    "alias swap outcome uncertain ({detail}); alias still reports '{old_index}', leaving '{old_index}' LOCKED. Check with status and run unlock only after confirming swap state [new index '{new_index}' NOT auto-deleted]"
                )));
            }
            Ok(targets) => {
                return Err(PipelineError::Validation(format!(
                    "alias swap outcome uncertain ({swap_err:?}); alias currently points to {targets:?}. Leaving '{old_index}' LOCKED; inspect with status and unlock [new index '{new_index}' NOT auto-deleted]"
                )));
            }
            Err(check_err) => {
                return Err(PipelineError::Validation(format!(
                    "alias swap outcome uncertain ({swap_err:?}) and alias re-check failed ({check_err}). Leaving '{old_index}' LOCKED; inspect with status and unlock [new index '{new_index}' NOT auto-deleted]"
                )));
            }
        }
    }

    let write_blocked_elapsed_ms = blocked_started.elapsed().as_millis();

    // Step 10: leave old index LOCKED and verify old shard max_seq_no one last time.
    let post_swap_seq_nos = match client.get_primary_max_seq_nos(&old_index).await {
        Ok(m) => m,
        Err(err) => {
            return Err(PipelineError::Validation(format!(
                "alias는 새 색인으로 교체됨, 마지막 확인만 실패 (alias '{alias}': old='{old_index}', new='{new_index}', error={err}); 옛 색인을 지우기 전에 확인하세요"
            )));
        }
    };
    if post_swap_seq_nos != prepared.old_seq_nos {
        return Err(PipelineError::Validation(format!(
            "CRITICAL: alias '{alias}' switched to '{new_index}', BUT old index '{old_index}' max_seq_no changed during swap (before={:?}, after={post_swap_seq_nos:?}); writes may exist only in locked '{old_index}' — do NOT delete '{old_index}' before recovering them",
            prepared.old_seq_nos
        )));
    }

    Ok(RebuildAliasResult {
        alias: alias.as_str().to_string(),
        old_index: old_index.as_str().to_string(),
        new_index: new_index.as_str().to_string(),
        doc_count: prepared.new_count,
        shards,
        replicas,
        total_elapsed_ms: total_started.elapsed().as_millis(),
        write_blocked_elapsed_ms,
        old_index_note: format!(
            "old index '{old_index}' was left write-blocked and NOT auto-deleted; inspect via GET /{old_index}/_count and delete manually via DELETE /{old_index} after verification"
        ),
    })
}

#[cfg(test)]
#[path = "../../tests/internal/rebuild_guard.rs"]
mod tests;
