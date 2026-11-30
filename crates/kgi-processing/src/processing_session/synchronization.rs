use std::{
    collections::{HashSet, VecDeque},
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use kgi_core::timing::Timing;
use kgi_model::{
    block::{BlockHash, ConsensusOrder, MaterializedSyncAnchor, ValidatedNodeBlock, VspcPoint},
    vspc::VspcChange,
};
use kgi_node::{
    error::NodeError,
    rpc::{CatchupSinkSample, ValidatedRpcClient},
};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;

use crate::{
    block_processor::{BlockOverlap, BlockSubmissionError, BlockSyntheticInput},
    vspc_processor::{VspcOverlap, VspcSubmissionError, VspcSyntheticInput},
};

/// Normalized node operations consumed by the session synchronization pump.
pub(crate) trait SynchronizationRpc: Send + Sync + 'static {
    /// Returns the exact validated target block interval used for idle Catchup pacing.
    fn target_time_per_block(&self) -> Duration;

    /// Returns the validated maximum DAA-score distance used by the rolling Catchup trigger.
    fn catchup_max_daa_gap(&self) -> u64;

    /// Obtains the current normalized Catchup sink sample.
    fn catchup_sink_sample(&self) -> impl Future<Output = Result<CatchupSinkSample, NodeError>> + Send;

    /// Obtains one inclusive-anchor-stripped normalized GetBlocks page.
    fn get_blocks(&self, low_hash: BlockHash) -> impl Future<Output = Result<Vec<ValidatedNodeBlock>, NodeError>> + Send;

    /// Obtains one normalized VSPC V2 response from `low_hash`.
    fn virtual_chain_from(&self, low_hash: BlockHash) -> impl Future<Output = Result<VspcChange, NodeError>> + Send;
}

impl SynchronizationRpc for ValidatedRpcClient {
    fn target_time_per_block(&self) -> Duration {
        Duration::from_millis(self.node_info().consensus.target_time_per_block_ms())
    }

    fn catchup_max_daa_gap(&self) -> u64 {
        self.node_info().consensus.catchup_max_daa_gap()
    }

    async fn catchup_sink_sample(&self) -> Result<CatchupSinkSample, NodeError> {
        self.catchup_sink_sample().await
    }

    async fn get_blocks(&self, low_hash: BlockHash) -> Result<Vec<ValidatedNodeBlock>, NodeError> {
        self.get_blocks(low_hash).await
    }

    async fn virtual_chain_from(&self, low_hash: BlockHash) -> Result<VspcChange, NodeError> {
        self.virtual_chain_from(low_hash).await
    }
}

pub(super) trait BlockInput: Clone + Send + Sync + 'static {
    fn submit(&self, block: ValidatedNodeBlock) -> impl Future<Output = Result<(), BlockSubmissionError>> + Send;
}

impl BlockInput for BlockSyntheticInput {
    async fn submit(&self, block: ValidatedNodeBlock) -> Result<(), BlockSubmissionError> {
        self.submit(block).await
    }
}

pub(super) trait VspcInput: Clone + Send + Sync + 'static {
    fn submit(&self, change: VspcChange) -> impl Future<Output = Result<(), VspcSubmissionError>> + Send;
}

impl VspcInput for VspcSyntheticInput {
    async fn submit(&self, change: VspcChange) -> Result<(), VspcSubmissionError> {
        self.submit(change).await
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MarkerEvidence {
    Unknown,
    Present,
    Removed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RollingMarker {
    sample: CatchupSinkSample,
    /// Evidence that the sampled sink is present on, or was removed from, the observed VSPC progression.
    evidence: MarkerEvidence,
    seen_by_get_blocks: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CatchupReason {
    /// The rolling sink marker was present and remained within the validated DAA gap.
    RollingMarker,
    /// The page-wide maximum consensus order occurred before the final block.
    GlobalMaximumBeforePageEnd,
    /// The normalized GetBlocks page contained fewer than three blocks.
    ShortGetBlocksPage,
    /// The normalized VSPC response contained no added path.
    EmptyVspcPage,
}

/// Catchup eligibility established while retaining the complete triggering page.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct CatchupTrigger {
    /// Evidence path that established eligibility.
    pub(super) reason: CatchupReason,
    /// Current rolling sink sample when eligibility was established.
    pub(super) sink_sample: CatchupSinkSample,
    /// Materialized session anchor supplying both processor Catchup lower bounds.
    pub(super) lower_bound: VspcPoint,
}

/// Failure produced by the synchronization task before lifecycle translation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum SynchronizationError {
    /// The exact node generation returned a typed operation failure.
    Node(NodeError),
    /// The BlockProcessor synthetic endpoint closed while the session was active.
    BlockInputClosed,
    /// The VspcProcessor synthetic endpoint closed while the session was active.
    VspcInputClosed,
}

/// Failure to resume synchronization after the session's Catchup handoff.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SynchronizationControlError {
    /// Catchup activation was requested before launch or more than once.
    InvalidState,
    /// The synchronization task stopped accepting lifecycle control.
    ControlUnavailable,
    /// The synchronization task panicked or was cancelled before its Live barrier completed.
    WorkerJoinFailed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SynchronizationCommand {
    CatchupActivated,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum SynchronizationEvent {
    /// The pump retained a complete page and requires the session's Catchup handoff.
    CatchupReady(CatchupTrigger),
    /// Both processor overlaps were observed at a complete PostSeal page boundary.
    LiveReady,
    /// Synchronization ended with a typed active-session failure.
    Failed(SynchronizationError),
}

/// Inert-then-single-start owner of one session synchronization task.
pub(super) struct Synchronization<R: SynchronizationRpc> {
    task: SynchronizationTask<R>,
    commands: mpsc::UnboundedSender<SynchronizationCommand>,
    cancellation: CancellationToken,
    events: mpsc::UnboundedReceiver<SynchronizationEvent>,
}

enum SynchronizationTask<R: SynchronizationRpc> {
    Inert {
        pump: Box<SynchronizationPump<R, BlockSyntheticInput, VspcSyntheticInput>>,
        commands: mpsc::UnboundedReceiver<SynchronizationCommand>,
        event_sender: mpsc::UnboundedSender<SynchronizationEvent>,
        block_overlap: BlockOverlap,
        vspc_overlap: VspcOverlap,
        post_seal: Arc<AtomicBool>,
    },
    Launching,
    Running {
        join: JoinHandle<()>,
        catchup_activated: bool,
    },
    Complete,
}

impl<R: SynchronizationRpc> Synchronization<R> {
    /// Constructs task ownership and channels without starting RPC or processor work.
    pub(super) fn new(
        rpc: Arc<R>,
        blocks: BlockSyntheticInput,
        vspc: VspcSyntheticInput,
        block_overlap: BlockOverlap,
        vspc_overlap: VspcOverlap,
        post_seal: Arc<AtomicBool>,
        timing: Timing,
    ) -> Self {
        let (event_sender, events) = mpsc::unbounded_channel();
        let (command_sender, commands) = mpsc::unbounded_channel();
        let pump = Box::new(SynchronizationPump::new(rpc, blocks, vspc, timing));
        Self {
            task: SynchronizationTask::Inert { pump, commands, event_sender, block_overlap, vspc_overlap, post_seal },
            commands: command_sender,
            cancellation: CancellationToken::new(),
            events,
        }
    }

    /// Starts synchronization from the prepared anchor exactly once.
    pub(super) fn start(&mut self, anchor: MaterializedSyncAnchor) {
        let task = std::mem::replace(&mut self.task, SynchronizationTask::Launching);
        let SynchronizationTask::Inert { mut pump, mut commands, event_sender, block_overlap, vspc_overlap, post_seal } = task else {
            panic!("synchronization starts exactly once");
        };
        let cancellation = self.cancellation.clone();
        let join = tokio::spawn(async move {
            kaspa_core::info!("ProcessingSession synchronization started from anchor {}", anchor.point.hash());
            let lower_bound = anchor.point;
            let mut position = SynchronizationPosition::new(lower_bound.hash());
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    kaspa_core::debug!("ProcessingSession synchronization cancelled before Catchup");
                    return;
                },
                result = pump.run_until_catchup(&mut position, &lower_bound) => result,
            };
            let trigger = match result {
                Ok(trigger) => {
                    kaspa_core::info!(
                        "ProcessingSession synchronization reached Catchup eligibility: reason={:?}, sink_hash={}, sink_daa_score={}",
                        trigger.reason,
                        trigger.sink_sample.hash,
                        trigger.sink_sample.daa_score,
                    );
                    trigger
                }
                Err(error) => {
                    kaspa_core::warn!("ProcessingSession synchronization failed: {error:?}");
                    event_sender
                        .send(SynchronizationEvent::Failed(error))
                        .expect("ProcessingSession retains the synchronization event receiver until joined shutdown");
                    cancellation.cancelled().await;
                    return;
                }
            };
            event_sender
                .send(SynchronizationEvent::CatchupReady(trigger))
                .expect("ProcessingSession retains the synchronization event receiver until joined shutdown");
            tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    kaspa_core::debug!("ProcessingSession synchronization cancelled while awaiting Catchup activation");
                    return;
                },
                command = commands.recv() => {
                    assert_eq!(command, Some(SynchronizationCommand::CatchupActivated), "session owner retains exact synchronization control");
                },
            }
            kaspa_core::info!("ProcessingSession synchronization resumed after Catchup activation");
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    kaspa_core::debug!("ProcessingSession Catchup synchronization cancelled");
                    return;
                },
                result = pump.run_catchup(&mut position, &lower_bound, &block_overlap, &vspc_overlap, &post_seal) => result,
            };
            match result {
                Ok(()) => {
                    kaspa_core::info!("ProcessingSession synchronization reached the global Live boundary");
                    event_sender
                        .send(SynchronizationEvent::LiveReady)
                        .expect("ProcessingSession retains the synchronization event receiver until joined Live transition");
                }
                Err(error) => {
                    kaspa_core::warn!("ProcessingSession Catchup synchronization failed: {error:?}");
                    event_sender
                        .send(SynchronizationEvent::Failed(error))
                        .expect("ProcessingSession retains the synchronization event receiver until joined shutdown");
                    cancellation.cancelled().await;
                }
            }
        });
        self.task = SynchronizationTask::Running { join, catchup_activated: false };
    }

    /// Resumes retained synthetic work after the complete Catchup handoff succeeds.
    pub(super) fn activate_catchup(&mut self) -> Result<(), SynchronizationControlError> {
        let SynchronizationTask::Running { catchup_activated, .. } = &mut self.task else {
            return Err(SynchronizationControlError::InvalidState);
        };
        if *catchup_activated {
            return Err(SynchronizationControlError::InvalidState);
        }
        self.commands.send(SynchronizationCommand::CatchupActivated).map_err(|_| SynchronizationControlError::ControlUnavailable)?;
        *catchup_activated = true;
        Ok(())
    }

    /// Joins synthetic production after the task reports the global Live boundary.
    pub(super) async fn finish_live(&mut self) -> Result<(), SynchronizationControlError> {
        let SynchronizationTask::Running { join, .. } = &mut self.task else {
            return Err(SynchronizationControlError::InvalidState);
        };
        join.await.map_err(|_| SynchronizationControlError::WorkerJoinFailed)?;
        self.task = SynchronizationTask::Complete;
        Ok(())
    }

    /// Returns whether synchronization can still produce a session event.
    pub(super) fn event_pending(&self) -> bool {
        matches!(self.task, SynchronizationTask::Running { .. })
    }

    /// Returns whether a synchronization result is queued for deterministic session tests.
    #[cfg(test)]
    pub(super) fn has_queued_event(&self) -> bool {
        !self.events.is_empty()
    }

    /// Waits for the next synchronization conclusion requiring session action.
    pub(super) async fn next_event(&mut self) -> Option<SynchronizationEvent> {
        self.events.recv().await
    }

    /// Consumes the synchronization owner and joins any launched work.
    pub(super) async fn shutdown(self) {
        self.cancellation.cancel();
        match self.task {
            SynchronizationTask::Inert { .. } => {}
            SynchronizationTask::Launching => unreachable!("synchronization launch transition does not suspend"),
            SynchronizationTask::Running { join, .. } => {
                let _ = join.await;
            }
            SynchronizationTask::Complete => {}
        }
        kaspa_core::debug!("ProcessingSession synchronization stopped");
    }
}

impl From<NodeError> for SynchronizationError {
    fn from(error: NodeError) -> Self {
        Self::Node(error)
    }
}

/// Ordered pre-Catchup synchronization state retained by one ProcessingSession.
pub(super) struct SynchronizationPump<R: SynchronizationRpc, B: BlockInput, V: VspcInput> {
    rpc: Arc<R>,
    blocks: B,
    vspc: V,
    timing: Timing,
    marker: Option<RollingMarker>,
    held_page: VecDeque<ValidatedNodeBlock>,
    held_page_evaluated: bool,
    pending_vspc: Option<VspcChange>,
    empty_vspc_deadline: Option<Instant>,
    catchup_sent: HashSet<BlockHash>,
}

#[derive(Clone, Copy)]
struct SynchronizationPosition {
    block_cursor: BlockHash,
    vspc_cursor: BlockHash,
}

impl SynchronizationPosition {
    fn new(cursor: BlockHash) -> Self {
        Self { block_cursor: cursor, vspc_cursor: cursor }
    }
}

impl<R: SynchronizationRpc, B: BlockInput, V: VspcInput> SynchronizationPump<R, B, V> {
    pub(super) fn new(rpc: Arc<R>, blocks: B, vspc: V, timing: Timing) -> Self {
        Self {
            rpc,
            blocks,
            vspc,
            timing,
            marker: None,
            held_page: VecDeque::new(),
            held_page_evaluated: false,
            pending_vspc: None,
            empty_vspc_deadline: None,
            catchup_sent: HashSet::new(),
        }
    }

    /// Runs the ordered pump until Catchup is eligible, retaining its triggering page.
    async fn run_until_catchup(
        &mut self,
        position: &mut SynchronizationPosition,
        lower_bound: &VspcPoint,
    ) -> Result<CatchupTrigger, SynchronizationError> {
        self.initialize_marker(position).await?;
        loop {
            if let Some(trigger) = self.advance(position, lower_bound, false).await? {
                return Ok(trigger);
            }
        }
    }

    async fn run_catchup(
        &mut self,
        position: &mut SynchronizationPosition,
        lower_bound: &VspcPoint,
        block_overlap: &BlockOverlap,
        vspc_overlap: &VspcOverlap,
        post_seal: &AtomicBool,
    ) -> Result<(), SynchronizationError> {
        loop {
            self.wait_for_idle_catchup_deadline().await;
            if self.live_ready(block_overlap, vspc_overlap, post_seal) {
                return Ok(());
            }
            self.advance(position, lower_bound, true).await?;
            if self.live_ready(block_overlap, vspc_overlap, post_seal) {
                return Ok(());
            }
        }
    }

    fn live_ready(&self, block_overlap: &BlockOverlap, vspc_overlap: &VspcOverlap, post_seal: &AtomicBool) -> bool {
        self.held_page.is_empty()
            && self.pending_vspc.is_none()
            && self.empty_vspc_deadline.is_none()
            && post_seal.load(Ordering::Acquire)
            && block_overlap.observed()
            && vspc_overlap.observed()
    }

    async fn advance(
        &mut self,
        position: &mut SynchronizationPosition,
        lower_bound: &VspcPoint,
        catchup: bool,
    ) -> Result<Option<CatchupTrigger>, SynchronizationError> {
        self.ensure_vspc_response(position).await?;
        if self.held_page.is_empty() {
            let low_hash = position.block_cursor;
            let page = self.rpc.get_blocks(low_hash).await?;
            kaspa_core::debug!(
                "ProcessingSession fetched GetBlocks page: phase={}, low_hash={}, blocks={}",
                if catchup { "catchup" } else { "pre-catchup" },
                low_hash,
                page.len(),
            );
            self.held_page = page.into();
            self.held_page_evaluated = catchup;
        }
        if !self.held_page_evaluated {
            self.held_page_evaluated = true;
            if let Some(trigger) = self.evaluate_complete_page(position, lower_bound).await? {
                return Ok(Some(trigger));
            }
        }
        self.dispatch_through_pending_destination(position, catchup).await?;
        Ok(None)
    }

    async fn wait_for_idle_catchup_deadline(&mut self) {
        if !self.held_page.is_empty() || self.pending_vspc.is_some() {
            return;
        }
        let Some(deadline) = self.empty_vspc_deadline else {
            return;
        };
        self.timing.sleep_until(deadline).await;
        self.empty_vspc_deadline = None;
    }

    fn held_page(&self) -> &VecDeque<ValidatedNodeBlock> {
        &self.held_page
    }

    async fn initialize_marker(&mut self, position: &SynchronizationPosition) -> Result<(), SynchronizationError> {
        if self.marker.is_some() {
            return Ok(());
        }
        let sample = self.rpc.catchup_sink_sample().await?;
        let cursor_equal = sample.hash == position.vspc_cursor;
        self.marker = Some(RollingMarker {
            sample,
            evidence: if cursor_equal { MarkerEvidence::Present } else { MarkerEvidence::Unknown },
            seen_by_get_blocks: cursor_equal,
        });
        kaspa_core::debug!(
            "ProcessingSession initialized Catchup marker: hash={}, daa_score={}, cursor_equal={}",
            sample.hash,
            sample.daa_score,
            cursor_equal,
        );
        Ok(())
    }

    async fn ensure_vspc_response(&mut self, position: &SynchronizationPosition) -> Result<(), SynchronizationError> {
        if self.pending_vspc.is_some() || self.empty_vspc_deadline.is_some() {
            return Ok(());
        }
        let low_hash = position.vspc_cursor;
        let change = self.rpc.virtual_chain_from(low_hash).await?;
        let empty_deadline = change.added.is_empty().then(|| {
            self.timing
                .now()
                .checked_add(self.rpc.target_time_per_block())
                .expect("the validated target block interval fits a monotonic deadline")
        });
        kaspa_core::debug!(
            "ProcessingSession fetched VSPC page: low_hash={}, removed={}, added={}",
            low_hash,
            change.removed.len(),
            change.added.len(),
        );
        if let Some(deadline) = empty_deadline {
            self.empty_vspc_deadline = Some(deadline);
            return Ok(());
        }
        self.observe_marker(&change, position);
        self.pending_vspc = Some(change);
        Ok(())
    }

    async fn evaluate_complete_page(
        &mut self,
        position: &SynchronizationPosition,
        lower_bound: &VspcPoint,
    ) -> Result<Option<CatchupTrigger>, SynchronizationError> {
        loop {
            let marker_hash = self.marker.expect("the initial Catchup marker is installed").sample.hash;
            if self.held_page.iter().any(|block| block.hash == marker_hash) {
                self.marker.as_mut().expect("the marker exists").seen_by_get_blocks = true;
            }

            let marker = self.marker.expect("the marker exists");
            if marker.seen_by_get_blocks && marker.evidence != MarkerEvidence::Unknown {
                let refreshed = self.rpc.catchup_sink_sample().await?;
                if marker.evidence == MarkerEvidence::Present
                    && let Some(gap) = refreshed.daa_score.checked_sub(marker.sample.daa_score)
                    && gap <= self.rpc.catchup_max_daa_gap()
                {
                    return Ok(Some(CatchupTrigger {
                        reason: CatchupReason::RollingMarker,
                        sink_sample: marker.sample,
                        lower_bound: *lower_bound,
                    }));
                }
                kaspa_core::debug!(
                    "ProcessingSession replaced rolling Catchup marker: previous_hash={}, previous_daa_score={}, replacement_hash={}, replacement_daa_score={}, evidence={:?}",
                    marker.sample.hash,
                    marker.sample.daa_score,
                    refreshed.hash,
                    refreshed.daa_score,
                    marker.evidence,
                );
                self.replace_marker(refreshed, position);
                let replacement = self.marker.expect("the replacement marker exists");
                if replacement.seen_by_get_blocks && replacement.evidence != MarkerEvidence::Unknown {
                    continue;
                }
            }
            break;
        }

        let reason = if self.empty_vspc_deadline.is_some() {
            Some(CatchupReason::EmptyVspcPage)
        } else if self.held_page.len() < 3 {
            Some(CatchupReason::ShortGetBlocksPage)
        } else if page_global_maximum_precedes_end(&self.held_page) {
            Some(CatchupReason::GlobalMaximumBeforePageEnd)
        } else {
            None
        };
        Ok(reason.map(|reason| CatchupTrigger {
            reason,
            sink_sample: self.marker.expect("the marker exists").sample,
            lower_bound: *lower_bound,
        }))
    }

    fn replace_marker(&mut self, sample: CatchupSinkSample, position: &SynchronizationPosition) {
        let pending_contains = self.pending_vspc.as_ref().is_some_and(|change| change.added.contains(&sample.hash));
        let block_cursor = position.block_cursor;
        let vspc_cursor = position.vspc_cursor;
        self.marker = Some(RollingMarker {
            sample,
            evidence: if sample.hash == vspc_cursor || pending_contains { MarkerEvidence::Present } else { MarkerEvidence::Unknown },
            seen_by_get_blocks: sample.hash == block_cursor || self.held_page.iter().any(|block| block.hash == sample.hash),
        });
    }

    fn observe_marker(&mut self, change: &VspcChange, position: &SynchronizationPosition) {
        let vspc_cursor = position.vspc_cursor;
        let marker = self.marker.as_mut().expect("the initial Catchup marker is installed");
        marker.evidence = match marker.evidence {
            MarkerEvidence::Present if change.removed.contains(&marker.sample.hash) => MarkerEvidence::Removed,
            MarkerEvidence::Unknown if vspc_cursor == marker.sample.hash || change.added.contains(&marker.sample.hash) => {
                MarkerEvidence::Present
            }
            evidence => evidence,
        };
    }

    async fn dispatch_through_pending_destination(
        &mut self,
        position: &mut SynchronizationPosition,
        record_catchup: bool,
    ) -> Result<(), SynchronizationError> {
        let started = Instant::now();
        let Some(destination) =
            self.pending_vspc.as_ref().map(|change| *change.added.last().expect("a pending VSPC response has a destination"))
        else {
            assert!(self.empty_vspc_deadline.is_some(), "a nonempty VSPC response supplies a pending destination");
            let examined = self.held_page.len();
            let mut accepted = 0;
            while let Some(block) = self.held_page.pop_front() {
                accepted += usize::from(self.submit_block(position, block, record_catchup).await?);
            }
            kaspa_core::debug!(
                "ProcessingSession dispatched synthetic page: blocks={}, duplicates={}, vspc_changes=0, remaining_blocks=0, elapsed_ms={}",
                accepted,
                examined - accepted,
                started.elapsed().as_millis(),
            );
            return Ok(());
        };
        let destination_position = self.held_page.iter().position(|block| block.hash == destination);
        let count = destination_position.map_or(self.held_page.len(), |position| position + 1);
        let mut accepted = 0;
        for _ in 0..count {
            let block = self.held_page.pop_front().expect("the selected dispatch prefix exists");
            accepted += usize::from(self.submit_block(position, block, record_catchup).await?);
        }
        if destination_position.is_none() {
            kaspa_core::debug!(
                "ProcessingSession dispatched synthetic page prefix: blocks={}, duplicates={}, vspc_changes=0, remaining_blocks={}, destination_pending=true, elapsed_ms={}",
                accepted,
                count - accepted,
                self.held_page.len(),
                started.elapsed().as_millis(),
            );
            return Ok(());
        }

        let change = self.pending_vspc.take().expect("the destination belongs to the pending VSPC response");
        let removed = change.removed.len();
        let added = change.added.len();
        self.vspc.submit(change).await.map_err(|_| SynchronizationError::VspcInputClosed)?;
        position.vspc_cursor = destination;
        kaspa_core::debug!(
            "ProcessingSession dispatched synthetic page prefix: blocks={}, duplicates={}, vspc_changes=1, vspc_removed={}, vspc_added={}, remaining_blocks={}, destination_pending=false, elapsed_ms={}",
            accepted,
            count - accepted,
            removed,
            added,
            self.held_page.len(),
            started.elapsed().as_millis(),
        );
        Ok(())
    }

    async fn submit_block(
        &mut self,
        position: &mut SynchronizationPosition,
        block: ValidatedNodeBlock,
        record_catchup: bool,
    ) -> Result<bool, SynchronizationError> {
        position.block_cursor = block.hash;
        if self.catchup_sent.contains(&block.hash) {
            return Ok(false);
        }
        let hash = block.hash;
        self.blocks.submit(block).await.map_err(|_| SynchronizationError::BlockInputClosed)?;
        if record_catchup {
            self.catchup_sent.insert(hash);
        }
        Ok(true)
    }
}

fn page_global_maximum_precedes_end(page: &VecDeque<ValidatedNodeBlock>) -> bool {
    let Some(final_block) = page.back() else {
        return false;
    };
    let final_order = ConsensusOrder::new(final_block.blue_work, final_block.hash);
    page.iter().any(|block| ConsensusOrder::new(block.blue_work, block.hash) > final_order)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, Ordering as AtomicOrdering},
        },
    };

    use async_trait::async_trait;
    use kgi_core::timing::{Clock, Jitter};
    use kgi_model::block::{BlueWork, CompactId};
    use tokio::sync::{mpsc, oneshot};

    use super::*;

    #[derive(Clone, Debug, Eq, PartialEq)]
    enum Call {
        Sample,
        Blocks(BlockHash),
        Vspc(BlockHash),
        Block(BlockHash),
        Change(BlockHash),
    }

    struct MockRpc {
        target_time_per_block: Duration,
        max_gap: u64,
        samples: Mutex<VecDeque<Result<CatchupSinkSample, NodeError>>>,
        pages: Mutex<VecDeque<Result<Vec<ValidatedNodeBlock>, NodeError>>>,
        changes: Mutex<VecDeque<Result<VspcChange, NodeError>>>,
        calls: Arc<Mutex<Vec<Call>>>,
    }

    impl SynchronizationRpc for MockRpc {
        fn target_time_per_block(&self) -> Duration {
            self.target_time_per_block
        }

        fn catchup_max_daa_gap(&self) -> u64 {
            self.max_gap
        }

        async fn catchup_sink_sample(&self) -> Result<CatchupSinkSample, NodeError> {
            self.calls.lock().expect("call log").push(Call::Sample);
            self.samples.lock().expect("samples").pop_front().expect("scripted sample")
        }

        async fn get_blocks(&self, low_hash: BlockHash) -> Result<Vec<ValidatedNodeBlock>, NodeError> {
            self.calls.lock().expect("call log").push(Call::Blocks(low_hash));
            self.pages.lock().expect("pages").pop_front().expect("scripted page")
        }

        async fn virtual_chain_from(&self, low_hash: BlockHash) -> Result<VspcChange, NodeError> {
            self.calls.lock().expect("call log").push(Call::Vspc(low_hash));
            self.changes.lock().expect("changes").pop_front().expect("scripted VSPC response")
        }
    }

    #[derive(Clone)]
    struct RecordingBlocks(Arc<Mutex<Vec<Call>>>);

    impl BlockInput for RecordingBlocks {
        async fn submit(&self, block: ValidatedNodeBlock) -> Result<(), BlockSubmissionError> {
            self.0.lock().expect("call log").push(Call::Block(block.hash));
            Ok(())
        }
    }

    #[derive(Clone)]
    struct RecordingVspc(Arc<Mutex<Vec<Call>>>);

    type TestPump = SynchronizationPump<MockRpc, RecordingBlocks, RecordingVspc>;

    struct SleepRequest {
        duration: Duration,
        completion: oneshot::Sender<()>,
    }

    struct ManualClock {
        origin: Instant,
        elapsed_nanos: AtomicU64,
        sleeps: mpsc::UnboundedSender<SleepRequest>,
    }

    impl ManualClock {
        fn advance(&self, duration: Duration) {
            let nanos = u64::try_from(duration.as_nanos()).expect("test duration fits u64 nanoseconds");
            self.elapsed_nanos.fetch_add(nanos, AtomicOrdering::Relaxed);
        }
    }

    #[async_trait]
    impl Clock for ManualClock {
        fn now(&self) -> Instant {
            self.origin.checked_add(Duration::from_nanos(self.elapsed_nanos.load(AtomicOrdering::Relaxed))).expect("test instant fits")
        }

        async fn sleep(&self, duration: Duration) {
            let (completion, acknowledgement) = oneshot::channel();
            self.sleeps.send(SleepRequest { duration, completion }).expect("sleep observer remains installed");
            let _ = acknowledgement.await;
        }
    }

    struct IdentityJitter;

    impl Jitter for IdentityJitter {
        fn apply(&self, nominal: Duration) -> Duration {
            nominal
        }
    }

    fn manual_timing() -> (Timing, Arc<ManualClock>, mpsc::UnboundedReceiver<SleepRequest>) {
        let (sleep_tx, sleep_rx) = mpsc::unbounded_channel();
        let clock = Arc::new(ManualClock { origin: Instant::now(), elapsed_nanos: AtomicU64::new(0), sleeps: sleep_tx });
        (Timing::new(clock.clone(), Arc::new(IdentityJitter)), clock, sleep_rx)
    }

    impl VspcInput for RecordingVspc {
        async fn submit(&self, change: VspcChange) -> Result<(), VspcSubmissionError> {
            self.0.lock().expect("call log").push(Call::Change(*change.added.last().expect("destination")));
            Ok(())
        }
    }

    fn hash(byte: u8) -> BlockHash {
        BlockHash::from_bytes([byte; 32])
    }

    fn block(byte: u8, work: u64) -> ValidatedNodeBlock {
        ValidatedNodeBlock {
            hash: hash(byte),
            selected_parent: hash(byte.saturating_sub(1)),
            direct_parents: vec![hash(byte.saturating_sub(1))],
            blue_merge_set: Vec::new(),
            red_merge_set: Vec::new(),
            timestamp: u64::from(byte),
            daa_score: u64::from(byte),
            blue_score: u64::from(byte),
            blue_work: BlueWork::from_u64(work),
        }
    }

    fn change(added: &[u8], removed: &[u8]) -> VspcChange {
        VspcChange {
            removed: removed.iter().copied().map(hash).collect::<Vec<_>>().into(),
            added: added.iter().copied().map(hash).collect::<Vec<_>>().into(),
        }
    }

    fn anchor() -> MaterializedSyncAnchor {
        MaterializedSyncAnchor {
            point: VspcPoint::new(ConsensusOrder::new(BlueWork::from_u64(1), hash(1)), CompactId::new(1).expect("ID")),
            selected_parent: hash(0),
            blue_score: 1,
        }
    }

    fn pump(
        max_gap: u64,
        samples: Vec<Result<CatchupSinkSample, NodeError>>,
        pages: Vec<Result<Vec<ValidatedNodeBlock>, NodeError>>,
        changes: Vec<Result<VspcChange, NodeError>>,
    ) -> (TestPump, Arc<Mutex<Vec<Call>>>) {
        pump_with_timing(max_gap, samples, pages, changes, Timing::production())
    }

    fn pump_with_timing(
        max_gap: u64,
        samples: Vec<Result<CatchupSinkSample, NodeError>>,
        pages: Vec<Result<Vec<ValidatedNodeBlock>, NodeError>>,
        changes: Vec<Result<VspcChange, NodeError>>,
        timing: Timing,
    ) -> (TestPump, Arc<Mutex<Vec<Call>>>) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let rpc = Arc::new(MockRpc {
            target_time_per_block: Duration::from_millis(100),
            max_gap,
            samples: Mutex::new(samples.into()),
            pages: Mutex::new(pages.into()),
            changes: Mutex::new(changes.into()),
            calls: calls.clone(),
        });
        (SynchronizationPump::new(rpc, RecordingBlocks(calls.clone()), RecordingVspc(calls.clone()), timing), calls)
    }

    async fn run_until_catchup(pump: &mut TestPump) -> Result<CatchupTrigger, SynchronizationError> {
        let lower_bound = anchor().point;
        let mut position = SynchronizationPosition::new(lower_bound.hash());
        pump.run_until_catchup(&mut position, &lower_bound).await
    }

    #[tokio::test]
    async fn preserves_destination_order_and_holds_the_empty_vspc_fallback_page() {
        let (mut pump, calls) = pump(
            10,
            vec![Ok(CatchupSinkSample { hash: hash(9), daa_score: 9 })],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)]), Ok(vec![block(5, 5), block(6, 6), block(7, 7)])],
            vec![Ok(change(&[3], &[])), Ok(change(&[], &[]))],
        );

        let trigger = run_until_catchup(&mut pump).await.expect("Catchup fallback");
        assert_eq!(trigger.reason, CatchupReason::EmptyVspcPage);
        assert!(pump.catchup_sent.is_empty(), "pre-Catchup dispatch does not populate duplicate accounting");
        assert_eq!(pump.held_page().iter().map(|block| block.hash).collect::<Vec<_>>(), vec![hash(5), hash(6), hash(7)]);
        assert_eq!(
            *calls.lock().expect("call log"),
            vec![
                Call::Sample,
                Call::Vspc(hash(1)),
                Call::Blocks(hash(1)),
                Call::Block(hash(2)),
                Call::Block(hash(3)),
                Call::Change(hash(3)),
                Call::Vspc(hash(3)),
                Call::Block(hash(4)),
                Call::Blocks(hash(4)),
            ]
        );
    }

    #[tokio::test]
    async fn catchup_resume_dispatches_the_held_page_and_filters_cross_page_repeats() {
        let (mut pump, calls) = pump(
            10,
            vec![Ok(CatchupSinkSample { hash: hash(9), daa_score: 9 })],
            vec![Ok(vec![block(2, 2), block(3, 3)]), Ok(vec![block(3, 3), block(4, 4)])],
            vec![Ok(change(&[3], &[])), Ok(change(&[4], &[]))],
        );
        let lower_bound = anchor().point;
        let mut position = SynchronizationPosition::new(lower_bound.hash());

        let trigger = pump.run_until_catchup(&mut position, &lower_bound).await.expect("short-page Catchup");
        assert_eq!(trigger.reason, CatchupReason::ShortGetBlocksPage);
        assert_eq!(pump.held_page().len(), 2);

        pump.dispatch_through_pending_destination(&mut position, true).await.expect("retained page dispatch");
        pump.ensure_vspc_response(&position).await.expect("next VSPC response");
        let page = pump.rpc.get_blocks(position.block_cursor).await.expect("next GetBlocks page");
        pump.held_page = page.into();
        pump.dispatch_through_pending_destination(&mut position, true).await.expect("repeat-filtered page dispatch");
        assert_eq!(pump.catchup_sent, HashSet::from([hash(2), hash(3), hash(4)]));

        assert_eq!(
            *calls.lock().expect("call log"),
            vec![
                Call::Sample,
                Call::Vspc(hash(1)),
                Call::Blocks(hash(1)),
                Call::Block(hash(2)),
                Call::Block(hash(3)),
                Call::Change(hash(3)),
                Call::Vspc(hash(3)),
                Call::Blocks(hash(3)),
                Call::Block(hash(4)),
                Call::Change(hash(4)),
            ]
        );
    }

    #[tokio::test]
    async fn empty_vspc_pages_repoll_the_same_cursor_at_successive_deadlines_and_cancel_cleanly() {
        let terminal_error = NodeError::RpcRequestFailed { diagnostic: Arc::from("unexpected third VSPC request") };
        let (timing, clock, mut sleeps) = manual_timing();
        let (mut pump, calls) = pump_with_timing(
            10,
            vec![Ok(CatchupSinkSample { hash: hash(9), daa_score: 9 })],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)]), Ok(vec![block(5, 5), block(6, 6), block(7, 7)])],
            vec![Ok(change(&[], &[])), Ok(change(&[], &[])), Err(terminal_error)],
            timing,
        );
        let lower_bound = anchor().point;
        let mut position = SynchronizationPosition::new(lower_bound.hash());
        let trigger = pump.run_until_catchup(&mut position, &lower_bound).await.expect("empty-page Catchup");
        assert_eq!(trigger.reason, CatchupReason::EmptyVspcPage);

        let block_overlap = BlockOverlap::for_test();
        let vspc_overlap = VspcOverlap::for_test();
        let post_seal = AtomicBool::new(false);
        let cancellation = CancellationToken::new();
        let worker_cancellation = cancellation.clone();
        let worker = tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                () = worker_cancellation.cancelled() => None,
                result = pump.run_catchup(&mut position, &lower_bound, &block_overlap, &vspc_overlap, &post_seal) => Some(result),
            };
            (result, pump)
        });

        let first_sleep = sleeps.recv().await.expect("first deadline wait");
        assert_eq!(first_sleep.duration, Duration::from_millis(100));
        assert_eq!(
            *calls.lock().expect("call log"),
            vec![
                Call::Sample,
                Call::Vspc(hash(1)),
                Call::Blocks(hash(1)),
                Call::Block(hash(2)),
                Call::Block(hash(3)),
                Call::Block(hash(4)),
            ],
        );
        tokio::task::yield_now().await;
        assert_eq!(calls.lock().expect("call log").iter().filter(|call| matches!(call, Call::Vspc(_))).count(), 1);

        clock.advance(first_sleep.duration);
        first_sleep.completion.send(()).expect("release first deadline");
        let second_sleep = sleeps.recv().await.expect("second deadline wait");
        assert_eq!(second_sleep.duration, Duration::from_millis(100));
        assert_eq!(
            calls
                .lock()
                .expect("call log")
                .iter()
                .filter_map(|call| match call {
                    Call::Vspc(hash) => Some(*hash),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            vec![hash(1), hash(1)],
        );
        assert_eq!(
            calls
                .lock()
                .expect("call log")
                .iter()
                .filter_map(|call| match call {
                    Call::Blocks(hash) => Some(*hash),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            vec![hash(1), hash(4)],
        );

        cancellation.cancel();
        let (result, _pump) = worker.await.expect("synchronization worker joins");
        assert_eq!(result, None);
        tokio::task::yield_now().await;
        assert_eq!(calls.lock().expect("call log").iter().filter(|call| matches!(call, Call::Vspc(_))).count(), 2);
    }

    #[tokio::test]
    async fn idle_catchup_enters_live_at_the_deadline_without_another_rpc() {
        let (timing, clock, mut sleeps) = manual_timing();
        let (mut pump, calls) = pump_with_timing(
            10,
            vec![Ok(CatchupSinkSample { hash: hash(9), daa_score: 9 })],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)])],
            vec![Ok(change(&[], &[]))],
            timing,
        );
        let lower_bound = anchor().point;
        let mut position = SynchronizationPosition::new(lower_bound.hash());
        pump.run_until_catchup(&mut position, &lower_bound).await.expect("empty-page Catchup");

        let block_overlap = BlockOverlap::for_test();
        block_overlap.observe_for_test();
        let vspc_overlap = VspcOverlap::for_test();
        vspc_overlap.observe_for_test();
        let post_seal = AtomicBool::new(true);
        let worker =
            tokio::spawn(
                async move { pump.run_catchup(&mut position, &lower_bound, &block_overlap, &vspc_overlap, &post_seal).await },
            );

        let sleep = sleeps.recv().await.expect("deadline wait");
        assert_eq!(calls.lock().expect("call log").iter().filter(|call| matches!(call, Call::Vspc(_))).count(), 1);
        clock.advance(sleep.duration);
        sleep.completion.send(()).expect("release deadline");
        assert_eq!(worker.await.expect("synchronization worker joins"), Ok(()));
        assert_eq!(calls.lock().expect("call log").iter().filter(|call| matches!(call, Call::Vspc(_))).count(), 1);
    }

    #[tokio::test]
    async fn dispatch_that_consumes_the_interval_repolls_immediately() {
        let terminal_error = NodeError::RpcRequestFailed { diagnostic: Arc::from("boundary observed") };
        let (timing, clock, mut sleeps) = manual_timing();
        let (mut pump, calls) = pump_with_timing(
            10,
            vec![Ok(CatchupSinkSample { hash: hash(9), daa_score: 9 })],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)])],
            vec![Ok(change(&[], &[])), Err(terminal_error.clone())],
            timing,
        );
        let lower_bound = anchor().point;
        let mut position = SynchronizationPosition::new(lower_bound.hash());
        pump.run_until_catchup(&mut position, &lower_bound).await.expect("empty-page Catchup");
        clock.advance(Duration::from_millis(100));

        let result = pump
            .run_catchup(&mut position, &lower_bound, &BlockOverlap::for_test(), &VspcOverlap::for_test(), &AtomicBool::new(false))
            .await;
        assert_eq!(result, Err(SynchronizationError::Node(terminal_error)));
        assert!(matches!(sleeps.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        assert_eq!(
            calls
                .lock()
                .expect("call log")
                .iter()
                .filter_map(|call| match call {
                    Call::Vspc(hash) => Some(*hash),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            vec![hash(1), hash(1)],
        );
    }

    #[test]
    fn live_admission_requires_postseal_both_overlaps_and_a_complete_page_boundary() {
        let (mut pump, _) = pump(10, Vec::new(), Vec::new(), Vec::new());
        let block_overlap = BlockOverlap::for_test();
        let vspc_overlap = VspcOverlap::for_test();
        let post_seal = AtomicBool::new(false);

        assert!(!pump.live_ready(&block_overlap, &vspc_overlap, &post_seal));
        block_overlap.observe_for_test();
        assert!(!pump.live_ready(&block_overlap, &vspc_overlap, &post_seal));
        vspc_overlap.observe_for_test();
        assert!(!pump.live_ready(&block_overlap, &vspc_overlap, &post_seal));
        post_seal.store(true, Ordering::Release);
        assert!(pump.live_ready(&block_overlap, &vspc_overlap, &post_seal));

        pump.held_page.push_back(block(2, 2));
        assert!(!pump.live_ready(&block_overlap, &vspc_overlap, &post_seal));
        pump.held_page.clear();
        pump.pending_vspc = Some(change(&[2], &[]));
        assert!(!pump.live_ready(&block_overlap, &vspc_overlap, &post_seal));
        pump.pending_vspc = None;
        assert!(pump.live_ready(&block_overlap, &vspc_overlap, &post_seal));
    }

    #[test]
    fn live_admission_is_independent_of_overlap_arrival_order_and_repetition() {
        for block_first in [true, false] {
            let (pump, _) = pump(10, Vec::new(), Vec::new(), Vec::new());
            let block_overlap = BlockOverlap::for_test();
            let vspc_overlap = VspcOverlap::for_test();
            let post_seal = AtomicBool::new(true);

            if block_first {
                block_overlap.observe_for_test();
                vspc_overlap.observe_for_test();
            } else {
                vspc_overlap.observe_for_test();
                block_overlap.observe_for_test();
            }
            block_overlap.observe_for_test();
            vspc_overlap.observe_for_test();
            assert!(pump.live_ready(&block_overlap, &vspc_overlap, &post_seal));
        }
    }

    #[tokio::test]
    async fn rolling_marker_triggers_before_dispatching_its_complete_page() {
        let marker = CatchupSinkSample { hash: hash(3), daa_score: 30 };
        let (mut pump, calls) = pump(
            10,
            vec![Ok(marker), Ok(CatchupSinkSample { hash: hash(3), daa_score: 35 })],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)])],
            vec![Ok(change(&[3], &[]))],
        );

        let trigger = run_until_catchup(&mut pump).await.expect("rolling marker");
        assert_eq!(trigger, CatchupTrigger { reason: CatchupReason::RollingMarker, sink_sample: marker, lower_bound: anchor().point });
        assert_eq!(pump.held_page().len(), 3);
        assert!(!calls.lock().expect("call log").iter().any(|call| matches!(call, Call::Block(_) | Call::Change(_))));
    }

    #[tokio::test]
    async fn cursor_equal_marker_is_present_without_reappearing_in_vspc_or_get_blocks() {
        let marker = CatchupSinkSample { hash: hash(1), daa_score: 10 };
        let (mut pump, calls) = pump(
            5,
            vec![Ok(marker), Ok(CatchupSinkSample { hash: hash(1), daa_score: 15 })],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)])],
            vec![Ok(change(&[4], &[]))],
        );

        let trigger = run_until_catchup(&mut pump).await.expect("cursor-equal marker");
        assert_eq!(trigger, CatchupTrigger { reason: CatchupReason::RollingMarker, sink_sample: marker, lower_bound: anchor().point });
        assert_eq!(pump.held_page().len(), 3);
        assert_eq!(calls.lock().expect("call log").iter().filter(|call| **call == Call::Sample).count(), 2);
    }

    #[tokio::test]
    async fn removed_marker_is_replaced_before_it_can_authorize_catchup() {
        let replacement = CatchupSinkSample { hash: hash(4), daa_score: 40 };
        let (mut pump, _calls) = pump(
            10,
            vec![Ok(CatchupSinkSample { hash: hash(1), daa_score: 10 }), Ok(replacement), Ok(replacement)],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)])],
            vec![Ok(change(&[4], &[1]))],
        );

        let trigger = run_until_catchup(&mut pump).await.expect("replacement marker");
        assert_eq!(
            trigger,
            CatchupTrigger { reason: CatchupReason::RollingMarker, sink_sample: replacement, lower_bound: anchor().point }
        );
        assert_eq!(pump.held_page().len(), 3);
    }

    #[tokio::test]
    async fn failed_refresh_retains_the_complete_page_without_dispatch_or_replacement() {
        let marker = CatchupSinkSample { hash: hash(3), daa_score: 30 };
        let error = NodeError::RpcRequestFailed { diagnostic: Arc::from("refresh unavailable") };
        let (mut pump, calls) = pump(
            10,
            vec![Ok(marker), Err(error.clone())],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)])],
            vec![Ok(change(&[3], &[]))],
        );

        assert_eq!(run_until_catchup(&mut pump).await, Err(SynchronizationError::Node(error)));
        assert_eq!(pump.marker.expect("marker retained").sample, marker);
        assert_eq!(pump.held_page().len(), 3);
        assert!(!calls.lock().expect("call log").iter().any(|call| matches!(call, Call::Block(_) | Call::Change(_))));
    }

    #[tokio::test]
    async fn replacement_already_in_the_held_page_is_reconsidered_immediately() {
        let replacement = CatchupSinkSample { hash: hash(4), daa_score: 100 };
        let (mut pump, _calls) = pump(
            10,
            vec![Ok(CatchupSinkSample { hash: hash(3), daa_score: 30 }), Ok(replacement), Ok(replacement)],
            vec![Ok(vec![block(2, 2), block(3, 3), block(4, 4)])],
            vec![Ok(change(&[3, 4], &[]))],
        );

        let trigger = run_until_catchup(&mut pump).await.expect("replacement marker");
        assert_eq!(
            trigger,
            CatchupTrigger { reason: CatchupReason::RollingMarker, sink_sample: replacement, lower_bound: anchor().point }
        );
        assert_eq!(pump.held_page().len(), 3);
    }

    #[tokio::test]
    async fn page_fallbacks_are_independent_and_preserve_the_page() {
        let fixtures = [
            (vec![block(2, 2), block(3, 9), block(4, 4)], CatchupReason::GlobalMaximumBeforePageEnd),
            (vec![block(2, 2), block(3, 3)], CatchupReason::ShortGetBlocksPage),
        ];
        for (page, reason) in fixtures {
            let expected_len = page.len();
            let (mut pump, _calls) =
                pump(10, vec![Ok(CatchupSinkSample { hash: hash(9), daa_score: 90 })], vec![Ok(page)], vec![Ok(change(&[8], &[]))]);
            let trigger = run_until_catchup(&mut pump).await.expect("page fallback");
            assert_eq!(trigger.reason, reason);
            assert_eq!(pump.held_page().len(), expected_len);
        }
    }

    #[tokio::test]
    async fn failed_initial_sample_starts_no_scan_or_dispatch() {
        let error = NodeError::RpcRequestFailed { diagnostic: Arc::from("sample unavailable") };
        let (mut pump, calls) = pump(10, vec![Err(error.clone())], Vec::new(), Vec::new());

        assert_eq!(run_until_catchup(&mut pump).await, Err(SynchronizationError::Node(error)));
        assert_eq!(*calls.lock().expect("call log"), vec![Call::Sample]);
    }
}
