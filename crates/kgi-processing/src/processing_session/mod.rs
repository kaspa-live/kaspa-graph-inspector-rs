mod error;
mod marker;
mod preparation;
mod synchronization;

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use kgi_api_ingress::channel::GraphUpdateProducer;
use kgi_core::{channel::bounded_channel, timing::Timing};
use kgi_model::{
    block::PersistedBlock,
    lifecycle::{Component, ComponentFault, RecoveryMode},
};
use kgi_node::{
    error::NodeError,
    rpc::{NotificationChannels, NotificationFault, ValidatedRpcClient},
};
use kgi_storage::generation::ValidatedDbClient;
use tokio::sync::mpsc;

use self::{
    error::{
        block_control, invalid_lifecycle, managed_component_unavailable, marker_handoff, notification_fault, premature_catchup,
        synchronization_control, unexpected_worker_termination, vspc_control,
    },
    marker::{LifecycleMarker, MarkerCompletion},
    preparation::{PreparationDb, PreparationOutcome, PreparationRpc, StartupCancellation, node_fault, prepare},
    synchronization::{CatchupTrigger, Synchronization, SynchronizationError, SynchronizationEvent, SynchronizationRpc},
};
use crate::{
    PROCESSING_DATA_CHANNEL_CAPACITY,
    block_processor::{BlockDatabase, BlockProcessor, BlockProcessorEvent, BlockRpc},
    vspc_processor::{VspcDatabase, VspcProcessor, VspcProcessorEvent, VspcRpc},
};

/// Complete node-generation capability retained by one processing session.
pub(crate) trait SessionRpc: PreparationRpc + BlockRpc + VspcRpc + SynchronizationRpc {
    /// Activates both remote notification subscriptions with this session's fresh endpoints.
    fn activate_notifications(&self, channels: NotificationChannels) -> impl Future<Output = Result<(), NodeError>> + Send;

    /// Disables routing and both remote notification subscriptions.
    fn disable_notifications(&self) -> impl Future<Output = Result<(), NodeError>> + Send;
}

impl SessionRpc for ValidatedRpcClient {
    async fn activate_notifications(&self, channels: NotificationChannels) -> Result<(), NodeError> {
        self.activate_notifications(channels).await
    }

    async fn disable_notifications(&self) -> Result<(), NodeError> {
        self.disable_notifications().await
    }
}

/// Complete processing-database capability retained by one processing session.
pub(crate) trait SessionDb: PreparationDb + BlockDatabase + VspcDatabase {}

impl SessionDb for ValidatedDbClient {}

/// Reliable upward observation produced by an active processing session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ProcessingSessionEvent {
    /// The rebuilding BlockProcessor durably sealed its pruning-point boundary.
    PpBoundarySealed,
    /// The complete processing session entered its stable Live state.
    EnteredLive,
    /// A session-owned component produced a typed lifecycle fault.
    Fault(ComponentFault),
}

/// Terminal outcome of the exact-once asynchronous startup barrier.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ProcessingSessionStartOutcome {
    /// The complete initialized actor tree is running.
    Started,
    /// Resync evidence requires a fresh Rebuild session.
    RequireRebuild,
    /// Startup concluded with the supplied typed fault.
    Failed(ComponentFault),
    /// The session owner cancelled startup before activation completed.
    Cancelled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProcessingSessionState {
    Inert,
    Started,
    Concluded,
}

/// Non-reusable owner of one complete processing-session actor tree.
pub(crate) struct ProcessingSession<R: SessionRpc = ValidatedRpcClient, D: SessionDb = ValidatedDbClient> {
    mode: RecoveryMode,
    rpc: Arc<R>,
    db: Arc<D>,
    block: BlockProcessor<D, R>,
    block_events: mpsc::UnboundedReceiver<BlockProcessorEvent>,
    vspc: VspcProcessor<D, R>,
    vspc_events: mpsc::UnboundedReceiver<VspcProcessorEvent>,
    marker: LifecycleMarker,
    synchronization: Synchronization<R>,
    notification_channels: Option<NotificationChannels>,
    notification_faults: mpsc::UnboundedReceiver<NotificationFault>,
    startup_cancellation: StartupCancellation,
    state: ProcessingSessionState,
    post_seal: Arc<AtomicBool>,
    pending_catchup: Option<CatchupTrigger>,
    pending_live: bool,
    pending_event: Option<ProcessingSessionEvent>,
}

impl<R: SessionRpc, D: SessionDb> ProcessingSession<R, D> {
    /// Constructs the complete session graph without launching work.
    pub(crate) fn new(mode: RecoveryMode, rpc: Arc<R>, db: Arc<D>, graph_updates: GraphUpdateProducer) -> Self {
        Self::with_timing(mode, rpc, db, graph_updates, Timing::production())
    }

    fn with_timing(mode: RecoveryMode, rpc: Arc<R>, db: Arc<D>, graph_updates: GraphUpdateProducer, timing: Timing) -> Self {
        let (persisted_tx, persisted_rx) = bounded_channel::<PersistedBlock>(PROCESSING_DATA_CHANNEL_CAPACITY);
        let (block, block_events) = BlockProcessor::new(mode, rpc.clone(), db.clone(), graph_updates.clone(), persisted_tx);
        let (vspc, vspc_events) = VspcProcessor::new(mode, rpc.clone(), db.clone(), graph_updates.clone(), persisted_rx);
        let post_seal = Arc::new(AtomicBool::new(mode == RecoveryMode::Resync));
        let synchronization = Synchronization::new(
            rpc.clone(),
            block.synthetic_input(),
            vspc.synthetic_input(),
            block.overlap(),
            vspc.overlap(),
            post_seal.clone(),
            timing,
        );
        let (notification_fault_sender, notification_faults) = mpsc::unbounded_channel();
        let notification_channels =
            NotificationChannels::new(block.block_notification_sender(), vspc.notification_sender(), notification_fault_sender);
        Self {
            mode,
            rpc,
            db,
            block,
            block_events,
            vspc,
            vspc_events,
            marker: LifecycleMarker::new(graph_updates),
            synchronization,
            notification_channels: Some(notification_channels),
            notification_faults,
            startup_cancellation: StartupCancellation::new(),
            state: ProcessingSessionState::Inert,
            post_seal,
            pending_catchup: None,
            pending_live: false,
            pending_event: None,
        }
    }

    /// Returns the idempotent cancellation capability captured before startup is polled.
    pub(crate) fn startup_cancellation(&self) -> StartupCancellation {
        self.startup_cancellation.clone()
    }

    /// Prepares, initializes, and launches the complete actor tree exactly once.
    pub(crate) async fn start(&mut self) -> ProcessingSessionStartOutcome {
        if self.state != ProcessingSessionState::Inert {
            return ProcessingSessionStartOutcome::Failed(invalid_lifecycle("ProcessingSession starts exactly once"));
        }
        self.state = ProcessingSessionState::Concluded;

        let prepared = match prepare(self.mode, self.rpc.clone(), self.db.clone(), &self.startup_cancellation).await {
            PreparationOutcome::Prepared(prepared) => prepared,
            PreparationOutcome::RequireRebuild if self.mode == RecoveryMode::Resync => {
                return ProcessingSessionStartOutcome::RequireRebuild;
            }
            PreparationOutcome::RequireRebuild => {
                return ProcessingSessionStartOutcome::Failed(invalid_lifecycle("Rebuild preparation requested another Rebuild"));
            }
            PreparationOutcome::Failed(fault) => return ProcessingSessionStartOutcome::Failed(fault),
            PreparationOutcome::Cancelled => return ProcessingSessionStartOutcome::Cancelled,
        };

        assert!(Arc::ptr_eq(&prepared.rpc, &self.rpc), "preparation retains the session RPC generation");
        assert!(Arc::ptr_eq(&prepared.db, &self.db), "preparation retains the session database generation");
        let genesis_rebuild =
            self.mode == RecoveryMode::Rebuild && prepared.anchor.point.hash() == PreparationRpc::genesis_hash(prepared.rpc.as_ref());
        if let Err(error) = self.block.initialize(prepared.anchor, prepared.boundary_seal_blue_score) {
            return ProcessingSessionStartOutcome::Failed(block_control(error));
        }
        if let Err(error) = self.vspc.initialize(prepared.anchor) {
            return ProcessingSessionStartOutcome::Failed(vspc_control(error));
        }
        if let Err(error) = self.block.start() {
            return ProcessingSessionStartOutcome::Failed(block_control(error));
        }
        if let Err(error) = self.vspc.start() {
            return ProcessingSessionStartOutcome::Failed(vspc_control(error));
        }
        self.marker.start();
        self.synchronization.start(prepared.anchor);

        if genesis_rebuild {
            let event = self.block_events.try_recv();
            match event {
                Ok(BlockProcessorEvent::PpBoundarySealed) => {
                    self.post_seal.store(true, Ordering::Release);
                    self.pending_event = Some(ProcessingSessionEvent::PpBoundarySealed);
                }
                Ok(BlockProcessorEvent::Fault(fault)) => return ProcessingSessionStartOutcome::Failed(fault),
                Err(mpsc::error::TryRecvError::Empty) => {
                    return ProcessingSessionStartOutcome::Failed(invalid_lifecycle(
                        "Genesis Rebuild did not produce its startup PP-boundary milestone",
                    ));
                }
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    return ProcessingSessionStartOutcome::Failed(managed_component_unavailable(Component::BlockProcessor));
                }
            }
        }

        self.state = ProcessingSessionState::Started;
        ProcessingSessionStartOutcome::Started
    }

    /// Waits for the next reliable component fault or lifecycle milestone.
    pub(crate) async fn next_event(&mut self) -> Option<ProcessingSessionEvent> {
        if let Some(event) = self.pending_event.take() {
            return Some(event);
        }
        if self.state != ProcessingSessionState::Started {
            return None;
        }
        loop {
            if let Some(trigger) = self.pending_catchup.take()
                && let Err(fault) = self.enter_catchup(trigger).await
            {
                return Some(ProcessingSessionEvent::Fault(fault));
            }
            if self.pending_live {
                let result = self.enter_live().await;
                self.pending_live = false;
                return Some(match result {
                    Ok(()) => ProcessingSessionEvent::EnteredLive,
                    Err(fault) => ProcessingSessionEvent::Fault(fault),
                });
            }
            let marker_completion_pending = self.marker.completion_pending();
            let synchronization_event_pending = self.synchronization.event_pending();
            tokio::select! {
                completion = self.marker.completion(), if marker_completion_pending => {
                    match completion {
                        MarkerCompletion::ReceiverClosed => continue,
                        MarkerCompletion::UnexpectedTermination => {
                            return Some(ProcessingSessionEvent::Fault(unexpected_worker_termination(
                                "lifecycle-marker worker terminated unexpectedly",
                            )));
                        }
                    }
                }
                event = self.block_events.recv() => return self.handle_block_event(event),
                event = self.vspc_events.recv() => return self.handle_vspc_event(event),
                fault = self.notification_faults.recv() => {
                    return Some(ProcessingSessionEvent::Fault(match fault {
                        Some(fault) => notification_fault(fault),
                        None => node_fault(NodeError::GenerationLost),
                    }));
                }
                event = self.synchronization.next_event(), if synchronization_event_pending => {
                    match event {
                        Some(SynchronizationEvent::CatchupReady(trigger)) => {
                            if !self.post_seal.load(Ordering::Acquire) {
                                match self.block_events.try_recv() {
                                    Ok(event) => {
                                        let observation = self.handle_block_event(Some(event));
                                        if matches!(observation, Some(ProcessingSessionEvent::PpBoundarySealed)) {
                                            assert!(
                                                self.pending_catchup.replace(trigger).is_none(),
                                                "synchronization reports Catchup eligibility once",
                                            );
                                        }
                                        return observation;
                                    }
                                    Err(mpsc::error::TryRecvError::Empty) => {
                                        return Some(ProcessingSessionEvent::Fault(premature_catchup()));
                                    }
                                    Err(mpsc::error::TryRecvError::Disconnected) => {
                                        return self.handle_block_event(None);
                                    }
                                }
                            }
                            assert!(self.pending_catchup.replace(trigger).is_none(), "synchronization reports Catchup eligibility once");
                            continue;
                        }
                        Some(SynchronizationEvent::LiveReady) => {
                            assert!(!self.pending_live, "synchronization reports Live eligibility once");
                            self.pending_live = true;
                            continue;
                        }
                        Some(SynchronizationEvent::Failed(error)) => return Some(ProcessingSessionEvent::Fault(synchronization_fault(error))),
                        None => {
                            return Some(ProcessingSessionEvent::Fault(unexpected_worker_termination(
                                "synchronization task terminated unexpectedly",
                            )));
                        }
                    }
                }
            }
        }
    }

    async fn enter_catchup(&mut self, trigger: CatchupTrigger) -> Result<(), ComponentFault> {
        let result = async {
            marker_handoff(self.marker.publish_catchup())?;
            self.vspc.catchup(trigger.lower_bound).map_err(vspc_control)?;
            self.block.catchup(trigger.lower_bound.id()).map_err(block_control)?;
            let channels =
                self.notification_channels.take().expect("Catchup installs this session's notification endpoints exactly once");
            self.rpc.activate_notifications(channels).await.map_err(node_fault)?;
            self.synchronization.activate_catchup().map_err(synchronization_control)?;
            Ok(())
        }
        .await;
        match &result {
            Ok(()) => {
                kaspa_core::info!(
                    "ProcessingSession recovery_mode={:?} operation=catchup_handoff outcome=success reason={:?} lower_bound_hash={} lower_bound_id={}",
                    self.mode,
                    trigger.reason,
                    trigger.lower_bound.hash(),
                    trigger.lower_bound.id().get(),
                );
            }
            Err(fault) => log_transition_failure(self.mode, "catchup_handoff", fault),
        }
        result
    }

    async fn enter_live(&mut self) -> Result<(), ComponentFault> {
        let result = async {
            self.synchronization.finish_live().await.map_err(synchronization_control)?;
            self.vspc.live().map_err(vspc_control)?;
            self.block.live().map_err(block_control)?;
            marker_handoff(self.marker.publish_live())?;
            Ok(())
        }
        .await;
        match &result {
            Ok(()) => {
                kaspa_core::info!("ProcessingSession recovery_mode={:?} operation=live_handoff outcome=success", self.mode,);
            }
            Err(fault) => log_transition_failure(self.mode, "live_handoff", fault),
        }
        result
    }

    fn handle_block_event(&mut self, event: Option<BlockProcessorEvent>) -> Option<ProcessingSessionEvent> {
        match event {
            Some(BlockProcessorEvent::PpBoundarySealed)
                if self.mode == RecoveryMode::Rebuild && !self.post_seal.load(Ordering::Acquire) =>
            {
                self.post_seal.store(true, Ordering::Release);
                Some(ProcessingSessionEvent::PpBoundarySealed)
            }
            Some(BlockProcessorEvent::PpBoundarySealed) => Some(ProcessingSessionEvent::Fault(invalid_lifecycle(
                "ProcessingSession received a duplicate or mode-invalid PP-boundary milestone",
            ))),
            Some(BlockProcessorEvent::Fault(fault)) => Some(ProcessingSessionEvent::Fault(fault)),
            None => Some(ProcessingSessionEvent::Fault(managed_component_unavailable(Component::BlockProcessor))),
        }
    }

    fn handle_vspc_event(&mut self, event: Option<VspcProcessorEvent>) -> Option<ProcessingSessionEvent> {
        match event {
            Some(VspcProcessorEvent::Fault(fault)) => Some(ProcessingSessionEvent::Fault(fault)),
            None => Some(ProcessingSessionEvent::Fault(managed_component_unavailable(Component::VspcProcessor))),
        }
    }

    /// Consumes the session and joins every launched descendant before returning.
    pub(crate) async fn shutdown(self) {
        let Self {
            rpc,
            db,
            block,
            block_events,
            vspc,
            vspc_events,
            marker,
            synchronization,
            startup_cancellation,
            state,
            post_seal,
            pending_catchup,
            pending_live,
            pending_event,
            ..
        } = self;
        let _ = rpc.disable_notifications().await;
        synchronization.shutdown().await;
        let (_block_result, _vspc_result) = tokio::join!(block.shutdown(), vspc.shutdown());
        let _ = marker.shutdown().await;
        drop((rpc, db));
        drop((block_events, vspc_events, startup_cancellation, state, post_seal, pending_catchup, pending_live, pending_event));
    }
}

fn log_transition_failure(mode: RecoveryMode, operation: &'static str, fault: &ComponentFault) {
    kaspa_core::warn!(
        "ProcessingSession recovery_mode={mode:?} operation={operation} outcome=fault fault_source={:?} fault_disposition={:?} fault_kind={:?}",
        fault.source,
        fault.disposition,
        fault.kind,
    );
}

fn synchronization_fault(error: SynchronizationError) -> ComponentFault {
    match error {
        SynchronizationError::Node(error) => node_fault(error),
        SynchronizationError::BlockInputClosed => managed_component_unavailable(Component::BlockProcessor),
        SynchronizationError::VspcInputClosed => managed_component_unavailable(Component::VspcProcessor),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{
            Mutex, Once,
            atomic::{AtomicUsize, Ordering},
        },
        thread::ThreadId,
        time::{Duration, Instant},
    };

    use async_trait::async_trait;
    use kaspa_consensus_core::network::{NetworkId, NetworkType};
    use kgi_api_ingress::channel::graph_update_channel;
    use kgi_core::timing::{Clock, Jitter};
    use kgi_model::{
        block::{
            BlockCoordinate, BlockHash, BlockPresence, BlueWork, CompactId, ConsensusOrder, MaterializedSyncAnchor,
            ValidatedNodeBlock, ValidatedRecoveryHeader, VspcPoint,
        },
        lifecycle::{FaultDisposition, FaultKind, OwnershipFault},
        vspc::{ReadyVspcChange, VspcChange},
    };
    use kgi_node::rpc::CatchupSinkSample;
    use kgi_storage::{
        error::ProcessingDbError,
        generation::{StoredSessionSnapshot, StoredSessionState, StoredVspcSink},
        operation::{
            ApplyVspcChangeError, MaterializeBlockError, MaterializeBlockOutcome, RebuildFromPruningPointError,
            RebuildFromPruningPointOutcome, ReferencePolicy, ResolveMaterializedIdsError, VspcCommitOutcome,
        },
    };
    use tokio::sync::{Semaphore, oneshot};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::block_processor::DependencyRpc;

    #[derive(Clone)]
    struct CapturedLog {
        level: log::Level,
        message: String,
        thread: ThreadId,
    }

    struct CapturingLogger;

    static CAPTURING_LOGGER: CapturingLogger = CapturingLogger;
    static CAPTURED_LOGS: Mutex<Vec<CapturedLog>> = Mutex::new(Vec::new());
    static INSTALL_CAPTURING_LOGGER: Once = Once::new();

    impl log::Log for CapturingLogger {
        fn enabled(&self, _metadata: &log::Metadata<'_>) -> bool {
            true
        }

        fn log(&self, record: &log::Record<'_>) {
            if self.enabled(record.metadata()) {
                CAPTURED_LOGS.lock().expect("captured-log mutex").push(CapturedLog {
                    level: record.level(),
                    message: record.args().to_string(),
                    thread: std::thread::current().id(),
                });
            }
        }

        fn flush(&self) {}
    }

    fn start_log_capture() -> usize {
        INSTALL_CAPTURING_LOGGER.call_once(|| {
            log::set_logger(&CAPTURING_LOGGER).expect("processing tests install the global logger once");
            log::set_max_level(log::LevelFilter::Trace);
        });
        CAPTURED_LOGS.lock().expect("captured-log mutex").len()
    }

    fn current_test_logs_since(start: usize) -> Vec<CapturedLog> {
        let thread = std::thread::current().id();
        CAPTURED_LOGS
            .lock()
            .expect("captured-log mutex")
            .get(start..)
            .expect("capture start remains within the log")
            .iter()
            .filter(|record| record.thread == thread)
            .cloned()
            .collect()
    }

    struct SleepRequest {
        duration: Duration,
        completion: oneshot::Sender<()>,
    }

    struct ManualClock {
        now: Instant,
        sleeps: mpsc::UnboundedSender<SleepRequest>,
    }

    #[async_trait]
    impl Clock for ManualClock {
        fn now(&self) -> Instant {
            self.now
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

    fn manual_timing() -> (Timing, mpsc::UnboundedReceiver<SleepRequest>) {
        let (sleep_tx, sleep_rx) = mpsc::unbounded_channel();
        let clock = Arc::new(ManualClock { now: Instant::now(), sleeps: sleep_tx });
        (Timing::new(clock, Arc::new(IdentityJitter)), sleep_rx)
    }

    struct GetBlocksGate {
        call: usize,
        started: mpsc::UnboundedSender<()>,
        release: Arc<Semaphore>,
    }

    struct MockRpc {
        network_id: NetworkId,
        genesis_hash: BlockHash,
        recovery: Mutex<Option<Result<ValidatedRecoveryHeader, NodeError>>>,
        pruning_point: Mutex<Option<Result<ValidatedNodeBlock, NodeError>>>,
        samples: Mutex<VecDeque<Result<CatchupSinkSample, NodeError>>>,
        pages: Mutex<VecDeque<Result<Vec<ValidatedNodeBlock>, NodeError>>>,
        changes: Mutex<VecDeque<Result<VspcChange, NodeError>>>,
        notification_channels: Mutex<Option<NotificationChannels>>,
        activation_result: Mutex<Option<Result<(), NodeError>>>,
        activation_calls: AtomicUsize,
        disable_calls: AtomicUsize,
        get_blocks_calls: AtomicUsize,
        vspc_calls: AtomicUsize,
        get_blocks_gate: Mutex<Option<GetBlocksGate>>,
    }

    impl MockRpc {
        fn new(genesis_hash: BlockHash, recovery: ValidatedRecoveryHeader, pruning_point: ValidatedNodeBlock) -> Arc<Self> {
            Arc::new(Self {
                network_id: NetworkId::new(NetworkType::Mainnet),
                genesis_hash,
                recovery: Mutex::new(Some(Ok(recovery))),
                pruning_point: Mutex::new(Some(Ok(pruning_point))),
                samples: Mutex::new(VecDeque::new()),
                pages: Mutex::new(VecDeque::new()),
                changes: Mutex::new(VecDeque::new()),
                notification_channels: Mutex::new(None),
                activation_result: Mutex::new(None),
                activation_calls: AtomicUsize::new(0),
                disable_calls: AtomicUsize::new(0),
                get_blocks_calls: AtomicUsize::new(0),
                vspc_calls: AtomicUsize::new(0),
                get_blocks_gate: Mutex::new(None),
            })
        }

        fn script_synchronization(
            &self,
            samples: impl IntoIterator<Item = Result<CatchupSinkSample, NodeError>>,
            pages: impl IntoIterator<Item = Result<Vec<ValidatedNodeBlock>, NodeError>>,
            changes: impl IntoIterator<Item = Result<VspcChange, NodeError>>,
        ) {
            self.samples.lock().expect("samples mutex").extend(samples);
            self.pages.lock().expect("pages mutex").extend(pages);
            self.changes.lock().expect("changes mutex").extend(changes);
        }

        fn set_activation_result(&self, result: Result<(), NodeError>) {
            assert!(self.activation_result.lock().expect("activation-result mutex").replace(result).is_none());
        }

        fn gate_get_blocks_call(&self, call: usize) -> (mpsc::UnboundedReceiver<()>, Arc<Semaphore>) {
            let (started, observed) = mpsc::unbounded_channel();
            let release = Arc::new(Semaphore::new(0));
            assert!(
                self.get_blocks_gate
                    .lock()
                    .expect("GetBlocks gate mutex")
                    .replace(GetBlocksGate { call, started, release: release.clone() })
                    .is_none()
            );
            (observed, release)
        }
    }

    impl PreparationRpc for MockRpc {
        fn genesis_hash(&self) -> BlockHash {
            self.genesis_hash
        }

        fn anticone_finalization_depth(&self) -> u64 {
            10
        }

        async fn recovery_header(&self, _hash: BlockHash) -> Result<ValidatedRecoveryHeader, NodeError> {
            self.recovery.lock().expect("recovery mutex").take().expect("one recovery result")
        }

        async fn current_pruning_point_block(&self) -> Result<ValidatedNodeBlock, NodeError> {
            self.pruning_point.lock().expect("pruning-point mutex").take().expect("one pruning-point result")
        }
    }

    impl DependencyRpc for MockRpc {
        async fn full_block(&self, hash: BlockHash) -> Result<ValidatedNodeBlock, NodeError> {
            Err(NodeError::BlockNotFound { hash })
        }
    }

    impl BlockRpc for MockRpc {
        fn network_id(&self) -> NetworkId {
            self.network_id
        }

        fn genesis_hash(&self) -> BlockHash {
            self.genesis_hash
        }
    }

    impl VspcRpc for MockRpc {
        async fn full_block(&self, hash: BlockHash) -> Result<ValidatedNodeBlock, NodeError> {
            Err(NodeError::BlockNotFound { hash })
        }
    }

    impl SynchronizationRpc for MockRpc {
        fn target_time_per_block(&self) -> Duration {
            Duration::from_millis(100)
        }

        fn catchup_max_daa_gap(&self) -> u64 {
            10
        }

        async fn catchup_sink_sample(&self) -> Result<kgi_node::rpc::CatchupSinkSample, NodeError> {
            let result = self.samples.lock().expect("samples mutex").pop_front();
            match result {
                Some(result) => result,
                None => std::future::pending().await,
            }
        }

        async fn get_blocks(&self, _low_hash: BlockHash) -> Result<Vec<ValidatedNodeBlock>, NodeError> {
            let call = self.get_blocks_calls.fetch_add(1, Ordering::Relaxed) + 1;
            let gate = {
                let mut configured = self.get_blocks_gate.lock().expect("GetBlocks gate mutex");
                if configured.as_ref().is_some_and(|gate| gate.call == call) { configured.take() } else { None }
            };
            if let Some(gate) = gate {
                let _ = gate.started.send(());
                gate.release.acquire().await.expect("GetBlocks release gate remains open").forget();
            }
            let result = self.pages.lock().expect("pages mutex").pop_front();
            match result {
                Some(result) => result,
                None => std::future::pending().await,
            }
        }

        async fn virtual_chain_from(&self, _low_hash: BlockHash) -> Result<kgi_model::vspc::VspcChange, NodeError> {
            self.vspc_calls.fetch_add(1, Ordering::Relaxed);
            let result = self.changes.lock().expect("changes mutex").pop_front();
            match result {
                Some(result) => result,
                None => std::future::pending().await,
            }
        }
    }

    impl SessionRpc for MockRpc {
        async fn activate_notifications(&self, channels: NotificationChannels) -> Result<(), NodeError> {
            self.activation_calls.fetch_add(1, Ordering::Relaxed);
            if let Some(result) = self.activation_result.lock().expect("activation-result mutex").take() {
                result?;
            }
            assert!(self.notification_channels.lock().expect("notification channels mutex").replace(channels).is_none());
            Ok(())
        }

        async fn disable_notifications(&self) -> Result<(), NodeError> {
            self.disable_calls.fetch_add(1, Ordering::Relaxed);
            self.notification_channels.lock().expect("notification channels mutex").take();
            Ok(())
        }
    }

    struct MockDb {
        network_id: NetworkId,
        genesis_hash: BlockHash,
        state: Mutex<Option<Result<StoredSessionState, ProcessingDbError>>>,
        rebuild: Mutex<Option<Result<RebuildFromPruningPointOutcome, RebuildFromPruningPointError>>>,
    }

    impl MockDb {
        fn new(
            genesis_hash: BlockHash,
            state: Result<StoredSessionState, ProcessingDbError>,
            rebuild: Result<MaterializedSyncAnchor, RebuildFromPruningPointError>,
        ) -> Arc<Self> {
            Arc::new(Self {
                network_id: NetworkId::new(NetworkType::Mainnet),
                genesis_hash,
                state: Mutex::new(Some(state)),
                rebuild: Mutex::new(Some(rebuild.map(RebuildFromPruningPointOutcome::Rebuilt))),
            })
        }
    }

    impl PreparationDb for MockDb {
        async fn load_session_state(&self) -> Result<StoredSessionState, ProcessingDbError> {
            self.state.lock().expect("state mutex").take().expect("one state result")
        }

        async fn rebuild_from_pruning_point(
            &self,
            _pruning_point: ValidatedNodeBlock,
            _cancellation: CancellationToken,
        ) -> Result<RebuildFromPruningPointOutcome, RebuildFromPruningPointError> {
            self.rebuild.lock().expect("rebuild mutex").take().expect("one rebuild result")
        }
    }

    impl BlockDatabase for MockDb {
        fn network_id(&self) -> NetworkId {
            self.network_id
        }

        fn genesis_hash(&self) -> BlockHash {
            self.genesis_hash
        }

        async fn block_presence(&self, _hash: BlockHash) -> Result<BlockPresence, ProcessingDbError> {
            Ok(BlockPresence::Materialized {
                id: CompactId::new(20).expect("positive ID"),
                coordinate: BlockCoordinate::new(1, 0).expect("valid coordinate"),
            })
        }

        async fn materialize_block(
            &self,
            _block: ValidatedNodeBlock,
            _policy: ReferencePolicy,
        ) -> Result<MaterializeBlockOutcome, MaterializeBlockError> {
            panic!("an inert session performs no materialization")
        }
    }

    impl VspcDatabase for MockDb {
        async fn resolve_materialized_ids(&self, hashes: &[BlockHash]) -> Result<Box<[CompactId]>, ResolveMaterializedIdsError> {
            Ok(hashes
                .iter()
                .map(|member| {
                    let value = if *member == self.genesis_hash {
                        1
                    } else if *member == hash(4) {
                        9
                    } else {
                        20
                    };
                    CompactId::new(value).expect("mock IDs are positive")
                })
                .collect::<Vec<_>>()
                .into_boxed_slice())
        }

        async fn apply_vspc_change(&self, change: ReadyVspcChange) -> Result<VspcCommitOutcome, ApplyVspcChangeError> {
            Ok(VspcCommitOutcome { destination: change.destination, level_snapshots: Arc::from([]) })
        }
    }

    impl SessionDb for MockDb {}

    fn hash(byte: u8) -> BlockHash {
        BlockHash::from_bytes([byte; 32])
    }

    fn synchronization_block(byte: u8) -> ValidatedNodeBlock {
        ValidatedNodeBlock {
            hash: hash(byte),
            selected_parent: hash(byte.saturating_sub(1)),
            direct_parents: vec![hash(byte.saturating_sub(1))],
            blue_merge_set: Vec::new(),
            red_merge_set: Vec::new(),
            timestamp: u64::from(byte),
            daa_score: u64::from(byte),
            blue_score: u64::from(byte),
            blue_work: BlueWork::from_u64(70 + u64::from(byte)),
        }
    }

    fn script_catchup_trigger(rpc: &MockRpc, anchor_hash: BlockHash) {
        let sample = CatchupSinkSample { hash: anchor_hash, daa_score: 50 };
        rpc.script_synchronization(
            [Ok(sample), Ok(sample)],
            [Ok(vec![synchronization_block(5)])],
            [Ok(VspcChange { removed: Arc::from([]), added: Arc::from([hash(6)]) })],
        );
    }

    fn script_live_transition(rpc: &MockRpc, anchor_hash: BlockHash) {
        let sample = CatchupSinkSample { hash: anchor_hash, daa_score: 50 };
        rpc.script_synchronization(
            [Ok(sample), Ok(sample)],
            [Ok(vec![synchronization_block(5)]), Ok(Vec::new())],
            [
                Ok(VspcChange { removed: Arc::from([]), added: Arc::from([hash(5)]) }),
                Ok(VspcChange { removed: Arc::from([]), added: Arc::from([]) }),
            ],
        );
    }

    fn non_genesis_fixture() -> (Arc<MockRpc>, Arc<MockDb>) {
        let genesis = hash(1);
        let sink = hash(4);
        let anchor = MaterializedSyncAnchor {
            point: VspcPoint::new(ConsensusOrder::new(BlueWork::from_u64(70), sink), CompactId::new(9).expect("positive ID")),
            selected_parent: hash(5),
            blue_score: 60,
        };
        let recovery = ValidatedRecoveryHeader { hash: sink, daa_score: 50, blue_work: BlueWork::from_u64(70), blue_score: 60 };
        let pruning_point = ValidatedNodeBlock {
            hash: hash(2),
            selected_parent: hash(3),
            direct_parents: vec![hash(3)],
            blue_merge_set: Vec::new(),
            red_merge_set: Vec::new(),
            timestamp: 40,
            daa_score: 50,
            blue_score: 60,
            blue_work: BlueWork::from_u64(70),
        };
        let state = StoredSessionState::Initialized(StoredSessionSnapshot {
            db_pp_hash: hash(2),
            db_pp_blue_score: 40,
            committed_vspc_sink: StoredVspcSink {
                hash: sink,
                id: CompactId::new(9).expect("positive ID"),
                selected_parent: hash(5),
                daa_score: 50,
            },
        });
        (MockRpc::new(genesis, recovery, pruning_point), MockDb::new(genesis, Ok(state), Ok(anchor)))
    }

    fn genesis_fixture() -> (Arc<MockRpc>, Arc<MockDb>) {
        let genesis = hash(1);
        let anchor = MaterializedSyncAnchor {
            point: VspcPoint::new(ConsensusOrder::new(BlueWork::from_u64(0), genesis), CompactId::new(1).expect("positive ID")),
            selected_parent: genesis,
            blue_score: 0,
        };
        let recovery = ValidatedRecoveryHeader { hash: genesis, daa_score: 0, blue_work: BlueWork::from_u64(0), blue_score: 0 };
        let pruning_point = ValidatedNodeBlock {
            hash: genesis,
            selected_parent: genesis,
            direct_parents: Vec::new(),
            blue_merge_set: Vec::new(),
            red_merge_set: Vec::new(),
            timestamp: 0,
            daa_score: 0,
            blue_score: 0,
            blue_work: BlueWork::from_u64(0),
        };
        (MockRpc::new(genesis, recovery, pruning_point), MockDb::new(genesis, Ok(StoredSessionState::Empty), Ok(anchor)))
    }

    #[tokio::test]
    async fn resync_starts_the_complete_tree_without_publishing_a_marker() {
        let (rpc, db) = non_genesis_fixture();
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc.clone(), db.clone(), producer);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        assert_eq!(graph_updates.try_recv_update(), Err(mpsc::error::TryRecvError::Empty));
        assert_eq!(
            session.start().await,
            ProcessingSessionStartOutcome::Failed(invalid_lifecycle("ProcessingSession starts exactly once"))
        );

        session.shutdown().await;
        assert_eq!(rpc.disable_calls.load(Ordering::Relaxed), 1);
        assert_eq!(Arc::strong_count(&rpc), 1);
        assert_eq!(Arc::strong_count(&db), 1);
        assert_eq!(graph_updates.recv_update().await, None);
    }

    #[tokio::test]
    async fn catchup_handoff_publishes_marker_activates_notifications_and_resumes_the_held_page() {
        let capture_start = start_log_capture();
        let (rpc, db) = non_genesis_fixture();
        script_catchup_trigger(&rpc, hash(4));
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc.clone(), db, producer);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), session.next_event()).await.is_err(),
            "successful Catchup remains an internal session transition"
        );
        assert_eq!(rpc.activation_calls.load(Ordering::Relaxed), 1);
        assert_eq!(graph_updates.recv_update().await, Some(kgi_model::graph_update::GraphUpdate::Catchup));
        let records = current_test_logs_since(capture_start);
        let transitions: Vec<_> =
            records.iter().filter(|record| record.message.contains("operation=catchup_handoff outcome=success")).collect();
        assert_eq!(transitions.len(), 1, "successful Catchup emits one operational transition record");
        let transition = transitions[0];
        assert_eq!(transition.level, log::Level::Info);
        assert!(transition.message.starts_with("ProcessingSession "));
        assert!(transition.message.contains("recovery_mode=Resync"));
        assert!(transition.message.len() <= 512, "transition records remain bounded");

        session.shutdown().await;
    }

    #[tokio::test]
    async fn idle_catchup_deadline_keeps_notification_processors_active_without_repolling() {
        let (rpc, db) = non_genesis_fixture();
        rpc.script_synchronization(
            [Ok(CatchupSinkSample { hash: hash(9), daa_score: 90 })],
            [Ok(vec![synchronization_block(5), synchronization_block(6), synchronization_block(7)])],
            [Ok(VspcChange { removed: Arc::from([]), added: Arc::from([]) })],
        );
        let (timing, mut sleeps) = manual_timing();
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::with_timing(RecoveryMode::Resync, rpc.clone(), db, producer, timing);
        let block_notifications = session.block.block_notification_sender();
        let vspc_notifications = session.vspc.notification_sender();
        let block_overlap = session.block.overlap();
        let vspc_overlap = session.vspc.overlap();

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        let mut event = Box::pin(session.next_event());
        let sleep = tokio::select! {
            request = sleeps.recv() => request.expect("idle Catchup installs its deadline"),
            observation = &mut event => panic!("idle Catchup remains active instead of reporting {observation:?}"),
        };
        let SleepRequest { duration: sleep_duration, completion: sleep_completion } = sleep;

        assert_eq!(sleep_duration, Duration::from_millis(100));
        assert_eq!(rpc.activation_calls.load(Ordering::Relaxed), 1);
        assert!(rpc.notification_channels.lock().expect("notification channels mutex").is_some());
        assert_eq!(rpc.get_blocks_calls.load(Ordering::Relaxed), 1);
        assert_eq!(rpc.vspc_calls.load(Ordering::Relaxed), 1);
        assert_eq!(graph_updates.recv_update().await, Some(kgi_model::graph_update::GraphUpdate::Catchup));

        block_notifications.send(synchronization_block(6)).await.expect("block notification remains admitted during idle Catchup");
        vspc_notifications
            .send(VspcChange { removed: Arc::from([]), added: Arc::from([hash(5)]) })
            .await
            .expect("VSPC notification remains admitted during idle Catchup");
        let progress = tokio::time::timeout(Duration::from_secs(1), async {
            while !block_overlap.observed() || !vspc_overlap.observed() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            progress.is_ok(),
            "both processors continue through the held synchronization deadline: block_overlap={}, vspc_overlap={}",
            block_overlap.observed(),
            vspc_overlap.observed(),
        );

        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut event).await.is_err(),
            "processor activity does not complete the idle synchronization wait"
        );
        assert_eq!(rpc.get_blocks_calls.load(Ordering::Relaxed), 1);
        assert_eq!(rpc.vspc_calls.load(Ordering::Relaxed), 1);

        drop(event);
        session.shutdown().await;
        drop(sleep_completion);
    }

    #[tokio::test]
    async fn delayed_marker_execution_does_not_block_live_convergence_or_milestone() {
        let capture_start = start_log_capture();
        let (rpc, db) = non_genesis_fixture();
        script_live_transition(&rpc, hash(4));
        let (mut second_page_started, release_second_page) = rpc.gate_get_blocks_call(2);
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc, db, producer);
        let release_marker = session.marker.gate_worker_execution();
        let block_notifications = session.block.block_notification_sender();
        let vspc_notifications = session.vspc.notification_sender();
        let block_overlap = session.block.overlap();
        let vspc_overlap = session.vspc.overlap();

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        let event = tokio::spawn(async move {
            let event = session.next_event().await;
            (session, event)
        });
        second_page_started.recv().await.expect("synchronization reaches the next complete-page boundary");

        block_notifications.send(synchronization_block(5)).await.expect("overlapping block notification");
        vspc_notifications
            .send(VspcChange { removed: Arc::from([]), added: Arc::from([hash(5)]) })
            .await
            .expect("overlapping VSPC notification");
        let overlaps = tokio::time::timeout(Duration::from_secs(1), async {
            while !block_overlap.observed() || !vspc_overlap.observed() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            overlaps.is_ok(),
            "both processors establish Catchup overlap: block={}, vspc={}, session_event_finished={}",
            block_overlap.observed(),
            vspc_overlap.observed(),
            event.is_finished(),
        );
        release_second_page.add_permits(1);

        let (session, observed) = event.await.expect("session event task");
        assert_eq!(observed, Some(ProcessingSessionEvent::EnteredLive));
        assert_eq!(graph_updates.try_recv_update(), Err(mpsc::error::TryRecvError::Empty));
        let records = current_test_logs_since(capture_start);
        let transitions: Vec<_> =
            records.iter().filter(|record| record.message.contains("operation=live_handoff outcome=success")).collect();
        assert_eq!(transitions.len(), 1, "successful Live handoff emits one operational transition record");
        assert_eq!(transitions[0].level, log::Level::Info);
        assert!(transitions[0].message.starts_with("ProcessingSession "));
        assert!(transitions[0].message.contains("recovery_mode=Resync"));
        assert!(transitions[0].message.len() <= 512, "transition records remain bounded");

        release_marker.send(()).expect("release delayed marker execution");
        assert_eq!(graph_updates.recv_update().await, Some(kgi_model::graph_update::GraphUpdate::Catchup));
        assert_eq!(graph_updates.recv_update().await, Some(kgi_model::graph_update::GraphUpdate::Live));

        session.shutdown().await;
    }

    #[tokio::test]
    async fn activation_failure_reports_the_typed_fault_without_resuming_synthetic_dispatch() {
        let capture_start = start_log_capture();
        let (rpc, db) = non_genesis_fixture();
        script_catchup_trigger(&rpc, hash(4));
        let diagnostic = "subscription start failed: postgres://operator:secret@database token=top-secret";
        rpc.set_activation_result(Err(NodeError::SubscriptionControlFailed { diagnostic: Arc::from(diagnostic) }));
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc.clone(), db, producer);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        let Some(ProcessingSessionEvent::Fault(fault)) = session.next_event().await else {
            panic!("activation failure must reach the session fault path");
        };
        assert_eq!(fault.source, Component::NodeService);
        assert_eq!(fault.disposition, FaultDisposition::Retry);
        assert_eq!(fault.kind, FaultKind::SubscriptionControlFailed);
        assert_eq!(
            fault.diagnostic.as_ref(),
            format!("notification subscription control failed: {diagnostic}"),
            "logging does not change the typed fault"
        );
        assert_eq!(rpc.activation_calls.load(Ordering::Relaxed), 1);
        assert_eq!(graph_updates.recv_update().await, Some(kgi_model::graph_update::GraphUpdate::Catchup));
        let records = current_test_logs_since(capture_start);
        assert!(
            records.iter().all(|record| {
                !record.message.contains("operator") && !record.message.contains("secret") && !record.message.contains("token")
            }),
            "operational records omit unrestricted failure diagnostics"
        );
        let transitions: Vec<_> =
            records.iter().filter(|record| record.message.contains("operation=catchup_handoff outcome=fault")).collect();
        assert_eq!(transitions.len(), 1, "failed Catchup emits one operational transition record");
        let transition = transitions[0];
        assert_eq!(transition.level, log::Level::Warn);
        assert!(transition.message.starts_with("ProcessingSession "));
        assert!(transition.message.contains("recovery_mode=Resync"));
        assert!(transition.message.contains("fault_source=NodeService"));
        assert!(transition.message.contains("fault_disposition=Retry"));
        assert!(transition.message.contains("fault_kind=SubscriptionControlFailed"));
        assert!(transition.message.len() <= 512, "transition records remain bounded");

        session.shutdown().await;
    }

    #[tokio::test]
    async fn graph_receiver_closure_does_not_prevent_catchup_activation() {
        let (rpc, db) = non_genesis_fixture();
        script_catchup_trigger(&rpc, hash(4));
        let (producer, graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc.clone(), db, producer);
        drop(graph_updates);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), session.next_event()).await.is_err(),
            "graph receiver closure does not create a processing fault"
        );
        assert_eq!(rpc.activation_calls.load(Ordering::Relaxed), 1);

        session.shutdown().await;
    }

    async fn assert_queued_boundary_seal_precedes_catchup(catchup_arrives_first: bool) {
        let (rpc, db) = non_genesis_fixture();
        script_catchup_trigger(&rpc, hash(4));
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Rebuild, rpc.clone(), db, producer);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        let (seal_sender, seal_events) = mpsc::unbounded_channel();
        session.block_events = seal_events;

        if !catchup_arrives_first {
            seal_sender.send(BlockProcessorEvent::PpBoundarySealed).expect("queued PP-boundary milestone");
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while !session.synchronization.has_queued_event() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("synchronization queues Catchup eligibility");
        if catchup_arrives_first {
            seal_sender.send(BlockProcessorEvent::PpBoundarySealed).expect("queued PP-boundary milestone");
        }

        assert_eq!(session.next_event().await, Some(ProcessingSessionEvent::PpBoundarySealed));
        assert_eq!(graph_updates.try_recv_update(), Err(mpsc::error::TryRecvError::Empty));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), session.next_event()).await.is_err(),
            "Catchup activation remains an internal session transition"
        );
        assert_eq!(rpc.activation_calls.load(Ordering::Relaxed), 1);
        assert_eq!(graph_updates.recv_update().await, Some(kgi_model::graph_update::GraphUpdate::Catchup));

        session.shutdown().await;
    }

    #[tokio::test]
    async fn queued_boundary_seal_precedes_later_catchup_eligibility() {
        assert_queued_boundary_seal_precedes_catchup(false).await;
    }

    #[tokio::test]
    async fn queued_boundary_seal_precedes_earlier_catchup_eligibility() {
        assert_queued_boundary_seal_precedes_catchup(true).await;
    }

    #[tokio::test]
    async fn catchup_eligibility_before_rebuild_postseal_fails_reconciliation() {
        let (rpc, db) = non_genesis_fixture();
        script_catchup_trigger(&rpc, hash(4));
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Rebuild, rpc.clone(), db, producer);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        let Some(ProcessingSessionEvent::Fault(fault)) = session.next_event().await else {
            panic!("premature Catchup must fail the current reconciliation");
        };
        assert_eq!(fault.source, Component::ProcessingSession);
        assert_eq!(fault.disposition, FaultDisposition::Require(RecoveryMode::Resync));
        assert_eq!(fault.kind, FaultKind::ReconciliationFailed);
        assert_eq!(rpc.activation_calls.load(Ordering::Relaxed), 0);
        assert_eq!(graph_updates.try_recv_update(), Err(mpsc::error::TryRecvError::Empty));

        session.shutdown().await;
    }

    #[tokio::test]
    async fn genesis_rebuild_forwards_the_startup_boundary_milestone() {
        let (rpc, db) = genesis_fixture();
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Rebuild, rpc, db, producer);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        assert_eq!(session.next_event().await, Some(ProcessingSessionEvent::PpBoundarySealed));
        assert_eq!(graph_updates.try_recv_update(), Err(mpsc::error::TryRecvError::Empty));

        session.shutdown().await;
        assert_eq!(graph_updates.recv_update().await, None);
    }

    #[tokio::test]
    async fn unexpected_marker_termination_reports_one_reliable_fault() {
        let (rpc, db) = non_genesis_fixture();
        let (producer, _graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc, db, producer);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        session.marker.panic_worker();

        let Some(ProcessingSessionEvent::Fault(fault)) = session.next_event().await else {
            panic!("marker termination must reach the session fault path");
        };
        assert_eq!(fault.source, Component::ProcessingSession);
        assert_eq!(fault.disposition, FaultDisposition::Fatal);
        assert_eq!(fault.kind, FaultKind::Ownership(OwnershipFault::UnexpectedWorkerTermination));
        assert!(!session.marker.completion_pending(), "marker completion is observed exactly once");

        assert!(
            tokio::time::timeout(Duration::from_millis(20), session.next_event()).await.is_err(),
            "the observed marker termination must not be reported twice"
        );
        session.shutdown().await;
    }

    #[tokio::test]
    async fn graph_receiver_closure_is_not_a_processing_fault() {
        let (rpc, db) = non_genesis_fixture();
        let (producer, graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc, db, producer);

        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Started);
        drop(graph_updates);
        session.marker.publish_catchup().expect("marker handoff precedes receiver-closure observation");

        assert!(
            tokio::time::timeout(Duration::from_millis(20), session.next_event()).await.is_err(),
            "receiver closure is consumed without producing a session event"
        );
        assert!(!session.marker.completion_pending(), "receiver closure is observed exactly once");
        session.shutdown().await;
    }

    #[tokio::test]
    async fn all_nonstarted_outcomes_leave_an_inert_or_joinable_tree() {
        let (rpc, _) = non_genesis_fixture();
        let db = MockDb::new(
            rpc.genesis_hash,
            Ok(StoredSessionState::Empty),
            Err(RebuildFromPruningPointError::Database(ProcessingDbError::GenerationLost)),
        );
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc, db, producer);
        assert_eq!(session.start().await, ProcessingSessionStartOutcome::RequireRebuild);
        session.shutdown().await;
        assert_eq!(graph_updates.recv_update().await, None);

        let (rpc, db) = non_genesis_fixture();
        let (producer, _graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc, db, producer);
        session.startup_cancellation().cancel();
        assert_eq!(session.start().await, ProcessingSessionStartOutcome::Cancelled);
        session.shutdown().await;

        let (rpc, mut db) = non_genesis_fixture();
        Arc::get_mut(&mut db).expect("fixture DB is uniquely owned").network_id = NetworkId::with_suffix(NetworkType::Testnet, 10);
        let (producer, _graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Resync, rpc, db, producer);
        let ProcessingSessionStartOutcome::Failed(fault) = session.start().await else {
            panic!("mismatched generations must fail startup");
        };
        assert_eq!(fault.disposition, FaultDisposition::Fatal);
        assert_eq!(fault.kind, FaultKind::Ownership(OwnershipFault::InvalidLifecycleControl));
        session.shutdown().await;
    }

    #[tokio::test]
    async fn partial_launch_failure_is_joined_by_consuming_shutdown() {
        let (rpc, db) = genesis_fixture();
        let (producer, mut graph_updates) = graph_update_channel();
        let mut session = ProcessingSession::new(RecoveryMode::Rebuild, rpc.clone(), db.clone(), producer);
        session.block_events.close();

        let ProcessingSessionStartOutcome::Failed(fault) = session.start().await else {
            panic!("closed milestone path must fail startup");
        };
        assert_eq!(fault.kind, FaultKind::Ownership(OwnershipFault::InternalControlPathLost));
        session.shutdown().await;

        assert_eq!(Arc::strong_count(&rpc), 1);
        assert_eq!(Arc::strong_count(&db), 1);
        assert_eq!(graph_updates.recv_update().await, None);
    }
}
