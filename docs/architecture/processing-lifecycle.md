# Processing lifecycle and recovery

## Scope and ownership

This document owns Supervisor recovery intent, cross-worker commands and
faults, ProcessingSession construction, preparation, pumping, recovery phase
transitions, Catchup admission, overlap-based Live entry, and teardown order.

It coordinates component behavior without redefining it. Node connection,
subscription, and normalization rules belong to
[node-service.md](node-service.md); persistence and transaction mechanics to
[storage.md](storage.md); processor-local admission and overlap rules to
[block-processing.md](block-processing.md) and
[vspc-processing.md](vspc-processing.md); API publication effects to
[api-publication.md](api-publication.md); and ApiService control effects to
[api-service.md](api-service.md). Shared value types belong to
[domain-model.md](domain-model.md).

## Processing session and resource acquisition — settled

```rust
struct SupervisorResourceState {
    rpc: Option<Arc<ValidatedRpcClient>>,
    db: Option<Arc<ValidatedDbClient>>,
}
```

Supervisor installs the reliable ordered `NodeServiceEvent` and
`StorageServiceEvent` paths before either service can publish an initial
generation or rejection. It initializes both fields to `None`.
`RpcPublished(client)` sets `rpc` to that exact client. `RpcRetired(client)`
clears it only when it still holds that exact `Arc`; a late retirement cannot
clear a newer generation. `NodeServiceEvent::Rejected(reason)` enters
Supervisor's Fatal lifecycle.
`ProcessingDbPublished(client)` sets it to that exact client.
`ProcessingDbRetired(client)` clears it only when it still holds that exact
`Arc`; a late retirement cannot clear a newer generation.
`StorageServiceEvent::Rejected(reason)` enters Supervisor's Fatal lifecycle.
The API variants follow the forwarding contract below.

Service events are the sole authority for Supervisor's RPC and processing DB
bindings. Supervisor never requests publication or reconnection. Each service
autonomously replaces its retired generation; Supervisor retains published
replacements for the next processing run and never injects them into an
existing `ProcessingSession`. Unexpected closure of either reliable event path
while Supervisor is Running reports
`Ownership(ManagedComponentUnavailable)` and enters the Fatal lifecycle.

Supervisor also installs the reliable `ApiServiceEvent` path before
ApiService starts either permanent worker. `ApiServiceEvent::Failed(error)`
maps to `Ownership(UnexpectedWorkerTermination)` and enters the Fatal
lifecycle. The ApiService owner defines exact-once emission and its absence
during expected shutdown. Closure of that event path while Supervisor is
Running reports `Ownership(ManagedComponentUnavailable)` and enters the Fatal
lifecycle.
Request-local cache, HTTP, and SSE failures never enter this path.

Supervisor observes the Axum server task directly. Unexpected return or panic
while Supervisor is Running reports
`Ownership(UnexpectedWorkerTermination)` and enters the Fatal lifecycle;
completion after Supervisor has initiated terminal shutdown is expected.

When recovery is desired and the private processing-session slot is `Empty`,
Supervisor may retain either resource while the other is absent. It starts no
run until both exact generations are present.
StorageService can open, lock, and inspect an Uninitialized database while the
RPC generation is absent. Once an RPC generation is published,
Supervisor supplies its `(network_id, genesis_hash)` through the idempotent
`initialize_if_uninitialized` operation when initialization is authorized.
StorageService alone performs any required `Uninitialized -> Empty` transition
and later publishes the resulting DB generations through its event stream.
Before starting, recheck that the captured recovery obligation is still the
latest `desired_recovery`, the session slot is still `Empty`, and
`SupervisorResourceState` still holds both exact `Arc` values selected for the
run.

Supervisor passes the exact `Arc<ValidatedRpcClient>`,
`Arc<ValidatedDbClient>`, and session `GraphUpdateProducer` as direct
arguments to `ProcessingSession::new`. The new session passes those fixed
capabilities to its consumers, including DependencyResolver for the RPC
client and both processors for graph updates. This guarantees one resource
and update generation per run; no passive resource-container struct exists.
Before calling `new`, require the validated node's `(network_id,
genesis_hash)` to equal the immutable binding exposed by that DB generation.
A mismatch is terminal pairing rejection: never rebind the database or infer
that Rebuild can repair it.

The synchronous `new` call and the no-yield interval through the first poll of
`start` do not pin either generation. The exact validated clients remain
revocable under the [NodeService generation lifecycle](node-service.md#nodeservice--settled)
and [Storage processing-operation boundary](storage.md#validated-processing-operation-errors--settled).
Every startup operation therefore uses those capabilities' ordinary admission
checks. An operation-level generation loss observed before the startup barrier
completes returns `Failed` carrying
`FaultKind::ServiceGenerationLost(service)`. If Supervisor instead observes
retirement of either exact generation while `start` is pending, it retains the
applicable recovery obligation, signals startup cancellation, and awaits the
startup outcome. A concurrent operation fault and retirement event coalesce by
exact generation under the rule below.

There is no cross-service atomic validity snapshot and none is required. The
race is ordered by Supervisor's observations: if exact-generation loss or
retirement is observed before `Started`, the attempt cannot enter started
operation and is completely shut down; if `Started` is observed first, a later
retirement follows the ordinary active-session generation-loss path. Neither
ordering injects a replacement client into the existing session.

When `RpcRetired(client)` or `ProcessingDbRetired(client)` names a generation
used by the active session, Supervisor applies the corresponding
generation-loss disposition exactly once: active recovery retains its current
obligation and retries after session shutdown; Live establishes `Require(Resync)`.
A concurrent operation may report the same loss first. The operation fault and
retirement event coalesce, request at most one session shutdown, and never weaken
`desired_recovery`. An owner-directed malformed-response fault remains
admissible after its `RpcRetired` event has requested session shutdown: Supervisor
must still count it, apply any stronger recovery obligation, and preserve a
fourth-occurrence Fatal disposition. Once the run's `ValidatedRpcClient` has
classified that malformed response, the result is already produced for this
purpose. ProcessingSession's shutdown barrier must allow its caller to report
the corresponding typed fault before that caller is joined, and Supervisor
continues accepting such a fault from the retiring session until shutdown
completes.

## Supervisor and recovery intent — settled

```rust
enum RecoveryMode {
    Resync,
    Rebuild,
}
```

The [settled system shape](overview.md#system-shape--settled) owns Supervisor's
component references and their `Arc` representation. Their public methods are
Supervisor's complete downward control surface; it does not expose or depend
on their private mailbox representations.

Implement `Ord` with:

```text
Resync < Rebuild
```

Document in code that this ordering represents **recovery strength**, not
lifecycle or execution order.

Startup behavior:

- normal startup requests `Resync`;
- `--clear-db` requests `Rebuild`.

The storage-owned
[session-state classification](storage.md#stored-session-state--settled)
determines whether the database can prepare Resync. For either `Empty` or
`Inconsistent`, ProcessingSession returns the `RequireRebuild` startup outcome
and Supervisor starts a distinct Rebuild run.

`RecoveryMode` is immutable for the complete lifetime of one processing
session, including its preparation phase. ProcessingSession may report
the `RequireRebuild` startup outcome from a Resync attempt, but it must never change that
session's mode, continue preparation as Rebuild, reuse its channels, or send
Rebuild processor commands. Supervisor must completely tear down that Resync
attempt and create a distinct Rebuild session with fresh session resources and
the ordinary Rebuild API reset. This rule applies even when escalation occurs
before either already-constructed inert processor is initialized or launched.

`desired_recovery` is the strongest recovery requirement the Supervisor must
eventually satisfy. Constructing a session does not consume it. `active_recovery` is
the recovery currently executing.

Repeated requirements coalesce with `max`. If a stronger requirement arrives
during an active run, request session shutdown once and await the slot's
`Stopping -> Empty` transition before starting the stronger mode.

```rust
enum FaultDisposition {
    Retry,
    Require(RecoveryMode),
    Fatal,
}

enum Component {
    Supervisor,
    NodeService,
    StorageService,
    ProcessingSession,
    BlockProcessor,
    OrphanManager,
    DependencyResolver,
    VspcProcessor,
    ApiService,
}
enum ServiceKind { Node, Storage }
enum MalformedVspcNotificationReason {
    RemovedChainWithoutAddedPath,
    ResolvedSourceDiscontinuity,
    SelectedParentPathDiscontinuity,
    DuplicatePendingTransition,
    ContradictoryDestination,
    CompetingNextMove,
}
enum NotificationInputKind {
    MalformedBlockAdded,
    MalformedVspcChange(MalformedVspcNotificationReason),
}
enum MalformedVspcResponseReason {
    RemovedChainWithoutAddedPath,
    NonAdvancingAddedCursor,
    RemovedSourceMismatch,
    ResolvedSourceDiscontinuity,
    SelectedParentPathDiscontinuity,
}
enum RecoveryInputKind {
    MalformedPruningPointResponse,
    MalformedCatchupSinkResponse,
    MalformedGetBlock,
    MalformedGetBlocks,
    MalformedVspcResponse(MalformedVspcResponseReason),
}
enum PersistenceFault {
    DefiniteFailure,
    RetryExhausted,
    AmbiguousCommit,
}
enum ScoreRangeFault {
    DaaScore,
    BlueScore,
    BoundarySealThreshold,
}
enum BoundedProcessingState {
    Orphans,
    VspcPending,
}
enum OwnershipFault {
    SessionDataEndpointLost,
    ManagedComponentUnavailable,
    InternalControlPathLost,
    UnexpectedWorkerTermination,
    InvalidLifecycleControl,
}
enum FaultKind {
    ServiceGenerationLost(ServiceKind),
    RpcRequestFailed,
    StorageQueryFailed,
    StorageInvariantViolation,
    SubscriptionControlFailed,
    RebuildSetupFailed(RebuildSetupFault),
    SessionContinuityLost,
    NotificationInputInvalid(NotificationInputKind),
    RecoveryInputInvalid(RecoveryInputKind),
    ReconciliationFailed,
    MaterialityViolation,
    DependencyUnavailable,
    BoundedStateExhausted(BoundedProcessingState),
    ScoreOutOfRange(ScoreRangeFault),
    Persistence(PersistenceFault),
    Ownership(OwnershipFault),
}
struct ComponentFault {
    source: Component,
    disposition: FaultDisposition,
    kind: FaultKind,
    diagnostic: Arc<str>,
}

struct SupervisorStatus {
    lifecycle: SupervisorLifecycle,
    desired_recovery: Option<RecoveryMode>,
    active_recovery: Option<RecoveryMode>,
}

enum SupervisorLifecycle {
    Running,
    Fatal,
    ShuttingDown,
    Stopped,
}

enum ProcessingState {
    Idle,
    Reconciling { mode: RecoveryMode },
    RebuildingDatabase,
    ResyncingDag,
    CatchingUp,
    Live,
    Stopping,
    Stopped,
}

struct ProcessingStatus {
    state: ProcessingState,
}
```

`session_shutdown_requested` is internal and absent from public status.
The current ProcessingSession publishes its active status values. Supervisor
publishes `Stopping` after moving the session slot into `Stopping`, publishes
`Idle` only after the shutdown barrier has completed and the slot is `Empty`,
and owns the terminal `Stopped` observation. Both use the
shared delivery contract below. The
[API status-observation contract](api-service.md#status-observation--settled) owns only
their composite public projection.

All component status publication is latest-value and lossy: each publication
replaces the previously observable value, and consumers may skip intermediate
states. Status never replaces explicit control operations, milestones, faults,
completed barriers, or validated capabilities as a lifecycle input. Exact
watch primitives remain deferred.

`ComponentFault` is the cross-worker control envelope. Component-local errors
may retain richer library-specific sources, but must be classified before
crossing an ownership boundary. The enum sketch fixes the required semantic
discriminants, not exact module placement or error-library syntax. At this
boundary, only typed fields drive control, retry counters, and metrics; raw
diagnostic strings never do. NodeService performs its upstream GetBlock
compatibility classification before constructing this envelope.

- `Retry` is meaningful only while a recovery is active. It aborts and fully
  shuts down the current attempt; after the completed barrier and backoff,
  Supervisor reruns
  fresh preparation for the strongest unsatisfied recovery obligation. It
  never retries one RPC or page in place.
- A recoverable fault in Live must require at least `Resync`.
- After NodeService performs its sole
  [GetBlock compatibility classification](node-service.md#getblock-not-found-compatibility-classification),
  fault strings are diagnostics and never drive lifecycle control flow; retry
  causes used by policy are typed.
- The NodeService-owned
  [`RpcRequestFailed`](node-service.md#getblock-not-found-compatibility-classification)
  result aborts an active recovery attempt with `Retry`, retains the current
  recovery obligation, and uses the general recovery backoff. In Live it
  requires Resync. It does not consume the malformed-input budget or wait for a
  replacement generation. An independently observed generation retirement
  instead produces `ServiceGenerationLost(Node)` and follows that existing
  replacement wait.
- The NodeService-owned generation-preserving
  [`SubscriptionControlFailed`](node-service.md#notificationrouter) result
  aborts an active recovery attempt with `Retry`, retains the current recovery
  obligation, uses the general recovery backoff, does not consume the
  malformed-input budget, and does not wait for a replacement generation. In
  Live it requires Resync. A generation-ending subscription-control result
  enters this lifecycle as `ServiceGenerationLost(Node)`.
- Storage's generation-preserving
  [`ProcessingDbError::QueryFailed`](storage.md#validated-processing-operation-errors--settled)
  maps to `StorageQueryFailed`. It aborts an active recovery attempt with
  `Retry`, retains the current recovery obligation and exact database
  generation, and uses the general recovery backoff. In Live it requires
  Resync. It does not wait for `ProcessingDbPublished` and never retries only
  the failed query in place.
- Storage's
  [`ProcessingDbError::InvalidStoredState`](storage.md#validated-processing-operation-errors--settled)
  maps to `StorageInvariantViolation` and requires Rebuild from every active
  recovery mode and from Live while retaining the current database generation
  for replacement. This always tears down the complete current session and
  lets Supervisor create a distinct Rebuild session; the current ProcessingSession never changes
  session intent in place. Rebuild encountering the same fault likewise starts
  no in-place repair or partial retry.
- `ProcessingDbError::GenerationLost` maps to
  `ServiceGenerationLost(Storage)`. `ProcessingDbError::Persistence(reason)`
  maps to `Persistence(reason)`. Their dispositions and replacement waits are
  the existing generation-loss and persistence policies below; processors do
  not introduce an intermediate storage-failure classification.
- A nonmaterialized hash directly named in VSPC `added`/`removed` and a
  resolver-confirmed unavailable dependency each require Rebuild directly:
  the DB can no longer be trusted against node state. RPC connection failure
  is not proof of dependency unavailability.
- `MaterialityViolation` from an incoming block hash already classified as a
  permanent boundary identity, or from an identity-only reference rejected by
  `RequireMaterialized`, requires Rebuild directly. Boundary leaves accepted
  under `AllowBoundaryIdentities` produce no such fault.
- A strict pre-Catchup materialization attempt with absent references only
  reports `ReconciliationFailed` and `Require(Resync)`. The same result during
  Catchup or Live produces no immediate lifecycle fault; its local handling
  belongs to the
  [BlockProcessor contract](block-processing.md#admission-and-materialization).
- `ScoreOutOfRange(DaaScore)` and `ScoreOutOfRange(BlueScore)` identify node
  values outside KGI's shared representable ranges.
  `ScoreOutOfRange(BoundarySealThreshold)` identifies a boundary-threshold
  addition that overflows `u64` or exceeds `MAX_BLUE_SCORE`. Each is `Fatal`:
  retry, Rebuild, or a replacement RPC generation cannot make the value
  representable. A range fault does not retire the validated RPC generation or
  consume the malformed recovery-response budget. The actual value or addition
  operands belong in diagnostics and do not select control flow.
- Storage's defensive `ProcessingDbError::ScoreOutOfRange` maps to the
  corresponding `ScoreOutOfRange(DaaScore)` or
  `ScoreOutOfRange(BlueScore)` fault and the same Fatal disposition; it is not
  a persistence retry.
- A malformed BlockAdded notification reports
  `NotificationInputInvalid(MalformedBlockAdded)`, disables notification
  routing, and requires Resync. It does not retire the validated RPC generation
  or consume the malformed recovery-response budget.
- A malformed VSPC notification reports
  `NotificationInputInvalid(MalformedVspcChange(reason))`, disables
  notification routing, and requires Resync under the same
  notification-source policy. It neither retires the validated RPC generation
  nor consumes the malformed recovery-response budget.
- `BoundedStateExhausted(Orphans)` and
  `BoundedStateExhausted(VspcPending)` each require Resync. The current session closes
  both routed notification streams and begins ordinary complete session
  teardown. Neither fault retires an RPC generation or consumes the malformed
  recovery-response budget, and a retained Rebuild obligation is never
  weakened to Resync.
- A `VspcSourceDiscontinuity` reported for a synthetic candidate is
  `RecoveryInputInvalid(MalformedVspcResponse(ResolvedSourceDiscontinuity))`.
  The notification form is
  `NotificationInputInvalid(MalformedVspcChange(ResolvedSourceDiscontinuity))`.

VspcProcessor's typed
[`VspcPathAttribution`](vspc-processing.md#readiness-and-materiality--settled)
result maps to lifecycle policy as follows:

| Attribution | Synthetic candidate | Notification candidate |
|---|---|---|
| `StoredParentConflict` | `ReconciliationFailed`, `Require(Rebuild)`, and keep the RPC generation | `ReconciliationFailed`, `Require(Rebuild)`, and keep the RPC generation |
| `CandidatePathConflict` | `RecoveryInputInvalid(MalformedVspcResponse(SelectedParentPathDiscontinuity))`; retire and count the RPC generation | `NotificationInputInvalid(MalformedVspcChange(SelectedParentPathDiscontinuity))`; disable routing and `Require(Resync)` |
| `StoredAndCandidateConflict` | The same recovery-input fault with a Rebuild obligation; retire and count the RPC generation | `NotificationInputInvalid(MalformedVspcChange(SelectedParentPathDiscontinuity))`, strengthened to Rebuild; disable routing |
| `AttributionBlockUnavailable` | Treat the synthetic current generation as malformed `SelectedParentPathDiscontinuity`; retire and count it | `NotificationInputInvalid(MalformedVspcChange(SelectedParentPathDiscontinuity))`; disable routing and `Require(Resync)` |

Only the two stored-state outcomes establish Rebuild. Notification outcomes
never retire the validated RPC generation or consume the malformed
recovery-response budget. A malformed individual full-block GetBlock, whether
issued by DependencyResolver or VspcProcessor attribution, retires the exact
RPC generation: during active recovery it consumes the shared malformed-input
budget, while in Live it requires Resync without consuming that recovery-only
budget. Attribution `RpcRequestFailed` or generation loss establishes neither
candidate nor database blame and retains its typed lifecycle disposition.
The [VspcProcessor attribution contract](vspc-processing.md#readiness-and-materiality--settled)
owns its local probe-shutdown outcome. An RPC-returned cancellation while the
processor remains active follows the service/session ordering violation owned
by the terminal-shutdown contract below.

When Supervisor still holds the same published RPC and processing DB
generations, whole-attempt recovery retries use nominal
delays `1s, 2s, 4s, 8s, 16s, 30s`, capped at `30s`, with equal jitter from 50%
through 100%. Reset that general backoff on `EnteredLive`, `RpcPublished` with
a new RPC generation, `ProcessingDbPublished` with a new DB generation, or a
stronger recovery obligation. RPC generation loss waits for `RpcPublished`;
DB generation loss waits for `ProcessingDbPublished`. Neither adds this delay.
`Require(Resync)` and `Require(Rebuild)` do not consume or wait on the Retry
sequence. All waits are lifecycle-cancellable.

Malformed recovery RPC responses use a separate shared budget across
`MalformedPruningPointResponse`, `MalformedCatchupSinkResponse`,
`MalformedGetBlock`, `MalformedGetBlocks`, and every `MalformedVspcResponse`
reason. NodeService's
[runtime protocol contract](node-service.md#runtime-protocol-violation-and-generation-retirement)
retires the exact `ValidatedRpcClient` generation that produced each such
occurrence before this lifecycle policy counts it. A violation observable in
the raw response discards that response without advancing a cursor or sending
processor input. `SelectedParentPathDiscontinuity` enters this policy only
after VspcProcessor's attribution probe proves that the synthetic candidate
disagrees with the current GetBlock selected parent. It prevents the atomic
VSPC mutation, aborts the complete attempt, and discards its provisional cursor
and queued synthetic suffix. The attribution table above owns any simultaneous
Rebuild obligation. The first three occurrences before `EnteredLive` each
permit another attempt after replacement; the fourth is `Fatal`. An accumulated
Rebuild obligation makes that next attempt Rebuild rather than Resync. The
counter is shared across all recovery-input kinds and VSPC reasons and survives
replacement RPC generations, so reconnecting repeatedly to the same
incompatible node cannot loop forever. Only `EnteredLive` resets it; a new RPC
generation or stronger recovery mode does not.

Each permitted malformed-input Retry waits for `RpcPublished` with a new
validated generation and never reuses or reissues the operation on the retired
handle. NodeService's reconnect backoff supplies the delay, so the general
recovery Retry delay is not added. A malformed VSPC notification
is a notification-input fault and therefore does not consume the malformed
recovery-response budget.

A definitive not-found dependency remains `DependencyUnavailable` and requires
Rebuild instead of being classified as malformed.

The storage-owned
[`RebuildSetupFault`](storage.md#api-read-exclusion-during-database-replacement--settled)
may be reported only while a Rebuild attempt is preparing database replacement
and before its transaction starts. `RebuildSetupFailed` aborts that complete
session with `Retry`, retains the `Rebuild` obligation and current processing
generation, and uses the general recovery backoff. It does not wait for
`ProcessingDbPublished`, because storage did not retire that generation. The
next attempt performs fresh Rebuild preparation and never reissues only the
failed setup phase. Observing this fault in another recovery mode or in Live is
an invalid lifecycle condition and is Fatal.

Storage's typed
[`ProcessingDbError::ServiceUnavailable`](storage.md#validated-processing-operation-errors--settled)
and rebuild-specific
[`RebuildFromPruningPointError::ReplacementControlUnavailable`](storage.md#rebuild-transaction--settled)
map to
`Ownership(ManagedComponentUnavailable)` with `source: StorageService` and a
Fatal disposition. The service-owned infrastructure cannot be recreated by
retrying an operation, a Rebuild, or another processing session. Supervisor
therefore enters Fatal and begins ordinary global shutdown without changing
the retained recovery obligation. This fault is neither
`Ownership(InternalControlPathLost)`, which is reserved for worker command
paths, nor a persistence fault. Expected cancellation after session or service
shutdown has begun remains ordinary cancellation and reports no fault.

Storage owns local transaction retries, operation-outcome classification, and
database-generation retirement; see
[storage.md](storage.md#transaction-retries). Using those classifications, the
lifecycle applies this exhaustive persistence-fault policy:

| Persistence fault | Active recovery | Live |
|---|---|---|
| `DefiniteFailure` | `Fatal`; preserve the existing recovery obligation until shutdown | `Fatal` |
| `RetryExhausted` | Abort the session with `Retry` and retain the strongest current recovery obligation | Abort the session with `Require(Resync)` |
| `AmbiguousCommit` | Abort the session with `Retry` and retain the strongest current recovery obligation | Abort the session with `Require(Resync)` |

`ServiceGenerationLost(Storage)` aborts active recovery with `Retry` while
retaining its current obligation; in Live it requires Resync. Both it and
`AmbiguousCommit` wait for a later `ProcessingDbPublished` event rather than
reusing the retired generation, without adding the general recovery Retry
delay. Their operation faults coalesce with the exact-generation retirement
event as defined by the session-acquisition contract.

Every `Retry` or `Require` row performs ordinary complete session teardown; it
never reissues the failed operation. An ambiguous Rebuild transaction or an
ambiguity before `PpBoundarySealed` retains Rebuild. After that milestone the
retained obligation is already Resync. A Fatal persistence fault enters service
shutdown without first inventing a new recovery obligation.

Fault ownership:

```text
NotificationRouter  -> ProcessingSession
DependencyResolver -> OrphanManager
OrphanManager       -> BlockProcessor
BlockProcessor / VspcProcessor -> ProcessingSession
ProcessingSession                   -> Supervisor
```

Faults and milestones use reliable owner-directed events. Each run retains its
first causal fault diagnostically. A dropped barrier acknowledgement receiver
does not cancel the worker's completed teardown transition.

Internal child-worker command mailboxes are unbounded and prioritized, with
one logical producer per worker. They do not impose data-channel backpressure.
Supervisor-facing component methods hide any mailbox or event-loop mechanism.
Data, notification, and worker-to-worker channels are bounded and
cancellation-aware. Every such processing-session data channel has capacity:

```text
PROCESSING_DATA_CHANNEL_CAPACITY = 1024
```

The separately owned graph-update feed is not a processing data channel under
this constant. The following table is the exhaustive ownership and
session-channel disposition policy. The exact channel or worker belongs in
`diagnostic`; it does not select control flow.

Every bounded processing data channel reports current occupancy and high-water
mark. Capacity faults remain counted by their typed `FaultKind`.

| Condition | Fault kind | Active Resync/Rebuild | Live | Expected teardown or completed shutdown |
|---|---|---|---|---|
| Bounded session data channel is full and ordered continuity may be lost | `SessionContinuityLost` | `Require(Resync)`; coalescing never weakens an existing Rebuild obligation | `Require(Resync)` | No fault |
| Bounded session data endpoint is closed or unavailable | `Ownership(SessionDataEndpointLost)` | `Retry`, retaining the current recovery obligation | `Require(Resync)` | No fault |
| Supervisor-facing managed component is unavailable, or its reliable event path closes while it should be live | `Ownership(ManagedComponentUnavailable)` | `Fatal` | `Fatal` | No fault after completed component shutdown |
| Internal command path closes while its worker should be live | `Ownership(InternalControlPathLost)` | `Fatal` | `Fatal` | No fault after completed worker shutdown |
| A permanent worker exits or panics unexpectedly | `Ownership(UnexpectedWorkerTermination)` | `Fatal` | `Fatal` | No fault after completed worker shutdown |
| Duplicate, invalid-state, or otherwise invalid forward lifecycle command or milestone | `Ownership(InvalidLifecycleControl)` | `Fatal` | `Fatal` | Not applicable |

NotificationRouter destination saturation is the first row of this table. It
reports `SessionContinuityLost`; the particular notification destination is
diagnostic context and does not select a different disposition. Disabling both
notification streams after that loss belongs to the
[NotificationRouter contract](node-service.md#notificationrouter) and does not
mean that both streams independently lost a notification.

Every `Retry` or `Require` result performs complete session teardown under the
rules above. A session endpoint loss proves that the current run topology can
no longer make progress, but does not by itself prove persisted-state
inconsistency: recovery therefore retries its existing obligation, while Live
requires Resync to establish a new session. A managed-component or permanent
worker/control failure has no architecture-defined local restart and is
therefore Fatal. Cancellation or closure caused by the expected teardown path
produces no `ComponentFault`.

The Fatal ownership rows apply whenever Supervisor is Running, including while
it has no current session or is attempting to start one; the Active-recovery and Live
columns do not limit them to an installed processing run.

The graph-update feed is the exception: the
[API ingress contract](api-ingress.md#in-process-graph-update-feed--settled)
reports a continuity gap without blocking processing, and the
[API publication reconstruction contract](api-publication.md#universal-api-reconstruction--settled)
rebuilds the derived image without requesting processing recovery.
`GraphUpdateProducerError::ReceiverClosed` is also outside the processing
session-channel fault table. During an active run, a processor that observes
it reports no `ComponentFault`, does not change recovery intent, and completes
the local processing work that follows its already-definite database commit.
The receiver belongs to ApiService; an unexpected publication-runtime exit is
reported through the separately installed `ApiServiceEvent::Failed` path and
therefore reaches the Fatal disposition owned above. During session
replacement or shutdown, receiver closure is expected
cancellation and has the same no-fault producer disposition. No
`ReceiverClosed` outcome advances the graph-update gap or requests API
reconstruction, because no receiver remains to consume that reconstruction.
Detailed Tokio fairness and drain mechanics remain deferred in the
[decision register](../decisions/deferred.md).

`ProcessingSession::new` creates one non-reusable, inert session and its
complete privately owned component graph. `ProcessingSession::start` and the
`Catchup` and `Live` commands within it are exact-once and state-specific.
Duplicate or invalid-state delivery reports
`Ownership(InvalidLifecycleControl)`. Supervisor installs the new session in
its `Active` slot before invoking `start`; it performs those two synchronous
steps without yielding to another Supervisor event. `start` is an asynchronous
startup barrier. It returns only after the complete component graph has been
prepared, initialized, and launched and every mode-specific initial local
handoff has been accepted, or after startup has concluded with
`RequireRebuild`, a typed fault, or cancellation. Only successful preparation
initializes the component values and launches their tasks. Faults that arise
after `Started` use the reliable upward path. `Catchup` and `Live` remain
ordered command sends rather than completion barriers. The two processor
`Live` sends need not
be simultaneous; enqueue is not completion. `ProcessingSession::shutdown`
consumes the session, is its only termination operation, and completes only
after the complete actor tree has stopped and been joined. Terminal processor
and child shutdown commands retain completed-barrier acknowledgements.
Unexpected internal command-channel or acknowledgement closure while a worker
is meant to live reports `Ownership(InternalControlPathLost)`. Teardown
continues after reporting a fault, so the consuming shutdown operation has no
second error result competing with that reliable event path.

`Rebuild` intent must not outlive successful PP-boundary sealing.
`PpBoundarySealed` is an exact-once upward milestone event, never a command to
BlockProcessor. BlockProcessor emits it under its
[PP-boundary contract](block-processing.md#pp-boundary-phase-behavior--settled).
ProcessingSession observes it before permitting Catchup and propagates the
milestone to Supervisor.
Supervisor only downgrades both desired and active recovery to `Resync`.
Duplicate or invalid-state milestone delivery reports
`Ownership(InvalidLifecycleControl)`. Entering Live satisfies
and clears the remaining recovery requirement.

## ProcessingSession — settled

Supervisor owns at most one private `ProcessingSession` and uses this public
control surface:

```rust
impl ProcessingSession {
    fn new(
        mode: RecoveryMode,
        rpc: Arc<ValidatedRpcClient>,
        db: Arc<ValidatedDbClient>,
        graph_updates: GraphUpdateProducer,
    ) -> Self;

    async fn start(&mut self) -> ProcessingSessionStartOutcome;

    async fn shutdown(self);
}

enum ProcessingSessionStartOutcome {
    Started,
    RequireRebuild,
    Failed(ComponentFault),
    Cancelled,
}
```

These methods are the complete downward Supervisor-facing ProcessingSession
lifecycle interface. `Failed` carries a startup fault exactly once; faults
produced after `Started` use the reliable upward path. Milestones and active
status always use their reliable upward paths, including a mode-specific
milestone accepted during the startup barrier. Their concrete transport
remains private to `kgi-processing` rather than becoming another control
surface. There is no
passive session-resource struct, public mailbox, restart operation,
`Deactivate` operation, or reusable Idle session.
Supervisor's sole private slot is conceptually:

```rust
enum ProcessingSessionSlot {
    Empty,
    Active(ProcessingSession),
    Stopping(ProcessingSessionShutdown),
}
```

The consuming shutdown future owns the retiring session. A successor cannot
start until the slot returns to `Empty`.

`Started` leaves the session in `Active` and transfers outcome reporting to
the ordinary reliable upward paths. `RequireRebuild` is a normal startup
conclusion only for a Resync session: Supervisor records Rebuild as the desired
recovery, consumes the complete Resync session through `shutdown`, performs the
ordinary Rebuild API reset, and constructs a fresh Rebuild session. A Rebuild
session never returns `RequireRebuild`; doing so is
`Ownership(InvalidLifecycleControl)`. `Failed` is processed through its
contained disposition before Supervisor consumes the session. `Cancelled`
means Supervisor had already requested replacement or terminal shutdown; it
adds no recovery requirement. Every outcome other than `Started` is followed
by the consuming session shutdown barrier before any successor starts.

Supervisor polls a pending `start` barrier concurrently with termination,
service-generation events, ordered API database-generation forwarding, and
stronger recovery requirements. A private startup-cancellation signal is
captured before `start` borrows the installed session; signalling it is not a
fourth public lifecycle operation. Supervisor never drops the startup future
as a cancellation mechanism. After requesting cancellation it continues
polling the barrier until the invoked operation owner has completed its
required outcome and cleanup, then consumes the session through `shutdown`.

The session boundary is deliberately narrower than a service-generation
boundary. Every attempt gets fresh processors, descendants, pumps, channels,
buffers, and cancellation/join state, which makes cross-session messages and
actor reset races structurally impossible. NodeService and StorageService may
retain healthy validated generations and their connection pools or caches;
Supervisor may pass those same exact `Arc` values to a later session. Rotating
a healthy service generation merely to start a session would add connection,
pool, cache, event, and replacement-gate churn without strengthening session
isolation. ApiService's database generation remains independent of processing
sessions under its focused lifecycle.

### Graph lifecycle-marker worker — settled

Each ProcessingSession owns one small graph lifecycle-marker worker for its
session-scoped `GraphUpdateProducer`. The worker is part of the inert component
graph, starts with the launched session tree, and accepts exactly these two
commands, each at most once and in FIFO order:

```text
Catchup
Live
```

The reliable local handoff records command acceptance without waiting for
graph-update delivery. The worker invokes `publish_catchup` and `publish_live`
serially. The [API ingress owner](api-ingress.md#in-process-graph-update-feed--settled)
defines their atomic gate transition, channel delivery, interleaving, gap, and
receiver-closure semantics. In particular, Catchup needs no completed-delivery
acknowledgement before ProcessingSession continues recovery activation.

ProcessingSession hands off Catchup when the [Catchup trigger](#catchup-trigger)
is satisfied and hands off Live during [global Live admission](#live-admission).
The worker owns only its producer clone and retains no validated RPC or DB
generation. Unexpected worker or command-path loss while the worker should be
live follows the existing ownership-fault policy. Receiver closure follows the
graph-update-feed exception and does not create a processing fault.

Shutdown closes the local command input. The worker drains accepted commands
and exits after delivery, or exits when ApiService replacement or shutdown
drops the session receiver. ProcessingSession joins it within the consuming
session barrier. This permits lossless Live delivery to wait for graph-channel
capacity without blocking either processor or the session coordinator.

The session prepares one common structure for Resync and Rebuild:

```rust
struct PreparedSync {
    rpc: Arc<ValidatedRpcClient>,
    db: Arc<ValidatedDbClient>,
    anchor: MaterializedSyncAnchor,
    boundary_seal_blue_score: u64,
}
```

### Processor construction

`ProcessingSession::new` constructs the complete inert component graph:
BlockProcessor, VspcProcessor, OrphanManager, DependencyResolver, the marker
worker, every private channel endpoint, and the session's cancellation and task
ownership state. It supplies the immutable recovery mode, exact RPC and DB
generations, graph-update producer handles, and private wiring as direct
arguments. VspcProcessor uses its RPC client only for its selected-parent
attribution contract. Construction starts no task or producer, installs no
notification destination, and emits no marker, milestone, fault, or processing
result. In-process construction and wiring are infallible; allocation failure
follows the process's ordinary panic behavior rather than defining a recovery
outcome.

After Supervisor installs the session and invokes `start`, the startup barrier
performs asynchronous preparation. A preparation failure returns `Failed`; a
Resync conclusion that Rebuild is required returns `RequireRebuild`. In both
cases the component graph remains inert until Supervisor consumes the session
through `shutdown`. Successful preparation initializes BlockProcessor and
VspcProcessor from the same `PreparedSync`: BlockProcessor receives the
committed anchor and seal threshold, while VspcProcessor receives the same
anchor. Only after both
initializations complete does ProcessingSession launch the processor tasks and
their descendants together with the lifecycle-marker worker. It completes the
mode-specific initial milestone handoffs described by the processor owners
before returning `Started`.
Failure during that final launch and handoff interval returns `Failed`; the
consuming shutdown barrier joins any tasks already launched. The components
need no pre-start admission gate, Begin
command, activation protocol, or readiness acknowledgement because their values
and channel endpoints remain private and no component task or producer exists
before this launch point.

No synchronization producer, ordinary processor data sender, Catchup command,
or notification installation may start before the complete component graph has
been initialized and launched. An unexpected task or control-path loss before
the startup barrier completes returns the corresponding `Failed` outcome; the
same condition after `Started` uses the reliable upward fault path. The session
never returns `Started` with a partial pump or only one processor.

Once prepared, both modes use the same block/VSPC synchronization pump. Their
only material difference is storage policy before PP-boundary sealing.

### Boundary seal threshold construction

ProcessingSession is the sole constructor of the boundary seal threshold for
both recovery modes:

```rust
enum BoundarySealThresholdError {
    Overflow,
    AboveMaximum,
}

fn construct_boundary_seal_blue_score(
    boundary_hash: BlockHash,
    boundary_blue_score: u64,
    genesis_hash: BlockHash,
    anticone_finalization_depth: u64,
) -> Result<u64, BoundarySealThresholdError>;
```

Its complete behavior is:

```text
boundary_hash == genesis_hash:
    0

otherwise:
    checked(boundary_blue_score + anticone_finalization_depth)
```

The Genesis branch consumes the domain-owned zero produced by NodeService's
canonical Genesis normalization or held by StorageService's processing-valid
database snapshot. It does not inspect a redundant node-reported Genesis blue
score.

The result must be at most the shared `MAX_BLUE_SCORE`. `Overflow` or
`AboveMaximum` reports `ScoreOutOfRange(BoundarySealThreshold)` with Fatal
disposition under the fault policy above; never wrap, saturate, or continue
with an unreachable threshold. The anticone depth comes from the run's exact
`ValidatedNodeInfo.consensus` and is current-session recovery input, not
persisted processing metadata or a database-compatibility field.

For Resync, invoke the function with the database PP hash and persisted
`db_pp_blue_score` returned by the stored session snapshot. For Rebuild, invoke
it with the normalized current node pruning-point hash and blue score before
any storage replacement. Only a successful result may populate
`PreparedSync.boundary_seal_blue_score` and initialize BlockProcessor's seal
threshold.
The valid Genesis boundary score is zero under the storage invariants, so its
threshold is zero and requires no addition.

### Resync preparation

ProcessingSession first calls `ValidatedDbClient::load_session_state()` on the
run's exact DB generation. The
[storage contract](storage.md#stored-session-state--settled) solely owns the
returned state and snapshot shapes, bounded database reads, and committed-sink
derivation. ProcessingSession owns the result dispositions and node-side validation
below; it neither reconstructs storage materiality nor requests the current
node pruning point during Resync preparation.

For either `Empty` or `Inconsistent`, ProcessingSession reports the
`RequireRebuild` startup outcome without initializing or launching any
component task.
Supervisor owns complete teardown
and creation of the distinct Rebuild session under the session-immutable
recovery-mode rule above. The storage owner defines both semantic states and
distinguishes them from operational storage failures.

ProcessingSession uses the run's exact `Arc<ValidatedRpcClient>` and the normalized
[individual recovery GetBlock](node-service.md#individual-recovery-getblock)
contract to obtain `ValidatedRecoveryHeader`. It compares the normalized DAA
score with the stored sink DAA score, then constructs `MaterializedSyncAnchor`
from the stored ID and selected-parent hash plus the normalized hash, blue work,
and blue score. ProcessingSession never reads the raw RPC header or applies a second
Genesis branch. A header-only node block is sufficient because no body or
transactions are needed. KGI relies on successful GetBlock enrichment also
establishing the recognition required to use the sink as a GetBlocks
`low_hash`; the
[PUAR](verification.md#current-puar-result) checks that upstream assumption
against the reference revision.

Resync requirements after an initialized stored session snapshot:

1. The committed VSPC sink used to construct `MaterializedSyncAnchor` is
   Materialized in the stored snapshot.
2. The node recognizes that committed sink as a usable `low_hash`.
3. Its normalized DAA score equals the stored sink DAA score.
4. `sink.blue_score >= boundary_seal_blue_score` produced by the common
   construction above.

For a Genesis PP the common threshold is zero. A coherent
Genesis-anchored database may use ordinary Resync even while the chain is
younger than `anticone_finalization_depth`; every other Resync check above
still applies.

A definitive absent response from the node, a stored/returned DAA-score
mismatch, or a sink blue score below the boundary seal threshold reports the
`RequireRebuild` startup outcome to Supervisor. An opaque `RpcRequestFailed`,
connection loss, or validated-client loss is instead a session fault/retry and
does not prove that Rebuild is required. Supervisor-requested startup
cancellation produces the session's `Cancelled` outcome. An RPC-returned
`NodeError::Cancelled` before that local cancellation wins violates the
service/session ordering and follows the Fatal ownership policy below.
NodeService owns classification of a malformed GetBlock response as
`RecoveryInputInvalid(MalformedGetBlock)`; ProcessingSession applies the bounded
malformed-recovery-input policy above. Rebuild occurs as a separate run.

### Rebuild preparation

ProcessingSession obtains the mandatory current pruning-point block once through
`ValidatedRpcClient::current_pruning_point_block()` on the Rebuild run's exact
validated RPC generation. It constructs the boundary seal threshold from that
block under the common contract above. Only after successful construction does
it pass that same validated `ValidatedNodeBlock` to the only storage API that
clears processing data; StorageService establishes the API-read replacement
gate owned by the storage contract:

```rust
let outcome = db.rebuild_from_pruning_point(pp, startup_cancellation.clone()).await;
```

The pruning point is mandatory. Storage owns the transaction, retained network
binding, PP-boundary representation, metadata replacement, cache publication,
typed setup-cancellation outcome, and returned anchor, including the pruning
point's selected-parent hash; see
[storage.md](storage.md#rebuild-transaction--settled). ProcessingSession must not
expose or use a general clear-without-PP primitive. It combines the returned
anchor with the already constructed threshold and exact clients to publish
`PreparedSync`; it does not derive the threshold from the returned sink.

ProcessingSession passes its startup-cancellation capability into the Storage
operation and continuously polls that one future; it neither drops the future
nor infers transaction start from first poll or any local flag. Storage
`Cancelled` produces the session's `Cancelled` startup outcome. Storage
`Rebuilt(anchor)` produces `PreparedSync` only while startup cancellation is
still absent; if cancellation was requested after Storage's transaction
boundary, ProcessingSession discards the returned anchor and reports
`Cancelled` without initializing or launching a processor. Every Storage error
retains its existing typed `Failed` disposition even when cancellation was
requested after transaction start.

### API session replacement and publication

The [StorageService lifecycle](storage.md#storageservice-lifecycle--settled)
owns API database-generation retirement and autonomous reacquisition. From the
already installed ordered `StorageServiceEvent` stream, Supervisor maps
`ApiDbRetired(client)` to `ApiDbGenerationMessage::Retired(client)` and
`ApiDbPublished(client)` to `ApiDbGenerationMessage::Published(client)`, then
forwards each result in order through
`ApiService::update_api_db_generation`. This is a normal downward control call,
like `reset`; ApiService never calls StorageService and sends no reverse
generation-loss event.

During Rebuild, the storage-owned
[replacement lifecycle](storage.md#api-read-exclusion-during-database-replacement--settled)
can emit retirement and publication events while
`rebuild_from_pruning_point` is still running. Supervisor forwards each event
immediately in stream order rather than deferring it until the call returns. It
does not synthesize a retirement event when storage had no current API
generation, or another publication event when the call completes.

Supervisor does not start, coalesce, cancel, or classify API-generation
acquisition tasks. Forwarding a generation message changes neither processing
recovery intent nor the current processing run. Supervisor's transition into
terminal shutdown is the forwarding cutoff: it starts no new
`update_api_db_generation` call after that transition. StorageService is shut
down later under the global teardown order, and its subsequent events follow
the drain-and-discard rule below.

For every processing run, Supervisor creates one fresh paired
`GraphUpdateProducer` and `GraphUpdateReceiver`. It calls `ApiService::reset`
with the receiver and current `RecoveryMode`, then passes the producer as a
direct `ProcessingSession::new` argument. ProcessingSession retains that
producer within its inert component graph and owns lifecycle-marker delivery
through its private worker; it never invokes ApiService.

The session order is:

```text
ApiService::reset(graph_updates, recovery_mode)
    -> ProcessingSession::new(mode, rpc, db, graph_updates)
    -> install Active(session)
    -> await session.start()
    -> Started
    -> GraphUpdate::Catchup
    -> GraphUpdate::Live
```

ApiService's complete `reset` effects belong to the
[ApiService reset contract](api-service.md#reset-and-recovery-time-availability--settled).
The [API publication lifecycle](api-publication.md#head-publication-lifecycle-and-stream-alignment--settled)
owns lifecycle-marker consumption and publication effects, while its
[reconstruction contract](api-publication.md#universal-api-reconstruction--settled)
owns the reaction to a reported gap. This document owns Supervisor's `reset`
call point, processor command ordering, and the session-owned marker worker.
`reset` returns after runtime replacement
and predecessor-runtime shutdown; processing never waits for construction or
publication completion.

When replacing a current processing session, Supervisor initiates its
consuming shutdown, creates the successor graph-update pair, and starts
`ApiService::reset` before awaiting the old session's completed join barrier.
Reset drops the predecessor receiver and thereby releases any accepted marker
delivery blocked on the old feed. Supervisor awaits both operations, retains
the fresh producer while resource generations are unavailable, and starts no
successor ProcessingSession until the predecessor is fully joined. This reset
is the sole ApiService session-supersession event. If recovery strength changes
before the successor starts, Supervisor repeats reset with another fresh pair
for the stronger mode and drops the unused producer. Startup with no
predecessor simply performs reset before constructing and starting the new
ProcessingSession.

For ordinary Resync, Supervisor calls `reset(Resync)` and then
constructs, installs, and starts a Resync ProcessingSession. After successful
reconciliation, ProcessingSession initializes BlockProcessor in PostSeal and
launches the complete component graph. If
reconciliation instead returns `RequireRebuild`, Supervisor completely shuts
down that Resync session and starts the distinct Rebuild attempt with another
`reset` call; no special API invalidation is required.

For Rebuild, Supervisor awaits `reset(Rebuild)`, then constructs, installs, and
awaits startup of a Rebuild ProcessingSession. A
Rebuild startup never returns `RequireRebuild`: it either returns `Started`,
returns `Failed` with the typed disposition that selects a fresh attempt,
replacement-generation wait, or Fatal handling, or returns `Cancelled` after
Supervisor has requested teardown. StorageService's
replacement gate, rather than `reset`,
excludes API database phases before `rebuild_from_pruning_point` changes data.
After component initialization and task launch, ProcessingSession permits no
Catchup until it
observes BlockProcessor's definitely committed `PpBoundarySealed` event and forwards it
to Supervisor.
For Genesis, BlockProcessor emits that milestone during its initial task startup
under its
[PP-boundary contract](block-processing.md#pp-boundary-phase-behavior--settled).
ProcessingSession handles it through the same forwarding path, including
Supervisor's `Rebuild -> Resync` downgrade.

`PpBoundarySealed` has no API database-generation or publication-construction
role. StorageService owns the replacement-generation lifecycle, and Supervisor
forwards its events independently. The replacement `Published` event may arrive
before Catchup; ApiService retains that generation while publication
construction remains idle. The API owner alone opens public database-backed
reads when the replacement graph publication becomes Active.

When the global Live conditions are satisfied, ProcessingSession sends the
processor Live commands, hands Live to its marker worker, and emits
`EnteredLive`. Supervisor does not produce the API marker.

## Resync block/VSPC pump — settled

The common pump holds a normalized GetBlocks page and one pending VSPC V2
response. It obtains both through the exact
[NodeService RPC contract](node-service.md#rpc-normalization), including the
pinned VSPC request arguments and advancing-cursor assumption. An empty V2
page is a pump/Catchup hint, not a VSPC change.
When NodeService rejects a VSPC response as malformed, ProcessingSession dispatches
nothing, does not advance the cursor, and follows the shared malformed
recovery-response policy above.

Both synthetic streams start from the committed `MaterializedSyncAnchor` sink:

- GetBlocks uses the sink hash as its inclusive `low_hash`, and NodeService
  strips that repeated anchor during normalization;
- VSPC V2 uses the same sink hash as its traversal start, which is excluded
  from the returned `added` path;
- immediately after fresh Genesis bootstrap the sink is Genesis, while a later
  Genesis-anchored run may start from a newer committed sink; and
- synthetic ORIGIN is never an RPC anchor.

```text
request VSPC V2 from current low_hash
determine its destination
dispatch GetBlocks blocks until that destination has been sent to BlockProcessor
pause the remaining page suffix
send the synthetic VspcChange to VspcProcessor
request the next VSPC response
resume the page suffix
```

"Sent" means accepted by the BlockProcessor channel, not committed. Processor
failures either directly request recovery or cascade into an unprocessable
VSPC backlog that requests recovery.

After NodeService completes every hash-observable continuity check, each
incremental VSPC request uses the preceding response destination as its
provisional next `low_hash`. Selected-parent path continuity is validated
later by the
[atomic VSPC transaction](storage.md#atomic-vspc-transaction--settled). Its
typed failure aborts the run and discards this in-memory cursor and every later
queued synthetic response. Only definitely committed transitions establish the
ordered, gapless synthetic VSPC stream.

Notifications go directly to processors; ProcessingSession never journals or
redispatches them.

### Entering recovery phases

Before starting a session:

1. disable/unsubscribe processing notifications;
2. ensure Supervisor has installed the fresh graph-update topology through
   `reset` and passed its producer through `ProcessingSession::new`;
3. construct the complete inert component graph, install the session in the
   `Active` slot, and begin polling `start` without yielding between
   installation and that first poll; and
4. await the startup outcome while continuing to service Supervisor-owned
   lifecycle inputs. `Started` proves that the complete component graph was
   initialized and launched before any synchronization or session-data
   producer. Neither Resync nor Rebuild starts publication construction before
   Catchup.

When Catchup eligibility is established:

1. reliably hand the Catchup command to the session's lifecycle-marker worker,
   without waiting for graph-update delivery;
2. send Catchup commands, including lower bounds, to both processors;
3. invoke the run's exact `ValidatedRpcClient` subscription activation with
   the fresh BlockProcessor and VspcProcessor notification senders and the
   current session's reliable fault endpoint as direct arguments.

The [NodeService activation contract](node-service.md#notificationrouter) owns
remote subscription starts, router enablement, subscription-state publication,
rollback, and callback handling during activation.

If activation returns the generation-preserving `SubscriptionControlFailed`,
ProcessingSession reports that fault with `Retry` and dispatches no Catchup
notification input. A generation-ending activation result follows the existing
generation-loss path.

Synthetic pumps continue until the [Live admission](#live-admission) predicate
is satisfied.

### Catchup trigger

Call the run's exact validated RPC generation's
`catchup_sink_sample()` before starting the GetBlocks scan. Use its returned
hash and DAA score as the initial `catchup_sink` marker and track that marker
through the ordered synthetic VSPC pump:

```text
Unknown -- marker equals the synthetic cursor or occurs in added --> Present
Present -- marker in a later removed --> Removed
```

Only `Present` can authorize Catchup. Cursor equality covers an already
synchronized marker that will not be repeated in `added`. `Removed`
invalidates the marker. An `Unknown` marker's absence from `removed` is not
evidence because it may have been reorged before the pump admitted it. The
VSPC RPC's removed suffix is complete even when its added path is batch
limited.

Hold a normalized GetBlocks page containing the marker before dispatch and
call `catchup_sink_sample()` again for the refresh. Use checked DAA-score
subtraction between the returned sample and the marker. Use
`catchup_max_daa_gap` from the run's exact validated `KgiConsensusParams`; the
[NodeService parameter contract](node-service.md#consensus-parameter-resolution)
owns its checked construction and admissibility.

If the marker is `Present`, the fresh score is not lower, and the gap is at
most the threshold, hand Catchup to the lifecycle-marker worker, queue both
processor Catchup commands, and complete subscription activation before
dispatching the entire held page under Catchup. The marker handoff does not
wait for delivery; the API-ingress ordering rule ensures every graph commit is
covered by either the later seed or the opened stream. If the gap is larger,
replace the marker with the fresh sink, reset it to `Unknown`, and remain in
Resync. Re-evaluate immediately when the replacement is already in the held
page. Otherwise continue scanning. Remember a marker already seen by GetBlocks
when its VSPC state has not caught up, and reconsider eligibility at a later
complete page boundary. A removed marker or decreasing score is replaced and
cannot authorize Catchup.

Failure of either sink-sample call applies its typed lifecycle disposition to
the complete recovery attempt. In particular, a failed refresh does not
dispatch the held GetBlocks page, enter Catchup, or replace the marker.
Malformed samples follow the shared malformed recovery-input policy; transport
or validated-generation loss retries the whole attempt while retaining the
current recovery obligation, and expected teardown cancellation is not a
fault.

The rolling marker is the primary path. If it has not authorized Catchup,
retain three independent fallbacks:

```text
the normalized GetBlocks page's global maximum ConsensusOrder is not final
OR
the normalized GetBlocks page contains fewer than three blocks
OR
the VSPC V2 page is empty
```

A stable sink-reaching page with appended anticone leaves the sink maximum
before the final block. Under the `L + 1` GetBlocks core budget, a below-sink
capacity stop has at least three normalized blocks, so `< 3` is a one-way
sink-reaching proof. Evaluate these predicates on the complete page and enter
Catchup before dispatching it.

An empty VSPC V2 page enters Catchup without moving its cursor and records a
monotonic next-poll deadline at its acceptance time plus the exact
`target_time_per_block_ms` retained by the run's validated RPC generation. The
retained GetBlocks page continues dispatching normally. Bounded-channel
backpressure may delay that dispatch, and block and VSPC notifications and
both processors remain active throughout the interval.

An **idle Catchup session** is a session in Catchup whose synchronization pump
has accepted an empty VSPC V2 response without advancing its VSPC cursor, has
completely dispatched its retained GetBlocks page, retains no pending VSPC
response or destination and no other immediately dispatchable synthetic work,
but has not satisfied Live eligibility. This term describes the pump state;
it does not mean that notification routing or either processor is idle.

When the session becomes an idle Catchup session, it requests no further
GetBlocks page and waits until the recorded deadline. At the deadline it first
re-evaluates Live eligibility. If Live is eligible, it discards the deadline
and enters Live without another VSPC request. Otherwise it requeries VSPC from
the unchanged cursor and resumes the ordinary VSPC and GetBlocks sequence. If
dispatch of the retained page consumed the interval, this re-evaluation and,
when still required, the VSPC request occur immediately after dispatch. A
repeated empty response records a new deadline from that response's own
acceptance time. A nonempty response supersedes the prior empty-response
state. Session cancellation interrupts the wait and issues no further RPC.

A short nonempty page is not a fallback. The rolling marker is the normal path
and these fallbacks cover an exceptional failure to transition through it. A
material omission exposed under strict pre-Catchup processing uses the
existing `Require(Resync)` fault path. The synthetic pump continues through
Catchup and observes later reorgs.
ProcessingSession must have
observed BlockProcessor's definitely committed `PpBoundarySealed` event before
the primary path or a fallback can enter Catchup. Eligibility while still
PreSeal fails the current recovery.
Resync starts PostSeal only after reconciliation.

### Late notification filtering

Transport delivery cannot reliably distinguish a late message after
unsubscribe from an early message after resubscribe. Processor-local state and
objective session bounds therefore govern admission.

Successful preparation initializes processor-local state and closed
notification gates.
Catchup supplies the objective block and VSPC lower bounds derived from the
current session anchors. Their exact filtering and credit rules belong to
[block-processing.md](block-processing.md#catchup-filtering-and-overlap) and
[vspc-processing.md](vspc-processing.md#catchup-filtering-crossing-and-overlap--settled).

## Catchup overlap and transition to Live — settled

Each processor owns an `AtomicBool` overlap flag shared read-only with the
session coordinator. Successful preparation initializes it to false and Catchup begins
measurement. ProcessingSession reads
both flags only at a fully dispatched GetBlocks-page boundary.

### Blocks

BlockProcessor owns source accounting, late filtering, overlap proof, and the
rule that valid orphans do not prevent Live; see
[block-processing.md](block-processing.md#catchup-filtering-and-overlap).

ProcessingSession owns an exact Catchup-only `catchup_sent` set. Initialize it on
Catchup, insert a hash only after successful synthetic-channel enqueue, and
filter later synthetic repeats before dispatch without granting overlap
credit. Clear it on successful global Live entry or session shutdown.
A returned GetBlocks page must be fully dispatched before ProcessingSession
observes overlap or abandons its suffix.

### VSPC

VspcProcessor owns synthetic priority, notification retention, lower-bound
filtering, structural crossing, overlap proof, and its component-local Live
behavior; see
[vspc-processing.md](vspc-processing.md#catchup-filtering-crossing-and-overlap--settled)
and [vspc-processing.md](vspc-processing.md#component-local-live-transition--settled).
ProcessingSession only decides when to end synthetic production and enqueue that
component's Live command.

### Live admission

At a fully dispatched GetBlocks-page boundary:

```text
PostSeal == true
&& block_overlap == true
&& vspc_overlap == true
```

is the complete Live-admission predicate. It proves that both synthetic streams
have converged with their active notification streams at a complete GetBlocks
page boundary. It does not certify that KGI has copied the node's entire
retained body DAG or that no callback was dropped during subscription
activation.

When the predicate becomes true, every graph update causally establishing it
has already completed its offer. The Catchup marker may already have opened
the producer gate, or it may still be accepted in the marker-worker FIFO. In
the latter case those completed offers were suppressed before the publication
cut and will be covered by its later seed. Perform the transition in order:

1. stop issuing synthetic RPC requests and stop/join both synthetic producers;
2. successfully enqueue VspcProcessor's existing Live command;
3. successfully enqueue BlockProcessor's existing Live command;
4. reliably hand Live to the session's lifecycle-marker worker; and
5. emit `EnteredLive`.

The marker worker may still be waiting for graph-update-channel capacity when
`EnteredLive` is emitted. Its FIFO nevertheless preserves Catchup before Live,
and every causal update establishing Live was offered before the marker command.
`EnteredLive` remains the Supervisor milestone for recovery intent and retry
state; it has no API-marker role.

VspcProcessor's reaction and readiness behavior are defined in its focused
contract. BlockProcessor retains valid queued and orphan work. `EnteredLive`
does not mean either processor's queues or dependency state are empty.

#### Recovery scope and omitted body tips

KGI v2's required graph is observation-based and is not a complete snapshot of
the node's retained body DAG. The exact upstream stale-tip enumeration behavior
is owned as an
[accepted unverified risk](verification.md#accepted-unverified-upstream-risk-stale-tip-enumeration)
by the verification policy; Live admission does not depend on its outcome.

A retained node block is outside KGI's required graph unless it is observed
through a normal KGI input: GetBlocks, an Enabled BlockAdded notification,
dependency resolution for an admitted block, or VSPC chain membership. KGI
does not claim body-DAG snapshot completeness.

If an earlier omitted block later becomes required, the existing mechanisms
apply: BlockProcessor dependency resolution obtains missing ancestry;
resolver-confirmed unavailability requests Rebuild; a nonmaterialized VSPC
chain member requests Rebuild; and ordinary processing or transport invariant
failures request their settled recovery disposition. Live admission relies on
those mechanisms when an earlier omission becomes relevant.

Normal processor and stream invariants remain active in Live and request their
settled recovery dispositions when violated.

## Teardown and delivery semantics — settled

### Termination-triggered global shutdown — settled

Supervisor implements the
[`Shutdown`](overview.md#process-termination-signal-adapter--settled) target
contract and owns the single `Signals<Supervisor>` registration. Signal
installation completes before Supervisor permits managed components to enter
their running state; an installation panic therefore prevents any managed
component from entering Running.
The synchronous `Shutdown::shutdown` entry point performs no teardown work in
the signal callback. It submits the existing idempotent terminal-shutdown
trigger and returns. Supervisor consumes that trigger through its ordinary
lifecycle processing and enters terminal shutdown exactly once, even if
another cause or the second signal has already requested it. Supervisor never
forwards the signal registration to a service, processor, or worker.

The first signal therefore invokes the global shutdown sequence below rather
than defining another teardown path. Further signals follow the
[adapter-owned policy](overview.md#process-termination-signal-adapter--settled).
If the shutdown barriers complete, the process returns normally.

ProcessingSession's consuming `shutdown` performs this barrier in order:

1. close local routing gates and disable notifications, which removes every
   session endpoint from NotificationRouter;
2. request cancellation of and join active synchronization work under the
   applicable operation-owned completion and already-produced RPC
   fault-delivery rules;
3. clear session-local buffers;
4. if component tasks were launched, send terminal `Shutdown` to both
   processors; otherwise drop the complete inert component graph;
5. await every launched processor acknowledgement, including its
   teardown-barrier descendants, then close and join ProcessingSession's marker
   worker; the concurrent ApiService reset or shutdown drops the old graph
   receiver if an accepted lossless marker has not completed;
6. release every processing-session clone of the validated RPC and DB handles;
7. drop the remaining session-owned channels and state; and
8. complete the barrier, after which Supervisor publishes `Idle` unless it is
   terminating.

If `start` is pending when replacement or terminal shutdown is requested,
Supervisor keeps the session in `Active`, signals startup cancellation, and
continues polling `start` to an outcome before invoking `shutdown(self)`.
Preparation awaiting Rebuild setup passes that signal to Storage and may
return `Cancelled` promptly when Storage proves that no replacement
transaction began. If the storage-owned transaction boundary has already been
crossed, `start` remains pending until that operation completes under the
[replacement contract](storage.md#api-read-exclusion-during-database-replacement--settled).
A successful `Rebuilt(anchor)` returned after cancellation activates no
processor and produces `Cancelled`; an operation error retains its typed
`Failed` disposition. Supervisor remains responsive while polling this
completion. Only then does it atomically move the session to `Stopping` and
invoke the consuming `shutdown` barrier.

Supervisor atomically replaces `Active(session)` with
`Stopping(session.shutdown())`; the slot then prevents another control path
from addressing the retiring session. Supervisor polls that consuming future
as the sole retiring-session authority and starts no successor until the
barrier completes and changes the slot to `Empty`.

If step 1 returns `GenerationLost` under the NodeService-owned
[subscription contract](node-service.md#notificationrouter), the local
notification cutoff is complete, so ProcessingSession continues the remaining
barrier. During ordinary operation the resulting fault and `RpcRetired` event
coalesce under the exact-generation rule; during terminal shutdown the event
is drained and discarded and no recovery starts.

The owning services may retain their validated generations after session
shutdown and Supervisor may pass those same still-valid generations to a
later session.
For global shutdown, Supervisor first enters terminal shutdown and starts no
new recovery attempt. It signals graceful shutdown to its Axum server task,
which stops accepting new connections while allowing existing connections to
remain available for ApiService's final SSE delivery. Supervisor then starts
`ApiService::shutdown`. If the session slot is `Active` with a pending startup
barrier, it signals cancellation and continues polling that barrier before
changing the slot to `Stopping`; otherwise an `Active` slot changes directly
to `Stopping`. If already `Stopping`, Supervisor continues polling that
existing future; if `Empty`, no processing barrier exists. Startup completion,
the processing barrier, the API barrier, and the Axum task are polled
concurrently wherever they coexist. Supervisor awaits all applicable barriers
before calling
`NodeService::shutdown` and
then `StorageService::shutdown`. This releases every processing and API client
before their owning services stop and keeps StorageService last. Existing
non-API static responses may complete through Axum's graceful server shutdown;
ApiService's own request guards prove completion of API responses and SSE
connections. Supervisor continues draining each reliable service-event stream
until its owning service completes shutdown. After entering terminal shutdown
it discards those events instead of retaining a generation, starting recovery,
or forwarding a new API generation. Closure of a service-event path after that
service's completed shutdown is expected termination rather than a fault.

The ordering above makes cancellation of a validated RPC generation
teardown-local: every processor and resolver task has already stopped before
`NodeService::shutdown` can cancel that generation. Processor-owned
cancellation used to stop an in-flight RPC future during its own shutdown emits
no upward fault. If `NodeError::Cancelled` nevertheless completes an RPC while
BlockProcessor or VspcProcessor is still active, the service/session ordering
has been violated. The processor reports `Fatal` with
`Ownership(ManagedComponentUnavailable)`; it must not silently retain work,
translate the result to `SessionDataEndpointLost`, retry the RPC, or infer a
recovery mode.

Dropping the graph-update receiver during this coordinated barrier unblocks a
marker worker awaiting lossless delivery. Resulting producer closure is
expected teardown cancellation rather than a processing fault. ApiService owns
the local effects and completion semantics of its
[shutdown barrier](api-service.md#apiservice-shutdown--settled); processor-specific
draining duties remain in their focused documents.

KGI applies no automatic shutdown timeout and performs no time-triggered
escalation. Supervisor waits for the shutdown barriers to complete unless the
process is terminated externally or the signal adapter applies its
[count-based operator escalation](overview.md#process-termination-signal-adapter--settled).

The graph-update path is deliberately separate. The
[API ingress contract](api-ingress.md#in-process-graph-update-feed--settled)
owns gap reporting, and the
[API publication reconstruction contract](api-publication.md#universal-api-reconstruction--settled)
owns rebuilding the API image without interrupting processing.
