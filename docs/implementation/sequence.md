# KGI v2 implementation sequence

Status: planning only. This is a non-normative execution plan; the focused
documents named by the [architecture index](../architecture/README.md) and later
accepted ADRs govern behavior.

## Entry gate

The architecture bootstrap, reconciliation, focused-document extraction, and
losslessness reviews are resolved. Production implementation may begin from a
committed revision containing the authority cutover. Implementation records
that baseline revision in `docs/implementation/status.md` before its first
production change.

Open architecture requirements still block their dependent implementation;
they do not reinstate a repository-wide implementation hold.

## Immediate implementation tranche

The first reviewable production increment is the shared model plus one complete
session-scoped graph-update ingress. It establishes a real cross-crate contract
used by processing and ApiService without depending on node connectivity,
PostgreSQL, HTTP, or the imported Web application.

Execute it as these small, ordered changes:

1. Record only the deferred choices needed by this tranche: the initial
   `kgi-model` and `kgi-api-ingress` module boundaries, the exact pinned
   rusty-kaspa crates used for hash and work values, Tokio channel primitives,
   the gap-generation/wakeup primitive, and error-library conventions. Keep
   the PostgreSQL and replacement-gate choices for the first storage change.
2. Implement the shared domain values and graph-update payloads in
   `kgi-model`, including identity, coordinate, score-range, consensus-order,
   VSPC, recovery/fault, status, and committed-update values required by the
   ingress boundary. Add focused tests for value invariants and recovery-mode
   ordering rather than tests that only mirror derives.
3. Implement `kgi-api-ingress` as the complete bounded session capability:
   channel construction, cloneable producer, single receiver, shared gate,
   coalescing gap observation, ordinary nonblocking offers, and lossless
   lifecycle-marker delivery. Exercise concurrent gate ordering, `AwaitingCatchup`
   suppression, full-channel gaps, closure, marker ordering, and wakeup
   coalescing with deterministic tests.
4. Run formatting, workspace unit and integration tests through Nextest,
   Cargo doctests, Clippy with warnings denied, and the Web build/test baseline.
   Update `status.md` with the durable choices and exact completed scope, then
   submit this increment for review before adding worker or API consumers.

After that increment, proceed in this order:

1. implement `kgi-core` configuration values and signal handling, then the
   top-crate configuration resolver and command entry;
2. implement NodeService normalization and validated-generation lifecycle
   against the accepted pinned upstream evidence;
3. select and record the PostgreSQL stack, then implement StorageService
   bootstrap, schema lifecycle, ownership lock, and validated processing/API
   generations; and
4. continue with persistence transactions and workers under the sequence
   below.

The first tranche deliberately avoids placeholder service APIs and broad mock
frameworks. Add a public component surface when its owning behavior is
implemented and can be verified end to end at the narrowest useful level.

## Completed implementation milestones

The first five rows are retained as historical implementation milestones. They
predate the reviewable-increment rule below and summarize work already merged;
they do not define future PR boundaries.

| Milestone | Work and prerequisite | Completion evidence |
|---|---|---|
| 1. Pin interfaces and test references | Create the settled [crate, repository, and bundle structure](../architecture/overview.md#repository-web-build-and-release-structure--settled), including the top `kgi` composition crate, `kgi-core` with its signal adapter based on rusty-kaspa `core/src/signals.rs`, storage-owned migration location, Web workspace, and `xtask` tooling. Resolve the PostgreSQL client, migration framework, concrete SQL types, and internal module boundaries in the [deferred decision register](../decisions/deferred.md). Pin dependency and reference revisions and run the [PUAR](../architecture/verification.md#pinned-upstream-assumption-review-policy). Establish Go KGI parity fixtures, PostgreSQL integration setup, and browser graph fixtures. Define shared types, internal worker commands, bounded data-channel contracts, graph-update payloads and gap signaling, concrete error types, and the Supervisor-facing component methods. | A buildable workspace, reproducible empty release bundle, the dated PUAR report, tests of KGI-owned interface behavior, and recorded implementation choices. |
| 2. Build validated capabilities | Implement `NodeService`, one-connection `ValidatedRpcClient`, the ordered `NodeServiceEvent` stream, RPC validation/normalization, and all-or-nothing notification routing. Implement `StorageService`, schema/network validation, processing and API validated DB generations, the ordered `StorageServiceEvent` stream, migrations, and transaction/cache publication rules. These can advance independently once milestone 1 interfaces are stable. | Connection-generation, ordered publication/retirement, stale-event suppression, network/schema rejection, IBD, subscription failure, GetBlocks normalization, and ambiguous DB commit tests. |
| 3. Implement persistence invariants | Add identity/materiality lookup, ordered hash interning, transactional block materialization and coordinate allocation, PP rebuild transaction, committed VSPC sink derivation, atomic VSPC coloring and final level DAA scores. Keep ordinary orphans in memory and boundary identities permanent. | PostgreSQL tests for PP `(1,0)`, anticone levels, strict versus PreSeal references, dedup, no boundary promotion, VSPC reorgs, and crash/ambiguous seal outcomes. |
| 4. Establish database replacement safety | Implement the autonomously reconnecting read-only API pool, the API variants of StorageService's ordered generation stream, shared/exclusive replacement gate, generation retirement, and bounded database-phase cancellation/drain. Prove an old detached projection or clean 503 outcome for Rebuild races, including the chosen PostgreSQL clear strategy. Keep public Rebuild historical reads closed until an aligned replacement becomes Active; leave them available for Resync. | PostgreSQL race tests for concurrent API database phases, rebuild, independent API-pool reconnection, ordered generation events, and any `TRUNCATE` behavior; bounded gate completion. This milestone must pass before enabling a runnable rebuild. |
| 5. Build processor workers | Implement OrphanManager and DependencyResolver, then BlockProcessor's priority, gates, and materialization path. Implement VspcProcessor's pending indexes, source/destination continuity, phase-specific pruning and overlap. Give every processing session a fresh ordered graph-update ingress with its settled producer gate; preserve block-before-`PersistedBlock` order and report nonblocking delivery gaps. | Worker tests for topology, cancellation races, priorities, pre-Catchup suppression, full versus closed channels, gap signaling, causal processor milestones, absence of an API marker at PP sealing, PreSeal seal transition, VSPC sequencing, and duplicate detection. |

## Remaining reviewable increments

Beginning with increment 6, one numbered increment is exactly one pull request.
An increment may contain multiple ordered commits and its review corrections,
but it must not share a PR with an adjacent increment. Do not begin the next
increment until the current PR is merged and the next branch is based on the
updated main branch. If implementation exposes a missing architecture decision,
resolve and commit that prerequisite before resuming the affected increment;
do not enlarge the PR silently. Any future regrouping requires updating this
sequence first.

Operational observation is part of the definition of done for every
production increment from increment 22 onward. Each increment applies the
applicable focused owner and verification baseline to behavior it introduces
or materially changes. That work stays in the cohesive production commit
rather than being split into observability-only micro-commits. Increment 24
initializes the retained logging backend and audits and retrofits the
production paths merged through increment 21. Increment 30 performs the final
cross-component audit; it is not the first point at which earlier components
receive operational records. Rust increments follow the
[overview-owned process-logging contract](../architecture/overview.md#deployment-and-logging--settled);
Web increments follow the
[browser-side observability contract](../architecture/web.md#operational-observation--settled).

The former broad Step 6 is now increments 6–20, former Step 7 is increments
21–25, and former Step 8 is increments 26–30. Increments 6–21 are complete;
the active production work is increment 22, without an additional nesting
level.

| Increment / PR | Isolated production scope | Completion evidence |
|---|---|---|
| 6. Canonical graph model | Complete the pure `kgi-api-model` graph values, seeded and extracted views, Head and Fixed mutation, delta application and composition, and level-scoped history. Add no publication, database, cache, encoding, router, or SSE runtime. | Focused graph-model tests for every mutation, extraction, composition, and history contract, followed by the full Rust validation suite. |
| 7. API graph projection reads | Add the API-owned seed request/result values needed by Storage and implement `ValidatedApiDbClient::load_graph_view_seed` plus the indexed historical anchor reads. Keep all SQL, snapshot, generation-loss, and projection-coherence behavior in `kgi-storage`; add no publication worker or HTTP path. | PostgreSQL tests for Head and every anchored seed, stable-snapshot consistency, crossing edges and external levels, DAA floor/tie behavior, normal misses, incoherent projection, cancellation, and exact API-generation loss. |
| 8. Publication state and mutation kernel | Implement `GraphPublication` state, writer serialization, atomic view/history advancement, immutable captures, lifecycle transitions, and projection-failure detection in `kgi-api-core`. Do not yet construct publications from Storage or expose request serving. | Deterministic writer-gate and atomic-core tests for state ordering, cancellation, no-effect updates, capture coherence, pruning-safe history handles, and failure isolation. |
| 9. Graph wire values and codec | Add the remaining public protocol values and the DTO conversion/serialization boundary, including response-local hash dictionaries, decimal-string integers, delta-entry projection, common errors, status DTOs, and semantic ETag inputs. Reuse the seed and anchor values introduced by increment 7. Keep scheduling, gzip execution, cache retention, and HTTP routing out of this PR. | Codec and schema tests covering every DTO variant, exact null/discriminator rules, dictionary reuse, unordered traversal equivalence, omitted wire removals, full-width integers, colors, and safe errors. |
| 10. Encoding scheduler and response cache | Implement the bounded blocking encoding scheduler, JSON size enforcement and gzip execution, publication-local single-flight cache foundation, explicit Head tiers, source-keyed delta entries, weak insertion, and tracked cache-job completion. The later protocol redesign is adapted in increments 15–16. | Deterministic queue, priority, cancellation, timestamp-age recapture, exact-tier selection, single-flight, weak-cache, shared-body, size-limit, gzip-failure, and scheduler-shutdown tests. |
| 11. SSE client registry and mailboxes | Implement the publication-local client registry and bounded ordered mailbox independently of Axum transport. Cover registration, lifecycle messages, graph-wakeup scheduling and coalescing, completion-time rearming, replacement, disconnect, and slow-client removal. | Race tests for atomic required batches, state-before-wakeup ordering, Head/rearm linearization, stale registrations, replacement sequences, queue bounds, and closure. |
| 12. API database binding | Implement `ApiDbState`, ordered exact-generation updates, public-read admission, construction-side waiting, Rebuild gating, and terminal stop behavior. Do not add seed construction or public request handlers. | Tests for stale and repeated events, invalid handles, waiting and wakeup, Rebuild disable/reopen authority, generation turnover, and stop/update races. |
| 13. Publication runtime | First adapt the existing graph-update ingress and processing producer to the Catchup-triggered publication contract, then implement the session-bound `PublicationRuntime`: AwaitingCatchup handling, Catchup-triggered database seeding, staging, dual-cut alignment, immediate installation, gap reconstruction, projection-failure reconstruction, quiescent receiver closure, and its completed shutdown barrier. | Focused ingress and processor tests for the Catchup gate and marker-ownership refactor, followed by deterministic runtime state-machine tests for every construction state, both alignment cuts, idle-source waits, overflow and gap cuts, sticky Live, installation supersession, database failure classes, worker failure, and cancellation with no surviving task. |
| 14. ApiService lifecycle and publication installation | Implement ApiService's event path, runtime generation fence, reset/current-publication slots, publication installation, cancellation roots, status aggregation, and terminal service barrier. This PR integrates increments 8–13 but adds no Axum router. | Control-level tests for Resync/Rebuild reset, predecessor overlap and join, superseded installation, publication replacement, database-read reopening, unexpected worker failure, shutdown from every runtime state, task/resource release, and idempotence. |
| 15. Atomic history and replay-floor foundation | Adapt retained history to atomic one-revision entries, cumulative byte estimates, replayability classification, and the history-owned replay floor. Integrate publication-time classification and the synchronized cache invalidation plus final-admission ordering required when that floor advances. Add no logical Head or delta request operation. | Graph-model and publication-kernel tests for atomic append and range budgeting, cumulative overflow, append-time replay barriers, monotonic floor advancement, cache invalidation, detached-job completion races, and both orders of final admission versus floor advancement. |
| 16. Response-cache and encoding kernels | Adapt the Increment 10 cache and encoding infrastructure without adding logical request outcomes: exact configured Head-tier slots, source-ordered `DeltaCache`, removal of destination heat and target-level indexes, query-driven age-pruning primitives, source-serialized fixed-target jobs, pre-election fitting-target classification, and canonical-delta encoding that logs and accepts an invariant-threshold overrun. | Kernel tests for exact-tier operations, ordered-prefix pruning with equal timestamps, source single-flight and enlargement, pre-election sizing inputs, completed-value reclassification, cache invalidation, estimator conservatism and estimate-versus-actual measurements, diagnostic overrun acceptance, weak insertion, cancellation, and shutdown. |
| 17. In-memory Head snapshot and level operations | Implement logical Head snapshot construction and retained Head-level lookup over one captured publication. Apply exact-tier selection, 90-second publication-time eligibility, completion-time recapture, weak ETags, replay-floor admission, and all-or-nothing level lookup. Keep canonical delta selection, transport parsing, and Axum response delivery out of this PR. | Operation tests for every target depth and selected tier, eligible hits, on-demand construction, obsolete removal and recapture, no larger-tier reuse, ETags and `304`, replay-floor races, Stale snapshots, all-or-nothing levels, publication mismatch, and request-local failures. |
| 18. Canonical delta operation | Implement the complete logical canonical-delta operation: dyadic target selection, atomic-history budgeting, five-minute source-age policy, source-job joining and enlargement, soft-estimate descent, cached batch construction, typed outcomes, continuation, and SSE registration completion and rearming. Store one mutable ApiService-wide active interval initialized from `INITIAL_ADAPTIVE_DELTA_INTERVAL = 4`; every decision reads its current value, while production performs no later update until the adaptive controller is settled. Keep transport parsing and Axum response delivery out of this PR. | Operation tests for every dyadic boundary and active interval, cache hits and age pruning, serialized enlargement, size-limited reuse, Complete/Prefix/UpToDate/fresh-view outcomes, Stale catch-up, HTTP-only continuation, registration disappearance, rearming races, and upward/downward interval changes without rescheduling existing registrations. |
| 19. Anchored windows, status, and API admission | Implement Head-first anchored-window resolution with database fallback, detached historical projections, status composition, the independent Head/historical/status admission lanes, database-read permits and timeouts, and request-owned resource accounting. | Tests for all anchors and misses, immutable-source selection, DB/gate races, detached-resource lifetime, status independence, lane saturation, query timeout, and no partial graph. |
| 20. HTTP and SSE transport | Implement the `kgi-api-core` Axum router, strict request parsing, HTTP outcome/header mapping, gzip requirements, the reusable HTTP/1.1 connection-delivery adapter, SSE connection tasks, API fallback, and method handling over the completed logical operations. | Router-level tests for every route and method plus real loopback HTTP/1.1 tests for socket-flush completion, stopped-reader timeout, connection abort, SSE backpressure, exact guard release, malformed input precedence, headers/errors/cache policy, conditional requests, SSE framing/replacement/slow clients, committed-response failure, middleware isolation, and router shutdown. |
| 21. ProcessingSession construction and preparation | Implement the non-reusable session owner, inert actor-tree and lifecycle-marker-worker construction, Resync and cancellation-aware Rebuild preparation, processor initialization/launch, startup outcomes and cancellation, and consuming actor-tree shutdown. Recover the removed marker-worker primitive from pre-refactor commit `1a7fd26`, then adapt its ownership and first marker to the settled ProcessingSession contract. Do not yet add the synchronization pump or Supervisor. | Session and Storage-operation tests for both preparation modes and all typed outcomes, threshold construction, exact generation retention/release, cancellation throughout Rebuild setup and across the transaction boundary, post-start authoritative completion, partial-launch cleanup, no marker before Catchup, and complete descendant joining. |
| 22. ProcessingSession synchronization and Live transition | Add the common GetBlocks/VSPC pump, rolling Catchup trigger and fallbacks, Catchup marker handoff, notification activation, synthetic dispatch, Catchup accounting, overlap admission, producer shutdown, ordered processor and marker-worker Live commands, `EnteredLive`, and apply the process-logging contract to the added behavior. | Deterministic pump tests for page/cursor order, held-page behavior, marker refresh, all fallbacks, Catchup marker/open ordering without delivery acknowledgement, malformed and cancelled RPC outcomes, cross-page deduplication, overlap at complete page boundaries, asynchronous Live delivery, abandonment of synthetic work at Live, and the applicable operational-logging verification. |
| 23. Supervisor recovery orchestration | Implement service-event resource binding, exact-generation retirement coalescence, fault/recovery policy and backoff, session slot transitions, API DB event forwarding, per-attempt ingress/reset, milestone handling, retry/Fatal behavior, and status publication. | End-to-end orchestration tests for startup, Resync-to-Rebuild replacement, stronger intent, malformed-input budget, persistence and ownership faults, stale service events, API forwarding, same-generation reuse, and no cross-session state. |
| 24. Logging initialization, observability retrofit, and administrative command | Initialize the retained rusty-kaspa-derived console/file logging after validated configuration; audit and retrofit the production paths merged through increment 21 against the process-logging contract; and implement the complete one-shot database reinitialization dispatch and exit behavior. Preserve validation-before-effects; leave ordinary service dispatch to increment 25 rather than adding a placeholder composition path. | Command-level tests for help/version, logging modes and failure, administrative success and failure exits, startup ordering, and absence of every long-lived component in the one-shot command, plus the operational-logging verification applicable to the retrofit. |
| 25. Service and HTTP composition with global shutdown | Implement ordinary service dispatch; compose the long-lived service `Arc`s, Supervisor, HTTP/1.1 listener, API router, runtime Web configuration and static files; install the `kgi-api-core` connection adapter and Supervisor-owned signal adapter; run Axum; and implement the complete concurrent global shutdown order. | Integration and subprocess tests for startup ordering, HTTP/1.1-only serving, API/static fallback isolation, runtime configuration and assets, service rejection, Axum failure, first/second/third signals, session/API/server concurrency, event draining, and final NodeService-then-StorageService shutdown. |
| 26. Web protocol boundary and runtime configuration | Replace the imported v1 transport types with strict v2 DTO decoding, decimal-string `bigint` values, response-local hash resolution, API error handling, publication headers, and `/kgi-config.json` plus explorer-template behavior. Do not yet implement live replay or change graph presentation policy. | Vitest coverage for every DTO/error variant, malformed payload rejection, full-width values, colors, dictionaries, runtime-config caching/failures, and safe explorer expansion. |
| 27. Web update acquisition and replay | Implement SSE registration/state/wakeup handling, single in-flight delta acquisition, continuation behavior, bounded batch admission, publication-local replay timing, cursor separation, fresh-view recovery, replacement, reconnect, and cancellation. | Deterministic Vitest and fixture-server tests for ordered batches, queue bounds, replay pacing/acceleration, stale completion, identifier races, transport failure, malformed batches, every fresh-view reason under both view policies, same-publication replay barriers, recovery races, and publication replacement. |
| 28. Web Head and Fixed graph behavior | Adapt the retained UI and visualization model to hash identity, Head snapshot trimming, canonical delta application, fixed-window filtering and freeze, missing-level lookup, DAA focus, Genesis recognition, explicit refresh, and external explorer presentation. | Graph-state unit tests plus Playwright flows for Head follow, fixed retention/freeze, crossing edges, level enrichment, DAA anchors, selection/navigation, canvas startup, and publication replacement. |
| 29. Deployment and release artifacts | Complete the conventional and Docker layouts, runtime log directories, systemd and Compose examples, static-asset cache behavior, and atomic `xtask` bundle/container construction against the composed binary and Web build. | Reproducible bundle and image checks, matching binary/assets and provenance, missing-root failure, unprivileged/read-only deployment, writable logs, direct signal delivery, and atomic failure cleanup. |
| 30. Full-stack acceptance | Add only the remaining cross-component fixtures and acceptance coverage needed to prove the focused verification contract across node RPC, PostgreSQL, recovery, API/Web, packaging, logging, and resource isolation; update implementation status with the final evidence. | Full Rust, PostgreSQL, Vitest, deterministic and complete-stack Playwright, parity, packaging, shutdown, and load/isolation suites pass from a clean checkout. |

### Active increment 22: ProcessingSession synchronization and Live transition

Increment 22 is exactly one reviewable PR. It completes synchronization inside
the non-reusable `ProcessingSession` implemented by increment 21. The focused
[processing lifecycle](../architecture/processing-lifecycle.md),
[block processor](../architecture/block-processing.md),
[VSPC processor](../architecture/vspc-processing.md),
[graph ingress](../architecture/api-ingress.md),
[NodeService](../architecture/node-service.md), and
[verification](../architecture/verification.md) documents remain the sole
owners of the behavior; this plan records only its implementation order.

Use three cohesive production commits. Keep the pump state machine and each
transition with its focused tests, and do not add temporary abstractions merely
to split the implementation into smaller commits.

1. Add the synchronization child and complete common pump kernel in the private
   `processing_session` module.

   - Extend `SessionRpc` with the already normalized `catchup_sink_sample`,
     `get_blocks`, `virtual_chain_from`, and notification-activation operations.
     Production delegates to the exact session `Arc<ValidatedRpcClient>`;
     focused tests extend the existing static mock rather than adding a public
     mock API, boxed futures, or another response normalizer.
   - Construct the synchronization child inertly with the complete session
     graph and launch it only after both processors and the marker worker have
     started successfully. Give it explicit cancellation, completion, and
     consuming join ownership, including any internal RPC producer tasks.
   - Retain the initial `MaterializedSyncAnchor`, independent GetBlocks and VSPC
     cursors, one held GetBlocks page, and at most one pending normalized
     `VspcChange`. Use front-removable page storage so dispatching a prefix does
     not copy or shift the retained suffix.
   - Implement the common sequence: request VSPC from the current low hash,
     obtain or retain the applicable GetBlocks page, enqueue blocks through the
     VSPC destination, enqueue that VSPC change, advance its provisional cursor,
     and only then resume the retained page suffix. Bounded-channel acceptance,
     rather than processor persistence, establishes synthetic dispatch.
   - Obtain the initial Catchup sink sample before scanning and track its
     ordered VSPC evidence with a private `Unknown`, `Present`, or `Removed`
     state. Hold a page containing the marker before dispatch, refresh the
     sample, use checked DAA-gap comparison, and immediately reconsider a
     replacement marker already present in the held page. Keep all three
     complete-page fallbacks independent of the rolling-marker path.
   - Verify exact RPC and enqueue order, normalized anchor handling, multi-page
     cursor progression, VSPC destinations within held pages, suffix retention,
     empty VSPC results and the owner-defined idle-Catchup polling deadline,
     marker presence and removal, decreasing and excessive DAA gaps, immediate
     replacement reevaluation, each fallback independently, malformed and
     opaque RPC results, cancellation, generation loss, channel closure, and
     cleanup of every in-flight operation. Retain the exact validated target
     block interval in the RPC generation and use the shared timing abstraction
     for deterministic deadline verification.
   - Apply the
     [process-logging contract](../architecture/overview.md#deployment-and-logging--settled)
     to synchronization-child lifecycle and page boundaries and satisfy its
     [verification baseline](../architecture/verification.md#resource-isolation-and-performance).

2. Integrate the Catchup transition, notification activation, and Catchup
   dispatch into `ProcessingSession`.

   - Keep trigger selection in synchronization and lifecycle handoff in the
     session owner. A Rebuild session retains its PP-boundary milestone and
     cannot admit Catchup before PostSeal; a successfully prepared Resync
     session begins with that prerequisite satisfied.
   - On an accepted trigger, hand Catchup to `LifecycleMarker` without awaiting
     graph delivery, send the existing VSPC and block Catchup commands with the
     exact anchor-derived lower bounds, and then call
     `activate_notifications`. Supply the processors' bounded notification
     senders and a fresh reliable session fault sender directly through
     `NotificationChannels` on the exact RPC generation.
   - Resume held-page synthetic dispatch only after activation succeeds. Extend
     the session observation loop with notification faults and synchronization
     completion while retaining the existing processor and marker-worker fault
     paths. Preserve typed NodeService outcomes and never classify behavior by
     parsing diagnostics.
   - Initialize one exact Catchup-only `HashSet<BlockHash>`. Insert a block hash
     only after its synthetic channel enqueue succeeds, suppress later
     synthetic repeats across page boundaries without granting overlap credit,
     and clear the set on successful Live entry or session shutdown.
   - Verify the exact marker, processor, activation, and dispatch order without
     marker-delivery acknowledgement; both PostSeal cases; exact lower bounds;
     activation success, rollback-complete subscription failure, and
     generation-ending failure; notification fault delivery; absence of
     premature held-page dispatch; retry after failed enqueue; cross-page
     repeat filtering; graph-receiver closure; and shutdown during every
     handoff await.

3. Complete Live admission and terminal synchronization ownership.

   - Retain clones of the processors' existing overlap handles within the
     synchronization child. Read them only after the current GetBlocks page is
     fully dispatched and while the session is PostSeal. A partial page,
     pending VSPC change, or one-sided overlap cannot admit Live.
   - Once admitted, stop issuing synthetic RPC work and cancel and join both
     synthetic producers without discarding processor input already accepted.
     Then enqueue VSPC Live, enqueue block Live, hand Live to
     `LifecycleMarker`, clear Catchup-only accounting, and emit the reliable
     `ProcessingSessionEvent::EnteredLive` in that order.
   - Keep `EnteredLive` independent of graph-channel delivery. The marker worker
     may remain blocked by channel capacity, while its FIFO still preserves
     Catchup before Live and the session milestone proves only completed local
     handoff.
   - Extend consuming session shutdown to disable notification routing, cancel
     and join active synchronization, clear held pages and Catchup accounting,
     and only then shut down the processors and marker worker. Preserve the
     increment-21 exact-generation release barrier and the reliable fault path
     for unexpected synchronization termination.
   - Verify both overlap arrival orders, repeated overlap, complete-page versus
     partial-page admission, queued and in-flight synthetic work, exact Live
     command order, marker-channel backpressure, `EnteredLive` after local
     handoff but before delayed marker delivery, unexpected producer
     termination, cancellation during RPC and bounded sends, and terminal
     cleanup with no surviving task, channel endpoint, buffer, or generation
     clone.
4. Reconcile the non-normative completion status, run the full Rust validation
   suite, push the branch, open the single-increment PR, and prepare the focused
   review handoff. This is not a fourth production slice. Review corrections
   remain incremental commits on this PR, and increment 23 waits for merge.

Increment 22 adds no Supervisor, service-generation arbitration, recovery
backoff, process composition, or HTTP listener. Those remain in increments 23
and 25. It also adds no reusable session, in-place recovery-mode change, or
alternate processor lifecycle.

## Cross-increment ordering

The remaining increments are merge-ordered even where their internal contracts
could be developed independently. This keeps each new branch based on the
reviewed public and private interfaces of its prerequisites and makes one PR
the complete review unit for one increment. The API remains mandatory rather
than optional; database replacement safety remains in StorageService, and loss
of ordinary graph updates reconstructs only the API image.

## Decisions to make during implementation

The [deferred decision register](../decisions/deferred.md) is the sole list of
choices left to implementation. Resolve each entry at its first dependent step
and record durable choices while preserving settled behavior.
Fault classification and retry/backoff defaults are fixed by the
[processing lifecycle contract](../architecture/processing-lifecycle.md) and
must not change while resolving deferred choices. Assess critical rusty-kaspa
ordering and notification assumptions through the PUAR, and test KGI's
behavior for valid inputs and observable violations. A genuine architecture
ambiguity or conflict goes to the Architecture role before dependent
implementation continues.

KGI v2.1 candidates in [future work](../future-work.md) are excluded unless an
accepted architecture decision promotes them.
