# Thread opening diagnostics

Deploy Gateway and the matching client. For mobile build the JS bundle and native client together. Point `PIONEER_RUST_ROOT` at the companion Rust worktree when it is outside the default sibling directory. Older native decoders can reject the new optional observation fields. No database migration or telemetry setting change is required.

## Find an opening

Use the same build, platform and time window when comparing percentiles. Start with one user action. A single visit can issue multiple RPCs, join existing shared work, or reuse a ready subscription without any new page RPC.

* On mobile use one `mobile.thread.open` per navigation. Its duration retains the original screen and composer readiness definition. `opening.origin` distinguishes Tap from Focus. `opening.surface` distinguishes Root, Child, Draft and Pioneer. `opening.mode` describes the selected composer route. A retained loaded snapshot before an open sets `opening.cached`. A missing value means unknown.
* For desktop start with `pioneer.scenario.boundary`, `scenario=Opening`, `opening.phase=Intent`. `opening.action_observed=true` identifies an instrumented synchronous navigation action. In other paths timing starts at client intent. Group presentation spans by their parent intent. For a cached visit the desktop flag reflects a reusable history receipt or a render preceding the new initial history confirmation.
* Mobile reports and Rust Bridge spans share the trace-only random `opening.attempt`. An action can cause both navigation and a native open. Follow each Bridge trace to Intent. A purely retained visit may need neither. Never join by nearest timestamp.
* Follow `SubscriptionPrerequisite` and `HistoryDependency` to their shared flights through OTLP links. `opening.link.0` through `opening.link.3` contain trace/span pairs for exporters without searchable links. Check `links.truncated` and `links.stale`. Follow the client RPC to Gateway by matching trace ID and the client span ID to the Gateway parent span ID. `rpc.ingress=Remote` indicates accepted propagation. Missing propagation leaves an independent fragment.
* For a queued Gateway request use the same service instance and time window, match `opening.connection` and find `opening.sequence` equal to the queued request's `opening.head_sequence`. Socket ordinals are local to a process. Client connection generation and Gateway socket ordinal are different namespaces. A read group can include several overlapping requests. The head describes arrival, and may change during the wait.

## Durations and coverage

All `opening.*_ms` fields are milliseconds measured on one local monotonic clock. Milestones are offsets from the action or fallback start. Nested or concurrent durations overlap.

| Observation | Meaning |
| --- | --- |
| `first_rows_ms`, `first_empty_ms` | Mutually exclusive observed first content. GPUI uses the visible paint pass for the current snapshot. React Native uses the next animation frame after list viewability or a confirmed empty state. Neither proves display scanout. |
| `input_ready_ms`, `composer_ready_ms` | Enabled editor and observed send prerequisites respectively. An empty draft is allowed. Voice being disabled alone does not prevent text readiness. |
| `route_ms`, `bridge_begin_ms`, `bridge_end_ms`, `snapshot_ms`, `page_ready_ms`, `authorization_ms`, `selection_ms`, `runtime_ms` | Mobile route, bridge and first observed readiness conditions. The report waits up to 1.5 s for presentation after screen completion without extending the original duration. Later frame offsets can exceed the report duration. |
| `action_dispatch_ms`, `structure_ms` | Desktop action to intent and to prepared visible structure. |
| `subscription_queue_ms`, `history_queue_ms`, `history_apply_ms` | Shared flight creation to promotion or preparation, then initial history application. Inspect pending and active counts and the binding-pending flag at enqueue. These are hints about contention. |
| `client_queue_ms`, `client_write_ms`, `client_reply_ms` | RPC creation through payload preparation and writer claim, socket send, then time to local response completion or retirement. Check the outcome before interpreting the last value. |
| `gateway_before_dispatch_ms`, `gateway_queue_ms`, `gateway_lease_ms` | Receipt in the WebSocket pump to dispatch, including admission wait and lease checks. The latter two are components. `behind` and `ahead` describe the observed head and queue at receipt. Time before the pump reads a frame is outside these values. |
| `authorization_check_ms`, `handler_ms`, `draft_encode_ms` | Authorization and handler duration. Runtime drafts without a Gateway operation trace report encoding separately. Gateway Returned only means handler completion. |
| `db_admission_ms`, `db_call_ms`, `query_ms` | Application pool admission, instrumented database calls and query observer time. Database call time can include physical pool checkout and decoding. Their difference cannot isolate SQLx pool wait. Only work polled under the same request scope contributes. |
| `work_summary_ms`, `work_graph_ms`, `user_batch_ms`, `assistant_batch_ms` | Nested work inside block construction. Check `_count`, `_max_ms` and inclusive `_queries` for repeated work. |
| `reply_admission_ms`, `outbound_queue_ms`, `socket_write_ms` | Awaited reply admission, queue and writer time. Delivery spans also show response bytes and outbound depth. Nonblocking admission can instead have a ReplyAdmission phase. |

For persisted threads follow `gateway.thread.open` and `gateway.thread_timeline.page` in the RPC trace. Read `operation.variant`, `thread_timeline.projection_rows.count` and `thread_timeline.blocks.returned.count` on the page operation. The newest page has variant `thread_timeline.newest`. Inspect child spans by `operation.stage` for `projection_rows.load`, `blocks.materialize`, `descendant_pending.load`, `response.encode` and `response.send`. Each timed stage in a recorded opening carries an inclusive `operation.stage.queries` count for its request scope. Zero means no observed queries. Externally supplied durations have no count.

Use `opening.phase=SnapshotFence` for the wait before encoding. Older timeline builds included that wait in `response.encode`, so separate builds when comparing percentiles. The operation histogram remains `pioneer.gateway.operation.stage.duration`. For other opening measurements filter `pioneer.opening.elapsed` by `phase`, `milestone` or `stage`. The `stage` value matches the full trace field name, for example `opening.work_graph_ms`.

Count missing frames, cancellations, degraded states, setup requirements and lost transports separately. Absence of a field means unobserved. Do not substitute zero. A raw page percentile mixes initial and background work. Keep action counts separate from stage samples. Filter by service. Use traces to inspect method, attempt and socket context. Do not subtract absolute timestamps across machines to estimate network latency.

## Axiom templates

These examples assume the OTLP custom attributes are mapped to `attributes.custom`. If the dataset exposes flattened columns use the corresponding attribute column from the field list. Narrow the time range and select the relevant builds first.

Find slow frames and compare them with send readiness. Desktop milestones arrive on separate spans. Keep the intent parent when grouping them.

```apl
['pioneer-traces']
| extend a = ['attributes.custom']
| extend rows = todouble(a['opening.first_rows_ms']), empty = todouble(a['opening.first_empty_ms']), send = todouble(a['opening.composer_ready_ms'])
| extend frame = coalesce(rows, empty)
| where frame >= 1000 or send >= 1000
| project _time, trace_id, parent_span_id, attempt = a['opening.attempt'], frame, send, cached = a['opening.cached'], origin = a['opening.origin']
| order by _time desc
```

Find all bridge traces for a mobile report. Replace the example nonce.

```apl
['pioneer-traces']
| extend a = ['attributes.custom']
| where tostring(a['opening.attempt']) == '123456789'
| project _time, trace_id, span_id, parent_span_id, phase = a['opening.phase'], a
| order by _time asc
```

Compare Gateway waits by observed predecessor. For a specific incident also inspect the matching socket and sequence in the original rows.

```apl
['pioneer-traces']
| extend a = ['attributes.custom']
| extend method = tostring(a['opening.method']), head = tostring(a['opening.behind']), wait_ms = todouble(a['opening.gateway_queue_ms'])
| where method in ('thread/start', 'thread/open', 'thread/timeline/page') and isnotnull(wait_ms)
| summarize requests = count(), slow = countif(wait_ms >= 1000), p95 = percentile(wait_ms, 95) by method, head
| order by slow desc
```

## Acceptance scenarios after deployment

1. Open a cold populated root, an empty thread, a child and its retained parent. Confirm the expected frame type and inspect the bridge and shared-flight links.
2. Repeat with delayed model discovery. Compare the first frame, editor and send offsets. Check whether an overlapping provider RPC actually appears at the head of the same socket.
3. Repeat during streaming, rapid switches, a reconnect and a failed authorization. A previous visit must never satisfy the new frame. Separate early cancellations from missing coverage.
4. Compare a small history with one containing many work cards. Check response size, query counts per stage, apply and paint before attributing time to the network.
5. Check opt-out and inspect attribute names. No thread IDs, provider names, paths, messages, tokens, SQL or request bodies are needed.

## Catalog reads on the same WebSocket

Gateway authorizes explicitly scoped provider, CLI runtime and skill catalog requests and selects their workspace in arrival order. While discovery runs, the same socket can open or subscribe to a thread and read its history. Match replies by RPC ID. Subscription changes still run in order. Writes, settings changes, explicit workspace switches and unknown methods wait for earlier catalog reads.

Each socket allows two active catalog reads and up to 16 outstanding requests including those two. A full queue or a catalog frame larger than 64 KiB returns `catalog.busy` for that request. Requests with the same normalized method and parameters, principal and authorization revision share one lookup, even while waiting for a slot. Each caller still gets its own access check and reply ID.

When a thread loses its last visible view, the shared client retires its pending CLI binding read. Workspace catalogs can still serve the next view. The provider, runtime and skills stores cancel pending RPCs when they lose their last consumer or invalidate a request. A model picker also retires the selected model’s details when its selection becomes stale. For each written catalog request the client reserves space for a one-way `catalog/cancel` notification on that socket. If the slots are full it rejects the new catalog request locally with `catalog.busy`. Canceling one ID leaves the lookup running for other callers. Canceling the last ID drops queued or active work. Each caller can still cancel its own reply while it waits for outbound capacity. Closing the socket drops all remaining reads.

Use `opening.catalog_queue_ms` on the catalog RPC to see time waiting for a slot. This interval is part of handler time. Compare `opening.gateway_queue_ms` for the following subscription and newest page, then compare first visible rows or confirmed empty state on each client.
