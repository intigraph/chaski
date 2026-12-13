# Durable adapter cost admission

Incremental runners persist each emitter and call kind's one-item request floor
in `adapter_call_cost` in the existing emitter database. A measured successful
cost is stored separately from a failure's inferred lower bound. Startup restores
both without crediting the shared request bucket or acknowledging pending work.

A known one-item floor may exceed the nominal `call_requests` sizing cap. The
runner reserves that floor and passes the same hard cap to the adapter, bounded
by the global burst. It waits for enough tokens rather than retrying with a cap
already known to be too small. The existing rate/burst window check still applies.

Camayoc's exact exit-3 diagnostic `request budget exhausted: /query: request N
refused, cap is N-1` establishes a lower bound only when its cap matches this
call's reservation. That failed attempt remains conservatively charged. An
untyped failure (including transport errors) retains the bounded retry policy;
it is not proof that work can never fit.

If a deterministic one-item lower bound exceeds the whole burst, later calls of
that kind are not admitted and spend no further tokens, including after restart.
Pending work is retained. The admission reason remains visible as
`cost_exceeds_cap`, while only successful measurements populate the measured-cost
metric. Resolving this condition requires an admitted budget/configuration or
adapter correction and a reviewed state disposition; restarting alone does not
clear learned evidence. Increasing burst must still satisfy the configured window
rate bound. Wakeups remain bounded while the kind cannot fit.

The schema addition is additive. A rollback to an older runner ignores the cost
table; retain the database and all deadlines, inbox, outbox and bucket state.
Source approval does not authorize deployment or releasing an operator hold.

A floor above the **whole burst** sets `chaski_emitter_stranded{emitter}=1`,
including after restart. Ordinary token waits, attainable-cap waits, and untyped
failures do not set it. Stranded emitters count as suspended for reconcile
completion, retain every deadline, and receive no successful catalogue stamp.
The sample Prometheus rule in `monitoring/chaski-alerts.yml` alerts after five
minutes. Load it through the deployment's normal Prometheus rule configuration.

Catalogue completion is per emitter: when its priority-2 deadlines reach zero,
its `adapter_reconcile.last_success` is stamped once. Its next scheduled pass
can discover and drain even while another emitter's initial pass is still
DRAINING. Daily pages share the existing request bucket at reconcile priority;
they never purge the inbox or move the change cursor. A persisted per-emitter
`reconcile_cycle` stores discovery cursor and phase, including across restart.
Discovery attempts rotate so an unavailable daily adapter cannot block a peer.
The initial catch-up cursor jump still requires discovery by every emitter.

Upgrades resume an existing DRAINING run and stamp already-drained emitters on
the next scheduler tick. Rollback ignores the additive cycle table; retain the
whole database. The live acceptance check belongs after installation: verify a
fresh catalogue stamp for each drained emitter within its next interval, confirm
slow-emitter drain throughput, and verify the stranded alert is loaded and quiet
for healthy emitters. Source tests alone do not establish that live outcome.

Under sustained adapter load, a call still waiting after ten minutes can
protect its next reservation from competing adapters. Overdue calls take
turns in arrival order. Other adapters may spend the surplus. Feed, sink
and initial catch-up requests retain their usual admission rules. No tokens
are charged until a grant, and an abandoned turn expires after the demand
timeout. This queue is local to the running process.

Routing and evaluation track waits separately. A successful route therefore
cannot restart the wait for an evaluation. Daily discovery shares one turn
across emitters and rotates after each adapter attempt or unavailable emitter.
Token waits keep the same page next in line.
