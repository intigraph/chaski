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
