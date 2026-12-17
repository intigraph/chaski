# Camayoc command sink

A reaction can call a declared Camayoc command instead of an operator-written
argv. The sink names the command and binds event fields to its parameters.
Chaski calls the installed `cy` CLI. Camayoc validates the parameters, runs the
command and writes the CommandCall and its Receipt.

```yaml
commands:                          # the only commands a reaction may name
  brief.rikuy-pin:
    idempotent: true               # Camayoc returns a no-op receipt on a repeat
    parameters:
      tag: {positional: true}
emitters:
  - label: rikuy-release-pin
    command: [chaski-github-routes, --config, /etc/chaski/rikuy-routing.yaml]
    trigger: changes
    schedule: PT1H
    owner: hammond
    event: work_requested
    from: WAIT
    to: READY
    baseline_emits: true
    sink:
      camayoc-command:
        command: brief.rikuy-pin
        bind: {tag: {path: evidence.facts.tag}}
        match: {evidence.facts.prerelease: false}
        ledger: /var/lib/chaski/command-calls.db
        # cy: /usr/bin/cy              (default: cy on PATH)
        # timeout_s: 180
```

This example runs `cy brief rikuy-pin <tag>` once per stable rikuy release.

## Declarations

`commands:` declares each command a reaction may name, as
`<interface>.<verb>`. A parameter is a string (`positional: true`, or an option
`--name`), or a boolean flag (`type: boolean`). A parameter is required unless
it is `optional: true` or a flag. For now the declarations live in Chaski's rule
config. A later change can move them into Quipu without changing the sink.

The rules refuse to load when a sink names an undeclared command, binds an
undeclared parameter or leaves a required parameter unbound. An undeclared
command is therefore never run. A change to a reaction can choose only from the
declared commands, so it cannot introduce a new program.

## Bind and match

Each bound parameter is exactly one of:

- `{path: a.b.c}`: a dotted path into the event. When the path reaches a JSON
  string, such as the adapter's `evidence`, it continues into the decoded object.
- `{const: value}`: a string, integer or boolean constant.

There are no expressions. `match` maps a dotted path to a constant. When it
does not hold, the event is acknowledged without a call. String values must be
nonempty, must not start with `-` and must not contain control characters.

## Delivery

The call ledger keys each delivery on (reaction, event id):

| state | meaning | next delivery of the same event |
|---|---|---|
| `done` | `cy` exited 0, so Camayoc asserted a receipt | acknowledged, no call |
| `pending` | `cy` returned a rejection, for example a pin not landed yet | called again with the same event id |
| `claimed`, `unknown` | a call started but no outcome was observed | refused for a non-idempotent command; called again for an idempotent one |
| `skipped` | `match` did not hold | acknowledged, no call |

A pending event stays in the emitter's outbox and retries with backoff. Nothing
new is minted for it. When another event of the same reaction already completed
with identical bound arguments, the new event is recorded as a duplicate and no
call is made. A published and released pair for one tag therefore yields one
pin.

## Legacy argv sink

The `command: {argv: [...]}` sink beside a graph sink stays for adapters that
are not yet Camayoc commands. It is marked legacy. One reaction uses either the
argv sink or a `camayoc-command`, never both.
