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
        # timeout_s: 180
```

This example runs `cy brief rikuy-pin <tag>` once per stable rikuy release.

## Declarations

`commands:` declares each command a reaction may name, as
`<interface>.<verb>`. A parameter is a string (`positional: true`, or an option
`--name`), or a boolean flag (`type: boolean`). A parameter is required unless
it is `optional: true` or a flag. For now the declarations live in Chaski's rule
config. A later change can move them into Quipu without changing the sink.

Chaski resolves `cy` once from the service PATH when loading declarations.
A reaction cannot override the executable. Reload after installing a missing CLI.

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
| `rejected` | invalid bound value, missing required field or CLI usage error, logged with event id | acknowledged, no call |
| `pending` | retryable failure, for example a pin not landed yet | called again with the same event id |
| `claimed`, `unknown` | a call started but no outcome was observed | refused for a non-idempotent command; called again for an idempotent one |
| `skipped` | `match` did not hold | acknowledged, no call |

A pending event stays in the emitter's outbox and retries with backoff. Nothing
new is minted for it. Exit 2 normally settles the event as rejected. Camayoc
also uses exit 2 with the exact response `REFUSED: external command failed`
when an external recipe fails a precondition. For an idempotent command this
response stays pending because it can mean the pin has yet to land.

Distinct event ids run independently even with identical arguments. Set
`dedup: args` on a command declaration to suppress a later call when the
same reaction and command already completed with those arguments.
GitHub routing combines published and released activities for one stable
tag into one event before delivery, so the pin example needs no such setting.
Applying the pin remains an attended step.

## Legacy argv sink

The `command: {argv: [...]}` sink beside a graph sink stays for adapters that
are not yet Camayoc commands. It is marked legacy. One reaction uses either the
argv sink or a `camayoc-command`, never both.
