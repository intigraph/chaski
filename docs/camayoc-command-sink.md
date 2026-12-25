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

A bound argument that is missing, unknown or invalid settles the event as
`rejected` before anything runs. The receipt carries the kind
(`missing-argument`, `unknown-argument` or `invalid-argument`) and the name of
the argument. It is not retried, because a retry cannot mend it.

## Caller attribution

Chaski tells `cy` which reaction and which event caused the call, so that
Camayoc's own receipt can name the firing:

```bash
cy brief --caller-reaction rikuy-release-pin --caller-event EVENT_ID rikuy-pin TAG
```

Before every call, and before the event is claimed, Chaski reads
`cy <interface> --help` and passes the pair only when both options are listed.
The version number is not used: builds with and without the options can carry
the same one, and `cy` can be replaced while Chaski runs.

| what Chaski finds | what happens | `attribution` of the attempt |
|---|---|---|
| both options | the pair is passed | `passed` |
| neither or only one | called as before, with a warning | `unsupported` |
| a label or event id that Camayoc does not accept | called as before, with a warning | `invalid-id` |
| no answer in time, or a failed check | not called and not claimed; the event stays pending | no attempt |

Camayoc accepts 1 to 256 characters: an ASCII letter or digit, then letters,
digits or `._:/#@?&=+,~%-`. Running an event with an unacceptable id is
provisional. Whether it should be refused instead is an open policy question.

## Delivery

The call ledger holds one receipt for each (reaction, event id, command). Its
key is created once and does not change over retry, crash or overlap. Each call
is a separate attempt under that receipt with its own start, end and result.

| state | meaning | next delivery of the same event |
|---|---|---|
| `done` | `cy` exited 0, so Camayoc asserted a receipt | the existing receipt, no call |
| `rejected` | a bad argument, or a refusal by `cy` (`command-refused`), logged with event id | the existing receipt, no call |
| `pending` | retryable failure, for example a pin not landed yet | called again with the same event id |
| `claimed` | a call is running | waits, no call |
| `unknown` | a call started but its outcome was not observed | refused for a non-idempotent command; called again for an idempotent one |
| `skipped` | `match` did not hold | the existing receipt, no call |

`idempotent: true` declares a command repeatable. Only such a command is called
again by itself after an unknown outcome. Unknown covers a crash of Chaski or
`cy`, a timeout, a receipt that `cy` could not write and, for a non-idempotent
command, any exit code other than 0 and 2.

After a crash the receipt stays `claimed` until the call's `timeout_s` and a
short grace period have passed. The next delivery then marks it `unknown`. That
attempt has no end time, because its end was not observed.

If a reaction is changed to name another command, an event that is already
settled or unknown does not run the new one.

A pending event stays in the emitter's outbox and retries with backoff. Nothing
new is minted for it. Exit 2 normally settles the event as rejected. Camayoc
also uses exit 2 with the exact response `REFUSED: external command failed`
when an external recipe fails a precondition. For an idempotent command this
response stays pending because it can mean the pin has yet to land.

This is Chaski's receipt. Camayoc writes its own for each `cy` call, so a
repeated attempt can leave more than one there with the same reaction and event.

An existing ledger is upgraded when it is opened. Keep the file when rolling
back: an older Chaski still skips the events settled in it, but it cannot record
new ones, so those stay pending until the newer version returns.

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
