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

Every call tells `cy` which reaction and event caused it, and which attempt it
is, so that Camayoc's own receipt links back to Chaski's:

```bash
cy brief --caller-reaction rikuy-release-pin --caller-event EVENT_ID \
  --caller-attempt 3f2b8c1e-5d47-4a90-8e6b-0c9d1f2a3b4c rikuy-pin TAG
```

The attempt is a new UUIDv4 for every call. Chaski commits it to the call ledger
before `cy` starts, so the receipt of a call whose result was never seen can
still be looked up. These values are attribution only and authorise nothing.

No command runs without all three. Before every call, and before the event is
claimed, Chaski reads `cy <interface> --help`:

| what Chaski finds | what happens |
|---|---|
| all three options | the call is made |
| one or more missing | not called and not claimed; a warning names them and the event stays pending |
| no answer in time, or a failed check | the same |

The version number is not used: builds with and without the options can carry
the same one, and `cy` can be replaced while Chaski runs. Pending events run
once a `cy` with all three options is installed.

### Invalid event ids

Camayoc accepts 1 to 256 characters: an ASCII letter or digit, then letters,
digits or `._:/#@?&=+,~%-`. An event with any other id is refused before
anything else happens, even the check above. It settles, because a retry cannot
mend it. The call ledger adds one row to `command_rejections` for each refusal,
with a number, the reason `invalid-event-id`, the source reaction, the command
and the time. An error with the same facts is logged.

The ledger and the logs hold only the first 32 characters of such an id,
escaped and in quotes. The emitter's outbox is the source queue and keeps the
event as the adapter sent it.

A reaction label must fit the same grammar. The rules refuse to load otherwise.

## Delivery

The call ledger holds one receipt for each (reaction, event id, command). Its
key is created once and does not change over retry, crash or overlap. Each call
is a separate attempt under that receipt with its own UUID, start, end and
result. An attempt without a result is unknown and never counts as a success.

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
`cy`, a timeout, a receipt that `cy` could not write and any exit code other
than 0 and 2.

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

This is the one logical receipt. Camayoc writes its own for each `cy` call, with
its own id and result, and does not merge them. The `attempt_id` in
`command_attempts` equals `callerAttempt` on the Camayoc receipt of that call.

An existing ledger is upgraded when it is opened. Attempts from before that have
no UUID. A row whose event id is now invalid keeps its state and times under a
shortened id. Its outcome text is dropped, because that can quote the id, and
the raw id is overwritten in the file.

Keep the file when rolling back. An older Chaski still skips the events settled
in it, but it cannot record new ones, so those stay pending until the newer
version returns.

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
