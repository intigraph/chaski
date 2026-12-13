# GitHub merge notices

Show a short message such as `merged: example/project #42 Update the guide`
on one PiPup-compatible display. The adapter reads GitHub activity facts from
Quipu. Every actor counts, including maintainers and bots.

## Configure

Copy [the disabled example](../github-merge-notice.example.yaml) to a private
file. Set the activity graph, repository list, IANA time zone, device name,
host and port. Reserve the device address and verify its identity before
enabling. The denylist compares the configured name without regard to case.
It cannot detect a reassigned address. Use a trusted network because the
receiver uses plain HTTP. Anyone watching the display can read the text.

Keep the ledger on persistent storage shared by all deliveries for this
display. Give the receiver write access to its directory. Use separate
paths for the ledger and sentinel. Creating the sentinel stops delivery.
Removing it allows new notices when `enabled: true`. Both settings are
checked on each delivery. Suppressed events are dropped.

For titles, optionally set `first_line.argv` to a trusted executable and
arguments. It receives the GitHub PR URL as a final argument. The first
nonempty output line is limited to 60 characters. Missing or unsuccessful
readers leave just the repository and PR number.

## Connect to Chaski

Use the same config for both commands. Inspect the adapter with
`chaski-github-merge-notice --config CONFIG --describe`.

* Set the emitter to `trigger: changes`, key `item`, transition WAIT to READY.
  Run `chaski-github-merge-notice --config CONFIG --quipu URL --changes`
  for adapter protocol v1. For offline tests replace `--quipu URL` with
  `--fixture FILE` containing an episodes array of episode wrappers.
* Use `chaski-github-merge-notice --config CONFIG deliver` as the command
  sink. Allow time for the optional title reader (20 seconds) and HTTP
  timeout. Only text and display settings are posted to `/notify`.
  No images, web content, proxies or redirects are used.
* Set `enabled: true` only after verifying the target and quiet hours.
  A baseline with emissions enabled can include recent merges.

## Delivery and recovery

Only `pull_request.closed` activities with `githubMerged` true qualify.
The event ID derives from the repository and `githubMergeCommitSha`.
A missing or invalid merge commit is logged and skipped. The adapter and
sink both enforce `max_age_minutes` to bound replay after outages.

The first notice reserves the display for `window_minutes` (default 10).
Further merges count toward “and N more” on the next eligible merge.
There is no timer to send a summary by itself. Counts expire with the age
limit and never cross quiet hours (default 22:00 inclusive to 08:00
exclusive, local time). Display duration defaults to eight seconds.

The SQLite ledger records an ambiguous outcome before sending. Success
changes it to sent. DNS failure, connection refusal or an explicit client
error such as HTTP 403 or 429 returns exit 75 for retry until expiry.
Server errors, timeouts, resets during delivery and crashes can leave
ambiguous rows.
Inspect the `merges` table for these outcomes. They consume the window and
are never automatically resent.

The policy is checked twice: when the send is reserved under the ledger
lock, and again after the connection opens, immediately before the request.
The second check takes the exclusive ledger lock first and only then reads the clock
and the configuration, so neither connecting (up to `timeout_s`) nor waiting
for the lock can carry a stale decision past 22:00 or past an off switch,
sentinel, denylist or address change. If it fails, nothing is requested and
the reservation and the merges folded into it are recorded as dropped. If it
passes, folded merges that have since expired or left the period are
dropped and not counted in the message, and the reservation's attempt time
becomes the request time, so the window is measured between requests. Keep the ledger across restarts to preserve
duplicate suppression.

## Known limits

- The last policy check reads the clock and the switches, with no database
  work after it, immediately before the request is sent. A request can
  still start in the moment between that read and the send, so a notice
  can begin a fraction of a second after quiet hours start. Any check
  followed by a send has such a gap; this design keeps it to the request
  call itself.
- Configuration edits that land while a delivery is in progress are checked
  at the points described above, not continuously. Edit the configuration
  while the sink is disabled, or create the sentinel first.
