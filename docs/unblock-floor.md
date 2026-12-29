# Review a stuck unblock evaluation offline

A single evaluation refused at request 41 can leave an inferred minimum of
41. With a burst of 40 the runner retains its work across restarts and cannot
sample a cheaper replacement. The cost row has no adapter identity. A replay
cannot establish which binary set the floor or predict every future input.
This tool prints a proposal only. It has no apply mode, never invokes an
adapter and does not change admission or activate work.

Use a frozen, standalone SQLite backup with no journal or WAL sidecars.
Never point the tool at a serving database. Keep all inputs immutable during
review. Supply the exact replacement artifact used for offline replay and
an independently reviewed JSON record like this (replace the placeholders).

```json
{
  "emitter": "workitem-unblocked",
  "kind": "evaluate",
  "cap": 40,
  "snapshot_sha256": "<SHA-256 of the frozen backup>",
  "adapter_sha256": "<SHA-256 of the replacement artifact>",
  "successful_single_item_requests": {"item-a": 7, "item-b": 12}
}
```

Record the reported request count for each retained deadline of that emitter,
evaluated separately under the unchanged cap. Omit failed or unknown results
so the review fails closed. The file hashes detect drift relative to that
record. They cannot authenticate the record or cover dependencies outside
the artifact.

```sh
python scripts/unblock_floor.py --emitter workitem-unblocked \
  --snapshot snapshot.db --adapter replacement --evidence review.json
```

Only an unmeasured evaluate floor of 41 qualifies. The proposed minimum is
the largest observed cost (12 above), limited to the reviewed items. A
nonzero exit means no proposal. Even a successful review leaves the refusal
in place. The inbox may still route new items with different costs.
