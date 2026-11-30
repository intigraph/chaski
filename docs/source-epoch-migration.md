# Initial source-ownership adoption with retained workload custody

Normal binding cannot replace an existing source. A running consumer still
refuses a changed store or epoch, retains its cursor and stops admitting work.
`chaski-source-epoch-migrate` is a separate, explicit local maintenance operation
for one narrow case: initial ownership adoption changed the source epoch while
every application page and its position stayed byte-identical.

This is for the workload inbox, not a replica follower. It does not authorize a
different history, a restored source, a move between stores or a second ownership
adoption. Replica bootstrap and signed replication rules are unchanged. It never
opens a network connection, calls a sink, starts a consumer or releases a hold.

## Evidence and maintenance sequence

1. Keep the source writer quiescent for the two backups and the adoption between
   them. Take standalone SQLite backups immediately before and after successful
   native `store adopt`. Keep both backups private and owned by the migration
   account. A copied main database with a retained WAL is insufficient. Verify
   the actual source's native placement/status separately: matching snapshot
   contents alone do not prove who owns a serving endpoint.
2. Keep Chaski stopped, retain its original inbox and legacy cursor, and take an
   inbox backup. Use the same service account and normal `--state` cursor path
   as the consumer. Observe the existing numeric inbox cursor; never choose a
   fresh value to skip work.
3. Create a new protected plan:

   ```text
   chaski-source-epoch-migrate plan --db INBOX --before SOURCE_BEFORE \
     --after SOURCE_AFTER --plan NEW_PLAN --expected-cursor EXISTING_CURSOR \
     --operation UNIQUE_OPERATION
   ```

   The read-only proof requires the same store identity, a fresh epoch whose
   reason is `explicit store adopt`, no predecessor ownership marker, and the
   exact native ready marker for the successor. The transaction cut, all other
   table contents and every other schema object must match. It includes nonce
   and writer-grant storage; these are not ignored as incidental metadata.
   Source evidence uses the v2 bounded page contract: every application page,
   including indexes, nonce/grant storage and built-in FTS/RTree shadow tables,
   must match byte-for-byte at the same position. Schema root pages and rowids
   remain fixed. The verifier validates allocated-page coverage and the bounded
   metadata/freelist transition; only schema, epoch and ownership metadata may
   change. This avoids serializing every logical source row.

   Use rowid-preserving SQLite backups. Finalize private WAL-profile exports
   with SQLite checkpoint and journal_mode=DELETE, close them and verify no
   companion journals remain. Never normalize a live source inside the verifier.
   Auto-vacuum, compaction and unknown virtual-table storage refuse. Budgets are
   64 GiB per backup, 4096 schema objects / 16 MiB schema, 65536 metadata pages
   and 65536 free pages per image, and 30 minutes per source comparison.
   Exceeding a bound refuses proof. Regenerate unapplied v1 plans; v2 never
   interprets a logical row count as a page count.

   The plan also pins the consumer's placement/inode, exact cursor and complete
   logical state, including pending and completed effects. Consumer custody
   retains typed logical hashing with bounds of 128 million rows, 128 GiB of
   encoded values, 128 MiB per encoded row and 30 minutes per digest.
4. Review the plan and its printed SHA256. Apply it with the consumer still held:

   ```text
   chaski-source-epoch-migrate apply --db INBOX --before SOURCE_BEFORE \
     --after SOURCE_AFTER --plan PLAN --state NORMAL_CURSOR_PATH \
     --expected-plan-sha256 REVIEWED_SHA256
   ```

   Apply re-verifies both source backups, takes the normal consumer leases and
   one SQLite write transaction, and refuses any changed consumer population.
   It changes only the current source binding and adds one immutable receipt
   containing both identities, the retained cursor, plan digest and proof digest.
   An independent postcondition hashes all other tables before commit. The
   cursor, inbox rows, deadlines, verdicts, outboxes and prior delivery receipts
   remain unchanged. Any failure rolls back the entire transaction. An exact
   replay reads back its receipt and performs no write; a conflicting receipt,
   source binding, schema or placement refuses.
5. Independently observe the serving source's successor identity and update the
   normal protected identity input through the deployment's managed path. Run
   the normal read-only source preflight before resuming a previously active
   consumer. Preserve any pre-existing operational hold: migration is no
   authority to resume a held consumer. Retain both source backups, inbox backup,
   plan and receipt as evidence.

The source is allowed to append after the proved cut: those are ordinary later
transactions read from the unchanged cursor under the successor identity. A
divergent pre/post-adoption cut, a changed prior transaction or an unproved
placement never qualifies for this operation.

## Staging where the source backups are stored

Large source images need not be copied to a workload host. An admitted operator
can use a private, rowid-preserving backup of the stopped consumer at the source
verification location. Record the original canonical inbox path and its actual
device/inode before transferring that backup. Add both observed placement fields
when preparing the staging plan:

```text
chaski-source-epoch-migrate plan --db STAGING_INBOX --before SOURCE_BEFORE \
  --after SOURCE_AFTER --plan NEW_PLAN --expected-cursor EXISTING_CURSOR \
  --operation UNIQUE_OPERATION --origin-db ORIGINAL_CANONICAL_PATH \
  --origin-inode ORIGINAL_DEVICE:ORIGINAL_INODE
```

Apply that plan to `STAGING_INBOX` with the full source backups and a private
staging cursor path. Never start a consumer against the copy. Export a standalone
SQLite backup of the completed staging result and record its raw SHA256 after
closing the staging writer. Retain the successful source-verification result and
the printed `plan_sha256`, which hashes canonical plan content rather than its
on-disk whitespace. Deliver the plan and completed result through the existing
authenticated, managed transfer path, owned privately by the original consumer's
service account. Take the expected hashes from that completed source operation;
calculating a hash of an arbitrary incoming file does not establish its authority.

With the original consumer still stopped and its operational hold preserved:

```text
chaski-source-epoch-migrate promote --db ORIGINAL_CANONICAL_PATH \
  --state NORMAL_CURSOR_PATH --plan PLAN --expected-plan-sha256 REVIEWED_PLAN_HASH \
  --staged COMPLETED_RESULT --expected-staged-sha256 OBSERVED_RESULT_HASH
```

Promotion verifies the private artifact's bytes, exact completed receipt, binding,
cursor and all retained custody. It then takes the original consumer's normal
leases and write transaction, requires the original path/inode and complete
preimage to match the plan, and performs the same binding/receipt update. It
never replaces the inbox file or imports arbitrary staged tables. The original
cursor, queued work, delivery history and inode stay in place. A changed original
population, changed result, incomplete receipt or mismatched origin refuses before
any original write. An exact repeat cannot rewind later consumer progress.

This phase does not independently read the source images. Its trust boundary is
the explicitly admitted source-verification operation and its authenticated
artifact delivery, with both digests pinned by the operator. Neither a SHA256,
a JSON claim nor file ownership alone authenticates a producer or proves the
current serving source. Default direct `apply` still re-verifies both source
images locally. The normal source preflight and deployment admission remain
required before resuming any original consumer.

## Failure and rollback boundaries

Before commit, leave the held consumer and all retained custody untouched and
resolve the failed evidence check. Never retry by editing a plan's cursor,
dropping its pending rows or using the ordinary bind command with a new epoch.
After commit, keep the successor binding as long as the source keeps its adopted
epoch. Reversing a producer or graph-routing cutover does not rewind source
epochs, nonce storage or consumer custody. Restoring an older inbox alone would
reintroduce a stale binding and possibly replay already delivered effects; it is
not a runtime rollback. A genuinely different source/history needs a separate
snapshot/reconciliation protocol, which this command refuses.
