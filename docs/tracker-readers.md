# Tracker readers

Keep the existing single-store configuration for legacy reads. For a split
store, configure the service with an sd version supporting
`SEEDS_QUIPU_READ_TOKEN_FILE` and set that variable to the named reader's
token file. The writer token alone does not authenticate queries. Leave
credential contents out of arguments and logs.

* Lifecycle uses `quipu_url` and `graph` with its merge inbox.
  The reader also needs `sd history` for items that changed after their merge.
* Ready work and stale blockers use `quipu` and `graph`. Use the project
  graph as the base so sd can also select the ephemeral graph.
* For intake, set `work_items.argv_prefix` to
  `[sd, --quipu, "https://tracker.example.org", --graph, "https://example.org/project/demo"]`.
  Both lookup and creation use that scope. The service environment or
  `work_items.env` can supply the reader file setting.

Check the reader grant on both graphs. If the routed endpoint refuses
the complete substring search required for descendant checks, lifecycle
retains the merge delivery for retry. A reader credential cannot supply
missing search support.

With sd installed, run `uv run --locked --with pyoxigraph python -m pytest -q test_sd_routing.py`.
This uses temporary in-memory stores, a loopback endpoint and synthetic
credentials. It exercises both layouts without using service configuration.
