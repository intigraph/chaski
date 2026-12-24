"""One GitHub tick's REST allowance, shared with the downstream event drain.

Keep reads in plain gh api form so a conditional GET transport can validate
ETags across ticks. Never serve a stale answer locally across observations.
"""
from __future__ import annotations

import json
import subprocess
import sys

from forge_providers import provider_for


class Deferred(Exception):
    """The next observation must try again. This is not a review verdict."""


class TickBudget:
    def __init__(self, limit: int, reserve: int, gh: str = "gh"):
        if type(limit) is not int or type(reserve) is not int or min(limit, reserve) < 0:
            raise ValueError("invalid REST budget")
        self.remaining = limit
        self.reserve = reserve
        self.gh = gh
        self.reviews = {}
        # Leave at least half the allocation for the durable event stream.
        self.probes = limit // 2

    def _read(self, path):
        result = subprocess.run([self.gh, "api", path], capture_output=True,
                                text=True, timeout=30, check=True)
        return json.loads(result.stdout)

    def get(self, path):
        if not self.probes or not self.remaining:
            raise Deferred("supplemental read limit")
        try:
            free = self._read("rate_limit")["resources"]["core"]["remaining"]
        except (OSError, subprocess.SubprocessError, KeyError, TypeError, ValueError) as exc:
            self.remaining = 0
            raise Deferred("quota unknown") from exc
        if type(free) is not int or free <= self.reserve:
            self.remaining = 0
            raise Deferred("core reserve")
        self.remaining = min(self.remaining, free - self.reserve) - 1
        self.probes -= 1
        return self._read(path)

    def requires_review(self, action):
        if not provider_for(action.get("forge", "github")).requires_workflow_proof:
            return False
        key = (action["repo"], action["pr"], action["head"])
        if key not in self.reviews:
            try:
                self.reviews[key] = self._workflow_change(*key)
            except (Deferred, OSError, subprocess.SubprocessError, ValueError,
                    KeyError, TypeError, AttributeError) as exc:
                print(f"workflow review deferred for {key[0]}#{key[1]} ({type(exc).__name__})",
                      file=sys.stderr)
                self.reviews[key] = False
        return self.reviews[key]

    def _workflow_change(self, repo, number, head):
        endpoint = f"repos/{repo}/pulls/{number}"
        if self.get(endpoint)["head"]["sha"] != head:
            return False
        # One explicit page per debit. Do not hide unbounded calls in --paginate.
        for page in range(1, 31):
            rows = self.get(f"{endpoint}/files?per_page=100&page={page}")
            if not isinstance(rows, list):
                raise ValueError("file page unknown")
            if any(path.startswith((".github/workflows/", ".forgejo/workflows/"))
                   for row in rows for path in (row["filename"], row.get("previous_filename") or "")):
                # This is a freshness fence, not a duplicate discovery lookup.
                return self.get(endpoint)["head"]["sha"] == head
            if len(rows) < 100:
                return False
        raise Deferred("file page bound")

    def drain_args(self):
        return ["--github-rest-budget", str(self.remaining), str(self.reserve)]
