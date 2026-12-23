"""Forge policy and dispatch for PR readers, routing and landing.

Callers supply the configured transports so selecting a provider never reads
credentials or falls back to another client on failure.
"""
import os
from urllib.parse import urlsplit


class GitHub:
    name = "github"
    label = "GitHub"
    workflow_type = "GitHubWorkflowRun"
    branch_oid = "sha"
    pull_route = "pull"
    closed_sort = "sort=updated&direction=desc&per_page=50"
    landing_lane = "pr-risk-arm"
    supports_publications = True
    supports_deadlines = True
    supports_diff_bound = True
    supports_release_bot = True
    trusts_change_comments = True
    requires_complete_thread = False
    requires_workflow_proof = True
    batch_reservation = False
    requires_origin = False
    action_fields = {}
    webhook_prefix = "HTTP_X_GITHUB_"
    webhook_signature = "HTTP_X_HUB_SIGNATURE_256"
    webhook_digest_prefix = "sha256="
    # Forgejo also sends GitHub-compatible headers. Its own reveal a misroute.
    webhook_foreign_headers = ("HTTP_X_FORGEJO_SIGNATURE",)

    def supports_work(self, kind):
        return True

    def identity(self, repo):
        return repo

    def origin(self, configured):
        return "https://github.com"

    def cursor_host(self, cfg):
        return "github.com"

    def references(self, cfg):
        yield self.name, self.cursor_host(cfg), self.pull_route
        if cfg.forgejo_url:
            yield from _FORGEJO.references(cfg)

    def association(self, pr):
        return pr.get("author_association")

    def merge_read(self, cfg, path, github, forgejo):
        return github(cfg, path)

    def triage_read(self, rules, path, github, forgejo):
        return github(path)

    def related_pulls(self, read, rules, sha):
        return read(rules, f"commits/{sha}/pulls?per_page=100")

    def merged(self, pull):
        return bool(pull.get("merged_at"))

    def inventory(self, cfg, list_open, details, forgejo):
        inventory = list_open(cfg)
        return inventory, details(cfg, inventory)

    def census(self, cfg, github, forgejo):
        return github(cfg)

    def merge_proofs(self, cfg, prs, enrich):
        return enrich(cfg, prs)

    def landing(self, cfg, pr, verdicts, checks, jobs, direct):
        return jobs


class Forgejo:
    name = "forgejo"
    label = "Forgejo"
    workflow_type = "ForgejoWorkflowRun"
    branch_oid = "id"
    pull_route = "pulls"
    closed_sort = "sort=recentupdate&limit=50"
    landing_lane = "pr-risk-merge"
    supports_publications = False
    supports_deadlines = False
    supports_diff_bound = False
    supports_release_bot = False
    trusts_change_comments = False
    requires_complete_thread = True
    requires_workflow_proof = False
    batch_reservation = True
    requires_origin = True
    action_fields = {"forge": name}
    webhook_prefix = "HTTP_X_FORGEJO_"
    webhook_signature = "HTTP_X_FORGEJO_SIGNATURE"
    webhook_digest_prefix = ""
    webhook_foreign_headers = ()

    def supports_work(self, kind):
        return kind == "triage"

    def identity(self, repo):
        return f"{self.name}:{repo}"

    def origin(self, configured):
        return configured

    def cursor_host(self, cfg):
        return cfg.forgejo_url

    def references(self, cfg):
        if cfg.forgejo_url:
            yield self.name, urlsplit(cfg.forgejo_url).netloc.lower(), self.pull_route

    def association(self, pr):
        return None

    def merge_read(self, cfg, path, github, forgejo):
        if not os.environ.get(cfg.forgejo_token_env, "").strip():
            raise RuntimeError("merge observation requires Forgejo authentication")
        return forgejo(cfg, path)

    def triage_read(self, rules, path, github, forgejo):
        return forgejo(rules, path)

    def related_pulls(self, read, rules, sha):
        return [read(rules, f"commits/{sha}/pull")]

    def merged(self, pull):
        return bool(pull.get("merged_at")) and pull.get("merged") is True

    def inventory(self, cfg, list_open, details, forgejo):
        return None, forgejo(cfg)

    def census(self, cfg, github, forgejo):
        return forgejo(cfg)

    def merge_proofs(self, cfg, prs, enrich):
        return prs

    def landing(self, cfg, pr, verdicts, checks, jobs, direct):
        return direct(cfg, pr, verdicts, checks, jobs)


_GITHUB = GitHub()
_FORGEJO = Forgejo()
_PROVIDERS = {provider.name: provider for provider in (_GITHUB, _FORGEJO)}


def provider_for(name: str) -> GitHub | Forgejo:
    if not isinstance(name, str) or name not in _PROVIDERS:
        raise ValueError("unsupported forge")
    return _PROVIDERS[name]


def triage_provider(rules):
    return _FORGEJO if rules.forgejo_url else _GITHUB


def supports_deadlines(name):
    return isinstance(name, str) and name in _PROVIDERS and provider_for(name).supports_deadlines


def repository_from_identity(identity: str) -> str:
    """Only canonical provider identities can match live PR jobs."""
    prefix, separator, repo = identity.partition(":")
    if not separator:
        return identity
    provider = _PROVIDERS.get(prefix)
    return repo if provider and provider.identity(repo) == identity else ""
