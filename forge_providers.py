"""Forge policy and dispatch for PR readers, routing and landing.

Callers supply the configured transports so selecting a provider never reads
credentials or falls back to another client on failure.
"""
import os
import re
from urllib.parse import urlsplit


class PullRequests:
    def pull_url(self, cfg, repo, number):
        origin = (self.origin(cfg.forgejo_url) or "").rstrip("/")
        return f"{origin}/{repo}/{self.pull_route}/{number}"

    def comment_path(self, repo, number):
        return f"repos/{repo}/issues/{number}/comments"


class GitHub(PullRequests):
    name = "github"
    label = "GitHub"
    workflow_type = "GitHubWorkflowRun"
    branch_oid = "sha"
    pull_route = "pull"
    closed_sort = "sort=updated&direction=desc&per_page=50"
    landing_lane = "pr-risk-arm"
    supports_publications = True
    tick_budget_s = None  # its reader cannot resume a partial inventory
    supports_deadlines = True
    supports_diff_bound = True
    supports_release_bot = True
    trusts_change_comments = True
    requires_complete_thread = False
    requires_workflow_proof = True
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

    def post_comment(self, cfg, repo, number, message, timeout, github, forgejo):
        return github(cfg, self.comment_path(repo, number), message, timeout)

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

    def hold_label_time(self, cfg, root, get, pages, timestamp):
        events = get(cfg, root + "/events?per_page=100&page=1")
        if not isinstance(events, list) or len(events) >= 100:
            raise ValueError
        stamp, action = max((timestamp(e["created_at"]), e["event"]) for e in events
                            if e["event"] in ("labeled", "unlabeled") and e["label"]["name"] == "hold")
        if action != "labeled":
            raise ValueError
        return stamp

    def hold_workflow(self, cfg, pr, read_files):
        return pr.get("workflow_change")

    def hold_merge_state(self, current):
        return current.get("mergeable_state")

    def check_job(self, context, gates):
        return context

    def census(self, cfg, github, forgejo):
        return github(cfg)

    def merge_proofs(self, cfg, prs, enrich):
        return enrich(cfg, prs)

    def landing(self, cfg, pr, verdicts, checks, jobs, direct):
        return jobs

    def landing_facts(self, cfg, prs, github, forgejo):
        return github(cfg, prs)


class Forgejo(PullRequests):
    name = "forgejo"
    label = "Forgejo"
    workflow_type = "ForgejoWorkflowRun"
    branch_oid = "id"
    pull_route = "pulls"
    closed_sort = "sort=recentupdate&limit=50"
    landing_lane = "pr-risk-merge"
    supports_publications = False
    tick_budget_s = 75
    supports_deadlines = False
    supports_diff_bound = False
    supports_release_bot = False
    trusts_change_comments = False
    requires_complete_thread = True
    requires_workflow_proof = False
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

    def post_comment(self, cfg, repo, number, message, timeout, github, forgejo):
        return forgejo(cfg, self.comment_path(repo, number), message, timeout)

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

    def hold_label_time(self, cfg, root, get, pages, timestamp):
        # The current label set establishes the direction of the last timeline change.
        events = pages(cfg, root + "/timeline", get, stable=True)
        return max(timestamp(e["created_at"]) for e in events
                   if e["type"] == "label" and e["label"]["name"] == "hold")

    def hold_workflow(self, cfg, pr, read_files):
        return read_files(cfg, pr)

    def hold_merge_state(self, current):
        return None

    def check_job(self, context, gates):
        if context.count(" / ") > 1:
            # Either the workflow or the job can contain the separator.
            name = re.sub(r" \([a-zA-Z0-9_]+\)$", "", context)
            if context not in gates and any(name.endswith(" / " + gate) for gate in gates):
                return None
            return context
        match = re.fullmatch(r".+? / (.+) \([a-zA-Z0-9_]+\)", context)
        return match[1] if match else context

    def census(self, cfg, github, forgejo):
        return forgejo(cfg)

    def merge_proofs(self, cfg, prs, enrich):
        return prs

    def landing(self, cfg, pr, verdicts, checks, jobs, direct):
        return direct(cfg, pr, verdicts, checks, jobs)

    def landing_facts(self, cfg, prs, github, forgejo):
        return forgejo(cfg, prs)


_GITHUB = GitHub()
_FORGEJO = Forgejo()
_REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_PROVIDERS = {provider.name: provider for provider in (_GITHUB, _FORGEJO)}


def provider_for(name: str) -> GitHub | Forgejo:
    if not isinstance(name, str) or name not in _PROVIDERS:
        raise ValueError("unsupported forge")
    return _PROVIDERS[name]


def triage_provider(rules):
    return _FORGEJO if rules.forgejo_url else _GITHUB


def supports_deadlines(name):
    return isinstance(name, str) and name in _PROVIDERS and provider_for(name).supports_deadlines


def repository_key(name: str, forge: str | None = None) -> str:
    """`forge:owner/name` in lower case, the only form repositories are compared in.

    Both forges resolve names without regard to case. The forge comes from the
    prefix or the argument; neither, or two that differ, is an error.
    """
    prefix, separator, repo = name.partition(":")
    if not separator:
        prefix, repo = forge, name
    elif forge is not None and forge != prefix:
        raise ValueError("repository forge differs from its prefix")
    if not _REPOSITORY.fullmatch(repo):
        raise ValueError("repository must be owner/name")
    return f"{provider_for(prefix).name}:{repo.lower()}"


def configured_repository_key(name: str) -> str:
    """The key of a repository in settings, where a bare name means GitHub."""
    return repository_key(name, None if ":" in name else _GITHUB.name)
