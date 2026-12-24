"""PR-flow deadlines share the existing rules and queue named crew work."""
import copy
import io
import json
from types import SimpleNamespace

import pytest
import yaml

import github_routes as gr
import github_work as gw
from test_github_routes import BASE, GREEN_AT, HEAD, PR177, REPO, ep, ts, variant, verdict
from test_github_work import cfg_doc, events_for, lines

SHA = 'f' * 64


def cfg(tmp_path, crew=False):
    doc = cfg_doc(tmp_path, crew_reviews={'enabled': crew, 'sdk_sha256': SHA, 'reviewers': ['reviewer'],
                                         'reviewer_roles': {'reviewer': 'worker'}})
    doc['repos'][REPO].update(review_after_minutes=120,
                             stale_prs={'enabled': True, 'approved_after_minutes': 120})
    return gr.parse_config(doc)


def snapshot(episodes, words=()):
    return gr.FixtureFacts(episodes, list(words), {PR177: 'author'}).snapshot(REPO, 0)


def test_green_review_and_approved_deadlines_are_two_hours(tmp_path):
    config = cfg(tmp_path)
    episodes = [ep(n) for n in BASE]
    snap = snapshot(episodes)
    start = ts(GREEN_AT)
    decisions = gr.evaluate_repo(config, config.repos[REPO], snap, [], start + 7199)
    review = decisions[gr.item_key('review', REPO, 'pr/177', HEAD)]
    assert review.verdict == gr.WAIT and review.next_check == start + 7200
    snap = snapshot(episodes, [verdict('reviewer')])
    approved = ts('2026-10-27T18:55:00Z')
    for at in (approved + 7199, approved + 7200, approved + 86400):
        decisions = gr.evaluate_repo(config, config.repos[REPO], snap, [], at)
        # A long-approved head stays lifecycle merge work; it never becomes a lead item.
        assert {d.kind for d in decisions.values()} == {'merge'}
        merge = next(iter(decisions.values()))
        assert merge.verdict == gr.READY
        record = gr.record_for(config, merge)
        assert record['assignee'] is None and json.loads(record['evidence'])['route'] == 'spawn'
    summary = gr.flow_summary(config, {REPO: snap}, approved + 7200)
    measured = summary['records'][0]
    assert measured['state'] == 'approved'
    assert measured['first_review_at'] == gr.iso(approved)
    assert measured['observed_head_to_first_review_seconds'] >= 0


def test_closed_or_changed_head_retires_approved_deadline(tmp_path):
    config = cfg(tmp_path)
    episodes = [ep(n) for n in BASE]
    old_item = gr.item_key('merge-stalled', REPO, 'pr/177', HEAD)
    for extra in [ep('pull_request.closed'), variant('pull_request.opened', 'new-head',
            props={'commitSha': 'a' * 40, 'occurredAt': '2026-10-27T19:00:00Z'})]:
        facts = gr.FixtureFacts(episodes + [extra], [verdict('reviewer')], {PR177: 'author'})
        adapter = gr.Adapter(config, facts)
        assert adapter.evaluate([old_item], ts('2026-10-27T22:00:00Z'))['records'] == []


def test_conflict_routes_only_to_declared_author_and_suppresses_merge(tmp_path):
    config = cfg(tmp_path)
    conflict = variant('pull_request.opened', 'conflict', props={
        'githubMergeable': False, 'githubMergeableState': 'dirty',
        'githubBaseSha': 'b' * 40, 'occurredAt': '2026-10-27T19:00:00Z'})
    snap = snapshot([ep(n) for n in BASE] + [conflict], [verdict('reviewer')])
    decisions = gr.evaluate_repo(config, config.repos[REPO], snap, [], ts('2026-10-27T19:01:00Z'))
    assert {d.kind for d in decisions.values()} == {'conflict'}
    record = gr.record_for(config, next(iter(decisions.values())))
    event = {**record, 'evidence': record['evidence']}
    req = gw.parse_request(event, config)
    assert req['route'] == 'administrator' and req['assignee'] == 'author'
    forged = json.loads(record['evidence'])
    forged['assignee'] = 'someone-else'
    with pytest.raises(gw.RequestError):
        gw.parse_request({**event, 'evidence': json.dumps(forged)}, config)


def test_summary_is_qualified_and_missing_pr_coverage_is_unknown(tmp_path):
    config = cfg(tmp_path)
    snap = snapshot([ep(n) for n in BASE])
    view = gr.flow_summary(config, {REPO: snap}, ts(GREEN_AT) + 7200)
    assert view['counts'] == {'needs-review': 1} and view['oldest_age_seconds'] == 7200
    assert view['records'][0]['who_must_act'] == 'non-author-reviewer'
    assert view['metrics']['main_only_repushes'] is None
    assert view['metrics']['time_to_first_review_seconds'] is None
    empty = gr.flow_summary(config, {REPO: gr.Snapshot([])}, ts(GREEN_AT))
    assert empty['state'] == 'UNKNOWN' and empty['counts'] is None


def profile(now):
    def agent(name, **kw):
        return dict(name=name, state='up', work='idle', harness='codex', available=True,
                    assignment_checked=True, **kw)
    return dict(version=1, scope='review-routing', complete=True, routing_held=False,
                delivery_sdk_sha256=SHA, observed_at=gr.iso(now), quipu_reads=6, quipu_408s=0,
                agents=[agent('author'), agent('reviewer')])


def test_crew_review_queues_once_without_ephemeral_spawn(tmp_path, monkeypatch):
    config = cfg(tmp_path, crew=True)
    now = ts(GREEN_AT) + 7200
    event = events_for(config, [ep(n) for n in BASE], now, authors={PR177: 'author'})['review']
    calls = []
    def run(argv, **kw):
        calls.append(argv)
        assert argv[1:] == ['crew', '--review-routing', '--local', '--json']
        return SimpleNamespace(returncode=0, stdout=json.dumps(profile(now)))
    monkeypatch.setattr(gw, '_run', run)
    ledger = gw.Ledger(config.ledger)
    try:
        items, spawner = gw.make_ports(config)
        for _ in range(3):
            assert gw.deliver(event, config, ledger, items, spawner, now)[0] == 0
        records = lines(tmp_path / 'items.jsonl')
        assert len(records) == 1 and records[0]['request']['assignee'] == 'reviewer'
        assert ledger.recipient(event['event_id']) == 'reviewer'
        assert len(calls) == 1 and lines(tmp_path / 'spawns.jsonl') == []
    finally:
        ledger.close()


@pytest.mark.parametrize('change', [
    'stale', 'future', 'sdk', 'timeout', 'incomplete', 'busy', 'unchecked', 'duplicate'])
def test_unknown_profile_never_assigns_a_reviewer(tmp_path, change):
    now = ts(GREEN_AT) + 7200
    observation = copy.deepcopy(profile(now))
    if change == 'stale':
        observation['observed_at'] = gr.iso(now - 91)
    elif change == 'future':
        observation['observed_at'] = gr.iso(now + 1)
    elif change == 'sdk':
        observation['delivery_sdk_sha256'] = 'a' * 64
    elif change == 'timeout':
        observation['quipu_408s'] = 1
    elif change == 'incomplete':
        observation['complete'] = False
    elif change == 'busy':
        observation['agents'][1]['work'] = 'working'
    elif change == 'unchecked':
        observation['agents'][1]['assignment_checked'] = False
    elif change == 'duplicate':
        observation['agents'].append(observation['agents'][1])
    with pytest.raises(gw.Refused):
        gw.review_recipient(observation, 'author', SHA, now, 'a' * 64, ['reviewer'])


def test_projection_replaces_atomically_and_refuses_symlinks(tmp_path):
    target = tmp_path / 'export' / 'pr-flow.json'
    gr.write_brief(target, {'state': 'UNKNOWN'})
    gr.write_brief(target, {'state': 'observed'})
    assert json.loads(target.read_text()) == {'state': 'observed'}
    assert target.stat().st_mode & 0o777 == 0o600
    assert list(target.parent.glob('.pr-flow-*')) == []
    link = tmp_path / 'link'
    link.symlink_to(target)
    with pytest.raises(ValueError):
        gr.write_brief(link, {'state': 'UNKNOWN'})
    assert json.loads(target.read_text()) == {'state': 'observed'}


def test_named_crew_handoff_has_no_ephemeral_reporting_instruction(tmp_path):
    config = cfg(tmp_path, crew=True)
    event = events_for(config, [ep(n) for n in BASE], ts(GREEN_AT) + 7200,
                       authors={PR177: 'author'})['review']
    req = gw.parse_request(event, config)
    assert 'normal crew dispatch' in gw.item_body(req)
    assert 'st agent spawn' not in gw.item_body(req)
    bad = copy.deepcopy(req)
    bad['facts']['head_sha'] = 'a' * 40
    with pytest.raises(gw.RequestError):
        gw.parse_request({**event, 'evidence': json.dumps(bad)}, config)


def legacy_stalled(config, now):
    """A merge-stalled request an older adapter left pending in the outbox."""
    snap = snapshot([ep(n) for n in BASE], [verdict('reviewer')])
    merge = next(d for d in gr.evaluate_repo(config, config.repos[REPO], snap, [], now).values()
                 if d.kind == 'merge')
    item = gr.item_key('merge-stalled', REPO, 'pr/177', HEAD)
    facts = {k: v for k, v in merge.facts.items() if k != 'lane'}
    return gr.record_for(config, gr.Decision(item, 'merge-stalled', gr.READY, None, {**facts, 'flow': {}}))


@pytest.mark.parametrize('kind', ['conflict', 'merge-stalled'])
def test_pending_stale_request_after_disable_has_no_effect(tmp_path, kind):
    config = cfg(tmp_path)
    episodes = [ep(n) for n in BASE]
    now = ts('2026-10-27T22:00:00Z')
    if kind == 'conflict':
        episodes.append(variant('pull_request.opened', 'disable-conflict', props={
            'githubMergeable': False, 'githubMergeableState': 'dirty',
            'occurredAt': '2026-10-27T19:00:00Z'}))
        snap = snapshot(episodes, [verdict('reviewer')])
        decisions = gr.evaluate_repo(config, config.repos[REPO], snap, [], now)
        event = gr.record_for(config, next(d for d in decisions.values() if d.kind == kind))
    else:
        event = legacy_stalled(config, now)
    doc = cfg_doc(tmp_path)
    disabled = gr.parse_config(doc)
    ledger = gw.Ledger(disabled.ledger)
    try:
        items, spawner = gw.make_ports(disabled)
        with pytest.raises(gw.RequestError, match='disabled'):
            gw.deliver(event, disabled, ledger, items, spawner, now)
        assert ledger.get(event['event_id']) is None
        assert lines(tmp_path / 'items.jsonl') == []
        assert lines(tmp_path / 'spawns.jsonl') == []
    finally:
        ledger.close()


def test_default_off_conflict_preserves_legacy_merge_and_review(tmp_path):
    config = gr.parse_config(cfg_doc(tmp_path))
    episodes = [ep(n) for n in BASE] + [variant('pull_request.opened', 'legacy-conflict', props={
        'githubMergeable': False, 'githubMergeableState': 'dirty',
        'occurredAt': '2026-10-27T19:00:00Z'})]
    now = ts('2026-10-27T22:00:00Z')
    for words, expected in [([verdict('reviewer')], 'merge'), ([], 'review')]:
        decisions = gr.evaluate_repo(config, config.repos[REPO], snapshot(episodes, words), [], now)
        assert expected in {d.kind for d in decisions.values()}
        assert not {'conflict', 'merge-stalled'} & {d.kind for d in decisions.values()}


@pytest.mark.parametrize("kinds", [None, "review", ["unknown"], ["review", "review"], [{}]])
def test_enabled_kinds_rejects_invalid_allowlist(tmp_path, kinds):
    doc = cfg_doc(tmp_path)
    doc['repos'][REPO]['enabled_kinds'] = kinds
    with pytest.raises(gr.ConfigError, match='enabled_kinds'):
        gr.parse_config(doc)


def test_first_lane_excludes_review_merge_and_lead_stalled_items(tmp_path):
    doc = cfg_doc(tmp_path)
    doc['defaults'] = {'enabled_kinds': ['conflict', 'merge-stalled']}
    doc['repos'][REPO]['stale_prs'] = {'enabled': True}
    config = gr.parse_config(doc)
    episodes = [ep(n) for n in BASE]
    now = ts(GREEN_AT) + 20000
    assert events_for(config, episodes, now) == {}
    # An approved, green head is landing work for the PR lifecycle, not a lead item.
    assert events_for(config, episodes, now, [verdict('reviewer')], {PR177: 'author'}) == {}
    doc['repos'][REPO]['enabled_kinds'] = []
    disabled = gr.parse_config(doc)
    assert events_for(disabled, episodes, now, [verdict('reviewer')], {PR177: 'author'}) == {}


def test_disabled_pending_request_refused_before_any_receiver_effect(tmp_path):
    config = gr.parse_config(cfg_doc(tmp_path))
    now = ts(GREEN_AT) + 20000
    event = events_for(config, [ep(n) for n in BASE], now)['review']
    doc = cfg_doc(tmp_path)
    doc['repos'][REPO]['enabled_kinds'] = ['conflict', 'merge-stalled']
    restricted = gr.parse_config(doc)
    class NoEffects:
        def __getattr__(self, name):
            pytest.fail(f'disabled work reached effect: {name}')
    with pytest.raises(gw.RequestError, match='work kind is disabled'):
        gw.deliver(event, restricted, NoEffects(), NoEffects(), NoEffects(), now)
    assert not (tmp_path / 'work.db').exists()
    assert not (tmp_path / 'items.jsonl').exists()
    assert not (tmp_path / 'spawns.jsonl').exists()



def test_review_only_candidate_respects_two_hour_deadline(tmp_path):
    doc = cfg_doc(tmp_path)
    doc['repos'][REPO].update(enabled_kinds=['review'], review_after_minutes=120)
    config = gr.parse_config(doc)
    adapter = gr.Adapter(config, gr.FixtureFacts([ep(n) for n in BASE], [], {PR177: 'author'}))
    now = ts(GREEN_AT)
    items = adapter.discover(now + 7199)
    before = adapter.evaluate(items, now + 7199)['records']
    assert len(before) == 1 and before[0]['work_kind'] == 'review'
    assert before[0]['verdict'] == gr.WAIT
    # Fresh adapter: production evaluation is snapshot-scoped, not a cached clock.
    adapter = gr.Adapter(config, gr.FixtureFacts([ep(n) for n in BASE], [], {PR177: 'author'}))
    after = adapter.evaluate(adapter.discover(now + 7200), now + 7200)['records']
    assert len(after) == 1 and after[0]['work_kind'] == 'review'
    assert after[0]['verdict'] == gr.READY


def test_render_reviewers_uses_tree_role(tmp_path):
    crew = dict(enabled=True, sdk_sha256=SHA, reviewers=['Peer', 'Other'])
    doc = cfg_doc(tmp_path, crew_reviews=crew)
    roster = dict(version=1, scope='local', complete=True, agents=[
        dict(name='peer', tree_role='lead', role='worker,reviewer'),
        dict(name='Other', tree_role='worker')])
    assert gr.render_reviewers(doc, roster) == dict(
        crew, reviewers=['Other'], reviewer_roles={'Other': 'worker'})
    with pytest.raises(gr.ConfigError, match='registry'):
        gr.render_reviewers(doc, dict(roster, complete=False))
    with pytest.raises(gr.ConfigError, match='non-lead'):
        gr.render_reviewers(doc, dict(roster, agents=roster['agents'][:1]))
    crew['reviewers'] = ['Peer']
    with pytest.raises(gr.ConfigError, match='pool'):
        gr.render_reviewers(doc, roster)


def test_rendered_worker_matches_routing_observation(tmp_path):
    crew = dict(enabled=True, sdk_sha256=SHA, reviewers=['Peer', 'Reviewer'])
    roster = dict(version=1, scope='local', complete=True, agents=[
        dict(name='peer', tree_role='lead'), dict(name='reviewer', tree_role='worker')])
    rendered = gr.render_reviewers(cfg_doc(tmp_path, crew_reviews=crew), roster)
    assert rendered['reviewer_roles'] == {'reviewer': 'worker'}
    now = ts(GREEN_AT)
    assert gw.review_recipient(profile(now), 'author', SHA, now, SHA, rendered['reviewers']) == 'reviewer'


@pytest.mark.parametrize('roles', [None, {}, {'peer': 'lead'}, {'peer': 'unknown'}])
def test_enabled_reviewers_require_non_lead_roles(tmp_path, roles):
    crew = dict(enabled=True, sdk_sha256=SHA, reviewers=['peer'], reviewer_roles=roles)
    with pytest.raises(gr.ConfigError, match='non-lead'):
        gr.parse_config(cfg_doc(tmp_path, crew_reviews=crew))


@pytest.mark.parametrize('source', ['--config', '--config-json'])
def test_render_reviewers_cli(tmp_path, monkeypatch, capsys, source):
    crew = dict(enabled=True, sdk_sha256=SHA, reviewers=['Peer', 'Other'])
    doc = cfg_doc(tmp_path, crew_reviews=crew)
    roster = dict(version=1, scope='local', complete=True, agents=[
        dict(name='Peer', tree_role='lead'), dict(name='Other', tree_role='worker')])
    monkeypatch.setattr('sys.stdin', io.StringIO(json.dumps(roster)))
    if source == '--config':
        path = tmp_path / 'candidate.yaml'
        path.write_text(yaml.safe_dump(doc))
        value = str(path)
    else:
        value = json.dumps(doc)
    assert gr.main([source, value, '--render-reviewers']) == 0
    output = capsys.readouterr()
    assert ('deprecated' in output.err) == (source == '--config')
    assert yaml.safe_load(output.out) == {'crew_reviews': dict(
        crew, reviewers=['Other'], reviewer_roles={'Other': 'worker'})}


def test_legacy_stalled_request_is_received_without_a_lead_item_or_spawn(tmp_path):
    config = cfg(tmp_path)
    now = ts('2026-10-27T22:00:00Z')
    event = legacy_stalled(config, now)
    assert event['assignee'] is None
    ledger = gw.Ledger(config.ledger)
    try:
        items, spawner = gw.make_ports(config)
        for _ in range(2):
            code, message = gw.deliver(event, config, ledger, items, spawner, now)
            assert code == 0 and 'PR lifecycle' in message
        assert ledger.get(event['event_id']) is None
        assert lines(tmp_path / 'items.jsonl') == []
        assert lines(tmp_path / 'spawns.jsonl') == []
    finally:
        ledger.close()


def test_only_decisions_and_declared_authors_name_a_person(tmp_path):
    """Lifecycle work carries no person as event recipient; decisions keep the administrator."""
    config = cfg(tmp_path)
    now = ts('2026-10-27T22:00:00Z')
    seen = {}
    for words, extra in [([], []), ([verdict('reviewer')], []), ([verdict('reviewer')], [
            variant('pull_request.opened', 'route-conflict', props={
                'githubMergeable': False, 'githubMergeableState': 'dirty',
                'occurredAt': '2026-10-27T19:00:00Z'})])]:
        snap = snapshot([ep(n) for n in BASE] + extra, words)
        for d in gr.evaluate_repo(config, config.repos[REPO], snap, [], now).values():
            seen[d.kind] = gr.record_for(config, d)['assignee']
    assert seen == {'review': None, 'merge': None, 'conflict': 'author'}
    outside = gr.Decision(gr.item_key('outside-contribution', REPO, 'pr/177', HEAD), 'outside-contribution',
                          gr.READY, None, {'head_sha': HEAD, 'outside': True})
    record = gr.record_for(config, outside)
    assert record['assignee'] == config.administrator
    assert json.loads(record['evidence'])['route'] == 'administrator'
