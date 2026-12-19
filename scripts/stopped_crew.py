"""Read local ownership and report evidence in the drain environment."""
import json
import math
import subprocess
import sys
from pathlib import Path


def stopped_names(cards, panes):
    # Match both pane IDs and session names, as in Tmux.exists, in one checked read.
    result = subprocess.run(panes._cmd("list-panes", "-a", "-F", "#{pane_id}\t#{session_name}"),
                            capture_output=True, text=True, timeout=5, check=True)
    rows = [line.split("\t") for line in result.stdout.splitlines()]
    if result.stderr or not rows or any(len(row) != 2 or not all(row) for row in rows):
        raise ValueError("incomplete pane census")
    live = {value for row in rows for value in row}
    names = [card.name for card in cards]
    if len(names) != len(set(names)):
        raise ValueError("ambiguous owner")
    return [card.name for card in cards if not card.pane or card.pane not in live]


def report_verdicts(root, rows):
    """Use the drain's report history and predicate, excluding unrelated gates."""
    from shantytown import ephemeral as eph, ephemeral_archive as archive, recruit

    items = {row["id"] for row in rows}

    def relevant(rec):
        return rec["job"] == "task" and rec["item"] in items

    def unreadable(reason):
        raise ValueError(reason)

    # records() skips unreadable files. Check coverage against the ledger
    # inventory, including archived files missing from the lookup index.
    index = archive.index_rows(root)
    expected = {name for name, rec in index.items() if relevant(rec)}
    for _, filename in eph.ledger_entries(eph.ledger_dir(root), on_error=unreadable):
        if filename and filename.startswith(eph.PREFIX) and filename.endswith(".json"):
            name = filename[:-5]
            if name not in index:
                expected.add(name)
    records = eph.records(root, include_archive=True, where=relevant)
    invalid = set()
    for name in expected.difference(rec["name"] for rec in records):
        if name not in index:
            raise ValueError("unattributed gap in job history")
        invalid.add(index[name]["item"])

    for rec in records:
        if not relevant(rec):
            continue
        ended = rec.get("ended_at")
        if rec["state"] == eph.DONE:
            if (type(ended) not in (float, int) or not math.isfinite(ended)
                    or not isinstance(rec.get("result"), dict)
                    or rec["result"].get("verdict") not in eph.job_verdicts(rec)):
                invalid.add(rec["item"])
        elif rec["state"] not in (eph.LAUNCHING, eph.LIVE, eph.ENDING):
            invalid.add(rec["item"])
    done, blocked = recruit._latest_reports(records)
    state = recruit.State(done=frozenset(done), blocked_reports=blocked,
                          pr_heads={row["repo"]: [] for row in rows})
    verdicts = []
    for row in rows:
        reason = recruit.skip_reason(row, state)
        if row["id"] in invalid:
            verdicts.append("unknown")
        else:
            verdicts.append(reason or "clear")
    return verdicts


def main(root):
    from shantytown.files import FilesRegistry
    from shantytown.tmux import Tmux, declared_socket

    cards = list(FilesRegistry(root / "crew").all().exact())
    panes = Tmux(socket=declared_socket(root), root=root)
    print(json.dumps(stopped_names(cards, panes)))


if __name__ == "__main__":
    if sys.argv[2:] == ["--reports"]:
        print(json.dumps(report_verdicts(Path(sys.argv[1]), json.load(sys.stdin))))
    else:
        main(Path(sys.argv[1]))
