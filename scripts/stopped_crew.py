"""Read stopped local owners in the drain's environment, using its registry and socket."""
import json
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


def main(root):
    from shantytown.files import FilesRegistry
    from shantytown.tmux import Tmux, declared_socket

    cards = list(FilesRegistry(root / "crew").all().exact())
    panes = Tmux(socket=declared_socket(root), root=root)
    print(json.dumps(stopped_names(cards, panes)))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
