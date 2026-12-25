"""Names that belong to one deployment, never to the package.

CHASKI_OPERATOR_CONFIG names one YAML file:

    operator_names: [sam]                               # people who hold work
    legacy_vocabulary: https://example.org/ontology/    # address of older stored facts

Without the variable the neutral values below apply. A variable that names a
missing or invalid file stops the process: a deployment must never lose its
hold labels, or read an empty graph, because a file is absent.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

ENV = "CHASKI_OPERATOR_CONFIG"
NEUTRAL_VOCABULARY = "urn:chaski:legacy:"


class SettingsError(ValueError):
    pass


@dataclass(frozen=True)
class OperatorSettings:
    operator_names: tuple[str, ...] = ("operator",)
    legacy_vocabulary: str = NEUTRAL_VOCABULARY

    @property
    def hold_labels(self) -> frozenset[str]:
        return frozenset("needs-" + name for name in self.operator_names)

    @property
    def reserved_owners(self) -> frozenset[str]:
        return frozenset({"human", *self.operator_names})

    @property
    def question_prefixes(self) -> tuple[str, ...]:
        return tuple("ask " + name for name in self.operator_names)


def load(env=None) -> OperatorSettings:
    path = (os.environ if env is None else env).get(ENV)
    if path is None:
        return OperatorSettings()
    try:
        doc = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise SettingsError(f"{ENV}: cannot read the operator settings ({type(exc).__name__})") from exc
    if not isinstance(doc, dict) or set(doc) != {"operator_names", "legacy_vocabulary"}:
        raise SettingsError(f"{ENV}: expected exactly operator_names and legacy_vocabulary")
    names, vocabulary = doc["operator_names"], doc["legacy_vocabulary"]
    if not isinstance(names, list) or not names or not all(
            isinstance(n, str) and re.fullmatch(r"[a-z][a-z0-9-]{0,31}", n) for n in names):
        raise SettingsError(f"{ENV}: operator_names must be a non-empty list of lowercase names")
    if not isinstance(vocabulary, str) or not re.fullmatch(r"(?:https?://|urn:)[^\s<>\"{}|\\^`]+[/#:]", vocabulary):
        raise SettingsError(f"{ENV}: legacy_vocabulary must be an absolute IRI ending in /, # or :")
    return OperatorSettings(tuple(names), vocabulary)


SETTINGS = load()
