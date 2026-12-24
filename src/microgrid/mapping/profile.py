"""Mapping profiles loaded from YAML. Everything that can be checked without data is checked here."""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass
from fractions import Fraction
from itertools import product
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

from microgrid.mapping.errors import MappingError
from microgrid.mapping.functions import get_transform
from microgrid.mapping.units import conversion_factor
from microgrid.ontology import Concept, Ontology, OntologyError, load_ontology

_TOP_REQUIRED = ("profile", "profile_version", "source", "ontology_version", "unmapped_values", "fields")
_TOP_OPTIONAL = ("family_patterns",)
_PATTERN_REQUIRED = ("family", "from", "unit", "fuels", "end_uses", "unmapped_fields")
_DEFAULT_KEYS = ("default", "default_is_estimate")
# the key that says what kind of rule it is -> (other required keys, optional keys)
_RULE_KEYS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "from": ((), ("unit", "values", "missing_tokens", *_DEFAULT_KEYS)),
    "constant": ((), ("is_estimate",)),
    "function": (("inputs",), ("args", "is_estimate", "missing_tokens", *_DEFAULT_KEYS)),
}
_ON_UNMAPPED = ("fail", "report")

Pairs = tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class FieldRule:
    """How one concept is filled. ``default`` and ``constant`` are in the concept's unit; None means not given."""

    concept: str
    kind: str  # "rename", "values", "constant", "function" or "pattern"
    inputs: tuple[str, ...] = ()  # source fields
    unit: str | None = None  # source unit, where stated
    factor: Fraction = Fraction(1)  # source unit to the concept's unit
    values: tuple[tuple[Any, str], ...] = ()
    constant: Any = None
    function: str | None = None
    args: tuple[tuple[str, Any], ...] = ()
    is_estimate: bool = False  # every value the rule itself gives is an estimate
    default: Any = None
    default_is_estimate: bool = False
    missing_tokens: tuple[str, ...] = ()


@dataclass(frozen=True)
class FamilyPattern:
    """One rule for many source fields whose names differ only by a fuel and an end-use token."""

    family: str
    template: str
    unit: str
    factor: Fraction
    fuels: Pairs  # (token in the source, fuel in the ontology)
    end_uses: Pairs
    unmapped_fields: str  # "fail" or "report"
    targets: tuple[tuple[str, tuple[str, str, str]], ...]  # source field -> (concept, fuel token, end-use token)
    missing_tokens: tuple[str, ...] = ()

    @property
    def parts(self) -> tuple[str, str, str]:
        """The literal text before, between and after the two placeholders."""
        before, _, middle, _, after = _split(self.template)
        return before, middle, after


@dataclass(frozen=True)
class MappingProfile:
    name: str
    version: int
    source: tuple[tuple[str, Any], ...]
    ontology_version: int
    unmapped_values: str  # "fail" or "report"
    rules: tuple[FieldRule, ...]
    patterns: tuple[FamilyPattern, ...] = ()


class _StrictLoader(yaml.SafeLoader):
    """SafeLoader that refuses a key written twice in one mapping, and merge keys, which can hide one."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        seen = set()
        for key_node, _ in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                raise MappingError(f"YAML merge keys (<<) are not supported{key_node.start_mark}")
            if isinstance(key_node, yaml.ScalarNode):
                key = self.construct_object(key_node)
                if key in seen:
                    raise MappingError(f"key {key!r} is written twice{key_node.start_mark}")
                seen.add(key)
        return super().construct_mapping(node, deep)


def _mapping(raw: Any, where: str, required: tuple[str, ...], optional: tuple[str, ...] = ()) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise MappingError(f"{where}: must be a mapping, got {raw!r}")
    unknown = sorted(str(k) for k in raw if k not in required and k not in optional)
    if unknown:
        raise MappingError(f"{where}: unknown key(s) {unknown}; allowed here: {[*required, *optional]}")
    missing = [k for k in required if k not in raw]
    if missing:
        raise MappingError(f"{where}: missing required key(s) {missing}")
    return raw


def _text(raw: Any, where: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise MappingError(f"{where}: must be non-empty text, got {raw!r}")
    return raw


def _texts(raw: Any, where: str) -> tuple[str, ...]:
    if not isinstance(raw, list) or not raw or not all(isinstance(v, str) for v in raw):
        raise MappingError(f"{where}: must be a non-empty list of text, got {raw!r}")
    repeated = sorted(v for v, n in Counter(raw).items() if n > 1)
    if repeated:
        raise MappingError(f"{where}: listed twice: {repeated}")
    return tuple(raw)


def _choice(raw: Any, where: str, allowed: tuple[str, ...]) -> str:
    if raw not in allowed:
        raise MappingError(f"{where}: must be one of {list(allowed)}, got {raw!r}")
    return raw


def _flag(raw: Any, where: str) -> bool:
    if not isinstance(raw, bool):
        raise MappingError(f"{where}: must be true or false, got {raw!r}")
    return raw


def _is_scalar(v: Any) -> bool:
    return isinstance(v, (str, int)) or (isinstance(v, float) and math.isfinite(v))


def _source(raw: Any) -> tuple[tuple[str, Any], ...]:
    if not isinstance(raw, dict) or not raw:
        raise MappingError(f"source: must be a non-empty mapping, got {raw!r}")
    for k, v in raw.items():
        if not isinstance(k, str) or not _is_scalar(v):
            raise MappingError(f"source: {k!r} must be a name with one text or number value, got {v!r}")
    return tuple(raw.items())


def _args(raw: Any, where: str) -> tuple[tuple[str, Any], ...]:
    def ok(v: Any) -> bool:
        return _is_scalar(v) or (
            isinstance(v, dict) and all(isinstance(k, str) and _is_scalar(x) for k, x in v.items())
        )

    if not isinstance(raw, dict) or not all(isinstance(k, str) and ok(v) for k, v in raw.items()):
        raise MappingError(f"{where}: must map names to plain values or to one table of them, got {raw!r}")
    return tuple(raw.items())


def _own_value(concept: Concept, raw: Any, where: str) -> Any:
    """A constant or default: written in the profile, so already in the concept's unit and values."""
    if raw is None:
        raise MappingError(f"{where}: must have a value")
    problems = concept.validate(pd.Series([raw], dtype=object))
    if problems:
        raise MappingError(f"{where}: {raw!r} does not fit the concept ({problems[0].message})")
    return raw


def _values(raw: Any, concept: Concept, where: str) -> tuple[tuple[Any, str], ...]:
    if concept.dtype != "category":
        raise MappingError(f"{where}: values is only for category concepts, and this one is a {concept.dtype}")
    if not isinstance(raw, dict) or not raw or not all(_is_scalar(k) for k in raw):
        raise MappingError(f"{where}: values must be a non-empty mapping from source values, got {raw!r}")
    for source, target in raw.items():
        if target not in concept.allowed_values:
            allowed = list(concept.allowed_values)
            raise MappingError(f"{where}: values: {source!r} maps to {target!r}, which is not one of {allowed}")
    return tuple(raw.items())


def _parse_rule(key: Any, raw: Any, ontology: Ontology) -> FieldRule:
    try:
        concept = ontology.concept(key)
    except OntologyError as exc:
        raise MappingError(f"fields: {exc}") from exc
    where = f"fields: {key}"
    if not isinstance(raw, dict):
        raise MappingError(f"{where}: must be a mapping, got {raw!r}")
    starts = [k for k in _RULE_KEYS if k in raw]
    if len(starts) != 1:
        raise MappingError(f"{where}: needs exactly one of {list(_RULE_KEYS)}, got {starts}")
    start = starts[0]
    required, optional = _RULE_KEYS[start]
    doc = _mapping(raw, where, (start, *required), optional)

    out: dict[str, Any] = {"concept": key, "kind": start}
    if "missing_tokens" in doc:
        out["missing_tokens"] = _texts(doc["missing_tokens"], f"{where}: missing_tokens")
    if "is_estimate" in doc:
        out["is_estimate"] = _flag(doc["is_estimate"], f"{where}: is_estimate")
    if ("default" in doc) != ("default_is_estimate" in doc):
        raise MappingError(f"{where}: default and default_is_estimate must be given together")
    if "default" in doc:
        out["default"] = _own_value(concept, doc["default"], f"{where}: default")
        out["default_is_estimate"] = _flag(doc["default_is_estimate"], f"{where}: default_is_estimate")

    if start == "constant":
        out["constant"] = _own_value(concept, doc["constant"], f"{where}: constant")
    elif start == "from":
        out["kind"] = "values" if "values" in doc else "rename"
        out["inputs"] = (_text(doc["from"], f"{where}: from"),)
        if "values" in doc:
            out["values"] = _values(doc["values"], concept, where)
            both = [s for s, _ in out["values"] if s in out.get("missing_tokens", ())]
            if both:
                raise MappingError(f"{where}: {both} is in both values and missing_tokens")
        if "unit" in doc:
            out["unit"], out["factor"] = _unit(doc["unit"], concept.unit, where)
    else:
        out["function"] = _text(doc["function"], f"{where}: function")
        out["inputs"] = _texts(doc["inputs"], f"{where}: inputs")
        out["args"] = _args(doc.get("args", {}), f"{where}: args")
        _check_function(out["function"], len(out["inputs"]), dict(out["args"]), where)
    return FieldRule(**out)


def _unit(raw: Any, target: str | None, where: str) -> tuple[str, Fraction]:
    unit = _text(raw, f"{where}: unit")
    if target is None:
        raise MappingError(f"{where}: unit {unit!r} given, but the concept has no unit")
    try:
        return unit, conversion_factor(unit, target)
    except MappingError as exc:
        raise MappingError(f"{where}: {exc}") from exc


def _check_function(name: str, n_inputs: int, args: dict[str, Any], where: str) -> None:
    """Call the function with no rows, so a wrong name, number of inputs or argument fails now and not at import."""
    try:
        get_transform(name)(*(pd.Series([], dtype=object) for _ in range(n_inputs)), **args)
    except MappingError as exc:
        raise MappingError(f"{where}: {exc}") from exc
    except Exception as exc:
        raise MappingError(f"{where}: function {name!r} does not accept these inputs and args: {exc}") from exc


def _tokens(raw: Any, allowed: tuple[tuple[str, str], ...], where: str) -> Pairs:
    if not isinstance(raw, dict) or not raw or not all(isinstance(k, str) and k for k in raw):
        raise MappingError(f"{where}: must be a non-empty mapping from text in the field names, got {raw!r}")
    known = [k for k, _ in allowed]
    for token, target in raw.items():
        if target not in known:
            raise MappingError(f"{where}: {token!r} maps to {target!r}, which is not one of {known}")
    return tuple(raw.items())


def _parse_pattern(raw: Any, i: int, ontology: Ontology) -> FamilyPattern:
    where = f"family_patterns[{i}]"
    doc = _mapping(raw, where, _PATTERN_REQUIRED, ("missing_tokens",))
    family = next((f for f in ontology.families if f.key == doc["family"]), None)
    if family is None:
        known = [f.key for f in ontology.families]
        raise MappingError(f"{where}: {doc['family']!r} is not a concept family; known: {known}")
    template = _text(doc["from"], f"{where}: from")
    if template.count("{fuel}") != 1 or template.count("{end_use}") != 1:
        raise MappingError(f"{where}: from must hold {{fuel}} and {{end_use}} exactly once each, got {template!r}")
    if any(c in template.replace("{fuel}", "").replace("{end_use}", "") for c in "{}"):
        raise MappingError(f"{where}: from has a brace that is not part of {{fuel}} or {{end_use}}: {template!r}")
    if "}{" in template:
        raise MappingError(f"{where}: {{fuel}} and {{end_use}} must be separated by other text: {template!r}")
    unit, factor = _unit(doc["unit"], family.unit, where)
    fuels = _tokens(doc["fuels"], family.fuels, f"{where}: fuels")
    end_uses = _tokens(doc["end_uses"], family.end_uses, f"{where}: end_uses")

    members = {m.key for m in family.members}
    targets: dict[str, tuple[str, str, str]] = {}
    for (fuel_token, fuel), (use_token, use) in product(fuels, end_uses):
        concept = f"{family.key}.{fuel}.{use}"
        if concept not in members:
            continue
        field = _fill(template, fuel_token, use_token)
        if field in targets:
            raise MappingError(f"{where}: source field {field!r} can be read as more than one fuel and end use")
        targets[field] = (concept, fuel_token, use_token)
    return FamilyPattern(
        family=family.key,
        template=template,
        unit=unit,
        factor=factor,
        fuels=fuels,
        end_uses=end_uses,
        unmapped_fields=_choice(doc["unmapped_fields"], f"{where}: unmapped_fields", _ON_UNMAPPED),
        targets=tuple(targets.items()),
        missing_tokens=_texts(doc["missing_tokens"], f"{where}: missing_tokens") if "missing_tokens" in doc else (),
    )


def _fill(template: str, fuel: str, end_use: str) -> str:
    # Split first: a token may itself contain a brace.
    return "".join({"{fuel}": fuel, "{end_use}": end_use}.get(p, p) for p in _split(template))


def _split(template: str) -> list[str]:
    first, second = sorted(("{fuel}", "{end_use}"), key=template.index)
    before, rest = template.split(first)
    middle, after = rest.split(second)
    return [before, first, middle, second, after]


def _version(raw: Any, where: str) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 1:
        raise MappingError(f"{where}: must be a whole number from 1 up, got {raw!r}")
    return raw


def parse_profile(doc: Any, ontology: Ontology) -> MappingProfile:
    raw = _mapping(doc, "profile file", _TOP_REQUIRED, _TOP_OPTIONAL)
    ontology_version = _version(raw["ontology_version"], "ontology_version")
    if ontology_version != ontology.version:
        raise MappingError(f"ontology_version is {ontology_version}, but the ontology loaded is {ontology.version}")
    if not isinstance(raw["fields"], dict):
        raise MappingError(f"fields: must be a mapping, got {raw['fields']!r}")
    rules = tuple(_parse_rule(k, v, ontology) for k, v in raw["fields"].items())
    raw_patterns = raw.get("family_patterns", [])
    if not isinstance(raw_patterns, list):
        raise MappingError(f"family_patterns: must be a list, got {raw_patterns!r}")
    patterns = tuple(_parse_pattern(p, i, ontology) for i, p in enumerate(raw_patterns))
    if not rules and not patterns:
        raise MappingError("the profile has no rules: fields and family_patterns are both empty")
    reached = {concept for p in patterns for _, (concept, _, _) in p.targets}
    twice = [r.concept for r in rules if r.concept in reached]
    if twice:
        raise MappingError(f"{twice}: two rules for one concept, one in fields and one through family_patterns")
    return MappingProfile(
        name=_text(raw["profile"], "profile"),
        version=_version(raw["profile_version"], "profile_version"),
        source=_source(raw["source"]),
        ontology_version=ontology_version,
        unmapped_values=_choice(raw["unmapped_values"], "unmapped_values", _ON_UNMAPPED),
        rules=rules,
        patterns=patterns,
    )


def load_profile(path: Path | str, ontology: Ontology | None = None) -> MappingProfile:
    """Load and strictly check a mapping profile against ``ontology`` (the shipped one when None)."""
    try:
        doc = yaml.load(Path(path).read_text(encoding="utf-8"), Loader=_StrictLoader)
        return parse_profile(doc, load_ontology() if ontology is None else ontology)
    except MappingError as exc:
        raise MappingError(f"mapping profile {path}: {exc}") from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise MappingError(f"cannot read mapping profile {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise MappingError(f"mapping profile {path} is not valid YAML: {exc}") from exc
