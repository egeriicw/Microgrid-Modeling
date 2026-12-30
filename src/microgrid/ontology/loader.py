"""Ontology loaded from YAML. Strict: unknown or missing keys, duplicates and bad values fail loudly."""

from __future__ import annotations

import math
import re
import unicodedata
from collections.abc import Iterable
from dataclasses import replace
from pathlib import Path
from typing import Any

import yaml

from microgrid.ontology.model import BASES, DTYPES, RELATIONS, Concept, ConceptFamily, Links, Ontology, OntologyError

ONTOLOGY_VERSION = 1
SHIPPED = Path(__file__).with_name("ontology.yaml")

_TOP_KEYS = ("version", "concepts", "families")
_CONCEPT_REQUIRED = ("key", "label", "dtype", "unit")
_LIMITS = ("minimum", "maximum")
_CONCEPT_OPTIONAL = ("allowed_values", "definitions", "description", "links", "basis", *_LIMITS)
_FAMILY_REQUIRED = ("key", "label", "dtype", "unit", "fuels", "end_uses", "members")
_FAMILY_OPTIONAL = ("description", "basis", *_LIMITS)
_PRODUCTS = ("resstock", "comstock")
_LINK_KEYS = (*_PRODUCTS, "bedes")
# Characters with no width that Unicode does not class as control or format: joiner, fillers, variation selectors.
_INVISIBLE_MARKS = frozenset("\u034f\u115f\u1160\u17b4\u17b5\u3164\uffa0") | {chr(c) for c in range(0xFE00, 0xFE10)}
_KEY_SHAPE = re.compile(r"[a-z][a-z0-9_]*")


class _StrictLoader(yaml.SafeLoader):
    """SafeLoader that refuses a key written twice in one mapping (plain YAML keeps the last one silently).

    Merge keys (``<<``) are refused too: they bring in keys that are not visible where they apply.
    """

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        seen: set[str] = set()
        for key_node, _ in node.value:
            if key_node.tag == "tag:yaml.org,2002:merge":
                raise OntologyError(f"merge keys (<<) are not allowed{key_node.start_mark}")
            if isinstance(key_node, yaml.ScalarNode):
                if key_node.value in seen:
                    raise OntologyError(f"key {key_node.value!r} is written twice{key_node.start_mark}")
                seen.add(key_node.value)
        return super().construct_mapping(node, deep)


def _mapping(raw: Any, where: str, required: tuple[str, ...], optional: tuple[str, ...] = ()) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise OntologyError(f"{where}: must be a mapping, got {raw!r}")
    unknown = sorted(str(k) for k in raw if k not in required and k not in optional)
    if unknown:
        raise OntologyError(f"{where}: unknown key(s) {unknown}")
    missing = [k for k in required if k not in raw]
    if missing:
        raise OntologyError(f"{where}: missing required key(s) {missing}")
    return raw


def _list(raw: Any, where: str) -> list[Any]:
    if not isinstance(raw, list):
        raise OntologyError(f"{where}: must be a list, got {raw!r}")
    return raw


def _text(raw: Any, where: str) -> str:
    if not isinstance(raw, str) or not raw.strip() or raw != raw.strip():
        raise OntologyError(f"{where}: must be non-empty text without surrounding spaces, got {raw!r}")
    return raw


def _texts(raw: Any, where: str) -> tuple[str, ...]:
    items = tuple(_text(v, where) for v in _list(raw, where))
    _no_duplicates(items, where)
    return items


def _no_duplicates(items: tuple[str, ...], where: str) -> None:
    repeated = sorted({v for v in items if items.count(v) > 1})
    if repeated:
        raise OntologyError(f"{where}: duplicate {repeated}")


def _look(text: str) -> str:
    """``text`` reduced to what a reader sees: no case, no spacing, no invisible characters, one form per letter."""
    folded = unicodedata.normalize("NFKC", unicodedata.normalize("NFKC", text).casefold())
    return "".join(c for c in folded if not (c.isspace() or unicodedata.category(c)[0] == "C" or c in _INVISIBLE_MARKS))


def _no_lookalikes(items: Iterable[str], where: str) -> None:
    seen: dict[str, str] = {}
    for item in items:
        look = _look(item)
        if not look:
            raise OntologyError(f"{where}: {item!a} has nothing visible in it")
        if look in seen:
            raise OntologyError(f"{where}: {seen[look]!a} and {item!a} look the same")
        seen[look] = item


def _key(raw: Any, where: str) -> str:
    if not isinstance(raw, str) or not _KEY_SHAPE.fullmatch(raw):
        raise OntologyError(f"{where}: key must be lower_case_with_underscores, got {raw!r}")
    return raw


def _where(raw: Any, fallback: str) -> str:
    """Name an entry by its own key when it has one, so the message points at the concept and not at a position."""
    return raw["key"] if isinstance(raw, dict) and isinstance(raw.get("key"), str) else fallback


def _dtype(raw: Any, where: str, allowed: tuple[str, ...]) -> str:
    if raw not in allowed:
        raise OntologyError(f"{where}: dtype must be one of {allowed}, got {raw!r}")
    return raw


def _unit(raw: Any, where: str) -> str | None:
    return None if raw is None else _text(raw, f"{where}: unit")


def _description(raw: dict[str, Any], where: str) -> str:
    return _text(raw["description"], f"{where}: description") if "description" in raw else ""


def _links(raw: Any, where: str) -> Links:
    """Each product is a list holding its one field, or ``{relation, fields}`` when one plain field is not enough."""
    doc = _mapping(raw, f"{where}: links", (), _LINK_KEYS)
    parts: dict[str, Any] = {}
    for product, value in doc.items():
        at = f"{where}: links.{product}"
        if product == "bedes" or not isinstance(value, dict):
            parts[product] = _texts(value, at)
            if product != "bedes" and len(parts[product]) > 1:
                raise OntologyError(f"{at}: several fields need a relation, one of {RELATIONS}")
            continue
        spec = _mapping(value, at, ("relation", "fields"))
        relation, fields = spec["relation"], _texts(spec["fields"], f"{at}.fields")
        if relation not in RELATIONS:
            raise OntologyError(f"{at}: relation must be one of {RELATIONS}, got {relation!r}")
        if (len(fields) == 1) != (relation == "split") or not fields:
            need = "exactly one field" if relation == "split" else "at least two fields"
            raise OntologyError(f"{at}: relation {relation!r} needs {need}, got {list(fields)}")
        parts[product] = fields
        parts[f"{product}_relation"] = relation
    return Links(**parts)


def _basis(raw: Any, where: str, linked: Iterable[str]) -> tuple[tuple[str, str], ...]:
    """What one row describes, per product: required for exactly the products that are linked."""
    doc = _mapping(raw, f"{where}: basis", (), _PRODUCTS)
    for product, value in doc.items():
        if value not in BASES:
            raise OntologyError(f"{where}: basis.{product} must be one of {BASES}, got {value!r}")
    linked = set(linked)
    missing, extra = sorted(linked - set(doc)), sorted(set(doc) - linked)
    if missing:
        raise OntologyError(f"{where}: basis is missing for linked product(s) {missing}; give one of {BASES}")
    if extra:
        raise OntologyError(f"{where}: basis names product(s) with no link {extra}")
    return tuple(doc.items())


def _linked(links: Links) -> list[str]:
    return [p for p in _PRODUCTS if getattr(links, p)]


def _definitions(raw: Any, where: str, values: tuple[str, ...]) -> tuple[tuple[str, str], ...]:
    doc = _mapping(raw, f"{where}: definitions", (), values)
    return tuple((v, _text(meaning, f"{where}: definitions.{v}")) for v, meaning in doc.items())


def _limits(doc: dict[str, Any], where: str, dtype: str, inherited: dict[str, Any] | None = None) -> dict[str, Any]:
    """The smallest and largest value allowed. A family member may override its family's, or lift it with null."""
    out = dict(inherited or {})
    for name in _LIMITS:
        if name not in doc:
            continue
        raw = doc[name]
        if dtype not in ("number", "integer"):
            raise OntologyError(f"{where}: {name} is only for numbers, not {dtype}")
        if raw is None and inherited is not None:
            out.pop(name, None)
            continue
        if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not math.isfinite(raw):
            raise OntologyError(f"{where}: {name} must be a number, got {raw!r}")
        if dtype == "integer" and raw != int(raw):
            raise OntologyError(f"{where}: {name} must be a whole number, got {raw!r}")
        out[name] = raw
    if len(out) == 2 and out["minimum"] > out["maximum"]:
        raise OntologyError(f"{where}: minimum {out['minimum']} is above maximum {out['maximum']}")
    return out


def _parse_concept(raw: Any, i: int) -> Concept:
    where = _where(raw, f"concepts[{i}]")
    doc = _mapping(raw, where, _CONCEPT_REQUIRED, _CONCEPT_OPTIONAL)
    key = _key(doc["key"], where)
    dtype = _dtype(doc["dtype"], where, DTYPES)
    values = _texts(doc["allowed_values"], f"{where}: allowed_values") if "allowed_values" in doc else ()
    if dtype == "category" and not values:
        raise OntologyError(f"{where}: a category needs a non-empty allowed_values list")
    _no_lookalikes(values, f"{where}: allowed_values")
    only_category = [k for k in ("allowed_values", "definitions") if k in doc]
    if dtype != "category" and only_category:
        raise OntologyError(f"{where}: {only_category} is only for categories, not {dtype}")
    unit = _unit(doc["unit"], where)
    if dtype == "category" and unit is not None:
        raise OntologyError(f"{where}: a category cannot have a unit, got {unit!r}")
    links = _links(doc.get("links", {}), where)
    return Concept(
        key=key,
        label=_text(doc["label"], f"{where}: label"),
        dtype=dtype,
        unit=unit,
        allowed_values=values,
        description=_description(doc, where),
        links=links,
        definitions=_definitions(doc.get("definitions", {}), where, values),
        basis=_basis(doc.get("basis", {}), where, _linked(links)),
        **_limits(doc, where, dtype),
    )


def _parse_terms(raw: Any, where: str) -> tuple[tuple[str, str], ...]:
    terms = []
    for i, item in enumerate(_list(raw, where)):
        doc = _mapping(item, f"{where}[{i}]", ("key", "label"))
        terms.append((_key(doc["key"], f"{where}[{i}]"), _text(doc["label"], f"{where}[{i}]: label")))
    _no_duplicates(tuple(k for k, _ in terms), where)
    if not terms:
        raise OntologyError(f"{where}: must not be empty")
    return tuple(terms)


def _counterpart(raw: Any, where: str, earlier: Iterable[ConceptFamily]) -> ConceptFamily:
    families = {f.key: f for f in earlier}
    if not isinstance(raw, str) or raw not in families:
        raise OntologyError(
            f"{where}: counterpart must be a family listed before this one ({list(families)}), got {raw!r}"
        )
    return families[raw]


def _with_counterparts(
    family: str, members: list[Concept], minus: dict[str, tuple[str, ...]], counterpart: ConceptFamily
) -> list[Concept]:
    """The members with their link to the counterpart, or what they are the rest of, and the products that have them."""
    same = {c.key.removeprefix(f"{counterpart.key}."): c for c in counterpart.members}
    own = {c.key for c in members}
    out = []
    for c in members:
        name = c.key.removeprefix(f"{family}.")
        fuel, _, use = name.partition(".")
        if (name in same) == (c.key in minus):
            what = f"means the same as {same[name].key}, so" if name in same else f"is not in {counterpart.key}, so"
            raise OntologyError(f"{c.key}: {what} total_minus must {'not ' * (name in same)}be given")
        if name in same:
            out.append(replace(c, counterpart=same[name].key, basis=same[name].basis))
            continue
        parts = ["total", *minus[c.key]]
        wrong = [u for u in parts if f"{family}.{fuel}.{u}" not in own or f"{fuel}.{u}" not in same]
        if wrong or "total" in minus[c.key] or len(parts) == 1:
            raise OntologyError(
                f"{c.key}: total_minus must list end uses of {fuel} in this family that {counterpart.key} has too, "
                f"other than total, got {list(minus[c.key])}{f'; not known: {wrong}' if wrong else ''}"
            )
        having = [dict(same[f"{fuel}.{u}"].basis) for u in parts]
        basis = tuple((p, b) for p, b in having[0].items() if all(p in h for h in having))
        out.append(replace(c, basis=basis, total_minus=tuple(f"{family}.{fuel}.{u}" for u in minus[c.key])))
    return out


def _parse_family(raw: Any, i: int, earlier: Iterable[ConceptFamily] = ()) -> ConceptFamily:
    """A family is linked to source fields, or to a ``counterpart``: a family before it that means the same."""
    where = _where(raw, f"families[{i}]")
    linked_by = "counterpart" if isinstance(raw, dict) and "counterpart" in raw else "source_units"
    doc = _mapping(raw, where, (*_FAMILY_REQUIRED, linked_by), _FAMILY_OPTIONAL)
    key = _key(doc["key"], where)
    label = _text(doc["label"], f"{where}: label")
    dtype = _dtype(doc["dtype"], where, ("number", "integer"))
    unit = _unit(doc["unit"], where)
    counterpart = _counterpart(doc["counterpart"], where, earlier) if "counterpart" in doc else None
    source_units = _mapping(doc.get("source_units", {}), f"{where}: source_units", (), _PRODUCTS)
    fuels = _parse_terms(doc["fuels"], f"{where}: fuels")
    end_uses = _parse_terms(doc["end_uses"], f"{where}: end_uses")

    limits = _limits(doc, where, dtype)
    members = []
    minus: dict[str, tuple[str, ...]] = {}
    member_keys = ("links" if counterpart is None else "total_minus", "description", *_LIMITS)
    used: dict[str, set[str]] = {"fuel": set(), "end_use": set()}
    for n, item in enumerate(_list(doc["members"], f"{where}: members")):
        at = f"{where}: members[{n}]"
        m = _mapping(item, at, ("fuel", "end_use"), member_keys)
        labels = []
        for part, terms in (("fuel", dict(fuels)), ("end_use", dict(end_uses))):
            name = _text(m[part], f"{at}: {part}")
            if name not in terms:
                raise OntologyError(f"{at}: {part} {name!r} is not in this family's list {list(terms)}")
            used[part].add(name)
            labels.append(terms[name])
        member_key = f"{key}.{m['fuel']}.{m['end_use']}"
        if "total_minus" in m:
            minus[member_key] = _texts(m["total_minus"], f"{at}: total_minus")
        members.append(
            Concept(
                key=member_key,
                label=f"{label}: {', '.join(labels)}",
                dtype=dtype,
                unit=unit,
                description=_description(m, at),
                links=_links(m.get("links", {}), member_key),
                **_limits(m, at, dtype, limits),
            )
        )
    if not members:
        raise OntologyError(f"{where}: members must not be empty")
    _no_duplicates(tuple(c.key for c in members), f"{where}: members")
    unused = [k for k, _ in fuels if k not in used["fuel"]] + [k for k, _ in end_uses if k not in used["end_use"]]
    if unused:
        raise OntologyError(f"{where}: listed but used by no member: {unused}")
    for product in _PRODUCTS:
        owner: dict[str, str] = {}
        for c in members:
            for f in getattr(c.links, product):
                if f in owner:
                    raise OntologyError(f"{where}: {product} field {f} is counted by both {owner[f]} and {c.key}")
                owner[f] = c.key
    linked = [p for p in _PRODUCTS if any(getattr(c.links, p) for c in members)]
    no_unit = [p for p in linked if p not in source_units]
    if no_unit:
        raise OntologyError(f"{where}: source_units is missing for linked product(s) {no_unit}")
    if counterpart is not None:
        members = _with_counterparts(key, members, minus, counterpart)
        linked = [p for p in _PRODUCTS if any(p in dict(c.basis) for c in members)]
    basis = _basis(doc.get("basis", {}), where, linked)
    if counterpart is not None and dict(basis).items() - dict(counterpart.basis).items():
        raise OntologyError(f"{where}: basis {dict(basis)} is not that of {counterpart.key}, {dict(counterpart.basis)}")
    products = {c.key: _linked(c.links) if counterpart is None else list(dict(c.basis)) for c in members}

    return ConceptFamily(
        key=key,
        label=label,
        dtype=dtype,
        unit=unit,
        source_units=tuple((p, _text(u, f"{where}: source_units.{p}")) for p, u in source_units.items()),
        fuels=fuels,
        end_uses=end_uses,
        members=tuple(replace(c, basis=tuple((p, b) for p, b in basis if p in products[c.key])) for c in members),
        description=_description(doc, where),
        basis=basis,
        counterpart=counterpart.key if counterpart else None,
    )


def parse_ontology(doc: Any) -> Ontology:
    raw = _mapping(doc, "ontology", _TOP_KEYS)
    version = raw["version"]
    if type(version) is not int or version != ONTOLOGY_VERSION:  # not True, not 1.0
        raise OntologyError(f"ontology version must be {ONTOLOGY_VERSION}, got {version!r}")
    concepts = tuple(_parse_concept(c, i) for i, c in enumerate(_list(raw["concepts"], "ontology: concepts")))
    if not concepts:
        raise OntologyError("ontology: concepts must not be empty")
    families: tuple[ConceptFamily, ...] = ()
    for i, f in enumerate(_list(raw["families"], "ontology: families")):
        families += (_parse_family(f, i, families),)
    _no_duplicates(tuple(c.key for c in concepts) + tuple(f.key for f in families), "ontology: concept keys")
    return Ontology(ONTOLOGY_VERSION, concepts, families)


def load_ontology(path: Path | str | None = None) -> Ontology:
    """Load and strictly validate an ontology YAML file; the shipped one when ``path`` is None."""
    source = SHIPPED if path is None else Path(path)
    try:
        text = source.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise OntologyError(f"cannot read ontology {source}: {exc}") from exc
    try:
        return parse_ontology(yaml.load(text, Loader=_StrictLoader))
    except OntologyError as exc:
        raise OntologyError(f"ontology {source}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise OntologyError(f"ontology {source} is not valid YAML: {exc}") from exc
    except Exception as exc:  # PyYAML lets many errors through: impossible dates, bad tags, huge numbers, deep nesting
        raise OntologyError(f"ontology {source} holds a value that cannot be read: {exc}") from exc
