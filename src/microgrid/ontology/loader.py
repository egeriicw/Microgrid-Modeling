"""Ontology loaded from YAML. Strict: unknown or missing keys, duplicates and bad values fail loudly."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from microgrid.ontology.model import DTYPES, Concept, ConceptFamily, Links, Ontology, OntologyError

ONTOLOGY_VERSION = 1
SHIPPED = Path(__file__).with_name("ontology.yaml")

_TOP_KEYS = ("version", "concepts", "families")
_CONCEPT_REQUIRED = ("key", "label", "dtype", "unit")
_CONCEPT_OPTIONAL = ("allowed_values", "description", "links")
_FAMILY_REQUIRED = ("key", "label", "dtype", "unit", "source_units", "fuels", "end_uses", "members")
_FAMILY_OPTIONAL = ("description",)
_PRODUCTS = ("resstock", "comstock")
_LINK_KEYS = (*_PRODUCTS, "bedes")
_KEY_SHAPE = re.compile(r"[a-z][a-z0-9_]*")


class _StrictLoader(yaml.SafeLoader):
    """SafeLoader that refuses a key written twice in one mapping (plain YAML keeps the last one silently)."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        seen: set[str] = set()
        for key_node, _ in node.value:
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
    doc = _mapping(raw, f"{where}: links", (), _LINK_KEYS)
    return Links(**{k: _texts(v, f"{where}: links.{k}") for k, v in doc.items()})


def _parse_concept(raw: Any, i: int) -> Concept:
    where = _where(raw, f"concepts[{i}]")
    doc = _mapping(raw, where, _CONCEPT_REQUIRED, _CONCEPT_OPTIONAL)
    key = _key(doc["key"], where)
    dtype = _dtype(doc["dtype"], where, DTYPES)
    values = _texts(doc["allowed_values"], f"{where}: allowed_values") if "allowed_values" in doc else ()
    if dtype == "category" and not values:
        raise OntologyError(f"{where}: a category needs a non-empty allowed_values list")
    if dtype != "category" and "allowed_values" in doc:
        raise OntologyError(f"{where}: allowed_values is only for categories, not {dtype}")
    return Concept(
        key=key,
        label=_text(doc["label"], f"{where}: label"),
        dtype=dtype,
        unit=_unit(doc["unit"], where),
        allowed_values=values,
        description=_description(doc, where),
        links=_links(doc.get("links", {}), where),
    )


def _parse_terms(raw: Any, where: str) -> tuple[tuple[str, str], ...]:
    terms = []
    for i, item in enumerate(_list(raw, where)):
        doc = _mapping(item, f"{where}[{i}]", ("key", "label"))
        terms.append((_key(doc["key"], f"{where}[{i}]"), _text(doc["label"], f"{where}[{i}]: label")))
    _no_duplicates(tuple(k for k, _ in terms), where)
    return tuple(terms)


def _parse_family(raw: Any, i: int) -> ConceptFamily:
    where = _where(raw, f"families[{i}]")
    doc = _mapping(raw, where, _FAMILY_REQUIRED, _FAMILY_OPTIONAL)
    key = _key(doc["key"], where)
    label = _text(doc["label"], f"{where}: label")
    dtype = _dtype(doc["dtype"], where, ("number", "integer"))
    unit = _unit(doc["unit"], where)
    source_units = _mapping(doc["source_units"], f"{where}: source_units", (), _PRODUCTS)
    fuels = _parse_terms(doc["fuels"], f"{where}: fuels")
    end_uses = _parse_terms(doc["end_uses"], f"{where}: end_uses")

    members = []
    used: dict[str, set[str]] = {"fuel": set(), "end_use": set()}
    for n, item in enumerate(_list(doc["members"], f"{where}: members")):
        at = f"{where}: members[{n}]"
        m = _mapping(item, at, ("fuel", "end_use"), ("links",))
        labels = []
        for part, terms in (("fuel", dict(fuels)), ("end_use", dict(end_uses))):
            name = _text(m[part], f"{at}: {part}")
            if name not in terms:
                raise OntologyError(f"{at}: {part} {name!r} is not in this family's list {list(terms)}")
            used[part].add(name)
            labels.append(terms[name])
        member_key = f"{key}.{m['fuel']}.{m['end_use']}"
        links = _links(m.get("links", {}), member_key)
        members.append(Concept(member_key, f"{label}: {', '.join(labels)}", dtype, unit, links=links))
    _no_duplicates(tuple(c.key for c in members), f"{where}: members")
    unused = [k for k, _ in fuels if k not in used["fuel"]] + [k for k, _ in end_uses if k not in used["end_use"]]
    if unused:
        raise OntologyError(f"{where}: listed but used by no member: {unused}")

    return ConceptFamily(
        key=key,
        label=label,
        dtype=dtype,
        unit=unit,
        source_units=tuple((p, _text(u, f"{where}: source_units.{p}")) for p, u in source_units.items()),
        fuels=fuels,
        end_uses=end_uses,
        members=tuple(members),
        description=_description(doc, where),
    )


def parse_ontology(doc: Any) -> Ontology:
    raw = _mapping(doc, "ontology", _TOP_KEYS)
    version = raw["version"]
    if isinstance(version, bool) or version != ONTOLOGY_VERSION:
        raise OntologyError(f"ontology version must be {ONTOLOGY_VERSION}, got {version!r}")
    concepts = tuple(_parse_concept(c, i) for i, c in enumerate(_list(raw["concepts"], "ontology: concepts")))
    if not concepts:
        raise OntologyError("ontology: concepts must not be empty")
    families = tuple(_parse_family(f, i) for i, f in enumerate(_list(raw["families"], "ontology: families")))
    _no_duplicates(tuple(c.key for c in concepts) + tuple(f.key for f in families), "ontology: concept keys")
    return Ontology(ONTOLOGY_VERSION, concepts, families)


def load_ontology(path: Path | str | None = None) -> Ontology:
    """Load and strictly validate an ontology YAML file; the shipped one when ``path`` is None."""
    source = SHIPPED if path is None else Path(path)
    try:
        doc = yaml.load(source.read_text(encoding="utf-8"), Loader=_StrictLoader)
    except OntologyError as exc:
        raise OntologyError(f"ontology {source}: {exc}") from exc
    except (OSError, UnicodeDecodeError) as exc:
        raise OntologyError(f"cannot read ontology {source}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise OntologyError(f"ontology {source} is not valid YAML: {exc}") from exc
    return parse_ontology(doc)
