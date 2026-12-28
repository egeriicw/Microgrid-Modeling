"""An hourly store for the made-up Maryland of ``helpers.py``, and a reader of the site's pages. No real data."""

from __future__ import annotations

from dataclasses import dataclass, field
from html.parser import HTMLParser
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa

from microgrid.datasets.oedi import select
from microgrid.datasets.timeseries import Source, _store_part, series_folder
from microgrid.profiles import hour_starts
from microgrid.profiles.reduce import HOUR, MODEL

ELECTRICITY = "hourly_energy.electricity.total"
RELEASE = {"resstock": "2025_release_1", "comstock": "2025_release_3"}
# Montgomery County's models in helpers.py, and the electricity each uses in a year.
ANNUAL = {
    "resstock": {i + 1: 9000.0 + 137 * i for i in range(60)},
    "comstock": {100 + i: 200000.0 + 3100 * i for i in range(160)} | {1000: 3.0e7},
}
HOURS = pd.DatetimeIndex(hour_starts(2018))


def shape(product: str, model: int) -> np.ndarray:
    """The share of the year's electricity in each hour: homes high on winter evenings, shops on summer days."""
    peak, season = (19, 0) if product == "resstock" else (11 + model % 3, 6)
    hours = 1 + np.exp(-(((HOURS.hour - peak) / 3.0) ** 2))
    months = 2 + np.cos((HOURS.month - 1 - season) / 6 * np.pi)
    week = np.where(HOURS.day_of_week >= 5, 0.6, 1.0) if product == "comstock" else 1.0
    day = 1 + HOURS.day_of_year * 1e-4  # so that no two days are the same
    raw = np.asarray(hours * months * week * day, dtype=float)
    return raw / raw.sum()


def write_hourly(root: Path, *, without: tuple[int, ...] = (), factor: float = 1.0) -> None:
    for product, annual in ANNUAL.items():
        sel = select(product, RELEASE[product], "amy2018", "MD")
        (root / series_folder(sel)).mkdir(parents=True)
        good = []
        for model, kwh in annual.items():
            if model in without:
                continue
            columns = {
                MODEL: pa.array([str(model)] * len(HOURS)),
                HOUR: pa.array(HOURS.to_numpy()),
                ELECTRICITY: pa.array((kwh * factor * shape(product, model)).astype(np.float32)),
            }
            table = pa.table(columns)
            energy = table.schema.field(ELECTRICITY).with_metadata({"unit": "kWh"})
            table = table.cast(pa.schema([table.schema.field(MODEL), table.schema.field(HOUR), energy]))
            good.append((Source(str(model), "x", 1, "e", "0" * 64, "2026-12-28"), table))
        _store_part(sel, root, good, {})
    record_state(root)


def record_state(root: Path) -> None:
    from microgrid.datasets.timeseries import SeriesState, _update_manifest, _with_state

    for product, annual in ANNUAL.items():
        sel = select(product, RELEASE[product], "amy2018", "MD")
        state = SeriesState(tuple(map(str, annual)), True)
        _update_manifest(root, lambda m, sel=sel, state=state: _with_state(m, sel, state))


VOID = {"meta", "link", "br", "hr", "img", "input"}


@dataclass
class Node:
    tag: str
    attrs: dict[str, str | None]
    parent: Node | None = None
    children: list[Node | str] = field(default_factory=list)

    @property
    def text(self) -> str:
        return "".join(c if isinstance(c, str) else c.text for c in self.children)

    def all(self, tag: str = "", **attrs: str) -> list[Node]:
        """Every element below with this tag and these attributes; ``cls`` is one of its classes."""
        found = []
        for c in self.children:
            if isinstance(c, Node):
                right = all(c.attrs.get(k.replace("_", "-")) == v for k, v in attrs.items() if k != "cls")
                right &= "cls" not in attrs or attrs["cls"] in (c.attrs.get("class") or "").split()
                if right and tag in ("", c.tag):
                    found.append(c)
                found += c.all(tag, **attrs)
        return found

    def one(self, tag: str = "", **attrs: str) -> Node:
        found = self.all(tag, **attrs)
        assert len(found) == 1, (tag, attrs, len(found))
        return found[0]


class _Reader(HTMLParser):
    """Refuses a page whose tags do not close in order, which browsers would silently repair."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root = self.here = Node("", {})

    def handle_starttag(self, tag, attrs):
        assert len(dict(attrs)) == len(attrs), f"an attribute of {tag} is given twice"
        node = Node(tag, dict(attrs), self.here)
        self.here.children.append(node)
        if tag not in VOID:
            self.here = node

    def handle_startendtag(self, tag, attrs):
        self.here.children.append(Node(tag, dict(attrs), self.here))

    def handle_endtag(self, tag):
        assert self.here.tag == tag, f"</{tag}> closes <{self.here.tag}>"
        assert self.here.parent is not None
        self.here = self.here.parent

    def handle_data(self, data):
        self.here.children.append(data)


def read_page(path: Path) -> Node:
    reader = _Reader()
    reader.feed(path.read_text(encoding="utf-8"))
    reader.close()
    assert reader.here is reader.root, f"<{reader.here.tag}> is not closed"
    return reader.root


def rows(table: Node) -> list[list[str]]:
    """The cells of a table as texts, the headings first."""
    return [[c.text for c in tr.children if isinstance(c, Node)] for tr in table.all("tr")]
