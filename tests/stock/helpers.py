"""Synthetic stock tables, and synthetic download folders with a manifest. No real data, no network."""

from __future__ import annotations

import pandas as pd

from microgrid.datasets.manifest import MANIFEST_NAME, build_manifest, write_manifest
from microgrid.datasets.oedi import DICTIONARY_FILES, LOCAL_FOLDER, select
from tests.mapping.test_shipped_profiles import COMSTOCK, RESSTOCK, table

ELEC, GAS, AREA = "annual_energy.electricity.total", "annual_energy.natural_gas.total", "floor_area"
SAMPLE_FIELDS = {"in.sampling_region_id": 9, "in.size_bin_id": 2}  # beside the building type, which the profile reads
STRATUM = SAMPLE_FIELDS | {"in.comstock_building_type": "SmallOffice"}  # one of NREL's allocation groups
RELEASES = {"resstock": "2025_release_1", "comstock": "2025_release_3"}


def stock(rows, product="resstock", **columns):
    """A table as ``build_stock_table`` returns it, from dicts of concept values. ComStock rows that do not name NREL's
    allocation group are all in one."""
    if product == "comstock" and isinstance(rows, list):
        rows = [STRATUM | row for row in rows]
    df = pd.DataFrame(rows)
    if product == "comstock":
        df = df.assign(**{k: v for k, v in STRATUM.items() if k not in df})
    df = df.assign(product=product, release=RELEASES[product], weather="amy2018", **columns)
    return df.assign(model_id=df["model_id"].astype("string"))


def figure(summary, name, measure=None, **group):
    """The one row of ``summary.table`` for a figure of a group."""
    t = summary.table
    keep = t["figure"] == name
    keep &= t["measure"].isna() if measure is None else t["measure"] == measure
    for column, value in group.items():
        keep &= t[column] == value
    assert keep.sum() == 1, (name, measure, group, int(keep.sum()))
    return t[keep].iloc[0]


def record(root):
    write_manifest(build_manifest(root), root / MANIFEST_NAME, root=root)


def release_folder(root, product):
    return root / LOCAL_FOLDER / select(product, RELEASES[product], "amy2018", "MD").layout.folder


def state_folder(root, product):
    layout = select(product, RELEASES[product], "amy2018", "MD").layout
    return release_folder(root, product) / layout.tables["full"][0] / "state=MD"


def write_release(root, product, files):
    """``files``: path below state=MD -> list of changed rows. Written with the dictionaries and a manifest."""
    name = {"resstock": RESSTOCK, "comstock": COMSTOCK}[product]
    for rel, rows in files.items():
        path = state_folder(root, product) / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        own = {"comstock": SAMPLE_FIELDS}.get(product, {})
        table(name, *rows).assign(**own).to_parquet(path)
    for n in DICTIONARY_FILES:
        (release_folder(root, product) / n).write_text("x")
    record(root)


def county_file(county):
    return f"county={county}/MD_{county}_upgrade0.parquet"


def shop(county, **changes):
    return {"in.nhgis_county_gisjoin": county, "in.nhgis_tract_gisjoin": f"{county}700101"} | changes


KWH_FIELD = "out.electricity.total.energy_consumption..kwh"


def write_shops(root):
    """Two counties. Model 12 is in both; only the second county has a story band, which is an estimate."""
    a, b = "G2400010", "G2400030"
    write_release(
        root,
        "comstock",
        {
            county_file(a): [shop(a, weight=2.0, **{KWH_FIELD: 100.0})],
            county_file(b): [
                shop(b, weight=3.0, **{KWH_FIELD: 100.0}),
                shop(b, bldg_id=13, weight=5.0, **{KWH_FIELD: 40.0, "in.number_stories": "over_25"}),
            ],
        },
    )
