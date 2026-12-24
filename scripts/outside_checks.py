"""Compare NREL's stock tables with outside figures (story S1-6). Reads only; prints Markdown tables.

    uv run python scripts/outside_checks.py --data-root /path/to/data

Every table in docs/validation/s1-6-outside-checks.md comes from this script. It works offline from files under the data
root: NREL's raw tables in ``oedi/`` and the outside files in ``outside/`` (listed, with addresses and checksums, in the
report; ``--checksums`` prints them). ``--write-tracts FILE`` writes the list of Cleveland's census tracts.

Model figures are read from NREL's raw files, not through the project's import; section 0 then checks that the import
gives the same totals.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import math
import re
import sys
import zipfile
from collections.abc import Iterable, Sequence
from pathlib import Path

import numpy as np
import openpyxl
import pandas as pd
import pyarrow.parquet as pq

BTU_PER_KWH = 3412.14
Z90 = 1.645  # half-width, in standard errors, of a 5th-to-95th percentile range
YEAR = 2018

STATES = {"DC": "11", "MD": "24", "PA": "42", "VA": "51", "OH": "39"}
STATE_FILES = {"DC": "dc", "MD": "md", "PA": "pa", "VA": "va", "OH": "oh"}
DIVISION = {"DC": "South Atlantic", "MD": "South Atlantic", "VA": "South Atlantic"} | {
    "PA": "Middle Atlantic",
    "OH": "East North Central",
}
DIVISION_STATES = {
    "Middle Atlantic": ["NJ", "NY", "PA"],
    "East North Central": ["IL", "IN", "MI", "OH", "WI"],
    "South Atlantic": ["DC", "DE", "FL", "GA", "MD", "NC", "SC", "VA", "WV"],
}
# place -> (state, census summary level and code, how ResStock finds it: field and value)
PLACES = {
    "District of Columbia": ("DC", "050", "11001", "in.county", "G1100010"),
    "Philadelphia PA": ("PA", "050", "42101", "in.county", "G4201010"),
    "Richmond city VA": ("VA", "050", "51760", "in.county", "G5107600"),
    "Alexandria city VA": ("VA", "050", "51510", "in.county", "G5105100"),
    "Cuyahoga County OH": ("OH", "050", "39035", "in.county", "G3900350"),
    "Cleveland city OH": ("OH", "160", "3916000", "in.city", "OH, Cleveland"),
}
CLEVELAND = "16000"  # place code inside Ohio
CUYAHOGA = "39035"

KWH = ".total.energy_consumption..kwh"
FUELS = ("electricity", "natural_gas", "fuel_oil", "propane")
RESSTOCK = "oedi/2025/resstock_amy2018_release_1/metadata_and_annual_results/by_state/full/parquet"
COMSTOCK = "oedi/2025/comstock_amy2018_release_3/metadata_and_annual_results/by_state_and_county/full/parquet"

# ResStock value -> group, and the ACS table lines (after the total) that make up the same group
FUEL_GROUPS = {
    "Gas": (["Natural Gas"], [2]),
    "Electricity": (["Electricity"], [4]),
    "Fuel oil": (["Fuel Oil"], [5]),
    "Propane": (["Propane"], [3]),
    "Wood": (["Wood"], [7]),
    "Other, none": (["Other Fuel", "None"], [6, 8, 9, 10]),
}
TYPE_GROUPS = {
    "Detached": (["Single-Family Detached"], [2]),
    "Attached": (["Single-Family Attached"], [3]),
    "2-4 units": (["2 Unit", "3 or 4 Unit"], [4, 5]),
    "5+ units": (["5 to 9 Unit", "10 to 19 Unit", "20 to 49 Unit", "50 or more Unit"], [6, 7, 8, 9]),
    "Mobile, other": (["Mobile Home"], [10, 11]),
}
AGE_GROUPS = {
    "Before 1940": (["<1940"], [11]),
    "1940-59": (["1940s", "1950s"], [9, 10]),
    "1960-79": (["1960s", "1970s"], [7, 8]),
    "1980-99": (["1980s", "1990s"], [5, 6]),
    "2000 on": (["2000s", "2010s"], [2, 3, 4]),
}
# ComStock building type -> the CBECS principal building activity it stands for (our reading of the two lists)
ACTIVITY = {
    "PrimarySchool": "Education",
    "SecondarySchool": "Education",
    "Grocery": "Food sales",
    "FullServiceRestaurant": "Food service",
    "QuickServiceRestaurant": "Food service",
    "Hospital": "Inpatient",
    "Outpatient": "Outpatient",
    "LargeHotel": "Lodging",
    "SmallHotel": "Lodging",
    "RetailStandalone": "Retail (other than mall)",
    "RetailStripmall": "Enclosed and strip malls",
    "SmallOffice": "Office",
    "MediumOffice": "Office",
    "LargeOffice": "Office",
    "Warehouse": "Warehouse and storage",
}
NOT_MODELLED = ("Public assembly", "Public order and safety", "Religious worship", "Service", "Other", "Vacant")


class OutsideCheckError(ValueError):
    """An input file is missing or not what this script expects."""


# --- small calculations, tested on made-up numbers -------------------------------------------------------------------


def ratio(model: float, outside: float) -> float:
    """model / outside; refuses an outside figure of zero or less rather than print infinity."""
    if not outside > 0:
        raise OutsideCheckError(f"no ratio: the outside figure is {outside}")
    return model / outside


def kwh_to_tbtu(kwh: float) -> float:
    return kwh * BTU_PER_KWH / 1e12


def mmcf_to_tbtu(mmcf: float, kbtu_per_cf: float) -> float:
    """Million cubic feet and thousand Btu per cubic foot to trillion Btu."""
    return mmcf * kbtu_per_cf / 1000


def weighted_total(df: pd.DataFrame, column: str) -> float:
    if df[["weight", column]].isna().to_numpy().any():
        raise OutsideCheckError(f"missing values in weight or {column}")
    return float((df["weight"] * df[column]).sum())


def total_half_width(df: pd.DataFrame, column: str) -> float:
    """Half the 5th-to-95th range of a total over equally weighted, independent rows (ResStock only)."""
    if df["weight"].nunique() != 1:
        raise OutsideCheckError("this range needs equal weights")
    return float(Z90 * df["weight"].iloc[0] * math.sqrt(len(df)) * df[column].std(ddof=1))


def count_half_width(rows: int, of_rows: int, weight: float) -> float:
    """Half the 5th-to-95th range of a count of homes, for ``rows`` of the ``of_rows`` equally weighted state rows."""
    share = rows / of_rows
    return Z90 * weight * math.sqrt(of_rows * share * (1 - share))


def gisjoin_tract_to_geoid(code: str) -> str:
    """G3900350107701 -> 39035107701: NHGIS adds a zero after the state and after the county."""
    if not re.fullmatch(r"G\d{2}0\d{3}0\d{6}", code):
        raise OutsideCheckError(f"not a tract code: {code!r}")
    return code[1:3] + code[4:7] + code[8:]


def geoid_to_gisjoin_tract(geoid: str) -> str:
    if not re.fullmatch(r"\d{11}", geoid):
        raise OutsideCheckError(f"not a tract GEOID: {geoid!r}")
    return f"G{geoid[:2]}0{geoid[2:5]}0{geoid[5:]}"


def classify_codes(codes: Iterable[str], in_2010: set[str], in_2020: set[str]) -> dict[str, set[str]]:
    """Split tract codes by the census they exist in."""
    out: dict[str, set[str]] = {"both": set(), "2010 only": set(), "2020 only": set(), "neither": set()}
    for code in codes:
        old, new = code in in_2010, code in in_2020
        out["both" if old and new else "2010 only" if old else "2020 only" if new else "neither"].add(code)
    return out


def land_share_in_place(blocks: pd.DataFrame, place: str) -> pd.Series:
    """Per tract, the share of land area in ``place``. Needs ``block`` (15 digits), ``place`` and ``land``."""
    if blocks["block"].duplicated().any():
        raise OutsideCheckError("a census block appears twice")
    tract = blocks["block"].str[:11]
    land = blocks["land"].groupby(tract).sum()
    inside = blocks["land"].where(blocks["place"] == place, 0).groupby(tract).sum()
    return (inside / land.where(land > 0)).dropna()


def shares(df: pd.DataFrame, column: str, groups: dict[str, tuple[list[str], list[int]]]) -> dict[str, float]:
    """Weighted share of each group. A value in no group is an error, not a silent gap."""
    known = {v for values, _ in groups.values() for v in values}
    unknown = set(df[column].dropna().unique()) - known
    if unknown or df[column].isna().any():
        raise OutsideCheckError(f"{column} has values in no group: {sorted(unknown) or 'missing values'}")
    total = df["weight"].sum()
    return {g: float(df["weight"][df[column].isin(values)].sum() / total) for g, (values, _) in groups.items()}


def acs_shares(lines: Sequence[float], groups: dict[str, tuple[list[str], list[int]]]) -> dict[str, float]:
    """The same groups from one row of an ACS table, whose line 1 is the total."""
    used = sorted(n for _, numbers in groups.values() for n in numbers)
    if used != list(range(2, len(lines) + 1)) or not math.isclose(sum(lines[1:]), lines[0]):
        raise OutsideCheckError("the ACS lines do not add up to their total")
    return {g: sum(lines[n - 1] for n in numbers) / lines[0] for g, (_, numbers) in groups.items()}


def markdown(header: Sequence[str], rows: Iterable[Sequence[object]]) -> str:
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    return "\n".join(out + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows])


# --- readers ---------------------------------------------------------------------------------------------------------


def need(path: Path) -> Path:
    if not path.is_file():
        raise OutsideCheckError(f"missing file: {path}")
    return path


def read_resstock(root: Path, state: str) -> pd.DataFrame:
    columns = ["bldg_id", "weight", "in.state", "in.county", "in.city", "in.vacancy_status", "in.heating_fuel"]
    columns += ["in.geometry_building_type_acs", "in.vintage", "out.electricity.net.energy_consumption..kwh"]
    columns += [f"out.{f}{KWH}" for f in FUELS] + [f"out.site_energy{KWH}"]
    df = pd.read_parquet(need(root / RESSTOCK / f"state={state}" / f"{state}_upgrade0.parquet"), columns=columns)
    if df["bldg_id"].duplicated().any() or (df["in.state"] != state).any():
        raise OutsideCheckError(f"ResStock {state}: repeated models or rows of another state")
    return df


def read_comstock(root: Path, state: str) -> pd.DataFrame:
    columns = ["bldg_id", "weight", "in.state", "in.nhgis_county_gisjoin", "in.nhgis_tract_gisjoin", "in.sqft..ft2"]
    columns += ["in.comstock_building_type", f"out.electricity{KWH}", f"out.natural_gas{KWH}"]
    columns += [f"out.fuel_oil{KWH}", f"out.propane{KWH}"]
    files = sorted((root / COMSTOCK / f"state={state}").glob("county=*/*.parquet"))
    if not files:
        raise OutsideCheckError(f"no ComStock files for {state}")
    df = pd.concat([pq.ParquetFile(f).read(columns=columns).to_pandas() for f in files], ignore_index=True)
    if df.duplicated(["bldg_id", "in.nhgis_tract_gisjoin"]).any() or (df["in.state"] != state).any():
        raise OutsideCheckError(f"ComStock {state}: a model twice in one tract, or rows of another state")
    codes = {c: gisjoin_tract_to_geoid(c) for c in df["in.nhgis_tract_gisjoin"].unique()}
    df["tract"] = df["in.nhgis_tract_gisjoin"].map(codes)
    df["county"] = df["tract"].str[:5]
    df["type"] = df["in.comstock_building_type"].astype(str)
    df["ft2"] = df["weight"] * df["in.sqft..ft2"]
    df["kwh"] = df["weight"] * df[f"out.electricity{KWH}"]
    return df


def read_seds(path: Path, codes: Iterable[str], year: int = YEAR) -> dict[tuple[str, str], float]:
    """(series, state) -> value from EIA's State Energy Data System, one year."""
    wanted, out = set(codes), {}
    with need(path).open(newline="") as handle:
        for row in csv.DictReader(handle):
            if row["Year"] == str(year) and row["MSN"] in wanted:
                out[row["MSN"], row["StateCode"]] = float(row["Data"])
    return out


def read_eia_sales(path: Path, year: int = YEAR) -> dict[str, dict[str, float]]:
    """State -> residential and commercial sales (MWh) and customers, all sellers together."""
    sheet = openpyxl.load_workbook(need(path), read_only=True, data_only=True)["Total Electric Industry"]
    rows = list(sheet.iter_rows(values_only=True))
    if [rows[0][2], rows[0][6]] != ["RESIDENTIAL", "COMMERCIAL"] or rows[2][3:5] != ("Megawatthours", "Count"):
        raise OutsideCheckError(f"{path.name}: the columns are not where they were")
    names = {"res_mwh": 3, "res_customers": 4, "com_mwh": 7, "com_customers": 8}
    return {str(r[1]).strip(): {n: float(str(r[i])) for n, i in names.items()} for r in rows[3:] if r[0] == year}


def read_acs(path: Path, geoids: Iterable[str]) -> dict[str, list[float]]:
    """GEOID -> estimates, from a table file of the ACS summary file (estimates and margins alternate)."""
    wanted, out = set(geoids), {}
    with need(path).open() as handle:
        header = handle.readline().strip().split("|")
        if header[0] != "GEO_ID":
            raise OutsideCheckError(f"{path.name} is not an ACS table file")
        keep = [i for i, name in enumerate(header) if re.search(r"_E\d+$", name)]
        for line in handle:
            if line[: line.index("|")] in wanted:
                cells = line.strip().split("|")
                out[cells[0]] = [float(cells[i]) for i in keep]
    return out


def read_acs_sequence(folder: Path, lookup: Path, year: int, state: str, table: str) -> dict[str, list[float]]:
    """GEOID -> estimates of one table, from the older by-state 'sequence' files."""
    with need(lookup).open(encoding="latin-1", newline="") as handle:
        first = next(r for r in csv.reader(handle) if r[1] == table and "CELL" in r[5])
    sequence, start, cells = first[2], int(first[4]) - 1, int(first[5].split()[0])
    with need(folder / f"g{year}5{state}.csv").open(encoding="latin-1", newline="") as handle:
        names = {r[4]: r[48] for r in csv.reader(handle)}
    member = f"e{year}5{state}{sequence}000.txt"
    with zipfile.ZipFile(need(folder / f"{year}5{state}{sequence}000.zip")) as archive:
        rows = csv.reader(io.TextIOWrapper(archive.open(member), encoding="latin-1", newline=""))
        return {names[r[5]]: [float(c or "nan") for c in r[start : start + cells]] for r in rows}


def read_cbecs(path: Path, columns: dict[str, int], sheet: str = "data") -> dict[str, dict[str, float]]:
    """First column label -> named columns; the first row with a label wins. Withheld cells (Q, N) become NaN."""
    out: dict[str, dict[str, float]] = {}
    for row in openpyxl.load_workbook(need(path), data_only=True)[sheet].iter_rows(values_only=True):
        label = str(row[0] or "").strip()
        if label and label not in out:
            values = {name: _number(row[i]) for name, i in columns.items()}
            if not all(math.isnan(v) for v in values.values()):
                out[label] = values
    return out


def _number(cell: object) -> float:
    try:
        return float(str(cell).replace(",", ""))
    except ValueError:
        return math.nan


def read_tract_codes(path: Path) -> tuple[set[str], set[str]]:
    df = pd.read_csv(need(path), sep="|", dtype=str, encoding="utf-8-sig", usecols=["GEOID_TRACT_20", "GEOID_TRACT_10"])
    return set(df["GEOID_TRACT_10"].dropna()), set(df["GEOID_TRACT_20"].dropna())


def replaced_and_present(path: Path, old: set[str], new: set[str]) -> set[str]:
    """The tracts of ``old`` (2010 codes) that share land with a tract of ``new`` (2020 codes)."""
    columns = ["GEOID_TRACT_20", "GEOID_TRACT_10", "AREALAND_PART"]
    df = pd.read_csv(need(path), sep="|", dtype=str, encoding="utf-8-sig", usecols=columns)
    both = df["GEOID_TRACT_10"].isin(old) & df["GEOID_TRACT_20"].isin(new) & (pd.to_numeric(df["AREALAND_PART"]) > 0)
    return set(df["GEOID_TRACT_10"][both])


def city_tracts(census: Path, place: str = CLEVELAND) -> pd.DataFrame:
    """Every Cuyahoga tract code of either census, with the share of its land inside the city."""
    archive = zipfile.ZipFile(need(census / "TAB2010_TAB2020_ST39.zip"))
    area = pd.read_csv(archive.open(archive.namelist()[0]), sep="|", dtype=str, encoding="utf-8-sig")
    result = {}
    for year, sep in ((2010, ","), (2020, "|")):
        cols = [f"{c}_{year}" for c in ("STATE", "COUNTY", "TRACT", "BLK")]
        block = area[cols[0]] + area[cols[1]] + area[cols[2]] + area[cols[3]]
        land = pd.DataFrame({"block": block, "land": pd.to_numeric(area[f"AREALAND_{year}"])}).dropna()
        land = land.drop_duplicates()
        with zipfile.ZipFile(need(census / f"baf{year}_BlockAssign_ST39_OH.zip")) as baf:
            assigned = pd.read_csv(baf.open("BlockAssign_ST39_OH_INCPLACE_CDP.txt"), sep=sep, dtype=str)
        assigned.columns = ["block", "place"]
        blocks = land.merge(assigned, on="block", how="left", validate="one_to_one", indicator=True)
        blocks = blocks[blocks["block"].str[:5] == CUYAHOGA]
        if (blocks["_merge"] != "both").any():
            raise OutsideCheckError(f"{year}: some blocks have no line in the place file")
        result[f"land_share_{year}"] = land_share_in_place(blocks, place)
    out = pd.DataFrame(result).rename_axis("tract_geoid")
    out["land_share"] = out[["land_share_2010", "land_share_2020"]].mean(axis=1)
    out["in_cleveland"] = out["land_share"] >= 0.5
    return out


# --- the report's tables ---------------------------------------------------------------------------------------------


class Data:
    """Everything the tables need, read once."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.eia, self.census = root / "outside/eia", root / "outside/census"
        self.homes = {s: read_resstock(root, s) for s in STATES}
        self.shops = {s: read_comstock(root, s) for s in STATES}
        self.sales = read_eia_sales(self.eia / "sales_annual_a.xlsx")
        series = "NGRCP NGCCP NGRCB NGCCB NGTXK DFRCB KSRCB PQRCB WDRCB DFCCB PQCCB SOR7P TPOPP ESCCP ESRCP".split()
        self.seds = read_seds(self.eia / "Complete_SEDS.csv", [*series, "ZWHDP", "ZWCDP"])
        self.seds_2020 = read_seds(self.eia / "Complete_SEDS.csv", ["ZWHDP", "ZWCDP"], 2020)
        self.activity = read_cbecs(self.eia / "cbecs2018_c1.xlsx", {"n": 1, "ft2": 2, "elec": 5, "gas": 6})

    def home_kwh(self, state: str, fuel: str) -> float:
        return weighted_total(self.homes[state], f"out.{fuel}{KWH}")

    def shop_kwh(self, state: str, fuel: str) -> float:
        return weighted_total(self.shops[state], f"out.{fuel}{KWH}")


def occupied(df: pd.DataFrame) -> pd.DataFrame:
    return df[df["in.vacancy_status"] == "Occupied"]


def f1(x: float) -> str:
    return f"{x:,.1f}"


def pct(x: float) -> str:
    return f"{100 * x:.0f}%"


def section_import(d: Data) -> None:
    from microgrid.stock.table import build_stock_table

    rows = []
    for product, release, frames in (("resstock", "2025_release_1", d.homes), ("comstock", "2025_release_3", d.shops)):
        for state, raw in frames.items():
            table = build_stock_table(product, release, "amy2018", state, d.root).table
            row: list[object] = [product, state, f"{len(raw):,}", f"{len(table):,}"]
            row.append(f"{table['weight'].sum() / raw['weight'].sum():.6f}")
            for fuel in ("electricity", "natural_gas"):
                imported = (table["weight"] * table[f"annual_energy.{fuel}.total"]).sum()
                row.append(f"{imported / weighted_total(raw, f'out.{fuel}{KWH}'):.6f}")
            rows.append(row)
    head = ["Product", "State", "Raw rows", "Imported rows", "Count ratio", "Electricity ratio", "Gas ratio"]
    print("\n### Table 0. The project's import against NREL's raw files\n\n" + markdown(head, rows))


def section_electricity(d: Data) -> None:
    rows, both, customers = [], [], []
    for s in STATES:
        home, sale = d.home_kwh(s, "electricity") / 1e9, d.sales[s]
        half = total_half_width(d.homes[s], f"out.electricity{KWH}") / 1e9
        eia = sale["res_mwh"] / 1e6
        net = weighted_total(d.homes[s], "out.electricity.net.energy_consumption..kwh") / 1e9
        span = f"{ratio(home - half, eia):.2f} to {ratio(home + half, eia):.2f}"
        rows.append([s, f1(home), f1(net), f1(eia), f"**{ratio(home, eia):.2f}**", span])
        shop, eia_com = d.shop_kwh(s, "electricity") / 1e9, sale["com_mwh"] / 1e6
        both.append([s, f1(shop), f1(eia_com), f"**{ratio(shop, eia_com):.2f}**"])
        both[-1] += [f1(home + shop), f1(eia + eia_com), f"{ratio(home + shop, eia + eia_com):.2f}"]
        lived = occupied(d.homes[s])
        n_all, n_occ = d.homes[s]["weight"].sum(), lived["weight"].sum()
        per_home = float(lived[f"out.electricity{KWH}"].mean())
        per_customer = eia * 1e9 / sale["res_customers"]
        customers.append([s, f"{n_all:,.0f}", f"{n_occ:,.0f}", f"{sale['res_customers']:,.0f}"])
        customers[-1] += [f"{ratio(n_all, sale['res_customers']):.2f}", f"{ratio(n_occ, sale['res_customers']):.2f}"]
        customers[-1] += [f"{per_home:,.0f}", f"{per_customer:,.0f}", f"{ratio(per_home, per_customer):.2f}"]
    head = ["State", "ResStock TWh", "ResStock less solar", "EIA sales TWh", "Ratio", "Ratio, sampling range"]
    print("\n### Table 1a. Homes: electricity, 2018\n\n" + markdown(head, rows))
    head = ["State", "ComStock TWh", "EIA sales TWh", "Ratio", "Both sectors, model", "Both, EIA", "Both, ratio"]
    print("\n### Table 1b. Commercial buildings, and the two sectors together, 2018\n\n" + markdown(head, both))
    head = ["State", "ResStock homes", "Occupied", "EIA customers", "All / EIA", "Occupied / EIA"]
    head += ["ResStock kWh per occupied home", "EIA kWh per customer", "Ratio"]
    print("\n### Table 1c. Homes and customers, 2018\n\n" + markdown(head, customers))


def section_gas(d: Data) -> None:
    rows = []
    for sector, code, kwh in (("Homes", "NGRC", d.home_kwh), ("Commercial", "NGCC", d.shop_kwh)):
        for s in STATES:
            mmcf, heat = d.seds[f"{code}P", s], d.seds["NGTXK", s]
            model, outside = kwh_to_tbtu(kwh(s, "natural_gas")), mmcf_to_tbtu(mmcf, heat)
            if abs(outside / (d.seds[f"{code}B", s] / 1000) - 1) > 0.005:
                raise OutsideCheckError(f"{s} {sector}: our gas conversion disagrees with EIA's own")
            page = read_gas_page(d.eia / f"ng_{'n3010' if sector == 'Homes' else 'n3020'}{s.lower()}2a.htm")
            if page != mmcf:
                raise OutsideCheckError(f"{s} {sector}: EIA's gas page says {page}, its data system {mmcf}")
            span = "not given"
            if sector == "Homes":
                half = kwh_to_tbtu(total_half_width(d.homes[s], f"out.natural_gas{KWH}"))
                span = f"{ratio(model - half, outside):.2f} to {ratio(model + half, outside):.2f}"
            row = [sector, s, f"{kwh(s, 'natural_gas') / 1e9:.2f}", f1(model), f"{mmcf:,.0f}", f"{heat:.3f}"]
            rows.append([*row, f1(outside), f"**{ratio(model, outside):.2f}**", span])
    head = ["Sector", "State", "Model TWh", "Model TBtu", "EIA million cu ft", "1,000 Btu per cu ft"]
    head += ["EIA TBtu", "Ratio", "Ratio, sampling range"]
    print("\n### Table 2. Natural gas, 2018\n\n" + markdown(head, rows))


def read_gas_page(path: Path, year: int = YEAR) -> float:
    """One year's volume (million cubic feet) from EIA's saved state history page."""
    row = re.search(rf"{year // 10 * 10}'s.*?</tr>", need(path).read_text(errors="replace"), re.S)
    cells = re.findall(r">\s*([\d,]+)\s*<", row.group(0)) if row else []
    if len(cells) != 10:
        raise OutsideCheckError(f"{path.name}: cannot find the ten years of the {year // 10 * 10}s")
    return float(cells[year % 10].replace(",", ""))


def section_other_fuels(d: Data) -> None:
    rows, wood = [], []
    for s in STATES:
        for name, fuel, codes in (("Fuel oil", "fuel_oil", ["DFRCB", "KSRCB"]), ("Propane", "propane", ["PQRCB"])):
            model, outside = kwh_to_tbtu(d.home_kwh(s, fuel)), sum(d.seds[c, s] for c in codes) / 1000
            half = kwh_to_tbtu(total_half_width(d.homes[s], f"out.{fuel}{KWH}"))
            text = f"{ratio(model, outside):.2f}" if outside > 1 else "too small"
            users = int((d.homes[s][f"out.{fuel}{KWH}"] > 0).sum())
            rows.append([name, s, f"{model:.2f} ± {half:.2f}", users, f"{outside:.2f}", text])
        burned, site = d.seds["WDRCB", s] / 1000, kwh_to_tbtu(d.home_kwh(s, "site_energy"))
        main = occupied(d.homes[s])
        n = main["weight"][main["in.heating_fuel"] == "Wood"].sum()
        each = f"{burned * 1e6 / n:,.0f}" if n else "none"
        wood.append([s, f"{n:,.0f}", f"{burned:.1f}", f1(site), pct(burned / (site + burned)), each])
    head = ["Fuel", "State", "ResStock TBtu", "Models using it", "EIA TBtu", "Ratio"]
    print("\n### Table 3a. Fuel oil (with kerosene) and propane in homes, 2018\n\n" + markdown(head, rows))
    head = ["State", "Occupied ResStock homes heated mainly by wood", "Wood burned in homes, EIA TBtu"]
    head += ["ResStock energy, all fuels TBtu", "Wood's share if added", "EIA wood per such home, million Btu"]
    print("\n### Table 3b. Wood, which ResStock does not report\n\n" + markdown(head, wood))
    rows = []
    for s in STATES:
        for name, fuel, code in (("Fuel oil", "fuel_oil", "DFCCB"), ("Propane", "propane", "PQCCB")):
            model, outside = kwh_to_tbtu(d.shop_kwh(s, fuel)), d.seds[code, s] / 1000
            text = f"{ratio(model, outside):.2f}" if outside > 1 else "too small"
            rows.append([name, s, f"{model:.2f}", f"{outside:.2f}", text])
    head = ["Fuel", "State", "ComStock TBtu", "EIA TBtu", "Ratio"]
    print("\n### Table 3c. Fuel oil and propane in commercial buildings, 2018\n\n" + markdown(head, rows))


def geographies() -> dict[str, tuple[str, str, str]]:
    """Name -> (state, new-style GEOID, old-style GEOID), states first."""
    out = {s: (s, f"0400000US{f}", f"04000US{f}") for s, f in STATES.items() if s != "DC"}
    for name, (state, level, code, _, _) in PLACES.items():
        out[name] = (state, f"{level}0000US{code}", f"{level}00US{code}")
    return out


def homes_in(d: Data, name: str) -> pd.DataFrame:
    if name in STATES:
        return d.homes[name]
    state, _, _, field, value = PLACES[name]
    return d.homes[state][d.homes[state][field] == value]


def section_housing(d: Data) -> None:
    geo, c = geographies(), d.census
    new = [g for _, g, _ in geo.values()] + ["0100000US"]
    counts = {y: read_acs(c / f"acsdt5y{y}-b25001.dat", new) for y in (2019, 2021)}
    vacancy, kinds, ages = (read_acs(c / f"acsdt5y2019-b{t}.dat", new) for t in ("25002", "25024", "25034"))
    old: dict[str, list[float]] = {}
    fuels: dict[str, list[float]] = {}
    compared = 0
    for code in STATE_FILES.values():
        old |= read_acs_sequence(c / "seq2016", c / "acs2016_5yr_seq_lookup.txt", 2016, code, "B25001")
        args = (c / "seq2019", c / "acs2019_5yr_seq_lookup.txt", 2019, code)
        fuels |= read_acs_sequence(*args, "B25040")
        for key, value in read_acs_sequence(*args, "B25001").items():  # proves the older format is read correctly
            match = counts[2019].get(key.replace("00US", "0000US"))
            compared += match is not None
            if match and match != value:
                raise OutsideCheckError(f"the two 2019 files disagree at {key}")
    if compared != len(geo):
        raise OutsideCheckError(f"checked the older census files at {compared} of {len(geo)} places")
    nation_2016 = read_acs_sequence(c / "seq2016", c / "acs2016_5yr_seq_lookup.txt", 2016, "us", "B25001")["01000US"][0]
    nation = {2016: nation_2016} | {y: counts[y]["0100000US"][0] for y in (2019, 2021)}

    rows, base = [], []
    for name, (state, key, key_old) in geo.items():
        df, whole = homes_in(d, name), d.homes[state]
        weight = float(whole["weight"].iloc[0])
        n, half = len(df) * weight, count_half_width(len(df), len(whole), weight)
        census = counts[2019][key][0]
        live, live_census = occupied(df)["weight"].sum(), vacancy[key][1]
        span = f"{ratio(n - half, census):.2f} to {ratio(n + half, census):.2f}" if len(df) < len(whole) else "fixed"
        rows.append([name, f"{len(df):,}", f"{n:,.0f}", f"{census:,.0f}", f"**{ratio(n, census):.3f}**", span])
        rows[-1] += [f"{live:,.0f}", f"{live_census:,.0f}", f"{ratio(live, live_census):.3f}"]
        rows[-1] += [pct(1 - live / n), pct(1 - live_census / census)]
        shifted = old[key_old][0] * nation[2021] / nation[2016]
        base.append([name, f"{n:,.0f}", f"{old[key_old][0]:,.0f}", f"{shifted:,.0f}", f"**{ratio(n, shifted):.3f}**"])
        base[-1] += [f"{ratio(n, census):.3f}", f"{ratio(n, counts[2021][key][0]):.3f}"]
    head = ["Place", "Models", "ResStock homes", "ACS 2015-19", "Ratio", "Sampling range", "ResStock occupied"]
    head += ["ACS occupied", "Ratio", "Vacant, ResStock", "Vacant, ACS"]
    print("\n### Table 4a. Homes against the census survey\n\n" + markdown(head, rows))
    weight = float(d.homes["DC"]["weight"].iloc[0])
    print(f"\nEach ResStock row stands for {weight:.9f} homes. Times 550,000 that is {weight * 550_000:,.1f}.")
    print("National homes, ACS 5-year: " + "; ".join(f"{y - 4}-{y}: {n:,.0f}" for y, n in nation.items()))
    head = ["Place", "ResStock homes", "ACS 2012-16", "ACS 2012-16 scaled to the 2017-21 national count"]
    head += ["ResStock / scaled", "ResStock / ACS 2015-19", "ResStock / ACS 2017-21"]
    print("\n### Table 4b. Which census survey ResStock's counts follow\n\n" + markdown(head, base))

    for title, column, groups, source, scope in (
        ("4c. Main heating fuel, occupied homes", "in.heating_fuel", FUEL_GROUPS, fuels, "occupied"),
        ("4d. Kind of building, all homes", "in.geometry_building_type_acs", TYPE_GROUPS, kinds, "all"),
        ("4e. Year built, all homes", "in.vintage", AGE_GROUPS, ages, "all"),
    ):
        rows = []
        for name, (_, key, key_old) in geo.items():
            df = homes_in(d, name)
            model = shares(occupied(df) if scope == "occupied" else df, column, groups)
            survey = acs_shares(source[key_old if source is fuels else key], groups)
            rows.append([name] + [f"{100 * model[g]:.0f} / {100 * survey[g]:.0f}" for g in groups])
        print(f"\n### Table {title}: ResStock % / ACS 2015-19 %\n\n" + markdown(["Place", *groups], rows))


def section_cities(d: Data) -> None:
    in_2010, in_2020 = read_tract_codes(d.census / "tab20_tract20_tract10_natl.txt")
    rows = []
    for name, state, prefix in [(s, s, f) for s, f in STATES.items()] + [("Cuyahoga County", "OH", CUYAHOGA)]:
        df = d.shops[state][d.shops[state]["tract"].str.startswith(prefix)]
        kinds = classify_codes(df["tract"].unique(), in_2010, in_2020)
        weight = {k: df["weight"][df["tract"].isin(v)].sum() / df["weight"].sum() for k, v in kinds.items()}
        row = [name, len(set(df["tract"])), sum(t.startswith(prefix) for t in in_2010)]
        row += [sum(t.startswith(prefix) for t in in_2020)]
        rows.append(row + [f"{len(v)} ({pct(weight[k])})" for k, v in kinds.items()])
    head = ["Area", "Codes in ComStock", "Tracts in 2010 census", "Tracts in 2020 census", "In both (buildings)"]
    head += ["Only in 2010", "Only in 2020", "In neither"]
    print("\n### Table 5a. Which census ComStock's tract codes come from\n\n" + markdown(head, rows))

    everywhere = {t for df in d.shops.values() for t in df["tract"]}
    kinds = classify_codes(everywhere, in_2010, in_2020)
    replaced = replaced_and_present(d.census / "tab20_tract20_tract10_natl.txt", kinds["2010 only"], kinds["2020 only"])
    old = len(kinds["2010 only"])
    print(f"\nOf {old} codes found only in 2010, {len(replaced)} have a 2020 replacement that is also in ComStock.")

    tracts = city_tracts(d.census)
    county = d.shops["OH"][d.shops["OH"]["county"] == CUYAHOGA]
    unplaced = set(county["tract"]) - set(tracts.index)
    if unplaced:
        raise OutsideCheckError(f"Cuyahoga tracts in neither census: {sorted(unplaced)}")
    share = county["tract"].map(tracts["land_share"])
    base = [county["weight"].sum(), county["ft2"].sum() / 1e6, county["kwh"].sum() / 1e9]
    rows = [["Cuyahoga County", county["tract"].nunique(), f"{base[0]:,.0f}", f1(base[1]), f"{base[2]:.2f}", ""]]
    for label, w in (
        ("**Cleveland: tracts mostly inside the city**", (share >= 0.5).astype(float)),
        ("Check: tracts at least 99% inside", (share >= 0.99).astype(float)),
        ("Check: any tract touching the city", (share > 0).astype(float)),
        ("Check: each tract split by land area", share),
    ):
        part = [(county["weight"] * w).sum(), (county["ft2"] * w).sum() / 1e6, (county["kwh"] * w).sum() / 1e9]
        split = " / ".join(pct(p / b) for p, b in zip(part, base, strict=True))
        cells = [label, county["tract"][w > 0].nunique(), f"{part[0]:,.0f}", f1(part[1]), f"{part[2]:.2f}", split]
        rows.append(cells)
    head = ["Area", "Tract codes", "Buildings", "Million sq ft", "Electricity TWh", "Share of county (each)"]
    print("\n### Table 5b. Cleveland's commercial buildings in ComStock\n\n" + markdown(head, rows))
    listed = tracts["in_cleveland"].sum()
    disagree = tracts.dropna()
    moved = ((disagree["land_share_2010"] >= 0.5) != (disagree["land_share_2020"] >= 0.5)).sum()
    print(
        f"\nTract codes of either census listed as Cleveland: {listed}. Same code, different answer by census: {moved}."
    )

    rows = []
    for name, (state, _, code, _, _) in PLACES.items():
        df = d.shops[state]
        df = df[df["tract"].isin(tracts.index[tracts["in_cleveland"]])] if len(code) > 5 else df[df["county"] == code]
        rows.append([name, f"{df['weight'].sum():,.0f}", f1(df["ft2"].sum() / 1e6), f"{df['kwh'].sum() / 1e9:.2f}"])
        rows[-1] += [f1(df["kwh"].sum() / df["ft2"].sum()), df["bldg_id"].nunique()]
        rows[-1] += [f"{df['weight'][df['type'] == t].sum():,.0f}" for t in ("Warehouse", "Hospital")]
    head = ["Place", "Buildings", "Million sq ft", "Electricity TWh", "kWh per sq ft", "Distinct models"]
    print("\n### Table 5c. Commercial buildings by city\n\n" + markdown([*head, "Warehouses", "Hospitals"], rows))


def recs_kwh(d: Data) -> dict[str, float]:
    """kWh of electricity per household, 2020, by state and by division."""
    out = {}
    for file, sheet in (("recs2020_state_ce2.1.xlsx", "physical units"), ("recs2020_ce2.1.xlsx", "physical units")):
        rows = openpyxl.load_workbook(need(d.eia / file), data_only=True)[sheet].iter_rows(values_only=True)
        table = list(rows)
        if table[3][6] != "Electricity\n(kWh)" and "Electricity" not in str(table[3][6]):
            raise OutsideCheckError(f"{file}: the columns are not where they were")
        out |= {str(r[0]).strip(): float(str(r[6])) for r in table[4:] if r[0] and _number(r[6]) > 0}
    return out


def section_intensity(d: Data) -> None:
    survey, rows = recs_kwh(d), []
    names = {"DC": "District of Columbia", "MD": "Maryland", "PA": "Pennsylvania", "VA": "Virginia", "OH": "Ohio"}
    for s in STATES:
        lived = occupied(d.homes[s])
        mean = float(lived[f"out.electricity{KWH}"].mean())
        eia = d.sales[s]["res_mwh"] * 1000 / d.sales[s]["res_customers"]
        recs, division = survey[names[s]], survey[DIVISION[s]]
        row = [s, f"{mean:,.0f}", f"{eia:,.0f}", f"{recs:,.0f}", f"{ratio(mean, recs):.2f}", f"{division:,.0f}"]
        days = [f"{d.seds[c, s]:,.0f} / {d.seds_2020[c, s]:,.0f}" for c in ("ZWHDP", "ZWCDP")]
        rows.append([*row, f"{ratio(mean, division):.2f}", *days])
    head = ["State", "ResStock, 2018", "EIA per customer, 2018", "RECS state, 2020", "Ratio", "RECS division, 2020"]
    head += ["Ratio", "Heating degree days 2018 / 2020", "Cooling degree days 2018 / 2020"]
    print("\n### Table 6a. Electricity per occupied home, kWh\n\n" + markdown(head, rows))

    national = {a: v["elec"] * 1e12 / BTU_PER_KWH / (v["ft2"] * 1e6) for a, v in d.activity.items() if v["ft2"] > 0}
    by_division = {"Middle Atlantic": ("c17", 8), "East North Central": ("c17", 9), "South Atlantic": ("c18", 8)}
    rows = []
    for s, df in d.shops.items():
        mean = df["kwh"].sum() / df["ft2"].sum()
        file, column = by_division[DIVISION[s]]
        division = read_cbecs(d.eia / f"cbecs2018_{file}.xlsx", {"v": column})["All buildings"]["v"]
        mix = (df["ft2"] * df["type"].map(ACTIVITY).map(national)).sum() / df["ft2"].sum()
        rows.append([s, f1(mean), f1(division), f"{ratio(mean, division):.2f}", f1(mix), f"{ratio(mean, mix):.2f}"])
    head = ["State", "ComStock", "CBECS division, all buildings", "Ratio", "CBECS national, same mix of types", "Ratio"]
    print("\n### Table 6b. Commercial electricity, kWh per square foot, 2018\n\n" + markdown(head, rows))
    everything = pd.concat(d.shops.values())
    everything["activity"] = everything["type"].map(ACTIVITY)
    g = everything.groupby("activity")[["ft2", "kwh", "weight"]].sum()
    rows = [
        [a, f1(r.kwh / r.ft2), f1(national[a]), f"{ratio(r.kwh / r.ft2, national[a]):.2f}"]
        + [f1(r.ft2 / r.weight / 1000), f1(d.activity[a]["ft2"] / d.activity[a]["n"])]
        for a, r in g.iterrows()
    ]
    head = ["CBECS activity", "ComStock, five states", "CBECS, US", "Ratio", "ComStock 1,000 sq ft each", "CBECS each"]
    print("\n### Table 6c. The same by kind of building (kWh per square foot)\n\n" + markdown(head, rows))


def section_coverage(d: Data) -> None:
    top = d.activity["All buildings"]
    modelled = {"Education", "Food sales", "Food service", "Health care", "Lodging", "Mercantile", "Office"}
    modelled.add("Warehouse and storage")
    labels = {"n": "Buildings", "ft2": "Floor area", "elec": "Electricity", "gas": "Natural gas"}
    share = {k: sum(d.activity[a][k] for a in modelled) / top[k] for k in labels}
    left = {k: sum(np.nan_to_num(d.activity[a][k]) for a in NOT_MODELLED) / top[k] for k in labels}
    rows = [[labels[k], pct(share[k]), pct(left[k])] for k in labels]
    head = ["CBECS 2018, whole US", "Kinds ComStock models", "Kinds it does not"]
    print("\n### Table 7a. How much of the commercial stock ComStock covers\n\n" + markdown(head, rows))

    us_elec = top["elec"] * 1e12 / BTU_PER_KWH / 1e9 / (d.seds["ESCCP", "US"] / 1e3)
    us_gas = top["gas"] / (d.seds["NGCCB", "US"] / 1000)
    print(f"\nCBECS buildings / EIA commercial, US 2018: electricity {us_elec:.3f}, gas {us_gas:.3f}.")
    expected, expected_gas = us_elec * share["elec"], us_gas * share["gas"]
    print(f"Expected ComStock / EIA if ComStock were exact: electricity {expected:.2f}, gas {expected_gas:.2f}.")
    us_people = d.seds["TPOPP", "US"] * 1000
    rows = []
    for s in STATES:
        people = d.seds["TPOPP", s] * 1000
        got = ratio(d.shop_kwh(s, "electricity") / 1e9, d.sales[s]["com_mwh"] / 1e6)
        gas = ratio(kwh_to_tbtu(d.shop_kwh(s, "natural_gas")), d.seds["NGCCB", s] / 1000)
        row = [s, f"{got:.2f}", f"{got / expected:.2f}", f"{gas:.2f}", f"{gas / expected_gas:.2f}"]
        row += [f"{d.shops[s]['ft2'].sum() / people:,.0f}", f"{d.sales[s]['com_mwh'] * 1000 / people:,.0f}"]
        rows.append([*row, f"{d.shop_kwh(s, 'electricity') / people:,.0f}"])
    covered_ft2 = sum(d.activity[a]["ft2"] for a in modelled) * 1e6 / us_people
    covered_kwh = sum(d.activity[a]["elec"] for a in modelled) * 1e12 / BTU_PER_KWH / us_people
    us_sales = d.seds["ESCCP", "US"] * 1e6 / us_people
    rows.append(["US, CBECS", "", "", "", "", f"{covered_ft2:,.0f}", f"{us_sales:,.0f}", f"{covered_kwh:,.0f}"])
    head = ["State", "Electricity, model / EIA", "Divided by expected", "Gas, model / EIA", "Divided by expected"]
    head += ["Modelled sq ft per resident", "EIA commercial kWh per resident", "Modelled kWh per resident"]
    print("\n### Table 7b. What is left after allowing for coverage\n\n" + markdown(head, rows))

    column = 6  # South Atlantic
    number = read_cbecs(d.eia / "cbecs2018_b4.xlsx", {"v": column})
    area = read_cbecs(d.eia / "cbecs2018_b5.xlsx", {"v": column})
    region = sum(d.seds["TPOPP", s] for s in DIVISION_STATES["South Atlantic"])
    rows = []
    for label, states in (("VA", ["VA"]), ("DC + MD + VA", ["DC", "MD", "VA"])):
        df = pd.concat([d.shops[s] for s in states])
        people = sum(d.seds["TPOPP", s] for s in states) / region
        for name, part, activity in (
            ("Warehouses", df[df["type"] == "Warehouse"], "Warehouse and storage"),
            ("Offices", df[df["type"].str.endswith("Office")], "Office"),
        ):
            n, ft2 = part["weight"].sum(), part["ft2"].sum()
            row = [name, label, pct(people), f"{n:,.0f}", f"{number[activity]['v']:,.0f},000"]
            row += [pct(n / number[activity]["v"] / 1000), f"{ft2 / 1e6:,.0f}", f"{area[activity]['v']:,.0f}"]
            row += [pct(ft2 / 1e6 / area[activity]["v"]), f"{ft2 / n:,.0f}"]
            rows.append([*row, f"{area[activity]['v'] * 1000 / number[activity]['v']:,.0f}"])
    head = ["Kind", "Area", "Share of division's people", "ComStock buildings", "CBECS, South Atlantic", "Share"]
    head += ["ComStock million sq ft", "CBECS million sq ft", "Share", "ComStock sq ft each", "CBECS sq ft each"]
    print("\n### Table 7c. Virginia against its census division\n\n" + markdown(head, rows))
    for title, file in (("buildings", "b4"), ("floor area", "b5")):
        error = read_cbecs(d.eia / f"cbecs2018_{file}.xlsx", {"v": column}, "rse")
        text = "; ".join(f"{a} {error[a]['v']:.0f}%" for a in ("Warehouse and storage", "Office"))
        print(f"\nCBECS standard errors, South Atlantic {title}: {text}.")
    sizes = read_cbecs(d.eia / "cbecs2018_b6.xlsx", {"all": 1, "small": 2})["Warehouse and storage"]
    for s, df in d.shops.items():
        part = df[df["type"] == "Warehouse"]
        small = part["weight"][part["in.sqft..ft2"] <= 5000].sum() / part["weight"].sum()
        print(
            f"\nWarehouses of 5,000 sq ft or less, {s}: {pct(small)}; US, CBECS: {pct(sizes['small'] / sizes['all'])}."
        )
    section_richmond(d)


def read_establishments(path: Path, naics: str) -> dict[str, int]:
    """County -> establishments, from County Business Patterns 2018."""
    with zipfile.ZipFile(need(path)) as archive:
        rows = csv.DictReader(io.TextIOWrapper(archive.open(archive.namelist()[0]), encoding="latin-1", newline=""))
        return {r["fipstate"] + r["fipscty"]: int(r["est"]) for r in rows if r["naics"] == naics}


def section_richmond(d: Data) -> None:
    every = pd.concat(d.shops.values())
    table = every.groupby("county")[["weight", "ft2", "kwh"]].sum()
    house = every[every["type"] == "Warehouse"].groupby("county")[["weight", "ft2"]].sum()
    table["warehouses"], table["warehouse_ft2"] = house["weight"], house["ft2"]
    firms = read_establishments(d.census / "cbp18co.zip", "------")
    people = read_acs(d.census / "acsdt5y2019-b01003.dat", [f"0500000US{c}" for c in table.index])
    table["firms"] = pd.Series(firms)
    table["people"] = pd.Series({k[-5:]: v[0] for k, v in people.items()})
    table["per_firm"] = table["weight"] / table["firms"]
    table["houses_per_1000"] = table["warehouses"] / table["people"] * 1000
    table["ft2_each"] = table["ft2"] / table["people"]
    big = table[table["people"] >= 50_000]
    rows = []
    for label, r in [
        ("Richmond city VA", table.loc["51760"]),
        ("Alexandria city VA", table.loc["51510"]),
        ("District of Columbia", table.loc["11001"]),
        ("Philadelphia PA", table.loc["42101"]),
        ("Cuyahoga County OH", table.loc["39035"]),
        (f"Median of {len(big)} counties of 50,000+ people", big.median()),
    ]:
        row = [label, f"{r['people']:,.0f}", f"{r['weight']:,.0f}", f"{r['firms']:,.0f}", f"{r['per_firm']:.2f}"]
        rows.append([*row, f"{r['warehouses']:,.0f}", f1(r["houses_per_1000"]), f"{r['ft2_each']:,.0f}"])
    head = ["Place", "People", "ComStock buildings", "Business sites (census)", "Buildings per site", "Warehouses"]
    head += ["Warehouses per 1,000 people", "Commercial sq ft per person"]
    print("\n### Table 7d. Is Richmond's count plausible?\n\n" + markdown(head, rows))
    for column in ("per_firm", "houses_per_1000", "ft2_each"):
        rank = int((big[column] > big.loc["51760", column]).sum()) + 1
        print(f"\nRichmond's rank among those {len(big)} counties by {column}: {rank}.")
    city = every[(every["county"] == "51760") & (every["type"] == "Warehouse")]
    small = city[city["in.sqft..ft2"] <= 5000]
    print(f"\nRichmond warehouses of 5,000 sq ft or less: {small['weight'].sum():,.0f} of {city['weight'].sum():,.0f},")
    print(f"{small['ft2'].sum() / 1e6:.1f} of {city['ft2'].sum() / 1e6:.1f} million sq ft.")
    top = city.groupby("bldg_id")["weight"].sum().sort_values(ascending=False)
    print(f"{city['bldg_id'].nunique()} models; the five largest carry {top.head(5).sum():,.0f} of the buildings.")
    kwh = every[every["county"] == "51760"]["kwh"].sum()
    print(f"Warehouses are {pct((city['weight'] * city[f'out.electricity{KWH}']).sum() / kwh)} of the city's kWh.")
    hospitals = every[every["type"] == "Hospital"]
    n = hospitals.groupby("in.state").agg(
        buildings=("weight", "sum"), ft2=("ft2", "sum"), models=("bldg_id", "nunique")
    )
    rows = [[s, f"{r.buildings:,.0f}", f1(r.ft2 / 1e6), f"{r.models:.0f}"] for s, r in n.iterrows()]
    for s, r in zip(rows, n.index, strict=True):
        s.append(f"{n.loc[r, 'ft2'] / d.seds['TPOPP', str(r)] / 1000:.1f}")
        s.append(pct((hospitals[hospitals["in.state"] == r]["kwh"].sum()) / d.shops[str(r)]["kwh"].sum()))
    top_us = d.activity["Inpatient"]
    rows.append(["US, CBECS", f"{top_us['n']:,.0f},000", f1(top_us["ft2"]), ""])
    rows[-1] += [f"{top_us['ft2'] * 1000 / d.seds['TPOPP', 'US']:.1f}", ""]
    head = ["State", "Hospital buildings", "Million sq ft", "Models", "Sq ft per resident", "Share of commercial kWh"]
    print("\n### Table 7e. Hospitals\n\n" + markdown(head, rows))
    region = sum(d.seds["TPOPP", s] for s in DIVISION_STATES["Middle Atlantic"])
    area = read_cbecs(d.eia / "cbecs2018_b5.xlsx", {"v": 3})["Inpatient"]["v"]
    print(f"\nAll of NJ, NY and PA, CBECS: {area:,.0f} million sq ft of hospitals (standard error ", end="")
    print(f"{read_cbecs(d.eia / 'cbecs2018_b5.xlsx', {'v': 3}, 'rse')['Inpatient']['v']:.0f}%). ", end="")
    print(f"Pennsylvania has {pct(d.seds['TPOPP', 'PA'] / region)} of the people.")


def print_checksums(folder: Path) -> None:
    for path in sorted(p for p in folder.rglob("*") if p.is_file()):
        with path.open("rb") as handle:
            print(f"{hashlib.file_digest(handle, 'sha256').hexdigest()}  {path.relative_to(folder)}")


SECTIONS = {
    "import": section_import,
    "electricity": section_electricity,
    "gas": section_gas,
    "other-fuels": section_other_fuels,
    "housing": section_housing,
    "cities": section_cities,
    "intensity": section_intensity,
    "coverage": section_coverage,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--section", action="append", choices=SECTIONS, help="only this part; repeatable")
    parser.add_argument("--checksums", action="store_true", help="print the outside files' SHA-256 and stop")
    parser.add_argument("--write-tracts", type=Path, metavar="FILE", help="write Cleveland's tract list and stop")
    args = parser.parse_args(argv)
    try:
        if args.checksums:
            print_checksums(args.data_root / "outside")
        elif args.write_tracts:
            tracts = city_tracts(args.data_root / "outside/census")
            tracts = tracts[tracts["land_share"] > 0].round(4).reset_index()
            tracts.insert(1, "nhgis_tract_gisjoin", tracts["tract_geoid"].map(geoid_to_gisjoin_tract))
            tracts.to_csv(args.write_tracts, index=False)
        else:
            data = Data(args.data_root)
            for name in args.section or SECTIONS:
                SECTIONS[name](data)
    except OutsideCheckError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
