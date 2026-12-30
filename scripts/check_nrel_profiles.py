"""Import one state's real ResStock and ComStock tables through the shipped mapping profiles and check the result.

    uv run --extra dev python scripts/check_nrel_profiles.py --data-root /path/to/data --state DC

Run by hand after a change to the profiles, the ontology or the import engine; not part of CI, because it needs
the files that ``python -m microgrid.datasets.oedi`` downloads. Reads only. Exits with 1 if a comparison fails.

The files are first compared with the checksums that the download recorded in the data root's manifest. Files that are
missing, changed or not part of a finished download are refused, and nothing in them is looked at.

Categories are compared with a second source field where NREL has one: heating system, cooling system and vacancy. The
other category concepts have none, and rest on the reviewed copy of every translation in
tests/mapping/test_shipped_profiles.py.
"""

from __future__ import annotations

import argparse
import csv
import math
import re
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa

from microgrid.datasets.catalog import DATA_ROOT_ENV, CatalogError, resolve_data_root
from microgrid.datasets.oedi import LOCAL_FOLDER, Selection, partial_files, recorded_plan, select, state_folder, verify
from microgrid.mapping import ImportResult, MappingError, MappingProfile, import_file
from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.ontology import Concept, Ontology, load_ontology

# Every published energy value is rounded: to 0.001 million Btu in ResStock and to 0.01 GJ in ComStock. So a total and
# the sum of its n parts may differ by up to (n + 1) half steps in a row with nothing missed or counted twice.
ROUNDING_KWH = {"resstock": 0.29307107, "comstock": 1 / 0.36}
# Rounding goes up as often as down, so over a state the gaps nearly cancel: at most 0.0004% of any fuel's total in DC
# and MD. Allowed is 0.01% (a few appliances have one fixed value, which is always rounded the same way), plus what
# chance can leave where few rows use a fuel: four standard deviations of the summed rounding errors.
WEIGHTED_GAP_SHARE = 1e-4
CHANCE_DEVIATIONS = 4
NOT_END_USES = ("total", "net", "purchased", "pv")
# Weighted totals to print. Every energy concept is compared; these are the ones worth reading.
SHOWN = ("electricity.total", "natural_gas.total", ".heating", "all_fuels.total")
# Dictionary values the ResStock profile leaves out on purpose: another field says what the shared system is.
LEFT_OUT = {"Shared Heating", "Shared Cooling"}
# What ResStock's in.city holds for a home in no place it names. Only these may leave location_place missing.
NO_NAMED_PLACE = ("In another census Place", "Not in a census Place")
# Census state codes, given in alphabetical order of the states' names; 03, 07, 14, 43 and 52 are not in use.
_POSTAL = """AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND
    OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY""".split()
STATE_CODES = dict(zip(_POSTAL, (f"{n:02}" for n in range(1, 57) if n not in (3, 7, 14, 43, 52)), strict=True))
NAMES_SHOWN = 3  # of the files with one problem
NOT_CHECKED = """
Not checked: whether NREL has changed its files since the download (python -m microgrid.datasets.oedi --verify asks the
store), whether NREL's own weights and energy figures are right, and the hourly data (check_hourly_profiles.py does).
A file that was changed before the manifest was last built by hand is not noticed either."""
# Fields the profiles do not read, for the comparisons below.
SECOND_FIELDS = {
    "resstock": [
        "in.hvac_heating_type_and_fuel",
        "in.hvac_cooling_type",
        "in.hvac_has_shared_system",
        "in.vacancy_status",
        "in.geometry_building_number_units_mf",
        "in.geometry_building_number_units_sfa",
        "in.city",
    ],
    "comstock": ["in.hvac_cool_type", "in.hvac_combined_type", "in.number_stories"],
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-root", default=None, help=f"data root (else env {DATA_ROOT_ENV})")
    parser.add_argument("--state", required=True, help="two-letter code")
    args = parser.parse_args(argv)
    try:
        root = resolve_data_root(args.data_root)
    except CatalogError as exc:
        parser.error(str(exc))
    if not re.fullmatch("[A-Za-z]{2}", args.state):
        parser.error(f"--state must be a two-letter code, got {args.state!r}")
    ontology = load_ontology()
    ok = []
    for name in shipped_profiles():
        try:
            ok.append(check(name, root, args.state, ontology))
        except (CatalogError, MappingError, OSError, pa.ArrowException) as exc:
            ok.append(_verdict(f"{name}: {exc}", False))
    print(NOT_CHECKED)
    print("\nALL CHECKS PASSED" if all(ok) else "\nSOME CHECKS FAILED")
    return 0 if all(ok) else 1


def check(name: str, root: Path, state: str, ontology: Ontology) -> bool:
    profile = load_shipped_profile(name, ontology)
    source = dict(profile.source)
    product = source["product"]
    wanted = select(product, source["release"], source["weather"], state)
    release = root / LOCAL_FOLDER / wanted.layout.folder
    folder = release / wanted.layout.tables[wanted.detail][0] / f"state={wanted.state}"
    paths = [
        p for p in sorted(folder.rglob("*")) if wanted.baseline_pattern.fullmatch(p.relative_to(folder).as_posix())
    ]
    if not paths:
        raise SystemExit(f"no {product} files for {wanted.state} in {folder}; run the download first")

    print(f"\n===== {name}, {wanted.state} =====")
    if not _as_downloaded(name, wanted, root):
        return False
    start = time.perf_counter()
    results = [import_file(p, profile, ontology) for p in paths]
    seconds = time.perf_counter() - start
    table = pd.concat([r.table for r in results], ignore_index=True)
    all_linked = [(c, list(fields)) for c in _concepts(ontology) if (fields := getattr(c.links, product))]
    linked = [(c, fields) for c, fields in all_linked if c.key in table]
    numeric = [(c, f) for c, f in linked if c.key in ("floor_area", "weight") or c.key.startswith("annual_energy.")]
    columns = sorted({f for _, fields in numeric for f in fields} | set(SECOND_FIELDS[product]))
    raw = pd.concat([pd.read_parquet(p, columns=columns) for p in paths], ignore_index=True)
    folders = [county for p, r in zip(paths, results, strict=True) for county in [_county(p)] * len(r.table)]

    rows_in = sum(r.report.rows_in for r in results)
    models = table["model_id"].nunique() if "model_id" in table else "unknown"
    print(
        f"{rows_in} rows in, {len(table)} rows out, {models} distinct models, "
        f"{len(paths)} file(s), imported in {seconds:.1f} s"
    )
    good = _verdict("rows in = rows out = rows in the files", rows_in == len(table) == len(raw))
    good &= _report(results, [c for c, _ in all_linked])
    if any(c.key not in table for c in ontology.concepts if getattr(c.links, product)):
        print("  the other checks need every concept outside the energy family, so they were not run")
        return False
    checks = [
        _location(table, wanted.state, folders),
        _against_raw(table, raw, numeric),
        _end_uses(table, [c.key for c, _ in linked], ROUNDING_KWH[product]),
        _dictionary(release / "enumeration_dictionary.tsv", profile),
        _resstock(table, raw, results) if product == "resstock" else _comstock(table, raw),
    ]
    _places(table)
    _shares(table, ontology)
    return good and all(checks)


def _as_downloaded(name: str, wanted: Selection, root: Path) -> bool:
    """Whether the state's files are those of a finished download, by the manifest's checksums."""
    report, plan, folder = verify(wanted, root), recorded_plan(wanted, root), state_folder(wanted)
    print(f"  {report.arrived}")
    tables = [
        p.relative_to(root).as_posix()
        for p in sorted((root / folder).rglob("*"))
        if wanted.baseline_pattern.fullmatch(p.relative_to(root / folder).as_posix())
    ]
    wrong = [
        f"{what}: {', '.join(names[:NAMES_SHOWN])}"
        + (f" and {len(names) - NAMES_SHOWN} more" if len(names) > NAMES_SHOWN else "")
        for what, names in (
            ("missing", report.missing),
            ("changed since download", report.modified),
            ("not in the manifest", report.extra),
            ("folders that are links, which are not looked into", report.skipped_dirs),
            (
                "not part of the recorded download",
                sorted(set(tables) - set(plan.files) - set(report.extra)) if plan else [],
            ),
            ("under way or cut off", partial_files(wanted, root)),
        )
        if names
    ]
    if plan and not plan.complete:
        wrong.append("the download is not complete")
    if wrong:
        remedy = "Run the download again, and move files that are not part of it out of the folder"
        return _verdict(f"{name}: the files are not as downloaded. {'; '.join(wrong)}. {remedy}", False)
    if plan is None:
        print("  the manifest does not say which files the state consists of, so a county that never arrived would")
        print("  not be noticed; running the download again records it")
    return _verdict("every file has the checksum recorded when it was downloaded", True)


def _county(path: Path) -> str | None:
    """The census code of the county a file is for, from its folder ``county=G##0###0``. None for a state's file."""
    folder = path.parent.name.removeprefix("county=")
    return None if folder == path.parent.name else folder[1:3] + folder[4:7]


def _concepts(ontology: Ontology) -> list[Concept]:
    return [*ontology.concepts, *(c for f in ontology.families for c in f.members)]


def _verdict(what: str, good: bool) -> bool:
    print(f"[{'ok' if good else 'FAILED'}] {what}")
    return good


def _report(results: list[ImportResult], linked: list[Concept]) -> bool:
    """The import reports of all files, added up. Only what is not a plain, complete column gets a line."""
    totals: dict[str, dict[str, int]] = {}
    for r in results:
        for c in r.report.concepts:
            t = totals.setdefault(c.concept, dict.fromkeys(("missing", "filled by default", "estimated"), 0))
            t["missing"] += c.missing
            t["filled by default"] += c.filled_by_default
            t["estimated"] += c.estimated
    for concept, counts in totals.items():
        if any(counts.values()):
            print(f"  {concept}: {', '.join(f'{n} {what}' for what, n in counts.items() if n)}")
    for problem in (p for r in results for p in r.report.problems):
        print(f"  {problem.message}")
    unmapped = {f for r in results for f in r.report.unmapped_fields}
    ignored = {f for r in results for f in r.report.ignored_fields}
    never = set.intersection(*({(w, s, repr(v)) for w, s, v in r.report.never_seen} for r in results))
    print(
        f"  {len(totals)} concepts mapped, {len(ignored)} fields ignored, listed settings never seen: {sorted(never)}"
    )
    return all(
        [
            _verdict("every linked concept is mapped", {c.key for c in linked} <= set(totals)),
            _verdict("no unrecognised, mistyped or out-of-range value", not any(r.report.problems for r in results)),
            _verdict(
                "no missing value (location_place is checked separately)",
                not any(t["missing"] for concept, t in totals.items() if concept != "location_place"),
            ),
            _verdict("no energy field without a concept", not unmapped),
        ]
    )


def _rows(what: str, wrong: pd.Series) -> bool:
    """``wrong``: true for each row that fails. A row where the comparison itself is missing fails too."""
    n = int(wrong.fillna(True).sum())
    return _verdict(what + (f": wrong in {n} rows" if n else ""), n == 0)


def _location(table: pd.DataFrame, state: str, folders: list[str | None]) -> bool:
    code = STATE_CODES[state]
    checks = [_rows(f"location_state is {state}", table["location_state"] != state)]
    for concept in ("location_county", "location_puma", "location_tract"):
        if concept in table:
            checks.append(_rows(f"{concept} is in {state} ({code})", table[concept].str[:2] != code))
    # The state alone is not enough: a model may be simulated in another county of the same state.
    if None not in folders:
        checks.append(_rows("location_county is the county of its file", table["location_county"] != folders))
    if "location_tract" in table:
        checks.append(
            _rows("location_tract is in location_county", table["location_tract"].str[:5] != table["location_county"])
        )
    if "location_place" in table:
        elsewhere = ~table["location_place"].dropna().str.endswith(f", {state}")
        checks.append(_rows(f"location_place is in {state}", elsewhere))
    return all(checks)


def _agrees(table: pd.DataFrame, concept: str, expected: pd.Series, source: str) -> bool:
    """Whether ``concept`` is what a second source field says. A value of that field nobody has placed fails."""
    return _rows(f"{concept} agrees with {source}", table[concept].astype(object) != expected)


def _heating_by_type_and_fuel(v: str) -> str | None:
    """ResStock's in.hvac_heating_type_and_fuel, such as "Natural Gas Fuel Boiler" or "Electricity Shared Heating"."""
    if v == "None":
        return "none"
    if v in ("Electricity ASHP", "Electricity MSHP"):
        return "heat_pump"
    if v.startswith("Electricity "):
        return "electric_resistance"
    if v.endswith((" Fuel Boiler", " Shared Heating")):
        return "boiler"
    return "furnace" if v.endswith((" Fuel Furnace", " Fuel Wall/Floor Furnace")) else None


_RESSTOCK_COOLING = {
    "Central AC": "central_ac",
    "Room AC": "room_ac",
    "Ducted Heat Pump": "heat_pump",
    "Non-Ducted Heat Pump": "heat_pump",
    "None": "none",
}


def _resstock(table: pd.DataFrame, raw: pd.DataFrame, results: list[ImportResult]) -> bool:
    heating = raw["in.hvac_heating_type_and_fuel"].map(_heating_by_type_and_fuel)
    cooling = raw["in.hvac_cooling_type"].map(_RESSTOCK_COOLING)
    cooling = cooling.mask(raw["in.hvac_has_shared_system"].isin(["Cooling Only", "Heating and Cooling"]), "chiller")
    no_count = (raw[["in.geometry_building_number_units_mf", "in.geometry_building_number_units_sfa"]] == "None").all(
        axis=1
    )
    filled = sum(c.filled_by_default for r in results for c in r.report.concepts if c.concept == "dwelling_units")
    single = table["building_use"].isin(["single_family_detached", "mobile_home"])
    return all(
        [
            _agrees(table, "heating_system", heating, "in.hvac_heating_type_and_fuel"),
            _agrees(table, "cooling_system", cooling, "in.hvac_cooling_type and in.hvac_has_shared_system"),
            _rows(
                "tenure is vacant exactly where in.vacancy_status is Vacant",
                (table["tenure"] == "vacant") != (raw["in.vacancy_status"] == "Vacant"),
            ),
            _rows("dwelling_units has no source exactly for detached and mobile homes", no_count != single),
            _verdict(f"dwelling_units was filled by default in those {no_count.sum()} rows", filled == no_count.sum()),
            _rows(
                "location_place is missing exactly where in.city says there is no named place",
                table["location_place"].isna() != raw["in.city"].isin(NO_NAMED_PLACE),
            ),
            _rows("dwelling_units is 1 for detached and mobile homes", single & (table["dwelling_units"] != 1)),
        ]
    )


_COMSTOCK_HEATING = {
    "ASHP": "heat_pump",
    "WSHP": "heat_pump",
    "GSHP": "heat_pump",
    "Furnace": "furnace",
    "Boiler": "boiler",
    "Electric Resistance": "electric_resistance",
    "District": "district_heating",
}
_COMSTOCK_COOLING = {
    "ASHP": "heat_pump",
    "WSHP": "heat_pump",
    "GSHP": "heat_pump",
    "ACC": "chiller",
    "WCC": "chiller",
    "District": "district_cooling",
    "DX": "central_ac",  # or room_ac, where the combined type says the equipment is in the zone
}


def _comstock(table: pd.DataFrame, raw: pd.DataFrame) -> bool:
    combined = raw["in.hvac_combined_type"].str.split("_")  # distribution, heating, cooling
    heating = combined.str[1].str.strip().map(_COMSTOCK_HEATING)
    in_zone = (raw["in.hvac_cool_type"] == "DX") & (combined.str[0] == "Zone terminal equipment")
    cooling = raw["in.hvac_cool_type"].map(_COMSTOCK_COOLING).mask(in_zone, "room_ac")
    bands = ~raw["in.number_stories"].str.fullmatch("[0-9]+")
    # The column is absent when no row of any file is an estimate, and has gaps for files without one.
    flagged = table["stories__estimated"] if "stories__estimated" in table else pd.Series(False, index=table.index)
    return all(
        [
            _agrees(table, "heating_system", heating, "in.hvac_combined_type"),
            _agrees(table, "cooling_system", cooling, "in.hvac_cool_type and in.hvac_combined_type"),
            _rows(
                f"stories is marked estimated in exactly the {bands.sum()} rows with a band",
                flagged.astype("boolean").fillna(False) != bands,
            ),
        ]
    )


def _against_raw(table: pd.DataFrame, raw: pd.DataFrame, numeric: list[tuple[Concept, list[str]]]) -> bool:
    differ = []
    print("  weighted totals, imported and straight from the files:")
    for concept, fields in numeric:
        expected = raw[fields].sum(axis=1, skipna=False)
        if not (table[concept.key] == expected).all():
            differ.append(concept.key)
        if concept.key == "weight":
            print(f"    weight: {table['weight'].sum():,.2f} and {raw['weight'].sum():,.2f} (unweighted sum)")
        elif concept.key == "floor_area" or concept.key.endswith(SHOWN):
            ours, theirs = (
                (x * w).sum() for x, w in ((table[concept.key], table["weight"]), (expected, raw["weight"]))
            )
            print(f"    {concept.key}: {ours:,.2f} and {theirs:,.2f}{'' if ours == theirs else '  DIFFERENT'}")
    what = f"{len(numeric)} number concepts equal their source fields in every row"
    return _verdict(what + (f"; not: {differ}" if differ else ""), not differ)


def _end_uses(table: pd.DataFrame, keys: list[str], step: float) -> bool:
    """Whether the end uses of each fuel add up to its total, and the fuels to the total of all fuels."""
    uses: dict[str, list[str]] = {}
    totals = {}
    for key in keys:
        if key.startswith("annual_energy."):
            _, fuel, use = key.split(".")
            if use == "total":
                totals[fuel] = key
            elif use not in NOT_END_USES:
                uses.setdefault(fuel, []).append(key)
    if fuels := [key for fuel, key in totals.items() if fuel != "all_fuels"]:
        uses["all_fuels"] = fuels
    good = True
    for fuel, total in totals.items():
        if fuel not in uses:
            print(f"  {fuel}: no end uses published; weighted total {(table[total] * table['weight']).sum():,.0f} kWh")
            continue
        gap = table[total] - table[uses[fuel]].sum(axis=1)
        n = len(uses[fuel]) + 1  # rounded numbers in one comparison
        allowed = n * step / 2 * 1.001  # the last factor is for ResStock's own conversion to kWh
        what = f"{fuel}: total against {n - 1} parts, largest gap in a row {gap.abs().max():.4g} kWh"
        good &= _verdict(f"{what} (rounding allows {allowed:.4g})", bool(gap.abs().max() <= allowed))
        weighted, whole = ((x * table["weight"]).sum() for x in (gap, table[total]))
        # A rounding error is spread evenly over one step, which has a standard deviation of step / sqrt(12).
        chance = CHANCE_DEVIATIONS * step * math.sqrt(n / 12 * (table["weight"] ** 2).sum())
        allowed = WEIGHTED_GAP_SHARE * whole + chance
        what = f"{fuel}: weighted gap {weighted:,.0f} of {whole:,.0f} kWh (allowed {allowed:,.0f})"
        good &= _verdict(what, bool(abs(weighted) <= allowed))
    return good


def _dictionary(path: Path, profile: MappingProfile) -> bool:
    """Whether the value tables cover every value NREL lists. Values only the profile has are printed, not judged."""
    listed: dict[str, set[str]] = {}
    with path.open(encoding="utf-8", newline="") as text:
        for row in csv.DictReader(text, delimiter="\t"):
            listed.setdefault(row["metadata_column"], set()).add(row["enumeration"])
    good = True
    for rule in profile.rules:
        if rule.values:
            covered = {source for source, _ in rule.values}
            skipped = {v for skip in dict(rule.args).get("skip", []) for v in skip}
            known = set().union(*(listed.get(f, set()) for f in rule.inputs))
            lacking = sorted(known - covered - skipped - LEFT_OUT)
            what = f"{rule.concept}: covers every value in NREL's dictionary"
            if not known:
                what += "; the dictionary lists none"
            elif lacking:
                what += f"; not: {', '.join(map(repr, lacking))}"
            good &= _verdict(what, bool(known) and not lacking)
            if known and covered - known:
                print(f"  {rule.concept}: not in NREL's dictionary: {', '.join(map(repr, sorted(covered - known)))}")
    return good


def _places(table: pd.DataFrame) -> None:
    if "location_place" not in table:
        return
    named = table["location_place"].astype(object)
    groups = table.groupby(named.where(named.notna(), "no named place"))["weight"].agg(["size", "sum"])
    print(f"  rows and weighted units by place ({named.nunique()} named):")
    for place, (rows, units) in groups.sort_values("sum", ascending=False).iterrows():
        print(f"    {place}: {rows:.0f} rows, {units:,.0f} units ({units / table['weight'].sum():.2%})")


def _shares(table: pd.DataFrame, ontology: Ontology) -> None:
    print("  weighted share by value:")
    for concept in ontology.concepts:
        if concept.dtype == "category" and concept.key in table:
            share = table.groupby(concept.key, observed=True)["weight"].sum() / table["weight"].sum()
            listing = ", ".join(f"{v} {s:.2%}" for v, s in share.sort_values(ascending=False).items())
            print(f"    {concept.key}: {listing}")
    print("  rows by heating system and heating fuel:")
    cross = pd.crosstab(table["heating_system"], table["heating_fuel"])
    print("\n".join(f"    {line}" for line in cross.to_string().splitlines()))


if __name__ == "__main__":
    raise SystemExit(main())
